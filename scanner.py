import asyncio
import aiohttp
import os
import json
import time
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger("bot")

DEX = "https://api.dexscreener.com"
RUG = "https://api.rugcheck.xyz"
GECKO = "https://api.geckoterminal.com/api/v2"
TGBOT = "https://api.telegram.org/bot"

TG_TOKEN = os.getenv("TG_TOKEN", "")
TG_CHAT = os.getenv("TG_CHAT", "")
HELIUS = os.getenv("HELIUS_API_KEY", "")
DRY_RUN = not (TG_TOKEN and TG_CHAT)

STATE = Path("signals.json")
SMART = Path("smart_wallets.json")

CFG = {
    "min_liq_hard": 8000,
    "min_liq_preferred": 20000,
    "max_liq": 1500000,
    "min_age_min": 10,
    "max_age_h": 48,
    "max_age_h_trending": 168,
    "min_holders_trending": 300,
    "max_top10_pct": 30.0,
    "max_rug_score": 55,
    "max_creator_pct": 5.0,
    "alert_score_normal": 65,
    "alert_score_micro": 75,
    "smart_override": 60,
    "watchlist_threshold": 55,
    "watchlist_keep_hours": 6,
    "max_h1_pct_hard": 300,
    "min_vol_hard": 5000,
    "min_vol_flat": 8000,
    "dead_liq": 3000,
    "dead_mult": 0.25,
    "sl_alert_1": 0.85,
    "sl_alert_2": 0.75,
    "expire_days": 7,
    "prune_dead_days": 7,
    "max_checks_per_run": 25,
    "max_signals_per_run": 5,
    "rugcheck_delay": 3,
    "promote_score_penalty": 3,
    "smart_buy_max_h": 24,
    "heartbeat_hours": 1,
}


def ts_iso():
    return datetime.now(timezone.utc).isoformat()


def ts_parse(iso):
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
    except Exception:
        return time.time()


def pkt_now():
    return (datetime.now(timezone.utc) + timedelta(hours=5)).strftime("%I:%M %p")


def load_json(p, d):
    if p.exists():
        try:
            return json.loads(p.read_text())
        except Exception:
            pass
    return d


def save_json(p, d):
    p.write_text(json.dumps(d, indent=2))


async def tg(session, text):
    if DRY_RUN:
        log.info("[TG-DRY] " + text[:180].replace("\n", " | "))
        return
    try:
        async with session.post(
            f"{TGBOT}{TG_TOKEN}/sendMessage",
            json={"chat_id": TG_CHAT, "text": text, "disable_web_page_preview": True},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as r:
            if r.status != 200:
                log.warning(f"TG {r.status}: {(await r.text())[:100]}")
    except Exception as e:
        log.error(f"TG: {e}")
    await asyncio.sleep(2)


def is_pumpfun(mint):
    return mint.lower().endswith("pump")


async def fetch_dex_mints(session):
    found = {}
    for url, kind in ((f"{DEX}/token-profiles/latest/v1", "profile"),
                      (f"{DEX}/token-boosts/latest/v1", "boost")):
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status == 200:
                    for t in await r.json():
                        if t.get("chainId") == "solana":
                            found.setdefault(t["tokenAddress"], kind)
        except Exception as e:
            log.warning(f"{kind}: {e}")
    try:
        async with session.get(f"{DEX}/latest/dex/search?q=SOL",
                               timeout=aiohttp.ClientTimeout(total=20)) as r:
            if r.status == 200:
                d = await r.json()
                now = time.time() * 1000
                for p in d.get("pairs") or []:
                    if p.get("chainId") == "solana":
                        if now - (p.get("pairCreatedAt") or 0) < 48 * 3600 * 1000:
                            found.setdefault(p["baseToken"]["address"], "search")
    except Exception:
        pass
    return found


async def fetch_gecko_new(session):
    found = {}
    headers = {"Accept": "application/json;version=20230302"}
    try:
        async with session.get(f"{GECKO}/networks/solana/new_pools",
                               headers=headers,
                               timeout=aiohttp.ClientTimeout(total=20)) as r:
            if r.status != 200:
                log.warning(f"gecko new {r.status}")
                return {}
            data = await r.json()
            for p in (data.get("data") or []):
                rel = ((p.get("relationships") or {}).get("base_token") or {})
                raw_id = ((rel.get("data") or {}).get("id") or "")
                if raw_id.startswith("solana_"):
                    base = raw_id[len("solana_"):]
                    if base:
                        found[base] = "gecko_new"
    except Exception as e:
        log.warning(f"gecko new: {e}")
    return found


async def fetch_gecko_trending(session):
    found = {}
    headers = {"Accept": "application/json;version=20230302"}
    for page in (1, 2, 3):
        try:
            async with session.get(
                f"{GECKO}/networks/solana/trending_pools",
                params={"page": page},
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=20),
            ) as r:
                if r.status != 200:
                    break
                data = await r.json()
                items = data.get("data") or []
                if not items:
                    break
                for p in items:
                    rel = ((p.get("relationships") or {}).get("base_token") or {})
                    raw_id = ((rel.get("data") or {}).get("id") or "")
                    if raw_id.startswith("solana_"):
                        base = raw_id[len("solana_"):]
                        if base:
                            found[base] = "trending"
                await asyncio.sleep(2)
        except Exception as e:
            log.warning(f"gecko trending p{page}: {e}")
            break
    return found


async def get_pairs(session, mints):
    out = {}
    for i in range(0, len(mints), 30):
        chunk = mints[i:i + 30]
        try:
            async with session.get(
                f"{DEX}/latest/dex/tokens/{','.join(chunk)}",
                timeout=aiohttp.ClientTimeout(total=25),
            ) as r:
                if r.status != 200:
                    continue
                for p in (await r.json()).get("pairs") or []:
                    if p.get("chainId") != "solana":
                        continue
                    b = p["baseToken"]["address"]
                    liq = (p.get("liquidity") or {}).get("usd", 0) or 0
                    if b not in out or liq > ((out[b].get("liquidity") or {}).get("usd", 0) or 0):
                        out[b] = p
        except Exception:
            pass
    return out


async def fetch_rugcheck(session, mint):
    try:
        async with session.get(f"{RUG}/v1/tokens/{mint}/report",
                               timeout=aiohttp.ClientTimeout(total=20)) as r:
            if r.status == 200:
                data = await r.json()
                if not isinstance(data, dict):
                    return None
                if "score_normalised" not in data and "risks" not in data and "topHolders" not in data:
                    return None
                return data
            if r.status == 429:
                log.warning(f"rugcheck 429 {mint[:8]}..")
            return None
    except Exception as e:
        log.warning(f"rugcheck err {mint[:8]}..: {e}")
        return None


async def detect_smart_buys(session, mint, smart_set):
    if not HELIUS or not smart_set:
        return []
    try:
        async with session.get(
            f"https://api.helius.xyz/v0/addresses/{mint}/transactions",
            params={"api-key": HELIUS, "limit": 30},
            timeout=aiohttp.ClientTimeout(total=20),
        ) as r:
            if r.status != 200:
                return []
            txs = await r.json()
    except Exception:
        return []
    cutoff = time.time() - CFG["smart_buy_max_h"] * 3600
    hits = []
    for tx in txs[:30]:
        if tx.get("type") != "SWAP":
            continue
        if (tx.get("timestamp") or 0) < cutoff:
            continue
        for tt in (tx.get("tokenTransfers") or []):
            if tt.get("mint") == mint:
                buyer = tt.get("toUserAccount")
                if buyer in smart_set and buyer not in hits:
                    hits.append(buyer)
    return hits


async def learn_winners(session, mint):
    if not HELIUS:
        return []
    try:
        async with session.get(
            f"https://api.helius.xyz/v0/addresses/{mint}/transactions",
            params={"api-key": HELIUS, "limit": 100},
            timeout=aiohttp.ClientTimeout(total=25),
        ) as r:
            if r.status != 200:
                return []
            txs = await r.json()
    except Exception:
        return []
    buys = []
    for tx in txs:
        if tx.get("type") != "SWAP":
            continue
        if (tx.get("timestamp") or 0) > time.time() - 7 * 86400:
            for tt in (tx.get("tokenTransfers") or []):
                if tt.get("mint") == mint and (tt.get("tokenAmount") or 0) > 0:
                    b = tt.get("toUserAccount")
                    if b:
                        buys.append(((tx.get("timestamp") or 0), b))
    buys.sort()
    seen, first = set(), []
    for _, w in buys:
        if w in seen:
            continue
        seen.add(w)
        first.append(w)
        if len(first) >= 5:
            break
    return first


def cheap_reject(pair, source):
    liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
    vol = (pair.get("volume") or {}).get("h24", 0) or 0
    age_m = (time.time() * 1000 - (pair.get("pairCreatedAt") or 0)) / 60000
    if liq < CFG["min_liq_hard"]:
        return "low_liq"
    if vol < CFG["min_vol_hard"]:
        return "low_vol"
    if liq > CFG["max_liq"]:
        return "big_liq"
    if age_m < CFG["min_age_min"]:
        return "fresh"
    max_h = CFG["max_age_h_trending"] if source == "trending" else CFG["max_age_h"]
    if age_m > max_h * 60:
        return "stale"
    try:
        price = float(pair.get("priceUsd") or 0)
    except Exception:
        price = 0
    if price <= 0:
        return "no_price"
    h1 = (pair.get("priceChange") or {}).get("h1", 0) or 0
    if h1 > CFG["max_h1_pct_hard"]:
        return "pump_late_h1"
    h6 = (pair.get("priceChange") or {}).get("h6", 0) or 0
    if h6 > 600:
        return "pump_late_h6"
    tx = (pair.get("txns") or {}).get("h1", {})
    b = tx.get("buys", 0) or 0
    s = tx.get("sells", 0) or 0
    if (b + s) >= 10 and b / max(s, 1) < 0.4:
        return "sell_pressure"
    return None


def deep_reject(pair, rep):
    if not rep:
        return "no_report"
    if rep.get("mintAuthority"):
        return "auth"
    if rep.get("freezeAuthority"):
        return "auth"
    if (rep.get("score_normalised") or 0) > CFG["max_rug_score"]:
        return "rug_high"
    top10 = sum((h.get("pct") or 0) for h in (rep.get("topHolders") or [])[:10])
    if top10 > CFG["max_top10_pct"]:
        return "top10_high"
    creator_bal = rep.get("creatorBalance") or 0
    total_supply = (rep.get("token") or {}).get("supply") or 0
    if creator_bal and total_supply:
        try:
            creator_pct = (float(creator_bal) / float(total_supply)) * 100
            if creator_pct > CFG["max_creator_pct"]:
                return "creator_heavy"
        except Exception:
            pass
    if any((r.get("level") or "") == "danger" for r in (rep.get("risks") or [])):
        return "danger"
    return None


def score_pair(pair, rep, smart_hits, mint):
    liq = max((pair.get("liquidity") or {}).get("usd", 0) or 0, 1)
    vol = (pair.get("volume") or {}).get("h24", 0) or 0
    vl = vol / liq
    top10 = sum((h.get("pct") or 0) for h in (rep.get("topHolders") or [])[:10])
    n = rep.get("totalHolders") or len(rep.get("topHolders") or [])
    age_m = (time.time() * 1000 - (pair.get("pairCreatedAt") or 0)) / 60000
    h1 = (pair.get("priceChange") or {}).get("h1", 0) or 0
    tx = (pair.get("txns") or {}).get("h1", {})
    b = tx.get("buys", 0) or 0
    s = tx.get("sells", 1) or 1
    bs = b / s
    score = 0
    breakdown = []
    if 2 <= vl <= 8:
        score += 20
        breakdown.append(f"+20 V/L {vl:.1f}")
    elif 8 < vl <= 15:
        score += 10
        breakdown.append(f"+10 V/L {vl:.1f}")
    elif 15 < vl <= 25:
        score += 3
        breakdown.append(f"+3 V/L {vl:.1f}")
    elif vl > 25:
        score -= 10
        breakdown.append(f"-10 V/L {vl:.1f} pump")
    elif vl > 1:
        score += 5
        breakdown.append(f"+5 V/L {vl:.1f}")
    if n >= 5000:
        score += 15
        breakdown.append(f"+15 {n} holders (established)")
    elif 250 <= n < 5000:
        score += 15
        breakdown.append(f"+15 {n} holders")
    elif n > 100:
        score += 7
        breakdown.append(f"+7 {n} holders")
    if 0 < top10 <= 20:
        score += 15
        breakdown.append(f"+15 top10 {top10:.0f}%")
    elif top10 <= 25:
        score += 10
        breakdown.append(f"+10 top10 {top10:.0f}%")
    elif top10 <= 30:
        score += 5
        breakdown.append(f"+5 top10 {top10:.0f}%")
    if 30 <= age_m <= 1440:
        score += 10
        breakdown.append("+10 age 30m-24h")
    elif 1440 < age_m <= 2880:
        score += 5
        breakdown.append("+5 age 24-48h")
    elif age_m > 2880:
        score += 2
        breakdown.append("+2 established")

    # PRE-PUMP entry detection (NEW — flat entries prioritized, pumped penalized)
    if -10 <= h1 < 5 and vol >= CFG["min_vol_flat"]:
        score += 15
        breakdown.append(f"+15 FLAT {h1:+.0f}%/1h + vol")
    elif 0 <= h1 < 10 and vol >= CFG["min_vol_hard"]:
        score += 12
        breakdown.append(f"+12 early {h1:+.0f}%/1h")
    elif 5 <= h1 < 15:
        score += 5
        breakdown.append(f"+5 rising {h1:+.0f}%/1h")
    elif 15 <= h1 < 30:
        score += 0
        breakdown.append(f"+0 late {h1:+.0f}%/1h")
    elif 30 <= h1 < 60:
        score -= 5
        breakdown.append(f"-5 v.late {h1:+.0f}%/1h")
    elif 60 <= h1 < 100:
        score -= 15
        breakdown.append(f"-15 pumped {h1:+.0f}%/1h")
    elif h1 >= 100:
        score -= 25
        breakdown.append(f"-25 EXTREME {h1:+.0f}%/1h")
    elif h1 <= -20:
        score -= 10
        breakdown.append(f"-10 dump {h1:+.0f}%/1h")

    if 1.2 <= bs <= 4.0:
        score += 10
        breakdown.append(f"+10 B/S {bs:.1f}")
    elif bs < 0.8:
        score -= 5
        breakdown.append(f"-5 B/S {bs:.1f}")
    rs = rep.get("score_normalised") or 100
    if rs <= 20:
        score += 4
        breakdown.append(f"+4 rug {rs:.0f}")
    if any((m.get("lp") or {}).get("lpLockedPct", 0) > 90 for m in (rep.get("markets") or [])):
        score += 7
        breakdown.append("+7 LP locked")
    info = pair.get("info") or {}
    if info.get("socials") or info.get("websites"):
        score += 5
        breakdown.append("+5 socials")
    if smart_hits:
        score += len(smart_hits) * 10
        breakdown.append(f"+{len(smart_hits) * 10} smart")
    if (pair.get("boosts") or {}).get("active"):
        score -= CFG["promote_score_penalty"]
        breakdown.append(f"-{CFG['promote_score_penalty']} boost")
    if is_pumpfun(mint):
        score -= 5
        breakdown.append("-5 pump.fun")
    return min(max(score, 0), 100), breakdown


def build_reasons(sig):
    good, warn, bad = [], [], []
    S = sig["safety"]
    M = sig["metrics"]
    if S["mint_revoked"]:
        good.append("✅ Mint authority revoked")
    else:
        bad.append("🚫 Mint authority ALIVE")
    if S["freeze_revoked"]:
        good.append("✅ Freeze authority revoked")
    else:
        bad.append("🚫 Freeze authority ALIVE")
    if S["lp_locked"]:
        good.append("✅ LP locked 90%+")
    else:
        warn.append("⚠️ LP not fully locked")
    t = M["top10"]
    if t <= 20:
        good.append(f"✅ Top10: {t:.0f}% (healthy)")
    elif t <= 30:
        warn.append(f"⚠️ Top10: {t:.0f}%")
    else:
        bad.append(f"🚫 Top10: {t:.0f}% concentrated")
    vl = M["vol_liq"]
    if 3 <= vl <= 8:
        good.append(f"✅ V/L {vl:.1f}x (organic)")
    elif 1.5 <= vl <= 15:
        good.append(f"✅ V/L {vl:.1f}x")
    elif vl > 25:
        warn.append(f"⚠️ V/L {vl:.1f}x — pump phase, retrace risk")
    elif vl < 0.5:
        warn.append(f"⚠️ Low volume (V/L {vl:.1f}x)")
    bs = M["buy_sell"]
    if 1.2 <= bs <= 4:
        good.append(f"✅ Buy/Sell {bs:.1f}x")
    elif bs < 1:
        warn.append(f"⚠️ Selling pressure ({bs:.1f}x)")
    h1 = M["h1"]
    if -10 <= h1 <= 5:
        good.append(f"✅ FLAT entry {h1:+.0f}%/1h (ideal)")
    elif 5 < h1 < 15:
        good.append(f"✅ +{h1:.0f}%/1h (early)")
    elif 15 <= h1 < 30:
        warn.append(f"⚠️ +{h1:.0f}%/1h — late entry, wait retrace")
    elif 30 <= h1 < 100:
        warn.append(f"🔴 +{h1:.0f}%/1h — TOO LATE, high risk")
    elif h1 >= 100:
        warn.append(f"🔴 +{h1:.0f}%/1h — EXTREME, skip")
    elif h1 <= -20:
        warn.append(f"⚠️ {h1:.0f}%/1h — dumping")
    if M["boost"]:
        warn.append("⚠️ Paid boost active")
    if sig.get("pumpfun"):
        warn.append("⚠️ Pump.fun token — high rug rate")
    if sig.get("source") == "trending":
        good.append("🔥 Trending pool (real volume)")
    for w in sig["smart_hits"][:3]:
        good.append(f"🟢 Smart wallet {w[:4]}..{w[-4:]}")
    rs = S["rug_score"]
    if rs <= 20:
        good.append(f"✅ RugCheck {rs:.0f}/100")
    elif rs > 40:
        warn.append(f"⚠️ RugCheck {rs:.0f}/100")
    if sig.get("tier") == "micro":
        warn.append(f"🎲 Micro pool (${sig['entry_liq']:,.0f})")
    if bad:
        return "🚫 AVOID", "avoid", good + warn + bad
    if len(warn) >= 2:
        return "⚠️ WATCH (risky)", "watch", good + warn + bad
    if len(warn) == 1 or (sig["score"] < 75 and not sig["smart_hits"]):
        return "🟡 WATCH (wait)", "watch", good + warn + bad
    return "✅ BUY (strong)", "buy", good + warn + bad


def signal_text(idx, sig, verdict, reasons):
    tier = sig.get("tier", "normal")
    badge = "🎲 MICRO" if tier == "micro" else ("📊 NORMAL" if tier == "normal" else "🐋 LARGE")
    src = "🔥 Trending" if sig.get("source") == "trending" else "🆕 Fresh"
    h1 = sig["metrics"]["h1"]
    warn_entry = ""
    if h1 >= 30:
        warn_entry = f"\n🔴 +{h1:.0f}%/1h — VERY LATE, wait for -15% retrace!\n"
    elif h1 >= 15:
        warn_entry = f"\n⚠️ +{h1:.0f}%/1h — late, consider waiting\n"
    elif -10 <= h1 <= 5:
        warn_entry = f"\n✅ FLAT {h1:+.0f}%/1h — IDEAL entry setup\n"
    return f"""🎯 SIGNAL #{idx} — ${sig['symbol']}

{verdict}  ·  {badge}  ·  {src}
Score: {sig['score']}/100
{warn_entry}
💰 Entry: ${sig['entry_price']:.8f}
💧 Liq: ${sig['entry_liq']:,.0f} | MCap: ${sig['mcap']:,.0f}
⏱ Age: {sig['age_h']:.1f}h | Holders: {sig['holders']}

📊 REASONS:
{chr(10).join(reasons)}

🧮 SCORE:
{chr(10).join(sig.get('score_breakdown', []))}

🔗 dexscreener.com/solana/{sig['mint']}

⚠️ DYOR · 1-2% max · Signal only"""


def milestone_text(sig, m):
    age_h = int((time.time() - ts_parse(sig['alerted_at'])) / 3600)
    return f"""🚀 {m}x HIT — ${sig['symbol']}

Entry ${sig['entry_price']:.8f} → Now ${sig['last_price']:.8f} ({sig['current_mult']:.2f}x)
Peak {sig['peak_mult']:.2f}x | {age_h}h ago

💡 Book 25-50%

🔗 dexscreener.com/solana/{sig['mint']}"""


def dead_text(sig):
    return f"""💀 DEAD — ${sig['symbol']}

{sig['current_mult']:.2f}x (peak {sig['peak_mult']:.2f}x)
Liq ${sig['last_liq']:,.0f} (was ${sig['entry_liq']:,.0f})

Cut it. Next signal."""


def stoploss_text(sig, label):
    age_h = int((time.time() - ts_parse(sig['alerted_at'])) / 3600)
    pnl = (sig['current_mult'] - 1) * 100
    return f"""{label}

${sig['symbol']} — {sig['current_mult']:.2f}x ({pnl:+.0f}%)
Entry: ${sig['entry_price']:.8f}
Now:   ${sig['last_price']:.8f}
Peak:  {sig['peak_mult']:.2f}x | Age: {age_h}h

⚠️ Take action NOW
• Cut losses here
• Ya position size reducing
• Signal lost momentum

🔗 dexscreener.com/solana/{sig['mint']}"""


def daily_text(state):
    sigs = list(state["signals"].values())
    if not sigs:
        return None
    live = [s for s in sigs if s.get("status") not in ("dead", "expired")]
    dead = [s for s in sigs if s.get("status") == "dead"]
    h2 = sum(1 for s in sigs if s.get("peak_mult", 1) >= 2)
    h5 = sum(1 for s in sigs if s.get("peak_mult", 1) >= 5)
    hits = sum(1 for s in sigs if s.get("peak_mult", 1) >= 1.5)
    hit_rate = (hits / len(sigs) * 100) if sigs else 0
    best = max(sigs, key=lambda s: s.get("peak_mult", 1))
    lines = ["📊 DAILY REPORT", ""]
    lines.append(f"Total: {len(sigs)} | Active: {len(live)} | Dead: {len(dead)}")
    lines.append(f"🎯 Hit rate (≥1.5x): {hit_rate:.0f}% ({hits}/{len(sigs)})")
    lines.append(f"🚀 2x: {h2} | 5x: {h5}")
    lines.append(f"🏆 Best: ${best['symbol']} ({best['peak_mult']:.2f}x)")
    if live:
        lines.append("\nTop live:")
        for s in sorted(live, key=lambda x: -x.get("current_mult", 1))[:5]:
            lines.append(f"• ${s['symbol']}: {s.get('current_mult', 1):.2f}x")
    return "\n".join(lines)


def heartbeat_text(state, run_info):
    sigs = state["signals"]
    live = [s for s in sigs.values() if s.get("status") not in ("dead", "expired")]
    dead = [s for s in sigs.values() if s.get("status") == "dead"]
    near = state["meta"].get("near_misses") or []
    lines = [f"💤 Heartbeat — {pkt_now()} PKT", ""]
    lines.append(f"📡 Run: {run_info['total_mints']} mints (🔥 trending {run_info.get('trending_hits', 0)})")
    lines.append(f"   {run_info['fresh_pairs']} pairs → {run_info['checks_done']} checks")
    sk = run_info.get("skips") or {}
    if sk:
        top_skips = sorted(sk.items(), key=lambda x: -x[1])[:5]
        lines.append("   Skips: " + ", ".join(f"{k} {v}" for k, v in top_skips))
    lines.append("")
    if live:
        lines.append(f"📊 ACTIVE TRADES ({len(live)})")
        lines.append("━" * 22)
        for s in sorted(live, key=lambda x: -x.get("current_mult", 1)):
            mult = s.get("current_mult", 1)
            peak = s.get("peak_mult", 1)
            age_h = int((time.time() - ts_parse(s["alerted_at"])) / 3600)
            if mult >= 2:
                emoji, action = "🚀", "BOOK PROFIT"
            elif mult >= 1.5:
                emoji, action = "🟢", "TRAIL STOP"
            elif mult >= 1.2:
                emoji, action = "🟢", "HOLD"
            elif mult >= 0.95:
                emoji, action = "🟡", "HOLD"
            elif mult >= 0.85:
                emoji, action = "🟠", "WATCH"
            elif mult >= 0.75:
                emoji, action = "🔴", "CUT NOW"
            else:
                emoji, action = "💀", "EXIT NOW"
            if age_h >= 6 and mult < 1.2 and action in ("HOLD", "WATCH"):
                action = "STALE ⚠️"
            pnl = (mult - 1) * 100
            lines.append(f"{emoji} ${s['symbol']}  {mult:.2f}x ({pnl:+.0f}%) → {action}")
            lines.append(f"   Entry: ${s['entry_price']:.8f}")
            lines.append(f"   Now:   ${s.get('last_price', s['entry_price']):.8f}")
            lines.append(f"   Peak:  {peak:.2f}x | Age: {age_h}h")
            ms = s.get("milestone", 1)
            if ms > 1:
                lines.append(f"   🏆 Crossed {ms}x")
            lines.append("")
    if dead:
        lines.append(f"💀 DEAD ({len(dead)})")
        for s in sorted(dead, key=lambda x: x.get("status_at") or "")[-3:]:
            lines.append(f"   ${s['symbol']}: {s.get('current_mult', 0):.3f}x (was ${s.get('entry_price', 0):.8f})")
        lines.append("")
    if near:
        lines.append(f"👀 WATCHLIST ({len(near)}) — warming up")
        for x in sorted(near, key=lambda i: -i["score"])[:5]:
            lines.append(f"   ${x['symbol']}: {x['score']}/{x['threshold']} ({x['h1']:+.0f}%/1h, ${x['liq']:,.0f})")
        lines.append("")
    if not live and not dead and not near:
        lines.append("No signals yet. Market slow.")
    else:
        best = max(live, key=lambda x: x.get("peak_mult", 1), default=None) if live else None
        if best:
            lines.append(f"🏆 Best active: ${best['symbol']} {best.get('peak_mult', 1):.2f}x peak")
    lines.append("")
    lines.append("⏱ Next heartbeat in 1h")
    return "\n".join(lines)


async def main():
    state = load_json(STATE, {"signals": {}, "meta": {}})
    state.setdefault("signals", {})
    state.setdefault("meta", {})
    meta = state["meta"]
    meta.setdefault("counter", 0)
    meta.setdefault("last_daily", None)
    meta.setdefault("last_heartbeat", 0)
    meta.setdefault("near_misses", [])

    smart = load_json(SMART, {"wallets": {}})
    smart.setdefault("wallets", {})
    smart_set = set(smart["wallets"].keys())

    cutoff = time.time() - CFG["watchlist_keep_hours"] * 3600
    meta["near_misses"] = [x for x in meta["near_misses"] if ts_parse(x.get("at", "")) > cutoff]

    run_info = {
        "total_mints": 0, "fresh_pairs": 0, "skips": {}, "checks_done": 0,
        "new_signals": 0, "milestones": 0, "deaths": 0, "trending_hits": 0,
    }

    async with aiohttp.ClientSession() as session:
        ds = await fetch_dex_mints(session)
        gn = await fetch_gecko_new(session)
        gt = await fetch_gecko_trending(session)
        all_mints = {**ds, **gn, **gt}
        log.info(f"mints: {len(all_mints)} | gecko_new={len(gn)} trending={len(gt)} dex={len(ds)}")
        run_info["total_mints"] = len(all_mints)
        run_info["trending_hits"] = len(gt)

        fresh = [m for m in all_mints if m not in state["signals"]]
        fresh.sort(key=lambda m: 0 if all_mints.get(m) == "trending" else 1)
        pairs = await get_pairs(session, fresh[:120]) if fresh else {}
        log.info(f"fresh pairs: {len(pairs)}")
        run_info["fresh_pairs"] = len(pairs)

        skips = {}

        def bump(r):
            skips[r] = skips.get(r, 0) + 1

        candidates = []
        checks_done = 0
        ordered = sorted(pairs.items(), key=lambda kv: 0 if all_mints.get(kv[0]) == "trending" else 1)

        for mint, pair in ordered:
            if len(candidates) >= CFG["max_signals_per_run"]:
                break
            if checks_done >= CFG["max_checks_per_run"]:
                break
            source = all_mints.get(mint)
            r = cheap_reject(pair, source)
            if r:
                bump(r)
                continue
            checks_done += 1
            rep = await fetch_rugcheck(session, mint)
            await asyncio.sleep(CFG["rugcheck_delay"])
            if rep is None:
                bump("rugcheck_fail")
                log.info(f"  rugcheck fail: {mint[:8]}..")
                continue
            r = deep_reject(pair, rep)
            if r:
                bump(r)
                continue
            if source == "trending":
                n = rep.get("totalHolders") or len(rep.get("topHolders") or [])
                if n < CFG["min_holders_trending"]:
                    bump("trending_low_holders")
                    continue
            smart_hits = await detect_smart_buys(session, mint, smart_set)
            score, breakdown = score_pair(pair, rep, smart_hits, mint)
            liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
            is_micro = liq < CFG["min_liq_preferred"]
            threshold = CFG["alert_score_micro"] if is_micro else CFG["alert_score_normal"]
            if smart_hits:
                threshold = min(threshold, CFG["smart_override"])
            if score < threshold:
                sym = pair["baseToken"]["symbol"]
                h1 = (pair.get("priceChange") or {}).get("h1", 0) or 0
                vol = (pair.get("volume") or {}).get("h24", 0) or 0
                vl = vol / max(liq, 1)
                n = rep.get("totalHolders") or len(rep.get("topHolders") or [])
                log.info(f"  score_low: ${sym} {score}/{threshold} | liq=${liq:,.0f} h1={h1:+.0f}% V/L={vl:.1f} | {' '.join(breakdown[:4])}")
                if score >= CFG["watchlist_threshold"]:
                    if not any(x["mint"] == mint for x in meta["near_misses"]):
                        meta["near_misses"].append({
                            "mint": mint, "symbol": sym, "score": score,
                            "threshold": threshold, "h1": h1, "liq": liq,
                            "holders": n, "at": ts_iso(),
                        })
                        log.info(f"  👀 watchlist add: ${sym} {score}/{threshold}")
                bump("score_low")
                continue
            candidates.append({
                "mint": mint, "pair": pair, "rep": rep,
                "score": score, "smart_hits": smart_hits,
                "breakdown": breakdown, "source": source,
            })

        run_info["skips"] = skips
        run_info["checks_done"] = checks_done
        log.info(f"skips: {skips} | checks: {checks_done}")
        candidates.sort(key=lambda x: -x["score"])

        for c in candidates[:CFG["max_signals_per_run"]]:
            mint = c["mint"]
            pair = c["pair"]
            rep = c["rep"]
            if mint in state["signals"]:
                continue
            price = float(pair.get("priceUsd") or 0)
            if price <= 0:
                continue
            liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
            vol = (pair.get("volume") or {}).get("h24", 0) or 0
            vl = vol / max(liq, 1)
            top10 = sum((h.get("pct") or 0) for h in (rep.get("topHolders") or [])[:10])
            tx = (pair.get("txns") or {}).get("h1", {})
            b = tx.get("buys", 0) or 0
            s = tx.get("sells", 1) or 1
            bs = b / s
            h1 = (pair.get("priceChange") or {}).get("h1", 0) or 0
            if liq < CFG["min_liq_preferred"]:
                tier = "micro"
            elif liq < 200000:
                tier = "normal"
            else:
                tier = "large"
            meta["counter"] += 1
            sig = {
                "mint": mint,
                "symbol": pair["baseToken"]["symbol"],
                "alerted_at": ts_iso(),
                "entry_price": price,
                "entry_liq": liq,
                "mcap": (pair.get("marketCap") or 0),
                "score": c["score"],
                "score_breakdown": c["breakdown"],
                "tier": tier,
                "source": c["source"],
                "pumpfun": is_pumpfun(mint),
                "age_h": round((time.time() * 1000 - (pair.get("pairCreatedAt") or 0)) / 3600000, 1),
                "holders": rep.get("totalHolders") or len(rep.get("topHolders") or []),
                "smart_hits": c["smart_hits"],
                "peak_mult": 1.0,
                "current_mult": 1.0,
                "last_price": price,
                "last_liq": liq,
                "last_checked": ts_iso(),
                "status": "active",
                "milestone": 1,
                "learned": False,
                "sl1_hit": False,
                "sl2_hit": False,
                "safety": {
                    "mint_revoked": not rep.get("mintAuthority"),
                    "freeze_revoked": not rep.get("freezeAuthority"),
                    "lp_locked": any((m.get("lp") or {}).get("lpLockedPct", 0) > 90 for m in (rep.get("markets") or [])),
                    "rug_score": rep.get("score_normalised") or 0,
                },
                "metrics": {
                    "top10": round(top10, 1),
                    "vol_liq": round(vl, 2),
                    "buy_sell": round(bs, 2),
                    "h1": h1,
                    "boost": bool((pair.get("boosts") or {}).get("active")),
                },
            }
            verdict, vcode, reasons = build_reasons(sig)
            sig["verdict"] = vcode
            sig["reasons_text"] = reasons
            state["signals"][mint] = sig
            meta["near_misses"] = [x for x in meta["near_misses"] if x["mint"] != mint]
            await tg(session, signal_text(meta["counter"], sig, verdict, reasons))
            run_info["new_signals"] += 1

        live_mints = [m for m, s in state["signals"].items() if s.get("status") not in ("dead", "expired")]
        if live_mints:
            live_pairs = await get_pairs(session, live_mints)
            for mint in live_mints:
                sig = state["signals"][mint]
                pair = pairs.get(mint) or live_pairs.get(mint)
                if not pair:
                    continue
                try:
                    price = float(pair.get("priceUsd") or 0)
                except Exception:
                    continue
                if price <= 0:
                    continue
                entry = sig.get("entry_price") or price
                mult = price / entry if entry else 1
                liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
                sig["last_price"] = price
                sig["last_liq"] = liq
                sig["current_mult"] = round(mult, 3)
                sig["peak_mult"] = round(max(sig.get("peak_mult", 1), mult), 3)
                sig["last_checked"] = ts_iso()

                if liq < CFG["dead_liq"] or mult < CFG["dead_mult"]:
                    sig["status"] = "dead"
                    sig["status_at"] = ts_iso()
                    await tg(session, dead_text(sig))
                    run_info["deaths"] += 1
                    continue

                if mult <= CFG["sl_alert_2"] and not sig.get("sl2_hit"):
                    sig["sl2_hit"] = True
                    sig["sl1_hit"] = True
                    sig["sl2_at"] = ts_iso()
                    await tg(session, stoploss_text(sig, "🔴 STOP-LOSS — CUT NOW"))
                elif mult <= CFG["sl_alert_1"] and not sig.get("sl1_hit"):
                    sig["sl1_hit"] = True
                    sig["sl1_at"] = ts_iso()
                    await tg(session, stoploss_text(sig, "🟠 WARNING — -15% LOSS"))

                prev = sig.get("milestone", 1)
                for m in (2, 5, 10, 20):
                    if sig["peak_mult"] >= m and prev < m:
                        sig["milestone"] = m
                        await tg(session, milestone_text(sig, m))
                        run_info["milestones"] += 1
                        if m >= 2 and not sig.get("learned") and HELIUS:
                            buyers = await learn_winners(session, mint)
                            for w in buyers:
                                if w not in smart["wallets"]:
                                    smart["wallets"][w] = {
                                        "added_at": ts_iso(),
                                        "from_token": sig["symbol"],
                                        "from_mult": sig["peak_mult"],
                                    }
                                    smart_set.add(w)
                            sig["learned"] = True
                        break

                if (time.time() - ts_parse(sig["alerted_at"])) > CFG["expire_days"] * 86400 and sig["peak_mult"] < 2:
                    sig["status"] = "expired"
                    sig["status_at"] = ts_iso()

        now = datetime.now(timezone.utc)
        key = now.replace(hour=8, minute=0, second=0, microsecond=0).date().isoformat()
        if now.hour >= 8 and meta.get("last_daily") != key:
            txt = daily_text(state)
            if txt:
                await tg(session, txt)
                meta["last_daily"] = key

        now_ts = time.time()
        last_hb = meta.get("last_heartbeat", 0) or 0
        if now_ts - last_hb > CFG["heartbeat_hours"] * 3600:
            await tg(session, heartbeat_text(state, run_info))
            meta["last_heartbeat"] = now_ts
            log.info(f"heartbeat sent — {int((now_ts - last_hb) / 60)} min since last")

        if not meta.get("startup_sent_v8"):
            await tg(session,
                     f"🤖 Bot UPDATED v8 — {pkt_now()} PKT\n\n"
                     f"✅ NEW: SL alerts (-15% warn, -25% cut)\n"
                     f"✅ NEW: RugCheck fail = reject (bug fix)\n"
                     f"✅ NEW: Pre-pump entry priority\n"
                     f"✅ NEW: 7-day dead prune\n"
                     f"✅ NEW: Volume min filter ($5k)\n"
                     f"✅ NEW: Sell-pressure filter\n"
                     f"✅ NEW: Heartbeat action tags\n\n"
                     f"Tracking: {len(state['signals'])} | Watchlist: {len(meta.get('near_misses') or [])}\n\n"
                     f"Prime time: 6 PM – 2 AM PKT")
            meta["startup_sent_v8"] = True
            log.info("startup ping v8 sent")

    # prune old dead/expired
    prune_cutoff = time.time() - CFG["prune_dead_days"] * 86400
    to_prune = [
        m for m, s in state["signals"].items()
        if s.get("status") in ("dead", "expired")
        and ts_parse(s.get("status_at") or s.get("alerted_at", "")) < prune_cutoff
    ]
    for m in to_prune:
        del state["signals"][m]
    if to_prune:
        log.info(f"pruned {len(to_prune)} old dead/expired signals")

    save_json(STATE, state)
    save_json(SMART, smart)
    log.info(f"done. signals={len(state['signals'])} smart_wallets={len(smart['wallets'])} near_miss={len(meta['near_misses'])}")


if __name__ == "__main__":
    asyncio.run(main())
