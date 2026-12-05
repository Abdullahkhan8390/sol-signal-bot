import asyncio, aiohttp, os, json, time, logging
from datetime import datetime, timezone
from pathlib import Path

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger("bot")

DEX    = "https://api.dexscreener.com"
RUG    = "https://api.rugcheck.xyz"
GECKO  = "https://api.geckoterminal.com/api/v2"
TGBOT  = "https://api.telegram.org/bot"

TG_TOKEN = os.getenv("TG_TOKEN", "")
TG_CHAT  = os.getenv("TG_CHAT", "")
HELIUS   = os.getenv("HELIUS_API_KEY", "")
DRY_RUN  = not (TG_TOKEN and TG_CHAT)

STATE = Path("signals.json")
SMART = Path("smart_wallets.json")

CFG = {
    # liquidity
    "min_liq_hard": 8_000,
    "min_liq_preferred": 20_000,
    "max_liq": 1_500_000,

    # age
    "min_age_min": 10,
    "max_age_h": 48,

    # safety
    "max_top10_pct": 30.0,
    "max_rug_score": 55,
    "max_creator_pct": 5.0,

    # thresholds
    "alert_score_normal": 70,
    "alert_score_micro": 80,
    "smart_override": 65,

    # pump protection (CRITICAL from real data)
    "max_h1_pct_hard": 300,
    "h1_late_penalty_from": 30,

    # tracking
    "dead_liq": 3_000,
    "dead_mult": 0.30,
    "expire_days": 7,

    # performance
    "max_checks_per_run": 25,
    "max_signals_per_run": 3,
    "rugcheck_delay": 3,
    "promote_score_penalty": 3,
    "smart_buy_max_h": 24,
    "heartbeat_hours": 2,
}

def ts_iso():
    return datetime.now(timezone.utc).isoformat()

def ts_parse(iso):
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
    except:
        return time.time()

def load_json(p, d):
    if p.exists():
        try:
            return json.loads(p.read_text())
        except:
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

# ───────────── sources ─────────────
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
    except:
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
                body = (await r.text())[:200]
                log.warning(f"gecko new {r.status}: {body}")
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
    """NEW source — trending pools (already gaining, higher quality)"""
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
                    body = (await r.text())[:200]
                    log.warning(f"gecko trending p{page} {r.status}: {body}")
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
        chunk = mints[i:i+30]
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
        except:
            pass
    return out

async def fetch_rugcheck(session, mint):
    try:
        async with session.get(f"{RUG}/v1/tokens/{mint}/report",
                               timeout=aiohttp.ClientTimeout(total=20)) as r:
            if r.status == 200:
                return await r.json()
    except:
        pass
    return {}

# ───────────── smart wallets ─────────────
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
    except:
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
    except:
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

# ───────────── filters ─────────────
def cheap_reject(pair):
    """Fast reject, no API call. Includes pump protection."""
    liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
    age_m = (time.time() * 1000 - (pair.get("pairCreatedAt") or 0)) / 60000
    if liq < CFG["min_liq_hard"]:
        return "low_liq"
    if liq > CFG["max_liq"]:
        return "big_liq"
    if age_m < CFG["min_age_min"]:
        return "fresh"
    if age_m > CFG["max_age_h"] * 60:
        return "stale"
    try:
        price = float(pair.get("priceUsd") or 0)
    except:
        price = 0
    if price <= 0:
        return "no_price"

    # ⚠️ CRITICAL: late entry protection
    h1 = (pair.get("priceChange") or {}).get("h1", 0) or 0
    if h1 > CFG["max_h1_pct_hard"]:
        return "pump_late_h1"
    h6 = (pair.get("priceChange") or {}).get("h6", 0) or 0
    if h6 > 600:
        return "pump_late_h6"
    return None

def deep_reject(pair, rep):
    if rep.get("mintAuthority"):
        return "auth"
    if rep.get("freezeAuthority"):
        return "auth"
    if (rep.get("score_normalised") or 0) > CFG["max_rug_score"]:
        return "rug_high"
    top10 = sum((h.get("pct") or 0) for h in (rep.get("topHolders") or [])[:10])
    if top10 > CFG["max_top10_pct"]:
        return "top10_high"

    # ⚠️ NEW: creator balance check
    creator_bal = rep.get("creatorBalance") or 0
    total_supply = rep.get("token", {}).get("supply") or 0
    if creator_bal and total_supply:
        try:
            creator_pct = (float(creator_bal) / float(total_supply)) * 100
            if creator_pct > CFG["max_creator_pct"]:
                return "creator_heavy"
        except:
            pass

    if any((r.get("level") or "") == "danger" for r in (rep.get("risks") or [])):
        return "danger"
    return None

def score_pair(pair, rep, smart_hits, mint):
    """UPDATED with pump protection and better V/L handling"""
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

    # V/L — FIXED: penalty for extreme ratios (pump phase)
    if 2 <= vl <= 8:
        score += 20; breakdown.append(f"+20 V/L {vl:.1f} (organic)")
    elif 8 < vl <= 15:
        score += 10; breakdown.append(f"+10 V/L {vl:.1f} (active)")
    elif 15 < vl <= 25:
        score += 3;  breakdown.append(f"+3 V/L {vl:.1f} (high)")
    elif vl > 25:
        score -= 10; breakdown.append(f"-10 V/L {vl:.1f} (PUMP PHASE)")
    elif vl > 1:
        score += 5;  breakdown.append(f"+5 V/L {vl:.1f}")

    # Holders
    if 250 <= n <= 5000:
        score += 15; breakdown.append(f"+15 {n} holders")
    elif n > 100:
        score += 7;  breakdown.append(f"+7 {n} holders (growing)")

    # Top 10 concentration
    if 0 < top10 <= 20:
        score += 15; breakdown.append(f"+15 top10 {top10:.0f}% (healthy)")
    elif top10 <= 25:
        score += 10; breakdown.append(f"+10 top10 {top10:.0f}%")
    elif top10 <= 30:
        score += 5;  breakdown.append(f"+5 top10 {top10:.0f}% (watch)")

    # Age
    if 30 <= age_m <= 1440:
        score += 10; breakdown.append("+10 age sweet spot")
    elif 1440 < age_m <= 2880:
        score += 5;  breakdown.append("+5 older token")

    # h1 momentum — FIXED: penalty for late entry
    if 15 <= h1 < 30:
        score += 10; breakdown.append(f"+10 +{h1:.0f}%/1h (sweet)")
    elif 5 <= h1 < 15:
        score += 5;  breakdown.append(f"+5 +{h1:.0f}%/1h")
    elif 30 <= h1 < 60:
        score -= 3;  breakdown.append(f"-3 +{h1:.0f}%/1h (late)")
    elif 60 <= h1 < 100:
        score -= 10; breakdown.append(f"-10 +{h1:.0f}%/1h (very late)")
    elif 100 <= h1 < 300:
        score -= 20; breakdown.append(f"-20 +{h1:.0f}%/1h (already pumped)")
    elif h1 < -20:
        score -= 10; breakdown.append(f"-10 {h1:.0f}%/1h (dumping)")

    # Buy/Sell
    if 1.2 <= bs <= 4.0:
        score += 10; breakdown.append(f"+10 B/S {bs:.1f}x")
    elif bs < 0.8:
        score -= 5;  breakdown.append(f"-5 B/S {bs:.1f}x (sell pressure)")

    # RugScore (reduced weight — proved unreliable)
    rs = rep.get("score_normalised") or 100
    if rs <= 20:
        score += 4;  breakdown.append(f"+4 rugcheck {rs:.0f}")

    # LP locked
    if any((m.get("lp") or {}).get("lpLockedPct", 0) > 90 for m in (rep.get("markets") or [])):
        score += 7; breakdown.append("+7 LP locked")

    # Socials
    info = pair.get("info") or {}
    if info.get("socials") or info.get("websites"):
        score += 5; breakdown.append("+5 socials")

    # Smart money
    score += len(smart_hits) * 10
    if smart_hits:
        breakdown.append(f"+{len(smart_hits)*10} smart money")

    # Boost penalty
    if (pair.get("boosts") or {}).get("active"):
        score -= CFG["promote_score_penalty"]
        breakdown.append(f"-{CFG['promote_score_penalty']} paid boost")

    # pump.fun warning
    if is_pumpfun(mint):
        score -= 5
        breakdown.append("-5 pump.fun token (higher rug rate)")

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
        bad.append(f"🚫 Top10 concentrated: {t:.0f}%")

    vl = M["vol_liq"]
    if vl >= 3 and vl <= 8:
        good.append(f"✅ V/L {vl:.1f}x (organic)")
    elif vl >= 1.5 and vl <= 15:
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
    if 15 <= h1 < 30:
        good.append(f"✅ +{h1:.0f}%/1h (sweet spot)")
    elif 30 <= h1 < 100:
        warn.append(f"⚠️ Already +{h1:.0f}%/1h — WAIT FOR RETRACE")
    elif h1 >= 100:
        warn.append(f"⚠️ Already +{h1:.0f}%/1h — LATE, DO NOT FOMO")

    if M["boost"]:
        warn.append("⚠️ Paid boost active — likely promoted")

    if sig.get("pumpfun"):
        warn.append("⚠️ Pump.fun token — 60%+ rug rate")

    for w in sig["smart_hits"][:3]:
        good.append(f"🟢 Smart wallet {w[:4]}..{w[-4:]} bought")

    rs = S["rug_score"]
    if rs <= 20:
        good.append(f"✅ RugCheck {rs:.0f}/100")
    elif rs > 40:
        warn.append(f"⚠️ RugCheck {rs:.0f}/100 (proved unreliable — not a real guarantee)")

    if sig.get("tier") == "micro":
        warn.append(f"🎲 Micro pool (${sig['entry_liq']:,.0f}) — high risk")

    if bad:
        return "🚫 AVOID", "avoid", good + warn + bad
    if len(warn) >= 2:
        return "⚠️ WATCH (risky)", "watch", good + warn + bad
    if len(warn) == 1 or (sig["score"] < 80 and not sig["smart_hits"]):
        return "🟡 WATCH (wait for confirmation)", "watch", good + warn + bad
    return "✅ BUY (strong setup)", "buy", good + warn + bad

# ───────────── messages ─────────────
def signal_text(idx, sig, verdict, reasons):
    tier = sig.get("tier", "normal")
    badge = "🎲 MICRO" if tier == "micro" else ("📊 NORMAL" if tier == "normal" else "🐋 LARGE")
    h1 = sig["metrics"]["h1"]
    warn_entry = ""
    if h1 >= 30:
        warn_entry = f"\n⚠️ ALREADY +{h1:.0f}%/1h — wait for -10 to -15% retrace before entering!\n"

    return f"""🎯 SIGNAL #{idx} — ${sig['symbol']}

{verdict}  ·  {badge}
Score: {sig['score']}/100
{warn_entry}
💰 Entry: ${sig['entry_price']:.8f}
💧 Liq: ${sig['entry_liq']:,.0f} | MCap: ${sig['mcap']:,.0f}
⏱ Age: {sig['age_h']:.1f}h | Holders: {sig['holders']}

📊 REASONS:
{chr(10).join(reasons)}

🔗 dexscreener.com/solana/{sig['mint']}

⚠️ DYOR · 1-2% max · Signal only"""

def milestone_text(sig, m):
    age_h = int((time.time() - ts_parse(sig['alerted_at'])) / 3600)
    return f"""🚀 {m}x HIT — ${sig['symbol']}

Entry ${sig['entry_price']:.8f} → Now ${sig['last_price']:.8f} ({sig['current_mult']:.2f}x)
Peak {sig['peak_mult']:.2f}x | {age_h}h ago

💡 Profit zone — book 25-50%

🔗 dexscreener.com/solana/{sig['mint']}"""

def dead_text(sig):
    return f"""💀 DEAD / RUG — ${sig['symbol']}

{sig['current_mult']:.2f}x (peak {sig['peak_mult']:.2f}x)
Liq ${sig['last_liq']:,.0f} (was ${sig['entry_liq']:,.0f})
Score was {sig.get('score', '?')} — rugcheck was {sig.get('safety', {}).get('rug_score', '?')}

⚠️ Note: this was a signal that FAILED.
Cut it. Next opportunity."""

def daily_text(state):
    sigs = list(state["signals"].values())
    if not sigs:
        return None
    live = [s for s in sigs if s.get("status") not in ("dead", "expired")]
    dead = [s for s in sigs if s.get("status") == "dead"]
    h2 = sum(1 for s in sigs if s.get("peak_mult", 1) >= 2)
    h5 = sum(1 for s in sigs if s.get("peak_mult", 1) >= 5)
    h10 = sum(1 for s in sigs if s.get("peak_mult", 1) >= 10)
    best = max(sigs, key=lambda s: s.get("peak_mult", 1))
    lines = ["📊 DAILY REPORT", ""]
    lines.append(f"Total signals: {len(sigs)}")
    lines.append(f"🟢 Active: {len(live)} | 💀 Dead: {len(dead)}")
    lines.append(f"🚀 Hit 2x: {h2} | 5x: {h5} | 10x: {h10}")
    lines.append(f"🏆 Best: ${best['symbol']} ({best['peak_mult']:.2f}x)")
    if live:
        lines.append("\nTop live:")
        for s in sorted(live, key=lambda x: -x.get("current_mult", 1))[:5]:
            lines.append(f"• ${s['symbol']}: {s.get('current_mult',1):.2f}x")
    return "\n".join(lines)

def heartbeat_text(state, run_info):
    sigs = state["signals"]
    live = [s for s in sigs.values() if s.get("status") not in ("dead", "expired")]
    best = max(live, key=lambda s: s.get("peak_mult", 1.0), default=None)
    lines = ["💤 Heartbeat — bot alive", ""]
    lines.append(f"Mints scanned: {run_info['total_mints']}")
    lines.append(f"Fresh pairs: {run_info['fresh_pairs']}")
    lines.append(f"Trending hits: {run_info.get('trending_hits', 0)}")
    lines.append(f"Rugchecks: {run_info['checks_done']}")
    lines.append(f"Filters: {run_info['skips']}")
    lines.append(f"Total tracked: {len(sigs)} | Active: {len(live)}")
    if best:
        lines.append(f"Best active: ${best['symbol']} {best.get('peak_mult',1):.2f}x")
    lines.append("")
    lines.append("(No new signal this window — filters working)")
    return "\n".join(lines)

# ───────────── main ─────────────
async def main():
    state = load_json(STATE, {"signals": {}, "meta": {"counter": 0, "last_daily": None, "last_heartbeat": 0}})
    state.setdefault("signals", {})
    state.setdefault("meta", {"counter": 0, "last_daily": None, "last_heartbeat": 0})
    smart = load_json(SMART, {"wallets": {}})
    smart.setdefault("wallets", {})
    smart_set = set(smart["wallets"].keys())

    run_info = {
        "total_mints": 0, "fresh_pairs": 0, "skips": {}, "checks_done": 0,
        "new_signals": 0, "milestones": 0, "deaths": 0, "trending_hits": 0,
    }

    async with aiohttp.ClientSession() as session:
        ds = await fetch_dex_mints(session)
        gn = await fetch_gecko_new(session)
        gt = await fetch_gecko_trending(session)

        # trending gets priority (better quality)
        all_mints = {**ds, **gn, **gt}
        log.info(f"mints: {len(all_mints)} | gecko_new={len(gn)} trending={len(gt)} dex={len(ds)}")
        run_info["total_mints"] = len(all_mints)
        run_info["trending_hits"] = len(gt)

        fresh = [m for m in all_mints if m not in state["signals"]]
        # priority: trending first, then others
        fresh.sort(key=lambda m: 0 if all_mints.get(m) == "trending" else 1)
        pairs = await get_pairs(session, fresh[:100]) if fresh else {}
        log.info(f"fresh pairs: {len(pairs)}")
        run_info["fresh_pairs"] = len(pairs)

        skips = {}
        def bump(r):
            skips[r] = skips.get(r, 0) + 1

        candidates = []
        checks_done = 0

        # iterate trending first
        ordered = sorted(pairs.items(),
                         key=lambda kv: 0 if all_mints.get(kv[0]) == "trending" else 1)

        for mint, pair in ordered:
            if len(candidates) >= CFG["max_signals_per_run"]:
                break
            if checks_done >= CFG["max_checks_per_run"]:
                log.info(f"check cap hit at {checks_done}")
                break

            r = cheap_reject(pair)
            if r:
                bump(r)
                continue

            checks_done += 1
            rep = await fetch_rugcheck(session, mint)
            await asyncio.sleep(CFG["rugcheck_delay"])

            r = deep_reject(pair, rep)
            if r:
                bump(r)
                continue

            smart_hits = await detect_smart_buys(session, mint, smart_set)
            score, breakdown = score_pair(pair, rep, smart_hits, mint)

            liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
            is_micro = liq < CFG["min_liq_preferred"]
            threshold = CFG["alert_score_micro"] if is_micro else CFG["alert_score_normal"]
            if smart_hits:
                threshold = min(threshold, CFG["smart_override"])

            if score < threshold:
                bump("score_low")
                continue

            candidates.append({
                "mint": mint, "pair": pair, "rep": rep,
                "score": score, "smart_hits": smart_hits,
                "breakdown": breakdown, "source": all_mints.get(mint),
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
            elif liq < 200_000:
                tier = "normal"
            else:
                tier = "large"

            state["meta"]["counter"] += 1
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
                "peak_mult": 1.0, "current_mult": 1.0,
                "last_price": price,
                "last_liq": liq,
                "last_checked": ts_iso(),
                "status": "active", "milestone": 1, "learned": False,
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
            await tg(session, signal_text(state["meta"]["counter"], sig, verdict, reasons))
            run_info["new_signals"] += 1

        # ─── track live ───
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
                except:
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

        # ─── daily ───
        now = datetime.now(timezone.utc)
        key = now.replace(hour=8, minute=0, second=0, microsecond=0).date().isoformat()
        if now.hour >= 8 and state["meta"].get("last_daily") != key:
            txt = daily_text(state)
            if txt:
                await tg(session, txt)
                state["meta"]["last_daily"] = key

        # ─── heartbeat ───
        if (run_info["new_signals"] == 0 and
            run_info["milestones"] == 0 and
            run_info["deaths"] == 0):
            now_ts = time.time()
            last_hb = state["meta"].get("last_heartbeat", 0) or 0
            if now_ts - last_hb > CFG["heartbeat_hours"] * 3600:
                await tg(session, heartbeat_text(state, run_info))
                state["meta"]["last_heartbeat"] = now_ts

    save_json(STATE, state)
    save_json(SMART, smart)
    log.info(f"done. signals={len(state['signals'])} smart_wallets={len(smart['wallets'])}")

if __name__ == "__main__":
    asyncio.run(main())
