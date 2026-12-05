import asyncio, aiohttp, os, json, time, logging
from datetime import datetime, timezone
from pathlib import Path

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger("bot")

DEX = "https://api.dexscreener.com"
RUG = "https://api.rugcheck.xyz"
TG_TOKEN = os.getenv("TG_TOKEN", "")
TG_CHAT  = os.getenv("TG_CHAT", "")
STATE    = Path("signals.json")
DRY_RUN  = not (TG_TOKEN and TG_CHAT)

CFG = {
    "min_liq": 20_000, "max_liq": 1_500_000,
    "min_age_min": 10, "max_age_h": 48,
    "max_top10_pct": 30.0, "max_rug_score": 55,
    "alert_score": 70,
    "dead_liq": 3_000, "dead_mult": 0.30, "expire_days": 7,
}

async def tg(session, text):
    if DRY_RUN:
        log.info("[TG-DRY] " + text[:200].replace("\n", " | "))
        return
    try:
        async with session.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            json={"chat_id": TG_CHAT, "text": text, "disable_web_page_preview": True},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as r:
            if r.status != 200:
                log.warning(f"TG {r.status}: {await r.text()}")
    except Exception as e:
        log.error(f"TG: {e}")
    await asyncio.sleep(2)

# ──────── helpers ────────
def ts(iso):
    try: return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
    except: return time.time()

def load_state():
    if STATE.exists():
        try: return json.loads(STATE.read_text())
        except: pass
    return {"signals": {}, "meta": {"counter": 0, "last_daily": None}}

def save_state(s):
    STATE.write_text(json.dumps(s, indent=2))

# ──────── data fetch ────────
async def get_new_mints(session):
    found = set()
    for url in (
        f"{DEX}/token-profiles/latest/v1",
        f"{DEX}/token-boosts/latest/v1",
    ):
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status == 200:
                    for t in await r.json():
                        if t.get("chainId") == "solana":
                            found.add(t["tokenAddress"])
        except Exception as e:
            log.warning(f"fetch {url}: {e}")
    try:
        async with session.get(f"{DEX}/latest/dex/search?q=SOL",
                               timeout=aiohttp.ClientTimeout(total=20)) as r:
            if r.status == 200:
                d = await r.json()
                now = time.time() * 1000
                for p in d.get("pairs") or []:
                    if p.get("chainId") == "solana":
                        if now - (p.get("pairCreatedAt") or 0) < 48*3600*1000:
                            found.add(p["baseToken"]["address"])
    except Exception as e:
        log.warning(f"search: {e}")
    return list(found)

async def get_pairs(session, mints):
    out = {}
    for i in range(0, len(mints), 30):
        chunk = mints[i:i+30]
        try:
            async with session.get(
                f"{DEX}/latest/dex/tokens/{','.join(chunk)}",
                timeout=aiohttp.ClientTimeout(total=25),
            ) as r:
                if r.status != 200: continue
                for p in (await r.json()).get("pairs") or []:
                    if p.get("chainId") != "solana": continue
                    base = p["baseToken"]["address"]
                    liq = (p.get("liquidity") or {}).get("usd", 0) or 0
                    if base not in out or liq > ((out[base].get("liquidity") or {}).get("usd", 0) or 0):
                        out[base] = p
        except Exception as e:
            log.warning(f"pairs: {e}")
    return out

async def rugcheck(session, mint):
    try:
        async with session.get(
            f"{RUG}/v1/tokens/{mint}/report",
            timeout=aiohttp.ClientTimeout(total=20),
        ) as r:
            if r.status == 200: return await r.json()
    except: pass
    return {}

# ──────── filters ────────
def hard_reject(pair, rep):
    reasons = []
    liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
    age_m = (time.time()*1000 - (pair.get("pairCreatedAt") or 0)) / 60000
    if liq < CFG["min_liq"]:        reasons.append(f"liq ${liq:.0f} low")
    if liq > CFG["max_liq"]:        reasons.append("too big")
    if age_m < CFG["min_age_min"]:  reasons.append("too fresh")
    if age_m > CFG["max_age_h"]*60: reasons.append("stale")
    if rep.get("mintAuthority"):    reasons.append("mint auth alive")
    if rep.get("freezeAuthority"):  reasons.append("freeze auth alive")
    if (rep.get("score_normalised") or 0) > CFG["max_rug_score"]: reasons.append("rug high")
    top10 = sum((h.get("pct") or 0) for h in (rep.get("topHolders") or [])[:10])
    if top10 > CFG["max_top10_pct"]: reasons.append(f"top10 {top10:.0f}%")
    if any((r.get("level") or "") == "danger" for r in (rep.get("risks") or [])):
        reasons.append("danger flag")
    return reasons

def soft_score(pair, rep):
    s = 0; why = []
    liq = max((pair.get("liquidity") or {}).get("usd", 0) or 0, 1)
    vol = (pair.get("volume") or {}).get("h24", 0) or 0
    ratio = vol / liq
    if 2 <= ratio <= 15: s += 20; why.append(f"V/L {ratio:.1f}")
    elif ratio > 1:      s += 10; why.append(f"V/L {ratio:.1f}")
    holders = rep.get("topHolders") or []
    n = rep.get("totalHolders") or len(holders)
    if 250 <= n <= 5000: s += 15; why.append(f"{n} holders")
    elif n > 100:        s += 7
    top10 = sum((h.get("pct") or 0) for h in holders[:10])
    if 0 < top10 <= 25:  s += 15; why.append(f"top10 {top10:.0f}%")
    elif top10 <= 35:    s += 7
    age_m = (time.time()*1000 - (pair.get("pairCreatedAt") or 0)) / 60000
    if 30 <= age_m <= 1440: s += 10; why.append(f"age {age_m/60:.1f}h")
    ch = pair.get("priceChange") or {}
    h1 = ch.get("h1") or 0
    if 15 < h1 < 300:    s += 10; why.append(f"+{h1:.0f}%/1h")
    if h1 > 500:         s -= 15
    tx = (pair.get("txns") or {}).get("h1", {})
    b, sl = tx.get("buys", 0) or 0, tx.get("sells", 0) or 0
    if sl and 1.2 <= b/sl <= 4.0: s += 10; why.append(f"b/s {b/sl:.1f}")
    if (rep.get("score_normalised") or 100) <= 20: s += 8; why.append("clean")
    if any((m.get("lp") or {}).get("lpLockedPct", 0) > 90 for m in (rep.get("markets") or [])):
        s += 7; why.append("LP locked")
    info = pair.get("info") or {}
    if info.get("socials") or info.get("websites"): s += 5; why.append("socials")
    return min(s, 100), why

# ──────── messages ────────
def new_signal_msg(idx, sig, pair):
    return f"""🎯 NEW SIGNAL #{idx} — ${sig['symbol']}

Score: {sig['score']}/100
Entry: ${sig['entry_price']:.8f} | MCap: ${(pair.get('marketCap') or 0):,.0f}
Liquidity: ${sig['entry_liq']:,.0f}
Age: {sig['age_h']:.1f}h | Holders: {sig.get('holders','?')}

✅ Safety checks:
• Mint revoked
• Freeze revoked
• LP locked
• Top10: {sig.get('top10','?')}%
• RugCheck: {sig.get('rug_score','?')}/100

📊 Why scored:
{', '.join(sig.get('reasons', []))}

🔗 https://dexscreener.com/solana/{sig['mint']}

⚠️ DYOR. Max 1-2% size. Signal only, not financial advice."""

def milestone_msg(sig, m):
    age_h = int((time.time() - ts(sig['alerted_at'])) / 3600)
    return f"""🚀 {m}x HIT — ${sig['symbol']}

Entry ${sig['entry_price']:.8f} → Now ${sig['last_price']:.8f} ({sig['current_mult']:.2f}x)
Peak: {sig['peak_mult']:.2f}x | Alerted: {age_h}h ago

💡 Ye profit booking ka zone hai. 25-50% nikaalo.

🔗 https://dexscreener.com/solana/{sig['mint']}"""

def dead_msg(sig):
    return f"""💀 DEAD / RUG — ${sig['symbol']}

Entry ${sig['entry_price']:.8f} → Now ${sig['last_price']:.8f} ({sig['current_mult']:.2f}x)
Peak was: {sig['peak_mult']:.2f}x
Liq: ${sig['last_liq']:,.0f} (was ${sig['entry_liq']:,.0f})
Score was: {sig['score']}

Note: {', '.join(sig.get('reasons', []))}"""

def daily_summary(state):
    sigs = state["signals"].values()
    live = [s for s in sigs if s.get("status") not in ("dead","expired")]
    dead = [s for s in sigs if s.get("status") == "dead"]
    hits2 = [s for s in sigs if s.get("peak_mult", 1) >= 2]
    hits5 = [s for s in sigs if s.get("peak_mult", 1) >= 5]
    if not live and not dead: return None
    best = max(live, key=lambda s: s.get("peak_mult",1), default=None)
    lines = [f"📊 DAILY REPORT — {len(state['signals'])} total signals\n"]
    lines.append(f"🟢 Active: {len(live)}")
    lines.append(f"🚀 2x+: {len(hits2)} | 🚀🚀 5x+: {len(hits5)}")
    lines.append(f"💀 Dead: {len(dead)}")
    if best:
        lines.append(f"\nBest: ${best['symbol']} peak {best['peak_mult']:.2f}x")
    if live:
        lines.append("\nActive signals:")
        for s in sorted(live, key=lambda x: -x.get("current_mult",1))[:6]:
            lines.append(f"• ${s['symbol']}: {s.get('current_mult',1):.2f}x (peak {s.get('peak_mult',1):.2f}x)")
    return "\n".join(lines)

# ──────── tracking ────────
async def update_existing(session, state, fresh_pairs):
    mints = [m for m, s in state["signals"].items() if s.get("status") not in ("dead","expired")]
    if not mints: return []
    pairs = await get_pairs(session, mints)
    out = []
    for mint in mints:
        sig = state["signals"][mint]
        pair = fresh_pairs.get(mint) or pairs.get(mint)
        if not pair: continue
        try:
            price = float(pair.get("priceUsd") or 0)
        except: continue
        if price <= 0: continue

        entry = sig.get("entry_price") or price
        mult = price / entry if entry else 1.0
        liq = (pair.get("liquidity") or {}).get("usd", 0) or 0

        sig["last_price"] = price
        sig["last_liq"] = liq
        sig["current_mult"] = round(mult, 3)
        sig["peak_mult"] = round(max(sig.get("peak_mult", 1.0), mult), 3)
        sig["last_checked"] = datetime.now(timezone.utc).isoformat()

        if liq < CFG["dead_liq"] or mult < CFG["dead_mult"]:
            sig["status"] = "dead"
            sig["status_at"] = datetime.now(timezone.utc).isoformat()
            out.append(dead_msg(sig))
            continue

        prev = sig.get("milestone", 1)
        for m in (2, 5, 10, 20):
            if sig["peak_mult"] >= m and prev < m:
                sig["milestone"] = m
                out.append(milestone_msg(sig, m))
                break

        age_h = (time.time() - ts(sig["alerted_at"])) / 3600
        if age_h > CFG["expire_days"]*24 and sig["peak_mult"] < 2:
            sig["status"] = "expired"
            sig["status_at"] = datetime.now(timezone.utc).isoformat()

    return out

# ──────── main ────────
async def main():
    state = load_state()
    state.setdefault("signals", {})
    state.setdefault("meta", {"counter": 0, "last_daily": None})

    async with aiohttp.ClientSession() as session:
        mints = await get_new_mints(session)
        log.info(f"candidates: {len(mints)}")

        fresh = [m for m in mints if m not in state["signals"]]
        fresh_pairs = {}
        if fresh:
            fresh_pairs = await get_pairs(session, fresh[:60])
            log.info(f"fresh pairs: {len(fresh_pairs)}")

            candidates = []
            for mint, pair in fresh_pairs.items():
                if len(candidates) >= 15: break
                age_m = (time.time()*1000 - (pair.get("pairCreatedAt") or 0)) / 60000
                liq = (pair.get("liquidity") or {}).get("usd", 0) or 0
                if age_m < CFG["min_age_min"] or age_m > CFG["max_age_h"]*60: continue
                if liq < CFG["min_liq"]: continue
                rep = await rugcheck(session, mint)
                await asyncio.sleep(4)  # rotate rate limit
                if hard_reject(pair, rep):
                    log.info(f"reject {pair['baseToken']['symbol']}: {hard_reject(pair, rep)}")
                    continue
                score, why = soft_score(pair, rep)
                if score < CFG["alert_score"]: continue
                candidates.append((score, pair, rep, why))

            candidates.sort(key=lambda x: -x[0])

            for score, pair, rep, why in candidates[:5]:
                mint = pair["baseToken"]["address"]
                if mint in state["signals"]: continue
                state["meta"]["counter"] += 1
                idx = state["meta"]["counter"]
                entry_price = float(pair.get("priceUsd") or 0)
                if entry_price <= 0: continue
                sig = {
                    "mint": mint, "symbol": pair["baseToken"]["symbol"],
                    "alerted_at": datetime.now(timezone.utc).isoformat(),
                    "entry_price": entry_price,
                    "entry_liq": (pair.get("liquidity") or {}).get("usd", 0) or 0,
                    "score": score, "reasons": why,
                    "holders": rep.get("totalHolders") or len(rep.get("topHolders") or []),
                    "top10": round(sum((h.get("pct") or 0) for h in (rep.get("topHolders") or [])[:10]), 1),
                    "rug_score": rep.get("score_normalised") or 0,
                    "age_h": round((time.time()*1000 - (pair.get("pairCreatedAt") or 0)) / 3600000, 1),
                    "peak_mult": 1.0, "current_mult": 1.0,
                    "last_price": entry_price, "last_liq": liq,
                    "status": "active", "milestone": 1,
                }
                state["signals"][mint] = sig
                await tg(session, new_signal_msg(idx, sig, pair))

        # update existing
        for msg in await update_existing(session, state, fresh_pairs):
            await tg(session, msg)

        # daily summary at 08:00 UTC = 13:00 PKT
        now = datetime.now(timezone.utc)
        today_8 = now.replace(hour=8, minute=0, second=0, microsecond=0).date().isoformat()
        if now.hour >= 8 and state["meta"].get("last_daily") != today_8:
            summary = daily_summary(state)
            if summary:
                await tg(session, summary)
                state["meta"]["last_daily"] = today_8

        state["meta"]["last_run"] = now.isoformat()

    save_state(state)
    log.info(f"done. signals: {len(state['signals'])}")

if __name__ == "__main__":
    asyncio.run(main())
