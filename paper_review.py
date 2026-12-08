"""Prospective regular-session paper fills and paired exit reviews in local SQLite."""

import datetime as dt
import json
import math
from collections import defaultdict
from zoneinfo import ZoneInfo
from exchange_calendar import regular_bounds

NY = ZoneInfo("America/New_York")
SETUPS = ("开盘区间突破ORB", "关键位回踩", "极值背离反抽", "阻力受阻空")


def init(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS paper_opportunity(
            day TEXT NOT NULL,ticker TEXT NOT NULL,setup TEXT NOT NULL,round INTEGER NOT NULL,
            live_target INTEGER NOT NULL,terms TEXT NOT NULL,frozen_at TEXT NOT NULL,
            result TEXT,PRIMARY KEY(day,ticker));
        CREATE INDEX IF NOT EXISTS paper_waiting ON paper_opportunity(ticker,day) WHERE result IS NULL;
        CREATE TABLE IF NOT EXISTS paper_round(
            setup TEXT NOT NULL,round INTEGER NOT NULL,live_target INTEGER NOT NULL,
            next_target INTEGER NOT NULL,reviewed_at TEXT NOT NULL,review TEXT NOT NULL,
            PRIMARY KEY(setup,round));
    """)


def freeze(conn, plan, source_day, now, volume_ratio):
    day = dt.date.fromisoformat(plan["plan_date"])
    opening = dt.datetime.combine(day, dt.time(9, 30), NY)
    _, close_ts = regular_bounds(dt.date.fromisoformat(source_day))
    if not close_ts:
        return
    source_close = dt.datetime.fromtimestamp(close_ts, NY)
    if not source_close <= now < opening or plan["setup_type"] not in SETUPS:
        return
    if plan.get("requested_at", now) < source_close + dt.timedelta(minutes=15):
        return
    gated_short = plan["setup_type"] == SETUPS[3]
    if gated_short and (plan.get("bias"), plan.get("grade"), plan.get("status")) != ("空", "B", "待触发"):
        return
    prior = conn.execute(
        "SELECT round,next_target FROM paper_round WHERE setup=? ORDER BY round DESC LIMIT 1",
        (plan["setup_type"],),
    ).fetchone()
    low, high = map(float, plan["entry_zone"].split("-"))
    terms = {
        "entry_low": low,
        "entry_high": high,
        "stop": plan["stop_loss"],
        "target1": plan["target_1"],
        "target2": plan["target_2"],
        "volume_ratio": volume_ratio,
        "capital": 10000,
        "per_order": 1,
        "slippage_bps": 2,
        "sell_fee_bps": 1,
        "protocol": 1,
        "source_day": source_day,
        "source_receipts": plan.get("source_receipts", {}),
    }
    if gated_short:
        terms["short_position_scale"] = min(.25, max(0, plan.get("short_position_scale", .25)))
    conn.execute(
        """INSERT INTO paper_opportunity(day,ticker,setup,round,live_target,terms,frozen_at)
                    VALUES(?,?,?,?,?,?,?) ON CONFLICT(day,ticker) DO NOTHING""",
        (
            day.isoformat(),
            plan["ticker"],
            plan["setup_type"],
            prior[0] + 1 if prior else 1,
            prior[1] if prior else 1,
            json.dumps(terms),
            now.isoformat(),
        ),
    )


def session_bars(bars, day):
    values = sorted(
        (
            b
            for b in bars
            if b["date"] == day
            and b.get("session_start", 0) <= b["ts"] < b.get("session_end", 0)
        ),
        key=lambda b: b["ts"],
    )
    if not values:
        return []
    start, end = values[0]["session_start"], values[0]["session_end"]
    if any(
        not all(
            math.isfinite(b[k]) and b[k] > 0
            for k in ("open", "high", "low", "close", "volume")
        )
        or b["low"] > min(b["open"], b["close"])
        or b["high"] < max(b["open"], b["close"])
        for b in values
    ):
        return []
    if [b["ts"] for b in values] != list(range(start, end, 900)):
        return []
    return values


def triggered(setup, bars, index, terms, vix):
    b, prev = bars[index], bars[index - 1]
    lo, hi = terms["entry_low"], terms["entry_high"]
    mean_vol = sum(x["volume"] for x in bars[:index]) / index
    volume = mean_vol > 0 and b["volume"] >= terms["volume_ratio"] * mean_vol
    if setup == SETUPS[0]:
        return volume and b["close"] >= max(lo, bars[0]["high"])
    if setup == SETUPS[1]:
        return (
            lo <= b["low"] <= hi
            and b["close"] > b["open"]
            and prev["close"] < prev["open"]
            and b["open"] <= prev["close"]
            and b["close"] >= prev["open"]
        )
    if setup == SETUPS[2]:
        # Two confirmed local price troughs with a higher 14-change RSI at the second.
        def rsi(i):
            closes = [x["close"] for x in bars[i - 14 : i + 1]]
            delta = [y - x for x, y in zip(closes, closes[1:])]
            total = sum(abs(x) for x in delta)
            return sum(max(0, x) for x in delta) / total if total else 0.5

        troughs = [
            i
            for i in range(14, index)
            if bars[i]["low"] < bars[i - 1]["low"]
            and bars[i]["low"] < bars[i + 1]["low"]
        ]
        if len(troughs) < 2 or troughs[-1] != index - 1:
            return False
        i, j = troughs[-2:]
        return (
            lo <= bars[j]["low"] <= hi
            and bars[j]["low"] < bars[i]["low"]
            and rsi(j) > rsi(i)
            and vix[b["ts"]] < vix[prev["ts"]]
        )
    wick = b["high"] - max(b["open"], b["close"])
    return (
        volume
        and lo <= b["high"] <= hi
        and wick >= (b["high"] - b["low"]) / 2
        and b["close"] < b["open"]
    )


def position_size(entry, short, terms):
    entry_bps = terms["slippage_bps"] + (terms["sell_fee_bps"] if short else 0)
    affordable = math.floor(
        (terms["capital"] - terms["per_order"]) / (entry * (1 + entry_bps / 10000))
    )
    if short and "short_position_scale" in terms:
        cap = terms["capital"] * min(.25, max(0, terms["short_position_scale"]))
        return min(affordable, math.floor(cap / entry),
                   math.floor(cap * .01 / max(.01, terms["stop"] - entry)))
    return affordable


def short_resistance_summary(conn):
    setup = SETUPS[3]
    summary = dict(total=0, settled=0, pending=0, wins=0, losses=0,
                   win_rate_pct=0.0, total_r=0.0, current_round=1, live_target=1)
    recent = []
    fills = 0
    if conn is None:
        return {"summary": summary, "recent_trades": recent, "filled_count": fills}
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE name IN ('paper_opportunity','paper_round')")}
    if "paper_round" in tables:
        prior = conn.execute(
            "SELECT round,next_target FROM paper_round WHERE setup=? ORDER BY round DESC LIMIT 1", (setup,)
        ).fetchone()
        if prior:
            summary.update(current_round=prior[0] + 1, live_target=prior[1])
    if "paper_opportunity" in tables:
        for day, ticker, round_no, target, terms, result in conn.execute(
            """SELECT day,ticker,round,live_target,terms,result FROM paper_opportunity
               WHERE setup=? ORDER BY day DESC,ticker""", (setup,)
        ):
            summary["total"] += 1
            if round_no >= summary["current_round"]:
                summary.update(current_round=round_no, live_target=target)
            receipt = json.loads(result) if result is not None else {}
            state = receipt.get("state", "pending")
            summary["pending" if result is None else "settled"] += 1
            outcome = receipt.get(str(target), {}) if state == "filled" else {}
            pnl_r = outcome.get("net_r")
            if pnl_r is not None:
                fills += 1
                summary["wins"] += pnl_r > 0
                summary["losses"] += pnl_r < 0
                summary["total_r"] += pnl_r
            if len(recent) < 10:
                plan = json.loads(terms)
                lo, hi = plan.get("entry_low"), plan.get("entry_high")
                recent.append(dict(day=day, ticker=ticker, grade="B",
                                   entry_zone=f"{lo:.2f}-{hi:.2f}" if lo is not None and hi is not None else None,
                                   result=state, pnl_r=pnl_r, exit_reason=outcome.get("reason")))
        summary["win_rate_pct"] = round(summary["wins"] / fills * 100, 2) if fills else 0.0
        summary["total_r"] = round(summary["total_r"], 4)
    return {"summary": summary, "recent_trades": recent, "filled_count": fills}


def exit_fill(bars, entry, stop, target, short, terms, *, partial_target=None, force_price=None):
    qty = position_size(entry, short, terms)
    price, reason = (bars[-1]["close"], "收盘") if force_price is None else (force_price, "尾盘强平")
    remaining = qty
    partial = None
    active_stop = stop
    for b in bars:
        if b["high"] >= active_stop if short else b["low"] <= active_stop:
            price = max(active_stop, b["open"]) if short else min(active_stop, b["open"])
            reason = "止损"
            # A limit already marketable at the open precedes the intrabar stop.
            if b["open"] <= target if short else b["open"] >= target:
                price, reason = target, "止盈"
            break
        if b["low"] <= target if short else b["high"] >= target:
            price, reason = target, "止盈"
            if partial_target is not None and partial is None and qty >= 2:
                partial = (qty // 2, partial_target)
                remaining -= partial[0]
            break
        if partial_target is not None and partial is None and qty >= 2 and b["low"] <= partial_target:
            partial = (qty // 2, partial_target)
            remaining -= partial[0]
            active_stop = entry
    exit_amount = remaining * price + (partial[0] * partial[1] if partial else 0)
    costs = (
        (3 if partial else 2) * terms["per_order"]
        + (qty * entry + exit_amount) * terms["slippage_bps"] / 10000
        + (qty * entry if short else exit_amount) * terms["sell_fee_bps"] / 10000
    )
    gross = qty * entry - exit_amount if short else exit_amount - qty * entry
    initial_risk = abs(entry - stop) * qty
    return {
        "exit": price,
        "reason": reason,
        "shares": qty,
        "gross": round(gross, 4),
        "fees": round(costs, 4),
        "net": round(gross - costs, 2),
        "stress": round(gross - 2 * costs, 2),
        "gross_r": round(gross / initial_risk, 4) if initial_risk else None,
        "net_r": round((gross - costs) / initial_risk, 4) if initial_risk else None,
        **({"partial": {"shares": partial[0], "exit": partial[1]}} if partial else {}),
    }


def evaluate(setup, bars, terms, vix_bars):
    vix = {
        b["ts"]: b["close"]
        for b in vix_bars
        if math.isfinite(b["close"]) and b["close"] > 0
    }
    if not bars or (setup == SETUPS[2] and any(b["ts"] not in vix for b in bars)):
        return None
    short = setup == SETUPS[3]
    gated_short = short and "short_position_scale" in terms
    # With 15m bars, use the last candle's opening print as the pre-close proxy.
    cutoff = len(bars) - 1 if gated_short else len(bars)
    for i in range(1, len(bars) - 1):
        if not triggered(setup, bars, i, terms, vix):
            continue
        entry = bars[i + 1]["open"]
        if gated_short and (i + 1 >= cutoff or not terms["entry_low"] <= entry <= terms["entry_high"]):
            continue
        stop, t1, t2 = terms["stop"], terms["target1"], terms["target2"]
        valid = max(t1, t2) < entry < stop if short else stop < entry < min(t1, t2)
        if not valid or entry <= 0 or position_size(entry, short, terms) < 1:
            continue
        return {
            "state": "filled",
            "entry": entry,
            "at": bars[i + 1]["ts"],
            "1": exit_fill(bars[i + 1 : cutoff], entry, stop, t1, short, terms,
                           force_price=bars[-1]["open"] if gated_short else None),
            "2": exit_fill(bars[i + 1 : cutoff], entry, stop, t2, short, terms,
                           partial_target=t1 if gated_short else None,
                           force_price=bars[-1]["open"] if gated_short else None),
        }
    return {"state": "no_trigger"}


def settle(conn, ticker, bars, vix, now):
    rows = conn.execute(
        """SELECT day,setup,terms FROM paper_opportunity
                           WHERE ticker=? AND result IS NULL ORDER BY day""",
        (ticker,),
    ).fetchall()
    for day, setup, terms in rows:
        age = (now.astimezone(NY).date() - dt.date.fromisoformat(day)).days
        samples = session_bars(bars, day)
        if age < 0 or (
            age == 0
            and (not samples or now.timestamp() < samples[-1]["session_end"] + 900)
        ):
            continue
        asset_times = {b["ts"] for b in samples}
        context = (
            [b for b in vix if b["ts"] in asset_times] if setup == SETUPS[2] else []
        )
        result = (
            evaluate(setup, samples, json.loads(terms), context) if age <= 7 else None
        )
        if result is None and age <= 7:
            continue
        receipt = {
            **(result or {"state": "missing"}),
            "bars": samples,
            "vix": context,
            "checked_at": now.isoformat(),
        }
        conn.execute(
            "UPDATE paper_opportunity SET result=? WHERE day=? AND ticker=? AND result IS NULL",
            (json.dumps(receipt), day, ticker),
        )


def review(conn, now):
    for setup in SETUPS:
        prior = conn.execute(
            "SELECT coalesce(max(round),0) FROM paper_round WHERE setup=?", (setup,)
        ).fetchone()[0]
        rows = conn.execute(
            """SELECT day,live_target,result FROM paper_opportunity
                               WHERE setup=? AND round=? ORDER BY day,ticker""",
            (setup, prior + 1),
        ).fetchall()
        if len({r[0] for r in rows}) < 30 or any(r[2] is None for r in rows):
            continue
        current, results = (
            rows[0][1],
            [(day, json.loads(receipt)) for day, _, receipt in rows],
        )
        missing = sum(r["state"] == "missing" for _, r in results)
        pairs = [(day, r) for day, r in results if r["state"] == "filled"]

        def book(target):
            fills = [r[str(target)] for _, r in pairs]
            days = defaultdict(float)
            for (day, _), f in zip(pairs, fills):
                days[day] += f["net"]
            equity = peak = drawdown = 0
            for pnl in days.values():
                equity += pnl
                peak = max(peak, equity)
                drawdown = max(drawdown, peak - equity)
            return {
                "wins": sum(f["net"] > 0 for f in fills),
                "net": round(equity, 2),
                "stress": round(sum(f["stress"] for f in fills), 2),
                "drawdown": round(drawdown, 2),
                "daily": days,
            }

        base, candidate = book(current), book(3 - current)
        differences = [candidate["daily"][d] - v for d, v in base["daily"].items()]
        checks = {
            "coverage": not missing and len(pairs) >= 30 and len(differences) >= 15,
            "win_count": candidate["wins"] >= base["wins"],
            "net": candidate["net"] > max(0, base["net"]),
            "stress": candidate["stress"] > max(0, base["stress"]),
            "drawdown": candidate["drawdown"] <= base["drawdown"],
            "without_best_day": sum(differences) - max(differences, default=0) > 0,
        }
        evidence = {
            "checks": checks,
            "trades": len(pairs),
            "missing": missing,
            "no_trigger": len(rows) - len(pairs) - missing,
            "baseline": base,
            "candidate": candidate,
        }
        conn.execute(
            "INSERT INTO paper_round VALUES(?,?,?,?,?,?)",
            (
                setup,
                prior + 1,
                current,
                3 - current if all(checks.values()) else current,
                now.isoformat(),
                json.dumps(evidence),
            ),
        )
