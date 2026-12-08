"""Read-only portfolio reviews from persisted daily advice and cash ledgers."""
import json
from collections import Counter
from datetime import date, datetime

import candidate_diagnostics as diagnostics
from core_satellite import equity
from exchange_calendar import previous_day, next_regular_day, regular_bounds


def plans(conn, key):
    rows = conn.execute("""SELECT p.due,p.signal_day,p.created,p.phase,p.advice,p.open_fills,
        CASE WHEN p.phase='open' THEN p.opened_books END AS open_books,d.fills
        FROM candidate_plans p LEFT JOIN candidate_days d ON d.portfolio=p.portfolio AND d.day=p.due
        WHERE p.portfolio=? ORDER BY p.due DESC""", (key,))
    result = []
    for row in rows:
        rec = dict(row)
        for field in ("advice", "fills", "open_fills", "open_books"):
            if rec[field] is not None:
                rec[field] = json.loads(rec[field])
        opening, _ = regular_bounds(date.fromisoformat(rec["due"]))
        rec["before_open"] = datetime.fromisoformat(rec["created"]).timestamp() < opening and rec["phase"] != "rebuilt"
        result.append(rec)
    return result


def period_keys(day):
    year, week, _ = day.isocalendar()
    return {"day": day.isoformat(), "week": f"{year}-W{week:02d}", "month": day.strftime("%Y-%m")}


def periods(conn, key):
    rows = iter(conn.execute("""SELECT d.day,d.equity,d.books,d.fills,p.advice,p.open_fills FROM candidate_days d
        LEFT JOIN candidate_plans p ON p.portfolio=d.portfolio AND p.due=d.day
        WHERE d.portfolio=? ORDER BY d.day""", (key,)))
    seed = next(rows, None)
    grouped = {kind: {} for kind in ("day", "week", "month")}
    if seed:
        previous = seed["equity"]
        previous_legs = {s: equity(b) for s, b in json.loads(seed["books"]).items()}
        for row in rows:
            day = date.fromisoformat(row["day"])
            following = period_keys(next_regular_day(day))
            end = row["equity"]
            fills = json.loads(row["fills"])
            legs = {s: equity(b) for s, b in json.loads(row["books"]).items()}
            matched = planned = extra = 0
            comparable = row["advice"] is not None and row["open_fills"] is not None
            if comparable:
                def sides(fills):
                    return Counter((f["sleeve"], f["ticker"], f["side"]) for f in fills)
                expected = sides(json.loads(row["advice"])["fills"])
                executed = sides(json.loads(row["open_fills"]))
                planned, matched, extra = expected.total(), (expected & executed).total(), (executed - expected).total()
            for kind, label in period_keys(day).items():
                group = grouped[kind].get(label)
                if group is None:
                    group = dict(period=label, first=row["day"], start_cents=previous, high=previous, drawdown_pct=0,
                                 sleeve_start=previous_legs, matched=0, planned=0, additional=0, comparable_days=0, buy_count=0, sell_count=0, fees_cents=0, days=0)
                    grouped[kind][label] = group
                group["high"] = max(group["high"], end)
                group["drawdown_pct"] = max(group["drawdown_pct"], 100 * (1 - end / group["high"]))
                group["buy_count"] += sum(f["side"] == "buy" for f in fills)
                group["sell_count"] += sum(f["side"] == "sell" for f in fills)
                group["fees_cents"] += sum(f["fee"] for f in fills)
                group["comparable_days"] += int(comparable)
                group["matched"] += matched
                group["planned"] += planned
                group["additional"] += extra
                group["days"] += 1
                group.update(last=row["day"], complete=following[kind] != label, end_cents=end,
                             pnl_cents=end-group["start_cents"], return_pct=100*(end/group["start_cents"]-1),
                             sleeve_pnl_cents={s: v-group["sleeve_start"][s] for s,v in legs.items()},
                             sleeve_weight_pct={s: 100*v/end if end else 0 for s,v in legs.items()})
            previous, previous_legs = end, legs
    for collection in grouped.values():
        for group in collection.values():
            del group["high"], group["sleeve_start"]
    for label, group in grouped["month"].items():
        cached = conn.execute("SELECT summary FROM research_months WHERE portfolio=? AND month=? AND through=?",
                              (key,label,group["last"])).fetchone()
        group["bias"] = json.loads(cached[0]) if cached else diagnostics.attribution(conn, key, label)
    return {k: list(reversed(v.values())) for k, v in grouped.items()}


def evidence(conn, key, kind, label, weights):
    if kind not in ("plan", "day", "week", "month"):
        raise ValueError("请选择每日建议或日、周、月复盘")
    meta = {"组合": key, "周期": kind, "期间": label, "初始子策略权重百分比": weights}
    if kind == "plan":
        first = last = label
        packet = {"P1": meta}
    else:
        review = next((r for r in periods(conn, key)[kind] if r["period"] == label), None)
        if not review:
            raise ValueError("所选期间暂无已结算的模拟账本")
        first, last = review["first"], review["last"]
        packet = {"P1": meta, "R1": review}
    close = conn.execute("SELECT day,books,equity FROM candidate_days WHERE portfolio=? AND day<=? ORDER BY day DESC LIMIT 1",
                         (key, previous_day(date.fromisoformat(label)).isoformat() if kind=="plan" else last)).fetchone()
    if close:
        cutoff = regular_bounds(date.fromisoformat(label))[0] if kind=="plan" else None
        packet["C1"] = diagnostics.report(conn,key,close["day"],json.loads(close["books"]),close["equity"],cutoff)
    matching = [r for r in plans(conn, key) if first <= r["due"] <= last]
    if kind == "plan" and not matching:
        raise ValueError("等待完整的每日建议保存后再生成解读")
    if kind in ("week", "month"):
        packet["D1"] = [{"日期": e["due"], "开盘前留存": e["before_open"], "建议笔数": len(e["advice"]["fills"]),
                         "成交笔数": len(e["fills"] or [])} for e in matching]
        return packet
    for i, entry in enumerate(matching, 1):
        def orders(fills):
            return [dict(标的=f["ticker"], 子策略=f["sleeve"], 方向=f["side"], 股数=f["qty"],
                         成交价美元=f["price"], fee_cents=f["fee"], 理由=f["reason"]) for f in fills]
        packet[f"D{i}"] = dict(交易日=entry["due"], 信号日=entry["signal_day"], 开盘前留存=entry["before_open"],
                               阶段=entry["phase"], 引擎判断=entry["advice"]["legs"],
                               建议=orders(entry["advice"]["fills"]),
                               模拟成交=orders(entry["fills"] or entry["open_fills"] or []))
    return packet
