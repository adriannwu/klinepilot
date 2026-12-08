"""Persist paired portfolio decisions, fills and end-of-session marks in market_review.db."""

import json
import sqlite3
from contextlib import closing
from datetime import date, datetime

import core_satellite as engine
from double7_account import fetch_dividends, fetch_splits
from exchange_calendar import NY, next_regular_day, regular_bounds

TABLES = ("satellite_plans", "satellite_books", "satellite_fills", "satellite_nav")


def next_required(db_path):
    if db_path.is_file():
        with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as conn:
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='satellite_plans'"
            ).fetchone():
                return conn.execute(
                    "SELECT COALESCE(MIN(CASE WHEN phase!='closed' THEN due END),MAX(due)) "
                    "FROM satellite_plans"
                ).fetchone()[0]
    return None


def init(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS satellite_plans(
            day TEXT PRIMARY KEY, due TEXT UNIQUE NOT NULL, terms TEXT NOT NULL, created TEXT NOT NULL,
            phase TEXT NOT NULL, note TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS satellite_books(model TEXT PRIMARY KEY, account TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS satellite_fills(
            id INTEGER PRIMARY KEY, model TEXT NOT NULL, day TEXT NOT NULL, detail TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS satellite_fills_model ON satellite_fills(model,id);
        CREATE TABLE IF NOT EXISTS satellite_nav(
            model TEXT,day TEXT,equity INTEGER NOT NULL,PRIMARY KEY(model,day));
        CREATE TABLE IF NOT EXISTS satellite_actions(
            ticker TEXT PRIMARY KEY, through_day TEXT NOT NULL, events TEXT NOT NULL);
    """)


def actions_for(conn, symbols, day, today):
    actions = {}
    for s in sorted(symbols):
        row = conn.execute(
            "SELECT through_day,events FROM satellite_actions WHERE ticker=?", (s,)
        ).fetchone()
        if row is None or row[0] < day:
            events = {}
            for d, n, denom in fetch_splits(s):
                events.setdefault(d, {})["split"] = n / denom
            for d, amount in fetch_dividends(s):
                events.setdefault(d, {})["dividend"] = amount
            with conn:
                conn.execute(
                    "INSERT INTO satellite_actions VALUES(?,?,?) ON CONFLICT(ticker) DO UPDATE SET "
                    "through_day=excluded.through_day,events=excluded.events WHERE excluded.through_day>=through_day",
                    (s, today, json.dumps(events)),
                )
        else:
            events = json.loads(row[1])
        if day in events:
            actions[s] = events[day]
    return actions


def sync(conn, market, cfg, now=None, get_actions=actions_for):
    now = now or datetime.now(NY)
    init(conn)
    if not market or "confirmed" not in market:
        return
    confirmed = market["confirmed"]
    stamp = now.isoformat(timespec="seconds")
    while True:
        pending = conn.execute(
            "SELECT * FROM satellite_plans WHERE phase!='closed' ORDER BY day LIMIT 1"
        ).fetchone()
        if pending is None:
            last = conn.execute("SELECT MAX(due) FROM satellite_plans").fetchone()[0]
            day = last or confirmed
            signal = market["signals"].get(day)
            if not signal:
                if last and last <= confirmed:
                    with conn:
                        conn.execute(
                            "UPDATE satellite_plans SET note=? WHERE due=?",
                            ("等待补齐 " + last + " 收盘排名", last),
                        )
                return
            due = next_regular_day(date.fromisoformat(day))
            opening, _ = regular_bounds(due)
            # Start both new accounts on an actionable close. Never backdate inception.
            if not last and now.timestamp() >= opening:
                return
            plan = engine.terms(signal, due.isoformat(), cfg)
            plan["rebuilt"] = now.timestamp() >= opening
            with conn:
                conn.execute(
                    "INSERT OR IGNORE INTO satellite_plans VALUES(?,?,?,?,?,?)",
                    (
                        day,
                        plan["due"],
                        json.dumps(plan),
                        stamp,
                        "pending",
                        "等待下一交易日开盘",
                    ),
                )
                for model in engine.MODELS:
                    conn.execute(
                        "INSERT OR IGNORE INTO satellite_books VALUES(?,?)",
                        (
                            model,
                            json.dumps(engine.account(round(cfg["capital_usd"] * 100))),
                        ),
                    )
            continue
        plan = json.loads(pending["terms"])
        due, phase = plan["due"], pending["phase"]
        opening, _ = regular_bounds(date.fromisoformat(due))
        if now.timestamp() < opening or (phase == "open" and due > confirmed):
            return
        bars = market["bars"].get(due, {})
        try:
            books = {
                r[0]: json.loads(r[1])
                for r in conn.execute("SELECT model,account FROM satellite_books")
            }
            if phase == "pending":
                opens = {s: b["open"] for s, b in bars.items()}
                needed = set.union(
                    *(engine.required_prices(b, plan, m) for m, b in books.items())
                )
                if missing := needed - opens.keys():
                    raise ValueError("等待开盘价 " + ", ".join(sorted(missing)))
                actions = get_actions(
                    conn, needed, due, now.astimezone(NY).date().isoformat()
                )
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                if (
                    conn.execute(
                        "SELECT phase FROM satellite_plans WHERE day=?", (plan["day"],)
                    ).fetchone()[0]
                    != phase
                ):
                    continue
                for model, book in books.items():
                    if phase == "pending":
                        fills = engine.process_open(book, plan, model, opens, actions)
                    else:
                        fills = engine.process_close(book, plan, bars)
                        conn.execute(
                            "INSERT INTO satellite_nav VALUES(?,?,?)",
                            (model, due, engine.equity(book)),
                        )
                    conn.execute(
                        "UPDATE satellite_books SET account=? WHERE model=?",
                        (json.dumps(book), model),
                    )
                    conn.executemany(
                        "INSERT INTO satellite_fills(model,day,detail) VALUES(?,?,?)",
                        [
                            (model, due, json.dumps(f, ensure_ascii=False))
                            for f in fills
                        ],
                    )
                state, note = (
                    ("open", "已核算开盘，等待收盘核验止损")
                    if phase == "pending"
                    else ("closed", "已完成收盘核验")
                )
                conn.execute(
                    "UPDATE satellite_plans SET phase=?,note=? WHERE day=?",
                    (state, note, plan["day"]),
                )
        except (OSError, ValueError) as exc:
            with conn:
                conn.execute(
                    "UPDATE satellite_plans SET note=? WHERE day=? AND phase=?",
                    (str(exc), plan["day"], phase),
                )
            return


def preview(book, plan, model):
    held = set(book["positions"]) - engine.FUNDS
    blocked = set(plan["below_ema"])
    active = not plan["use_sma200_gate"] or plan["gate"]
    wanted = held - blocked if active else set()
    if active and plan["weekly"]:
        wanted = set(
            engine.selected(
                plan["ranking"],
                held,
                plan["satellite_slots"],
                3 if model == "buffer" else 0,
                blocked,
            )
        )
    parts = []
    if plan["quarter"] or not book.get("started"):
        parts.append("按净值配置 VOO")
    if held - wanted:
        parts.append("预计卖出 " + "、".join(sorted(held - wanted)))
    if wanted - held:
        parts.append("候选买入 " + "、".join(sorted(wanted - held)))
    if active and plan["weekly"] and wanted & held:
        parts.append("留仓核对权重 " + "、".join(sorted(wanted & held)))
    return (
        "开盘计划 · "
        + ("；".join(parts) or "维持持仓")
        + "。跳空止损优先，股数和 SHY 停泊金额按开盘价核算。"
    )


def view(conn, capital):
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE name='satellite_books'"
    ).fetchone():
        rows = []
    else:
        rows = conn.execute("SELECT model,account FROM satellite_books").fetchall()
    plans = (
        conn.execute(
            "SELECT * FROM satellite_plans ORDER BY day DESC LIMIT 1"
        ).fetchone()
        if rows
        else None
    )
    start = (
        conn.execute("SELECT MIN(day) FROM satellite_plans").fetchone()[0]
        if rows
        else None
    )
    result = {}
    for model in engine.MODELS:
        book = next(
            (json.loads(row[1]) for row in rows if row[0] == model),
            engine.account(capital),
        )
        positions = []
        for s, p in book["positions"].items():
            positions.append(
                {
                    "ticker": s,
                    "qty": p["qty"],
                    "cost_price": p["cost"],
                    "last_price": p["mark"],
                    "market_cents": round(p["qty"] * p["mark"] * 100),
                    "pnl_cents": round((p["mark"] - p["cost"]) * p["qty"] * 100),
                }
            )
        trades = (
            [
                json.loads(r[0])
                for r in conn.execute(
                    "SELECT detail FROM satellite_fills WHERE model=? ORDER BY id DESC LIMIT 30",
                    (model,),
                )
            ]
            if rows
            else []
        )
        result[model] = {
            "positions": positions,
            "trades": trades,
            "capital_cents": book["capital"],
            "cash_cents": book["cash"],
            "pnl_cents": engine.equity(book) - book["capital"],
            "equity_cents": engine.equity(book),
            "fees": book["fees"],
            "closed": book.get("closed", 0),
            "wins": book.get("wins", 0),
            "drawdown_pct": book.get("drawdown_pct"),
            "dividends": book["dividends"],
            "started_on": start,
            "waiting": not plans,
            "last_signal_day": plans["day"] if plans else None,
            "status": f"{plans['due']} · {plans['note']}"
            if plans
            else "等待可执行的收盘计划",
        }
        if plans and plans["phase"] == "pending":
            result[model]["preview"] = preview(book, json.loads(plans["terms"]), model)
        if plans and json.loads(plans["terms"]).get("rebuilt"):
            result[model]["status"] += " · 历史补算"
    return result
