"""Durable end-of-session snapshots of recorded signals, fills and operations."""
import json
import sqlite3
from contextlib import closing
from datetime import date, datetime, time, timedelta

from exchange_calendar import NY, is_regular_day, last_close, previous_day
from strategy_names import RESEARCH_NAMES, TAB_NAMES, WEEKLY_ACCOUNT_NAMES

DB = "close_summary.db"
ROTATIONS = {"double7": "market_review.db", "a3": "a3_review.db", "a3_2x": "a3_2x_review.db"}
FILLS = (
    ("market_review.db", "satellite_fills"),
    ("monthly_momentum.db", "mm_fills"),
    ("donchian_turtle.db", "dt_fills"),
)
STRATEGY_LABELS = {
    **TAB_NAMES,
    "donchian_pure": TAB_NAMES["donchian"],
    "monthly_ew": RESEARCH_NAMES["mm_ew_40_60"],
    "monthly_invvol": RESEARCH_NAMES["mm_invvol_40_60"],
    **WEEKLY_ACCOUNT_NAMES,
    "legacy": TAB_NAMES["portfolio"] + "（历史规则）",
}
SLEEVE_LABELS = {
    "a3": TAB_NAMES["a3"],
    "l2": TAB_NAMES["a3_2x"],
    "monthly": RESEARCH_NAMES["mm_ew_40_60"],
    "turtle": TAB_NAMES["donchian"],
}


def connect(directory):
    conn = sqlite3.connect(directory / DB, timeout=5)
    conn.execute("""CREATE TABLE IF NOT EXISTS close_summaries(
        day TEXT PRIMARY KEY, updated_at TEXT NOT NULL, snapshot TEXT NOT NULL)""")
    conn.execute("CREATE TABLE IF NOT EXISTS close_summary_schedule(id INTEGER PRIMARY KEY, last_day TEXT NOT NULL)")
    return conn


def snapshot(directory, day):
    key = day.isoformat()
    start, end = (int(datetime.combine(d, time.min, NY).timestamp()) for d in (day, day + timedelta(days=1)))
    report = dict(signals=[], fills=[], pushes=[], jobs=[], unavailable=[])

    def fetch(filename, table, sql, params):
        path = directory / filename
        try:
            with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as conn:
                conn.row_factory = sqlite3.Row
                return [dict(row) for row in conn.execute(sql, params)]
        except sqlite3.Error:
            report["unavailable"].append(table)
            return []

    def add(bucket, strategy, row, **fields):
        if row.get("side") in ("buy", "sell"):
            report[bucket].append(dict(strategy=strategy, **{k: row.get(k) for k in
                ("side", "ticker", "qty", "price", "reason")}, **fields))

    for row in fetch("market_review.db", "momentum_signals", """SELECT ticker,side,price,reason,delivery
            FROM momentum_signals WHERE session=? ORDER BY observed_at,id""", (key,)):
        add("signals", "纳指动量", row, delivery=row["delivery"], due=key)
    for strategy, database in ROTATIONS.items():
        for row in fetch(database, "double7_switches:" + strategy, """SELECT signal_day,due,sell,buy,
                recorded_at,buy_open,sell_open FROM double7_switches
                WHERE signal_day=? OR due=? ORDER BY due""", (key, key)):
            for side in ("sell", "buy"):
                ticker = row[side]
                if ticker == "CASH":
                    continue
                if row["signal_day"] == key:
                    add("signals", TAB_NAMES[strategy], dict(side=side, ticker=ticker), due=row["due"])
                if row["due"] == key and row["recorded_at"] and row[side + "_open"] is not None:
                    add("fills", TAB_NAMES[strategy], dict(side=side, ticker=ticker, price=row[side + "_open"]))
    for database, table in FILLS:
        for row in fetch(database, table, f"SELECT model,detail FROM {table} WHERE day=? ORDER BY id", (key,)):
            name = row["model"]
            fill = json.loads(row["detail"])
            add("fills", name, fill)
            if fill.get("signal_day") == key:
                add("signals", name, fill, due=key)

    for row in fetch("candidate_portfolios.db", "candidate_plans", """SELECT p.portfolio,p.signal_day,p.due,
            p.advice,p.open_fills,d.fills FROM candidate_plans p LEFT JOIN candidate_days d
            ON d.portfolio=p.portfolio AND d.day=p.due WHERE p.signal_day=? OR p.due=?
            ORDER BY p.due,p.portfolio""", (key, key)):
        label = TAB_NAMES.get(row["portfolio"], row["portfolio"])
        if row["signal_day"] == key:
            for order in json.loads(row["advice"]).get("fills", []):
                add("signals", label, order, due=row["due"], sleeve=order.get("sleeve"))
        if row["due"] == key:
            for fill in json.loads(row["fills"] or row["open_fills"] or "[]"):
                add("fills", label, fill, sleeve=fill.get("sleeve"))

    for bucket, table, stamp, columns in (
        ("pushes", "push_delivery_log", "created_at", "id,created_at,title,channel,status,message,detail"),
        ("jobs", "job_runs_log", "finished_at", "id,finished_at,job_type,status,summary,error"),
    ):
        report[bucket] = fetch("market_review.db", table,
            f"SELECT {columns} FROM {table} WHERE unixepoch({stamp})>=? AND unixepoch({stamp})<? ORDER BY id",
            (start, end))
    return report


def update(directory, now):
    latest = last_close(now)
    with closing(connect(directory)) as conn:
        checkpoint = conn.execute("SELECT last_day FROM close_summary_schedule WHERE id=1").fetchone()
        oldest = previous_day(previous_day(latest))
        if checkpoint:
            oldest = min(oldest, date.fromisoformat(checkpoint[0]))
        day = latest
        while day >= oldest:
            save_day(conn, directory, day, now)
            day = previous_day(day)
        with conn:
            conn.execute("""INSERT INTO close_summary_schedule VALUES(1,?)
                ON CONFLICT(id) DO UPDATE SET last_day=MAX(last_day,excluded.last_day)""", (latest.isoformat(),))


def save_day(conn, directory, day, now):
    report = snapshot(directory, day)
    key = day.isoformat()
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        prior = conn.execute("SELECT snapshot FROM close_summaries WHERE day=?", (key,)).fetchone()
        if prior:
            saved = json.loads(prior[0])
            # Keep captured attempts after operators clear runtime logs.
            for bucket in ("pushes", "jobs"):
                rows = {row["id"]: row for row in saved[bucket]}
                rows.update({row["id"]: row for row in report[bucket]})
                report[bucket] = list(rows.values())
        conn.execute("""INSERT INTO close_summaries VALUES(?,?,?)
            ON CONFLICT(day) DO UPDATE SET updated_at=excluded.updated_at,snapshot=excluded.snapshot""",
            (key, now.isoformat(timespec="seconds"), json.dumps(report, ensure_ascii=False)))


def backfill(directory, requested, now):
    try:
        day = date.fromisoformat(requested)
        if day.isoformat() != requested:
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError("请选择有效交易日（YYYY-MM-DD）") from None
    if not is_regular_day(day):
        raise ValueError("所选日期为美股休市日")
    if day > last_close(now):
        raise ValueError("该交易日尚未到收盘后 20 分钟")
    with closing(connect(directory)) as conn:
        save_day(conn, directory, day, now)
    return day.isoformat()


def view(directory, day=None):
    with closing(connect(directory)) as conn:
        days = [row[0] for row in conn.execute("SELECT day FROM close_summaries ORDER BY day DESC")]
        selected = day or next(iter(days), None)
        row = conn.execute("SELECT updated_at,snapshot FROM close_summaries WHERE day=?", (selected,)).fetchone()
    summary = json.loads(row[1]) if row else None
    if summary is not None:
        for bucket in ("signals", "fills"):
            for item in summary[bucket]:
                item["strategy"] = STRATEGY_LABELS.get(item["strategy"], item["strategy"])
                sleeve = item.get("sleeve")
                if sleeve:
                    item["sleeve"] = SLEEVE_LABELS.get(sleeve, sleeve)
    return dict(days=days, day=selected, updated_at=row[0] if row else None, summary=summary)
