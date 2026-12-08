"""Read the two priority paper accounts without running either strategy."""
import json
import sqlite3
from contextlib import closing
from datetime import date, datetime

import candidate_books
import donchian_turtle
from exchange_calendar import NY, last_close, next_regular_day, regular_bounds


def _read(path, query, *args):
    if not path.is_file():
        return {}
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("BEGIN")
            return query(conn, *args)
    except (sqlite3.Error, ValueError, TypeError, KeyError):
        return {"unavailable": True}


def _leveraged(conn, due):
    nav = conn.execute("SELECT day,equity FROM candidate_days WHERE portfolio='leveraged' ORDER BY day DESC LIMIT 1").fetchone()
    data = {"nav": dict(nav) if nav and nav["day"] >= candidate_books.FIRST_TRADE_DAY.isoformat() else None}
    row = conn.execute("""SELECT phase,advice,open_fills,created FROM candidate_plans
                          WHERE portfolio='leveraged' AND due=?""", (due,)).fetchone()
    if not row:
        return data
    phase = row["phase"]
    if phase == "planned":
        fills = json.loads(row["advice"])["fills"]
    elif phase == "closed":
        settled = conn.execute("SELECT fills FROM candidate_days WHERE portfolio='leveraged' AND day=?", (due,)).fetchone()
        fills = json.loads(settled[0]) if settled else None
    else:
        fills = json.loads(row["open_fills"]) if row["open_fills"] else None
    opening, _ = regular_bounds(date.fromisoformat(due))
    late = datetime.fromisoformat(row["created"]).timestamp() >= opening
    return {**data, "phase": phase, "fills": fills, "after_open": late}


def _turtle(conn, due):
    nav = conn.execute("SELECT day,equity FROM dt_nav WHERE model='donchian_pure' ORDER BY day DESC LIMIT 1").fetchone()
    data = {"nav": dict(nav) if nav else None}
    plan = conn.execute("SELECT terms,phase,note FROM dt_plans WHERE due=?", (due,)).fetchone()
    if not plan:
        return data
    terms = json.loads(plan["terms"])
    data.update(phase=plan["phase"], note=plan["note"], rebuilt=bool(terms.get("rebuilt")))
    if plan["phase"] == "pending":
        book = conn.execute("SELECT account FROM dt_books WHERE model='donchian_pure'").fetchone()
        if book:
            data["preview"] = donchian_turtle.preview(json.loads(book[0]), terms, "donchian_pure")
    else:
        data["fills"] = [json.loads(r[0]) for r in conn.execute(
            "SELECT detail FROM dt_fills WHERE model='donchian_pure' AND day=? ORDER BY id", (due,))]
    return data


def _last_job(conn):
    row = conn.execute("SELECT job_type,status,finished_at FROM job_runs_log ORDER BY id DESC LIMIT 1").fetchone()
    return dict(row) if row else {}


def read(directory, now):
    today = now.astimezone(NY).date()
    opening, closing_time = regular_bounds(today)
    expected = next_regular_day(last_close(now))
    due = expected.isoformat()
    return {
        "date": today.isoformat(), "due": due, "opening": regular_bounds(expected)[0],
        "checked": now.isoformat(timespec="seconds"),
        "session": ("休市" if not opening else "盘前" if now.timestamp() < opening
                    else "常规交易中" if now.timestamp() < closing_time else "已收盘"),
        "leveraged": _read(directory / candidate_books.DB, _leveraged, due),
        "donchian": _read(directory / "donchian_turtle.db", _turtle, due),
        "last_job": _read(directory / "market_review.db", _last_job),
    }
