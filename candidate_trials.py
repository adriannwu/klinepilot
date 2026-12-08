"""Forward-only cycle experiments. Only the A3 sleeve can change target."""

import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from datetime import date, datetime

import ai_connections
import candidate_books as books
import candidate_diagnostics as diagnostics
import candidate_sources as sources
import core_satellite as cs
import monthly_momentum as monthly
from exchange_calendar import NY, last_close, next_regular_day, regular_bounds


def observe(directory, ai_db, now_fn=lambda: datetime.now(NY)):
    now = now_fn()
    day = last_close(now)
    deadline, _ = regular_bounds(next_regular_day(day))
    day = day.isoformat()
    with closing(books.connect(directory)) as conn:
        row = conn.execute("SELECT packet,observed FROM research_context WHERE day=?", (day,)).fetchone()
        prior_packet = json.loads(row[0]) if row else {}
        retry = (
            row
            and prior_packet.get("errors")
            and (now - datetime.fromisoformat(row[1])).total_seconds() >= 10800
        )
        if not row or (retry and now.timestamp() < deadline):
            direct = set()
            for r in conn.execute(
                """SELECT books FROM candidate_days WHERE day=(
                    SELECT max(day) FROM candidate_days d WHERE d.portfolio=candidate_days.portfolio AND d.day<=?)""",
                (day,),
            ):
                direct.update(
                    s
                    for b in json.loads(r[0]).values()
                    for s in b["positions"]
                    if s not in (*sources.FUNDS, *sources.PROXIES, "SHY")
                )
            old = conn.execute(
                "SELECT packet FROM research_context WHERE day<? ORDER BY day DESC LIMIT 1", (day,)
            ).fetchone()
            packet = sources.collect(day, direct, json.loads(old[0]) if old else None)
            observed = now_fn()
            if last_close(observed).isoformat() != day:
                return
            # Keep each retrieval and bind each prediction to exactly one observed packet.
            with conn:
                values = day, observed.isoformat(), json.dumps(packet)
                conn.execute("INSERT OR IGNORE INTO research_observations VALUES(?,?,?)", values)
                conn.execute("INSERT OR REPLACE INTO research_context VALUES(?,?,?)", values)
            row = conn.execute("SELECT packet,observed FROM research_context WHERE day=?", (day,)).fetchone()
        packet = json.loads(row[0])
        if now_fn().timestamp() >= deadline:
            return

        def save(arm, decision):
            stamp = now_fn()
            if decision and stamp.timestamp() < deadline:
                decision["input_observed"] = row[1]
                with conn:
                    conn.execute(
                        "INSERT OR IGNORE INTO research_calls VALUES(?,?,?,?)",
                        (day, arm, stamp.isoformat(), json.dumps(decision, ensure_ascii=False)),
                    )

        save("macro", sources.macro_decision(packet))
        if conn.execute("SELECT 1 FROM research_calls WHERE day=? AND arm='ai'", (day,)).fetchone():
            return
        with closing(ai_db()) as settings:
            enabled = settings.execute("SELECT since FROM ai_candidate_auto WHERE id=1").fetchone()
            if not enabled or not enabled[0] or enabled[0] > day:
                return
            provider = settings.execute("SELECT provider FROM ai_weekly_settings WHERE id=1").fetchone()[0]
            config = ai_connections.selected_settings(settings, directory, provider)
        if config["configured"]:
            save("ai", sources.ai_decision(config, packet))


def settle(conn, key, arm, actions_for, historical_target=None):
    latest = conn.execute(
        "SELECT day,sleeve FROM research_books WHERE portfolio=? AND arm=? ORDER BY day DESC LIMIT 1",
        (key, arm),
    ).fetchone()
    prev = latest["day"] if latest else books.FIRST_SIGNAL_DAY
    leg = "a3" if key == "balanced" else "l2"
    weight = books.PORTFOLIOS[key][1][leg]
    book = (
        json.loads(latest["sleeve"])
        if latest
        else cs.account(books.CAPITAL if arm == "voo" else books.CAPITAL * weight // 100)
    )
    for row in conn.execute(
        """SELECT d.day,d.equity,d.books,d.fills,p.inputs,p.phase,p.created,m.bars FROM candidate_days d
            LEFT JOIN candidate_plans p ON d.portfolio=p.portfolio AND d.day=p.due
            LEFT JOIN research_market m ON m.day=d.day WHERE d.portfolio=? AND d.day>? ORDER BY d.day""",
        (key, prev),
    ):
        due = row["day"]
        if not row["bars"] or next_regular_day(date.fromisoformat(prev)).isoformat() != due:
            break
        bars = json.loads(row["bars"])
        base_target = json.loads(row["inputs"])["targets"][leg] if row["inputs"] else None
        if base_target is None and historical_target and arm != "voo":
            base_target = historical_target(leg, prev)
        decision = conn.execute(
            "SELECT observed,decision FROM research_calls WHERE day=? AND arm=?", (prev, arm)
        ).fetchone()
        opening, _ = regular_bounds(date.fromisoformat(due))
        used = bool(
            decision
            and base_target
            and row["created"]
            and row["phase"] != "rebuilt"
            and datetime.fromisoformat(row["created"]).timestamp() < opening
            and datetime.fromisoformat(decision[0]).timestamp() < opening
        )
        target = base_target
        if arm == "voo" or (used and json.loads(decision[1])["mode"] == "defend"):
            target = "VOO"
        elif arm == "single":
            target = books.a3_2x.SIGNAL_MAP.get(base_target, base_target)
        actual = json.loads(row["books"])[leg]
        fills = []
        original_before = conn.execute(
            "SELECT books FROM candidate_days WHERE portfolio=? AND day=?", (key, prev)
        ).fetchone()
        if arm in ("ai", "macro") and target == base_target and book == json.loads(original_before[0])[leg]:
            # Before the first divergence, copy the actual fee-paid sleeve including frozen order permissions.
            book = actual
            fills = [f for f in json.loads(row["fills"]) if f["sleeve"] == leg]
        else:
            if not target:
                break
            needed = set(book["positions"]) | {target}
            if not needed.issubset(bars):
                break
            plan = {"day": prev, "due": due, "allow_fractional": False}
            permitted = None
            if arm != "voo":
                previous = conn.execute("SELECT bars FROM research_market WHERE day=?", (prev,)).fetchone()
                if not previous or not needed.issubset(prior_bars := json.loads(previous[0])):
                    break
                preview = books.a3_open(
                    deepcopy(book), target, plan, {s: prior_bars[s]["close"] for s in needed}, {}
                )
                permitted = {(f["ticker"], f["side"]) for f in preview}
            fills = books.a3_open(
                book, target, plan, {s: bars[s]["open"] for s in needed}, actions_for(needed, due), permitted
            )
            cs.process_close(book, plan, bars)
        equity = cs.equity(book) + (0 if arm == "voo" else row["equity"] - cs.equity(actual))
        coverage = 2 if used and target != base_target else int(used or arm in ("single", "voo"))
        with conn:
            if arm in ("voo", "single"):
                conn.execute("DELETE FROM research_months WHERE portfolio=? AND month=?", (key, due[:7]))
            conn.execute(
                "INSERT OR IGNORE INTO research_books VALUES(?,?,?,?,?,?,?)",
                (key, due, arm, equity, json.dumps(book), json.dumps(fills), coverage),
            )
        prev = due


def replay(directory, now):
    with (
        closing(books.connect(directory)) as conn,
        closing(sqlite3.connect(directory / "monthly_momentum.db", timeout=15)) as cache,
    ):
        monthly.init(cache)
        for key in books.PORTFOLIOS:
            for arm in ("voo", "macro", "ai", *(("single",) if key != "balanced" else ())):
                settle(
                    conn,
                    key,
                    arm,
                    lambda syms, day: monthly.actions_for(cache, syms, day, now.date().isoformat()),
                    lambda leg, day: books.frozen_target(directory, leg, day),
                )
            diagnostics.save_months(conn, key)
