"""Double 7 A3: rotate the VOO/SPY base into the strongest oversold tech target.

Independent paper account and ledger; the original VOO/XLK Double 7 account is untouched.
"""

from strategy_names import TAB_NAMES
import datetime as dt
import json
import math

import a3_review
import double7 as d7
import double7_account as funds
from exchange_calendar import NY, regular_bounds

TARGETS = a3_review.TARGETS
TIE_ORDER = {"SMH": 0, "XLK": 1, "QQQM": 2}
LABEL = TAB_NAMES["a3"]
# Replay the 2026-11-30 close so the first paper purchase happens at the 2026-12-01 open.
START_DAY = "2026-11-30"
# Bump to rebuild every deployed A3 system ledger from START_DAY (manual trades are kept).
RULESET = "v3-own-indicators"


def initialize(conn):
    conn.execute("PRAGMA journal_mode=WAL")
    d7.initialize(conn)
    a3_review.initialize(conn)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS job_runs_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_type TEXT NOT NULL,
            trigger_source TEXT NOT NULL,
            status TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT NOT NULL,
            duration_ms INTEGER NOT NULL,
            summary TEXT DEFAULT '',
            error TEXT DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS idx_a3_job_runs_started ON job_runs_log(started_at DESC);
        CREATE TABLE IF NOT EXISTS double7_manual_holdings (
            ticker TEXT PRIMARY KEY CHECK (ticker IN ('VOO','XLK','QQQM','SMH')),
            cost_price REAL NOT NULL CHECK (cost_price > 0),
            quantity REAL NOT NULL CHECK (quantity > 0)
        );
        CREATE TABLE IF NOT EXISTS double7_manual_trades (
            id INTEGER PRIMARY KEY,
            ticker TEXT NOT NULL CHECK (ticker IN ('VOO','XLK','QQQM','SMH')),
            side TEXT NOT NULL CHECK (side IN ('buy','sell')),
            traded_at TEXT NOT NULL, price TEXT NOT NULL, quantity TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS a3_meta (name TEXT PRIMARY KEY, value TEXT NOT NULL);
        """
    )


def _bootstrap_marker() -> str:
    return f"{START_DAY}:{RULESET}"


def bootstrap_needed(conn) -> bool:
    """True until this database has been replayed from START_DAY under the current rules."""
    row = conn.execute("SELECT value FROM a3_meta WHERE name='bootstrap_day'").fetchone()
    return row is None or row[0] != _bootstrap_marker()


def mark_bootstrapped(conn) -> None:
    with conn:
        conn.execute(
            "INSERT INTO a3_meta(name,value) VALUES('bootstrap_day',?) "
            "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
            (_bootstrap_marker(),),
        )
        conn.execute("DELETE FROM a3_meta WHERE name='sent_notices'")


def stash_sent_notices(conn) -> None:
    """Remember delivered notices (with legs) so a ledger rebuild does not announce them again.

    Kept in a3_meta until the rebuild completes, so an interrupted replay still keeps them.
    """
    row = conn.execute("SELECT value FROM a3_meta WHERE name='sent_notices'").fetchone()
    stashed = {tuple(item) for item in json.loads(row[0])} if row else set()
    stashed.update(
        tuple(item)
        for item in conn.execute(
            """SELECT n.signal_day, n.kind, s.sell, s.buy FROM double7_notices n
            JOIN double7_switches s USING(signal_day) WHERE n.status='sent'"""
        )
    )
    with conn:
        conn.execute(
            "INSERT INTO a3_meta(name,value) VALUES('sent_notices',?) "
            "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
            (json.dumps(sorted(stashed)),),
        )


def restore_sent_notices(conn) -> None:
    """Mark rebuilt notices as sent again when the replay reproduced the same switch."""
    row = conn.execute("SELECT value FROM a3_meta WHERE name='sent_notices'").fetchone()
    if not row:
        return
    with conn:
        conn.executemany(
            """UPDATE double7_notices SET status='sent' WHERE signal_day=? AND kind=?
            AND status IN ('pending','failed') AND EXISTS (
                SELECT 1 FROM double7_switches s
                WHERE s.signal_day=double7_notices.signal_day AND s.sell=? AND s.buy=?)""",
            json.loads(row[0]),
        )

def reset_history(conn) -> None:
    with conn:
        for table in (
            "double7_switches", "double7_notices", "double7_checks", "double7_orders",
            "double7_plan_revisions", "double7_budget_revisions", "double7_marks",
            "double7_symbol_marks", "double7_dividends",
            "a3_review_bars", "a3_review_risk", "a3_review_voo_trend", "a3_review_distributions", "a3_review_daily", "a3_review_entries", "a3_review_status",
        ):
            conn.execute(f"DELETE FROM {table}")


def next_run(conn, now):
    latest, pending = d7.progress(conn)
    due = d7.market_due(latest, pending, now)
    if funds.missing_fills(conn) or d7.needs_estimate(conn, pending, now):
        due = now.timestamp()
    log = conn.execute(
        "SELECT status, finished_at FROM job_runs_log WHERE job_type='a3' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    if log and log["status"] == "warn":
        due = max(due, dt.datetime.fromisoformat(log["finished_at"]).timestamp() + d7.RETRY)
    retry = conn.execute(
        """SELECT MIN(n.retry_at) FROM double7_notices n JOIN double7_orders o
        ON o.signal_day=n.signal_day AND o.phase=n.kind WHERE n.status IN ('pending','failed')"""
    ).fetchone()[0]
    if retry is not None:
        due = min(due, retry)
    return int(max(now.timestamp(), due))


def wilder_rsi2(closes):
    """Wilder-smoothed RSI(2) over the supplied window."""
    if len(closes) < 3:
        return None
    gains, losses = [], []
    for previous, current in zip(closes, closes[1:]):
        change = current - previous
        gains.append(max(change, 0.0))
        losses.append(max(-change, 0.0))
    average_gain = (gains[0] + gains[1]) / 2
    average_loss = (losses[0] + losses[1]) / 2
    for gain, loss in zip(gains[2:], losses[2:]):
        average_gain = (average_gain + gain) / 2
        average_loss = (average_loss + loss) / 2
    if average_loss == 0:
        return 100.0 if average_gain > 0 else 50.0
    return 100 - 100 / (1 + average_gain / average_loss)


def _stats(closes):
    if not closes or len(closes) != 200:
        return None
    if not all(math.isfinite(value) and value > 0 for value in closes):
        return None
    return {
        "close": closes[-1],
        "sma200": math.fsum(closes) / 200,
        "low7": min(closes[-7:]),
        "high7": max(closes[-7:]),
        "rsi2": wilder_rsi2(closes),
    }


def decision_a3(held, series_map, base="VOO"):
    """Return (target, reason, per-target stats). Stats may be None for missing series."""
    stats = {symbol: _stats(series_map.get(symbol)) for symbol in TARGETS}
    if held in TARGETS:
        primary = stats[held]
        if primary is None:
            raise ValueError(f"需要连续 200 个交易日的有效 {held} 收盘价")
        if primary["close"] == primary["high7"]:
            return base, f"{held} 达到 7 日收盘高点", stats
        return held, f"持有 {held}，等待 7 日收盘高点", stats
    missing = [symbol for symbol in TARGETS if stats[symbol] is None]
    if missing:
        return (held if held != "CASH" else base), "部分目标行情缺失，保持底仓", stats
    triggered = [
        symbol for symbol in TARGETS
        if stats[symbol]["close"] > stats[symbol]["sma200"] and stats[symbol]["close"] == stats[symbol]["low7"]
    ]
    if triggered:
        target = min(
            triggered,
            key=lambda symbol: (
                stats[symbol]["rsi2"] if stats[symbol]["rsi2"] is not None else 50.0,
                TIE_ORDER[symbol],
            ),
        )
        return target, f"{target} 高于 200 日均线且达到 7 日收盘低点", stats
    if held == base:
        return base, f"持有 {base}，等待科技回调", stats
    if held == "CASH":
        return base, f"首次建立 {base} 基础仓位", stats
    return base, f"基础仓位由 {held} 换为 {base}", stats


def _candidates_json(stats):
    return json.dumps(
        {symbol: stats.get(symbol) for symbol in TARGETS}, ensure_ascii=False, sort_keys=True
    )


def advance(conn, now, trigger, fetch=d7.fetch_series, start_day=None):
    """Replay closes with A3 rules, committing each complete transition before proceeding."""
    latest, pending = d7.progress(conn)
    due = d7.market_due(latest, pending, now)
    old = funds.missing_fills(conn)
    repair_plan = d7.needs_estimate(conn, pending, now)
    if due > now.timestamp() and not (old or repair_plan or (latest is None and start_day)):
        return "等待下一交易时点"
    today = now.astimezone(NY).date().isoformat()
    first_voo = conn.execute("SELECT first_day FROM double7_model_change WHERE name='voo'").fetchone()[0]
    last = d7.last_close(now)
    first = (
        d7.next_regular_day(latest)
        if latest
        else (dt.date.fromisoformat(start_day) if start_day else last)
    )
    symbols = {funds.balance(conn)["held"]} | set(TARGETS)
    if first <= last:
        symbols.update(("XLK", "VOO" if d7.next_regular_day(last).isoformat() >= first_voo else "SPY"))
        if d7.next_regular_day(first).isoformat() < first_voo:
            symbols.add("SPY")
    for entry in old:
        symbols.update((entry["buy"], entry["sell"]))
    if pending:
        symbols.update((pending["buy"], pending["sell"]))
    funds.sync_splits(conn, today, funds.fetch_splits, symbols)
    funds.sync_dividends(conn, now, funds.fetch_dividends, symbols=tuple(sorted(s for s in symbols if s != "CASH")))
    funds.restore(conn, old)
    if repair_plan:
        signal = pending["signal_day"]
        trade_day = dt.date.fromisoformat(signal)
        check = conn.execute(
            "SELECT close,checked_at,candidates_json FROM double7_checks WHERE day=?", (signal,)
        ).fetchone()
        vintage = dt.datetime.fromisoformat(check[1]).astimezone(NY).date().isoformat()
        try:
            candidates = json.loads(check[2] or "{}")
        except ValueError:
            candidates = {}
        refs = {}
        for symbol in {pending["buy"], pending["sell"]} - {"CASH"}:
            close = (candidates.get(symbol) or {}).get("close")
            if close:
                refs[symbol] = funds.day_price(conn, symbol, close, signal, vintage)
            else:
                bars, _ = fetch(symbol, trade_day, trade_day)
                refs[symbol] = funds.day_price(conn, symbol, bars[signal]["close"], signal, today)
        with conn:
            state = funds.balance(conn)
            funds.order(
                conn, signal, "plan", signal, pending["buy"], refs.get(state["held"]), refs[pending["buy"]]
            )
    if due > now.timestamp() and not (latest is None and start_day):
        return f"已按 {funds.CAPITAL_CENTS / 100:,.0f} 美元本金补齐资金账本"
    warmup = first
    for _ in range(199):
        warmup = d7.previous_day(warmup)
    cache = {}
    stamp = now.isoformat(timespec="seconds")

    def series(symbol, day, *, indicators=False, close_only=False):
        key = (symbol, indicators, close_only, day == now.astimezone(NY).date())
        if key not in cache or day.isoformat() not in cache[key][0]:
            cache[key] = fetch(symbol, warmup if indicators else day, last if indicators else day)
        return cache[key]

    def opening(symbol, day):
        bars, source = series(symbol, day)
        price = bars[day.isoformat()]["open"]
        if not math.isfinite(price) or price <= 0:
            raise ValueError(f"{symbol} {day} 缺少有效开盘价")
        return price, source

    def fill(order):
        day = dt.date.fromisoformat(order["due"])
        state = funds.balance(conn)
        sell, buy = state["held"], order["buy"]
        if sell != "CASH" and sell != order["sell"]:
            raise ValueError(f"{day} 计划卖出标的与资金账本不符")
        sold, sell_source = (None, None) if sell == "CASH" else opening(sell, day)
        bought, buy_source = opening(buy, day)
        with conn:
            held_after = funds.order(
                conn,
                order["signal_day"],
                "fill",
                order["due"],
                buy,
                funds.day_price(conn, sell, sold, order["due"], today) if sold else None,
                funds.day_price(conn, buy, bought, order["due"], today),
            )
            conn.execute(
                "UPDATE double7_switches SET sell_open=?, buy_open=?, sell_source=?, buy_source=?, "
                "recorded_at=?, fill_trigger=? WHERE signal_day=? AND recorded_at IS NULL",
                (sold, bought, sell_source, buy_source, stamp, trigger, order["signal_day"]),
            )
            conn.execute(
                "INSERT INTO double7_notices(signal_day,kind) VALUES(?, 'fill')", (order["signal_day"],)
            )
        return held_after

    held = funds.balance(conn)["held"]
    checks = fills = 0
    window = list(d7.sessions_between(warmup, last)) if first <= last else []
    for i in range(199, len(window)):
        day = dt.date.fromisoformat(window[i])
        if pending:
            if pending["due"] != day.isoformat():
                raise ValueError("待换仓交易日与执行顺序不一致")
            held = fill(pending)
            fills += 1
            pending = None
        series_map = {}
        for symbol in TARGETS:
            try:
                bars, _ = series(symbol, day, indicators=True)
                series_map[symbol] = [bars[key]["close"] for key in window[i - 199 : i + 1]]
            except (ValueError, KeyError, TypeError):
                series_map[symbol] = None
        base = "VOO" if d7.next_regular_day(day).isoformat() >= first_voo else "SPY"
        target, reason, stats = decision_a3(held, series_map, base)
        base_bars, base_source = series(base, day, close_only=True)
        base_close = base_bars[window[i]]["close"]
        refs = {base: funds.day_price(conn, base, base_close, window[i], today)}
        for symbol in TARGETS:
            if series_map.get(symbol):
                refs[symbol] = funds.day_price(conn, symbol, series_map[symbol][-1], window[i], today)
        if held != "CASH" and held not in refs:
            try:
                held_bars, _ = series(held, day, close_only=True)
                refs[held] = funds.day_price(conn, held, held_bars[window[i]]["close"], window[i], today)
            except (ValueError, KeyError, TypeError):
                raise ValueError(f"{held} 缺少 {window[i]} 收盘价，无法换仓") from None
        primary = stats.get(held) or stats.get(target) or next((s for s in stats.values() if s), None)
        execution_day = d7.next_regular_day(day)
        with conn:
            for symbol, price in refs.items():
                conn.execute(
                    "INSERT OR REPLACE INTO double7_symbol_marks(day,symbol,close) VALUES(?,?,?)",
                    (window[i], symbol, float(price)),
                )
            conn.execute(
                """INSERT INTO double7_checks
                (day,close,sma200,low7,high7,source,held,target,reason,trigger,checked_at,
                 active_symbol,rsi2,candidates_json)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    window[i],
                    primary["close"] if primary else float(base_close),
                    primary["sma200"] if primary else 0.0,
                    primary["low7"] if primary else 0.0,
                    primary["high7"] if primary else 0.0,
                    base_source,
                    held,
                    target,
                    reason,
                    trigger,
                    stamp,
                    target if target in TARGETS else held,
                    (stats.get(target) or {}).get("rsi2"),
                    _candidates_json(stats),
                ),
            )
            if target != held:
                funds.order(conn, window[i], "plan", window[i], target, refs.get(held), refs[target])
                conn.execute(
                    "INSERT INTO double7_switches(signal_day,due,sell,buy) VALUES(?,?,?,?)",
                    (window[i], execution_day.isoformat(), held, target),
                )
                status = "expired" if now.timestamp() >= regular_bounds(execution_day)[0] else "pending"
                conn.execute(
                    "INSERT INTO double7_notices(signal_day,kind,status) VALUES(?, 'plan', ?)",
                    (window[i], status),
                )
        checks += 1
        if target != held:
            pending = conn.execute(
                "SELECT * FROM double7_switches WHERE signal_day=?", (window[i],)
            ).fetchone()
    if pending and now.timestamp() >= regular_bounds(dt.date.fromisoformat(pending["due"]))[0] + d7.OPEN_DELAY:
        fill(pending)
        fills += 1
    return f"已检查 {checks} 个收盘，记录 {fills} 次模拟成交"


def dashboard(conn, now, history_page_no=1):
    latest, pending = d7.progress(conn)
    last = (
        conn.execute("SELECT * FROM double7_checks WHERE day=?", (latest.isoformat(),)).fetchone()
        if latest
        else None
    )
    history = d7.history_page(conn, history_page_no)
    pending_view = dict(pending) if pending else None
    if pending_view:
        plan = conn.execute(
            "SELECT * FROM double7_orders WHERE signal_day=? AND phase='plan'", (pending["signal_day"],)
        ).fetchone()
        pending_view["plan"] = dict(plan) if plan else None
    account = funds.account_view(conn, now)
    job = conn.execute(
        "SELECT finished_at, status, summary, error FROM job_runs_log WHERE job_type='a3' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    today = now.astimezone(NY).date().isoformat()
    candidates = {}
    if last and last["candidates_json"]:
        try:
            candidates = json.loads(last["candidates_json"])
        except ValueError:
            candidates = {}
    return {
        "selection_review": a3_review.view(conn),
        "held": account.get("held"),
        "account": account,
        "dividends": funds.dividend_view(conn, now),
        "paid_fees": conn.execute(
            "SELECT COALESCE(SUM(buy_fee+sell_fee),0) FROM double7_orders WHERE phase='fill'"
        ).fetchone()[0],
        "pending": pending_view,
        "last_check": dict(last) if last else None,
        "candidates": candidates,
        "today": today,
        "due_today": bool(pending is not None and pending["due"] == today),
        "history": history["items"],
        "history_total": history["total"],
        "history_page": history["page"],
        "history_pages": history["pages"],
        "history_page_size": history["page_size"],
        "last_run": dict(job) if job else None,
        "next_run": dt.datetime.fromtimestamp(next_run(conn, now), NY).isoformat(),
    }
