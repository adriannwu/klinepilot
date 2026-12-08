"""Double 7 A3 2x (L2): 1x signal layer (XLK/QQQM/SMH) mapped to 2x execution layer (ROM/QLD/USD).

Independent paper account and ledger (data/a3_2x_review.db); original Double 7 and A3 1x are untouched.
"""

from strategy_names import TAB_NAMES
import datetime as dt
import json
import math

import a3
import double7 as d7
import double7_account as funds
from exchange_calendar import NY, regular_bounds

SIGNAL_TARGETS = ("XLK", "QQQM", "SMH")
EXEC_MAP = {"XLK": "ROM", "QQQM": "QLD", "SMH": "USD"}
SIGNAL_MAP = {"ROM": "XLK", "QLD": "QQQM", "USD": "SMH"}
EXEC_TARGETS = ("ROM", "QLD", "USD")
ALL_EXEC_SYMBOLS = ("VOO", "ROM", "QLD", "USD")
TIE_ORDER = dict(a3.TIE_ORDER)
LABEL = TAB_NAMES["a3_2x"]
# Replay the 2026-11-30 close so the first paper purchase happens at the 2026-12-01 open.
START_DAY = "2026-11-30"
# Bump to rebuild every deployed A3 2x system ledger from START_DAY (manual trades are kept).
RULESET = "v1-2x-exec-map"


def initialize(conn):
    conn.execute("PRAGMA journal_mode=WAL")
    d7.initialize(conn)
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
        CREATE INDEX IF NOT EXISTS idx_a3_2x_job_runs_started ON job_runs_log(started_at DESC);
        CREATE TABLE IF NOT EXISTS double7_manual_holdings (
            ticker TEXT PRIMARY KEY CHECK (ticker IN ('VOO','ROM','QLD','USD')),
            cost_price REAL NOT NULL CHECK (cost_price > 0),
            quantity REAL NOT NULL CHECK (quantity > 0)
        );
        CREATE TABLE IF NOT EXISTS double7_manual_trades (
            id INTEGER PRIMARY KEY,
            ticker TEXT NOT NULL CHECK (ticker IN ('VOO','ROM','QLD','USD')),
            side TEXT NOT NULL CHECK (side IN ('buy','sell')),
            traded_at TEXT NOT NULL, price TEXT NOT NULL, quantity TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS a3_2x_meta (name TEXT PRIMARY KEY, value TEXT NOT NULL);
        """
    )


def _bootstrap_marker() -> str:
    return f"{START_DAY}:{RULESET}"


def bootstrap_needed(conn) -> bool:
    """True until this database has been replayed from START_DAY under the current rules."""
    row = conn.execute("SELECT value FROM a3_2x_meta WHERE name='bootstrap_day'").fetchone()
    return row is None or row[0] != _bootstrap_marker()


def mark_bootstrapped(conn) -> None:
    with conn:
        conn.execute(
            "INSERT INTO a3_2x_meta(name,value) VALUES('bootstrap_day',?) "
            "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
            (_bootstrap_marker(),),
        )
        conn.execute("DELETE FROM a3_2x_meta WHERE name='sent_notices'")


def stash_sent_notices(conn) -> None:
    """Remember delivered notices (with legs) so a ledger rebuild does not announce them again."""
    row = conn.execute("SELECT value FROM a3_2x_meta WHERE name='sent_notices'").fetchone()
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
            "INSERT INTO a3_2x_meta(name,value) VALUES('sent_notices',?) "
            "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
            (json.dumps(sorted(stashed)),),
        )


def restore_sent_notices(conn) -> None:
    """Mark rebuilt notices as sent again when the replay reproduced the same switch."""
    row = conn.execute("SELECT value FROM a3_2x_meta WHERE name='sent_notices'").fetchone()
    if not row:
        return
    with conn:
        conn.executemany(
            """UPDATE double7_notices SET status='sent' WHERE signal_day=? AND kind=?
            AND status IN ('pending','failed','expired') AND EXISTS (
                SELECT 1 FROM double7_switches s
                WHERE s.signal_day=double7_notices.signal_day AND s.sell=? AND s.buy=?)""",
            json.loads(row[0]),
        )


def reset_history(conn) -> None:
    with conn:
        for table in (
            "double7_switches",
            "double7_notices",
            "double7_checks",
            "double7_orders",
            "double7_plan_revisions",
            "double7_budget_revisions",
            "double7_marks",
            "double7_symbol_marks",
            "double7_dividends",
        ):
            conn.execute(f"DELETE FROM {table}")


def next_run(conn, now):
    latest, pending = d7.progress(conn)
    due = d7.market_due(latest, pending, now)
    if funds.missing_fills(conn) or d7.needs_estimate(conn, pending, now):
        due = now.timestamp()
    log = conn.execute(
        "SELECT status, finished_at FROM job_runs_log WHERE job_type='a3_2x' ORDER BY id DESC LIMIT 1"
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


def decision_a3_2x(held, signal_series_map, base="VOO"):
    """Evaluate 1x indicators via A3 rules and map the target to its 2x execution ETF."""
    sig_held = SIGNAL_MAP.get(held, held)
    sig_target, sig_reason, stats = a3.decision_a3(sig_held, signal_series_map, base=base)
    if held == "CASH":
        return base, f"首次建立 {base} 基础仓位", stats
    exec_target = EXEC_MAP.get(sig_target, sig_target)
    if held in EXEC_TARGETS:
        if exec_target == base:
            reason = f"{sig_held}（对应 {held}）达到 7 日收盘高点，切回 {base}"
        else:
            reason = f"持有 {held}（跟踪 {sig_held}），等待 {sig_held} 7 日收盘高点"
    elif exec_target in EXEC_TARGETS:
        reason = f"{sig_target} 高于 200 日均线且达到 7 日收盘低点 → 买入 2x {exec_target}"
    else:
        reason = sig_reason
    return exec_target, reason, stats


def _candidates_json(stats):
    payload = {}
    for symbol in SIGNAL_TARGETS:
        entry = stats.get(symbol)
        if entry is None:
            payload[symbol] = None
        else:
            item = dict(entry)
            item["exec_symbol"] = EXEC_MAP[symbol]
            payload[symbol] = item
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def advance(conn, now, trigger, fetch=d7.fetch_series, start_day=None):
    """Replay closes using 1x signal series and 2x execution prices."""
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
    symbols = {funds.balance(conn)["held"]} | set(EXEC_TARGETS)
    if first <= last:
        symbols.add("VOO" if d7.next_regular_day(last).isoformat() >= first_voo else "SPY")
        if d7.next_regular_day(first).isoformat() < first_voo:
            symbols.add("SPY")
    for entry in old:
        symbols.update((entry["buy"], entry["sell"]))
    if pending:
        symbols.update((pending["buy"], pending["sell"]))
    funds.sync_splits(conn, today, funds.fetch_splits, symbols)
    funds.sync_dividends(
        conn, now, funds.fetch_dividends, symbols=tuple(sorted(s for s in symbols if s != "CASH"))
    )
    funds.restore(conn, old)
    if repair_plan:
        signal = pending["signal_day"]
        trade_day = dt.date.fromisoformat(signal)
        check = conn.execute(
            "SELECT checked_at FROM double7_checks WHERE day=?", (signal,)
        ).fetchone()
        vintage = dt.datetime.fromisoformat(check[0]).astimezone(NY).date().isoformat() if check else today
        refs = {}
        for symbol in {pending["buy"], pending["sell"]} - {"CASH"}:
            mark = conn.execute(
                "SELECT close FROM double7_symbol_marks WHERE day=? AND symbol=?", (signal, symbol)
            ).fetchone()
            if mark:
                refs[symbol] = funds.day_price(conn, symbol, mark[0], signal, vintage)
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
        checked_at = conn.execute("SELECT checked_at FROM double7_checks WHERE day=?", (order["signal_day"],)).fetchone()[0]
        historical = dt.datetime.fromisoformat(checked_at).timestamp() >= regular_bounds(day)[0]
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
                (sold, bought, sell_source, buy_source, stamp, "backfill" if historical else trigger, order["signal_day"]),
            )
            conn.execute(
                "INSERT INTO double7_notices(signal_day,kind,status) VALUES(?, 'fill', ?)",
                (order["signal_day"], "expired" if historical else "pending")
            )
        return held_after

    held = funds.balance(conn)["held"]
    checks = fills = 0
    window = list(d7.sessions_between(warmup, last)) if first <= last else []
    for i in range(199, len(window)):
        day_str = window[i]
        day = dt.date.fromisoformat(day_str)
        if pending:
            if pending["due"] != day_str:
                raise ValueError("待换仓交易日与执行顺序不一致")
            held = fill(pending)
            fills += 1
            pending = None

        # 1. Fetch 1x signal series for XLK / QQQM / SMH
        series_map = {}
        for sig_sym in SIGNAL_TARGETS:
            try:
                bars, _ = series(sig_sym, day, indicators=True)
                series_map[sig_sym] = [bars[key]["close"] for key in window[i - 199 : i + 1]]
            except (ValueError, KeyError, TypeError):
                series_map[sig_sym] = None

        base = "VOO" if d7.next_regular_day(day).isoformat() >= first_voo else "SPY"
        target, reason, stats = decision_a3_2x(held, series_map, base)
        if held != "CASH" and held not in EXEC_TARGETS:
            missing = [symbol for symbol, indicators in stats.items() if indicators is None]
            if missing:
                raise ValueError(f"{day_str} 等待补齐 200 个交易日的收盘行情：{', '.join(missing)}")

        # 2. Fetch 2x / base closing prices for valuation and switch planning
        base_bars, base_source = series(base, day, close_only=True)
        base_close = base_bars[day_str]["close"]
        refs = {base: funds.day_price(conn, base, base_close, day_str, today)}

        required_exec = {sym for sym in (held, target) if sym not in ("CASH", base)}
        for exec_sym in EXEC_TARGETS:
            try:
                exec_bars, _ = series(exec_sym, day, close_only=True)
                refs[exec_sym] = funds.day_price(conn, exec_sym, exec_bars[day_str]["close"], day_str, today)
            except (ValueError, KeyError, TypeError):
                if exec_sym in required_exec:
                    raise ValueError(f"{exec_sym} 缺少 {day_str} 收盘价，无法换仓或估值") from None

        if held != "CASH" and held not in refs:
            try:
                held_bars, _ = series(held, day, close_only=True)
                refs[held] = funds.day_price(conn, held, held_bars[day_str]["close"], day_str, today)
            except (ValueError, KeyError, TypeError):
                raise ValueError(f"{held} 缺少 {day_str} 收盘价，无法换仓") from None

        sig_held = SIGNAL_MAP.get(held, "")
        sig_target = SIGNAL_MAP.get(target, "")
        primary = stats.get(sig_held) or stats.get(sig_target) or next((s for s in stats.values() if s), None)
        execution_day = d7.next_regular_day(day)
        with conn:
            for symbol, price in refs.items():
                conn.execute(
                    "INSERT OR REPLACE INTO double7_symbol_marks(day,symbol,close) VALUES(?,?,?)",
                    (day_str, symbol, float(price)),
                )
            conn.execute(
                """INSERT INTO double7_checks
                (day,close,sma200,low7,high7,source,held,target,reason,trigger,checked_at,
                 active_symbol,rsi2,candidates_json)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    day_str,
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
                    target if target in EXEC_TARGETS else held,
                    (stats.get(sig_target) or {}).get("rsi2"),
                    _candidates_json(stats),
                ),
            )
            if target != held:
                funds.order(conn, day_str, "plan", day_str, target, refs.get(held), refs[target])
                conn.execute(
                    "INSERT INTO double7_switches(signal_day,due,sell,buy) VALUES(?,?,?,?)",
                    (day_str, execution_day.isoformat(), held, target),
                )
                status = "expired" if now.timestamp() >= regular_bounds(execution_day)[0] else "pending"
                conn.execute(
                    "INSERT INTO double7_notices(signal_day,kind,status) VALUES(?, 'plan', ?)",
                    (day_str, status),
                )
        checks += 1
        if target != held:
            pending = conn.execute(
                "SELECT * FROM double7_switches WHERE signal_day=?", (day_str,)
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
        "SELECT finished_at, status, summary, error FROM job_runs_log WHERE job_type='a3_2x' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    today = now.astimezone(NY).date().isoformat()
    candidates = {}
    if last and last["candidates_json"]:
        try:
            candidates = json.loads(last["candidates_json"])
        except ValueError:
            candidates = {}
    return {
        "held": account.get("held"),
        "account": account,
        "dividends": funds.dividend_view(conn, now),
        "paid_fees": conn.execute(
            "SELECT COALESCE(SUM(buy_fee+sell_fee),0) FROM double7_orders WHERE phase='fill'"
        ).fetchone()[0],
        "pending": pending_view,
        "last_check": dict(last) if last else None,
        "candidates": candidates,
        "exec_map": dict(EXEC_MAP),
        "signal_map": dict(SIGNAL_MAP),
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
