"""Forward paper execution of Double 7, switching the whole allocation between VOO and XLK."""

import datetime as dt
import math

import double7_account as funds
from data_providers import fetch_intraday_15m_bars, fetch_yahoo_ohlcv, load_env
from exchange_calendar import CLOSE_DELAY, NY, last_close, next_regular_day, previous_day, regular_bounds
from swing_strategy import fetch_daily_1y

OPEN_DELAY = 60
RETRY = 3 * 60


def initialize(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS double7_checks (
            day TEXT PRIMARY KEY, close REAL NOT NULL, sma200 REAL NOT NULL, low7 REAL NOT NULL,
            high7 REAL NOT NULL, source TEXT NOT NULL, held TEXT NOT NULL, target TEXT NOT NULL,
            reason TEXT NOT NULL, trigger TEXT NOT NULL, checked_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS double7_switches (
            signal_day TEXT PRIMARY KEY REFERENCES double7_checks(day), due TEXT NOT NULL UNIQUE,
            sell TEXT NOT NULL, buy TEXT NOT NULL, sell_open REAL, buy_open REAL,
            sell_source TEXT, buy_source TEXT, recorded_at TEXT, fill_trigger TEXT
        );
        CREATE UNIQUE INDEX IF NOT EXISTS double7_one_pending ON double7_switches((1)) WHERE recorded_at IS NULL;
        CREATE TABLE IF NOT EXISTS double7_notices (
            signal_day TEXT NOT NULL, kind TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
            retry_at INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(signal_day, kind)
        );
    """)
    check_columns = {row[1] for row in conn.execute("PRAGMA table_info(double7_checks)")}
    for name, ddl in (
        ("active_symbol", "TEXT DEFAULT 'XLK'"),
        ("rsi2", "REAL"),
        ("candidates_json", "TEXT"),
    ):
        if name not in check_columns:
            conn.execute(f"ALTER TABLE double7_checks ADD COLUMN {name} {ddl}")
    conn.commit()
    funds.initialize(conn)


def progress(conn):
    latest = conn.execute("SELECT MAX(day) FROM double7_checks").fetchone()[0]
    pending = conn.execute("SELECT * FROM double7_switches WHERE recorded_at IS NULL").fetchone()
    return dt.date.fromisoformat(latest) if latest else None, pending


def market_due(latest, pending, now):
    if latest:
        day = next_regular_day(latest)
    else:
        day = last_close(now)
        following = next_regular_day(day)
        if now.timestamp() >= regular_bounds(following)[0]:
            day = following  # A fresh installation starts at a close with a tradable future opening.
    due = regular_bounds(day)[1] + CLOSE_DELAY
    if pending:
        opening = regular_bounds(dt.date.fromisoformat(pending["due"]))[0]
        due = min(due, opening + OPEN_DELAY)
    return due


def next_run(conn, now):
    latest, pending = progress(conn)
    due = market_due(latest, pending, now)
    if funds.missing_fills(conn) or needs_estimate(conn, pending, now):
        due = now.timestamp()
    log = conn.execute(
        "SELECT status, finished_at FROM job_runs_log WHERE job_type='double7' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    if log and log["status"] == "warn":
        due = max(due, dt.datetime.fromisoformat(log["finished_at"]).timestamp() + RETRY)
    retry = conn.execute(
        """SELECT MIN(n.retry_at) FROM double7_notices n JOIN double7_orders o
        ON o.signal_day=n.signal_day AND o.phase=n.kind WHERE n.status IN ('pending','failed')"""
    ).fetchone()[0]
    if retry is not None:
        due = min(due, retry)
    return int(max(now.timestamp(), due))


def decision(held, closes, base="VOO"):
    if len(closes) != 200 or not all(math.isfinite(v) and v > 0 for v in closes):
        raise ValueError("需要连续 200 个交易日的有效 XLK 收盘价")
    close, mean = closes[-1], math.fsum(closes) / 200
    low, high = min(closes[-7:]), max(closes[-7:])
    if held == "XLK":
        target, reason = (
            (base, "XLK 达到 7 日收盘高点") if close == high else ("XLK", "持有 XLK，等待 7 日收盘高点")
        )
    elif close > mean and close == low:
        target, reason = "XLK", "XLK 高于 200 日均线且达到 7 日收盘低点"
    else:
        target = base
        reason = f"持有 {base}，等待科技回调" if held == base else (
            f"首次建立 {base} 基础仓位" if held == "CASH" else f"基础仓位由 {held} 换为 {base}"
        )
    return close, mean, low, high, target, reason


def sessions_between(first, last):
    day = first
    while day <= last:
        yield day.isoformat()
        day = next_regular_day(day)


def live_open(symbol, day, opening):
    def opening_bar(rows):
        return next(
            (
                bar
                for bar in rows
                if bar["date"] == day.isoformat()
                and bar["ts"] == opening
                and math.isfinite(bar["open"])
                and bar["open"] > 0
            ),
            None,
        )

    bars, source = fetch_intraday_15m_bars(symbol)
    bar = opening_bar(bars)
    if bar is None and source != "yahoo":
        bar, source = opening_bar(fetch_yahoo_ohlcv(symbol, "5d", "15m")), "yahoo"
    if bar is None:
        raise ValueError(f"等待 {symbol} {day} 美东 09:30 正常时段首根 K 线")
    return {day.isoformat(): bar}, source + " 09:30"


def fetch_series(symbol, first, last):
    """Keep a single split basis per series. Try Yahoo if the primary lacks an expected session."""
    now = dt.datetime.now(NY)
    if first == last == now.date():
        opening, closing = regular_bounds(last)
        if now.timestamp() < closing + CLOSE_DELAY:
            return live_open(symbol, last, opening)
    required = set(sessions_between(first, last))
    field = "open" if first == last else "close"

    def usable(rows):
        series = {row["date"]: row for row in rows}
        for day in required:
            value = series.get(day, {}).get(field)
            if value is None or not math.isfinite(value) or value <= 0:
                return None
        return series

    bars, source = fetch_daily_1y(symbol, load_env())
    series = usable(bars)
    if series is not None:
        return series, source
    # Range is relative to today even when recovering a much older opening.
    age = (now.date() - first).days
    span = next(
        (name for days, name in ((365, "1y"), (730, "2y"), (1825, "5y"), (3650, "10y")) if age < days), "max"
    )
    series = usable(fetch_yahoo_ohlcv(symbol, span, "1d"))
    if series is None:
        raise ValueError(f"{symbol} 缺少 {first} 至 {last} 的交易日行情，等待补齐")
    return series, "yahoo"


def needs_estimate(conn, pending, now):
    return (
        pending is not None
        and now.timestamp() < regular_bounds(dt.date.fromisoformat(pending["due"]))[0]
        and not conn.execute(
            "SELECT 1 FROM double7_orders WHERE signal_day=? AND phase='plan'", (pending["signal_day"],)
        ).fetchone()
    )


def advance(conn, now, trigger, fetch=fetch_series):
    """Replay only since first activation, committing each complete transition before proceeding."""
    latest, pending = progress(conn)
    due = market_due(latest, pending, now)
    old = funds.missing_fills(conn)
    repair_plan = needs_estimate(conn, pending, now)
    if due > now.timestamp() and not (old or repair_plan):
        return "等待下一交易时点"
    today = now.astimezone(NY).date().isoformat()
    first_voo = conn.execute("SELECT first_day FROM double7_model_change WHERE name='voo'").fetchone()[0]
    last = last_close(now)
    first = next_regular_day(latest) if latest else last
    symbols = {funds.balance(conn)["held"]}
    if first <= last:
        symbols.update(("XLK", "VOO" if next_regular_day(last).isoformat() >= first_voo else "SPY"))
        if next_regular_day(first).isoformat() < first_voo:
            symbols.add("SPY")
    for entry in old:
        symbols.update((entry["buy"], entry["sell"]))
    if pending:
        symbols.update((pending["buy"], pending["sell"]))
    funds.sync_splits(conn, today, funds.fetch_splits, symbols)
    funds.sync_dividends(conn, now, funds.fetch_dividends, symbols=("VOO", "XLK", "SPY"))
    funds.restore(conn, old)
    if repair_plan:
        signal = pending["signal_day"]
        trade_day = dt.date.fromisoformat(signal)
        check = conn.execute("SELECT close,checked_at FROM double7_checks WHERE day=?", (signal,)).fetchone()
        vintage = dt.datetime.fromisoformat(check[1]).astimezone(NY).date().isoformat()
        refs = {"XLK": funds.day_price(conn, "XLK", check[0], signal, vintage)}
        for symbol in {pending["buy"], pending["sell"]} - {"XLK", "CASH"}:
            bars, _ = fetch(symbol, trade_day, trade_day)
            refs[symbol] = funds.day_price(conn, symbol, bars[signal]["close"], signal, today)
        with conn:
            state = funds.balance(conn)
            funds.order(
                conn,
                signal,
                "plan",
                signal,
                pending["buy"],
                refs.get(state["held"]),
                refs[pending["buy"]],
            )
    if due > now.timestamp():
        return f"已按 {funds.CAPITAL_CENTS / 100:,.0f} 美元本金补齐资金账本"
    warmup = first
    for _ in range(199):
        warmup = previous_day(warmup)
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
    window = list(sessions_between(warmup, last)) if first <= last else []
    for i in range(199, len(window)):
        day = dt.date.fromisoformat(window[i])
        if pending:
            if pending["due"] != day.isoformat():
                raise ValueError("待换仓交易日与执行顺序不一致")
            held = fill(pending)
            fills += 1
            pending = None
        bars, source = series("XLK", day, indicators=True)
        signal = day.isoformat()
        execution_day = next_regular_day(day)
        base = "VOO" if execution_day.isoformat() >= first_voo else "SPY"
        close, mean, low, high, target, reason = decision(
            held, [bars[k]["close"] for k in window[i - 199 : i + 1]], base
        )
        # The closing mark belongs to the ETF actually held across the upgrade.
        mark_base = held if held in ("SPY", "VOO") else base
        refs = {"XLK": funds.day_price(conn, "XLK", close, signal, today)}
        for symbol in {mark_base, target} - {"XLK"}:
            quotes, _ = series(symbol, day, close_only=True)
            refs[symbol] = funds.day_price(conn, symbol, quotes[signal]["close"], signal, today)
        with conn:
            conn.execute(
                "INSERT INTO double7_marks(day,base_close,xlk,base_symbol) VALUES(?,?,?,?)",
                (signal, float(refs[mark_base]), float(refs["XLK"]), mark_base),
            )
            conn.execute(
                """INSERT INTO double7_checks
                (day,close,sma200,low7,high7,source,held,target,reason,trigger,checked_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                (day.isoformat(), close, mean, low, high, source, held, target, reason, trigger, stamp),
            )
            if target != held:
                funds.order(
                    conn, signal, "plan", signal, target, refs.get(held), refs[target]
                )
                conn.execute(
                    "INSERT INTO double7_switches(signal_day,due,sell,buy) VALUES(?,?,?,?)",
                    (signal, execution_day.isoformat(), held, target),
                )
                status = "expired" if now.timestamp() >= regular_bounds(execution_day)[0] else "pending"
                conn.execute(
                    "INSERT INTO double7_notices(signal_day,kind,status) VALUES(?, 'plan', ?)",
                    (day.isoformat(), status),
                )
        checks += 1
        if target != held:
            pending = conn.execute(
                "SELECT * FROM double7_switches WHERE signal_day=?", (day.isoformat(),)
            ).fetchone()
    if pending and now.timestamp() >= regular_bounds(dt.date.fromisoformat(pending["due"]))[0] + OPEN_DELAY:
        fill(pending)
        fills += 1
    return f"已检查 {checks} 个收盘，记录 {fills} 次模拟成交"


def deliver(conn, now, send, label="Double 7"):
    rows = conn.execute(
        """SELECT n.kind, s.due, s.signal_day, o.*, r.previous_buy, r.previous_notice_status,
        p.status AS plan_status, p.adjusted, a.notice_status AS old_capital_notice
        FROM double7_notices n JOIN double7_switches s USING(signal_day)
        LEFT JOIN double7_plan_revisions r ON r.signal_day=n.signal_day
        LEFT JOIN double7_orders_20k a ON a.signal_day=n.signal_day AND a.phase='plan' AND a.was_pending
        LEFT JOIN double7_notices p ON p.signal_day=n.signal_day AND p.kind='plan'
        LEFT JOIN double7_orders o ON o.signal_day=s.signal_day AND o.phase=n.kind
        WHERE n.status IN ('pending','failed') AND n.retry_at <= ? ORDER BY s.due, n.kind DESC""",
        (int(now.timestamp()),),
    ).fetchall()
    for row in rows:
        plan = row["kind"] == "plan"
        due = dt.date.fromisoformat(row["due"])
        expired = plan and now.timestamp() >= regular_bounds(due)[0]
        if expired:
            status = "expired"
        elif row["phase"] is None:
            continue
        else:
            action = (
                "次日开盘计划"
                if plan
                else ("模拟成交补记" if due < now.astimezone(NY).date() else "开盘模拟成交")
            )
            legs = []
            if row["adjusted"] and (plan or row["plan_status"] != "sent"):
                if plan:
                    action = "更正开盘计划"
                legs.append("已更新费用或分红后的预算")
            if row["previous_notice_status"] == "sent" and (plan or row["plan_status"] != "sent"):
                if plan:
                    action = "更正开盘计划"
                legs.append(f"原买入 {row['previous_buy']} 计划已撤销")
            if row["old_capital_notice"] == "sent" and (plan or row["plan_status"] != "sent"):
                if plan:
                    action = "更正开盘计划"
                legs.append(f"本金调整为 ${funds.CAPITAL_CENTS / 100:,.0f}，原股数已更新")
            if row["sell_qty"]:
                legs.append(
                    f"卖出 {row['sell']} {row['sell_qty']:g} 股 × ${row['sell_price']:.4f} = ${row['sell_cents'] / 100:,.2f}"
                )
            if row["buy_qty"]:
                legs.append(
                    f"买入 {row['buy']} {row['buy_qty']} 股 × ${row['buy_price']:.4f} = ${row['buy_cents'] / 100:,.2f}"
                )
            else:
                legs.append(f"现金不足以买入 1 股 {row['buy']}，保留现金")
            fees = (row["buy_fee"] + row["sell_fee"]) / 100
            status = send(
                label + " · " + action,
                [
                    f"{due} 美东开盘 · " + ("收盘估算 · " if plan else "") + "，".join(legs),
                    f"费用 ${fees:,.2f} · 余款 ${row['cash_after'] / 100:,.2f}",
                ],
            )
        with conn:
            conn.execute(
                "UPDATE double7_notices SET status=?, retry_at=? WHERE signal_day=? AND kind=?",
                (status, int(now.timestamp()) + RETRY, row["signal_day"], row["kind"]),
            )


HISTORY_PAGE_SIZE = 5


def history_page(conn, page=1, limit=HISTORY_PAGE_SIZE):
    """Paginate the rotation records, newest first, keeping every saved switch."""
    limit = max(1, min(50, int(limit)))
    page = max(1, int(page))
    total = conn.execute("SELECT COUNT(*) FROM double7_switches").fetchone()[0]
    pages = max(1, (total + limit - 1) // limit)
    page = min(page, pages)
    history = [
        dict(row)
        for row in conn.execute(
            """SELECT s.*, c.trigger, p.status AS plan_notice, f.status AS fill_notice,
            r.previous_buy AS revised_from, a.signal_day IS NOT NULL AS resized_fill
            FROM double7_switches s JOIN double7_checks c ON c.day=s.signal_day
            LEFT JOIN double7_plan_revisions r ON r.signal_day=s.signal_day
            LEFT JOIN double7_orders_20k a ON a.signal_day=s.signal_day AND a.phase='fill'
            LEFT JOIN double7_notices p ON p.signal_day=s.signal_day AND p.kind='plan'
            LEFT JOIN double7_notices f ON f.signal_day=s.signal_day AND f.kind='fill'
            ORDER BY s.due DESC LIMIT ? OFFSET ?""",
            (limit, (page - 1) * limit),
        )
    ]
    orders = {}
    if history:
        for row in conn.execute(
            "SELECT * FROM double7_orders WHERE signal_day>=?", (history[-1]["signal_day"],)
        ):
            orders[(row["signal_day"], row["phase"])] = dict(row)
        for row in history:
            row["plan"] = orders.get((row["signal_day"], "plan"))
            row["fill"] = orders.get((row["signal_day"], "fill"))
    return {"items": history, "total": total, "page": page, "pages": pages, "page_size": limit}


def dashboard(conn, now, history_page_no=1):
    latest, pending = progress(conn)
    last = (
        conn.execute("SELECT * FROM double7_checks WHERE day=?", (latest.isoformat(),)).fetchone()
        if latest
        else None
    )
    history = history_page(conn, history_page_no)
    pending_view = dict(pending) if pending else None
    if pending_view:
        plan = conn.execute(
            "SELECT * FROM double7_orders WHERE signal_day=? AND phase='plan'", (pending["signal_day"],)
        ).fetchone()
        pending_view["plan"] = dict(plan) if plan else None
    account = funds.account_view(conn, now)
    today = now.astimezone(NY).date().isoformat()
    job = conn.execute(
        "SELECT finished_at, status, summary, error FROM job_runs_log WHERE job_type='double7' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    return {
        "held": account.get("held"),
        "account": account,
        "dividends": funds.dividend_view(conn, now),
        "paid_fees": conn.execute("SELECT COALESCE(SUM(buy_fee+sell_fee),0) FROM double7_orders WHERE phase='fill'").fetchone()[0],
        "pending": pending_view,
        "last_check": dict(last) if last else None,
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
