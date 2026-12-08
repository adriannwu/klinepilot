"""Cash and share ledger for the standalone Double 7 paper account (amounts in USD cents)."""

import datetime as dt
import json
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from data_providers import _http_get_json
from double7_fees import ARCA_SCHEDULE, COMMISSION, FIRST_OFFICIAL_DAY, cents, sale_fees, size_purchase
from exchange_calendar import NY, next_regular_day, regular_bounds

CAPITAL_CENTS = 1_000_000
SLIPPAGE = Decimal("0.0005")


def initialize(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS double7_orders (
            signal_day TEXT NOT NULL, phase TEXT NOT NULL CHECK (phase IN ('plan','fill')),
            day TEXT NOT NULL, sell TEXT NOT NULL, buy TEXT NOT NULL,
            sell_qty REAL NOT NULL, buy_qty INTEGER NOT NULL, sell_ref REAL, buy_ref REAL NOT NULL,
            sell_price REAL, buy_price REAL NOT NULL, sell_cents INTEGER NOT NULL, buy_cents INTEGER NOT NULL,
            sell_fee INTEGER NOT NULL, buy_fee INTEGER NOT NULL, cash_before INTEGER NOT NULL,
            cash_after INTEGER NOT NULL CHECK(cash_after >= 0), PRIMARY KEY(signal_day,phase)
        );
        CREATE INDEX IF NOT EXISTS double7_order_date ON double7_orders(phase,day);
        CREATE TABLE IF NOT EXISTS double7_marks (
            day TEXT PRIMARY KEY, base_close REAL NOT NULL, xlk REAL NOT NULL, base_symbol TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS double7_symbol_marks (
            day TEXT NOT NULL, symbol TEXT NOT NULL, close REAL NOT NULL, PRIMARY KEY(day, symbol)
        );
        CREATE TABLE IF NOT EXISTS double7_splits (
            symbol TEXT NOT NULL, day TEXT NOT NULL, numerator REAL NOT NULL, denominator REAL NOT NULL,
            PRIMARY KEY(symbol,day)
        );
        CREATE TABLE IF NOT EXISTS double7_split_sync (symbol TEXT PRIMARY KEY, through_day TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS double7_plan_revisions (
            signal_day TEXT PRIMARY KEY, revised_at TEXT NOT NULL, previous_buy TEXT NOT NULL,
            previous_reason TEXT NOT NULL, previous_plan TEXT, previous_notice_status TEXT
        );
        CREATE TABLE IF NOT EXISTS double7_dividends (
            symbol TEXT NOT NULL, paid_on TEXT NOT NULL, reference TEXT NOT NULL,
            gross INTEGER NOT NULL CHECK(gross>0), withheld INTEGER NOT NULL CHECK(withheld BETWEEN 0 AND gross),
            posted_at REAL NOT NULL, source TEXT NOT NULL DEFAULT 'manual', per_share REAL,
            PRIMARY KEY(symbol,paid_on,reference)
        );
        CREATE TABLE IF NOT EXISTS double7_budget_revisions (
            id INTEGER PRIMARY KEY, signal_day TEXT NOT NULL, revised_at TEXT NOT NULL,
            previous_plan TEXT NOT NULL, notice_status TEXT
        );
    """)

    with conn:
        conn.execute("BEGIN IMMEDIATE")
        order_columns = {r[1] for r in conn.execute("PRAGMA table_info(double7_orders)")}
        for name in ("buy_venue", "sell_venue", "sec_fee", "taf_fee", "dividends_applied"):
            if name not in order_columns:
                conn.execute(f"ALTER TABLE double7_orders ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0")
        if "fee_schedule" not in order_columns:
            conn.execute("ALTER TABLE double7_orders ADD COLUMN fee_schedule TEXT NOT NULL DEFAULT 'legacy'")
        if "adjusted" not in {r[1] for r in conn.execute("PRAGMA table_info(double7_notices)")}:
            conn.execute("ALTER TABLE double7_notices ADD COLUMN adjusted INTEGER NOT NULL DEFAULT 0")
        dividend_columns = {r[1] for r in conn.execute("PRAGMA table_info(double7_dividends)")}
        if "source" not in dividend_columns:
            conn.execute("ALTER TABLE double7_dividends ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'")
        if "per_share" not in dividend_columns:
            conn.execute("ALTER TABLE double7_dividends ADD COLUMN per_share REAL")
        columns = {r[1] for r in conn.execute("PRAGMA table_info(double7_marks)")}
        if "spy" in columns:
            conn.execute("ALTER TABLE double7_marks RENAME COLUMN spy TO base_close")
            conn.execute("ALTER TABLE double7_marks ADD COLUMN base_symbol TEXT NOT NULL DEFAULT 'SPY'")
        conn.execute("CREATE TABLE IF NOT EXISTS double7_model_change (name TEXT PRIMARY KEY, first_day TEXT NOT NULL)")
        now = dt.datetime.now(NY)
        conn.execute("""INSERT OR IGNORE INTO double7_model_change(name, first_day)
            SELECT 'voo', CASE WHEN EXISTS(SELECT 1 FROM double7_checks) THEN ? ELSE '0001-01-01' END""",
            (now.date().isoformat(),))
        first_resize = archive_legacy_account(conn)
        replace_pending_spy(conn, now)
        if first_resize:
            resize_legacy_orders(conn)
        refresh_pending_costs(conn, now)


def archive_legacy_account(conn):
    # Initialization holds the write lock. The archive and the rebuilt active
    # ledger commit together, so a restart cannot apply the change twice.
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='double7_orders_20k'").fetchone():
        return False
    conn.execute("""CREATE TABLE double7_orders_20k AS
        SELECT o.*, n.status AS notice_status, s.recorded_at IS NULL AS was_pending
        FROM double7_orders o LEFT JOIN double7_switches s USING(signal_day)
        LEFT JOIN double7_notices n ON n.signal_day=o.signal_day AND n.kind=o.phase""")
    conn.execute("CREATE UNIQUE INDEX double7_archive_order ON double7_orders_20k(signal_day,phase)")
    return True


def resize_legacy_orders(conn):
    # Each signal's closing estimate precedes its next-session opening fill.
    orders = conn.execute("""SELECT signal_day,phase,day,sell,buy,sell_ref,buy_ref
        FROM double7_orders ORDER BY signal_day,phase DESC""").fetchall()
    conn.execute("DELETE FROM double7_orders")
    for signal, phase, day, sell, buy, sold_ref, bought_ref in orders:
        state = balance(conn)
        if state["qty"] and (sell != state["held"] or sold_ref is None):
            raise ValueError(f"{day} 原账本缺少 {state['held']} 的卖出参考价")
        sold = Decimal(str(sold_ref)) if state["qty"] else None
        order(conn, signal, phase, day, buy, sold, Decimal(str(bought_ref)), legacy=True)
    conn.execute("""UPDATE double7_notices SET status='pending', retry_at=0
        WHERE kind='plan' AND status IN ('sent','failed') AND signal_day IN
        (SELECT signal_day FROM double7_orders_20k WHERE phase='plan' AND was_pending)""")


def replace_pending_spy(conn, now):
    # Caller holds BEGIN IMMEDIATE. Archive the superseded estimate and its delivery
    # state before invalidating it, so readers see either the old plan or the new one.
    pending = conn.execute("""SELECT s.signal_day, s.sell, c.reason, n.status
        FROM double7_switches s JOIN double7_checks c ON c.day=s.signal_day
        LEFT JOIN double7_notices n ON n.signal_day=s.signal_day AND n.kind='plan'
        WHERE s.recorded_at IS NULL AND s.buy='SPY'""").fetchone()
    if pending is None:
        return
    signal, sell, reason, notice = pending
    cursor = conn.execute("SELECT * FROM double7_orders WHERE signal_day=? AND phase='plan'", (signal,))
    estimate = cursor.fetchone()
    archived = None
    if estimate is not None:
        fields = [column[0] for column in cursor.description]
        archived = json.dumps(dict(zip(fields, estimate, strict=True)))
    conn.execute("""INSERT INTO double7_plan_revisions
        (signal_day, revised_at, previous_buy, previous_reason, previous_plan, previous_notice_status)
        VALUES(?, ?, 'SPY', ?, ?, ?)""", (signal, now.isoformat(timespec="seconds"), reason, archived, notice))
    conn.execute("UPDATE double7_switches SET buy='VOO' WHERE signal_day=?", (signal,))
    new_reason = "首次建立 VOO 基础仓位" if sell == "CASH" else "XLK 达到 7 日收盘高点，切回 VOO"
    conn.execute("UPDATE double7_checks SET target='VOO', reason=? WHERE day=?", (new_reason, signal))
    conn.execute("DELETE FROM double7_orders WHERE signal_day=? AND phase='plan'", (signal,))
    conn.execute("""INSERT INTO double7_notices(signal_day,kind) VALUES(?,'plan')
        ON CONFLICT(signal_day,kind) DO UPDATE SET status='pending', retry_at=0""", (signal,))


def fetch_splits(symbol):
    # The split event carries its own effective timestamp, independent of the monthly chart bars.
    for host in ("query1", "query2"):
        try:
            url = (
                f"https://{host}.finance.yahoo.com/v8/finance/chart/{symbol}"
                "?period1=883612800&period2="
                + str(int(dt.datetime.now(NY).timestamp()) + 86400)
                + "&interval=1mo&events=splits"
            )
            chart = _http_get_json(url, timeout=8)["chart"]["result"][0]
            if chart["meta"]["symbol"] != symbol or not chart.get("timestamp"):
                raise ValueError("拆股日历缺少行情范围")
            events = []
            for item in chart.get("events", {}).get("splits", {}).values():
                day = dt.datetime.fromtimestamp(item["date"], NY).date().isoformat()
                n, d = float(item["numerator"]), float(item["denominator"])
                if not (0 < n < float("inf") and 0 < d < float("inf")):
                    raise ValueError("拆股比例无效")
                events.append((day, n, d))
            return events
        except (OSError, ValueError, KeyError, TypeError, IndexError) as exc:
            if host == "query2":
                raise ValueError(f"等待 {symbol} 拆股记录，暂缓资金计算") from exc


def sync_splits(conn, asof, fetch, symbols):
    for symbol in sorted(symbols - {"CASH"}):
        row = conn.execute("SELECT through_day FROM double7_split_sync WHERE symbol=?", (symbol,)).fetchone()
        if row and row[0] >= asof:
            continue
        events = fetch(symbol)
        with conn:
            conn.executemany(
                "INSERT OR REPLACE INTO double7_splits VALUES(?,?,?,?)",
                [(symbol, *event) for event in events],
            )
            conn.execute("INSERT OR REPLACE INTO double7_split_sync VALUES(?,?)", (symbol, asof))


DIVIDEND_SYMBOLS = ("VOO", "XLK", "SPY", "QQQ", "QQQM", "SMH", "ROM", "QLD", "USD")
DIVIDEND_WINDOW_DAYS = 45


def fetch_dividends(symbol):
    """Yahoo 分红事件：返回按除息日升序的 [(除息日, 每股金额)]。"""
    for host in ("query1", "query2"):
        try:
            url = (
                f"https://{host}.finance.yahoo.com/v8/finance/chart/{symbol}"
                "?period1=883612800&period2="
                + str(int(dt.datetime.now(NY).timestamp()) + 86400)
                + "&interval=1mo&events=div"
            )
            chart = _http_get_json(url, timeout=8)["chart"]["result"][0]
            if chart["meta"]["symbol"] != symbol or not chart.get("timestamp"):
                raise ValueError("分红日历缺少行情范围")
            events = []
            for item in chart.get("events", {}).get("dividends", {}).values():
                day = dt.datetime.fromtimestamp(item["date"], NY).date().isoformat()
                amount = float(item["amount"])
                if not (0 < amount < float("inf")):
                    raise ValueError("每股分红无效")
                events.append((day, amount))
            return sorted(set(events))
        except (OSError, ValueError, KeyError, TypeError, IndexError) as exc:
            if host == "query2":
                raise ValueError(f"等待 {symbol} 分红记录") from exc


def held_before(conn, symbol, day):
    """除息日前一交易日收盘持有的股数，按拆股折算到除息日。"""
    row = conn.execute(
        "SELECT day,buy,buy_qty FROM double7_orders WHERE phase='fill' AND day<? ORDER BY day DESC LIMIT 1",
        (day,),
    ).fetchone()
    if row is None or row[1] != symbol:
        return Decimal(0)
    return Decimal(row[2]) * factor(conn, symbol, row[0], day)


def sync_dividends(conn, now, fetch=fetch_dividends, symbols=DIVIDEND_SYMBOLS):
    """按除息日持股数把 ETF 分红记入模拟账本。手工录入的同季账单优先。"""
    first = conn.execute("SELECT MIN(day) FROM double7_checks").fetchone()[0]
    if first is None:
        return 0
    floor, today = dt.date.fromisoformat(first), now.astimezone(NY).date()
    added = 0
    for symbol in symbols:
        try:
            events = fetch(symbol)
        except (OSError, ValueError, KeyError, TypeError, IndexError):
            continue
        for day, amount in events:
            ex_date = dt.date.fromisoformat(day)
            if not floor <= ex_date <= today:
                continue
            qty = held_before(conn, symbol, ex_date)
            if qty <= 0:
                continue
            gross = cents(qty * Decimal(str(amount)))
            if gross <= 0:
                continue
            window = (
                (ex_date - dt.timedelta(days=DIVIDEND_WINDOW_DAYS)).isoformat(),
                (ex_date + dt.timedelta(days=DIVIDEND_WINDOW_DAYS)).isoformat(),
            )
            if conn.execute(
                "SELECT 1 FROM double7_dividends WHERE symbol=? AND source='manual' AND paid_on BETWEEN ? AND ?",
                (symbol, *window),
            ).fetchone():
                continue
            with conn:
                cursor = conn.execute(
                    """INSERT OR IGNORE INTO double7_dividends
                    (symbol,paid_on,reference,gross,withheld,posted_at,source,per_share)
                    VALUES(?,?,'auto',?,0,?,'auto',?)""",
                    (symbol, day, gross, now.timestamp(), float(amount)),
                )
                if cursor.rowcount:
                    added += 1
                    refresh_pending_costs(conn, now)
    return added


def factor(conn, symbol, after, through):
    result = Decimal(1)
    for n, d in conn.execute(
        "SELECT numerator,denominator FROM double7_splits WHERE symbol=? AND day>? AND day<=? ORDER BY day",
        (symbol, after, through),
    ):
        result *= Decimal(str(n)) / Decimal(str(d))
    return result


def day_price(conn, symbol, price, day, quoted_on):
    value = Decimal(str(price))
    if not value.is_finite() or value <= 0:
        raise ValueError(f"{symbol} {day} 价格无效")
    return value * factor(conn, symbol, day, quoted_on)


def balance(conn, asof=None):
    cutoff = asof if asof is not None else dt.datetime.now(NY).timestamp()
    dividends = conn.execute("SELECT COALESCE(SUM(gross-withheld),0) FROM double7_dividends WHERE posted_at<=?",
                             (cutoff,)).fetchone()[0]
    last = conn.execute(
        "SELECT day,buy,buy_qty,cash_after,buy_ref,dividends_applied FROM double7_orders "
        "WHERE phase='fill' ORDER BY day DESC LIMIT 1"
    ).fetchone()
    if last is None:
        return {"day": "", "held": "CASH", "qty": 0, "cash": CAPITAL_CENTS + dividends,
                "ref": None, "dividends": dividends}
    return {
        "day": last[0],
        "held": last[1] if last[2] else "CASH",
        "qty": last[2],
        "cash": last[3] + dividends - last[5],
        "dividends": dividends,
        "ref": last[4],
    }


def order(conn, signal_day, phase, day, buy, sold_at, bought_at, *, legacy=False):
    trade_day = dt.date.fromisoformat(day)
    if phase == "plan":
        trade_day = next_regular_day(trade_day)
    opening = regular_bounds(trade_day)[0]
    # A delayed fill may only spend dividends posted by that session's open.
    state = balance(conn, opening)
    fee_day = "" if legacy else trade_day.isoformat()
    sell = state["held"]
    qty = Decimal(state["qty"]) * factor(conn, sell, state["day"], day)
    sell_price = (
        (sold_at * (1 - SLIPPAGE)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP) if qty else None
    )
    sell_cents = cents(qty * sell_price) if qty else 0
    sell_fee, sell_venue, sec_fee, taf_fee = sale_fees(fee_day, qty, sell_price, sell_cents)
    budget = state["cash"] + sell_cents - sell_fee
    buy_price = (bought_at * (1 + SLIPPAGE)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    if buy_price <= 0:
        raise ValueError(f"{buy} {day} 模拟成交价无效")
    # Match the research convention: pay the buy commission and retain one dollar for the next order.
    buy_qty, buy_venue = size_purchase(fee_day, budget, buy_price)
    buy_cents = cents(buy_price * buy_qty)
    buy_fee = COMMISSION + buy_venue if buy_qty else 0
    remaining = budget - buy_cents - buy_fee
    conn.execute(
        """INSERT INTO double7_orders (
        signal_day,phase,day,sell,buy,sell_qty,buy_qty,sell_ref,buy_ref,sell_price,buy_price,
        sell_cents,buy_cents,sell_fee,buy_fee,cash_before,cash_after,buy_venue,sell_venue,sec_fee,taf_fee,
        dividends_applied,fee_schedule) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            signal_day,
            phase,
            day,
            sell,
            buy,
            float(qty),
            buy_qty,
            float(sold_at) if qty else None,
            float(bought_at),
            float(sell_price) if qty else None,
            float(buy_price),
            sell_cents,
            buy_cents,
            sell_fee,
            buy_fee,
            state["cash"],
            remaining,
            buy_venue, sell_venue, sec_fee, taf_fee, state["dividends"],
            ARCA_SCHEDULE if fee_day >= FIRST_OFFICIAL_DAY else "legacy",
        ),
    )
    return buy if buy_qty else "CASH"


def missing_fills(conn):
    return conn.execute("""SELECT s.* FROM double7_switches s LEFT JOIN double7_orders o
        ON o.signal_day=s.signal_day AND o.phase='fill' WHERE s.recorded_at IS NOT NULL
        AND o.signal_day IS NULL ORDER BY s.due""").fetchall()


def refresh_pending_costs(conn, now):
    row = conn.execute("""SELECT o.signal_day,s.due,o.buy,o.sell_ref,o.buy_ref,o.fee_schedule,o.dividends_applied
        FROM double7_orders o JOIN double7_switches s USING(signal_day)
        WHERE o.phase='plan' AND s.recorded_at IS NULL""").fetchone()
    if not row:
        return
    signal, due, buy, sold, bought, schedule, applied = row
    opening = regular_bounds(dt.date.fromisoformat(due))[0]
    expected = ARCA_SCHEDULE if due >= FIRST_OFFICIAL_DAY else "legacy"
    if now.timestamp() >= opening or missing_fills(conn):
        return
    if schedule == expected and applied == balance(conn, opening)["dividends"]:
        return
    cursor = conn.execute("SELECT * FROM double7_orders WHERE signal_day=? AND phase='plan'", (signal,))
    previous = dict(zip((column[0] for column in cursor.description), cursor.fetchone(), strict=True))
    conn.execute("""INSERT INTO double7_budget_revisions(signal_day,revised_at,previous_plan,notice_status)
        VALUES(?,?,?,(SELECT status FROM double7_notices WHERE signal_day=? AND kind='plan'))""",
        (signal, now.isoformat(), json.dumps(previous), signal))
    conn.execute("DELETE FROM double7_orders WHERE signal_day=? AND phase='plan'", (signal,))
    order(conn, signal, "plan", signal, buy, Decimal(str(sold)) if sold is not None else None, Decimal(str(bought)))
    conn.execute("""UPDATE double7_notices SET adjusted=1,status='pending',retry_at=0
        WHERE signal_day=? AND kind='plan' AND status='sent'""", (signal,))


def cash_input(value):
    try:
        amount = Decimal(str(value))
        # JSON consumers represent integer cents exactly up to 2**53 - 1.
        if not amount.is_finite() or not 0 <= amount <= Decimal("90071992547409.91"):
            raise ValueError
        result = cents(amount)
        if amount * 100 != result:
            raise ValueError
        return result
    except (InvalidOperation, ValueError):
        raise ValueError("请填写非负美元金额，最多两位小数") from None


def record_dividend(conn, entry, now):
    symbol = str(entry.get("symbol", "")).strip().upper()
    if symbol not in DIVIDEND_SYMBOLS:
        raise ValueError("请选择 VOO、XLK、QQQM、SMH、ROM、QLD、USD 或历史底仓 SPY/QQQ")
    try:
        paid = dt.date.fromisoformat(entry["paid_on"])
    except (TypeError, ValueError, KeyError):
        raise ValueError("请填写有效的美东派息日期") from None
    if paid > now.astimezone(NY).date():
        raise ValueError("请在分红到账后录入")
    gross = cash_input(entry.get("gross_usd"))
    withheld = cash_input(entry.get("withheld_usd", 0))
    if not gross or withheld > gross:
        raise ValueError("税前分红须大于零，扣税不能超过税前金额")
    reference = entry.get("reference", "")
    if not isinstance(reference, str) or len(reference.strip()) > 100:
        raise ValueError("账单编号最多 100 个字符")
    key = (symbol, paid.isoformat(), reference.strip())
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        previous = conn.execute("""SELECT gross,withheld FROM double7_dividends
            WHERE symbol=? AND paid_on=? AND reference=?""", key).fetchone()
        if previous:
            if tuple(previous) != (gross, withheld):
                raise ValueError("同标的、派息日和账单编号已有不同金额，请核对原记录")
            return False
        # A statement entry replaces automatic estimates for the same dividend.
        window = (
            (paid - dt.timedelta(days=DIVIDEND_WINDOW_DAYS)).isoformat(),
            (paid + dt.timedelta(days=DIVIDEND_WINDOW_DAYS)).isoformat(),
        )
        conn.execute(
            "DELETE FROM double7_dividends WHERE symbol=? AND source='auto' AND paid_on BETWEEN ? AND ?",
            (symbol, *window),
        )
        conn.execute(
            """INSERT INTO double7_dividends
            (symbol,paid_on,reference,gross,withheld,posted_at,source)
            VALUES(?,?,?,?,?,?,'manual')""",
            (*key, gross, withheld, now.timestamp()),
        )
        refresh_pending_costs(conn, now)
    return True


def dividend_view(conn, now):
    cutoff = now.timestamp()
    gross, withheld = conn.execute("""SELECT COALESCE(SUM(gross),0),COALESCE(SUM(withheld),0)
        FROM double7_dividends WHERE posted_at<=?""", (cutoff,)).fetchone()
    recent = conn.execute("""SELECT symbol,paid_on,reference,gross,withheld,gross-withheld AS net,
        source,per_share FROM double7_dividends WHERE posted_at<=?
        ORDER BY posted_at DESC,rowid DESC LIMIT 30""", (cutoff,))
    return {"gross": gross, "withheld": withheld, "net": gross - withheld, "recent": [dict(r) for r in recent]}


def restore(conn, rows):
    with conn:
        for row in rows:
            day = row["due"]
            vintage = dt.datetime.fromisoformat(row["recorded_at"]).astimezone(NY).date().isoformat()
            state = balance(conn)
            sold = None
            if state["qty"]:
                if row["sell"] != state["held"]:
                    raise ValueError(f"{day} 原始卖出标的与模拟持仓不符")
                sold = day_price(conn, row["sell"], row["sell_open"], day, vintage)
            bought = day_price(conn, row["buy"], row["buy_open"], day, vintage)
            order(conn, row["signal_day"], "fill", day, row["buy"], sold, bought)


def account_view(conn, now):
    if missing_fills(conn):
        return {"initial_cents": CAPITAL_CENTS, "restoring": True}
    state = balance(conn, now.timestamp())
    day, price, basis = state["day"], state["ref"], "开盘"
    mark = conn.execute(
        "SELECT day, close FROM double7_symbol_marks WHERE symbol=? ORDER BY day DESC LIMIT 1",
        (state["held"],),
    ).fetchone()
    if mark and mark[0] >= day:
        day, price, basis = mark[0], mark[1], "收盘"
    else:
        last = conn.execute("SELECT day,base_close,xlk,base_symbol FROM double7_marks ORDER BY day DESC LIMIT 1").fetchone()
        if last and last[0] >= day:
            legacy = {last[3]: last[1], "XLK": last[2]}.get(state["held"])
            if legacy is not None:
                day, price, basis = last[0], legacy, "收盘"
    qty = Decimal(state["qty"]) * factor(conn, state["held"], state["day"], day)
    value = cents(qty * Decimal(str(price))) if qty else 0
    equity = state["cash"] + value
    return {
        "initial_cents": CAPITAL_CENTS,
        "held": state["held"],
        "qty": float(qty),
        "cash_cents": state["cash"],
        "market_cents": value,
        "equity_cents": equity,
        "pnl_cents": equity - CAPITAL_CENTS,
        "mark_day": day,
        "mark_basis": basis,
        "restoring": False,
    }
