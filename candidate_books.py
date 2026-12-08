"""Funded forward paper portfolios and separate user-entered trade journals."""
import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from uuid import UUID

import a3_2x
import core_satellite as cs
import donchian_turtle as turtle
import double7
import monthly_momentum as monthly
from double7_fees import cents
from exchange_calendar import NY, last_close, next_regular_day, previous_day, regular_bounds
import candidate_reviews
import candidate_diagnostics as diagnostics
from strategy_names import RESEARCH_NAMES, TAB_NAMES

CAPITAL = 1_000_000  # USD cents per portfolio, in each of the two books.
FIRST_TRADE_DAY = date(2026, 12, 1)
FIRST_SIGNAL_DAY = previous_day(FIRST_TRADE_DAY).isoformat()
PORTFOLIOS = {
    "balanced": (TAB_NAMES["balanced"], {"a3": 50, "monthly": 50}, "combo_50_50"),
    "leveraged": (TAB_NAMES["leveraged"], {"l2": 50, "monthly": 50}, "combo_2x_mm"),
    "triple": (TAB_NAMES["triple"], {"l2": 35, "monthly": 35, "turtle": 30}, None),
}
LABELS = {"a3": TAB_NAMES["a3"], "l2": TAB_NAMES["a3_2x"], "monthly": RESEARCH_NAMES["mm_ew_40_60"],
          "turtle": RESEARCH_NAMES["donchian_20"]}
EXTRA_SYMBOLS = (*a3_2x.SIGNAL_TARGETS, *a3_2x.EXEC_TARGETS)
DB = "candidate_portfolios.db"


def connect(directory):
    conn = sqlite3.connect(directory / DB, timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def initialize(conn):
    conn.executescript(diagnostics.SCHEMA)
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS candidate_days(
          portfolio TEXT, day TEXT, equity INTEGER NOT NULL, books TEXT NOT NULL, fills TEXT NOT NULL,
          PRIMARY KEY(portfolio,day));
        CREATE TABLE IF NOT EXISTS candidate_days_legacy(
          portfolio TEXT, day TEXT, equity INTEGER NOT NULL, books TEXT NOT NULL, fills TEXT NOT NULL,
          PRIMARY KEY(portfolio,day));
        CREATE TABLE IF NOT EXISTS candidate_plans(
          portfolio TEXT, due TEXT, signal_day TEXT NOT NULL, created TEXT NOT NULL,
          inputs TEXT NOT NULL, advice TEXT NOT NULL, phase TEXT NOT NULL, opened_books TEXT, open_fills TEXT,
          PRIMARY KEY(portfolio,due));
        CREATE TABLE IF NOT EXISTS candidate_status(
          portfolio TEXT PRIMARY KEY, checked TEXT NOT NULL, message TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS candidate_manual(
          id INTEGER PRIMARY KEY AUTOINCREMENT, portfolio TEXT NOT NULL, request_id TEXT NOT NULL, stamp TEXT NOT NULL,
          ticker TEXT NOT NULL, side TEXT NOT NULL, qty TEXT NOT NULL, price TEXT NOT NULL, fee INTEGER NOT NULL,
          UNIQUE(portfolio,request_id));
    """)
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        for key, (_, weights, _) in PORTFOLIOS.items():
            first = conn.execute("SELECT MIN(day) FROM candidate_days WHERE portfolio=?", (key,)).fetchone()[0]
            if first == FIRST_SIGNAL_DAY:
                continue
            if first is not None:
                conn.execute("DELETE FROM research_months WHERE portfolio=?", (key,))
                conn.execute("DELETE FROM research_books WHERE portfolio=?", (key,))
                # Preserve the old simulated path before replaying with a different initial balance date.
                conn.execute("INSERT INTO candidate_days_legacy SELECT * FROM candidate_days WHERE portfolio=?", (key,))
                conn.execute("DELETE FROM candidate_days WHERE portfolio=?", (key,))
                conn.execute("DELETE FROM candidate_plans WHERE portfolio=?", (key,))
                conn.execute("DELETE FROM candidate_status WHERE portfolio=?", (key,))
            books = {s: cs.account(CAPITAL * w // 100) for s, w in weights.items()}
            conn.execute("INSERT INTO candidate_days VALUES(?,?,?,?,?)",
                         (key, FIRST_SIGNAL_DAY, CAPITAL, json.dumps(books), "[]"))


def next_required(directory):
    if not (directory / DB).is_file():
        return FIRST_SIGNAL_DAY
    with closing(connect(directory)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='candidate_days'").fetchone():
            return FIRST_SIGNAL_DAY
        progress = {row["portfolio"]: row for row in conn.execute(
            "SELECT portfolio,MIN(day) AS seed,MAX(day) AS settled FROM candidate_days GROUP BY portfolio"
        )}
        if any(key not in progress or progress[key]["seed"] != FIRST_SIGNAL_DAY for key in PORTFOLIOS):
            return FIRST_SIGNAL_DAY
        return min(progress[key]["settled"] for key in PORTFOLIOS)


def earliest_research_gap(directory):
    """Old accounts may have settled months before the new price archive was installed."""
    if not (directory / DB).is_file():
        return FIRST_SIGNAL_DAY
    with closing(connect(directory)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='research_market'").fetchone():
            return FIRST_SIGNAL_DAY
        gaps = [conn.execute("""SELECT min(d.day) FROM candidate_days d
                 WHERE NOT EXISTS (SELECT 1 FROM research_market m WHERE m.day=d.day)""").fetchone()[0]]
        for key in PORTFOLIOS:
            end = conn.execute("SELECT max(day) FROM candidate_days WHERE portfolio=?", (key,)).fetchone()[0]
            arms = dict(conn.execute("SELECT arm,max(day) FROM research_books WHERE portfolio=? GROUP BY arm",(key,)))
            needed = ["voo","macro","ai"] + (["single"] if key!="balanced" else [])
            oldest = min(arms.get(arm,FIRST_SIGNAL_DAY) for arm in needed)
            if end and oldest<end:
                gaps.append(oldest)
        return min((d for d in gaps if d), default=None)


def a3_open(book, target, plan, opens, actions, advised=None):
    """Follow the frozen A3 target using this sleeve's own cash and whole ETF shares."""
    fills = []
    held = next(iter(book["positions"]), None)
    if held:
        pos = book["positions"][held]
        event = actions.get(held, {})
        split = event.get("split", 1)
        pos["qty"] *= split
        pos["mark"] /= split
        pos["cost"] /= split
        income = round(pos["qty"] * event.get("dividend", 0) * 100)
        book["cash"] += income
        book["dividends"] += income
        pos["flow"] += income
    if held != target:
        if held and (advised is None or (held, "sell") in advised):
            cs.trade(book, held, -book["positions"][held]["qty"], opens[held], "A3 换出", plan, fills, .0005)
        if advised is None or (target, "buy") in advised:
            cs.trade(book, target, book["cash"] / (100 * opens[target]), opens[target], "A3 目标仓位", plan, fills, .0005)
    return fills


def execute_open(sleeve, book, signal, due, opens, target_for, actions_for, live_price=None, advised=None, config=None):
    if sleeve in ("a3", "l2"):
        target = target_for(sleeve, signal["day"])
        allowed = a3_2x.SIGNAL_TARGETS if sleeve == "a3" else a3_2x.EXEC_TARGETS
        if target not in ("VOO", *allowed):
            raise ValueError(f"等待 {signal['day']} {LABELS[sleeve]} 收盘决策")
        needed = set(book["positions"]) | {target}
        plan = {"day": signal["day"], "due": due, "allow_fractional": False, "target": target}
    else:
        engine = monthly if sleeve == "monthly" else turtle
        if sleeve == "turtle" and not {"donchian_ranking", "below_low10"} <= signal.keys():
            raise ValueError(f"等待 {signal['day']} 海龟筛选数据")
        model = "monthly_ew" if sleeve == "monthly" else "donchian_pure"
        plan = engine.terms(signal, due, config if config is not None else engine.DEFAULT_CONFIG)
        needed = engine.required_prices(book, plan)
    if live_price:
        for symbol in sorted(needed - opens.keys()):
            opens[symbol] = live_price(symbol)
    missing = needed - opens.keys()
    if missing:
        raise ValueError(f"{due} 缺少开盘价 " + "、".join(sorted(missing)))
    actions = actions_for(needed, due)
    if sleeve in ("a3", "l2"):
        orders = a3_open(book, target, plan, opens, actions, advised)
    else:
        orders = engine.process_open(book, plan, model, opens, actions, advised=advised)
    return plan, orders


def prepare(conn, key, books, market, day, due, target_for, now, phase="planned"):
    saved = conn.execute("SELECT * FROM candidate_plans WHERE portfolio=? AND due=?", (key, due)).fetchone()
    if saved:
        return saved
    signal = market.get("signals", {}).get(day)
    if not signal or signal.get("day") != day:
        raise ValueError(f"等待 {day} 收盘信号")
    targets = {s: target_for(s, day) for s in books if s in ("a3", "l2")}
    advice = preview(deepcopy(books), market, day, due, lambda s, _: targets[s])
    if advice["message"]:
        raise ValueError(advice["message"])
    configs = {s: engine.DEFAULT_CONFIG for s, engine in (("monthly", monthly), ("turtle", turtle)) if s in books}
    inputs = {"signal": signal, "targets": targets, "configs": configs}
    with conn:
        conn.execute("""INSERT OR IGNORE INTO candidate_plans
            (portfolio,due,signal_day,created,inputs,advice,phase) VALUES(?,?,?,?,?,?,?)""",
            (key, due, day, now.isoformat(), json.dumps(inputs),
             json.dumps(advice, ensure_ascii=False), phase))
    return conn.execute("SELECT * FROM candidate_plans WHERE portfolio=? AND due=?", (key, due)).fetchone()


def advance(conn, key, market, target_for, actions_for, now=None, live_price=None):
    """Freeze the close signal, book the open once, then settle stops and NAV at the confirmed close."""
    now = now or datetime.now(NY)
    confirmed = market.get("confirmed")
    if not confirmed:
        raise ValueError("等待纳指扫描生成确认收盘行情")
    while True:
        last = conn.execute("SELECT day,books FROM candidate_days WHERE portfolio=? ORDER BY day DESC LIMIT 1",
                            (key,)).fetchone()
        prev, books = last["day"], json.loads(last["books"])
        due_date = next_regular_day(date.fromisoformat(prev))
        due = due_date.isoformat()
        if prev > confirmed:
            return f"等待 {prev} 收盘信号"
        try:
            saved = prepare(conn, key, books, market, prev, due, target_for, now)
        except ValueError as exc:
            if due > confirmed:
                return str(exc)
            raise
        opening, _ = regular_bounds(due_date)
        if due > confirmed and due_date < now.astimezone(NY).date():
            return f"建议已保存，等待补齐 {due} 的交易行情"
        if now.timestamp() < opening:
            return f"建议已保存，等待 {due} 美东开盘"
        inputs = json.loads(saved["inputs"])
        signal, targets, configs = inputs["signal"], inputs["targets"], inputs["configs"]
        bars = market.get("bars", {}).get(due, {})
        if saved["phase"] == "planned":
            opens = {s: b["open"] for s, b in bars.items() if b.get("open", 0) > 0}
            fetch_price = live_price if due > confirmed and now.timestamp() >= opening + 60 else None
            if not opens and due > confirmed and not fetch_price:
                return f"建议已保存，等待 {due} 开盘价"
            fills = []
            advised_fills = json.loads(saved["advice"])["fills"]
            for sleeve, book in books.items():
                permitted = {(f["ticker"], f["side"]) for f in advised_fills if f["sleeve"] == sleeve}
                _, orders = execute_open(sleeve, book, signal, due, opens, lambda s, _: targets[s], actions_for,
                                         live_price=fetch_price, advised=permitted, config=configs.get(sleeve))
                fills.extend(dict(o, sleeve=sleeve) for o in orders)
            with conn:
                conn.execute("""UPDATE candidate_plans SET phase='open',opened_books=?,open_fills=?
                               WHERE portfolio=? AND due=? AND phase='planned'""",
                             (json.dumps(books), json.dumps(fills, ensure_ascii=False), key, due))
            continue
        if due > confirmed:
            return f"{due} 开盘建议已执行，等待收盘核验止损和净值"
        books = json.loads(saved["opened_books"])
        fills = json.loads(saved["open_fills"])
        for sleeve, book in books.items():
            plan = {"day": prev, "due": due, "allow_fractional": configs.get(sleeve, {}).get("allow_fractional", False)}
            fills.extend(dict(o, sleeve=sleeve) for o in cs.process_close(book, plan, bars))
        equity = sum(cs.equity(b) for b in books.values())
        with conn:
            conn.execute("INSERT OR IGNORE INTO candidate_days VALUES(?,?,?,?,?)",
                         (key, due, equity, json.dumps(books), json.dumps(fills, ensure_ascii=False)))
            conn.execute("UPDATE candidate_plans SET phase='closed' WHERE portfolio=? AND due=?", (key, due))



def frozen_target(directory, sleeve, day):
    path = directory / ("a3_review.db" if sleeve == "a3" else "a3_2x_review.db")
    if path.is_file():
        with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as source:
            row = source.execute("SELECT target FROM double7_checks WHERE day=?", (day,)).fetchone()
            if row:
                # Old A3 ledgers used SPY to denote the base leg. These portfolios implement it with VOO.
                return "VOO" if row[0] == "SPY" else row[0]


def sync(directory, market, now):
    today = now.astimezone(NY).date()

    @lru_cache(maxsize=None)
    def live_price(symbol):
        opening, _ = regular_bounds(today)
        series, _ = double7.live_open(symbol, today, opening)
        return series[today.isoformat()]["open"]

    with closing(connect(directory)) as conn, closing(sqlite3.connect(directory / "monthly_momentum.db", timeout=15)) as cache:
        monthly.init(cache)
        diagnostics.archive(conn, market)
        for key in PORTFOLIOS:
            try:
                status = advance(conn, key, market, lambda sleeve, day: frozen_target(directory, sleeve, day),
                                 lambda syms, day: monthly.actions_for(cache, syms, day, today.isoformat()), now, live_price)
            except (ValueError, KeyError, OSError, RuntimeError, sqlite3.Error) as exc:
                status = str(exc)
            with conn:
                conn.execute("INSERT OR REPLACE INTO candidate_status VALUES(?,?,?)", (key, now.isoformat(), status))

            # Older releases recorded actual fills only. Rebuild historical references where the original inputs exist.
            for row in conn.execute("""SELECT d.day,d.books FROM candidate_days d WHERE d.portfolio=?
                AND d.day<(SELECT MAX(day) FROM candidate_days WHERE portfolio=?)
                AND NOT EXISTS(SELECT 1 FROM candidate_plans p WHERE p.portfolio=d.portfolio AND p.signal_day=d.day)
                ORDER BY d.day""", (key, key)).fetchall():
                day = row["day"]
                if day in market.get("signals", {}) and day in market.get("bars", {}):
                    due = next_regular_day(date.fromisoformat(day)).isoformat()
                    try:
                        prepare(conn, key, json.loads(row["books"]), market, day, due,
                                lambda s, d: frozen_target(directory, s, d), now, "rebuilt")
                    except (ValueError, KeyError, sqlite3.Error):
                        continue


def manual_state(conn, key, quotes=None):
    cash, fees = CAPITAL, 0
    balances = {}
    records = []
    for raw in conn.execute("SELECT * FROM candidate_manual WHERE portfolio=? ORDER BY stamp,id", (key,)):
        row = dict(raw)
        ticker, side = row["ticker"], row["side"]
        qty, price = Decimal(row["qty"]), Decimal(row["price"])
        held = balances.get(ticker, Decimal(0))
        amount = cents(qty * price)
        if side == "buy":
            held += qty
            cash -= amount
        elif side == "sell":
            held -= qty
            cash += amount
        elif side == "dividend":
            cash += amount
        else:
            if held <= 0:
                raise ValueError("登记拆股时需要有该标的持仓")
            held *= qty
        cash -= row["fee"]
        fees += row["fee"]
        if held < 0 or cash < 0:
            raise ValueError("该成交将导致现金或持仓不足，请核对金额及成交顺序")
        balances[ticker] = held
        records.append(row)
    positions, value = [], cash
    for ticker, qty in sorted(balances.items()):
        if qty:
            price = (quotes or {}).get(ticker, {}).get("close")
            marked = cents(qty * Decimal(str(price))) if price else None
            positions.append(dict(ticker=ticker, qty=str(qty), market=marked))
            value = value + marked if value is not None and marked is not None else None
    return dict(cash=cash, equity=value, fees=fees, positions=positions, trades=records[::-1])


def number(raw, minimum, maximum=10**9):
    try:
        value = Decimal(str(raw))
        if value.is_finite() and minimum <= value <= maximum and value == value.quantize(Decimal(".00000001")):
            return value
    except (InvalidOperation, ValueError):
        pass
    raise ValueError("金额、数量或比例无效，最多八位小数")


def record(conn, key, body, now):
    try:
        request_id = str(UUID(str(body.get("request_id"))))
        stamp = datetime.fromisoformat(body["stamp"])
        if stamp.utcoffset() is None or stamp > now:
            raise ValueError
    except (TypeError, KeyError, ValueError, OverflowError):
        raise ValueError("请核对成交时间与记录编号") from None
    ticker = str(body.get("ticker", "")).strip().upper()
    if ticker not in (*monthly.ALL_MANUAL_SYMBOLS, *EXTRA_SYMBOLS):
        raise ValueError("请选择组合股票池内的标的")
    side = body.get("side")
    if side not in ("buy", "sell", "dividend", "split"):
        raise ValueError("无效的登记类型")
    qty = number(body.get("qty"), Decimal(".00000001"))
    price = Decimal(0) if side == "split" else number(body.get("price"), Decimal(".00000001"))
    fee = cents(number(body.get("fee", 0), 0))
    values = (key, request_id, stamp.astimezone(timezone.utc).isoformat(), ticker, side, str(qty), str(price), fee)
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        prior = conn.execute("SELECT * FROM candidate_manual WHERE portfolio=? AND request_id=?", values[:2]).fetchone()
        if prior:
            if tuple(prior)[1:] != values:
                raise ValueError("记录编号已被使用")
        else:
            conn.execute("INSERT INTO candidate_manual(portfolio,request_id,stamp,ticker,side,qty,price,fee) VALUES(?,?,?,?,?,?,?,?)", values)
            manual_state(conn, key)


def remove(conn, key, trade_id):
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        if not conn.execute("DELETE FROM candidate_manual WHERE portfolio=? AND id=?", (key, trade_id)).rowcount:
            raise ValueError("找不到这笔成交")
        manual_state(conn, key)


def preview(books, market, day, due, target_for):
    signal = market.get("signals", {}).get(day)
    closes = {s: b["close"] for s, b in market.get("bars", {}).get(day, {}).items() if b.get("close", 0) > 0}
    if not signal or not closes:
        return {"message": f"等待 {day} 收盘信号及报价", "fills": []}
    fills, messages, legs = [], [], {}
    for sleeve, book in books.items():
        starting = not book.get("started")
        held = sorted(book["positions"])
        try:
            plan, orders = execute_open(sleeve, book, signal, due, closes, target_for, lambda *_: {})
            if sleeve in ("a3", "l2"):
                reason = "收盘目标 " + plan["target"]
            else:
                gate = "QQQ 趋势门控开启" if plan["gate"] else "QQQ 趋势门控关闭"
                if sleeve == "monthly":
                    timing = "首次配置" if starting else "月初调仓" if plan["monthly"] else "日常持仓风控"
                else:
                    timing = "20 日突破与退出检查"
                reason = gate + " · " + timing
            legs[sleeve] = dict(action="调仓" if orders else "继续持有" if held else "持有现金",
                                holdings=held, reason=reason)
            fills.extend(dict(o, sleeve=sleeve) for o in orders)
        except (ValueError, KeyError, sqlite3.Error) as exc:
            legs[sleeve] = dict(action="等待数据", holdings=held, reason=str(exc))
            messages.append(f"{LABELS[sleeve]} · {exc}")
    return {"message": "；".join(messages), "fills": fills, "legs": legs}


def view(conn, key, market, target_for=None, now=None):
    now = now or datetime.now(NY)
    rows = conn.execute("SELECT day,equity FROM candidate_days WHERE portfolio=? ORDER BY day", (key,)).fetchall()
    day = rows[-1]["day"]
    books = json.loads(conn.execute("SELECT books FROM candidate_days WHERE portfolio=? AND day=?", (key, day)).fetchone()[0])
    fills = []
    for r in conn.execute("SELECT fills FROM candidate_days WHERE portfolio=? AND fills!='[]' ORDER BY day DESC", (key,)):
        fills.extend(reversed(json.loads(r[0])))
    peak, max_dd = CAPITAL, 0
    for r in rows:
        peak = max(peak, r["equity"])
        max_dd = max(max_dd, 1 - r["equity"] / peak)
    checked = conn.execute("SELECT checked,message FROM candidate_status WHERE portfolio=?", (key,)).fetchone()
    quote_day = market.get("confirmed")
    due = next_regular_day(date.fromisoformat(day)).isoformat()
    estimated = None
    daily = candidate_reviews.plans(conn, key)
    current = next((p for p in daily if p["due"] == due), None)
    if not current and target_for and quote_day == day:
        # Each calculation modifies its own disposable copy of the last settled book.
        estimated = preview(deepcopy(books), market, day, due, target_for)
    if current:
        estimated = current["advice"]
    if current and current["phase"] == "open":
        fills = list(reversed(current["open_fills"])) + fills
    expected_date = max(next_regular_day(last_close(now)), FIRST_TRADE_DAY)
    expected = expected_date.isoformat()
    opening, _ = regular_bounds(expected_date)
    return dict(key=key, label=PORTFOLIOS[key][0], start=FIRST_SIGNAL_DAY, first_trade_day=FIRST_TRADE_DAY.isoformat(),
                day=day, capital=CAPITAL,
                equity=rows[-1]["equity"], drawdown=max_dd*100, weights=PORTFOLIOS[key][1], books=books,
                history=[dict(r) for r in reversed(rows[1:])], fills=fills, labels=LABELS, quote_day=quote_day,
                status=dict(checked) if checked else {},
                next_check=(datetime.fromisoformat(checked["checked"]) + timedelta(minutes=5)).isoformat() if checked else None,
                next_day=due, preview=estimated, expected_day=expected, expected_open=opening, daily_plans=daily,
                open_books=(current["open_books"] if current and current["phase"] == "open" else None),
                reviews=candidate_reviews.periods(conn, key),
                research=diagnostics.report(conn, key, day, books, rows[-1]["equity"]),
                manual=manual_state(conn, key, market.get("bars", {}).get(quote_day, {})),
                symbols=sorted(set(monthly.ALL_MANUAL_SYMBOLS) | set(EXTRA_SYMBOLS)))


def ranking(report):
    metrics = report["metrics_10y"]
    base = report["bootstrap_5y_4regimes"]["B_baseline"]["strategies"]
    bear = report["bootstrap_5y_4regimes"]["D_bear_y1"]["strategies"]
    candidates = {research_key: page for page, (_, _, research_key) in PORTFOLIOS.items() if research_key}
    priority = {"combo_2x_mm": "主跟踪", "donchian_20": "第二跟踪", "VOO": "基准", "QQQ": "基准",
                "ndx_pullback": "仅观察", "bottom_reversal": "仅观察"}
    result = []
    for key in report["keys_order"]:
        m = metrics[key]
        level = priority.get(key, "仅观察" if m["tier"] == "X" else "模拟对照")
        result.append(dict(label=RESEARCH_NAMES.get(key, m["label"]), level=level, tier=m["tier"], key=key, page=candidates.get(key),
                           cagr=base[key]["cagr_p50"], risk=bear[key]["mdd_p90"]))
    result.append(dict(label=TAB_NAMES["triple"], level="研究候选", tier=None,
                       key="triple", page="triple", cagr=None, risk=None))
    order = ["主跟踪", "第二跟踪", "模拟对照", "研究候选", "仅观察", "基准"]
    tiers = {name: i for i, name in enumerate("SABCX")}
    return sorted(result, key=lambda r: (order.index(r["level"]), tiers.get(r["tier"], len(tiers)),
                                         r["risk"] if r["risk"] is not None else float("inf")))
