"""Close-to-close strategy comparison and matched-window entry attribution for A3."""
import datetime as dt
import json
from collections import Counter
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_HALF_UP

import a3_risk as risk
import double7 as d7
import double7_account as funds

TARGETS = ("XLK", "QQQM", "SMH")
SYMBOLS = ("VOO", *TARGETS, "BIL")
RULESET = "a3-selection-v2"


def initialize(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS a3_review_bars(
            day TEXT, symbol TEXT, opening TEXT NOT NULL, closing TEXT NOT NULL, source TEXT NOT NULL,
            PRIMARY KEY(day,symbol));
        CREATE TABLE IF NOT EXISTS a3_review_distributions(
            day TEXT, symbol TEXT, per_share TEXT NOT NULL, PRIMARY KEY(day,symbol));
        CREATE TABLE IF NOT EXISTS a3_review_voo_trend(
            day TEXT PRIMARY KEY, closing TEXT NOT NULL, sma200 TEXT NOT NULL, source TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS a3_review_risk(id INTEGER PRIMARY KEY CHECK(id=1), result TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS a3_review_daily(day TEXT PRIMARY KEY, result TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS a3_review_entries(day TEXT PRIMARY KEY, result TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS a3_review_status(id INTEGER PRIMARY KEY CHECK(id=1),
            version TEXT, through_day TEXT, error TEXT);
    """)


@dataclass
class Account:
    cash: int = funds.CAPITAL_CENTS
    held: str = "CASH"
    qty: Decimal = Decimal(0)
    fees: int = 0
    income: int = 0

    def mark(self, prices):
        return self.cash + (funds.cents(self.qty * prices[self.held]) if self.qty else 0)

    def adjust(self, actions):
        if self.qty:
            split, dividend = actions[self.held]
            self.qty *= split
            income = funds.cents(self.qty * dividend)
            self.income += income
            self.cash += income

    def switch(self, target, day, prices):
        if target == self.held:
            return
        tick = Decimal("0.0001")
        if self.qty:
            price = (prices[self.held] * (1 - funds.SLIPPAGE)).quantize(tick, rounding=ROUND_HALF_UP)
            gross = funds.cents(price * self.qty)
            fee = funds.sale_fees(day, self.qty, price, gross)[0]
            self.cash += gross - fee
            self.fees += fee
        price = (prices[target] * (1 + funds.SLIPPAGE)).quantize(tick, rounding=ROUND_HALF_UP)
        qty, venue = funds.size_purchase(day, self.cash, price)
        fee = funds.COMMISSION + venue if qty else 0
        self.cash -= funds.cents(qty * price) + fee
        self.fees += fee
        self.qty, self.held = Decimal(qty), target if qty else "CASH"


def inputs(conn, checks, now, fetch, dividends):
    days = [row["day"] for row in checks]
    today = now.astimezone(d7.NY).date().isoformat()
    bars = {day: {} for day in days}
    for day, symbol, opening, closing in conn.execute(
        "SELECT day,symbol,opening,closing FROM a3_review_bars WHERE day BETWEEN ? AND ?", (days[0], days[-1])
    ):
        if day in bars:
            bars[day][symbol] = Decimal(opening), Decimal(closing)
    additions = []
    events = {}
    for symbol in SYMBOLS:
        missing = [day for day in days if symbol not in bars[day]]
        if missing:
            series, source = fetch(symbol, dt.date.fromisoformat(missing[0]), dt.date.fromisoformat(missing[-1]))
            for day in missing:
                row = series[day]
                opening, closing = (funds.day_price(conn, symbol, row[k], day, today) for k in ("open", "close"))
                bars[day][symbol] = opening, closing
                additions.append((day, symbol, str(opening), str(closing), source))
        for day, amount in dividends(symbol):
            if day in bars:
                events[day, symbol] = Decimal(str(amount))
    # Preserve the actual reference price for each executed leg and recorded close.
    for day, buy, bought, sell, sold in conn.execute(
        "SELECT day,buy,buy_ref,sell,sell_ref FROM double7_orders WHERE phase='fill'"
    ):
        for symbol, price in ((buy, bought), (sell, sold)):
            if day in bars and symbol in SYMBOLS and price is not None:
                bars[day][symbol] = Decimal(str(price)), bars[day][symbol][1]
    for day, symbol, price in conn.execute("SELECT day,symbol,close FROM double7_symbol_marks"):
        if day in bars and symbol in SYMBOLS:
            bars[day][symbol] = bars[day][symbol][0], Decimal(str(price))
    # A missing XLK snapshot can be legitimate while A3 holds another ETF.
    # Restore only the independent Double 7 signal from data available by that close.
    restored = {}
    incomplete = [day for day, row in zip(days, checks) if not json.loads(row["candidates_json"] or "{}").get("XLK")]
    if incomplete:
        first = dt.date.fromisoformat(incomplete[0])
        for _ in range(199):
            first = d7.previous_day(first)
        last = dt.date.fromisoformat(incomplete[-1])
        series, _ = fetch("XLK", first, last)
        calendar = list(d7.sessions_between(first, last))
        for day in incomplete:
            end = calendar.index(day) + 1
            closes = [series[key]["close"] for key in calendar[end-200:end]]
            close, mean, low, high, _, _ = d7.decision("VOO", closes)
            restored[day] = dict(close=close, sma200=mean, low7=low, high7=high)
    return bars, events, additions, restored


def replay(conn, checks, bars, events, restored, signals):
    accounts = {name: Account() for name in ("A3", "Double 7", "VOO", risk.DEFENSE)}
    peaks = dict.fromkeys(accounts, funds.CAPITAL_CENTS)
    drawdowns = dict.fromkeys(accounts, 0)
    next_targets = dict.fromkeys(accounts, "CASH")
    daily, entries = [], []
    trial = None
    shadow = {}
    previous = None
    previous_equity = funds.CAPITAL_CENTS
    declines = risk.Drawdowns(checks[0]["day"])
    periods = []
    period = None
    for check in checks:
        day = check["day"]
        opening = {s: p[0] for s, p in bars[day].items()}
        close = {s: p[1] for s, p in bars[day].items()}
        if previous:
            if d7.next_regular_day(dt.date.fromisoformat(previous)).isoformat() != day:
                raise ValueError(f"{previous} 至 {day} 缺少收盘信号记录")
            actions = {s: (funds.factor(conn, s, previous, day), events.get((day, s), 0)) for s in SYMBOLS}
            for account in [*accounts.values(), *shadow.values()]:
                account.adjust(actions)
            original, defense = accounts["A3"], accounts[risk.DEFENSE]
            original_open = original.mark(opening)
            parts = Counter({original.held: original_open - previous_equity})
            entering_bil = next_targets[risk.DEFENSE] == "BIL"
            if entering_bil and period is None:
                period = dict(start=day, end=None, original_start=original_open, defense_start=defense.mark(opening))
                periods.append(period)
            if trial and not trial["entry"]:
                trial["gap"] = risk.opening_gap(trial["selected"], bars[previous], opening, actions)
                trial["entry"] = day
                trial["start_cents"] = accounts["A3"].mark(opening)
                shadow = {s: replace(accounts["A3"]) for s in [*trial["candidates"], "VOO"]}
                for s, account in shadow.items():
                    account.switch(s, day, opening)
            elif trial and next_targets["A3"] == "VOO":
                for account in shadow.values():
                    account.switch("VOO", day, opening)
                trial["exit"] = day
                trial["returns"] = {
                    s: round(100 * (a.mark(opening) / trial["start_cents"] - 1), 4) for s, a in shadow.items()
                }
                trial, shadow = None, {}
            for name, account in accounts.items():
                account.switch(next_targets[name], day, opening)
            post_trade = original.mark(opening)
            parts["滑点与费用"] += post_trade - original_open
            previous_equity = original.mark(close)
            parts[original.held] += previous_equity - post_trade
            declines.add(day, previous_equity, parts)
            if period:
                prices = close if entering_bil else opening
                risk.period_returns(period, original.mark(prices), defense.mark(prices))
                if not entering_bil:
                    period["end"] = day
                    period = None
            summary = {}
            for name, account in accounts.items():
                equity = account.mark(close)
                peaks[name] = max(peaks[name], equity)
                drawdowns[name] = min(drawdowns[name], 100 * (equity / peaks[name] - 1))
                summary[name] = dict(equity=equity, fees=account.fees, dividends=account.income,
                                     held=account.held, drawdown=round(drawdowns[name], 2))
            daily.append((day, json.dumps(summary)))
        stats = json.loads(check["candidates_json"] or "{}")
        xlk = stats.get("XLK") or restored.get(day)
        if not xlk:
            raise ValueError(f"{day} 缺少 XLK 决策快照，无法比较 Double 7")
        selected = check["target"]
        if selected not in ("VOO", *TARGETS):
            raise ValueError(f"{day} 不支持的历史底仓 {selected}")
        candidates = {s: stats[s]["rsi2"] for s in TARGETS if stats.get(s)
                      and stats[s]["close"] > stats[s]["sma200"] and stats[s]["close"] == stats[s]["low7"]}
        if selected in TARGETS and check["held"] not in TARGETS:
            if selected not in candidates:
                raise ValueError(f"{day} 入选记录与候选快照不一致")
            trial = dict(day=day, selected=selected, candidates=candidates, entry=None, exit=None, returns={})
            entries.append(trial)
        if accounts["Double 7"].held == "XLK":
            d7_target = "VOO" if xlk["close"] == xlk["high7"] else "XLK"
        else:
            d7_target = "XLK" if xlk["close"] > xlk["sma200"] and xlk["close"] == xlk["low7"] else "VOO"
        next_targets = {"A3": selected, "Double 7": d7_target, "VOO": "VOO"}
        voo_close, sma = signals[day]
        next_targets[risk.DEFENSE] = "BIL" if selected == "VOO" and voo_close < sma else selected
        previous = day
    diagnostics = dict(drawdowns=declines.worst(), periods=periods, signal_day=previous,
                       next_target=next_targets[risk.DEFENSE], voo_close=float(voo_close), sma200=float(sma))
    return daily, [(t["day"], json.dumps(t)) for t in entries], diagnostics


def refresh(conn, now, fetch=None, dividends=None):
    checks = conn.execute("SELECT day,held,target,candidates_json FROM double7_checks ORDER BY day").fetchall()
    if not checks:
        return
    last = checks[-1]["day"]
    status = conn.execute("SELECT version,through_day,error FROM a3_review_status WHERE id=1").fetchone()
    if status and tuple(status) == (RULESET, last, ""):
        return
    try:
        fetch = fetch or d7.fetch_series
        funds.sync_splits(conn, now.astimezone(d7.NY).date().isoformat(), funds.fetch_splits, {"BIL"})
        signals, trend_rows = risk.voo_signals(conn, [row["day"] for row in checks], fetch)
        bars, events, additions, restored = inputs(conn, checks, now, fetch, dividends or funds.fetch_dividends)
        daily, entries, diagnostics = replay(conn, checks, bars, events, restored, signals)
        with conn:
            conn.executemany("INSERT OR REPLACE INTO a3_review_voo_trend VALUES(?,?,?,?)", trend_rows)
            conn.execute("INSERT OR REPLACE INTO a3_review_risk VALUES(1,?)", (json.dumps(diagnostics),))
            conn.executemany("INSERT OR REPLACE INTO a3_review_bars VALUES(?,?,?,?,?)", additions)
            conn.execute("DELETE FROM a3_review_distributions")
            conn.executemany("INSERT INTO a3_review_distributions VALUES(?,?,?)",
                             [(day, sym, str(amount)) for (day, sym), amount in events.items()])
            for table, rows in (("a3_review_daily", daily), ("a3_review_entries", entries)):
                conn.execute("DELETE FROM " + table)
                conn.executemany("INSERT INTO " + table + " VALUES(?,?)", rows)
            conn.execute("INSERT OR REPLACE INTO a3_review_status VALUES(1,?,?, '')", (RULESET, last))
    except (OSError, ValueError, KeyError, TypeError, ArithmeticError) as exc:
        with conn:
            conn.execute("""INSERT INTO a3_review_status VALUES(1,?,NULL,?)
                ON CONFLICT(id) DO UPDATE SET error=excluded.error""", (RULESET, str(exc)))
        return str(exc)


def view(conn):
    status = conn.execute("SELECT through_day,error FROM a3_review_status WHERE id=1").fetchone()
    row = conn.execute("SELECT result FROM a3_review_daily ORDER BY day DESC LIMIT 1").fetchone()
    entries = [json.loads(r[0]) for r in conn.execute("SELECT result FROM a3_review_entries ORDER BY day DESC")]
    risk_row = conn.execute("SELECT result FROM a3_review_risk WHERE id=1").fetchone()
    return dict(risk=json.loads(risk_row[0]) if risk_row else {}, through=status[0] if status else None, error=status[1] if status else None,
                start=conn.execute("SELECT MIN(day) FROM a3_review_daily").fetchone()[0],
                accounts=json.loads(row[0]) if row else {}, entries=entries)
