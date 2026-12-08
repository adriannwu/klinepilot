"""Track actionable RS-Momentum signals independently of the scanner's changing ranks."""
import datetime as dt
import math
from http.client import HTTPException
from urllib.parse import urlencode

from data_providers import ALPACA_DATA_BASE, _alpaca_headers, _http_get_json, load_env
from exchange_calendar import NY, last_close, next_regular_day, regular_bounds


def initialize(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS momentum_signals (
            id INTEGER PRIMARY KEY, ticker TEXT NOT NULL, side TEXT NOT NULL,
            session TEXT NOT NULL, price REAL NOT NULL, stop REAL NOT NULL,
            observed_at INTEGER NOT NULL, reason TEXT NOT NULL, plan_day TEXT NOT NULL,
            entry_id INTEGER REFERENCES momentum_signals(id),
            delivery TEXT NOT NULL DEFAULT 'pending', UNIQUE(ticker, side, session),
            UNIQUE(entry_id)
        );
    """)


def last_trades(symbols):
    env = load_env()
    headers = _alpaca_headers(env)
    if not headers:
        raise ValueError("缺少 Alpaca 行情凭据")
    params = urlencode({"symbols": ",".join(sorted(symbols)), "feed": env.get("ALPACA_LIVE_FEED") or "iex"})
    return _http_get_json(f"{ALPACA_DATA_BASE}/stocks/trades/latest?{params}", headers=headers)["trades"]


def fresh_trade(raw, now, opening):
    try:
        at = dt.datetime.fromisoformat(raw["t"])
        price = float(raw["p"])
        if (at.tzinfo and math.isfinite(price) and price > 0
                and max(opening, now.timestamp() - 300) <= at.timestamp() <= now.timestamp()):
            return price, int(at.timestamp())
    except (TypeError, ValueError, KeyError, AttributeError, OverflowError):
        pass
    return None


def deliver(conn, now, send):
    pending = conn.execute("SELECT * FROM momentum_signals WHERE delivery='pending' ORDER BY id").fetchall()
    current = []
    with conn:
        for row in pending:
            day = dt.date.fromisoformat(row["session"])
            expiry = regular_bounds(day if row["side"] == "buy" else next_regular_day(day))[1]
            if now.timestamp() >= expiry:
                conn.execute("UPDATE momentum_signals SET delivery='expired' WHERE id=?", (row["id"],))
            else:
                current.append(row)
    if not current:
        return True
    lines = []
    for row in current:
        symbol_price = f"{row['ticker']} ${row['price']:.2f}"
        if row["side"] == "buy":
            lines.append(f"买入 {symbol_price} · 止损 ${row['stop']:.2f}")
        else:
            lines.append(f"卖出 {symbol_price} · {row['reason']}")
    status = send("动量信号", lines)
    if status in ("sent", "disabled"):
        with conn:
            conn.executemany("UPDATE momentum_signals SET delivery=? WHERE id=?", [(status, r["id"]) for r in current])
        return True
    return False


def advance(conn, plan, send, *, clock=dt.datetime.now):
    now = clock(NY)
    today = now.date()
    opening, closing = regular_bounds(today)
    live = opening <= now.timestamp() < closing
    confirmed = last_close(now)
    plan_current = plan.get("day") == confirmed.isoformat()
    marks = plan.get("marks", {}) if plan_current else {}
    candidates = {r["ticker"]: r for r in plan.get("candidates", [])} if (
        plan_current and live and next_regular_day(confirmed) == today) else {}
    held = {r["ticker"]: r for r in conn.execute("""
        SELECT b.* FROM momentum_signals b WHERE b.side='buy'
        AND NOT EXISTS (SELECT 1 FROM momentum_signals s WHERE s.entry_id=b.id)
    """)}
    symbols = set(held) | set(candidates)
    trades = {}
    quotes_ok = True
    if live and symbols:
        try:
            raw = last_trades(symbols)
            now = clock(NY)
            if now.timestamp() < closing:
                trades = {sym: trade for sym in symbols if (trade := fresh_trade(raw.get(sym), now, opening))}
            quotes_ok = len(trades) == len(symbols)
        except (OSError, HTTPException, KeyError, ValueError) as exc:
            print(f"[RS-Momentum] 最新成交查询失败: {type(exc).__name__}", flush=True)
            quotes_ok = False

    with conn:
        for sym, entry in held.items():
            mark = marks.get(sym)
            stop = entry["stop"]
            if mark and plan["day"] >= entry["session"] and (mark[0] <= stop or mark[0] < mark[1]):
                price, observed = mark[0], regular_bounds(confirmed)[1]
                reason = "收盘触及硬止损" if price <= stop else "收盘跌破 EMA20"
            elif sym in trades and trades[sym][0] <= stop and trades[sym][1] > entry["observed_at"]:
                price, observed = trades[sym]
                reason = "触及硬止损"
            else:
                continue
            session = dt.datetime.fromtimestamp(observed, NY).date().isoformat()
            conn.execute("""
                INSERT INTO momentum_signals(ticker, side, session, price, stop, observed_at, reason, plan_day, entry_id)
                VALUES (?, 'sell', ?, ?, ?, ?, ?, ?, ?)
            """, (sym, session, price, stop, observed, reason, entry["plan_day"], entry["id"]))
            conn.execute("UPDATE momentum_signals SET delivery='superseded' WHERE id=? AND delivery='pending'",
                         (entry["id"],))

        for sym, row in candidates.items():
            if sym in held or sym not in trades:
                continue
            price, observed = trades[sym]
            low, high = map(float, row["entry_zone"].split("-"))
            stop = row["stop_loss"]
            if 0 < stop < price and low <= price <= high:
                conn.execute("""
                    INSERT INTO momentum_signals(ticker, side, session, price, stop, observed_at, reason, plan_day)
                    SELECT ?, 'buy', ?, ?, ?, ?, '进入买区', ? WHERE NOT EXISTS (
                        SELECT 1 FROM momentum_signals WHERE ticker=? AND session=?
                    )
                """, (sym, today.isoformat(), price, stop, observed, plan["day"], sym, today.isoformat()))

    delivered = deliver(conn, now, send)
    return delivered and plan_current and quotes_ok and all(sym in marks for sym in held)
