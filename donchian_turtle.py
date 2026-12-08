"""Standalone Donchian-20 Turtle Breakout engine, SQLite persistence, and notifications."""

from strategy_names import TAB_NAMES
import json
import sqlite3
from datetime import date, datetime
from pathlib import Path

import core_satellite as cs
from double7_account import fetch_dividends, fetch_splits
from exchange_calendar import NY, next_regular_day, regular_bounds
from ndx100_backtest import TICKER_NAMES_ZH, UNIVERSE_TICKERS

LABEL = TAB_NAMES["donchian"]
MODELS = {
    "donchian_pure": TAB_NAMES["donchian"],
    "donchian_core40": TAB_NAMES["donchian_core40"],
}
DEFAULT_CONFIG = {
    "capital_usd": 10000.0,
    "core_pct": 40,
    "satellite_slots": 5,
    "use_sma200_gate": True,
    "allow_fractional": True,
}
ALL_MANUAL_SYMBOLS = ("VOO", "SHY") + tuple(UNIVERSE_TICKERS)
TABLES = ("dt_plans", "dt_books", "dt_fills", "dt_nav", "dt_notices")


def init(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS dt_plans(
            day TEXT PRIMARY KEY,
            due TEXT UNIQUE NOT NULL,
            terms TEXT NOT NULL,
            created TEXT NOT NULL,
            phase TEXT NOT NULL,
            note TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS dt_books(
            model TEXT PRIMARY KEY,
            account TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS dt_fills(
            id INTEGER PRIMARY KEY,
            model TEXT NOT NULL,
            day TEXT NOT NULL,
            detail TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS dt_fills_model ON dt_fills(model, id);
        CREATE TABLE IF NOT EXISTS dt_nav(
            model TEXT,
            day TEXT,
            equity INTEGER NOT NULL,
            PRIMARY KEY(model, day)
        );
        CREATE TABLE IF NOT EXISTS dt_actions(
            ticker TEXT PRIMARY KEY,
            through_day TEXT NOT NULL,
            events TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS dt_notices(
            notice_key TEXT PRIMARY KEY,
            day TEXT NOT NULL,
            kind TEXT NOT NULL,
            status TEXT NOT NULL,
            summary TEXT NOT NULL,
            sent_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS dt_config(
            id INTEGER PRIMARY KEY CHECK (id = 1),
            payload TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS double7_manual_holdings(
            ticker TEXT PRIMARY KEY,
            cost_price TEXT NOT NULL,
            quantity TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS double7_manual_trades(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL,
            side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
            traded_at TEXT NOT NULL,
            price TEXT NOT NULL,
            quantity TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS double7_symbol_marks(
            day TEXT NOT NULL,
            symbol TEXT NOT NULL,
            close REAL NOT NULL,
            PRIMARY KEY(day, symbol)
        );
        """
    )
    conn.row_factory = sqlite3.Row


def load_config(conn: sqlite3.Connection) -> dict:
    row = conn.execute("SELECT payload FROM dt_config WHERE id=1").fetchone()
    if not row:
        return dict(DEFAULT_CONFIG)
    try:
        stored = json.loads(row[0])
    except (TypeError, ValueError):
        return dict(DEFAULT_CONFIG)
    return {**DEFAULT_CONFIG, **{k: stored[k] for k in DEFAULT_CONFIG if k in stored}}


def save_config(conn: sqlite3.Connection, updates: dict) -> dict:
    if not isinstance(updates, dict):
        raise ValueError("配置必须是 JSON 对象")
    cur = load_config(conn)
    capital = float(updates.get("capital_usd", cur["capital_usd"]))
    core_pct = int(updates.get("core_pct", cur["core_pct"]))
    slots = int(updates.get("satellite_slots", cur["satellite_slots"]))
    use_gate = bool(updates.get("use_sma200_gate", cur["use_sma200_gate"]))
    allow_frac = bool(updates.get("allow_fractional", cur["allow_fractional"]))

    if not (1000.0 <= capital <= 10_000_000.0):
        raise ValueError("初始本金须在 1,000 ~ 10,000,000 美元之间")
    if not (0 <= core_pct <= 90):
        raise ValueError("海龟核卫版 VOO 底仓比例须在 0% ~ 90% 之间")
    if not (1 <= slots <= 10):
        raise ValueError("海龟突破槽位数须在 1 ~ 10 之间")

    cfg = {
        "capital_usd": round(capital, 2),
        "core_pct": core_pct,
        "satellite_slots": slots,
        "use_sma200_gate": use_gate,
        "allow_fractional": allow_frac,
    }
    with conn:
        conn.execute(
            "INSERT INTO dt_config(id, payload) VALUES(1, ?) "
            "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
            (json.dumps(cfg, ensure_ascii=False),),
        )
    return cfg


def reset(conn: sqlite3.Connection) -> None:
    init(conn)
    with conn:
        for table in TABLES:
            conn.execute(f"DELETE FROM {table}")


def actions_for(conn: sqlite3.Connection, symbols, day: str, today: str) -> dict:
    actions = {}
    for s in sorted(symbols):
        row = conn.execute(
            "SELECT through_day, events FROM dt_actions WHERE ticker=?", (s,)
        ).fetchone()
        if row is None or row[0] < day:
            events = {}
            for d, n, denom in fetch_splits(s):
                events.setdefault(d, {})["split"] = n / denom
            for d, amount in fetch_dividends(s):
                events.setdefault(d, {})["dividend"] = amount
            with conn:
                conn.execute(
                    "INSERT INTO dt_actions VALUES(?,?,?) ON CONFLICT(ticker) DO UPDATE SET "
                    "through_day=excluded.through_day, events=excluded.events "
                    "WHERE excluded.through_day>=through_day",
                    (s, today, json.dumps(events)),
                )
        else:
            events = json.loads(row[1])
        if day in events:
            actions[s] = events[day]
    return actions


def terms(signal: dict, due: str, config: dict) -> dict:
    before, after = date.fromisoformat(signal["day"]), date.fromisoformat(due)
    return {
        **signal,
        **{k: config.get(k, v) for k, v in DEFAULT_CONFIG.items()},
        "due": due,
        "quarter": (before.month - 1) // 3 != (after.month - 1) // 3,
    }


def _model_core_pct(plan: dict, model: str) -> int:
    return 0 if model == "donchian_pure" else int(plan.get("core_pct", DEFAULT_CONFIG["core_pct"]))


def required_prices(book: dict, plan: dict) -> set[str]:
    symbols = set(book["positions"]) | cs.FUNDS
    if not plan["use_sma200_gate"] or plan["gate"]:
        slots = plan["satellite_slots"]
        for p in (plan.get("donchian_ranking") or [])[: slots + 3]:
            symbols.add(p["ticker"])
    return symbols


def process_open(
    book: dict,
    plan: dict,
    model: str,
    opens: dict,
    actions: dict,
    *,
    slip: float = 0.0005,
    mergers: dict | None = None,
    advised: set | None = None,
) -> list[dict]:
    positions, fills = book["positions"], []
    mergers = mergers or {}
    needed = required_prices(book, plan) - mergers.keys()
    missing = sorted(s for s in needed if s not in opens or not (opens[s] > 0))
    if missing:
        raise ValueError("等待开盘价 " + ", ".join(missing))

    nav = cs.equity(book)
    ranking = plan.get("donchian_ranking") or []
    stops = {
        p["ticker"]: p["stop_loss"] / actions.get(p["ticker"], {}).get("split", 1)
        for p in ranking
    }
    for s, pos in positions.items():
        action = actions.get(s, {})
        ratio = action.get("split", 1)
        pos["qty"] *= ratio
        pos["mark"] /= ratio
        pos["cost"] /= ratio
        if pos["stop"]:
            pos["stop"] /= ratio
        dividend = round(pos["qty"] * action.get("dividend", 0) * 100)
        book["cash"] += dividend
        book["dividends"] += dividend
        pos["flow"] += dividend

    def fill(s, qty, reason, stop=None):
        cs.trade(book, s, qty, opens[s], reason, plan, fills, slip, stop=stop)

    gate = not plan["use_sma200_gate"] or plan["gate"]
    below_ema = set(plan.get("below_ema") or [])
    below_low10 = set(plan.get("below_low10") or [])
    blocked = set()

    # 1. Trend-following exit check (winners are kept until stop / 10D low / EMA20 / Bear Gate)
    for s in sorted(set(positions) - cs.FUNDS):
        if s in mergers:
            cs.trade(book, s, -positions[s]["qty"], mergers[s], "现金并购", plan, fills, slip, merger=True)
            blocked.add(s)
            continue
        reason = None
        if positions[s]["stop"] and opens[s] <= positions[s]["stop"]:
            reason = "跳空止损"
        elif s in below_low10:
            reason = "收盘跌破10日低点"
        elif s in below_ema:
            reason = "收盘跌破EMA20"
        elif not gate:
            reason = "QQQ 门控关闭"
        if reason:
            fill(s, -positions[s]["qty"], reason)
            blocked.add(s)

    # 2. Optional VOO core rebalancing (for donchian_core40)
    core_pct = _model_core_pct(plan, model)
    targets = {}
    core_value = (
        positions.get("VOO", {}).get("qty", 0)
        * plan["core_close"]
        / actions.get("VOO", {}).get("split", 1)
    )
    if core_pct > 0 and (plan["quarter"] or not book.get("started")):
        core_value = nav / 100 * core_pct / 100
        targets["VOO"] = core_value
    elif core_pct == 0:
        core_value = 0.0
    book["started"] = True

    # 3. Fill empty slots strictly from new Donchian-20 breakouts
    slots = plan["satellite_slots"]
    held_sat = set(positions) - cs.FUNDS
    free_slots = max(0, slots - len(held_sat))
    if free_slots > 0 and gate and ranking:
        sat_budget = max(0.0, nav / 100 - core_value)
        slot_budget = sat_budget / slots
        added = 0
        for p in ranking:
            t = p["ticker"]
            if t in positions or t in blocked:
                continue
            stop = stops.get(t)
            if stop and opens[t] <= stop:
                continue
            targets[t] = slot_budget
            added += 1
            if added >= free_slots:
                break

    buys = []
    for s, dollars in targets.items():
        change = dollars / opens[s] - positions.get(s, {}).get("qty", 0)
        if advised is not None and (s, "buy" if change > 0 else "sell") not in advised:
            continue
        if abs(change) * opens[s] >= 25:
            if change < 0:
                fill(s, change, "净值再平衡")
            else:
                buys.append((s, change))

    required = (
        sum(q * opens[s] * (1 + slip) + 1.01 + q * 0.0015 for s, q in buys)
        - book["cash"] / 100
    )
    if required > 0 and "SHY" in positions:
        unit = opens["SHY"] * (1 - slip) - 0.003
        qty = (required + 1.03) / unit
        if not plan["allow_fractional"]:
            qty = -int(-qty)
        fill("SHY", -qty, "为新突破释放现金")

    for s, qty in buys:
        fill(s, qty, "核心配置" if s == "VOO" else "海龟20日突破", stops.get(s))

    if book["cash"] >= 2500:
        fill("SHY", book["cash"] / (100 * opens["SHY"]), "余款停泊")
    return fills


def process_close(book: dict, plan: dict, bars: dict, slip: float = 0.0005) -> list[dict]:
    return cs.process_close(book, plan, bars, slip=slip)


def _sync_symbol_marks(conn: sqlite3.Connection, market: dict) -> None:
    bars_map = market.get("bars") or {}
    if not bars_map:
        return
    latest_day = max(bars_map.keys())
    rows = [
        (latest_day, sym, float(b["close"]))
        for sym, b in bars_map[latest_day].items()
        if b.get("close") and float(b["close"]) > 0
    ]
    if rows:
        with conn:
            conn.executemany(
                "INSERT INTO double7_symbol_marks(day, symbol, close) VALUES(?,?,?) "
                "ON CONFLICT(day, symbol) DO UPDATE SET close=excluded.close",
                rows,
            )


def sync(
    conn: sqlite3.Connection,
    market: dict,
    cfg: dict | None = None,
    now: datetime | None = None,
    get_actions=actions_for,
) -> None:
    now = now or datetime.now(NY)
    init(conn)
    if cfg is None:
        cfg = load_config(conn)
    if not market or "confirmed" not in market:
        return
    _sync_symbol_marks(conn, market)
    confirmed = market["confirmed"]
    stamp = now.isoformat(timespec="seconds")

    while True:
        pending = conn.execute(
            "SELECT * FROM dt_plans WHERE phase!='closed' ORDER BY day LIMIT 1"
        ).fetchone()
        if pending is None:
            last = conn.execute("SELECT MAX(due) FROM dt_plans").fetchone()[0]
            day = last or confirmed
            signal = market["signals"].get(day)
            if not signal:
                if last and last <= confirmed:
                    with conn:
                        conn.execute(
                            "UPDATE dt_plans SET note=? WHERE due=?",
                            ("等待补齐 " + last + " 收盘信号", last),
                        )
                return
            due = next_regular_day(date.fromisoformat(day))
            opening, _ = regular_bounds(due)
            if not last and now.timestamp() >= opening:
                return
            plan = terms(signal, due.isoformat(), cfg)
            plan["rebuilt"] = now.timestamp() >= opening
            with conn:
                conn.execute(
                    "INSERT OR IGNORE INTO dt_plans VALUES(?,?,?,?,?,?)",
                    (day, plan["due"], json.dumps(plan), stamp, "pending", "等待下一交易日开盘"),
                )
                for model in MODELS:
                    conn.execute(
                        "INSERT OR IGNORE INTO dt_books VALUES(?,?)",
                        (model, json.dumps(cs.account(round(cfg["capital_usd"] * 100)))),
                    )
            continue

        plan = json.loads(pending["terms"])
        due, phase = plan["due"], pending["phase"]
        opening, _ = regular_bounds(date.fromisoformat(due))
        if now.timestamp() < opening or (phase == "open" and due > confirmed):
            return
        bars = market["bars"].get(due, {})
        try:
            books = {
                r[0]: json.loads(r[1])
                for r in conn.execute("SELECT model, account FROM dt_books")
            }
            if phase == "pending":
                opens = {s: b["open"] for s, b in bars.items()}
                needed = set.union(*(required_prices(b, plan) for b in books.values()))
                if missing := needed - opens.keys():
                    raise ValueError("等待开盘价 " + ", ".join(sorted(missing)))
                actions = get_actions(conn, needed, due, now.astimezone(NY).date().isoformat())

            with conn:
                conn.execute("BEGIN IMMEDIATE")
                if conn.execute("SELECT phase FROM dt_plans WHERE day=?", (plan["day"],)).fetchone()[0] != phase:
                    continue
                for model, book in books.items():
                    if phase == "pending":
                        fills = process_open(book, plan, model, opens, actions)
                    else:
                        fills = process_close(book, plan, bars)
                        conn.execute(
                            "INSERT OR REPLACE INTO dt_nav VALUES(?,?,?)",
                            (model, due, cs.equity(book)),
                        )
                    conn.execute(
                        "UPDATE dt_books SET account=? WHERE model=?",
                        (json.dumps(book), model),
                    )
                    conn.executemany(
                        "INSERT INTO dt_fills(model, day, detail) VALUES(?,?,?)",
                        [(model, due, json.dumps(f, ensure_ascii=False)) for f in fills],
                    )
                state, note = (
                    ("open", "已核算开盘，等待收盘核验止损")
                    if phase == "pending"
                    else ("closed", "已完成收盘核验")
                )
                conn.execute(
                    "UPDATE dt_plans SET phase=?, note=? WHERE day=?",
                    (state, note, plan["day"]),
                )
        except (OSError, ValueError) as exc:
            with conn:
                conn.execute(
                    "UPDATE dt_plans SET note=? WHERE day=? AND phase=?",
                    (str(exc), plan["day"], phase),
                )
            return


def _compute_metrics(nav_rows: list[tuple[str, int]], capital_cents: int, fills_rows: list[dict]) -> dict:
    if not nav_rows:
        return {
            "return_pct": 0.0,
            "cagr_pct": None,
            "drawdown_pct": 0.0,
            "fees_usd": round(sum(f.get("fee", 0) for f in fills_rows) / 100.0, 2),
        }
    peak = capital_cents
    max_dd = 0.0
    for _, eq in nav_rows:
        if eq > peak:
            peak = eq
        if peak > 0:
            max_dd = max(max_dd, (1.0 - eq / peak) * 100.0)
    last_eq = nav_rows[-1][1]
    ret_pct = (last_eq / capital_cents - 1.0) * 100.0 if capital_cents > 0 else 0.0
    cagr = None
    if len(nav_rows) >= 20 and last_eq > 0 and capital_cents > 0:
        years = len(nav_rows) / 252.0
        cagr = round(((last_eq / capital_cents) ** (1.0 / years) - 1.0) * 100.0, 2)
    return {
        "return_pct": round(ret_pct, 2),
        "cagr_pct": cagr,
        "drawdown_pct": round(max_dd, 2),
        "fees_usd": round(sum(f.get("fee", 0) for f in fills_rows) / 100.0, 2),
    }


def preview(book: dict, plan: dict, model: str) -> str:
    held = set(book["positions"]) - cs.FUNDS
    exits = set(plan.get("below_low10") or []) | set(plan.get("below_ema") or [])
    active = not plan["use_sma200_gate"] or plan["gate"]
    sold = sorted(held & exits) if active else sorted(held)
    free = max(0, plan["satellite_slots"] - len(held - set(sold)))
    ranking = plan.get("donchian_ranking") or []
    buys = []
    if active and free > 0:
        for p in ranking:
            if p["ticker"] not in held and p["ticker"] not in buys:
                buys.append(p["ticker"])
                if len(buys) >= free:
                    break
    parts = []
    core_pct = _model_core_pct(plan, model)
    if core_pct > 0 and (plan["quarter"] or not book.get("started")):
        parts.append(f"按 {core_pct}% 配置 VOO 底仓")
    if sold:
        parts.append("预计卖出 " + "、".join(sold))
    if buys:
        parts.append("预计买入 " + "、".join(buys))
    return (
        "开盘计划 · "
        + ("；".join(parts) or "维持仓位，暂无突破买入或趋势退出")
    )


def deliver(conn: sqlite3.Connection, now: datetime, send_fn, *, only_recent: bool = True) -> int:
    """Send iMessage alerts ONLY when Donchian entries, exits, or QQQ gate flips occur."""
    init(conn)
    plans = conn.execute("SELECT day, due, terms, phase FROM dt_plans ORDER BY day").fetchall()
    if not plans:
        return 0
    row = conn.execute("SELECT account FROM dt_books WHERE model='donchian_pure'").fetchone()
    book = json.loads(row[0]) if row else cs.account(round(DEFAULT_CONFIG["capital_usd"] * 100))
    today_ny = now.astimezone(NY).date()
    cutoff_day = today_ny.isoformat()
    sent_count = 0
    prev_gate = None

    for idx, p in enumerate(plans):
        signal_day, due, phase = p[0], p[1], p[3]
        plan = json.loads(p[2])
        cur_gate = bool(plan.get("gate"))
        gate_flipped = prev_gate is not None and cur_gate != prev_gate
        prev_gate = cur_gate
        if only_recent and due < cutoff_day:
            continue

        if phase == "pending" and idx == len(plans) - 1:
            n_key = f"plan:{signal_day}"
            if not conn.execute("SELECT 1 FROM dt_notices WHERE notice_key=?", (n_key,)).fetchone():
                opening, _ = regular_bounds(date.fromisoformat(due))
                if now.timestamp() >= opening:
                    continue
                held = set(book["positions"]) - cs.FUNDS
                exits = sorted(held & (set(plan.get("below_low10") or []) | set(plan.get("below_ema") or [])))
                free = max(0, plan["satellite_slots"] - len(held - set(exits)))
                new_picks = [
                    r["ticker"]
                    for r in (plan.get("donchian_ranking") or [])
                    if r["ticker"] not in held
                ][:free] if cur_gate else []
                if exits or new_picks or gate_flipped or (not cur_gate and held):
                    lines = [f"信号日: {signal_day} -> 次日开盘: {due}"]
                    if gate_flipped:
                        lines.append("QQQ > SMA200 门控: " + ("恢复开仓" if cur_gate else "关闭（清仓转 SHY）"))
                    if exits:
                        lines.append("跌破10D低/EMA20 退出: " + "、".join(exits))
                    if new_picks:
                        lines.append("20日放量突破补位: " + "、".join(new_picks))
                    lines.append(preview(book, plan, "donchian_pure"))
                    status = send_fn(f"[{LABEL}] 开盘计划 ({due})", lines)
                    with conn:
                        conn.execute(
                            "INSERT OR IGNORE INTO dt_notices VALUES(?,?,?,?,?,?)",
                            (n_key, due, "plan", str(status), " | ".join(lines[1:3]), now.isoformat(timespec="seconds")),
                        )
                    if status == "sent":
                        sent_count += 1

        if phase == "closed":
            n_key = f"fill:{due}"
            if conn.execute("SELECT 1 FROM dt_notices WHERE notice_key=?", (n_key,)).fetchone():
                continue
            fills = [
                json.loads(r[0])
                for r in conn.execute("SELECT detail FROM dt_fills WHERE model='donchian_pure' AND day=? ORDER BY id", (due,))
            ]
            notable = [
                f for f in fills
                if f.get("ticker") != "SHY"
                or f.get("reason") in ("盘中硬止损", "跳空止损", "收盘跌破10日低点", "收盘跌破EMA20", "QQQ 门控关闭")
            ]
            if not notable and not gate_flipped:
                continue
            lines = [f"交易日: {due}（纯海龟突破主账户）"]
            for f in notable[:8]:
                side = "买入" if f["side"] == "buy" else "卖出"
                lines.append(f"{side} {f['ticker']} {f['qty']}股 @ ${f['price']:.2f}（{f['reason']}）")
            status = send_fn(f"[{LABEL}] 成交/风控回报 ({due})", lines)
            with conn:
                conn.execute(
                    "INSERT OR IGNORE INTO dt_notices VALUES(?,?,?,?,?,?)",
                    (n_key, due, "fill", str(status), "；".join(lines[1:4]), now.isoformat(timespec="seconds")),
                )
            if status == "sent":
                sent_count += 1
    return sent_count


def view(conn: sqlite3.Connection, market: dict, replay_data: dict | None = None, *, initialize: bool = True) -> dict:
    if initialize:
        init(conn)
    cfg = load_config(conn)
    capital = round(cfg["capital_usd"] * 100)
    confirmed = market.get("confirmed") if market else None
    signals = (market or {}).get("signals") or {}
    latest_sig = signals.get(confirmed) if confirmed else None
    if not latest_sig and signals:
        latest_day = max(signals.keys())
        latest_sig = signals[latest_day]
    else:
        latest_day = confirmed

    gate = bool(latest_sig.get("gate")) if latest_sig else None
    ranking = list(latest_sig.get("donchian_ranking") or []) if latest_sig else []
    below_ema = set(latest_sig.get("below_ema") or []) if latest_sig else set()
    below_low10 = set(latest_sig.get("below_low10") or []) if latest_sig else set()

    last_plan_row = conn.execute("SELECT * FROM dt_plans ORDER BY day DESC LIMIT 1").fetchone()
    start_day = conn.execute("SELECT MIN(day) FROM dt_plans").fetchone()[0]
    rows = conn.execute("SELECT model, account FROM dt_books").fetchall()

    bars_map = (market or {}).get("bars") or {}
    latest_bar_day = max(bars_map.keys()) if bars_map else None
    latest_bars = bars_map.get(latest_bar_day, {}) if latest_bar_day else {}
    rank_by_ticker = {p["ticker"]: p for p in ranking}

    models_out = {}
    for model_id, model_label in MODELS.items():
        book = next((json.loads(r[1]) for r in rows if r[0] == model_id), cs.account(capital))
        eq = cs.equity(book)
        core_pct = 0 if model_id == "donchian_pure" else cfg["core_pct"]
        core_usd = (eq / 100.0) * (core_pct / 100.0)
        slot_usd = max(0.0, eq / 100.0 - core_usd) / max(cfg["satellite_slots"], 1)

        positions = []
        for s, p in book["positions"].items():
            mkt = round(p["qty"] * p["mark"] * 100)
            actual_w = round(mkt / eq * 100.0, 2) if eq > 0 else 0.0
            if s == "VOO":
                target_w = float(core_pct)
            elif s == "SHY":
                target_w = 0.0
            else:
                target_w = round(slot_usd / (eq / 100.0) * 100.0, 2) if eq > 0 else 0.0
            rk = rank_by_ticker.get(s)
            ema20 = rk.get("ema20") if rk else None
            low10 = rk.get("low_10d") if rk else None
            positions.append(
                {
                    "ticker": s,
                    "name_zh": TICKER_NAMES_ZH.get(s, ""),
                    "role": "底仓" if s == "VOO" else ("现金泊车" if s == "SHY" else "海龟突破"),
                    "qty": p["qty"],
                    "cost_price": round(p["cost"], 4),
                    "last_price": round(p["mark"], 4),
                    "stop": round(p["stop"], 2) if p.get("stop") else None,
                    "low_10d": low10,
                    "ema20": ema20,
                    "in_below_low10": s in below_low10,
                    "in_below_ema": s in below_ema,
                    "actual_weight_pct": actual_w,
                    "target_weight_pct": target_w,
                    "market_cents": mkt,
                    "pnl_cents": round((p["mark"] - p["cost"]) * p["qty"] * 100),
                }
            )
        positions.sort(key=lambda x: (0 if x["ticker"] == "VOO" else (2 if x["ticker"] == "SHY" else 1), -x["market_cents"]))

        fills = [
            json.loads(r[0])
            for r in conn.execute("SELECT detail FROM dt_fills WHERE model=? ORDER BY id DESC LIMIT 40", (model_id,))
        ]
        all_fills = [
            json.loads(r[0])
            for r in conn.execute("SELECT detail FROM dt_fills WHERE model=?", (model_id,))
        ]
        nav_rows = conn.execute("SELECT day, equity FROM dt_nav WHERE model=? ORDER BY day", (model_id,)).fetchall()
        perf = _compute_metrics(nav_rows, book["capital"], all_fills)

        models_out[model_id] = {
            "label": model_label,
            "positions": positions,
            "trades": fills,
            "capital_cents": book["capital"],
            "cash_cents": book["cash"],
            "equity_cents": eq,
            "pnl_cents": eq - book["capital"],
            "fees": book["fees"],
            "closed": book.get("closed", 0),
            "wins": book.get("wins", 0),
            "drawdown_pct": perf["drawdown_pct"] or book.get("drawdown_pct") or 0.0,
            "return_pct": perf["return_pct"],
            "cagr_pct": perf["cagr_pct"],
            "dividends": book["dividends"],
            "started_on": start_day,
            "waiting": not last_plan_row,
            "last_signal_day": last_plan_row["day"] if last_plan_row else None,
            "status": f"{last_plan_row['due']} · {last_plan_row['note']}" if last_plan_row else "等待可执行的海龟扫描计划",
            "preview": preview(book, json.loads(last_plan_row["terms"]), model_id)
            if last_plan_row and last_plan_row["phase"] == "pending"
            else None,
        }

    daily_plan = None
    if last_plan_row:
        due = last_plan_row["due"]
        opening, _ = regular_bounds(date.fromisoformat(due))
        daily_plan = {
            "signal_day": last_plan_row["day"], "due": due, "opening": opening,
            "phase": last_plan_row["phase"], "note": last_plan_row["note"],
            "rebuilt": bool(json.loads(last_plan_row["terms"]).get("rebuilt")),
        }

    candidates = []
    for idx, p in enumerate(ranking[:15], start=1):
        sym = p["ticker"]
        candidates.append(
            {
                "rank": idx,
                "zone": "优先补位" if idx <= cfg["satellite_slots"] else "突破候补池",
                "ticker": sym,
                "name_zh": TICKER_NAMES_ZH.get(sym, ""),
                "close": p.get("close"),
                "score": p.get("score"),
                "d_score": p.get("d_score"),
                "chg_20d": p.get("chg_20d"),
                "chg_60d": p.get("chg_60d"),
                "vol_ratio": p.get("vol_ratio"),
                "rsi_14": p.get("rsi_14"),
                "low_10d": p.get("low_10d"),
                "stop_loss": p.get("stop_loss"),
                "in_exit": sym in below_low10 or sym in below_ema,
            }
        )

    notices = [
        {"key": r[0], "day": r[1], "kind": r[2], "status": r[3], "summary": r[4], "sent_at": r[5]}
        for r in conn.execute("SELECT notice_key, day, kind, status, summary, sent_at FROM dt_notices ORDER BY sent_at DESC LIMIT 20")
    ]

    return {
        "label": LABEL,
        "config": cfg,
        "confirmed_day": confirmed,
        "signal_day": latest_day,
        "gate": gate,
        "models": models_out,
        "daily_plan": daily_plan,
        "candidates": candidates,
        "notices": notices,
        "replay": replay_data or {},
        "manual_symbols": list(ALL_MANUAL_SYMBOLS),
        "latest_bar_day": latest_bar_day,
        "latest_bars_count": len(latest_bars),
    }
