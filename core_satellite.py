"""Shared close-signal / next-open execution model for paper accounts and offline replay."""

from datetime import date
from decimal import Decimal
from math import floor, isfinite

from double7_fees import COMMISSION, FIRST_OFFICIAL_DAY, cents, sale_fees, venue_fee

MODELS = {"top5": "原版轮换", "buffer": "前 8 留仓"}
DEFAULT = {
    "core_pct": 60,
    "satellite_slots": 5,
    "use_sma200_gate": True,
    "allow_fractional": True,
}
FUNDS = {"SHY", "VOO"}


def account(capital):
    return {
        "capital": capital,
        "cash": capital,
        "positions": {},
        "fees": 0,
        "dividends": 0,
    }


def equity(book):
    return book["cash"] + sum(
        round(p["qty"] * p["mark"] * 100) for p in book["positions"].values()
    )


def selected(ranking, held, slots, buffer, blocked):
    eligible = [p["ticker"] for p in ranking]
    keep = [s for s in eligible[: slots + buffer] if s in held and s not in blocked][
        :slots
    ]
    for s in eligible[:slots]:
        if len(keep) < slots and s not in blocked and s not in keep:
            keep.append(s)
    return keep


def terms(signal, due, config):
    before, after = date.fromisoformat(signal["day"]), date.fromisoformat(due)
    return {
        **signal,
        **{k: config.get(k, v) for k, v in DEFAULT.items()},
        "due": due,
        "weekly": before.isocalendar()[:2] != after.isocalendar()[:2],
        "quarter": (before.month - 1) // 3 != (after.month - 1) // 3,
    }


def trade(
    book, ticker, qty, price, reason, plan, fills, slip, *, stop=None, merger=False
):
    positions = book["positions"]
    current = positions.get(ticker)
    buy = qty > 0
    px = Decimal(str(round(price * (1 if merger else 1 + (slip if buy else -slip)), 8)))
    day = plan["due"]
    units = 10000 if plan["allow_fractional"] else 1
    if buy:
        # Upper bound includes the auction charge. Verify rounding against the cash ledger.
        unit_cost = float(px) + (0.0015 if day >= FIRST_OFFICIAL_DAY else 0)
        qty = (
            floor(min(qty, (book["cash"] - COMMISSION) / (100 * unit_cost)) * units)
            / units
        )
    else:
        qty = min(abs(qty), current["qty"]) if current else 0
        if current and qty < current["qty"]:
            qty = floor(qty * units) / units
    if qty <= 0:
        return
    q = Decimal(str(qty))
    amount = cents(q * px)
    if buy:
        fee = COMMISSION + (venue_fee(q, px) if day >= FIRST_OFFICIAL_DAY else 0)
    else:
        fee = 0 if merger else sale_fees(day, q, px, amount)[0]
    if buy and amount + fee > book["cash"]:
        return
    flow = -amount - fee if buy else amount - fee
    book["cash"] += flow
    book["fees"] += fee
    pos = positions.setdefault(
        ticker, {"qty": 0, "cost": 0, "mark": price, "stop": stop, "flow": 0}
    )
    pos["flow"] += flow
    if buy:
        pos["cost"] = (pos["cost"] * pos["qty"] + (amount + fee) / 100) / (
            pos["qty"] + qty
        )
    pos["qty"] = round(pos["qty"] + (qty if buy else -qty), 10)
    pos["mark"] = price
    fill = {
        "day": day,
        "signal_day": plan["day"],
        "ticker": ticker,
        "side": "buy" if buy else "sell",
        "qty": qty,
        "price": float(px),
        "amount_cents": amount,
        "fee": fee,
        "reason": reason,
    }
    if pos["qty"] <= 1e-8:
        fill["net_pnl"] = pos["flow"]
        if ticker not in FUNDS:
            book["closed"] = book.get("closed", 0) + 1
            book["wins"] = book.get("wins", 0) + int(pos["flow"] > 0)
        del positions[ticker]
    fills.append(fill)


def required_prices(book, plan, model):
    if model in ("VOO", "QQQ"):
        return {model}
    symbols = set(book["positions"]) | FUNDS
    if plan["weekly"] and (not plan["use_sma200_gate"] or plan["gate"]):
        symbols.update(p["ticker"] for p in plan["ranking"][: plan["satellite_slots"]])
    return symbols


def process_open(book, plan, model, opens, actions, *, slip=0.0005, mergers=None):
    """Call exactly once, atomically, after *all* required official opens are available."""
    positions, fills = book["positions"], []
    mergers = mergers or {}
    needed = required_prices(book, plan, model) - mergers.keys()
    missing = sorted(
        s for s in needed if not isfinite(opens.get(s, 0)) or opens.get(s, 0) <= 0
    )
    if missing:
        raise ValueError("等待开盘价 " + ", ".join(missing))
    nav = equity(book)
    ranking = plan["ranking"]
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
        trade(book, s, qty, opens[s], reason, plan, fills, slip, stop=stop)

    if model in ("VOO", "QQQ"):
        if book["cash"] >= 2500:
            fill(model, book["cash"] / (100 * opens[model]), "基准持有 / 分红再投资")
        return fills

    gate = not plan["use_sma200_gate"] or plan["gate"]
    blocked = set()
    for s in sorted(set(positions) - FUNDS):
        if s in mergers:
            trade(
                book,
                s,
                -positions[s]["qty"],
                mergers[s],
                "现金并购",
                plan,
                fills,
                slip,
                merger=True,
            )
            blocked.add(s)
            continue
        reason = None
        if opens[s] <= positions[s]["stop"]:
            reason = "跳空止损"
        elif s in plan["below_ema"]:
            reason = "收盘跌破 EMA20"
        elif not gate:
            reason = "QQQ 门控关闭"
        if reason:
            fill(s, -positions[s]["qty"], reason)
            blocked.add(s)

    slots = plan["satellite_slots"]
    targets = {}
    core_value = (
        positions.get("VOO", {}).get("qty", 0)
        * plan["core_close"]
        / actions.get("VOO", {}).get("split", 1)
    )
    if plan["quarter"] or not book.get("started"):
        core_value = nav / 100 * plan["core_pct"] / 100
        targets["VOO"] = core_value
    book["started"] = True
    if plan["weekly"] and gate:
        blocked.update(
            s
            for s, stop in stops.items()
            if s in opens and opens[s] <= stop and s not in positions
        )
        held = set(positions) - FUNDS
        picks = selected(ranking, held, slots, 3 if model == "buffer" else 0, blocked)
        for s in sorted(held - set(picks)):
            fill(s, -positions[s]["qty"], "周度排名退出")
        targets.update(dict.fromkeys(picks, max(0, nav / 100 - core_value) / slots))
    buys = []
    for s, dollars in targets.items():
        change = dollars / opens[s] - positions.get(s, {}).get("qty", 0)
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
            qty = -floor(-qty)
        fill("SHY", -qty, "为调仓释放现金")
    for s, qty in buys:
        fill(s, qty, "核心配置" if s == "VOO" else "周度动量配置", stops.get(s))
    if book["cash"] >= 2500:
        fill("SHY", book["cash"] / (100 * opens["SHY"]), "余款停泊")
    return fills


def process_close(book, plan, bars, slip=0.0005):
    fills = []
    for s, pos in list(book["positions"].items()):
        bar = bars.get(s)
        if not bar or not (0 < bar["low"] <= bar["close"] and isfinite(bar["close"])):
            raise ValueError("等待完整日线 " + s)
        if pos["stop"] and bar["low"] <= pos["stop"]:
            trade(book, s, -pos["qty"], pos["stop"], "盘中硬止损", plan, fills, slip)
        else:
            pos["mark"] = bar["close"]
    nav = equity(book)
    book["peak"] = max(book.get("peak", book["capital"]), nav)
    book["drawdown_pct"] = max(
        book.get("drawdown_pct", 0), 100 * (1 - nav / book["peak"])
    )
    return fills
