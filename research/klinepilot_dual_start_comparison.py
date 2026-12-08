#!/usr/bin/env python3
"""Replay KLinePilot portfolios using cached Yahoo adjusted OHLC and real liquidity inputs."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
from statistics import mean, stdev
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app_paths import DATA_DIR

import a3
import a3_2x
import core_satellite as cs
import donchian_turtle as turtle
import monthly_momentum as monthly
from ndx100_scanner import UNIVERSE_TICKERS, build_rich_indicators, select_ndx100
from strategy_simulation_2026 import CASH_MERGERS

STARTS = {"start_2005": "2005-01-03", "start_2016": "2016-01-04"}
END = "2026-12-04"
CAPITAL = 1_000_000
PROXIES = {
    "VOO": ("SPY", "2010-09-09", 1),
    "QLD": ("QQQ", "2006-06-19", 2),
    "ROM": ("XLK", "2007-01-30", 2),
    "USD": ("SMH", "2007-01-30", 2),
}
FUNDS = {"QQQ", "SPY", "SHY", "XLK", "SMH", *PROXIES}
# The v2 specification uses the pool before the QNT, IONQ and IBM expansion.
UNIVERSE = tuple(symbol for symbol in UNIVERSE_TICKERS if symbol not in {"QNT", "IONQ", "IBM"})
OUTPUT = DATA_DIR / "reports/klinepilot_dual_start_2005_2016.json"
HTML = DATA_DIR / "reports/klinepilot_comparison.html"
TEMPLATE = ROOT / "reports/klinepilot_comparison.html"
NY = a3_2x.NY


def timestamp(day):
    return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp())


def fetch(symbol, cache):
    path = cache / (symbol + ".json")
    if path.exists():
        return json.loads(path.read_text())
    params = urlencode({"period1": timestamp("2004-01-01"),
                        "period2": timestamp("2026-12-05"), "interval": "1d",
                        "events": "splits"})
    for attempt in range(4):
        host = ("query2", "query1")[attempt % 2]
        request = Request(f"https://{host}.finance.yahoo.com/v8/finance/chart/{quote(symbol)}?{params}",
                          headers={"User-Agent": "Mozilla/5.0"})
        try:
            with urlopen(request, timeout=25) as response:
                payload = json.load(response)["chart"]
            result = payload["result"][0]
            path.write_text(json.dumps(result, separators=(",", ":")))
            return result
        except HTTPError as exc:
            if exc.code == 404 and symbol not in FUNDS:
                continue
            if attempt == 3:
                raise
        time.sleep(attempt + 1)
    return None


def bars(result, *, keep_zero_volume=False):
    if result is None:
        return []
    indicators = result["indicators"]
    raw = indicators["quote"][0]
    adjusted = indicators["adjclose"][0]["adjclose"]
    splits = sorted((event["date"], event["numerator"] / event["denominator"])
                    for event in result.get("events", {}).get("splits", {}).values())
    # Yahoo OHLC/volume already reflect later splits. Reconstruct session turnover.
    factor = math.prod(ratio for _, ratio in splits)
    output = []
    for index, stamp in enumerate(result["timestamp"]):
        while splits and splits[0][0] <= stamp:
            factor /= splits.pop(0)[1]
        day = datetime.fromtimestamp(stamp, NY).date().isoformat()
        o, h, l, c, volume = (raw[key][index] for key in ("open", "high", "low", "close", "volume"))
        adj = adjusted[index]
        if not all(value is not None and value > 0 for value in (o, h, l, c, adj)):
            continue
        if volume is None or volume < 0 or (not volume and not keep_zero_volume):
            continue
        scale = adj / c
        output.append(dict(date=day, open=o * scale, high=max(h * scale, adj, o * scale),
                           low=min(l * scale, adj, o * scale), close=adj,
                           volume=volume, vwap=adj, turnover=c * volume,
                           session_close=c * factor))
    return output


def splice(real, underlying, launch, leverage):
    if not real or not 0 <= (date.fromisoformat(real[0]["date"]) - date.fromisoformat(launch)).days <= 3:
        raise ValueError(f"No Yahoo series near {launch}")
    launch = real[0]["date"]
    previous = None
    proxy = []
    for bar in underlying:
        if bar["date"] > launch:
            break
        if previous is None:
            close = bar["close"]
            opening = close * bar["open"] / bar["close"]
        else:
            base = proxy[-1]["close"]
            opening = base * (1 + leverage * (bar["open"] / previous - 1))
            close = base * (1 + leverage * (bar["close"] / previous - 1) - (0.0095 / 252 if leverage == 2 else 0))
        if min(opening, close) <= 0:
            raise ValueError(f"Non-positive proxy on {bar['date']}")
        proxy.append(dict(date=bar["date"], open=opening, close=close,
                          low=min(opening, close), high=max(opening, close)))
        previous = bar["close"]
    if not proxy or proxy[-1]["date"] != launch:
        raise ValueError(f"Missing underlying splice anchor on {launch}")
    scale = real[0]["open"] / proxy[-1]["open"]
    return [{**bar, **{key: bar[key] * scale for key in ("open", "close", "low", "high")}}
            for bar in proxy[:-1]] + real


def signals_by_day(histories, quotes):
    from ndx100_scanner import in_session_units

    by_day = {}
    for symbol in UNIVERSE:
        history = histories[symbol]
        turnover = [bar["turnover"] for bar in history]
        for day, state in build_rich_indicators(history).items():
            bar = state["bar"]
            index = state["idx"]
            state["avg_dv20"] = mean(turnover[index - 20:index])
            # Rank and round stops on contemporary prices. Execute on the adjusted basis.
            ratio = bar["session_close"] / bar["close"]
            state = in_session_units(state, ratio)
            by_day.setdefault(day, {})[symbol] = state
    qqq = build_rich_indicators(histories["QQQ"])
    for day, states in by_day.items():
        q = qqq[day]
        ranked = select_ndx100(day, q, states)
        for key in ("rs_ranking", "donchian_ranking"):
            for row in ranked[key]:
                bar = quotes[day][row["ticker"]]
                row["stop_loss"] *= bar["close"] / bar["session_close"]
        by_day[day] = {
            "day": day, "ranking": ranked["rs_ranking"],
            "donchian_ranking": ranked["donchian_ranking"],
            "gate": q["bar"]["close"] > q["sma200"],
            "core_close": quotes[day]["VOO"]["close"],
            "below_ema": [s for s, st in states.items() if st["bar"]["close"] < st["ema20"]],
            "below_low10": [s for s, st in states.items() if st["bar"]["close"] < st["low_10d_prev"]],
        }
    return by_day


def rotate(book, target, opening, plan):
    fills = []
    for symbol, position in list(book["positions"].items()):
        if symbol != target:
            cs.trade(book, symbol, -position["qty"], opening[symbol], "换仓", plan, fills, .0005)
    if target not in book["positions"]:
        cs.trade(book, target, book["cash"] / (100 * opening[target]), opening[target],
                 "买入", plan, fills, .0005)


def simulate(days, quotes, signals, warmup, mergers):
    models = {
        "mm_ew_40_60": (monthly, "monthly_ew"),
        "donchian_20": (turtle, "donchian_pure"),
        "donchian_core40": (turtle, "donchian_core40"),
    }
    a3_models = {"d7_a3_1x": a3.decision_a3, "d7_a3_2x": a3_2x.decision_a3_2x}
    books = {key: cs.account(CAPITAL) for key in ("QQQ", "VOO", *a3_models, *models)}
    curves = {key: [] for key in (*books, "combo_50_50", "combo_2x_mm")}
    sleeves = {key: [CAPITAL / 2, CAPITAL / 2] for key in ("combo_50_50", "combo_2x_mm")}
    closes = {symbol: [quotes[day][source]["close"] for day in warmup][-200:]
              for symbol, source in (("XLK", "XLK"), ("QQQM", "QQQ"), ("SMH", "SMH"))}
    prior = warmup[-1]
    for day in days:
        bars_today = quotes[day]
        opening = {symbol: bar["open"] for symbol, bar in bars_today.items()}
        plan = {"day": prior, "due": day, "allow_fractional": True}
        for key in ("QQQ", "VOO"):
            if not curves[key]:
                rotate(books[key], key, opening, plan)
        for key, decision in a3_models.items():
            held = next(iter(books[key]["positions"]), "CASH")
            signal_held = "QQQM" if held == "QQQ" else held
            target = "VOO" if held == "CASH" else decision(signal_held, closes)[0]
            target = "QQQ" if target == "QQQM" else target
            if bars_today[target].get("volume", 1) and (held == "CASH" or bars_today[held].get("volume", 1)):
                rotate(books[key], target, opening, plan)
        signal = signals[prior]
        for key, (engine, model) in models.items():
            book = books[key]
            terms = engine.terms({**signal, **{
                rank: [row for row in signal[rank] if row["ticker"] in opening]
                for rank in ("ranking", "donchian_ranking")
            }}, day, engine.DEFAULT_CONFIG)
            try:
                engine.process_open(book, terms, model, opening, {}, mergers=mergers.get(day))
                engine.process_close(book, terms, bars_today)
            except ValueError as exc:
                raise ValueError(f"{day} {key}: {exc}") from exc
        for key, book in books.items():
            for symbol, position in book["positions"].items():
                position["mark"] = bars_today[symbol]["close"]
            curves[key].append(cs.equity(book))
        for combo, a3_key in (("combo_50_50", "d7_a3_1x"), ("combo_2x_mm", "d7_a3_2x")):
            sleeve = sleeves[combo]
            if day[:7] != prior[:7]:
                sleeve[:] = [sum(sleeve) / 2] * 2
            for index, key in enumerate((a3_key, "mm_ew_40_60")):
                nav = curves[key]
                sleeve[index] *= nav[-1] / (nav[-2] if len(nav) > 1 else CAPITAL)
            curves[combo].append(round(sum(sleeve)))
        for symbol, source in (("XLK", "XLK"), ("QQQM", "QQQ"), ("SMH", "SMH")):
            closes[symbol] = [*closes[symbol][1:], bars_today[source]["close"]]
        prior = day
    return curves


def summarize(days, curves):
    years = [i for i, day in enumerate(days) if i == len(days) - 1 or day[:4] != days[i + 1][:4]]
    span = (date.fromisoformat(days[-1]) - date.fromisoformat(days[0])).days / 365.2425
    result = {}
    for key, nav in curves.items():
        peak = CAPITAL
        drawdown = 0
        for value in nav:
            peak = max(peak, value)
            drawdown = min(drawdown, value / peak - 1)
        returns = [value / previous - 1 for value, previous in zip(nav, [CAPITAL, *nav])]
        prior_nav = prior_qqq = CAPITAL
        yearly = []
        for i in years:
            ret = nav[i] / prior_nav - 1
            qqq = curves["QQQ"][i] / prior_qqq - 1
            yearly.append(dict(year=int(days[i][:4]), ret_pct=round(100 * ret, 4),
                               end_usd=nav[i] / 100, qqq_diff_pp=round(100 * (ret - qqq), 4)))
            prior_nav, prior_qqq = nav[i], curves["QQQ"][i]
        result[key] = dict(end_usd=nav[-1] / 100, total_ret_pct=round(100 * (nav[-1] / CAPITAL - 1), 4),
                           cagr_pct=round(100 * ((nav[-1] / CAPITAL) ** (1 / span) - 1), 4),
                           max_dd_pct=round(100 * drawdown, 4),
                           sharpe_2=round((mean(returns) * 252 - .02) / (stdev(returns) * math.sqrt(252)), 4),
                           beat_qqq_years=sum(row["qqq_diff_pp"] > 0 for row in yearly),
                           total_years=len(yearly), yearly=yearly, nav_cents=nav)
    return result


def generate(histories):
    switch_dates = {key: histories[key][0]["date"] for key in PROXIES if histories[key]}
    for key, (underlying, launch, leverage) in PROXIES.items():
        histories[key] = splice(histories[key], histories[underlying], launch, leverage)
    calendar_days = [bar["date"] for bar in histories["QQQ"]]
    if calendar_days[0] != "2004-01-02" or calendar_days[-1] != END:
        raise ValueError("QQQ does not cover the required history")
    quotes = {day: {} for day in calendar_days}
    for symbol, history in histories.items():
        for bar in history:
            if bar["date"] in quotes:
                quotes[bar["date"]][symbol] = bar
    for day, daily in quotes.items():
        if FUNDS - daily.keys():
            raise ValueError(f"{day}: missing funds {FUNDS - daily.keys()}")
    signals = signals_by_day(histories, quotes)
    mergers = {}
    for day, events in CASH_MERGERS.items():
        for symbol, amount in events.items():
            if histories.get(symbol):
                last = histories[symbol][-1]
                mergers.setdefault(day, {})[symbol] = amount * last["close"] / last["session_close"]
    report = dict(source="Yahoo Finance", initial_usd=CAPITAL / 100, end=END,
                  universe_size=len(UNIVERSE), proxy_switch_dates=switch_dates,
                  unavailable_symbols=[symbol for symbol in UNIVERSE if not histories[symbol]])
    for key, start in STARTS.items():
        index = calendar_days.index(start)
        days = calendar_days[index:]
        curves = simulate(days, quotes, signals, calendar_days[:index], mergers)
        report[key] = dict(start=start, end=END, days=days, strategies=summarize(days, curves))
    data = json.dumps(report, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    html = (HTML if HTML.is_file() else TEMPLATE).read_text(encoding="utf-8")
    prefix = '<script id="dual-start-data" type="application/json">'
    before, _, remaining = html.partition(prefix)
    if not remaining or '</script>' not in remaining:
        raise ValueError("Missing dual-start data element")
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(data + "\n", encoding="utf-8")
    HTML.write_text(before + prefix + data.replace("<", "\\u003c") + "</script>" + remaining.split("</script>", 1)[1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", required=True, type=Path)
    args = parser.parse_args()
    args.cache_dir.mkdir(parents=True, exist_ok=True)
    symbols = sorted(FUNDS.union(UNIVERSE))
    with ThreadPoolExecutor(max_workers=8) as pool:
        histories = dict(zip(symbols, pool.map(
            lambda symbol: bars(fetch(symbol, args.cache_dir), keep_zero_volume=symbol in FUNDS), symbols)))
    print({symbol: (len(histories[symbol]), histories[symbol][0]["date"] if histories[symbol] else None)
           for symbol in sorted(FUNDS)}, flush=True)
    print("Unavailable:", [symbol for symbol in symbols if not histories[symbol]], flush=True)
    generate(histories)


if __name__ == "__main__":
    main()
