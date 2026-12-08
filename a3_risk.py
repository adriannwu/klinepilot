"""A3 research diagnostics. All account and attribution amounts are USD cents."""
from collections import Counter
from decimal import Decimal
import datetime as dt

import double7 as d7
import double7_account as funds

DEFENSE = "A3 底仓防守"
GAP_BAND = Decimal("0.5")


def voo_signals(conn, days, fetch):
    signals = {day: (Decimal(close), Decimal(mean)) for day, close, mean in
               conn.execute("SELECT day,closing,sma200 FROM a3_review_voo_trend")}
    missing = [day for day in days if day not in signals]
    additions = []
    if missing:
        first = dt.date.fromisoformat(missing[0])
        for _ in range(199):
            first = d7.previous_day(first)
        last = dt.date.fromisoformat(missing[-1])
        bars, source = fetch("VOO", first, last)
        dates = list(d7.sessions_between(first, last))
        closes = [Decimal(str(bars[day]["close"])) for day in dates]
        if not all(c.is_finite() and c > 0 for c in closes):
            raise ValueError("VOO 均线预热行情无效")
        needed = set(missing)
        for i, day in enumerate(dates[199:], 199):
            if day in needed:
                close, mean = closes[i], sum(closes[i-199:i+1]) / 200
                signals[day] = close, mean
                additions.append((day, str(close), str(mean), source))
    return signals, additions


def opening_gap(selected, previous_close, opening, actions):
    def gap(symbol):
        split, _ = actions[symbol]
        return 100 * (opening[symbol] * split / previous_close[symbol][1] - 1)

    absolute, base = gap(selected), gap("VOO")

    def band(value):
        return "高开" if value > GAP_BAND else "低开" if value < -GAP_BAND else "平开附近"

    return dict(absolute=float(absolute), voo=float(base), relative=float(absolute - base),
                absolute_band=band(absolute), relative_band=band(absolute - base),
                ex_symbols=[s for s in (selected, "VOO") if actions[s][1]])


class Drawdowns:
    """Keep non-overlapping high-water-mark episodes and contributions to each trough."""
    def __init__(self, first):
        self.peak = funds.CAPITAL_CENTS
        self.peak_day = first
        self.current = None
        self.parts = Counter()
        self.episodes = []

    def add(self, day, equity, parts):
        self.parts.update(parts)
        if equity >= self.peak:
            if self.current:
                self.current["recovered"] = day
                self.episodes.append(self.current)
            self.peak, self.peak_day = equity, day
            self.parts.clear()
            self.current = None
        elif self.current is None or equity < self.current["equity"]:
            self.current = dict(peak=self.peak_day, trough=day, recovered=None, equity=equity,
                                loss=equity - self.peak, pct=100 * (equity / self.peak - 1),
                                parts=dict(self.parts))

    def worst(self):
        episodes = self.episodes + ([self.current] if self.current else [])
        return sorted(episodes, key=lambda e: e["pct"])[:5]


def period_returns(period, original, defense):
    period["original_pct"] = 100 * (original / period["original_start"] - 1)
    period["defense_pct"] = 100 * (defense / period["defense_start"] - 1)
    period["excess"] = period["defense_pct"] - period["original_pct"]
