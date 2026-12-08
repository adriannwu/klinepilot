import datetime as dt
import sqlite3
import unittest

import core_satellite as cs
import donchian_turtle as turtle
import ndx100_scanner as scanner
from exchange_calendar import NY


class DonchianTurtleTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        turtle.init(self.db)
        self.addCleanup(self.db.close)

    def test_pure_and_core40_trend_riding_and_low10_exit(self):
        d1, d2, d3 = "2026-11-25", "2026-11-27", "2026-11-30"
        sig1 = {
            "day": d1,
            "core_close": 500.0,
            "gate": True,
            "below_ema": [],
            "below_low10": [],
            "ranking": [],
            "donchian_ranking": [
                {"ticker": "A", "score": 30.0, "stop_loss": 85.0, "low_10d": 92.0, "close": 100.0},
                {"ticker": "B", "score": 25.0, "stop_loss": 85.0, "low_10d": 92.0, "close": 100.0},
                {"ticker": "C", "score": 20.0, "stop_loss": 85.0, "low_10d": 92.0, "close": 100.0},
            ],
        }
        # Day 2: A drops out of new breakout ranking (no longer breaking 20d high) & is NOT sold!
        sig2 = {
            "day": d2,
            "core_close": 505.0,
            "gate": True,
            "below_ema": [],
            "below_low10": ["B"],
            "ranking": [],
            "donchian_ranking": [
                {"ticker": "D", "score": 40.0, "stop_loss": 88.0, "low_10d": 94.0, "close": 102.0},
            ],
        }
        bars = {
            d2: {s: {"open": 100.0, "low": 98.0, "close": 102.0} for s in ("A", "B", "C", "D", "SHY")} | {"VOO": {"open": 500.0, "low": 498.0, "close": 505.0}},
            d3: {s: {"open": 102.0, "low": 99.0, "close": 103.0} for s in ("A", "B", "C", "D", "SHY")} | {"VOO": {"open": 505.0, "low": 502.0, "close": 508.0}},
        }
        market = {"confirmed": d1, "signals": {d1: sig1, d2: sig2}, "bars": bars}

        # Freeze prospective plan after d1 close, then execute open on d2
        cfg = {"capital_usd": 10000.0, "core_pct": 40, "satellite_slots": 5, "use_sma200_gate": True, "allow_fractional": True}
        turtle.sync(
            self.db,
            market,
            cfg=cfg,
            now=dt.datetime(2026, 11, 25, 16, 30, tzinfo=NY),
            get_actions=lambda *_: {},
        )
        turtle.sync(
            self.db,
            market,
            cfg=cfg,
            now=dt.datetime(2026, 11, 27, 10, 0, tzinfo=NY),
            get_actions=lambda *_: {},
        )
        v1 = turtle.view(self.db, market)
        plan = v1["daily_plan"]
        self.assertEqual((plan["signal_day"], plan["due"], plan["phase"]), (d1, d2, "open"))
        self.assertEqual(plan["opening"], int(dt.datetime(2026, 11, 27, 9, 30, tzinfo=NY).timestamp()))
        self.assertIsNone(v1["models"]["donchian_pure"]["preview"])
        pure_pos = {p["ticker"]: p for p in v1["models"]["donchian_pure"]["positions"]}
        core_pos = {p["ticker"]: p for p in v1["models"]["donchian_core40"]["positions"]}
        self.assertEqual(set(pure_pos) - cs.FUNDS, {"A", "B", "C"})
        self.assertIn("SHY", pure_pos)
        self.assertIn("VOO", core_pos)
        self.assertAlmostEqual(core_pos["VOO"]["actual_weight_pct"], 40.0, delta=1.5)

        # Confirm d2 close -> prepare d3 -> execute d3 open
        market["confirmed"] = d2
        turtle.sync(
            self.db,
            market,
            now=dt.datetime(2026, 11, 27, 16, 30, tzinfo=NY),
            get_actions=lambda *_: {},
        )
        turtle.sync(
            self.db,
            market,
            now=dt.datetime(2026, 11, 30, 10, 0, tzinfo=NY),
            get_actions=lambda *_: {},
        )
        v2 = turtle.view(self.db, market)
        pure_after = {p["ticker"] for p in v2["models"]["donchian_pure"]["positions"]} - cs.FUNDS
        # A rides the trend even though not in d2 ranking; B exits on below_low10; D enters free slot
        self.assertEqual(pure_after, {"A", "C", "D"})
        reasons = [f["reason"] for f in v2["models"]["donchian_pure"]["trades"]]
        self.assertIn("收盘跌破10日低点", reasons)
        self.assertIn("海龟20日突破", reasons)

    def test_unified_picks_v2_purified_and_bear_gated(self):
        bull_q = {"bar": {"close": 500.0, "volume": 1e6, "vwap": 499.0}, "ema20": 490.0, "ema50": 480.0, "sma200": 450.0, "chg_1d": 0.5, "chg_60d": 10.0}
        bear_q = {**bull_q, "bar": {"close": 440.0, "volume": 1e6, "vwap": 440.0}}
        states = {
            "LEADER": {
                "bar": {"close": 120.0, "open": 115.0, "volume": 3e6, "vwap": 119.0},
                "ema20": 112.0, "ema50": 105.0, "sma200": 95.0,
                "atr14": 2.0, "rsi14": 62.0, "avg_dv20": 2e8, "vol_ratio": 1.6,
                "chg_1d": 2.0, "chg_20d": 8.0, "chg_60d": 18.0,
                "high_20d_prev": 118.0, "low_10d_prev": 108.0, "high_120d_prev": 122.0,
                "below_ema50_cnt20": 0, "macd_hist": 1.0,
            },
            "BOT": {
                "bar": {"close": 80.0, "open": 75.0, "volume": 3e6, "vwap": 79.0},
                "ema20": 77.0, "ema50": 78.0, "sma200": 110.0,
                "atr14": 2.0, "rsi14": 48.0, "avg_dv20": 2e8, "vol_ratio": 1.8,
                "chg_1d": 4.0, "chg_20d": -5.0, "chg_60d": -22.0,
                "high_20d_prev": 85.0, "low_10d_prev": 70.0, "high_120d_prev": 120.0,
                "below_ema50_cnt20": 18, "macd_hist": 0.5,
            },
        }
        bull_res = scanner.select_ndx100("2026-11-30", bull_q, states, include_bottom_reversal=True)
        # Primary picks exclude Bottom-Reversal (kept in by_strategy for reference)
        self.assertEqual([p["ticker"] for p in bull_res["picks"]], ["LEADER"])
        self.assertEqual(bull_res["picks"][0]["resonance_count"], 2)
        self.assertEqual([p["ticker"] for p in bull_res["by_strategy"]["Bottom-Reversal"]], ["BOT"])
        self.assertEqual([p["ticker"] for p in bull_res["donchian_ranking"]], ["LEADER"])

        bear_res = scanner.select_ndx100("2026-11-30", bear_q, states, include_bottom_reversal=True)
        self.assertEqual(bear_res["qqq"]["market_gate"], "RED_HALT")
        self.assertEqual(bear_res["qqq"]["suggested_scale"], 0.0)
        self.assertEqual(bear_res["picks"], [])


if __name__ == "__main__":
    unittest.main()
