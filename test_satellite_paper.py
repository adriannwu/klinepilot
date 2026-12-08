import copy
import datetime as dt
import sqlite3
import unittest

import core_satellite as model
import satellite_paper as paper
from exchange_calendar import NY


class SatelliteTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.symbols = list("ABCDEFGH")
        self.signal = {
            "day": "2026-11-27",
            "core_close": 100,
            "gate": True,
            "below_ema": [],
            "ranking": [
                {"ticker": s, "stop_loss": 80, "score": 20 - i}
                for i, s in enumerate(self.symbols)
            ],
        }
        self.market = {
            "confirmed": self.signal["day"],
            "signals": {self.signal["day"]: self.signal},
            "bars": {},
        }
        self.plan = model.terms(self.signal, "2026-11-30", {})
        self.quotes = {s: 100 for s in [*self.symbols, "VOO", "SHY"]}

    def tick(self, stamp):
        paper.sync(
            self.db,
            self.market,
            {"capital_usd": 10000},
            dt.datetime.fromisoformat(stamp).replace(tzinfo=NY),
            lambda *_: {},
        )
        return paper.view(self.db, 1_000_000)

    def test_pending_missing_open_and_repeated_scans(self):
        self.assertFalse(self.tick("2026-11-27T14:00")["top5"]["trades"])
        bars = {
            s: {"open": price + 2, "low": 98, "close": 102}
            for s, price in self.quotes.items()
        }
        self.market["bars"]["2026-11-30"] = bars
        del bars["C"]
        wait = self.tick("2026-11-30T10:00")["top5"]
        self.assertIn("等待开盘价 C", wait["status"])
        self.assertEqual(wait["cash_cents"], 1_000_000)
        self.signal["ranking"].reverse()  # The previously frozen plan still wins.
        bars["C"] = {"open": 102, "low": 70, "close": 82}
        done = self.tick("2026-11-30T10:15")["top5"]
        self.assertEqual(
            {p["ticker"] for p in done["positions"]}, {"VOO", "A", "B", "C", "D", "E"}
        )
        self.assertAlmostEqual(done["trades"][0]["price"], 102 * 1.0005)
        self.assertEqual(done["fees"], 600)
        self.assertGreaterEqual(done["cash_cents"], 0)
        self.assertEqual(done, self.tick("2026-11-30T10:30")["top5"])
        self.market["confirmed"] = "2026-11-30"
        closed = self.tick("2026-11-30T16:30")["top5"]
        self.assertEqual(closed["trades"][0]["reason"], "盘中硬止损")
        self.assertEqual(closed, self.tick("2026-11-30T16:45")["top5"])
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM satellite_nav").fetchone()[0], 2
        )

    def test_rank_buffer_and_risk_priority(self):
        book = model.account(1_000_000)
        model.process_open(book, self.plan, "top5", self.quotes, {})
        plan = copy.deepcopy(self.plan)
        plan["ranking"] = sorted(plan["ranking"], key=lambda p: p["ticker"] == "A")
        a, b = copy.deepcopy(book), copy.deepcopy(book)
        model.process_open(a, plan, "top5", self.quotes, {})
        model.process_open(b, plan, "buffer", self.quotes, {})
        self.assertIn("F", a["positions"])
        self.assertNotIn("A", a["positions"])
        self.assertIn("A", b["positions"])
        plan["below_ema"] = ["A"]
        model.process_open(b, plan, "buffer", self.quotes, {})
        self.assertNotIn("A", b["positions"])
        self.assertIn("F", b["positions"])
        plan["gate"] = False
        model.process_open(b, plan, "buffer", self.quotes, {})
        self.assertLessEqual(set(b["positions"]), model.FUNDS)

    def test_dividends_splits_compounding_and_flat_open(self):
        b = model.account(1_000_000)
        model.process_open(b, self.plan, "top5", self.quotes, {})
        q = b["positions"]["A"]["qty"]
        opens = dict(self.quotes, A=50)
        plan = dict(self.plan, weekly=False, quarter=False)
        model.process_open(b, plan, "top5", opens, {"A": {"split": 2, "dividend": 0.1}})
        self.assertEqual(b["dividends"], round(q * 2 * 0.1 * 100))
        self.assertAlmostEqual(b["positions"]["A"]["qty"], q * 2)
        self.assertEqual(b["positions"]["A"]["stop"], 40)
        b["cash"] += 1_000_000
        nav = model.equity(b) / 100
        model.process_open(b, dict(plan, quarter=True), "top5", opens, {})
        self.assertAlmostEqual(
            b["positions"]["VOO"]["qty"] * 100, 0.6 * nav, delta=0.02
        )

    def test_first_plan_is_prospective(self):
        self.assertTrue(self.tick("2026-11-30T10:15")["top5"]["waiting"])


if __name__ == "__main__":
    unittest.main()
