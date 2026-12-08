import json
import sqlite3
import unittest
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import candidate_books
import donchian_turtle
from exchange_calendar import NY
import workspace_overview


class WorkspaceOverviewTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.now = datetime(2026, 12, 3, 9, tzinfo=NY)

    def read(self, now=None):
        return workspace_overview.read(self.directory, now or self.now)

    def test_missing_files_weekend_and_log_failure(self):
        result = self.read(datetime(2026, 12, 5, 10, tzinfo=NY))
        self.assertEqual((result["session"], result["due"]), ("休市", "2026-12-07"))
        self.assertEqual(result["leveraged"], {})
        self.assertFalse(list(self.directory.iterdir()))
        (self.directory / "market_review.db").write_text("broken")
        self.assertTrue(self.read()["last_job"]["unavailable"])

    def test_leveraged_reads_frozen_orders_then_actual_fills_then_next_session(self):
        actual = [dict(side="sell", qty=2, ticker="VOO")]
        with closing(candidate_books.connect(self.directory)) as conn:
            candidate_books.initialize(conn)
            with conn:
                conn.execute("""INSERT INTO candidate_plans
                    (portfolio,due,signal_day,created,inputs,advice,phase)
                    VALUES('leveraged','2026-12-03','2026-12-02',?,'{}',?,'planned')""",
                             (self.now.isoformat(), json.dumps({"fills": []})))
            self.assertEqual(self.read()["leveraged"]["fills"], [])
            with conn:
                conn.execute("UPDATE candidate_plans SET phase='open',open_fills=?", (json.dumps(actual),))
            self.assertEqual(self.read()["leveraged"]["fills"], actual)
            with conn:
                conn.execute("UPDATE candidate_plans SET phase='closed'")
                conn.execute("INSERT INTO candidate_days VALUES('leveraged','2026-12-03',1005000,'{}',?)",
                             (json.dumps(actual * 2),))
            self.assertEqual(self.read()["leveraged"]["fills"], actual * 2)
            following = self.read(self.now.replace(hour=17))
            self.assertEqual(following["due"], "2026-12-04")
            self.assertEqual(following["leveraged"], {"nav": {"day": "2026-12-03", "equity": 1005000}})

    def test_turtle_only_reads_the_pure_account(self):
        with closing(sqlite3.connect(self.directory / "donchian_turtle.db")) as conn:
            donchian_turtle.init(conn)
            with conn:
                plan = {"gate": True, "use_sma200_gate": True, "satellite_slots": 5,
                        "donchian_ranking": [{"ticker": "AAPL"}]}
                conn.execute("INSERT INTO dt_plans VALUES('2026-12-02','2026-12-03',?,?,'pending','等待开盘')",
                             (json.dumps(plan), self.now.isoformat()))
                conn.execute("INSERT INTO dt_books VALUES('donchian_pure',?)", (json.dumps({"positions": {}}),))
            self.assertIn("预计买入 AAPL", self.read()["donchian"]["preview"])
            with conn:
                conn.execute("UPDATE dt_plans SET phase='open'")
                conn.execute("INSERT INTO dt_fills(model,day,detail) VALUES('donchian_core40','2026-12-03','{}')")
            self.assertEqual(self.read()["donchian"]["fills"], [])
