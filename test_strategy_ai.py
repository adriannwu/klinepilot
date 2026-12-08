import datetime as dt
import json
from contextlib import closing
from email.message import Message
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import ai_connections as ai
import a3_weekly_ai as weekly
import container_scheduler as app
import strategy_ai
from exchange_calendar import NY


class StrategyAITests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        override = patch.object(app, "DATA_DIR", self.directory)
        override.start()
        self.addCleanup(override.stop)
        app.init_ops_tables()
        self.conn = app.a3_db()
        self.addCleanup(self.conn.close)
        ai.save(self.conn, self.directory, dict(provider="deepseek",model="fixture",api_key="fixture-key"))

    def test_http_generates_from_local_snapshot_and_reuses_report(self):
        def write_file(score):
            data = {"signals":[{"ticker":"XLK","grade":score,"api_key":"excluded-data"}], "generated_at":"2026-11-30"}
            (self.directory / "latest_signals.json").write_text(json.dumps(data))
        write_file("A")
        req = Mock(path="/api/ai/strategy-reports", headers=Message())
        req.headers["Content-Type"] = "application/json"
        req._read_json_body.return_value = {"topic":"intraday", "evidence":"forged"}
        with patch.object(ai, "complete", return_value="报告【S1】") as complete:
            for _ in range(2):
                app.HealthHandler.do_POST(req)
                self.assertEqual(req._send_json.call_args.args[0], 200)
            self.assertEqual(complete.call_count, 1)
            prompt = complete.call_args.args[1]
            for value in ("fixture-key", "forged", "excluded-data"):
                self.assertNotIn(value, prompt)
            write_file("B")
            app.HealthHandler.do_POST(req)
            self.assertEqual(complete.call_count, 2)
            write_file("C")
            complete.return_value = "未提供的证据【D9】"
            app.HealthHandler.do_POST(req)
            self.assertEqual(req._send_json.call_args.args[0], 400)
        req.path += "?topic=intraday"
        app.HealthHandler.do_GET(req)
        reports = req._send_json.call_args.args[1]["reports"]
        self.assertEqual(len(reports), 2)
        self.assertEqual(json.loads(reports[0]["evidence"])["S1"]["signals"][0]["grade"],"B")

    def test_trade_auto_starts_at_opt_in_and_reuses_manual_results(self):
        today = dt.datetime.now(NY).date().isoformat()
        for i, exit_day in enumerate(("2020-01-01", None, today)):
            signal = f"2019-12-{10+i}"
            item = dict(day=signal,entry="2019-12-13",exit=exit_day,selected="XLK",returns={"VOO":1,"XLK":2})
            self.conn.execute("INSERT INTO a3_review_entries VALUES(?,?)", (signal,json.dumps(item)))
        self.conn.commit()
        self.assertIsNone(strategy_ai.pending_trade(self.conn))
        with self.assertRaises(ValueError):
            strategy_ai.closed_trade(self.conn, "2019-12-11")
        weekly.preference(self.conn, self.directory, dict(provider="deepseek",automatic=False,trade_auto=True))
        self.assertEqual(strategy_ai.pending_trade(self.conn), "2019-12-12")
        with patch.object(ai, "complete", return_value="交易解读【E1】") as complete:
            app.auto_trade_ai(self.conn)
            app.auto_trade_ai(self.conn)
            self.assertEqual(complete.call_count, 1)
        self.assertIsNone(strategy_ai.pending_trade(self.conn))
        self.assertEqual(strategy_ai.history(self.conn, "trade")["reports"][0]["subject"],"2019-12-12")

    def test_sources_are_read_only_and_skip_missing_data(self):
        self.assertFalse(app.strategy_evidence(self.conn, "portfolio"))
        self.assertFalse(app.strategy_evidence(self.conn, "double7"))
        self.assertFalse(app.strategy_evidence(self.conn, "a3"))
        self.assertFalse(app.strategy_evidence(self.conn, "picks"))
        with self.assertRaises(ValueError):
            app.strategy_evidence(self.conn, "swing")
        self.assertNotIn("B3", app.strategy_evidence(self.conn, "backtest"))
        research = self.directory / "research"
        research.mkdir()
        (research / "portfolio_comparison_10y.json").write_text(
            json.dumps(dict(first="2020-01-02", last="2020-01-03", capital=10000, rows=[{"name": "demo"}])))
        self.assertIn("B3", app.strategy_evidence(self.conn, "backtest"))
        with closing(app.double7_db()) as main:
            self.assertFalse(main.execute("SELECT 1 FROM sqlite_master WHERE name='portfolio_paper'").fetchone())
        (self.directory/"latest_ndx100_picks.json").write_text(json.dumps(
            dict(as_of_date="2026-12-01",picks=[dict(ticker="TEST",score=3)],qqq={"close":2})))
        self.assertEqual(app.strategy_evidence(self.conn,"picks")["N1"]["picks"][0]["score"],3)
