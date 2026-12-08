import datetime as dt
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import a3
import container_scheduler as app
import double7 as d7

TUE, WED, FRI, MON = "2026-11-24", "2026-11-25", "2026-11-27", "2026-11-30"


def at(date, time):
    return dt.datetime.fromisoformat(f"{date}T{time}").replace(tzinfo=d7.NY)


class A3Tests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        patches = patch.multiple(app, DATA_DIR=self.path, APP_CONFIG_PATH=self.path / "config.json")
        patches.start()
        self.addCleanup(patches.stop)
        splits = patch.object(d7.funds, "fetch_splits", return_value=[])
        splits.start()
        self.addCleanup(splits.stop)
        dividends = patch.object(d7.funds, "fetch_dividends", return_value=[])
        dividends.start()
        self.addCleanup(dividends.stop)
        app.init_ops_tables()
        self.conn = app.a3_db()
        self.addCleanup(self.conn.close)
        self.data = {symbol: {} for symbol in ("VOO", "XLK", "QQQM", "SMH", "BIL")}
        for day in d7.sessions_between(dt.date(2025, 11, 1), dt.date(2026, 12, 3)):
            for symbol in self.data:
                self.data[symbol][day] = {"open": 100, "close": 100}
        for day in d7.sessions_between(dt.date(2026, 11, 17), dt.date(2026, 11, 23)):
            self.data["QQQM"][day]["close"] = 110
        self.data["QQQM"][TUE]["close"] = 108
        self.data["QQQM"][WED]["close"] = 105
        self.data["QQQM"][WED]["open"] = 105
        self.data["QQQM"][FRI]["open"] = 115
        self.data["QQQM"][FRI]["close"] = 120
        self.data["QQQM"][MON]["open"] = 118
        self.data["VOO"][WED]["open"] = 100
        self.data["VOO"][FRI]["open"] = 110
        self.data["VOO"][MON]["open"] = 100

    def tick(self, day, time):
        now = at(day, time)
        return a3.advance(self.conn, now, "schedule", lambda s, first, last: (self.data[s], "fixture"))

    def view(self, day=MON, time="16:21"):
        return a3.dashboard(self.conn, at(day, time))

    def test_decision_tie_break_prefers_lowest_rsi2_then_smh(self):
        def fake_stats(closes):
            return {"close": 10.0, "sma200": 9.0, "low7": 10.0, "high7": 12.0, "rsi2": closes[0]}

        with patch.object(a3, "_stats", side_effect=fake_stats):
            target, _, _ = a3.decision_a3(
                "VOO", {"XLK": [30.0], "QQQM": [10.0], "SMH": [20.0]}, "VOO")
            self.assertEqual(target, "QQQM")
            target, _, _ = a3.decision_a3(
                "VOO", {"XLK": [10.0], "QQQM": [10.0], "SMH": [10.0]}, "VOO")
            self.assertEqual(target, "SMH")

    def test_decision_exit_and_lock_while_holding(self):
        def fake_stats(closes):
            return {"close": closes[0], "sma200": 9.0, "low7": 8.0, "high7": 10.0, "rsi2": 50.0}

        with patch.object(a3, "_stats", side_effect=fake_stats):
            self.assertEqual(a3.decision_a3("QQQM", {"XLK": [9.0], "QQQM": [10.0], "SMH": [9.0]})[0], "VOO")
            self.assertEqual(a3.decision_a3("QQQM", {"XLK": [9.0], "QQQM": [9.0], "SMH": [9.0]})[0], "QQQM")

    def test_advance_enters_and_exits_three_target_pool(self):
        self.tick(TUE, "16:21")
        self.assertEqual(self.view(TUE, "16:22")["pending"]["buy"], "VOO")
        self.tick(WED, "09:31")
        self.assertEqual(self.view(WED, "09:32")["held"], "VOO")

        self.tick(WED, "16:21")
        pending = self.view(WED, "16:22")["pending"]
        self.assertEqual((pending["sell"], pending["buy"], pending["due"]), ("VOO", "QQQM", FRI))
        self.tick(FRI, "09:31")
        self.assertEqual(self.view(FRI, "09:32")["held"], "QQQM")

        # Holding the target ignores other pullbacks until its own 7-day high.
        self.data["SMH"][FRI]["close"] = 90
        self.tick(FRI, "16:21")
        self.assertEqual(self.view(FRI, "16:22")["held"], "QQQM")
        self.assertEqual(self.view(FRI, "16:22")["pending"]["buy"], "VOO")
        self.tick(MON, "09:31")
        view = self.view(MON, "09:32")
        self.assertEqual(view["held"], "VOO")
        self.assertEqual(view["history_total"], 3)
        self.assertEqual(set(view["candidates"]), {"XLK", "QQQM", "SMH"})
        self.assertEqual(view["candidates"]["QQQM"]["close"], 120)

    def test_matched_selection_review_and_daily_accounts(self):
        # Both are eligible on Wednesday. The recorded RSI decides the actual leg.
        for day in self.data["XLK"]:
            self.data["XLK"][day]["close"] = self.data["QQQM"][day]["close"]
        self.data["XLK"][FRI]["open"] = 100
        self.data["XLK"][MON]["open"] = 110
        fetch = lambda s, first, last: (self.data[s], "fixture")
        dividends = lambda s: [(MON, 1.0)] if s == "XLK" else []
        self.tick(TUE, "16:21")
        self.tick(WED, "16:21")
        a3.a3_review.refresh(self.conn, at(WED, "16:21"), fetch, dividends)
        review = self.view(WED)["selection_review"]
        self.assertEqual(review["accounts"]["A3"], review["accounts"]["VOO"])
        self.assertIsNone(review["entries"][0]["entry"])
        self.tick(FRI, "16:21")
        a3.a3_review.refresh(self.conn, at(FRI, "16:21"), fetch, dividends)
        entry = self.view(FRI)["selection_review"]["entries"][0]
        self.assertEqual(entry["entry"], FRI)
        self.assertEqual(entry["returns"], {})
        self.tick(MON, "16:21")
        a3.a3_review.refresh(self.conn, at(MON, "16:21"), fetch, dividends)
        review = self.view()["selection_review"]
        entry = review["entries"][0]
        self.assertEqual(set(entry["returns"]), {"XLK", "QQQM", "VOO"})
        self.assertEqual((entry["selected"], entry["exit"]), ("XLK", MON))
        self.assertGreater(entry["returns"]["XLK"], entry["returns"]["QQQM"])
        self.assertLess(entry["returns"]["VOO"], 0)
        self.assertEqual(review["accounts"]["A3"], review["accounts"]["Double 7"])
        self.assertGreater(review["accounts"]["A3"]["dividends"], 0)
        self.assertEqual(review["accounts"]["VOO"]["dividends"], 0)
        self.assertEqual(review["accounts"]["VOO"]["fees"], 100)
        a3.a3_review.refresh(self.conn, at(MON, "16:22"), Mock(side_effect=AssertionError), dividends)
        self.assertEqual(self.view()["selection_review"], review)

    def test_scheduler_bootstrap_and_selection_review_survive_restart(self):
        # Exercise the normal job entry point, including notification delivery.
        advance = a3.advance
        fetch = lambda s, first, last: (self.data[s], "fixture")
        def run(conn, now, trigger, start_day=None):
            return advance(conn, at(MON, "16:21"), trigger, fetch, start_day=start_day)
        with patch.object(a3, "START_DAY", TUE), patch.object(a3, "advance", side_effect=run), \
             patch.object(d7, "fetch_series", side_effect=fetch), \
             patch.object(app, "send_signal_digest", return_value="disabled"):
            self.assertEqual(app.run_a3("manual")[0], 200)
            self.assertFalse(a3.bootstrap_needed(self.conn))
            before = self.view()["selection_review"]
            self.assertEqual(before["through"], MON)
            self.assertEqual(app.run_a3("schedule")[0], 200)
            self.assertEqual(self.view()["selection_review"], before)

    def test_defense_and_gap_replay_on_same_execution_clock(self):
        self.data["VOO"][TUE]["close"] = 90
        self.data["VOO"][WED]["close"] = 91
        # The independent account stays in BIL until Friday's technology entry.
        self.data["BIL"][FRI]["open"] = 101
        fetch = lambda s, first, last: (self.data[s], "fixture")
        dividends = lambda s: [(FRI, 0.5)] if s in ("BIL", "VOO") else []
        self.tick(TUE, "16:21")
        self.tick(WED, "16:21")
        review = a3.a3_review
        review.refresh(self.conn, at(WED, "16:21"), fetch, dividends)
        r = self.view(WED)["selection_review"]
        self.assertEqual(r["accounts"]["A3 底仓防守"]["held"], "BIL")
        self.assertEqual(r["accounts"]["A3"]["held"], "VOO")
        self.assertEqual(r["risk"]["next_target"], "QQQM")
        self.assertIsNone(r["risk"]["periods"][0]["end"])
        self.tick(FRI, "16:21")
        review.refresh(self.conn, at(FRI, "16:21"), fetch, dividends)
        r = self.view(FRI)["selection_review"]
        self.assertEqual(r["risk"]["periods"][0]["end"], FRI)
        self.assertEqual(r["accounts"]["A3 底仓防守"]["held"], "QQQM")
        self.assertGreater(r["accounts"]["A3 底仓防守"]["dividends"], 0)
        gap = r["entries"][0]["gap"]
        self.assertAlmostEqual(gap["absolute"], (115 / 105 - 1) * 100)
        self.assertAlmostEqual(gap["relative"], gap["absolute"] - (110 / 91 - 1) * 100)
        self.assertEqual(gap["ex_symbols"], ["VOO"])
        self.assertEqual(gap["relative_band"], "低开")
        for episode in r["risk"]["drawdowns"]:
            self.assertEqual(sum(episode["parts"].values()), episode["loss"])
        self.assertTrue(r["risk"]["drawdowns"])
        self.assertEqual(r["risk"]["next_target"], "VOO")

    def test_existing_snapshot_upgrades_and_defense_returns_to_voo(self):
        for day in self.data["QQQM"]:
            self.data["QQQM"][day]["close"] = 100
        self.data["VOO"][TUE]["close"] = 90
        self.tick(TUE, "16:21")
        self.tick(WED, "16:21")
        self.tick(FRI, "16:21")
        with self.conn:
            self.conn.execute("INSERT INTO a3_review_status VALUES(1,'a3-selection-v1',?, '')", (FRI,))
        fetch = lambda s, first, last: (self.data[s], "fixture")
        a3.a3_review.refresh(self.conn, at(FRI, "16:21"), fetch, lambda s: [])
        r = self.view(FRI)["selection_review"]
        self.assertEqual(r["accounts"]["A3 底仓防守"]["held"], "VOO")
        period, = r["risk"]["periods"]
        self.assertEqual((period["start"], period["end"]), (WED, FRI))
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM a3_review_voo_trend").fetchone()[0], 3)

    def test_gap_split_and_drawdown_trough_attribution(self):
        from decimal import Decimal
        import a3_risk
        gap = a3_risk.opening_gap("SMH", {"SMH": (0, Decimal(200)), "VOO": (0, Decimal(100))},
                                  {"SMH": Decimal("100.50"), "VOO": Decimal(100)},
                                  {"SMH": (Decimal(2), 0), "VOO": (1, 0)})
        self.assertEqual((gap["relative"], gap["relative_band"]), (0.5, "平开附近"))
        tracker = a3_risk.Drawdowns(TUE)
        tracker.add(WED, 990000, {"VOO": -10000})
        tracker.add(FRI, 980000, {"VOO": 500, "SMH": -10300, "滑点与费用": -200})
        tracker.add(MON, 1001000, {"SMH": 21000})
        episode, = tracker.worst()
        self.assertEqual((episode["peak"], episode["trough"], episode["recovered"]), (TUE, FRI, MON))
        self.assertEqual(episode["parts"], {"VOO": -9500, "SMH": -10300, "滑点与费用": -200})

    def test_review_failure_preserves_last_complete_results_and_can_retry(self):
        fetch = lambda s, first, last: (self.data[s], "fixture")
        self.tick(TUE, "16:21")
        a3.a3_review.refresh(self.conn, at(TUE, "16:21"), fetch, lambda s: [])
        self.tick(WED, "16:21")
        a3.a3_review.refresh(self.conn, at(WED, "16:21"), fetch, Mock(side_effect=ValueError("分红缺失")))
        view = self.view(WED)["selection_review"]
        self.assertEqual((view["through"], view["error"]), (TUE, "分红缺失"))
        a3.a3_review.refresh(self.conn, at(WED, "16:22"), fetch, lambda s: [])
        self.assertEqual(self.view(WED)["selection_review"]["through"], WED)

    def test_missing_unheld_target_does_not_block_exit(self):
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        self.tick(WED, "16:21")
        self.tick(FRI, "09:31")
        del self.data["SMH"][FRI]
        self.tick(FRI, "16:21")
        pending = self.view(FRI, "16:22")["pending"]
        self.assertEqual((pending["sell"], pending["buy"]), ("QQQM", "VOO"))

    def test_marks_fallback_uses_trade_reference(self):
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        self.tick(WED, "16:21")
        self.tick(FRI, "09:31")
        with self.conn:
            self.conn.execute("DELETE FROM double7_symbol_marks")
        account = self.view(FRI, "09:32")["account"]
        self.assertEqual(account["mark_basis"], "开盘")
        self.assertGreater(account["equity_cents"], 0)

    def test_a3_dividend_symbols_accept_qqq_smh(self):
        now = at(WED, "12:00")
        self.assertTrue(d7.funds.record_dividend(
            self.conn, {"symbol": "QQQM", "paid_on": WED, "gross_usd": "10.00", "withheld_usd": "1.00"}, now))
        self.assertTrue(d7.funds.record_dividend(
            self.conn, {"symbol": "SMH", "paid_on": WED, "gross_usd": "5.00", "withheld_usd": "0"}, now))

    def test_bootstrap_replays_from_start_day(self):
        message = a3.advance(
            self.conn, at(MON, "16:21"), "startup",
            lambda s, first, last: (self.data[s], "fixture"), start_day=TUE)
        self.assertIn("已检查 4 个收盘", message)
        view = self.view(MON, "16:22")
        self.assertEqual(view["held"], "VOO")
        self.assertEqual(view["history_total"], 3)
        self.assertEqual(view["last_check"]["day"], MON)

    def test_bootstrap_needed_resets_a_late_start_without_fills(self):
        with patch.object(a3, "START_DAY", "2026-11-01"):
            self.tick(MON, "16:21")
            self.assertTrue(a3.bootstrap_needed(self.conn))
            a3.reset_history(self.conn)
            self.assertEqual(
                self.conn.execute("SELECT COUNT(*) FROM double7_checks").fetchone()[0], 0)
            a3.mark_bootstrapped(self.conn)
            self.assertFalse(a3.bootstrap_needed(self.conn))

    def test_a3_manual_trades_use_separate_ledger(self):
        ledger = app.record_double7_manual_trade(
            {"ticker": "QQQM", "side": "buy", "traded_at": "2026-11-25T10:00:00-05:00",
             "price": "200", "quantity": "5"},
            db=app.a3_db, tickers=("VOO", "XLK", "QQQM", "SMH"))
        self.assertEqual(ledger["holdings"]["QQQM"]["quantity"], "5")
        main_conn = app.double7_db()
        try:
            self.assertEqual(app.double7_manual_ledger(main_conn)["holdings"], {})
        finally:
            main_conn.close()
        handler = Mock(path="/api/a3/manual-trades")
        app.HealthHandler.do_GET(handler)
        code, payload = handler._send_json.call_args.args
        self.assertEqual((code, payload["holdings"]["QQQM"]["quantity"]), (200, "5"))

    def test_rebuild_mid_session_replays_and_does_not_resend_delivered_notices(self):
        fetch = lambda s, first, last: (self.data[s], "fixture")
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        self.tick(WED, "16:21")
        d7.deliver(self.conn, at(WED, "16:30"), lambda *args: "sent", label="A3")
        self.tick(FRI, "09:31")
        d7.deliver(self.conn, at(FRI, "09:40"), lambda *args: "sent", label="A3")

        # A ruleset change rebuilds the ledger even while the market is open.
        a3.stash_sent_notices(self.conn)
        a3.reset_history(self.conn)
        message = a3.advance(self.conn, at(FRI, "10:00"), "startup", fetch, start_day=TUE)
        a3.restore_sent_notices(self.conn)
        self.assertIn("已检查 2 个收盘", message)
        self.assertEqual(self.view(FRI, "10:01")["held"], "QQQM")
        resent = []
        d7.deliver(self.conn, at(FRI, "10:02"), lambda *args: resent.append(args[0]) or "sent", label="A3")
        self.assertEqual(resent, [])

    def test_a3_api_endpoint_matches_dashboard(self):
        self.tick(TUE, "16:21")
        handler = Mock(path="/api/a3")
        app.HealthHandler.do_GET(handler)
        code, payload = handler._send_json.call_args.args
        self.assertEqual((code, payload["pending"]["buy"]), (200, "VOO"))
        self.assertEqual(payload["history_page"], 1)


if __name__ == "__main__":
    unittest.main()
