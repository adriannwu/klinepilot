import datetime as dt
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import a3
import a3_2x
import container_scheduler as app
import double7 as d7

TUE, WED, FRI, MON = "2026-11-24", "2026-11-25", "2026-11-27", "2026-11-30"


def at(date, time):
    return dt.datetime.fromisoformat(f"{date}T{time}").replace(tzinfo=d7.NY)


class A32xTests(unittest.TestCase):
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
        self.conn = app.a3_2x_db()
        self.addCleanup(self.conn.close)

        # Distinct prices for 1x signal ETFs (100-120) vs 2x exec ETFs (50-75)
        self.data = {symbol: {} for symbol in ("VOO", "XLK", "QQQM", "SMH", "ROM", "QLD", "USD")}
        for day in d7.sessions_between(dt.date(2025, 11, 1), dt.date(2026, 12, 3)):
            for symbol in ("VOO", "XLK", "QQQM", "SMH"):
                self.data[symbol][day] = {"open": 100.0, "close": 100.0}
            for symbol in ("ROM", "QLD", "USD"):
                self.data[symbol][day] = {"open": 50.0, "close": 50.0}

        # QQQM (1x signal) triggers 7-day low above SMA200 on WED, 7-day high on FRI
        for day in d7.sessions_between(dt.date(2026, 11, 17), dt.date(2026, 11, 23)):
            self.data["QQQM"][day]["close"] = 110.0
        self.data["QQQM"][TUE]["close"] = 108.0
        self.data["QQQM"][WED]["close"] = 105.0
        self.data["QQQM"][WED]["open"] = 105.0
        self.data["QQQM"][FRI]["open"] = 115.0
        self.data["QQQM"][FRI]["close"] = 120.0
        self.data["QQQM"][MON]["open"] = 118.0

        # QLD (2x execution ETF) has its own independent open/close prices
        self.data["QLD"][WED]["close"] = 52.0
        self.data["QLD"][FRI]["open"] = 60.0
        self.data["QLD"][FRI]["close"] = 66.0
        self.data["QLD"][MON]["open"] = 64.0

        self.data["VOO"][WED]["open"] = 100.0
        self.data["VOO"][FRI]["open"] = 110.0
        self.data["VOO"][MON]["open"] = 100.0

    def tick(self, day, time):
        now = at(day, time)
        return a3_2x.advance(self.conn, now, "schedule", lambda s, first, last: (self.data[s], "fixture"))

    def view(self, day=MON, time="16:21"):
        return a3_2x.dashboard(self.conn, at(day, time))

    def test_decision_maps_1x_signal_to_2x_exec_and_tie_breaks(self):
        def fake_stats(closes):
            return {"close": 10.0, "sma200": 9.0, "low7": 10.0, "high7": 12.0, "rsi2": closes[0]}

        with patch.object(a3, "_stats", side_effect=fake_stats):
            target, reason, _ = a3_2x.decision_a3_2x(
                "VOO", {"XLK": [30.0], "QQQM": [10.0], "SMH": [20.0]}, "VOO"
            )
            self.assertEqual(target, "QLD")
            self.assertIn("QQQM", reason)
            self.assertIn("QLD", reason)

            target, _, _ = a3_2x.decision_a3_2x(
                "VOO", {"XLK": [10.0], "QQQM": [30.0], "SMH": [20.0]}, "VOO"
            )
            self.assertEqual(target, "ROM")

            # Tie-break: SMH -> XLK -> QQQM maps to USD -> ROM -> QLD
            target, _, _ = a3_2x.decision_a3_2x(
                "VOO", {"XLK": [10.0], "QQQM": [10.0], "SMH": [10.0]}, "VOO"
            )
            self.assertEqual(target, "USD")

    def test_decision_exit_and_lock_while_holding_2x(self):
        def fake_stats(closes):
            return {"close": closes[0], "sma200": 9.0, "low7": 8.0, "high7": 10.0, "rsi2": 50.0}

        with patch.object(a3, "_stats", side_effect=fake_stats):
            target, reason, _ = a3_2x.decision_a3_2x("QLD", {"XLK": [9.0], "QQQM": [10.0], "SMH": [9.0]})
            self.assertEqual(target, "VOO")
            self.assertIn("QQQM", reason)
            self.assertIn("QLD", reason)

            target, _, _ = a3_2x.decision_a3_2x("QLD", {"XLK": [9.0], "QQQM": [9.0], "SMH": [9.0]})
            self.assertEqual(target, "QLD")

    def test_advance_uses_1x_signals_and_2x_prices(self):
        self.tick(TUE, "16:21")
        self.assertEqual(self.view(TUE, "16:22")["pending"]["buy"], "VOO")
        self.tick(WED, "09:31")
        self.assertEqual(self.view(WED, "09:32")["held"], "VOO")

        # WED close: QQQM triggers 1x entry -> plan buys 2x QLD at QLD close (52.0)
        self.tick(WED, "16:21")
        pending = self.view(WED, "16:22")["pending"]
        self.assertEqual((pending["sell"], pending["buy"], pending["due"]), ("VOO", "QLD", FRI))
        self.assertAlmostEqual(pending["plan"]["buy_ref"], 52.0)

        # FRI open: fill executes at QLD open (60.0), NOT QQQM open (115.0)
        self.tick(FRI, "09:31")
        view_fri = self.view(FRI, "09:32")
        self.assertEqual(view_fri["held"], "QLD")
        fill = self.conn.execute(
            "SELECT buy, buy_ref FROM double7_orders WHERE signal_day=? AND phase='fill'", (WED,)
        ).fetchone()
        self.assertEqual(fill["buy"], "QLD")
        self.assertAlmostEqual(fill["buy_ref"], 60.0)

        # FRI close: QQQM hits 7-day high -> plan exits QLD -> VOO (ignores SMH dip)
        self.data["SMH"][FRI]["close"] = 90.0
        self.tick(FRI, "16:21")
        self.assertEqual(self.view(FRI, "16:22")["pending"]["buy"], "VOO")
        self.tick(MON, "09:31")
        view_mon = self.view(MON, "09:32")
        self.assertEqual(view_mon["held"], "VOO")
        self.assertEqual(view_mon["history_total"], 3)
        self.assertEqual(set(view_mon["candidates"]), {"XLK", "QQQM", "SMH"})
        self.assertEqual(view_mon["candidates"]["QQQM"]["exec_symbol"], "QLD")
        self.assertEqual(view_mon["candidates"]["QQQM"]["close"], 120.0)

    def test_initial_position_is_voo_even_on_entry_signal(self):
        self.assertEqual(self.tick(WED, "16:21"), "已检查 1 个收盘，记录 0 次模拟成交")
        self.assertTrue(self.view(WED, "16:22")["candidates"]["QQQM"]["close"] >
                        self.view(WED, "16:22")["candidates"]["QQQM"]["sma200"])
        self.assertEqual(self.view(WED, "16:22")["pending"]["buy"], "VOO")

    def test_missing_signal_retries_before_or_after_next_open(self):
        for retry_at in ("09:00", "10:00"):
            with self.subTest(retry_at=retry_at):
                a3_2x.reset_history(self.conn)
                self.tick(TUE, "16:21")
                self.tick(WED, "09:31")
                bar = self.data["SMH"].pop(WED)
                try:
                    with self.assertRaisesRegex(ValueError, "等待补齐.*SMH"):
                        self.tick(WED, "16:21")
                    self.assertEqual(d7.progress(self.conn)[0].isoformat(), TUE)
                finally:
                    self.data["SMH"][WED] = bar
                self.tick(FRI, retry_at)
                if retry_at == "09:00":
                    self.assertEqual(self.view(FRI, "09:01")["pending"]["buy"], "QLD")
                    self.tick(FRI, "09:31")
                row = self.conn.execute(
                    "SELECT s.fill_trigger,n.status FROM double7_switches s "
                    "JOIN double7_notices n USING(signal_day) WHERE s.signal_day=? AND n.kind='fill'",
                    (WED,),
                ).fetchone()
                self.assertEqual(tuple(row), ("schedule", "pending") if retry_at == "09:00"
                                 else ("backfill", "expired"))

    def test_missing_unheld_targets_do_not_block_exit(self):
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        self.tick(WED, "16:21")
        self.tick(FRI, "09:31")
        del self.data["SMH"][FRI]
        del self.data["USD"][FRI]
        self.tick(FRI, "16:21")
        pending = self.view(FRI, "16:22")["pending"]
        self.assertEqual((pending["sell"], pending["buy"]), ("QLD", "VOO"))

    def test_dividend_symbols_accept_rom_qld_usd(self):
        now = at(WED, "12:00")
        for sym in ("ROM", "QLD", "USD"):
            self.assertTrue(
                d7.funds.record_dividend(
                    self.conn,
                    {"symbol": sym, "paid_on": WED, "gross_usd": "3.25", "withheld_usd": "0.25"},
                    now,
                )
            )

    def test_bootstrap_and_rebuild_preserve_sent_notices(self):
        fetch = lambda s, first, last: (self.data[s], "fixture")
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        self.tick(WED, "16:21")
        d7.deliver(self.conn, at(WED, "16:30"), lambda *args: "sent", label=a3_2x.LABEL)
        self.tick(FRI, "09:31")
        d7.deliver(self.conn, at(FRI, "09:40"), lambda *args: "sent", label=a3_2x.LABEL)

        a3_2x.stash_sent_notices(self.conn)
        a3_2x.reset_history(self.conn)
        message = a3_2x.advance(self.conn, at(FRI, "10:00"), "startup", fetch, start_day=TUE)
        a3_2x.restore_sent_notices(self.conn)
        self.assertIn("已检查 2 个收盘", message)
        self.assertEqual(self.view(FRI, "10:01")["held"], "QLD")
        resent = []
        d7.deliver(self.conn, at(FRI, "10:02"), lambda *args: resent.append(args[0]) or "sent", label=a3_2x.LABEL)
        self.assertEqual(resent, [])

    def test_manual_trades_isolated_from_a3_and_double7(self):
        ledger = app.record_double7_manual_trade(
            {
                "ticker": "QLD",
                "side": "buy",
                "traded_at": "2026-11-25T10:00:00-05:00",
                "price": "60",
                "quantity": "10",
            },
            db=app.a3_2x_db,
            tickers=a3_2x.ALL_EXEC_SYMBOLS,
        )
        self.assertEqual(ledger["holdings"]["QLD"]["quantity"], "10")

        for other_db in (app.double7_db, app.a3_db):
            other_conn = other_db()
            try:
                self.assertEqual(app.double7_manual_ledger(other_conn)["holdings"], {})
            finally:
                other_conn.close()

        handler = Mock(path="/api/a3-2x/manual-trades")
        app.HealthHandler.do_GET(handler)
        code, payload = handler._send_json.call_args.args
        self.assertEqual((code, payload["holdings"]["QLD"]["quantity"]), (200, "10"))

    def test_a3_2x_api_endpoint_and_dashboard_version(self):
        self.assertEqual(app.DASHBOARD_VERSION, "v1.18")
        self.assertIn('id="verPill" class="pill pill-ver">v1.18', app.DASHBOARD_HTML)
        self.tick(TUE, "16:21")
        handler = Mock(path="/api/a3-2x")
        app.HealthHandler.do_GET(handler)
        code, payload = handler._send_json.call_args.args
        self.assertEqual(code, 200)
        self.assertEqual(payload["pending"]["buy"], "VOO")
        self.assertEqual(payload["exec_map"], {"XLK": "ROM", "QQQM": "QLD", "SMH": "USD"})
        self.assertEqual(payload["history_page"], 1)


if __name__ == "__main__":
    unittest.main()
