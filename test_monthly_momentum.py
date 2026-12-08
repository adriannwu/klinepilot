import datetime as dt
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import core_satellite as cs
import container_scheduler as sched
import monthly_momentum as mm


def _make_market():
    return {
        "confirmed": "2026-11-30",
        "signals": {
            "2026-11-30": {
                "day": "2026-11-30",
                "gate": True,
                "core_close": 500.0,
                "below_ema": [],
                "ranking": [
                    {"ticker": "NVDA", "score": 30.0, "stop_loss": 90.0, "vol_20d": 4.0, "ema20": 95.0, "close": 100.0, "chg_20d": 15.0, "chg_60d": 45.0, "rsi_14": 62.0},
                    {"ticker": "AAPL", "score": 25.0, "stop_loss": 190.0, "vol_20d": 1.0, "ema20": 195.0, "close": 200.0, "chg_20d": 12.0, "chg_60d": 38.0, "rsi_14": 60.0},
                    {"ticker": "MSFT", "score": 22.0, "stop_loss": 380.0, "vol_20d": 2.0, "ema20": 390.0, "close": 400.0, "chg_20d": 10.0, "chg_60d": 34.0, "rsi_14": 58.0},
                    {"ticker": "AVGO", "score": 20.0, "stop_loss": 140.0, "vol_20d": 2.0, "ema20": 145.0, "close": 150.0, "chg_20d": 9.0, "chg_60d": 31.0, "rsi_14": 57.0},
                    {"ticker": "META", "score": 18.0, "stop_loss": 470.0, "vol_20d": 2.0, "ema20": 485.0, "close": 500.0, "chg_20d": 8.0, "chg_60d": 28.0, "rsi_14": 56.0},
                    {"ticker": "GOOGL", "score": 16.0, "stop_loss": 165.0, "vol_20d": 1.5, "ema20": 170.0, "close": 175.0, "chg_20d": 7.0, "chg_60d": 25.0, "rsi_14": 55.0},
                ],
            },
            "2026-12-01": {
                "day": "2026-12-01",
                "gate": True,
                "core_close": 502.0,
                "below_ema": ["NVDA"],
                "ranking": [
                    {"ticker": "AAPL", "score": 26.0, "stop_loss": 191.0, "vol_20d": 1.0, "ema20": 196.0, "close": 202.0, "chg_20d": 13.0, "chg_60d": 39.0, "rsi_14": 61.0},
                    {"ticker": "MSFT", "score": 23.0, "stop_loss": 382.0, "vol_20d": 2.0, "ema20": 391.0, "close": 402.0, "chg_20d": 11.0, "chg_60d": 35.0, "rsi_14": 59.0},
                ],
            },
        },
        "bars": {
            "2026-11-30": {
                "VOO": {"open": 499.0, "low": 498.0, "close": 500.0},
                "SHY": {"open": 82.0, "low": 81.9, "close": 82.0},
                "NVDA": {"open": 99.0, "low": 98.0, "close": 100.0},
                "AAPL": {"open": 199.0, "low": 198.0, "close": 200.0},
                "MSFT": {"open": 399.0, "low": 398.0, "close": 400.0},
                "AVGO": {"open": 149.0, "low": 148.0, "close": 150.0},
                "META": {"open": 499.0, "low": 498.0, "close": 500.0},
                "GOOGL": {"open": 174.0, "low": 173.0, "close": 175.0},
            },
            "2026-12-01": {
                "VOO": {"open": 500.0, "low": 499.0, "close": 502.0},
                "SHY": {"open": 82.0, "low": 81.9, "close": 82.0},
                "NVDA": {"open": 100.0, "low": 99.0, "close": 100.0},
                "AAPL": {"open": 200.0, "low": 199.0, "close": 202.0},
                "MSFT": {"open": 400.0, "low": 399.0, "close": 402.0},
                "AVGO": {"open": 150.0, "low": 149.0, "close": 151.0},
                "META": {"open": 500.0, "low": 499.0, "close": 502.0},
                "GOOGL": {"open": 175.0, "low": 174.0, "close": 176.0},
            },
            "2026-12-02": {
                "VOO": {"open": 502.0, "low": 501.0, "close": 503.0},
                "SHY": {"open": 82.0, "low": 81.9, "close": 82.0},
                "NVDA": {"open": 94.0, "low": 93.0, "close": 94.0},
                "AAPL": {"open": 202.0, "low": 201.0, "close": 203.0},
                "MSFT": {"open": 402.0, "low": 401.0, "close": 403.0},
                "AVGO": {"open": 151.0, "low": 150.0, "close": 152.0},
                "META": {"open": 502.0, "low": 501.0, "close": 503.0},
                "GOOGL": {"open": 176.0, "low": 175.0, "close": 177.0},
            },
        },
    }


class MonthlyMomentumTest(unittest.TestCase):
    def test_terms_monthly_and_quarter_boundaries(self):
        cfg = mm.DEFAULT_CONFIG
        t1 = mm.terms({"day": "2026-11-30"}, "2026-12-01", cfg)
        self.assertTrue(t1["monthly"])
        self.assertFalse(t1["quarter"])
        t2 = mm.terms({"day": "2026-12-01"}, "2026-12-02", cfg)
        self.assertFalse(t2["monthly"])
        self.assertFalse(t2["quarter"])
        t3 = mm.terms({"day": "2026-12-31"}, "2027-01-04", cfg)
        self.assertTrue(t3["monthly"])
        self.assertTrue(t3["quarter"])

    def test_compute_targets_equal_vs_invvol_and_partial_slots(self):
        vol_map = {"AAPL": 1.0, "NVDA": 4.0, "MSFT": 2.0}
        ew = mm.compute_targets(["AAPL", "NVDA"], 6000.0, 5, "monthly_ew", vol_map)
        self.assertAlmostEqual(ew["AAPL"], 1200.0)
        self.assertAlmostEqual(ew["NVDA"], 1200.0)

        # 2 picks out of 5 slots -> active_budget = 6000 * 2/5 = 2400
        # inv_vol weights: AAPL (1/1=1.0), NVDA (1/4=0.25) -> 80% / 20%
        iv = mm.compute_targets(["AAPL", "NVDA"], 6000.0, 5, "monthly_invvol", vol_map)
        self.assertAlmostEqual(iv["AAPL"] + iv["NVDA"], 2400.0)
        self.assertAlmostEqual(iv["AAPL"], 1920.0)
        self.assertAlmostEqual(iv["NVDA"], 480.0)

    def test_sync_deploys_on_monthly_open_and_exits_on_ema20_without_midmonth_rebuy(self):
        market = _make_market()
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        mm.init(conn)

        # Day 1 close (2026-11-30 17:00 ET): creates pending plan for 2026-12-01 open
        market["confirmed"] = "2026-11-30"
        mm.sync(conn, market, mm.DEFAULT_CONFIG, now=dt.datetime(2026, 11, 30, 17, 0, tzinfo=mm.NY), get_actions=lambda *a: {})
        # Day 2 close (2026-12-01 17:00 ET): executes 2026-12-01 open+close & plans 2026-12-02
        market["confirmed"] = "2026-12-01"
        mm.sync(conn, market, mm.DEFAULT_CONFIG, now=dt.datetime(2026, 12, 1, 17, 0, tzinfo=mm.NY), get_actions=lambda *a: {})
        # Day 3 close (2026-12-02 17:00 ET): executes 2026-12-02 open (NVDA EMA20 exit) + close
        market["confirmed"] = "2026-12-02"
        mm.sync(conn, market, mm.DEFAULT_CONFIG, now=dt.datetime(2026, 12, 2, 17, 0, tzinfo=mm.NY), get_actions=lambda *a: {})

        view = mm.view(conn, market)
        ew_pos = {p["ticker"]: p for p in view["models"]["monthly_ew"]["positions"]}
        iv_pos = {p["ticker"]: p for p in view["models"]["monthly_invvol"]["positions"]}
        # VOO should be ~40%, NVDA exited on 2026-12-02 open due to below_ema on 2026-12-01,
        # and GOOGL should NOT be bought mid-month!
        self.assertIn("VOO", ew_pos)
        self.assertNotIn("NVDA", ew_pos)
        self.assertNotIn("GOOGL", ew_pos)
        self.assertIn("AAPL", ew_pos)
        # In inv_vol, AAPL (vol=1.0) should hold larger weight than AVGO (vol=2.0)
        self.assertGreater(iv_pos["AAPL"]["actual_weight_pct"], iv_pos["AVGO"]["actual_weight_pct"])

    def test_deliver_alerts_only_on_meaningful_events_and_deduplicates(self):
        market = _make_market()
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        mm.init(conn)
        market["confirmed"] = "2026-11-30"
        mm.sync(conn, market, mm.DEFAULT_CONFIG, now=dt.datetime(2026, 11, 30, 17, 0, tzinfo=mm.NY), get_actions=lambda *a: {})
        market["confirmed"] = "2026-12-01"
        mm.sync(conn, market, mm.DEFAULT_CONFIG, now=dt.datetime(2026, 12, 1, 17, 0, tzinfo=mm.NY), get_actions=lambda *a: {})
        market["confirmed"] = "2026-12-02"
        now = dt.datetime(2026, 12, 2, 17, 0, tzinfo=mm.NY)
        mm.sync(conn, market, mm.DEFAULT_CONFIG, now=now, get_actions=lambda *a: {})

        sent_msgs = []

        def fake_send(title, lines):
            sent_msgs.append((title, lines))
            return "sent"

        count1 = mm.deliver(conn, now, fake_send, only_recent=False)
        self.assertEqual(count1, 2)  # 2026-12-01 monthly open fills + 2026-12-02 NVDA EMA20 exit fill
        count2 = mm.deliver(conn, now, fake_send, only_recent=False)
        self.assertEqual(count2, 0)  # Deduplicated!

    def test_config_validation_and_db_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            db1 = sqlite3.connect(Path(tmp) / "monthly_momentum.db")
            db1.row_factory = sqlite3.Row
            mm.init(db1)
            cfg = mm.save_config(db1, {"capital_usd": 25000, "core_pct": 50, "satellite_slots": 4})
            self.assertEqual(cfg["core_pct"], 50)
            self.assertEqual(mm.load_config(db1)["satellite_slots"], 4)
            with self.assertRaises(ValueError):
                mm.save_config(db1, {"core_pct": 95})
            db1.close()

    def test_manual_ledger_crud_for_universe_symbols(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "monthly_momentum.db"

            def open_db():
                c = sqlite3.connect(db_path, timeout=15)
                c.row_factory = sqlite3.Row
                mm.init(c)
                return c

            with open_db() as c:
                mm.init(c)

            ledger = sched.save_double7_manual_holdings(
                {"voo": {"cost_price": 500.0, "quantity": 8.0}},
                db=open_db,
                tickers=mm.ALL_MANUAL_SYMBOLS,
            )
            self.assertIn("VOO", ledger["holdings"])

            ledger = sched.record_double7_manual_trade(
                {
                    "ticker": "nvda",
                    "side": "buy",
                    "traded_at": "2026-12-01T14:35:00+00:00",
                    "price": "100.0",
                    "quantity": "10",
                },
                db=open_db,
                tickers=mm.ALL_MANUAL_SYMBOLS,
            )
            self.assertEqual(ledger["holdings"]["NVDA"]["quantity"], "10")
            trade_id = ledger["trades"][0]["id"]

            ledger = sched.update_double7_manual_trade(
                str(trade_id),
                {
                    "ticker": "NVDA",
                    "side": "buy",
                    "traded_at": "2026-12-01T14:35:00+00:00",
                    "price": "105.0",
                    "quantity": "12",
                },
                db=open_db,
                tickers=mm.ALL_MANUAL_SYMBOLS,
            )
            self.assertEqual(ledger["holdings"]["NVDA"]["quantity"], "12")

            ledger = sched.delete_double7_manual_trade(str(trade_id), db=open_db)
            self.assertNotIn("NVDA", ledger["holdings"])
            self.assertIn("VOO", ledger["holdings"])

    def test_http_endpoints_and_dashboard_html(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            with patch.multiple(sched, DATA_DIR=tmp_path, APP_CONFIG_PATH=tmp_path / "config.json"):
                sched.init_ops_tables()
                get_h = Mock(path="/api/monthly-momentum")
                sched.HealthHandler.do_GET(get_h)
                code, payload = get_h._send_json.call_args.args
                self.assertEqual(code, 200)
                self.assertEqual(payload["config"]["core_pct"], 40)
                self.assertIn("monthly_ew", payload["models"])
                self.assertIn("monthly_invvol", payload["models"])
                self.assertEqual(payload["replay"], {})
                research = tmp_path / "research"
                research.mkdir()
                (research / "monthly_momentum_replay.json").write_text('{"ratio_sweep":[]}', encoding="utf-8")
                sched.HealthHandler.do_GET(get_h)
                self.assertEqual(get_h._send_json.call_args.args[1]["replay"], {"ratio_sweep": []})

                post_h = Mock(path="/api/monthly-momentum/config")
                post_h._read_json_body.return_value = {"core_pct": 50, "satellite_slots": 4}
                sched.HealthHandler.do_POST(post_h)
                pcode, pbody = post_h._send_json.call_args.args
                self.assertEqual(pcode, 200)
                self.assertEqual(pbody["config"]["core_pct"], 50)
                self.assertIn('id="tab-monthly_mom"', sched.DASHBOARD_HTML)
                self.assertIn('class="strategy-guide" id="rule-monthly-mom"', sched.DASHBOARD_HTML)


if __name__ == "__main__":
    unittest.main()
