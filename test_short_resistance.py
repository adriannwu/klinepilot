import datetime as dt
import gzip
import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import container_scheduler as app
import fetch_kline_signals as signals
import paper_review as paper


class ShortResistanceTests(unittest.TestCase):
    def dashboard_payload(self, directory, gate, **config):
        risk = {"short_resistance_gate": {"enabled": True, "max_position_scale": 4}, **config}
        levels = {"QQQ": {"date": "2026-12-04", "close": 99, "ema50": 100}, "AAPL": {"close": 101}}
        row = dict(ticker="AAPL", setup_type=paper.SETUPS[3], grade="B", bias="空", status="待触发",
                   plan_date="2026-12-07", entry_zone="100-102", stop_loss=102, target_1=99, rr_ratio=None)
        for name, value in (
            ("latest_signals.json", {"signals": [row], **({"short_resistance_gate": gate} if gate else {})}),
            ("latest_ndx100_picks.json", {"as_of_date": "2026-12-04", "qqq": {"sma200": 98}}),
            ("watchlist.json", {"risk_config": risk}),
        ):
            (directory / name).write_text(json.dumps(value))
        now = dt.datetime(2026, 12, 7, 9, tzinfo=app.NY)
        with (patch.object(app, "DATA_DIR", directory),
              patch.object(app, "WATCHLIST_PATH", directory / "watchlist.json"),
              patch.object(app.dt, "datetime", wraps=dt.datetime) as clock,
              patch.object(app, "_load_latest_kline_levels", return_value=levels),
              patch.object(app, "_double7_today_summary", return_value={}),
              patch.object(app, "_annotate_today_actions", return_value={}),
              patch.object(app, "_portfolio_payload", return_value={})):
            clock.now.return_value = now
            return app.HealthHandler._build_dashboard_payload(Mock())

    def test_dashboard_missing_gate_falls_back_to_local_quotes(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            with closing(sqlite3.connect(directory / "market_review.db")) as conn:
                signals.init_db(conn)
                for ticker, quote in (("^VIX", 21), ("^TNX", 4.8)):
                    data = {"chart": {"result": [{"indicators": {"quote": [{"close": [quote]}]}}]}}
                    signals.archiver(conn, ticker, "1d", "5d")("yahoo")(json.dumps(data).encode())
            data = self.dashboard_payload(directory, None)
        gate = data["intraday"]["short_resistance_gate"]
        self.assertEqual((gate["qqq_close"], gate["ema50"], gate["sma200"], gate["vix"], gate["us10y_pct"]),
                         (99, 100, 98, 21, 4.8))
        self.assertEqual((gate["active"], gate["data_status"], gate["as_of"]), (False, "fallback", "2026-12-04"))
        self.assertTrue(gate["checks"]["trend_weak"]["ok"])
        self.assertEqual(data["intraday"]["signals"][0]["grade"], "C")
        self.assertEqual(data["short_resistance_paper"]["summary"]["total"], 0)

    def test_dashboard_revalidates_gate_and_caps_sizing(self):
        snapshot = dict(active=True, qqq_close=99, ema50=100, sma200=98, vix=20, us10y_pct=4,
                        plan_date="2026-12-07", as_of="2026-12-04", eligible_tickers=["AAPL"])
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            for config, shares in (({}, 247), ({"risk_per_trade": .002}, 50)):
                with self.subTest(config=config):
                    payload = self.dashboard_payload(directory, snapshot, **config)["intraday"]
                    self.assertTrue(payload["short_resistance_gate"]["active"])
                    self.assertEqual(payload["short_resistance_gate"]["force_close_window_et"], "15:50–15:55")
                    row = payload["signals"][0]
                    self.assertEqual((row["grade"], row["current_price"], row["in_zone"],
                                      row["dist_to_entry_pct"], row["rr_ratio"]), ("B", 101, True, 0, 2))
                    size = row["sizing"]
                    self.assertEqual(size["suggested_shares"], shares)
                    self.assertLessEqual(size["notional_usd"], 25000)
                    self.assertLessEqual(size["max_loss_usd"], size["max_risk_usd"])
                    caps = size["inverse_etf_cash_cap_usd"]
                    self.assertEqual(caps, {"-1": size["notional_usd"], "-2": size["notional_usd"] / 2})
                    self.assertLessEqual(caps["-2"], 12500)
            for overrides, status in (
                ({"as_of": "2026-12-03"}, "stale"),
                ({"plan_date": "2026-12-04"}, "stale"),
                ({"vix": None, "us10y_pct": 5}, "fallback"),
                ({"vix": 19}, "live"),
                ({"qqq_close": 101}, "live"),
            ):
                with self.subTest(overrides=overrides):
                    payload = self.dashboard_payload(directory, {**snapshot, **overrides})["intraday"]
                    gate = payload["short_resistance_gate"]
                    self.assertEqual((gate["active"], gate["data_status"]), (False, status))
                    self.assertEqual((payload["signals"][0]["grade"], payload["signals"][0]["bias"]), ("C", "观望"))
            disabled = self.dashboard_payload(directory, snapshot, disabled_setups=[paper.SETUPS[3]])
            self.assertFalse(disabled["intraday"]["short_resistance_gate"]["checks"]["config_enabled"])

    def test_dashboard_aggregates_frozen_and_settled_short_records(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            with closing(sqlite3.connect(directory / "market_review.db")) as conn:
                paper.init(conn)
                short = paper.SETUPS[3]
                conn.execute("INSERT INTO paper_round VALUES (?,1,1,2,'now','{}')", (short,))
                terms = json.dumps({"entry_low": 100, "entry_high": 102})
                for i, (setup, outcome) in enumerate((
                    (short, {"state": "filled", "1": {"net_r": -1}, "2": {"net_r": 2, "reason": "目标"}}),
                    (short, {"state": "filled", "2": {"net_r": -1}}),
                    (short, {"state": "no_trigger"}),
                    (short, None),
                    (paper.SETUPS[1], {"state": "filled", "2": {"net_r": 10}}),
                ), 1):
                    conn.execute("INSERT INTO paper_opportunity VALUES (?,?,?,2,2,?,'now',?)",
                                 (f"2026-12-0{i}", "AAPL", setup, terms, json.dumps(outcome) if outcome else None))
                conn.commit()
            paper_data = self.dashboard_payload(directory, None)["short_resistance_paper"]
        self.assertEqual(paper_data["summary"], dict(total=4, settled=3, pending=1, wins=1, losses=1,
                                                     win_rate_pct=50, total_r=1, current_round=2, live_target=2))
        recent = paper_data["recent_trades"]
        self.assertEqual([row["result"] for row in recent], ["pending", "no_trigger", "filled", "filled"])
        self.assertEqual((recent[-1]["pnl_r"], recent[-1]["entry_zone"], recent[-1]["exit_reason"]),
                         (2, "100.00-102.00", "目标"))

    def test_gate_boundaries_and_signal_upgrade(self):
        cfg = json.loads(signals.WATCHLIST_PATH.read_text())["risk_config"]
        for close, vix, yield_pct, expected in (
            (99, 21.0, 4.2, True),
            (99, 18.0, 5.05, True),
            (101, 22.0, 5.05, False),
            (99, 17.5, 4.2, False),
            (99, 20.0, None, True),
            (99, None, 5.0, True),
            (100, 22.0, 5.05, False),
            (99, None, None, False),
        ):
            with self.subTest(close=close, vix=vix, yield_pct=yield_pct):
                qqq = [{"date": "2026-12-04", "close": value} for value in [100] * 199 + [close]]
                gate = signals.short_resistance_gate(cfg["short_resistance_gate"], qqq, vix, yield_pct)
                self.assertEqual(gate["active"], expected)
                bars = [dict(date="2026-12-04", open=100, close=100, high=105, low=95, volume=100)] * 25
                with patch.object(signals, "calc_rsi", return_value=50):
                    _, plan = signals.analyze_ticker("AAPL", bars, [], cfg, short_gate_active=gate["active"],
                                                    gate_reason=gate["reason"])
                self.assertEqual(plan["setup_type"], "阻力受阻空")
                self.assertEqual((plan["bias"], plan["grade"], plan["status"]),
                                 ("空", "B", "待触发") if expected else ("观望", "C", "观察"))
                if expected:
                    self.assertIn("仓位≤0.25x|T+0不隔夜", plan["trigger_rule"])
                    self.assertEqual(plan["stop_loss"], 110)
                    self.assertLess(plan["target_2"], plan["target_1"])

    def test_dashboard_serves_independent_tab(self):
        handler = Mock(path="/")
        app.HealthHandler.do_GET(handler)
        status, html = handler._send_html.call_args.args
        self.assertEqual(status, 200)
        for fragment in ('data-tab="short_resistance"', 'id="tab-short_resistance"',
                         'id="shortGateState"', 'id="shortResistanceBody"',
                         '仓位 ≤0.25x', 'T+0 尾盘强平', '本地纸面模拟跟踪',
                         '-1x 反向 ETF（≤0.25x）', '-2x 反向 ETF（≤0.125x）'):
            self.assertIn(fragment, html)

    def test_short_r_and_risk_cap(self):
        terms = dict(capital=10000, short_position_scale=.25, stop=102, per_order=1,
                     slippage_bps=2, sell_fee_bps=1)
        stop = paper.exit_fill([dict(open=100, high=102, low=99, close=102)], 100, 102, 97, True, terms)
        t1 = paper.exit_fill([dict(open=100, high=101, low=97, close=97)], 100, 102, 97, True, terms)
        t2 = paper.exit_fill([dict(open=100, high=101, low=95, close=95)], 100, 102, 95, True, terms)
        trailing = paper.exit_fill([dict(open=100, high=101, low=97, close=98),
                                    dict(open=99, high=100, low=98, close=100)],
                                   100, 102, 95, True, terms, partial_target=97)
        forced = paper.exit_fill([dict(open=100, high=101, low=98, close=99)], 100, 102, 95,
                                 True, terms, force_price=99)
        self.assertEqual(stop["shares"], 12)
        self.assertEqual(paper.position_size(100, True, dict(terms, stop=100.01, short_position_scale=1)), 25)
        self.assertEqual([x["gross_r"] for x in (stop, t1, t2, trailing, forced)], [-1, 1.5, 2.5, .75, .5])
        self.assertEqual((trailing["exit"], forced["reason"]), (100, "尾盘强平"))
        self.assertLess(t1["net_r"], t1["gross_r"])

    def test_early_close_window_uses_exchange_calendar(self):
        now = dt.datetime(2026, 11, 27, 9, tzinfo=app.NY)
        gate = app._short_gate(None, {}, {}, {}, now, None)
        self.assertEqual((gate["candidate_day"], gate["force_close_window_et"]), ("2026-11-27", "12:50–12:55"))
        self.assertEqual(len(gate["inverse_etf_map"]), 13)

    def test_inverse_etf_mapping_attached_to_candidates(self):
        gate = app._short_gate(None, {}, {}, {}, dt.datetime(2026, 11, 27, 9, tzinfo=app.NY), None)
        row = {"ticker": "AAPL", "entry_zone": "348.61-350.13", "stop_loss": 353.92, "target_1": 343.72}
        app._short_candidate(row, {"AAPL": {"close": 346.85}}, {}, gate)
        self.assertEqual(row["inverse_etf"]["ticker"], "AAPD")
        self.assertEqual(row["inverse_etf"]["leverage"], -1)
        self.assertFalse(row["inverse_etf"]["proxy"])
        proxy_row = {"ticker": "SPCX", "entry_zone": "100.00-101.00", "stop_loss": 103.00, "target_1": 96.00}
        app._short_candidate(proxy_row, {}, {}, gate)
        self.assertEqual(proxy_row["inverse_etf"]["ticker"], "PSQ")
        self.assertTrue(proxy_row["inverse_etf"]["proxy"])
        self.assertEqual(proxy_row["inverse_etf_options"][1]["ticker"], "SNK")

    def test_all_core12_inverse_etf_options_and_legacy_primary(self):
        expected = {
            "VOO": ("SH", "SDS"), "SPY": ("SH", "SDS"), "QQQ": ("PSQ", "QID"),
            "AAPL": ("AAPD",), "MSFT": ("MSFD",),
            "NVDA": ("NVDD", "NVD", "NVDQ"), "GOOGL": ("GGLS",),
            "AMZN": ("AMZD",), "META": ("METD",),
            "TSLA": ("TSLS", "TSDD", "TSLQ", "TSLZ"), "AVGO": ("AVS",),
            "SPCX": ("PSQ", "SNK"), "ANT": ("PSQ", "ANS"),
        }
        watchlist = json.loads(signals.WATCHLIST_PATH.read_text())
        self.assertEqual(set(expected), set(watchlist["core_etfs"] + watchlist["nasdaq_top10"]) | {"VOO"})
        gate = app._short_gate(None, {}, {}, {}, dt.datetime(2026, 12, 7, 9, tzinfo=app.NY), None)
        mapping = {item["underlying"]: item for item in gate["inverse_etf_map"]}
        self.assertEqual(set(mapping), set(expected))
        for ticker, symbols in expected.items():
            with self.subTest(ticker=ticker):
                row = {"ticker": ticker}
                app._short_candidate(row, {}, {}, gate)
                options = row["inverse_etf_options"]
                self.assertEqual(tuple(option["ticker"] for option in options), symbols)
                self.assertEqual([option["leverage"] for option in options], [-1] + [-2] * (len(symbols) - 1))
                self.assertEqual(mapping[ticker]["inverse_etf_options"], options)
                self.assertEqual(mapping[ticker]["ticker"], symbols[0])
                self.assertEqual(row["inverse_etf"], options[0])
                self.assertEqual([option["proxy"] for option in options],
                                 [ticker in {"SPCX", "ANT"}] + [False] * (len(symbols) - 1))

    def test_inverse_etf_odd_cent_rounds_down_to_respect_exposure(self):
        row = {"ticker": "SPY", "entry_zone": "100.03-100.03", "stop_loss": 101.03}
        app._short_candidate(row, {}, {"equity": 400.12, "risk_per_trade": .1}, {"active": False})
        size = row["sizing"]
        self.assertEqual(size["suggested_shares"], 1)
        self.assertEqual(size["inverse_etf_cash_cap_usd"], {"-1": 100.03, "-2": 50.01})
        self.assertLessEqual(size["inverse_etf_cash_cap_usd"]["-2"] * 2, size["notional_usd"])
        self.assertEqual(size["max_loss_usd"], 1)
