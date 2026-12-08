"""Check that selection provenance stays with each signal across exports and pipelines."""

import datetime as dt
import json
import os
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import container_scheduler as scheduler
import fetch_kline_signals as intraday
import ndx100_scanner as ndx
import swing_strategy as swing

BARS = [
    {"date": (dt.date(2026, 1, 1) + dt.timedelta(days=i)).isoformat(),
     "open": 100+i, "high": 102+i, "low": 99+i, "close": 101+i, "volume": 1000}
    for i in range(55)
]


class SignalTriggerTests(unittest.TestCase):
    def test_scheduler_propagates_startup_and_manual(self):
        with patch.object(scheduler, "record_job_log"), patch.object(scheduler, "notify_momentum", return_value=True), \
             patch.object(scheduler.subprocess, "run", return_value=Mock(returncode=0)) as run:
            self.assertTrue(scheduler.run_daily_pipeline("startup"))
            self.assertEqual([c.kwargs["env"]["ORBIT_SIGNAL_TRIGGER"] for c in run.call_args_list], ["startup"] * 3)
            self.assertTrue(scheduler.run_ndx100_scan())
            self.assertEqual(run.call_args.kwargs["env"]["ORBIT_SIGNAL_TRIGGER"], "manual")

    def test_intraday_export_preserves_mixed_sources(self):
        with TemporaryDirectory() as directory, sqlite3.connect(":memory:") as conn:
            intraday.init_db(conn)
            with patch.dict(os.environ, {"ORBIT_SIGNAL_TRIGGER": "schedule"}):
                first, automatic = intraday.analyze_ticker("SPY", BARS, [], {})
            with patch.dict(os.environ, {"ORBIT_SIGNAL_TRIGGER": "manual"}):
                second, manual = intraday.analyze_ticker("QQQ", BARS, [], {})
            intraday.save_rows(conn, [first, second], [automatic, manual])
            with patch.object(intraday, "DATA_DIR", Path(directory)):
                intraday.export_csv_and_json(conn)
                signals = json.loads((Path(directory) / "latest_signals.json").read_text())["signals"]
            self.assertEqual({s["ticker"]: s["trigger_source"] for s in signals}, {"SPY": "schedule", "QQQ": "manual"})
            self.assertTrue(all(s["updated_at"].endswith("+00:00") for s in signals))

    def test_swing_provenance_persists_to_sqlite_and_json(self):
        with TemporaryDirectory() as directory:
            base = Path(directory)
            (base / "watchlist.json").write_text('{"core_etfs":["SPY"]}')
            with patch.multiple(swing, DATA_DIR=base, WATCHLIST_PATH=base/"watchlist.json", DB_PATH=base/"market_review.db"), \
                 patch.object(swing, "fetch_daily_1y", return_value=(BARS, "fixture")), \
                 patch.dict(os.environ, {"ORBIT_SIGNAL_TRIGGER": "schedule"}):
                self.assertEqual(swing.main(), 0)
            row = json.loads((base / "latest_swing_signals.json").read_text())["signals"][0]
            with sqlite3.connect(base/"market_review.db") as conn:
                saved = conn.execute("SELECT updated_at,trigger_source FROM daily_swing_signals").fetchone()
            self.assertEqual(saved, (row["updated_at"], "schedule"))
            self.assertTrue(row["updated_at"].endswith("+00:00"))

    def test_ndx_row_uses_scan_time_and_origin(self):
        day = "2026-11-27"
        indicator = {"bar": {"close":120,"volume":2e6,"vwap":119},"ema20":115,"ema50":110,"sma200":100,
                     "atr14":2,"rsi14":60,"avg_dv20":2e8,"vol_ratio":1.5,"chg_1d":1,"chg_20d":2,"chg_60d":3,
                     "high_20d_prev":118,"low_10d_prev":109}
        with patch.object(ndx, "NDX100_TICKERS", ["TEST"]), patch.object(ndx, "fetch_batch_daily_1y", return_value={}), \
             patch.object(ndx, "build_rich_indicators", return_value={day:indicator}), \
             patch.dict(os.environ, {"ORBIT_SIGNAL_TRIGGER": "schedule"}):
            result = ndx.scan_ndx100({})
        self.assertEqual(result["picks"][0]["trigger_source"], "schedule")
        self.assertEqual(result["picks"][0]["selected_at"], result["generated_at"])
        self.assertEqual(result["picks"][0]["resonance_count"], 2)

    def test_momentum_plan_uses_confirmed_close_and_market_gate(self):
        friday, monday = "2026-11-27", "2026-11-30"
        closed = {"bar": {"close":120,"volume":2e6,"vwap":119},"ema20":115,"ema50":110,"sma200":100,
                  "atr14":2,"rsi14":60,"avg_dv20":2e8,"vol_ratio":1.5,"chg_1d":1,"chg_20d":2,"chg_60d":3,
                  "high_20d_prev":118,"low_10d_prev":109}
        partial = {**closed, "rsi14":80}
        for ema50, allowed in ((110, True), (121, False)):
            q = {friday: {**closed, "ema50":ema50}, monday:partial}
            x = {friday: closed, monday:partial}
            with patch.object(ndx, "UNIVERSE_TICKERS", ["XYZ"]), patch.object(ndx, "last_close",
                    return_value=dt.date.fromisoformat(friday)), patch.object(ndx, "fetch_batch_daily_1y",
                    return_value={"VOO": [{"date":friday, "close":500}, {"date":monday, "close":505}]}
                    ) as download, patch.object(ndx, "build_rich_indicators", side_effect=[q, x]):
                result = ndx.scan_ndx100({})
            self.assertIn("VOO", download.call_args.args[0])
            self.assertEqual(result["core_quote"], {"ticker":"VOO","date":monday,"close":505,"change_pct":1.0})
            self.assertEqual(result["as_of_date"], monday)
            self.assertEqual(result["by_strategy"]["RS-Momentum"], [])
            plan = result["momentum_plan"]
            self.assertEqual(plan["day"], friday)
            self.assertEqual(plan["marks"]["XYZ"], [120, 115])
            self.assertEqual([r["ticker"] for r in plan["candidates"]], ["XYZ"] if allowed else [])

    def test_portfolio_plan_uses_confirmed_session_full_ranking_and_raw_opens(self):
        friday, monday = "2026-11-27", "2026-11-30"
        stocks = list("ABCDEFGH")
        raw = {s:[{"date":d, "open":110, "low":99, "high":122, "close":120, "volume":2000000}
                  for d in (friday,monday)] for s in ["QQQ","VOO","SHY",*stocks]}
        st = {"bar":dict(raw["A"][0],vwap=119),"ema20":115,"ema50":110,"sma200":100,
              "atr14":2,"rsi14":60,"avg_dv20":2e8,"vol_ratio":1.5,"chg_1d":1,"chg_20d":2,
              "chg_60d":3,"high_20d_prev":118,"low_10d_prev":109}
        with patch.object(ndx,"UNIVERSE_TICKERS",stocks), patch.object(ndx,"last_close",
                    return_value=dt.date.fromisoformat(friday)), patch.object(ndx,"fetch_batch_daily_1y",
                    return_value=raw) as fetch, patch.object(ndx,"build_rich_indicators",
                    return_value={friday:st,monday:{**st,"rsi14":90}}):
            result = ndx.scan_ndx100({},portfolio=True)
        self.assertEqual(fetch.call_args.kwargs["adjustment"], "raw")
        market = result["_portfolio_market"]
        self.assertEqual(set(market["signals"]),{friday})
        self.assertEqual([r["ticker"] for r in market["signals"][friday]["ranking"]],stocks)
        self.assertEqual(market["bars"][monday]["A"]["open"],110)
        self.assertEqual(result["by_strategy"]["RS-Momentum"],[])

    def test_portfolio_sizes_voo_and_prices_legacy_spy_separately(self):
        config = {**scheduler.DEFAULT_PORTFOLIO_CONFIG, "holdings": {"SPY": 3}}
        quotes = {"SPY": {"date": "2026-11-25", "close": 600}}
        with TemporaryDirectory() as directory, patch.object(scheduler, "DATA_DIR", Path(directory)), \
                patch.object(scheduler, "_load_portfolio_config", return_value=config):
            research = Path(directory) / "research"
            research.mkdir()
            (research / "portfolio_replay_voo.json").write_text('{"base":"VOO"}', encoding="utf-8")
            waiting = scheduler._build_core_satellite_portfolio(quotes, {})
            self.assertEqual(waiting["allocations"][0]["action_type"], "wait")
            self.assertIsNone(waiting["allocations"][0]["price"])
            self.assertEqual(waiting["allocations"][-1]["action_type"], "wait")
            scan = {"core_quote": {"ticker": "VOO", "date": "2026-11-25", "close": 500}}
            result = scheduler._build_core_satellite_portfolio(quotes, scan)
        items = {r["ticker"]:r for r in result["allocations"]}
        self.assertEqual((items["VOO"]["target_shares"], items["VOO"]["current_shares"]), (12, 0))
        self.assertEqual((items["SPY"]["delta_shares"], items["SPY"]["delta_usd"]), (-3, -1800))
        self.assertEqual(result["backtest_5y"]["base"], "VOO")

    def test_portfolio_default_upgrade_preserves_holdings_and_explicit_capital(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "core_satellite_portfolio.json"
            with patch.multiple(scheduler, DATA_DIR=root, PORTFOLIO_CONFIG_PATH=path):
                self.assertEqual(scheduler._load_portfolio_config()["capital_usd"], 10_000)
                path.write_text(json.dumps({"capital_usd": 20_000, "holdings": {"VOO": 8}}))
                scheduler._upgrade_portfolio_capital()
                self.assertEqual(json.loads(path.read_text())["capital_usd"], 10_000)
                portfolio = scheduler._build_core_satellite_portfolio({}, {})
                self.assertEqual(portfolio["config"]["holdings"], {"VOO": 8})
                budgets = portfolio["budgets"]
                self.assertEqual([budgets[k] for k in ("capital_usd", "core_usd", "satellite_usd", "slot_usd")],
                                 [10_000, 6_000, 4_000, 800])
                path.write_text(json.dumps({"capital_usd": 15_000}))
                scheduler._upgrade_portfolio_capital()
                self.assertEqual(scheduler._load_portfolio_config()["capital_usd"], 15_000)
                scheduler._save_portfolio_config({"capital_usd": 20_000})
                scheduler._upgrade_portfolio_capital()
                self.assertEqual(scheduler._load_portfolio_config()["capital_usd"], 20_000)

    def test_combined_pick_keeps_both_origins(self):
        common = {"ticker":"SPY","stop_loss":90,"target_1":120,"target_2":125}
        plan = {**common,"setup_type":"关键位回踩","bias":"多","grade":"A","rr_ratio":2,
                "entry_zone":"99-101","trigger_rule":"fixture","updated_at":"2026-11-27T10:01:00+00:00",
                "trigger_source":"manual"}
        wave = {**common,"action_signal":"突破买入","buy_zone":"99-101","trailing_exit_rule":"fixture",
                "updated_at":"2026-11-27T09:55:00+00:00","trigger_source":"schedule"}
        result = scheduler._build_buy_picks({}, {"signals":[plan]}, {"signals":[wave]}, {})
        sources = result["picks"][0]["selection_sources"]
        self.assertEqual([(r["strategy"],r["trigger_source"],r["selected_at"]) for r in sources],
                         [("日内","manual",plan["updated_at"]),("波段","schedule",wave["updated_at"])])
