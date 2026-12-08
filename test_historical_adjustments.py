import tempfile
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import backtest_and_tune
import data_providers
import ndx100_backtest
from swing_strategy import fetch_daily_1y


class HistoricalAdjustmentsTest(unittest.TestCase):
    def chart(self, adjusted):
        ts = int(datetime(2026, 11, 4, 1, tzinfo=timezone.utc).timestamp())
        quote = dict(open=[98, 98], high=[102, 102], low=[97, 97], close=[100, 100], volume=[32, 48])
        indicators = {"quote": [quote], "adjclose": [{"adjclose": adjusted}]}
        return {"chart": {"result": [{"timestamp": [ts, ts+86400], "indicators": indicators}]}}

    def test_yahoo_fallback_adjusts_ohlc_once_and_keeps_volume(self):
        with patch.object(data_providers, "_http_get_json", return_value=self.chart([90, 100])):
            adjusted, source = fetch_daily_1y("TEST", {}, adjustment="all")
            split, default_source = fetch_daily_1y("TEST", {})
        self.assertEqual((source, default_source), ("yahoo:adjclose", "yahoo"))
        for key in ("open", "high", "low", "close"):
            self.assertAlmostEqual(adjusted[0][key], 0.9 * split[0][key])
        self.assertEqual(adjusted[1], split[1])
        self.assertEqual((adjusted[0]["date"], adjusted[0]["volume"]), ("2026-11-03", 32))

    def test_missing_adjustment_is_reported(self):
        for adjusted in ([], [90], [None, 100], [0, 100], [float("nan"), 100]):
            with self.subTest(adjusted=adjusted), patch.object(data_providers, "_http_get_json", return_value=self.chart(adjusted)):
                with self.assertRaisesRegex(ValueError, "adjusted close"):
                    fetch_daily_1y("TEST", {}, adjustment="all")

    def test_batch_requests_adjustment_and_uses_exchange_date(self):
        row = dict(t="2026-11-04T01:00:00Z", o=98, h=102, l=97, c=100, v=32)
        with patch.object(ndx100_backtest, "_alpaca_headers", return_value={"x": "test"}), \
             patch.object(ndx100_backtest, "_http_get_json", return_value={"bars": {"TEST": [row]}}) as fetch:
            result = ndx100_backtest.fetch_batch_daily_1y(["TEST"], {}, adjustment="all")
        self.assertEqual(parse_qs(urlsplit(fetch.call_args.args[0]).query)["adjustment"], ["all"])
        self.assertEqual(result["TEST"][0]["date"], "2026-11-03")

    def test_empty_universe_preserves_previous_report(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            report = directory / "backtest_report.json"
            report.write_text("previous")
            watch = directory / "watch.json"
            watch.write_text('{"core_etfs":["TEST"]}')
            with patch.object(backtest_and_tune, "DATA_DIR", directory), \
                 patch.object(backtest_and_tune, "WATCHLIST_PATH", watch), \
                 patch.object(backtest_and_tune, "load_env", return_value={}), \
                 patch.object(backtest_and_tune, "fetch_daily_1y", return_value=([], "yahoo:adjclose")):
                self.assertEqual(backtest_and_tune.main(), 1)
            self.assertEqual(report.read_text(), "previous")
