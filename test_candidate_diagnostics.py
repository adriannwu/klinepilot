import io
import json
import unittest
import zipfile
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import candidate_books as cb
import candidate_diagnostics as diagnostics
import candidate_sources as sources
import candidate_trials as trials
from exchange_calendar import NY


class DiagnosticsTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.conn = cb.connect(self.directory)
        self.addCleanup(self.conn.close)
        cb.initialize(self.conn)
        self.days = ["2026-11-30", "2026-12-01", "2026-12-02"]
        self.market = {"confirmed": self.days[-1], "bars": {}, "signals": {}, "research_returns": {}}
        for i, day in enumerate(self.days):
            self.market["bars"][day] = {
                s: {"open": px, "low": px, "close": px}
                for s, px in (("VOO", 100 + i), ("XLK", 100 + i * 10), ("QLD", 100 + i * 20), ("SHY", 90))
            }
            self.market["signals"][day] = {
                "day": day,
                "gate": True,
                "core_close": 100,
                "below_ema": [],
                "below_low10": [],
                "universe": ["AAPL"],
                "ranking": [],
                "donchian_ranking": [],
            }
            self.market["research_returns"][day] = {"AAPL": 0.1, "DUK": 0.03, "VOO": 0.01}
        diagnostics.archive(self.conn, self.market)

    def fill_base(self):
        for i, day in enumerate(self.days):
            close = datetime.fromisoformat(day + "T18:00").replace(tzinfo=NY)
            cb.advance(
                self.conn,
                "balanced",
                dict(self.market, confirmed=day),
                lambda *_: "XLK",
                lambda *_: {},
                close,
            )

    def test_overlapping_holdings_partial_coverage_and_leverage(self):
        books = {
            "one": {"cash": 0, "positions": {"GOOG": {"qty": 1, "mark": 20}, "VOO": {"qty": 1, "mark": 50}}},
            "two": {"cash": 0, "positions": {"QLD": {"qty": 1, "mark": 30}}},
        }
        info = {
            "funds": {
                "VOO": {"members": {"GOOGL": 0.1}, "sectors": {"technology": 0.5}},
                "QQQM": {"members": {"GOOG": 0.2}, "sectors": {"technology": 0.7}},
            },
            "sectors": {"GOOG": "technology"},
        }
        result = diagnostics.exposure(books, 10000, info)
        self.assertAlmostEqual(result["companies"][0]["weight"], 37)
        self.assertAlmostEqual(result["companies"][0]["active"], 27)
        self.assertAlmostEqual(result["unresolved"], 93)
        self.assertAlmostEqual(result["proxy"], 60)
        self.assertEqual(diagnostics.exposure(books, 10000, {})["companies"][0]["active"], None)

    def test_replay_deadline_restart_missing_prices_and_month(self):
        self.fill_base()
        with self.conn:
            for day, stamp, arm in [
                (self.days[0], "2026-12-01T09:29:00-05:00", "macro"),
                (self.days[0], "2026-12-01T09:30:00-05:00", "ai"),
            ]:
                self.conn.execute(
                    "INSERT INTO research_calls VALUES(?,?,?,?)", (day, arm, stamp, '{"mode":"defend"}')
                )
            bars = self.market["bars"][self.days[-1]].copy()
            del bars["VOO"]
            self.conn.execute(
                "UPDATE research_market SET bars=? WHERE day=?", (json.dumps(bars), self.days[-1])
            )
        for arm in ("macro", "ai", "voo"):
            trials.settle(self.conn, "balanced", arm, lambda *_: {})
        self.assertEqual(
            self.conn.execute("SELECT max(day) FROM research_books WHERE arm='voo'").fetchone()[0],
            self.days[1],
        )
        diagnostics.archive(self.conn, self.market)
        for arm in ("voo", "macro", "ai"):
            for _ in range(2):
                trials.settle(self.conn, "balanced", arm, lambda *_: {})
        self.assertEqual(self.conn.execute("SELECT count(*) FROM research_books").fetchone()[0], 6)
        ai = dict(self.conn.execute("SELECT day,equity FROM research_books WHERE arm='ai'"))
        base = dict(self.conn.execute("SELECT day,equity FROM candidate_days WHERE portfolio='balanced'"))
        self.assertTrue(all(ai[d] == base[d] for d in ai))
        result = diagnostics.comparisons(self.conn, "balanced", self.days[-1])
        self.assertEqual(
            [(r["arm"], r["days"], r["calls"], r["changed"]) for r in result], [("macro", 2, 1, 1)]
        )
        self.assertNotEqual(result[0]["shadow"]["net"], result[0]["base"]["net"])
        diagnostics.save_months(self.conn, "balanced")
        month = json.loads(self.conn.execute("SELECT summary FROM research_months").fetchone()[0])
        self.assertEqual(month["days"], 2)
        self.assertEqual(month["inside"][0]["ticker"], "AAPL")
        self.assertEqual(month["outside"][0]["ticker"], "DUK")
        self.assertAlmostEqual(month["excess"], month["net"] - month["voo"])
        self.assertGreater(month["fees"], 0)
        risk = diagnostics.risk([100, 90, 100, 80])
        self.assertAlmostEqual(risk["drawdown"], -20)
        self.assertAlmostEqual(risk["net"], -20)
        self.assertEqual((risk["recovery"], risk["underwater"]), (1, 1))

    def test_leverage_mapping_fees_and_dividend_on_equivalent_capital(self):
        for day in self.days:
            self.market["bars"][day]["QQQM"] = self.market["bars"][day]["XLK"]
            close = datetime.fromisoformat(day + "T18:00").replace(tzinfo=NY)
            cb.advance(
                self.conn,
                "leveraged",
                dict(self.market, confirmed=day),
                lambda *_: "QLD",
                lambda *_: {},
                close,
            )
        diagnostics.archive(self.conn, self.market)
        for arm in ("voo", "single"):
            trials.settle(
                self.conn,
                "leveraged",
                arm,
                lambda syms, day: {"VOO": {"dividend": 1}} if day == self.days[-1] else {},
            )
        last = {
            r["arm"]: json.loads(r["sleeve"])
            for r in self.conn.execute("SELECT * FROM research_books WHERE day=?", (self.days[-1],))
        }
        self.assertIn("QQQM", last["single"]["positions"])
        self.assertEqual(last["single"]["capital"], 500000)
        self.assertEqual(last["voo"]["capital"], 1000000)
        self.assertGreater(last["voo"]["dividends"], 0)
        self.assertGreater(last["voo"]["fees"], 0)
        self.assertGreater(diagnostics.attribution(self.conn, "leveraged", "2026-12")["leverage_gap"], 0)

    def test_ai_requires_fundamentals_and_a_valid_mode(self):
        packet = {"rates": {s: {"change_pp": 0} for s in sources.SERIES}, "issuers": {}}
        cfg = {"provider": "test", "model": "local"}
        with patch("ai_connections.complete") as call:
            self.assertIsNone(sources.ai_decision(cfg, packet))
            call.assert_not_called()
            packet["issuers"] = {"MSFT": {"capex_total_usd": 1, "forward_eps_change_pct": 2}}
            call.return_value = '{"mode":"defend","reason":"盈利不确定"}'
            self.assertEqual(sources.ai_decision(cfg, packet)["model"], "local")
            call.return_value = '{"mode":"buy","reason":"x"}'
            with self.assertRaises(ValueError):
                sources.ai_decision(cfg, packet)

    def test_fred_mixed_frequency_export_and_missing_input(self):
        blob = io.BytesIO()
        with zipfile.ZipFile(blob, "w") as bundle:
            for name in sources.SERIES:
                data = ["observation_date," + name] + [f"2026-11-{d:02},{d / 10}" for d in range(1, 29)]
                bundle.writestr(name + ".csv", "\n".join(data))
        with patch("urllib.request.urlopen", return_value=io.BytesIO(blob.getvalue())):
            rates = sources.rates("2026-11-30")
        self.assertEqual(rates["DFII10"]["change_pp"], 2)
        self.assertEqual(sources.macro_decision({"rates": rates})["mode"], "defend")
        del rates["DFF"]
        self.assertIsNone(sources.macro_decision({"rates": rates}))

    def test_no_forecast_after_bell_or_retroactive_observations(self):
        before = datetime(2026, 12, 1, 9, 29, tzinfo=NY)
        late = before.replace(hour=10)
        packet = {
            "funds": {},
            "issuers": {},
            "sectors": {},
            "rates": {s: {"change_pp": 0.5} for s in sources.SERIES},
            "errors": {},
        }
        with patch.object(sources, "collect", return_value=packet) as fetch:
            # The network call completed after the bell.
            trials.observe(self.directory, None, iter([before, late, late]).__next__)
            self.assertEqual(self.conn.execute("SELECT count(*) FROM research_calls").fetchone()[0], 0)
            trials.observe(self.directory, None, lambda: late)
            fetch.assert_called_once()
        self.assertEqual(self.conn.execute("SELECT count(*) FROM research_observations").fetchone()[0], 1)
