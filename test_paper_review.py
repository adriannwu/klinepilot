"""Offline regressions for the prospective K-line paper journal (no network or services)."""

import datetime as dt
import gzip
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import data_providers as providers
import fetch_kline_signals as feed
import paper_review as paper


DAY = dt.date(2026, 11, 24)
SOURCE = "2026-11-23"
NOW = dt.datetime(2026, 11, 23, 18, tzinfo=paper.NY)
PLAN = {"plan_date": DAY.isoformat(), "ticker": "SPY", "setup_type": paper.SETUPS[0],
        "entry_zone": "100-102", "stop_loss": 98, "target_1": 105, "target_2": 108}
TERMS = {"entry_low": 100, "entry_high": 102, "stop": 98, "target1": 105, "target2": 108,
         "volume_ratio": 1.3, "capital": 10000, "per_order": 1, "slippage_bps": 2, "sell_fee_bps": 1}


def session(day=DAY, close_hour=16):
    start = int(dt.datetime.combine(day, dt.time(9, 30), paper.NY).timestamp())
    end = int(dt.datetime.combine(day, dt.time(close_hour), paper.NY).timestamp())
    return [{"ts": ts, "date": day.isoformat(), "session_start": start, "session_end": end,
             "open": 100, "high": 101, "low": 99, "close": 100, "volume": 100}
            for ts in range(start, end, 900)]


class PaperTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        paper.init(self.db)

    def test_freeze_before_open_only_and_keep_original_terms(self):
        opening = dt.datetime.combine(DAY, dt.time(9, 30), paper.NY)
        for invalid in (NOW.replace(hour=15), opening, opening + dt.timedelta(seconds=1)):
            paper.freeze(self.db, PLAN, SOURCE, invalid, 1.3)
        # The network request for a partial daily bar can finish after the close.
        paper.freeze(self.db, dict(PLAN, requested_at=NOW.replace(hour=15, minute=59)), SOURCE, NOW, 1.3)
        self.assertEqual(self.db.execute("SELECT count(*) FROM paper_opportunity").fetchone()[0], 0)
        paper.freeze(self.db, PLAN, SOURCE, NOW, 1.3)
        paper.freeze(self.db, dict(PLAN, target_1=1000), SOURCE, NOW + dt.timedelta(hours=2), 1.3)
        rows = self.db.execute("SELECT terms,frozen_at FROM paper_opportunity").fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(json.loads(rows[0][0])["target1"], 105)
        self.assertEqual(dt.datetime.fromisoformat(rows[0][1]), NOW)

    def test_short_regular_session_and_missing_candle(self):
        day = dt.date(2026, 11, 27)
        bars = session(day, 13)
        after = dict(bars[-1], ts=bars[-1]["session_end"], open=999)
        self.assertEqual(len(paper.session_bars([after, *reversed(bars)], day.isoformat())), 14)
        self.assertEqual(paper.session_bars(bars[:4]+bars[5:], day.isoformat()), [])

    def test_vendor_receipts_preserve_raw_payload_and_early_close(self):
        bars = session(dt.date(2026, 11, 27), 13)
        quote = {field: [b[field] for b in bars] for field in ("open","high","low","close","volume")}
        regular = {"start":bars[0]["ts"], "end":bars[-1]["session_end"]}
        item = {"meta":{"tradingPeriods":{"regular":[[regular]]}}, "timestamp":[b["ts"] for b in bars],
                "indicators":{"quote":[quote]}}
        raw = json.dumps({"chart":{"result":[item]}}).encode()
        feed.init_db(self.db)
        with patch("urllib.request.urlopen", side_effect=lambda *a, **kw: BytesIO(raw)):
            for _ in range(2):
                data = feed.fetch_yahoo_ohlcv("SPY", "5d", "15m", self.db)
        checked = paper.session_bars(data, "2026-11-27")
        self.assertEqual([{k: b[k] for k in bars[0]} for b in checked], bars)
        self.assertTrue(all(b["receipt_id"] == 2 for b in checked))
        self.assertEqual(self.db.execute("SELECT count(*) FROM kline_receipt").fetchone()[0], 2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM kline_payload").fetchone()[0], 1)
        self.assertEqual(gzip.decompress(self.db.execute("SELECT * FROM kline_payload").fetchone()[1]), raw)

    def test_alpaca_primary_and_yahoo_fallback_archive_selected_source(self):
        day = dt.date(2026, 11, 27)
        candles = session(day, 13)
        alpaca = json.dumps({"bars": [
            {"t": dt.datetime.fromtimestamp(b["ts"], dt.timezone.utc).isoformat(),
             "o": 100, "h": 101, "l": 99, "c": 100, "v": 100}
            for b in [*candles, {**candles[-1], "ts": candles[-1]["session_end"]}]
        ]}).encode()
        quote = {k:[b[k] for b in candles] for k in ("open", "high", "low", "close", "volume")}
        yahoo = json.dumps({"chart":{"result":[{
            "timestamp":[b["ts"] for b in candles],
            "indicators":{"quote":[quote]},
            "meta":{"tradingPeriods":[[{"start":candles[0]["ts"], "end":candles[-1]["session_end"]}]]}
        }]}}).encode()
        feed.init_db(self.db)
        env = {"APCA_API_KEY_ID":"fixture-key", "APCA_API_SECRET_KEY":"fixture-secret", "ALPACA_HIST_FEED":"iex"}
        archive = feed.archiver(self.db, "SPY", "15m", "5d")
        with patch("urllib.request.urlopen", return_value=BytesIO(alpaca)):
            bars, source = providers.fetch_intraday_15m_bars("SPY", env, archive)
            self.assertEqual(source, "alpaca:iex")
            self.assertEqual(len(paper.session_bars(bars, day.isoformat())), 14)
        with patch("urllib.request.urlopen", side_effect=[OSError("fixture error"), BytesIO(yahoo)]):
            bars, source = providers.fetch_intraday_15m_bars("SPY", env, archive)
            self.assertEqual(source, "yahoo")
            self.assertEqual(len(paper.session_bars(bars, day.isoformat())), 14)
        self.assertEqual(self.db.execute("SELECT source,requested_range FROM kline_receipt ORDER BY id").fetchall(),
                         [("alpaca:iex","7d"),("yahoo","5d")])

    def test_signal_bar_cannot_fill_and_same_bar_double_touch_takes_stop(self):
        bars = session()[:4]
        bars[1].update(volume=200, close=102, high=110)
        bars[2].update(open=101, high=110, low=97, close=103)
        outcome = paper.evaluate(paper.SETUPS[0], bars, TERMS, [])
        self.assertEqual((outcome["state"], outcome["at"], outcome["entry"]),
                         ("filled", bars[2]["ts"], 101))
        for field in ("1", "2"):
            fill = outcome[field]
            self.assertEqual((fill["exit"], fill["reason"]), (98, "止损"))
            self.assertLess(fill["stress"], fill["net"])
            self.assertLess(fill["net"], fill["gross"])
        bars[2]["open"] = 109
        self.assertEqual(paper.evaluate(paper.SETUPS[0], bars, TERMS, [])["state"], "no_trigger")

    def test_gap_exit_mirrors_long_and_short(self):
        long = paper.exit_fill([{"open": 90, "high": 110, "low": 89, "close": 99}],
                               100, 98, 105, False, TERMS)
        short = paper.exit_fill([{"open": 110, "high": 111, "low": 90, "close": 101}],
                                100, 102, 95, True, TERMS)
        self.assertEqual((long["exit"], short["exit"]), (90, 110))
        self.assertEqual((long["reason"], short["reason"]), ("止损", "止损"))

    def test_other_setup_triggers_and_vix_alignment(self):
        bars = session()
        bars[0].update(open=101, close=100)
        bars[1].update(open=99.8, low=99.5, close=101.2, high=102, volume=200)
        self.assertTrue(paper.triggered(paper.SETUPS[1], bars, 1, dict(TERMS, entry_low=99), {}))
        bars[1].update(open=100, high=102, low=99.5, close=99.8)
        self.assertTrue(paper.triggered(paper.SETUPS[3], bars, 1, TERMS, {}))
        for i, bar in enumerate(bars):
            close = 110-i if i<=14 else 96+i-14
            bar.update(open=close, high=close+1, low=close-1, close=close)
        bars[14]["low"], bars[19]["low"] = 92, 91
        vix = {b["ts"]: 40-i/10 for i,b in enumerate(bars)}
        terms = dict(TERMS, entry_low=90, entry_high=92)
        self.assertTrue(paper.triggered(paper.SETUPS[2], bars, 20, terms, vix))
        vix[bars[20]["ts"]] = 50
        self.assertFalse(paper.triggered(paper.SETUPS[2], bars, 20, terms, vix))
        self.assertIsNone(paper.evaluate(paper.SETUPS[2], bars, terms, []))

    def test_settlement_waits_and_final_receipt_stays_immutable(self):
        paper.freeze(self.db, PLAN, SOURCE, NOW, 1.3)
        bars = session()
        clock = dt.datetime.combine(DAY, dt.time(16, 30), paper.NY)
        for data, at in ((bars,clock.replace(hour=15)), (bars[:-1],clock)):
            paper.settle(self.db, "SPY", data, [], at)
            self.assertIsNone(self.db.execute("SELECT result FROM paper_opportunity").fetchone()[0])
        paper.settle(self.db, "SPY", bars, [], clock)
        receipt = self.db.execute("SELECT result FROM paper_opportunity").fetchone()[0]
        self.assertEqual(json.loads(receipt)["state"], "no_trigger")
        bars[1].update(close=102, high=104, volume=1000)
        paper.settle(self.db, "SPY", bars, [], clock + dt.timedelta(days=2))
        self.assertEqual(self.db.execute("SELECT result FROM paper_opportunity").fetchone()[0], receipt)

    def test_holidays_in_standalone_mode(self):
        self.assertEqual(feed.next_trading_day("2026-07-02"), "2026-07-06")
        self.assertEqual(feed.next_trading_day("2026-04-02"), "2026-04-06")

    def test_stock_bar_validation_and_cash_reserve(self):
        for invalid in ({"close": float("nan")}, {"low": 105}, {"volume": 0}):
            bars = session()
            bars[1].update(invalid)
            with self.subTest(invalid=invalid):
                self.assertEqual(paper.session_bars(bars, DAY.isoformat()), [])
        quote = [{"open":100, "high":106, "low":99, "close":102}]
        for short, stop, target in ((False,98,105), (True,103,95)):
            fill = paper.exit_fill(quote, 100, stop, target, short, TERMS)
            # 100 shares exhaust all cash before commission and adverse entry slippage.
            self.assertEqual(fill["shares"], 99)
            self.assertLessEqual(100*fill["shares"]*1.0002 + 1, TERMS["capital"])

    def test_paired_round_requires_coverage_and_can_adopt_with_equal_wins(self):
        day = dt.date(2026,3,2)
        sessions = []
        while len(sessions) < 30:
            if day.weekday() < 5 and day != dt.date(2026,4,3):
                sessions.append(day)
            day += dt.timedelta(days=1)
        for setup in paper.SETUPS[:2]:
            for i, day in enumerate(sessions):
                receipt = {"state":"filled", "1":{"net":1,"stress":0.5}, "2":{"net":3,"stress":2}}
                if setup == paper.SETUPS[1] and i == 0:
                    receipt = {"state":"missing"}
                self.db.execute("""INSERT INTO paper_opportunity(day,ticker,setup,round,live_target,
                                terms,frozen_at,result) VALUES(?,?,?,1,1,'{}',?,?)""",
                                (day.isoformat(),setup,setup,day.isoformat(),json.dumps(receipt)))
        paper.review(self.db, NOW)
        rows = dict(self.db.execute("SELECT setup,next_target FROM paper_round"))
        self.assertEqual(rows, {paper.SETUPS[0]:2, paper.SETUPS[1]:1})
        paper.review(self.db, NOW)
        self.assertEqual(self.db.execute("SELECT count(*) FROM paper_round").fetchone()[0], 2)
        paper.freeze(self.db, PLAN, SOURCE, NOW, 1.3)
        self.assertEqual(self.db.execute("SELECT round,live_target FROM paper_opportunity WHERE ticker='SPY'").fetchone(),
                         (2,2))

    def test_two_concurrent_registrars_keep_one_plan(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "paper.db"
            with sqlite3.connect(path) as init:
                paper.init(init)
            start = threading.Barrier(2)
            def writer(target):
                conn = sqlite3.connect(path, timeout=3)
                try:
                    start.wait(timeout=3)
                    with conn:
                        conn.execute("BEGIN IMMEDIATE")
                        paper.freeze(conn, dict(PLAN, target_1=target), SOURCE, NOW, 1.3)
                finally:
                    conn.close()
            with ThreadPoolExecutor(2) as pool:
                list(pool.map(writer, [105, 106]))
            with sqlite3.connect(path) as check:
                rows = check.execute("SELECT terms FROM paper_opportunity").fetchall()
            self.assertEqual(len(rows), 1)
            self.assertIn(json.loads(rows[0][0])["target1"], (105,106))


if __name__ == "__main__":
    unittest.main()
