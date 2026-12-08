import json
import re
import sqlite3
import unittest
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from unittest.mock import patch

import ai_connections as ai
import a3_weekly_ai as weekly
import candidate_reviews as reviews
import candidate_books as cb
import container_scheduler as app
from exchange_calendar import NY


class CandidateTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = cb.connect(self.root)
        self.addCleanup(self.db.close)
        self.now = datetime(2026, 12, 3, 18, tzinfo=NY)
        cb.initialize(self.db)
        self.signals = {day: dict(day=day, gate=True, below_ema=[], below_low10=[], core_close=100,
                                  ranking=[], donchian_ranking=[]) for day in ["2026-11-30", "2026-12-01", "2026-12-02"]}
        self.bars = {day: {s: dict(open=100, close=100, low=99) for s in ("VOO", "SHY", "QLD", "XLK")}
                     for day in ["2026-11-30", "2026-12-01", "2026-12-02", "2026-12-03"]}
        self.market = dict(confirmed="2026-12-03", signals=self.signals, bars=self.bars)

    def test_funded_books_wait_recover_and_resume(self):
        def target(sleeve, day):
            return ("XLK" if sleeve == "a3" else "QLD") if day == "2026-12-01" else "VOO"

        held = self.bars["2026-12-03"].pop("QLD")
        for key in cb.PORTFOLIOS:
            if key != "balanced":
                with self.assertRaisesRegex(ValueError, "QLD"):
                    cb.advance(self.db, key, self.market, target, lambda *args: {}, self.now)
            else:
                cb.advance(self.db, key, self.market, target, lambda *args: {}, self.now)
        self.assertEqual(cb.next_required(self.root), "2026-12-02")
        self.bars["2026-12-03"]["QLD"] = held
        cb.initialize(self.db)
        for key, (_, weights, _) in cb.PORTFOLIOS.items():
            for _ in range(2):
                cb.advance(self.db, key, self.market, target, lambda *args: {}, self.now)
            view = cb.view(self.db, key, self.market)
            self.assertEqual(len(view["history"]), 3)
            self.assertEqual(view["history"][-1]["day"], "2026-12-01")
            self.assertLess(view["history"][-1]["equity"], cb.CAPITAL)
            self.assertEqual(view["first_trade_day"], "2026-12-01")
            self.assertTrue(any(f["day"] == "2026-12-01" and f["signal_day"] == "2026-11-30"
                                for f in view["fills"]))
            self.assertEqual(view["manual"]["equity"], 1_000_000)
            self.assertLess(view["equity"], 1_000_000)  # Flat prices, real fees and slip.
            for sleeve, weight in weights.items():
                self.assertEqual(view["books"][sleeve]["capital"], cb.CAPITAL * weight // 100)
            self.assertEqual(view["day"], "2026-12-03")
            self.assertTrue(any(f["side"] == "sell" for f in view["fills"]))
        self.assertEqual(cb.next_required(self.root), "2026-12-03")

    def test_preview_and_execution_use_same_orders_without_mutating_the_book(self):
        day, due = "2026-11-30", "2026-12-01"
        pick = {"ticker": "AAPL", "stop_loss": 90}
        self.signals[day].update(ranking=[pick], donchian_ranking=[pick])
        self.bars[due]["AAPL"] = dict(open=100, close=100, low=95)
        self.bars[day] = self.bars[due]
        target = lambda *args: "QLD"
        snapshot = cb.view(self.db, "triple", dict(self.market, confirmed=day), target)
        self.assertTrue(all(not b["positions"] for b in snapshot["books"].values()))
        preview = snapshot["preview"]["fills"]
        self.assertEqual({o["sleeve"] for o in preview if o["ticker"] == "AAPL"}, {"monthly", "turtle"})
        cb.advance(self.db, "triple", dict(self.market, confirmed=due), target, lambda *_: {}, datetime(2026,12,1,18,tzinfo=NY))
        actual = cb.view(self.db, "triple", self.market)["fills"]
        self.assertEqual(actual, list(reversed(preview)))

    def test_scheduled_sync_resumes_after_missing_frozen_signal(self):
        for db, target in (("a3_review.db", "XLK"), ("a3_2x_review.db", "QLD")):
            with closing(sqlite3.connect(self.root / db)) as source, source:
                source.execute("CREATE TABLE double7_checks(day TEXT PRIMARY KEY, target TEXT)")
                source.executemany("INSERT INTO double7_checks VALUES(?,?)",
                                   [("2026-11-30", "SPY"), ("2026-12-01", target)])
        with patch.object(cb.monthly, "actions_for", return_value={}):
            cb.sync(self.root, self.market, self.now)
            view = cb.view(self.db, "balanced", self.market)
            self.assertEqual(view["day"], "2026-12-02")
            self.assertIn("2026-12-02", view["status"]["message"])
            for db in ("a3_review.db", "a3_2x_review.db"):
                with closing(sqlite3.connect(self.root / db)) as source, source:
                    source.execute("INSERT INTO double7_checks VALUES(?,?)", ("2026-12-02", "VOO"))
            cb.sync(self.root, self.market, self.now)
        for key in cb.PORTFOLIOS:
            self.assertEqual(cb.view(self.db, key, self.market)["day"], "2026-12-03")

    def test_existing_late_start_is_archived_and_replayed_once(self):
        self.assertEqual(cb.next_required(self.root / "fresh"), "2026-11-30")
        cb.record(self.db, "balanced", dict(request_id=str(uuid4()), ticker="VOO", side="buy", qty=1,
                                           price=100, stamp="2026-12-01T15:00:00+00:00"), self.now)
        with self.db:
            self.db.execute("UPDATE candidate_days SET day='2026-12-02' WHERE portfolio='balanced'")
            self.db.execute("INSERT INTO candidate_days SELECT portfolio,'2026-12-03',equity,books,? "
                            "FROM candidate_days WHERE portfolio='balanced'", ('[{"ticker":"XLK"}]',))
        self.assertEqual(cb.next_required(self.root), "2026-11-30")
        cb.initialize(self.db)
        view = cb.view(self.db, "balanced", {})
        self.assertFalse(view["history"])
        self.assertFalse(view["fills"])
        self.assertEqual(view["next_day"], "2026-12-01")
        self.assertEqual(len(view["manual"]["trades"]), 1)
        target = lambda *_: "VOO"
        with self.assertRaisesRegex(ValueError, "2026-11-30"):
            cb.advance(self.db, "balanced", dict(self.market, signals={}), target, lambda *_: {}, self.now)
        cb.advance(self.db, "balanced", self.market, target, lambda *_: {}, self.now)
        result = cb.view(self.db, "balanced", self.market)
        cb.initialize(self.db)
        self.assertEqual(result, cb.view(self.db, "balanced", self.market))
        old = self.db.execute("SELECT day,fills FROM candidate_days_legacy ORDER BY day").fetchall()
        self.assertEqual([tuple(row) for row in old], [("2026-12-02", "[]"), ("2026-12-03", '[{"ticker":"XLK"}]')])

    def test_frozen_advice_automatically_opens_then_settles_once(self):
        market = dict(self.market, confirmed="2026-11-30", bars={"2026-11-30": self.bars["2026-11-30"]})
        before = datetime(2026, 12, 1, 9, 0, tzinfo=NY)
        after = before.replace(hour=10)
        target = lambda *_: "XLK"
        no_actions = lambda *_: {}
        cb.advance(self.db, "balanced", market, target, no_actions, before)
        planned = cb.view(self.db, "balanced", market, target, before)
        self.assertEqual(planned["daily_plans"][0]["phase"], "planned")
        self.assertTrue(planned["daily_plans"][0]["before_open"])
        self.assertTrue(planned["preview"]["legs"]["a3"]["reason"].endswith("XLK"))
        self.assertEqual(planned["fills"], [])
        # Upstream changes or a restart may not alter the frozen decision.
        changed = lambda *_: "VOO"
        for _ in range(2):
            cb.advance(self.db, "balanced", dict(market, signals={}), changed, no_actions, after,
                       live_price=lambda sym: 110 if sym == "XLK" else 100)
        opened = cb.view(self.db, "balanced", market, changed, after)
        self.assertEqual(opened["daily_plans"][0]["phase"], "open")
        self.assertEqual(opened["day"], "2026-11-30")
        self.assertIn("XLK", opened["open_books"]["a3"]["positions"])
        self.assertNotIn("VOO", opened["open_books"]["a3"]["positions"])
        opening = opened["daily_plans"][0]["open_fills"]
        self.assertEqual(len(opened["fills"]), len(opening))
        closed_market = dict(self.market, confirmed="2026-12-01")
        cb.advance(self.db, "balanced", closed_market, changed, no_actions, after.replace(hour=18))
        settled = cb.view(self.db, "balanced", closed_market, changed, after.replace(hour=18))
        first = next(r for r in settled["daily_plans"] if r["due"]=="2026-12-01")
        self.assertEqual(first["phase"], "closed")
        self.assertEqual(first["fills"], opening)
        self.assertEqual(settled["reviews"]["day"][0]["matched"], len(opening))
        self.assertEqual(settled["manual"]["cash"], cb.CAPITAL)

    def test_gap_cancels_proposed_buy_and_missing_decision_is_not_hold(self):
        seed, due = "2026-11-30", "2026-12-01"
        market = dict(self.market, confirmed=seed)
        pick = {"ticker":"AAPL", "stop_loss":95}
        self.signals[seed]["ranking"] = [pick]
        self.bars[seed]["AAPL"] = dict(open=100, close=100, low=99)
        self.bars[due]["AAPL"] = dict(open=90, close=92, low=88)
        before = datetime(2026, 12, 1, 9, tzinfo=NY)
        waiting = cb.view(self.db, "balanced", market, lambda *_: None, before)
        self.assertEqual(waiting["preview"]["legs"]["a3"]["action"], "等待数据")
        self.assertFalse(waiting["daily_plans"])
        cb.advance(self.db, "balanced", market, lambda *_:"VOO", lambda *_:{}, before)
        cb.advance(self.db, "balanced", dict(market, confirmed=due), lambda *_:"VOO", lambda *_:{}, before.replace(hour=18))
        settled = cb.view(self.db, "balanced", market)
        plan = next(r for r in settled["daily_plans"] if r["due"]==due)
        self.assertIn("AAPL", [f["ticker"] for f in plan["advice"]["fills"]])
        self.assertNotIn("AAPL", [f["ticker"] for f in plan["fills"]])
        review = settled["reviews"]["day"][0]
        self.assertLess(review["matched"], review["planned"])

    def test_reviews_calendar_boundaries_and_model_evidence(self):
        key = "balanced"
        with self.db:
            seed = self.db.execute("SELECT books FROM candidate_days WHERE portfolio=?", (key,)).fetchone()[0]
            for day, gain in [("2026-12-04", 2500), ("2026-12-31", -1000), ("2027-01-04", 5000)]:
                books = json.loads(seed)
                books["a3"]["cash"] += gain
                self.db.execute("INSERT INTO candidate_days VALUES(?,?,?,?,?)",
                                (key, day, cb.CAPITAL+gain, json.dumps(books), "[]"))
        periods = reviews.periods(self.db, key)
        dec = periods["month"][1]
        self.assertEqual((dec["period"], dec["complete"], dec["pnl_cents"]), ("2026-12", True, -1000))
        self.assertAlmostEqual(dec["drawdown_pct"], 100*3500/(cb.CAPITAL+2500))
        self.assertEqual(sum(dec["sleeve_pnl_cents"].values()), dec["pnl_cents"])
        self.assertFalse(periods["month"][0]["complete"])
        self.assertTrue(periods["week"][-1]["complete"])
        with patch.object(app, "DATA_DIR", self.root):
            review = app.strategy_evidence(None, key, "month:2026-12")
            self.assertEqual(review["R1"]["pnl_cents"], -1000)
            app.init_ops_tables()
            with closing(app.a3_db()) as conn:
                ai.save(conn,self.root,dict(provider="deepseek",model="fixture",api_key="fixture"))
                weekly.preference(conn,self.root,dict(provider="deepseek",automatic=False,candidate_auto=True))
                with conn:
                    conn.execute("UPDATE ai_candidate_auto SET since='2026-12-31'")
                with patch.object(ai, "complete", return_value="扣费后净收益见【R1】") as complete:
                    app.auto_candidate_ai(conn)
                    app.auto_candidate_ai(conn)
                    count = complete.call_count
                    app.auto_candidate_ai(conn)
                    self.assertEqual(complete.call_count, count)
                subjects = {r[0] for r in conn.execute("SELECT subject FROM ai_strategy_reports WHERE topic=?", (key,))}
                self.assertIn("month:2026-12", subjects)
                self.assertNotIn("month:2027-01", subjects)

    def test_manual_cash_positions_costs_isolation_and_retries(self):
        buy = dict(request_id=str(uuid4()), ticker="VOO", side="buy", price=100, qty=10,
                   fee=1, stamp="2026-12-01T15:00:00+00:00")
        sell = dict(buy, request_id=str(uuid4()), side="sell", price=102, stamp="2026-12-01T16:00:00+00:00")
        for instruction in (buy, buy, sell):
            cb.record(self.db, "balanced", instruction, self.now)
        manual = cb.manual_state(self.db, "balanced")
        self.assertEqual((manual["cash"], manual["equity"], manual["fees"]), (1_001_800, 1_001_800, 200))
        self.assertEqual(cb.manual_state(self.db, "leveraged")["cash"], 1_000_000)
        with self.assertRaises(ValueError):
            cb.remove(self.db, "balanced", manual["trades"][-1]["id"])
        with self.assertRaises(ValueError):
            cb.record(self.db, "balanced", dict(buy, qty=101, request_id=str(uuid4())), self.now)
        self.assertEqual(len(cb.manual_state(self.db, "balanced")["trades"]), 2)
        self.assertEqual(cb.view(self.db, "balanced", self.market)["equity"], cb.CAPITAL)

    def test_ranking_and_http_entry_points(self):
        handler = app.HealthHandler.__new__(app.HealthHandler)
        response = []
        handler._send_json = handler._send_html = lambda code, payload: response.append((code, payload))
        with patch.object(app, "DATA_DIR", self.root):
            handler.send_response = lambda code: response.append(code)
            handler.send_header = lambda name, value: response.append((name, value))
            handler.end_headers = lambda: None
            for key in ("strategies", *cb.PORTFOLIOS):
                old = "/strategies" if key == "strategies" else "/portfolios/" + key
                for path in (old, old + "/"):
                    handler.path = path
                    handler.do_GET()
                    self.assertEqual(response[-3:-1], [302, ("Location", "/?tab=" + key)])
                handler.path = "/?tab=" + key
                handler.do_GET()
                self.assertEqual(response[-1], (200, app.DASHBOARD_HTML))
                self.assertIn(f'data-tab="{key}"', app.DASHBOARD_HTML)
                self.assertIn(f'id="tab-{key}"', app.DASHBOARD_HTML)
            for key in cb.PORTFOLIOS:
                handler.path = "/api/portfolios/" + key
                handler.do_GET()
                self.assertEqual(response[-1][1]["capital"], cb.CAPITAL)
            handler.path = "/api/strategy-ranking"
            handler.do_GET()
            self.assertEqual(response[-1][0], 503)
            research = self.root / "research"
            research.mkdir()
            keys = ["donchian_20", "combo_2x_mm"]
            (research / "forecast_5y_report.json").write_text(json.dumps({
                "keys_order": keys,
                "metrics_10y": {key: {"label": key, "tier": "S"} for key in keys},
                "bootstrap_5y_4regimes": {
                    "B_baseline": {"strategies": {key: {"cagr_p50": 2} for key in keys}},
                    "D_bear_y1": {"strategies": {key: {"mdd_p90": 5} for key in keys}},
                },
            }), encoding="utf-8")
            handler.do_GET()
            rows = response[-1][1]["rows"]
            self.assertEqual([row["key"] for row in rows[:2]], ["combo_2x_mm", "donchian_20"])
            self.assertEqual(rows[0]["page"], "leveraged")
            self.assertIsNone(next(row for row in rows if row["page"] == "triple")["cagr"])
            tabs = re.findall(r'<button[^>]* data-tab="([^"]+)"', app.DASHBOARD_HTML)
            self.assertEqual(tabs[:4], ["leveraged", "a3_2x", "monthly_mom", "monthly_mom_invvol"])
            for account, prefix in [("donchian", "don"), ("donchian_core40", "donCore")]:
                panel = app.DASHBOARD_HTML.split(f'id="tab-{account}"', 1)[1].split("</section>", 1)[0]
                for field in ("TodayTitle", "PosBody", "FillsBody"):
                    self.assertIn(f'id="{prefix}{field}"', panel)
                self.assertNotIn("donModelSelect", panel)
            active_tabs = re.findall(r'<button[^>]*class="tab-btn active" data-tab="([^"]+)"', app.DASHBOARD_HTML)
            self.assertEqual(active_tabs, ["donchian"])
            self.assertIn('<section id="tab-donchian" aria-label=', app.DASHBOARD_HTML)
            self.assertIn('<section id="tab-double7" class="hidden"', app.DASHBOARD_HTML)
            from email.message import Message
            handler.headers = Message()
            handler.headers["Content-Type"] = "application/json"
            handler.path = "/api/portfolios/triple/manual"
            handler._read_json_body = lambda: dict(request_id=str(uuid4()), ticker="SHY", side="buy", price=80,
                                                  qty=1, stamp="2020-01-02T15:00:00+00:00")
            handler.do_POST()
            self.assertEqual(response[-1][0], 200)
            row = cb.manual_state(self.db, "triple")["trades"][0]
            handler.path += "/" + str(row["id"])
            handler.do_DELETE()
            self.assertEqual(response[-1][0], 200)
            self.assertFalse(cb.manual_state(self.db, "triple")["trades"])
