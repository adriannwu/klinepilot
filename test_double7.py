import datetime as dt
import json
import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import container_scheduler as app
import double7 as d7
import double7_fees as fees


def at(date, time):
    return dt.datetime.fromisoformat(f"{date}T{time}").replace(tzinfo=d7.NY)


TUE, WED, FRI, MON = "2026-11-24", "2026-11-25", "2026-11-27", "2026-11-30"


class Double7Tests(unittest.TestCase):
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
        self.conn = app.double7_db()
        self.addCleanup(self.conn.close)
        self.data = {"XLK": {}, "VOO": {}}
        for day in d7.sessions_between(dt.date(2025, 11, 1), dt.date(2026, 12, 3)):
            close = 75 if day < "2026-11-10" else 112
            close = {TUE: 115, WED: 105, FRI: 120}.get(day, close)
            for ticker, op in (("XLK", 107), ("VOO", 610)):
                self.data[ticker][day] = {"open": op, "close": close}
        self.send = Mock(return_value="sent")

    def tick(self, day, time):
        now = at(day, time)
        summary = d7.advance(self.conn, now, "schedule", lambda s, first, last: (self.data[s], "fixture"))
        d7.deliver(self.conn, now, self.send)
        return summary

    def view(self, day=TUE, time="16:21"):
        return d7.dashboard(self.conn, at(day, time))

    def test_opening_fees_and_whole_share_budget(self):
        price = Decimal("100")
        self.assertEqual(fees.sale_fees("2026-12-02", 100, price, 1_000_000), (138, 15, 21, 2))
        self.assertEqual(fees.sale_fees("2026-12-02", 100_000, price, 1_000_000_000)[3], 979)
        self.assertEqual(fees.sale_fees("2027-01-04", 100_000, price, 1_000_000_000)[3], 1161)
        self.assertEqual(fees.venue_fee(1000, Decimal("0.50")), 50)
        self.assertEqual(fees.size_purchase("2026-12-02", 1_000_200, price), (99, 15))
        self.assertEqual(fees.size_purchase("2026-12-02", 1_000_215, price), (100, 15))
        self.assertEqual(fees.size_purchase("2026-12-02", 200, price), (0, 0))

    def test_dividend_updates_preopen_plan_then_is_spent_once(self):
        day = "2026-12-01"
        self.data["XLK"][MON]["close"] = 161.85
        self.data["VOO"][MON]["close"] = 610
        self.tick(MON, "16:21")
        self.assertEqual(self.view()["pending"]["plan"]["buy_qty"], 16)
        now = at(day, "08:00")
        entry = {"symbol": "VOO", "paid_on": MON, "gross_usd": "500.00", "withheld_usd": "50.00"}
        self.assertTrue(d7.funds.record_dividend(self.conn, entry, now))
        self.assertFalse(d7.funds.record_dividend(self.conn, entry, now))
        plan = self.view(day, "08:00")["pending"]["plan"]
        archived = self.conn.execute("SELECT previous_plan,notice_status FROM double7_budget_revisions").fetchall()
        self.assertEqual([(json.loads(old)["buy_qty"], status) for old, status in archived], [(16, "sent")])
        self.assertEqual((plan["buy_qty"], plan["cash_before"], plan["buy_venue"]), (17, 1_045_000, 3))
        self.assertEqual(self.view(day, "08:00")["account"]["pnl_cents"], 45_000)
        self.tick(day, "08:01")
        self.assertIn("更正", self.send.call_args.args[0])
        self.tick(day, "09:31")
        app.init_ops_tables()
        view = self.view(day, "09:32")
        fill = view["history"][0]["fill"]
        self.assertEqual(fill["cash_after"], 7378)
        self.assertEqual((view["account"]["cash_cents"], view["account"]["qty"]), (7378, 17))
        self.assertEqual((view["dividends"]["net"], view["paid_fees"]), (45000, 103))
        self.assertEqual(len(view["dividends"]["recent"]), 1)
        self.data["XLK"][day]["close"] = 101
        self.tick(day, "16:21")
        self.tick("2026-12-02", "09:31")
        view = self.view("2026-12-02", "09:32")
        sale = view["history"][0]["fill"]
        self.assertEqual((sale["sell_qty"], sale["sell_venue"], sale["sec_fee"], sale["taf_fee"]), (17, 3, 22, 1))
        self.assertEqual(sale["sell_fee"], 126)
        self.assertEqual(sale["cash_before"], fill["cash_after"])
        self.assertEqual(view["account"]["cash_cents"], sale["cash_after"])
        self.assertEqual(view["paid_fees"], 103 + sale["sell_fee"] + sale["buy_fee"])

    def test_dividend_post_endpoint_and_dashboard(self):
        handler = Mock(path="/api/double7/dividends")
        handler._read_json_body.return_value = {"paid_on": "2020-01-01", "symbol": "xlk",
                                               "gross_usd": "25", "withheld_usd": "3.75"}
        for expected in (201, 200):
            app.HealthHandler.do_POST(handler)
            self.assertEqual(handler._send_json.call_args.args[0], expected)
        with app.DOUBLE7_LOCK:
            app.HealthHandler.do_POST(handler)
        self.assertEqual(handler._send_json.call_args.args[0], 409)
        handler._read_json_body.return_value["gross_usd"] = "24"
        app.HealthHandler.do_POST(handler)
        self.assertEqual(handler._send_json.call_args.args[0], 400)
        handler.path = "/api/double7"
        app.HealthHandler.do_GET(handler)
        code, payload = handler._send_json.call_args.args
        self.assertEqual(code, 200)
        self.assertEqual(payload["dividends"]["net"], 2125)
        self.assertEqual(payload["account"]["pnl_cents"], 2125)

    def test_late_dividend_cannot_finance_backfilled_open(self):
        day = "2026-12-01"
        self.data["XLK"][MON]["close"] = 161.85
        self.tick(MON, "16:21")
        entry = {"symbol": "SPY", "paid_on": MON, "gross_usd": 500, "withheld_usd": 50}
        now = at(day, "12:00")
        d7.funds.record_dividend(self.conn, entry, now)
        self.tick(day, "12:05")  # The morning's fill was missed.
        view = self.view(day, "12:06")
        fill = view["history"][0]["fill"]
        self.assertEqual((fill["cash_before"], fill["buy_qty"], fill["dividends_applied"]), (1_000_000, 16, 0))
        self.assertEqual(view["account"]["cash_cents"], fill["cash_after"] + 45000)
        for patch in ({"paid_on": "2026-12-02"}, {"gross_usd": "NaN"}, {"gross_usd": "0.005"},
                      {"withheld_usd": 501}, {"gross_usd": 501}, {"symbol": "BAD"}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                d7.funds.record_dividend(self.conn, {**entry, **patch}, now)
        self.assertEqual(self.view(day, "12:07")["dividends"]["net"], 45000)

    def test_auto_dividend_sync_records_held_shares_and_manual_overrides(self):
        self.data["XLK"][MON]["close"] = 161.85
        self.tick(MON, "16:21")
        self.tick("2026-12-01", "09:31")
        events = {"VOO": [("2026-11-10", 1.70), ("2026-12-02", 1.74)], "XLK": [], "SPY": []}
        now = at("2026-12-02", "16:30")
        self.assertEqual(d7.funds.sync_dividends(self.conn, now, lambda s: events[s]), 1)
        row = self.conn.execute(
            "SELECT symbol,paid_on,reference,gross,withheld,source,per_share FROM double7_dividends"
        ).fetchone()
        self.assertEqual(tuple(row), ("VOO", "2026-12-02", "auto", 2784, 0, "auto", 1.74))
        self.assertEqual(d7.funds.sync_dividends(self.conn, now, lambda s: events[s]), 0)
        self.assertTrue(d7.funds.record_dividend(
            self.conn, {"symbol": "VOO", "paid_on": "2026-12-02", "gross_usd": "27.84", "withheld_usd": "4.17"}, now))
        rows = self.conn.execute("SELECT source,gross,withheld FROM double7_dividends").fetchall()
        self.assertEqual([tuple(r) for r in rows], [("manual", 2784, 417)])

    def test_history_page_keeps_every_switch_five_per_page(self):
        days = [f"2026-11-{d:02d}" for d in range(2, 8)]
        with self.conn:
            for day in days:
                self.conn.execute(
                    "INSERT INTO double7_checks (day,close,sma200,low7,high7,source,held,target,reason,trigger,checked_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (day, 100.0, 100.0, 100.0, 100.0, "fixture", "VOO", "VOO", "fixture", "schedule",
                     day + "T16:00:00"),
                )
                self.conn.execute(
                    "INSERT INTO double7_switches(signal_day,due,sell,buy,recorded_at,fill_trigger) VALUES(?,?,?,?,?,?)",
                    (day, day, "CASH", "VOO", day + "T16:01:00", "schedule"),
                )
        newest = days[::-1]
        page1 = d7.history_page(self.conn, 1)
        page2 = d7.history_page(self.conn, 2)
        self.assertEqual((page1["total"], page1["pages"], page1["page_size"]), (6, 2, 5))
        self.assertEqual([row["due"] for row in page1["items"]], newest[:5])
        self.assertEqual([row["due"] for row in page2["items"]], [newest[5]])
        view = self.view()
        self.assertEqual((view["history_total"], view["history_page"], view["history_pages"]), (6, 1, 2))
        self.assertEqual(len(view["history"]), 5)
        handler = Mock(path="/api/double7?history_page=2")
        app.HealthHandler.do_GET(handler)
        code, payload = handler._send_json.call_args.args
        self.assertEqual((code, payload["history_page"], len(payload["history"])), (200, 2, 1))

    def test_manual_trade_ledger_edit_and_delete_repairs_positions(self):
        buy = app.record_double7_manual_trade(
            {"ticker": "VOO", "side": "buy", "traded_at": "2026-11-20T14:30:00-05:00",
             "price": "600", "quantity": "10"})
        self.assertEqual(buy["holdings"], {"VOO": {"quantity": "10", "cost_price": "600"}})
        sell = app.record_double7_manual_trade(
            {"ticker": "VOO", "side": "sell", "traded_at": "2026-11-21T14:30:00-05:00",
             "price": "610", "quantity": "4"})
        self.assertEqual(sell["pnl"], "40.00")
        buy_id = buy["trades"][0]["id"]
        sell_id = sell["trades"][0]["id"]
        updated = app.update_double7_manual_trade(
            str(sell_id), {"ticker": "VOO", "side": "sell", "traded_at": "2026-11-21T14:30:00-05:00",
                           "price": "620", "quantity": "4"})
        self.assertEqual(updated["pnl"], "80.00")
        # Removing an earlier buy that a later sell depends on must roll back.
        with self.assertRaisesRegex(ValueError, "持仓不足"):
            app.delete_double7_manual_trade(str(buy_id))
        self.assertEqual(
            self.conn.execute("SELECT COUNT(*) FROM double7_manual_trades").fetchone()[0], 2)
        deleted = app.delete_double7_manual_trade(str(sell_id))
        self.assertEqual((deleted["holdings"]["VOO"]["quantity"], deleted["sells"]), ("10", 0))
        self.assertEqual(app.delete_double7_manual_trade(str(buy_id))["holdings"], {})
        with self.assertRaisesRegex(ValueError, "不存在"):
            app.delete_double7_manual_trade(str(buy_id))

    def test_manual_trade_put_and_delete_endpoints(self):
        app.record_double7_manual_trade(
            {"ticker": "XLK", "side": "buy", "traded_at": "2026-11-20T10:00:00-05:00",
             "price": "200", "quantity": "5"})
        trade_id = self.conn.execute("SELECT id FROM double7_manual_trades").fetchone()[0]
        handler = Mock(path=f"/api/double7/manual-trades/{trade_id}")
        handler._read_json_body.return_value = {
            "ticker": "XLK", "side": "buy", "traded_at": "2026-11-20T10:00:00-05:00",
            "price": "210", "quantity": "5"}
        app.HealthHandler.do_PUT(handler)
        code, ledger = handler._send_json.call_args.args
        self.assertEqual((code, ledger["holdings"]["XLK"]["cost_price"]), (200, "210"))
        app.HealthHandler.do_DELETE(handler)
        code, ledger = handler._send_json.call_args.args
        self.assertEqual((code, ledger["holdings"]), (200, {}))
        app.HealthHandler.do_DELETE(handler)
        code, payload = handler._send_json.call_args.args
        self.assertEqual((code, payload["error"]), (400, "该成交记录不存在。"))

    def test_dashboard_flags_actions_due_today(self):
        now = at("2026-12-01", "08:00")
        intra = {"signals": [
            {"plan_date": "2026-12-01", "bias": "多", "grade": "A", "setup_type": "关键位回踩", "status": "等待入场"},
            {"plan_date": "2026-12-01", "bias": "多", "grade": "C", "setup_type": "关键位回踩", "status": "观察"},
            {"plan_date": "2026-12-02", "bias": "多", "grade": "A", "setup_type": "关键位回踩", "status": "等待入场"},
            {"plan_date": "2026-12-01", "bias": "多", "grade": "A", "setup_type": "开盘区间突破ORB", "status": "等待入场"},
        ]}
        swing = {"signals": [
            {"date": "2026-11-30", "action_signal": "突破买入"},
            {"date": "2026-11-30", "action_signal": "观望"},
            {"date": "2026-11-27", "action_signal": "突破买入"},
        ]}
        ndx = {"picks": [
            {"close": 100, "entry_zone": "99-101"},
            {"close": 110, "entry_zone": "99-101"},
        ]}
        info = app._annotate_today_actions(
            intra, swing, ndx, {"risk_config": {"disabled_setups": ["开盘区间突破ORB"]}}, now)
        self.assertEqual((info["date"], info["trading_day"]), ("2026-12-01", True))
        self.assertEqual([row["action_today"] for row in intra["signals"]], [True, False, False, False])
        self.assertEqual([row["action_today"] for row in swing["signals"]], [True, False, False])
        self.assertEqual([row["action_today"] for row in ndx["picks"]], [True, False])
        self.assertTrue(app._in_buy_zone(99, "99-101"))
        self.assertFalse(app._in_buy_zone(None, "99-101"))

    def test_legacy_paper_history_is_preserved_on_upgrade_and_pair_reset(self):
        self.conn.executescript("""
            CREATE TABLE portfolio_paper(id, capital_cents, cash_cents, started_on, last_signal_day, updated_at);
            INSERT INTO portfolio_paper VALUES(1,100000,100000,'2026-11-30','2026-11-30','');
            CREATE TABLE portfolio_paper_positions(ticker,qty,cost_price,last_price,last_day);
            CREATE TABLE portfolio_paper_trades(id,day,ticker,side,qty,price,amount_cents,reason);
        """)
        app._paper_portfolio_reset()
        payload = app._portfolio_payload({}, {})
        self.assertTrue(payload["paper"]["waiting"])
        self.assertEqual(payload["paper_accounts"]["legacy"]["equity_cents"], 100000)

    def test_database_runs_in_wal_mode(self):
        self.assertEqual(self.conn.execute("PRAGMA journal_mode").fetchone()[0].lower(), "wal")

    def test_fee_upgrade_preserves_fills_and_reprices_unfilled_plan_once(self):
        self.data["XLK"][MON]["close"] = 161.85
        self.data["XLK"]["2026-12-01"]["close"] = 101
        with patch.object(fees, "FIRST_OFFICIAL_DAY", "2099"), patch.object(d7.funds, "FIRST_OFFICIAL_DAY", "2099"):
            self.tick(MON, "16:21")
            self.tick("2026-12-01", "09:31")
            self.tick("2026-12-01", "16:21")
        old = self.view("2026-12-01", "16:30")
        self.assertEqual(old["pending"]["plan"]["fee_schedule"], "legacy")
        before_open = at("2026-12-02", "07:00")
        with patch.object(d7.funds.dt, "datetime", wraps=dt.datetime) as clock:
            clock.now.return_value = before_open
            app.init_ops_tables()
            app.init_ops_tables()
        new = self.view("2026-12-02", "08:00")
        self.assertEqual(new["history"][1]["fill"], old["history"][1]["fill"])
        self.assertEqual(new["pending"]["plan"]["fee_schedule"], fees.ARCA_SCHEDULE)
        self.assertEqual(new["history"][0]["plan_notice"], "pending")
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM double7_budget_revisions").fetchone()[0], 1)

    def test_open_and_close_including_holiday_and_half_day(self):
        self.tick(TUE, "16:21")
        self.assertEqual(self.view()["held"], "CASH")
        self.assertEqual(self.view()["pending"]["buy"], "VOO")
        self.tick(WED, "09:30")
        self.assertEqual(self.view()["held"], "CASH")
        self.tick(WED, "09:31")
        self.assertEqual(self.view()["held"], "VOO")
        self.tick(WED, "16:19")
        self.assertIsNone(self.view()["pending"])
        self.tick(WED, "16:20")
        self.assertEqual(self.view()["pending"]["due"], FRI)
        self.tick("2026-11-26", "12:00")
        self.tick(FRI, "09:31")
        self.assertEqual(self.view()["held"], "XLK")
        self.tick(FRI, "13:19")
        self.assertIsNone(self.view()["pending"])
        self.tick(FRI, "13:20")
        self.assertEqual(self.view()["pending"]["buy"], "VOO")
        self.tick(MON, "09:31")
        self.tick(MON, "09:32")
        view = self.view()
        self.assertEqual(view["held"], "VOO")
        self.assertEqual(len(view["history"]), 3)
        self.assertEqual(self.send.call_count, 6)
        for row in view["history"]:
            self.assertEqual((row["plan_notice"], row["fill_notice"]), ("sent", "sent"))
        self.assertEqual(
            self.send.call_args.args,
            (
                "Double 7 · 开盘模拟成交",
                [
                    MON
                    + " 美东开盘 · 卖出 XLK 93 股 × $106.9465 = $9,946.02，买入 VOO 16 股 × $610.3050 = $9,764.88",
                    "费用 $2.28 · 余款 $210.07",
                ],
            ),
        )

    def test_no_retroactive_initialization_or_partial_fill(self):
        self.tick(WED, "12:00")
        self.assertFalse(self.view()["history"])
        self.tick(WED, "16:21")
        self.assertEqual(self.view()["pending"]["buy"], "XLK")
        self.tick(FRI, "09:31")
        self.tick(FRI, "13:21")
        self.data["VOO"][MON]["open"] = 0
        with self.assertRaisesRegex(ValueError, "缺少有效开盘价"):
            self.tick(MON, "09:31")
        view = self.view()
        self.assertEqual(view["held"], "XLK")
        self.assertIsNone(view["pending"]["sell_open"])
        self.assertIsNone(view["history"][0]["fill_notice"])
        self.data["VOO"][MON]["open"] = 611
        self.tick(MON, "10:00")
        self.assertEqual(self.view()["history"][0]["buy_open"], 611)

    def test_restart_replays_every_close_and_marks_old_fills(self):
        self.tick(TUE, "16:21")
        self.conn.close()
        self.conn = app.double7_db()
        self.addCleanup(self.conn.close)
        self.tick(MON, "10:00")
        view = self.view()
        self.assertEqual(view["held"], "VOO")
        self.assertListEqual([r["due"] for r in view["history"]], [MON, FRI, WED])
        self.assertEqual(view["history"][0]["plan_notice"], "expired")
        self.assertEqual(sum(c.args[0].endswith("补记") for c in self.send.call_args_list), 2)
        self.assertEqual(self.send.call_count, 4)
        self.tick(MON, "11:00")
        self.assertEqual(self.send.call_count, 4)

    def test_failed_push_retries_independently_without_reexecution(self):
        self.send.side_effect = ["failed", "sent"]
        self.tick(TUE, "16:20")
        self.assertEqual(self.view()["history"][0]["plan_notice"], "failed")
        self.assertEqual(d7.next_run(self.conn, at(TUE, "16:21")), int(at(TUE, "16:23").timestamp()))
        self.tick(TUE, "16:22")
        self.assertEqual(self.send.call_count, 1)
        self.tick(TUE, "16:23")
        self.assertEqual(self.view()["history"][0]["plan_notice"], "sent")
        self.assertEqual(len(self.view()["history"]), 1)

    def test_reference_rule_ties_trend_and_incomplete_input(self):
        self.assertEqual(d7.decision("VOO", [98] * 193 + [110] * 7)[4], "XLK")
        self.assertEqual(d7.decision("XLK", [98] * 193 + [110] * 7)[4], "VOO")
        self.assertEqual(d7.decision("VOO", [110] * 200)[4], "VOO")
        with self.assertRaises(ValueError):
            d7.decision("VOO", [100] * 199)
        del self.data["XLK"][TUE]
        with self.assertRaises(KeyError):
            self.tick(TUE, "16:21")
        self.assertFalse(self.view()["history"])

    def test_delayed_feed_never_substitutes_later_or_premarket_open(self):
        day = dt.date.fromisoformat(WED)
        opening = d7.regular_bounds(day)[0]
        expected = {"date": WED, "ts": opening, "open": 107.0}
        other = [{**expected, "ts": opening - 900}, {**expected, "ts": opening + 900}]
        with (
            patch.object(d7, "fetch_intraday_15m_bars", return_value=(other, "alpaca:sip")),
            patch.object(d7, "fetch_yahoo_ohlcv", side_effect=[[expected], other]),
        ):
            self.assertEqual(d7.live_open("XLK", day, opening), ({WED: expected}, "yahoo 09:30"))
            with self.assertRaisesRegex(ValueError, "等待 XLK"):
                d7.live_open("XLK", day, opening)

    def test_api_and_existing_notification_transport(self):
        handler = Mock()
        handler.path = "/api/run/double7"
        clock = Mock(wraps=dt)
        clock.datetime.now.side_effect = lambda zone: at(TUE, "16:21").astimezone(zone)
        app._save_app_config({"imessage_enabled": True, "imessage_target": "fixture"})
        with (
            patch.object(app, "dt", clock),
            patch.object(
                d7,
                "fetch_daily_1y",
                return_value=([dict(row, date=day) for day, row in self.data["XLK"].items()], "fixture"),
            ),
            patch.object(app, "send_imessage", return_value=(True, "ok", 1)) as sender,
        ):
            app.HealthHandler.do_POST(handler)
            self.assertEqual(handler._send_json.call_args.args[0], 200)
            self.assertEqual(sender.call_count, 1)
            app.HealthHandler.do_POST(handler)
            sender.assert_called_once()
        handler.path = "/api/double7"
        app.HealthHandler.do_GET(handler)
        status, value = handler._send_json.call_args.args
        self.assertEqual(status, 200)
        self.assertEqual(value["history"][0]["trigger"], "manual")
        self.assertTrue(value["imessage_enabled"])
        self.assertEqual(value["last_run"]["status"], "ok")
        self.assertEqual(app.read_log_page("pushes", {})["items"][0]["status"], "ok")
        self.assertIn('class="strategy-guide" id="rule-double7"', app.DASHBOARD_HTML)

    def test_executed_spy_position_survives_upgrade_and_sells_at_its_own_price(self):
        self.data["SPY"] = {d: {"open": 610, "close": 600} for d in self.data["VOO"]}
        self.data["VOO"][WED]["close"] = 300
        self.data["VOO"][FRI]["open"] = 310
        self.data["XLK"][WED]["close"] = 118
        with self.conn:
            self.conn.execute("UPDATE double7_model_change SET first_day='2099-01-01'")
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        historical_fill = self.view()["history"][0]["fill"]
        self.assertEqual(historical_fill["buy"], "SPY")
        with self.conn:
            self.conn.execute("DROP TABLE double7_model_change")
            self.conn.execute("ALTER TABLE double7_marks RENAME TO test_old_marks")
            self.conn.execute("CREATE TABLE double7_marks(day TEXT PRIMARY KEY,spy REAL NOT NULL,xlk REAL NOT NULL)")
            self.conn.execute("INSERT INTO double7_marks SELECT day,base_close,xlk FROM test_old_marks")
            self.conn.execute("DROP TABLE test_old_marks")
        with patch.object(d7.funds.dt, "datetime", wraps=dt.datetime) as clock:
            clock.now.return_value = at(WED, "10:00")
            d7.initialize(self.conn)
        d7.initialize(self.conn)
        self.assertEqual(self.conn.execute("SELECT first_day FROM double7_model_change").fetchone()[0], WED)
        self.assertEqual(self.view()["history"][0]["fill"], historical_fill)
        self.assertIsNone(self.view()["pending"])
        self.assertEqual(self.view()["held"], "SPY")
        self.tick(WED, "16:21")
        view = self.view()
        self.assertEqual(view["account"]["market_cents"], 16 * 60000)
        self.assertEqual((view["pending"]["sell"], view["pending"]["buy"]), ("SPY","VOO"))
        self.assertEqual(view["pending"]["plan"]["buy_ref"], 300)
        self.tick(FRI, "09:31")
        self.tick(FRI, "09:32")
        view = self.view()
        self.assertEqual((view["held"],view["account"]["qty"]), ("VOO", 32))
        self.assertEqual(view["history"][1]["fill"]["buy"], "SPY")
        self.assertEqual(self.send.call_count, 4)
        self.assertIn("买入 VOO", self.send.call_args.args[1][0])

    def prepare_november_spy_plan(self):
        # Snapshot shown in the dashboard: $20,000 cash, 27 SPY at $733.2865.
        self.conn.execute("UPDATE double7_model_change SET first_day='2099-01-01'")
        self.data["SPY"] = {day: {"open": 735, "close": 732.92} for day in self.data["VOO"]}
        self.data["XLK"][MON]["close"] = 161.85
        self.data["VOO"][MON]["close"] = 672.84
        with patch.object(d7.funds, "CAPITAL_CENTS", 2_000_000):
            self.tick(MON, "22:39")
        old = self.view()["pending"]["plan"]
        self.assertEqual((old["buy"], old["buy_qty"], old["buy_cents"]), ("SPY", 27, 1979874))
        self.conn.execute("UPDATE double7_model_change SET first_day='2026-12-01'")
        self.conn.execute("DROP TABLE double7_orders_20k")
        self.conn.commit()
        # Use the same plain SQLite connection as production startup.
        app.init_ops_tables()
        return old

    def test_sent_unfilled_spy_plan_is_repriced_renotified_and_filled_in_voo(self):
        old = self.prepare_november_spy_plan()
        tuesday = "2026-12-01"
        view = self.view(tuesday, "07:00")
        self.assertEqual((view["held"], view["pending"]["buy"], view["last_check"]["target"]), ("CASH", "VOO", "VOO"))
        self.assertEqual(view["last_check"]["reason"], "首次建立 VOO 基础仓位")
        self.assertIsNone(view["pending"]["plan"])
        self.assertEqual(view["history"][0]["plan_notice"], "pending")
        self.assertEqual(view["next_run"], at(tuesday, "07:00").isoformat())
        audit = self.conn.execute("SELECT * FROM double7_plan_revisions").fetchone()
        self.assertEqual(json.loads(audit["previous_plan"]), old)
        self.assertEqual(audit["previous_notice_status"], "sent")
        self.data["VOO"][MON]["close"] = 0
        with self.assertRaisesRegex(ValueError, "VOO"):
            self.tick(tuesday, "07:00")
        d7.deliver(self.conn, at(tuesday, "07:00"), self.send)
        self.assertEqual(self.send.call_count, 1)
        self.assertIsNone(self.view()["pending"]["plan"])
        self.data["VOO"][MON]["close"] = 672.84
        self.tick(tuesday, "07:03")
        plan = self.view()["pending"]["plan"]
        self.assertEqual((plan["buy"], plan["buy_qty"], plan["buy_cents"], plan["cash_after"]),
                         ("VOO", 14, 942447, 57451))
        self.assertIn("更正", self.send.call_args.args[0])
        self.assertIn("原买入 SPY 计划已撤销", self.send.call_args.args[1][0])
        self.assertIn("买入 VOO 14 股", self.send.call_args.args[1][0])
        d7.initialize(self.conn)
        self.tick(tuesday, "08:00")
        self.assertEqual(self.send.call_count, 2)
        self.data["VOO"][tuesday]["open"] = 700
        self.tick(tuesday, "09:31")
        self.tick(tuesday, "09:32")
        final = self.view()
        self.assertEqual((final["held"], final["account"]["qty"]), ("VOO", 14))
        self.assertEqual(final["history"][0]["revised_from"], "SPY")
        self.assertEqual(final["history"][0]["fill"]["buy_ref"], 700)
        self.assertEqual(self.send.call_count, 3)

    def test_overdue_unfilled_spy_plan_uses_voo_open_without_stale_plan_push(self):
        self.prepare_november_spy_plan()
        tuesday = "2026-12-01"
        self.data["VOO"][tuesday]["open"] = 0
        with self.assertRaisesRegex(ValueError, "VOO"):
            self.tick(tuesday, "09:31")
        self.assertEqual(self.view()["held"], "CASH")
        self.data["VOO"][tuesday]["open"] = 680
        self.tick(tuesday, "09:34")
        row = self.view()["history"][0]
        self.assertEqual((row["fill"]["buy"], row["fill"]["buy_qty"]), ("VOO", 14))
        self.assertEqual((row["plan_notice"], row["fill_notice"]), ("expired", "sent"))
        self.assertEqual(self.send.call_count, 2)
        self.assertIn("开盘模拟成交", self.send.call_args.args[0])
        self.assertIn("原买入 SPY 计划已撤销", self.send.call_args.args[1][0])

    def test_missed_close_uses_voo_when_next_trading_day_is_upgrade_day(self):
        # Wednesday's close was missed; Friday (after Thanksgiving) is the first VOO open.
        self.conn.execute("UPDATE double7_model_change SET first_day=?", (FRI,))
        self.data["SPY"] = self.data["VOO"]
        self.data["XLK"][TUE]["close"] = 101
        self.data["XLK"][WED]["close"] = 120
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        self.assertEqual(self.view()["held"], "XLK")
        del self.data["SPY"]
        self.tick(FRI, "08:00")
        pending = self.view()["pending"]
        self.assertEqual((pending["signal_day"], pending["due"], pending["sell"], pending["buy"]),
                         (WED, FRI, "XLK", "VOO"))
        self.assertIsNotNone(pending["plan"]["sell_ref"])

    def test_manual_execution_cannot_overlap_scheduled_execution(self):
        handler = Mock()
        handler.path = "/api/run/double7"
        with app.DOUBLE7_LOCK:
            app.HealthHandler.do_POST(handler)
        self.assertEqual(handler._send_json.call_args.args[0], 409)
        self.assertEqual(self.view()["held"], "CASH")

    def test_incomplete_primary_close_window_falls_back_as_a_whole(self):
        rows = [{"date": day, "open": 10, "close": 10} for day in (TUE, WED)]
        with (
            patch.object(d7, "fetch_daily_1y", return_value=([rows[0]], "alpaca:sip")),
            patch.object(d7, "fetch_yahoo_ohlcv", return_value=rows),
        ):
            bars, source = d7.fetch_series("XLK", dt.date.fromisoformat(TUE), dt.date.fromisoformat(WED))
        self.assertEqual(source, "yahoo")
        self.assertEqual(set(bars), {TUE, WED})

    def test_budget_plan_gap_resizing_and_cash_reconciliation(self):
        self.data["VOO"][TUE]["close"] = 580
        self.tick(TUE, "16:21")
        opening = self.view()
        self.assertEqual(opening["account"]["cash_cents"], 1_000_000)
        self.assertEqual(opening["pending"]["plan"]["buy_qty"], 17)
        self.tick(WED, "09:31")
        view = self.view()
        fill = view["history"][0]["fill"]
        self.assertEqual((fill["buy_qty"], fill["buy_cents"], fill["buy_fee"]), (16, 976488, 100))
        self.assertEqual(view["account"]["cash_cents"], 23412)
        self.assertEqual(view["account"]["equity_cents"], 16 * 61000 + 23412)
        self.tick(WED, "16:21")
        self.assertEqual(self.view()["pending"]["plan"]["sell_qty"], 16)
        self.tick(FRI, "09:31")
        row = self.view()["history"][0]["fill"]
        self.assertEqual(row["cash_before"], fill["cash_after"])
        self.assertEqual(row["sell_fee"], 105)
        self.assertEqual(
            row["cash_after"],
            row["cash_before"] + row["sell_cents"] - row["sell_fee"] - row["buy_cents"] - row["buy_fee"],
        )
        self.assertGreaterEqual(row["cash_after"], 100)

    def test_capital_upgrade_replays_fills_and_corrects_only_pending_plan(self):
        self.data["VOO"][TUE]["close"] = 600
        self.data["VOO"][WED]["close"] = 600
        with patch.object(d7.funds, "CAPITAL_CENTS", 2_000_000):
            self.tick(TUE, "16:21")
            self.tick(WED, "09:31")
            self.tick(WED, "16:21")
            old = self.view()
        self.assertEqual(old["account"]["qty"], 32)
        self.conn.execute("DROP TABLE double7_orders_20k")  # Pre-upgrade schema.
        self.conn.commit()
        app.init_ops_tables()
        view = self.view()
        account = view["account"]
        self.assertEqual((account["initial_cents"], account["qty"], account["cash_cents"]),
                         (1_000_000, 16, 23412))
        self.assertEqual(account["pnl_cents"], 16 * 60000 + 23412 - 1_000_000)
        self.assertEqual(view["pending"]["plan"]["sell_qty"], 16)
        self.assertEqual(view["history"][0]["plan_notice"], "pending")
        self.assertTrue(view["history"][1]["resized_fill"])
        self.assertEqual(view["history"][1]["fill_notice"], "sent")
        archived = self.conn.execute("SELECT * FROM double7_orders_20k WHERE phase='fill'").fetchone()
        for field, value in old["history"][1]["fill"].items():
            self.assertEqual(archived[field], value)
        self.tick(WED, "16:22")
        self.assertEqual(self.send.call_count, 4)
        self.assertIn("更正", self.send.call_args.args[0])
        self.assertIn("本金调整为 $10,000", self.send.call_args.args[1][0])
        app.init_ops_tables()
        self.tick(WED, "16:23")
        self.assertEqual(self.send.call_count, 4)
        self.tick(FRI, "09:31")
        self.assertEqual(self.send.call_count, 5)
        fill = self.view()["history"][0]["fill"]
        self.assertEqual((fill["sell_qty"], fill["cash_before"]), (16, 23412))

    def test_zero_share_order_does_not_invent_a_position_or_commission(self):
        self.tick(TUE, "16:21")
        self.data["VOO"][WED]["open"] = 30000
        self.tick(WED, "09:31")
        view = self.view()
        self.assertEqual(view["held"], "CASH")
        self.assertEqual(view["account"]["cash_cents"], 1_000_000)
        self.assertEqual(view["history"][0]["fill"]["buy_fee"], 0)
        self.assertIn("现金不足", self.send.call_args.args[1][0])
        self.tick(WED, "16:21")
        self.assertEqual(self.view()["pending"]["sell"], "CASH")
        self.tick(FRI, "09:31")
        self.assertEqual(self.view()["held"], "XLK")

    def test_split_doubles_sale_quantity_and_restores_the_session_price_on_backfill(self):
        self.tick(WED, "16:21")  # Initial XLK order.
        self.tick(FRI, "09:31")
        original = self.view()["account"]["qty"]
        self.tick(FRI, "13:21")
        self.data["XLK"][MON]["open"] = 53.5
        with patch.object(
            d7.funds, "fetch_splits", side_effect=lambda s: [(MON, 2, 1)] if s == "XLK" else []
        ):
            self.tick(MON, "09:31")
        row = self.view()["history"][0]["fill"]
        self.assertEqual(row["sell_qty"], original * 2)
        self.assertEqual(row["sell_ref"], 53.5)
        self.assertEqual(d7.funds.day_price(self.conn, "XLK", 53.5, FRI, MON), 107)

    def test_legacy_fills_and_pending_plan_rebuilt_once_without_reissuing_notices(self):
        self.tick(TUE, "16:21")
        self.tick(WED, "09:31")
        self.tick(WED, "16:21")
        before = self.view()
        self.assertEqual(self.send.call_count, 3)
        with self.conn:
            self.conn.execute("DELETE FROM double7_orders")
            self.conn.execute("DELETE FROM double7_marks")
        self.assertTrue(self.view()["account"]["restoring"])
        self.tick(WED, "16:22")
        restored = self.view()
        self.assertEqual(restored["account"]["cash_cents"], before["account"]["cash_cents"])
        self.assertEqual(restored["history"][1]["fill"], before["history"][1]["fill"])
        self.assertEqual(restored["pending"]["plan"], before["pending"]["plan"])
        self.assertEqual(self.send.call_count, 3)
        self.tick(FRI, "09:31")
        self.tick(FRI, "09:32")
        self.assertEqual(self.send.call_count, 4)
        self.assertEqual(self.view()["history"][0]["fill"]["sell_qty"], 16)
