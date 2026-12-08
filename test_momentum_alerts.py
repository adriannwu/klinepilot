import datetime as dt
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import momentum_alerts as momentum


def at(day, clock):
    return dt.datetime.fromisoformat(day + "T" + clock).replace(tzinfo=momentum.NY)


class MomentumTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "market.db"
        self.send = Mock(return_value="sent")
        self.quotes = {}
        self.plan = {"day": "2026-11-25", "marks": {"XYZ": [101, 98]},
                     "candidates": [{"ticker": "XYZ", "entry_zone": "99-102", "stop_loss": 95}]}

    def scan(self, now, price=None, stale=0):
        if price is not None:
            self.quotes["XYZ"] = {"t": (now - dt.timedelta(minutes=stale)).isoformat(), "p": price}
        with closing(sqlite3.connect(self.db)) as conn, patch.object(momentum, "last_trades", return_value=self.quotes):
            conn.row_factory = sqlite3.Row
            momentum.initialize(conn)
            return momentum.advance(conn, self.plan, self.send, clock=lambda tz: now.astimezone(tz))

    def test_actual_buy_then_stop_after_leaving_pool_including_restart(self):
        day = "2026-11-27"  # Black Friday after a market holiday, early close
        self.scan(at(day, "10:00"), 103)
        self.scan(at(day, "10:15"), 100, stale=10)
        self.send.assert_not_called()
        self.scan(at(day, "10:30"), 100)
        self.scan(at(day, "10:45"), 100)
        self.send.assert_called_once_with("动量信号", ["买入 XYZ $100.00 · 止损 $95.00"])
        self.plan["candidates"] = []
        self.scan(at(day, "11:00"), 94)
        self.scan(at(day, "11:15"), 93)
        self.assertEqual(self.send.call_count, 2)
        self.send.assert_called_with("动量信号", ["卖出 XYZ $94.00 · 触及硬止损"])

    def test_ema_only_after_session_close_and_failed_delivery_retries_once(self):
        day = "2026-11-27"
        self.send.return_value = "failed"
        self.assertFalse(self.scan(at(day, "12:00"), 101))
        self.send.return_value = "sent"
        self.scan(at(day, "12:15"), 101)
        self.scan(at(day, "12:30"), 100)
        self.assertEqual(self.send.call_count, 2)
        self.plan.update(day=day, marks={"XYZ": [97, 98]})
        self.scan(at(day, "12:45"), 100)
        self.scan(at(day, "13:10"))
        self.assertEqual(self.send.call_count, 2)
        self.scan(at(day, "13:20"))
        self.scan(at(day, "13:35"))
        self.assertEqual(self.send.call_count, 3)
        self.send.assert_called_with("动量信号", ["卖出 XYZ $97.00 · 收盘跌破 EMA20"])

    def test_no_entries_off_hours_stale_plan_or_after_exit(self):
        day = "2026-11-27"
        self.scan(at("2026-11-26", "10:00"), 101)
        self.scan(at(day, "09:29"), 101)
        self.scan(at(day, "09:30"), 101, stale=1)
        self.scan(at(day, "14:00"), 101)
        self.scan(at("2026-11-30", "10:00"), 101)
        self.send.assert_not_called()
        self.scan(at(day, "10:00"), 101)
        self.scan(at(day, "10:30"), 94)
        self.scan(at(day, "10:45"), 100)
        self.assertEqual(self.send.call_count, 2)

    def test_stale_failed_buy_is_never_delivered_after_close(self):
        day = "2026-11-27"
        self.send.return_value = "failed"
        self.scan(at(day, "12:50"), 100)
        self.send.return_value = "sent"
        self.scan(at(day, "13:21"))
        self.assertEqual(self.send.call_count, 1)

    def test_multiple_touches_share_one_delivery(self):
        now = at("2026-11-27", "11:00")
        self.plan["candidates"].append({**self.plan["candidates"][0], "ticker": "ABC"})
        self.quotes["ABC"] = {"p": 99, "t": now.isoformat()}
        self.scan(now, 101)
        self.send.assert_called_once_with("动量信号", ["买入 XYZ $101.00 · 止损 $95.00", "买入 ABC $99.00 · 止损 $95.00"])
