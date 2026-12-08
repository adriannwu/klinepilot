"""Verify log cleanup through the handler with an isolated SQLite database."""

import datetime as dt
from io import BytesIO
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import container_scheduler as scheduler


class LogCleanupTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        patcher = patch.object(scheduler, "DATA_DIR", Path(temp.name))
        patcher.start()
        self.addCleanup(patcher.stop)
        scheduler.init_ops_tables()
        self.db = sqlite3.connect(Path(temp.name) / "market_review.db")
        self.addCleanup(self.db.close)
        self.now = dt.datetime(2026, 11, 30, 12, tzinfo=scheduler.TZ_JST)
        for age in (10, 24, 36, 120):
            stamp = (self.now - dt.timedelta(hours=age)).astimezone(dt.timezone.utc).isoformat()
            self.db.execute(
                "INSERT INTO push_delivery_log(channel,target,message,status,created_at) VALUES ('imessage','','','ok',?)",
                (stamp,),
            )
            self.db.execute(
                """INSERT INTO job_runs_log(job_type,trigger_source,status,started_at,finished_at,duration_ms)
                   VALUES ('scan','manual','ok',?,?,1000)""",
                ("2026-11-20T10:00:00Z", stamp),
            )
        self.db.commit()

    def post(self, kind, payload=None):
        handler = object.__new__(scheduler.HealthHandler)
        handler.path = f"/api/logs/{kind}/clear"
        data = json.dumps(payload).encode() if payload is not None else b""
        handler.headers = {"Content-Length": str(len(data))}
        handler.rfile = BytesIO(data)
        handler._send_json = Mock()
        with patch.object(scheduler.dt, "datetime", wraps=dt.datetime) as clock:
            clock.now.return_value = self.now
            handler.do_POST()
        return handler._send_json.call_args.args

    def ids(self, table):
        return [row[0] for row in self.db.execute(f"SELECT id FROM {table} ORDER BY id")]

    def get(self, kind, query):
        handler = object.__new__(scheduler.HealthHandler)
        handler.path = f"/api/logs/{kind}?{query}"
        handler._send_json = Mock()
        handler.do_GET()
        return handler._send_json.call_args.args

    def test_pages_remain_stable_when_new_logs_arrive(self):
        for i in range(40):
            self.db.execute(
                "INSERT INTO push_delivery_log(channel,target,message,status,created_at) VALUES ('imessage','','',?,'')",
                ("failed" if i % 2 else "ok",),
            )
            self.db.execute(
                """INSERT INTO job_runs_log(job_type,trigger_source,status,started_at,finished_at,duration_ms)
                   VALUES (?,'manual','ok','','',1)""", ("daily" if i % 2 else "scan",),
            )
        self.db.commit()
        for kind, filters in (("jobs", "job_type=scan"), ("pushes", "channel=imessage&status=ok")):
            with self.subTest(kind=kind):
                status, first = self.get(kind, filters + "&page=1")
                self.assertEqual((status, first["count"], first["total"], first["pages"]), (200, 10, 24, 3))
                if kind == "jobs":
                    self.db.execute("INSERT INTO job_runs_log(job_type,trigger_source,status,started_at,finished_at,duration_ms) VALUES ('scan','','ok','','',1)")
                else:
                    self.db.execute("INSERT INTO push_delivery_log(channel,target,message,status,created_at) VALUES ('imessage','','','ok','')")
                self.db.commit()
                query = f"{filters}&through_id={first['through_id']}&page="
                _, second = self.get(kind, query + "2")
                _, last = self.get(kind, query + "99")
                self.assertEqual((second["count"], last["page"], last["count"]), (10, 3, 4))
                ids = [r["id"] for page in (first, second, last) for r in page["items"]]
                self.assertEqual(ids, [*range(43, 4, -2), 4, 3, 2, 1])
                self.assertEqual(self.get(kind, filters + "&page=1")[1]["total"], 25)
                self.assertEqual(self.get(kind, filters + "&limit=13")[1]["count"], 13)

    def test_pagination_after_cleanup_and_invalid_inputs(self):
        self.post("pushes", {"scope": "all"})
        status, empty = self.get("pushes", "page=4&through_id=4")
        self.assertEqual((status, empty["items"], empty["total"], empty["page"], empty["pages"]), (200, [], 0, 1, 1))
        self.assertEqual(self.get("jobs", "page=1")[1]["total"], 4)
        for query in ("page=no", "page=0", "page=1&through_id=-1", "page=1&through_id=999999999999999999999"):
            self.assertEqual(self.get("jobs", query)[0], 400)

    def test_default_preserves_latest_day_and_cutoff(self):
        self.assertEqual(self.post("pushes"), (200, {"ok": True, "deleted": 2}))
        self.assertEqual(self.ids("push_delivery_log"), [1, 2])
        self.assertEqual(self.ids("job_runs_log"), [1, 2, 3, 4])

    def test_custom_scope_uses_job_finish_time_and_all_is_explicit(self):
        self.assertEqual(self.post("jobs", {"scope": "older", "days": 3}), (200, {"ok": True, "deleted": 1}))
        self.assertEqual(self.ids("job_runs_log"), [1, 2, 3])
        self.assertEqual(self.post("jobs", {"scope": "all"}), (200, {"ok": True, "deleted": 3}))
        self.assertEqual(self.ids("job_runs_log"), [])
        self.assertEqual(self.ids("push_delivery_log"), [1, 2, 3, 4])

    def test_invalid_filters_preserve_records(self):
        for value in (False, 0, -1, 1.5, "7", 10**15):
            self.assertEqual(self.post("pushes", {"scope": "older", "days": value})[0], 400)
        self.assertEqual(self.post("pushes", {"scope": "wrong"})[0], 400)
        self.assertEqual(self.ids("push_delivery_log"), [1, 2, 3, 4])
