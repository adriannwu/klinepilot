import io
from email.message import Message
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import a3_review
import a3_weekly_ai as weekly
import ai_connections as ai


class AIConnectionsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.conn = sqlite3.connect(":memory:")
        self.addCleanup(self.conn.close)
        self.conn.row_factory = sqlite3.Row
        ai.initialize(self.conn)
        a3_review.initialize(self.conn)
        self.payload = dict(provider="deepseek", model="fixture-model", api_key="fixture-key")

    def test_settings_encryption_preservation_and_environment(self):
        with patch.dict(os.environ, {"ORBIT_AI_DEEPSEEK_API_KEY": "env-fixture"}):
            ai.save(self.conn, self.directory, self.payload)
            ai.save(self.conn, self.directory, dict(self.payload, model="new-model", api_key=""))
            public = weekly.public(self.conn, self.directory)
            self.assertEqual(len(public["connections"]), 8)
            self.assertNotIn("fixture-key", json.dumps(public))
            stored = self.conn.execute("SELECT encrypted_key FROM ai_connections").fetchone()[0]
            self.assertNotIn(b"fixture-key", stored)
            def resolved():
                return ai.settings(self.conn, self.directory, "deepseek", private=True)
            self.assertEqual(resolved()["api_key"], "fixture-key")
            (self.directory / ".ai-settings.key").unlink()
            self.assertFalse(resolved()["configured"])
            self.conn.execute("DELETE FROM ai_connections")
            self.assertEqual(resolved()["api_key"], "env-fixture")

    def test_settings_http_routes(self):
        import container_scheduler as app
        with patch.object(app, "DATA_DIR", self.directory):
            app.init_ops_tables()
            request = Mock(path="/api/ai/connections", headers=Message())
            request.headers["Content-Type"] = "application/json"
            request._read_json_body.return_value = self.payload
            app.HealthHandler.do_POST(request)
            self.assertEqual(request._send_json.call_args.args[0], 200)
            app.HealthHandler.do_GET(request)
            profile = request._send_json.call_args.args[1]["connections"][0]
            self.assertEqual(profile["key_status"], "已加密保存")
            self.assertNotIn("api_key", profile)
            request.path = "/api/ai/preference"
            request._read_json_body.return_value = {"provider":"deepseek", "automatic": True}
            app.HealthHandler.do_POST(request)
            self.assertEqual(request._send_json.call_args.args[0], 200)
            request.path = "/api/ai/reset"
            app.HealthHandler.do_POST(request)
            request.path = "/api/ai/connections"
            app.HealthHandler.do_GET(request)
            self.assertNotEqual(request._send_json.call_args.args[1]["connections"][0]["key_status"], "已加密保存")

    def test_draft_connection_and_report_probe_do_not_save(self):
        import container_scheduler as app
        with patch.object(app, "DATA_DIR", self.directory):
            app.init_ops_tables()
            request = Mock(path="/api/ai/test", headers=Message())
            request.headers["Content-Type"] = "application/json"
            request._read_json_body.return_value = dict(self.payload, model="deepseek-v4-flash")
            with patch.object(ai, "complete", return_value="OK") as complete:
                app.HealthHandler.do_POST(request)
                self.assertTrue(complete.call_args.kwargs["probe"])
                self.assertEqual(request._send_json.call_args.args[1]["model"], "deepseek-flash")
                request._read_json_body.return_value["report"] = True
                app.HealthHandler.do_POST(request)
                self.assertIn("引用", request._send_json.call_args.args[1]["error"])
                complete.return_value = "测试成功【T1】"
                app.HealthHandler.do_POST(request)
                self.assertTrue(request._send_json.call_args.args[1]["report"])
            with sqlite3.connect(self.directory / "a3_review.db") as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM ai_connections").fetchone()[0], 0)

    def test_http_400_diagnostic_and_flash_request(self):
        config = ai.test_settings(self.conn, self.directory, dict(self.payload, model="deepseek-flash"))
        error = ai.urllib.error.HTTPError("https://api.deepseek.com", 400, "Bad request", {},
                                         io.BytesIO(b'{"error":{"message":"Invalid model fixture-key"}}'))
        opener = Mock()
        opener.open.side_effect = error
        with patch.object(ai.urllib.request, "build_opener", return_value=opener):
            with self.assertRaisesRegex(ValueError, "HTTP 400.*deepseek-flash") as captured:
                ai.complete(config, "test", probe=True)
        self.assertNotIn("fixture-key", str(captured.exception))
        request = json.loads(opener.open.call_args.args[0].data)
        self.assertEqual(request["thinking"], {"type": "disabled"})

    def test_existing_flash_alias_uses_official_id_and_detects_reasoning_only(self):
        ai.save(self.conn, self.directory, self.payload)
        self.conn.execute("UPDATE ai_connections SET model='deepseek-v4-flash'")
        config = ai.settings(self.conn, self.directory, "deepseek", private=True)
        self.assertEqual(config["model"], "deepseek-flash")
        reply = {"choices": [{"message": {"content": None, "reasoning_content": "internal"},
                             "finish_reason": "stop"}]}
        opener = Mock()
        opener.open.return_value = io.BytesIO(json.dumps(reply).encode())
        with patch.object(ai.urllib.request, "build_opener", return_value=opener):
            with self.assertRaisesRegex(ValueError, "只返回推理内容"):
                ai.complete(config, "test")
        payload = json.loads(opener.open.call_args.args[0].data)
        self.assertEqual(payload["model"], "deepseek-flash")
        self.assertEqual(payload["thinking"], {"type": "disabled"})

    def test_profiles_edit_select_and_delete_independently(self):
        with patch.dict(os.environ, {"ORBIT_AI_DEEPSEEK_API_KEY": ""}):
            ai.save(self.conn, self.directory, self.payload)
            first = ai.save(self.conn, self.directory, dict(self.payload, create_profile=True,
                            name="分析", model="deepseek-flash"))
            second = ai.save(self.conn, self.directory, dict(self.payload, create_profile=True,
                             name="周报", model="deepseek-v4-pro", api_key="other-key"))
            ai.save(self.conn, self.directory, dict(self.payload, profile_id=first,
                    name="快速解读", model="deepseek-v4-pro", api_key=""))
            pref = dict(provider="deepseek", profile_id=second, automatic=True, trade_auto=True)
            weekly.preference(self.conn, self.directory, pref)
            state = weekly.public(self.conn, self.directory)
            self.assertEqual([p["label"] for p in state["profiles"]], ["快速解读", "周报"])
            self.assertEqual(state["profile_id"], second)
            selected = ai.selected_settings(self.conn, self.directory, "deepseek")
            self.assertEqual(selected["api_key"], "other-key")
            first_config = ai.test_settings(self.conn, self.directory,
                                           dict(self.payload, profile_id=first, api_key=""))
            self.assertEqual(first_config["api_key"], "fixture-key")
            draft = ai.test_settings(self.conn, self.directory,
                                    dict(self.payload, create_profile=True, api_key=""))
            self.assertFalse(draft["configured"])
            ai.delete(self.conn, {"profile_id": second})
            state = weekly.public(self.conn, self.directory)
            self.assertIsNone(state["profile_id"])
            self.assertFalse(state["automatic"])
            self.assertFalse(state["trade_auto"])
            self.assertEqual([p["profile_id"] for p in state["profiles"]], [first])
            self.assertEqual(ai.settings(self.conn, self.directory, "deepseek")["model"], "fixture-model")

    def test_protocols_and_allowed_endpoints(self):
        with self.assertRaises(ValueError):
            ai.save(self.conn, self.directory, dict(self.payload, provider="qwen", base_url="https://example.com"))
        for provider in ai.PROVIDERS:
            with self.subTest(provider=provider):
                ai.save(self.conn, self.directory, dict(self.payload, provider=provider))
                config = ai.settings(self.conn, self.directory, provider, private=True)
                reply = {"choices": [{"message": {"content": "OK"}, "finish_reason": "stop"}]}
                if provider == "claude":
                    reply = {"content": [{"type": "text", "text": "OK"}], "stop_reason": "end_turn"}
                raw = json.dumps(reply).encode()
                if provider == "qwen":
                    raw = b'data: {"choices":[{"delta":{"content":"OK"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n'
                opener = Mock()
                opener.open.return_value = io.BytesIO(raw)
                with patch.object(ai.urllib.request, "build_opener", return_value=opener):
                    self.assertEqual(ai.complete(config, "test"), "OK")
                request = opener.open.call_args.args[0]
                self.assertTrue(request.full_url.startswith(ai.PROVIDERS[provider][1]+"/"))
                self.assertIn("fixture-key", str(request.headers))
                self.assertNotIn(b"fixture-key", request.data)

    def test_week_end_cutoff_citations_and_duplicate_suppression(self):
        # Thanksgiving week ends at Friday's early close. The following Monday is incomplete.
        account = {"A3": {"held":"XLK", "equity":1001000}}
        for day in ("2026-11-25", "2026-11-27", "2026-11-30"):
            self.conn.execute("INSERT INTO a3_review_daily VALUES(?,?)", (day,json.dumps(account)))
        item = dict(day="2026-11-25",entry="2026-11-27",exit="2026-11-30",selected="XLK",
                    candidates={"XLK":30},returns={"XLK":67.89})
        self.conn.execute("INSERT INTO a3_review_entries VALUES(?,?)", (item["day"],json.dumps(item)))
        self.assertEqual(weekly.latest_week(self.conn), "2026-11-27")
        ai.save(self.conn, self.directory, self.payload)
        with patch.object(ai, "complete", return_value="summary 【D:2026-11-30】") as complete:
            weekly.generate(self.conn, self.directory, automatic=True)
            complete.assert_not_called()
            with self.assertRaisesRegex(ValueError, "引用"):
                weekly.generate(self.conn, self.directory)
            complete.return_value = "summary 【D:2026-11-27】"
            weekly.preference(self.conn, self.directory, dict(provider="deepseek", automatic=True))
            weekly.generate(self.conn, self.directory, automatic=True)
            weekly.generate(self.conn, self.directory)
            self.assertEqual(complete.call_count, 2)
            prompt = complete.call_args.args[1]
            self.assertNotIn("2026-11-30", prompt)
            self.assertNotIn("67.89", prompt)
            report, = weekly.reports(self.conn)
            self.assertEqual(report["cutoff"], "2026-11-27")
            self.assertEqual(report["model"], "fixture-model")
