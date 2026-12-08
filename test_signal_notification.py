"""Exercise iMessage signal digests with temporary files and a mocked sender."""
import datetime as dt
import json
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import container_scheduler as scheduler
import watch_intraday as watch


class SignalNotificationTests(unittest.TestCase):
    def test_daily_keeps_candidate_lists_on_dashboard(self):
        with TemporaryDirectory() as directory:
            base = Path(directory)

            def run(script, *, trigger_source, batch_id):
                self.assertEqual(trigger_source, "schedule")
                common = {"stop_loss": 90, "target_1": 120, "target_2": 125, "signal_batch_id": batch_id}
                if script == "fetch_kline_signals.py":
                    plan = {**common, "ticker": "SPY", "bias": "多", "grade": "A", "rr_ratio": 2,
                            "entry_zone": "99-101", "setup_type": "关键位回踩", "trigger_rule": "回踩"}
                    file, data = "latest_signals.json", {"signals": [plan, {**plan, "ticker": "OLD", "signal_batch_id": "old"}]}
                elif script == "swing_strategy.py":
                    signal = {**common, "ticker": "QQQ", "action_signal": "突破买入", "buy_zone": "99-101",
                              "trailing_exit_rule": "回落退出"}
                    file, data = "latest_swing_signals.json", {"signals": [signal, {**signal, "ticker": "WAIT", "action_signal": "观望"}]}
                else:
                    file, data = "latest_ndx100_picks.json", {"momentum_plan": {"day": scheduler.double7.last_close(dt.datetime.now(watch.NY)).isoformat()}, "signal_batch_id": batch_id, "picks": [{"ticker": "AAPL", "matched_strategies": ["RS-Momentum", "NDX-Pullback"]}, {"ticker": "NVDA", "strategy_id": "Donchian-20"}]}
                (base / file).write_text(json.dumps(data), encoding="utf-8")
                return True

            with patch.multiple(scheduler, DATA_DIR=base, APP_CONFIG_PATH=base/"app_config.json", WATCHLIST_PATH=base/"watchlist.json"), \
                 patch.object(scheduler, "_run_script", side_effect=run), \
                 patch.object(scheduler, "send_imessage", return_value=(True, "OK", 12)) as sender:
                scheduler.init_ops_tables()
                scheduler._save_app_config({"imessage_enabled": True, "imessage_target": "fixture"})
                self.assertTrue(scheduler.run_daily_pipeline("schedule"))
                sender.assert_not_called()
                self.assertEqual(scheduler.read_log_page("pushes", {})["items"], [])
                self.assertTrue((base / "latest_ndx100_picks.json").is_file())

    def test_board_link_persists_and_applies_to_test_and_real_messages(self):
        url = "https://fixture.example.ts.net:8443/"
        with TemporaryDirectory() as directory, patch.multiple(scheduler, DATA_DIR=Path(directory),
                APP_CONFIG_PATH=Path(directory) / "app_config.json"), patch.object(
                scheduler, "send_imessage", return_value=(True, "ok", 1)) as sender:
            scheduler.init_ops_tables()
            scheduler._save_app_config({"imessage_enabled": True, "imessage_target": "fixture",
                                        "tailscale_dashboard_url": url})
            self.assertEqual(scheduler._load_app_config()["tailscale_dashboard_url"], url)
            for key, title in (("d7_xlk", "Double 7 模拟成交"), ("ndx_unified_v2", "动量信号")):
                self.assertEqual(scheduler.send_signal_digest(key, title, ["内容"]), "sent")
                sender.assert_called_with("fixture", f"[KLP] {title}\n内容\n{url}", "", "")
            handler = Mock(path="/api/config/test-imessage")
            for body, content, link in [({}, "iMessage 测试", url),
                                        ({"message": "连通测试", "tailscale_dashboard_url": url+"board"}, "连通测试", url+"board")]:
                handler._read_json_body.return_value = body
                scheduler.HealthHandler.do_POST(handler)
                sender.assert_called_with("fixture", f"[KLP] {content}\n{link}", "", "")
                self.assertEqual(handler._send_json.call_args.args[0], 200)
            for invalid in ["javascript:alert(1)", "http://localhost:8899", "https://token@host/", "http://host.docker.internal:9911/imessage"]:
                with self.assertRaises(ValueError):
                    scheduler._save_app_config({"tailscale_dashboard_url": invalid})
            self.assertEqual(scheduler._load_app_config()["tailscale_dashboard_url"], url)
            scheduler._save_app_config({"tailscale_dashboard_url": ""})
            scheduler.send_signal_digest("donchian_20", "开盘计划", ["内容"])
            sender.assert_called_with("fixture", "[KLP] 开盘计划\n内容", "", "")

    def test_empty_and_disabled_skip_and_failure_is_saved(self):
        with patch.object(scheduler, "_load_app_config", return_value={"imessage_enabled": False}) as config, \
             patch.object(scheduler, "send_imessage", return_value=(False, "relay down", 40)) as sender, \
             patch.object(scheduler, "record_push_log") as log:
            scheduler.send_signal_digest("ndx_unified_v2", "入选信号", ["SPY"])
            config.return_value = {"imessage_enabled": True, "imessage_target": "fixture"}
            scheduler.send_signal_digest("ndx_unified_v2", "入选信号", [])
            sender.assert_not_called()
            scheduler.send_signal_digest("donchian_20", "触及止损", ["SPY 止损"])
            sender.assert_called_once()
            self.assertEqual(log.call_args.args[-3:], ("failed", 40, "relay down"))

    def test_retired_signals_skip_delivery_even_if_an_active_strategy_uses_the_same_symbol(self):
        cfg = {"imessage_enabled": True, "imessage_target": "fixture"}
        with patch.object(scheduler, "_load_app_config", return_value=cfg), \
             patch.object(scheduler, "send_imessage", return_value=(True, "ok", 1)) as sender, \
             patch.object(scheduler, "record_push_log") as log:
            for strategy_key in ("core12_intraday", "core12_swing"):
                self.assertEqual(scheduler.send_signal_digest(strategy_key, "买入信号", ["SPY"]), "disabled")
            sender.assert_not_called()
            log.assert_not_called()
            self.assertEqual(scheduler.send_signal_digest("ndx_unified_v2", "买入信号", ["SPY"]), "sent")
            sender.assert_called_once()
            with patch.dict(scheduler.STRATEGY_METRICS, {"ndx_unified_v2": {"tier": "X"}}):
                self.assertEqual(scheduler.send_signal_digest("ndx_unified_v2", "买入信号", ["SPY"]), "disabled")
            sender.assert_called_once()

    def test_watcher_logs_current_session_touch_without_sending_retired_digest(self):
        day = "2026-11-27"
        now = dt.datetime(2026, 11, 27, 11, tzinfo=watch.NY)
        plan = {"ticker": "SPY", "plan_date": day, "entry_zone": "99-101", "stop_loss": 90,
                "target_1": 110, "target_2": 120, "grade": "A"}
        old = {**plan, "ticker": "OLD", "plan_date": "2026-11-25"}
        with patch.object(sys, "argv", ["watch_intraday", "--once"]), \
             patch.object(watch, "load_latest_plans", return_value=[plan, old]), \
             patch.object(watch, "fetch_live_price", return_value=(100, 99, "fixture")), \
             patch.object(watch, "fetch_latest_headline"), patch.object(watch, "load_env", return_value={}), \
             patch.object(watch, "log_alert") as alert, patch.object(watch, "send_macos_notification"), \
             patch.object(watch, "init_ops_tables"), patch.object(watch, "send_signal_digest", wraps=scheduler.send_signal_digest) as digest, \
             patch.object(scheduler, "_load_app_config", return_value={"imessage_enabled": True, "imessage_target": "fixture"}), \
             patch.object(scheduler, "send_imessage") as sender, \
             patch.object(watch.dt, "datetime", wraps=dt.datetime) as clock:
            clock.now.return_value = now
            self.assertEqual(watch.main(), 0)
            digest.assert_called_once_with("core12_intraday", "盘中触价", ["SPY 进入买区 · $100.00"])
            sender.assert_not_called()
            self.assertTrue(alert.called)
