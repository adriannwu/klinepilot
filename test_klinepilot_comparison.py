import json
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import Mock, patch

import container_scheduler as app


class ComparisonReportTests(unittest.TestCase):
    def test_clean_install_serves_offline_demo(self):
        handler = Mock(path="/comparison-standalone")
        with tempfile.TemporaryDirectory() as root, patch.object(app, "DATA_DIR", Path(root)):
            app.HealthHandler.do_GET(handler)
        status, html = handler._send_html.call_args.args
        self.assertEqual(status, 200)
        self.assertIn("合成演示数据", html)
        self.assertIn('id="yearly-returns"', html)
        match = re.search(r'<script id="dual-start-data" type="application/json">(.*?)</script>', html, re.S)
        data = json.loads(match.group(1))
        self.assertEqual(data["source"], "synthetic-demo")
        for cohort in (data["start_2005"], data["start_2016"]):
            for curve in cohort["strategies"].values():
                self.assertEqual(curve["nav_cents"][0], 1_000_000)
                self.assertEqual(len(curve["nav_cents"]), len(cohort["days"]))
                self.assertEqual(curve["end_usd"], curve["nav_cents"][-1] / 100)

    def test_local_report_takes_precedence(self):
        handler = Mock(path="/comparison-standalone")
        with tempfile.TemporaryDirectory() as root, patch.object(app, "DATA_DIR", Path(root)):
            local = Path(root) / "reports" / "klinepilot_comparison.html"
            local.parent.mkdir()
            local.write_text("<p>local report</p>", encoding="utf-8")
            app.HealthHandler.do_GET(handler)
        handler._send_html.assert_called_once_with(200, "<p>local report</p>")
