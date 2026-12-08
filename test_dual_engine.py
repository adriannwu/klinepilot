import unittest

import dual_engine as de


class DualEngineTests(unittest.TestCase):
    def test_combines_sleeves_and_flags_drift(self):
        a3 = {"account": {"initial_cents": 1_000_000, "equity_cents": 1_800_000, "held": "QLD",
                          "mark_day": "2026-12-02", "mark_basis": "收盘"}}
        mm = {"models": {"monthly_ew": {"equity_cents": 1_000_000, "capital_cents": 1_000_000,
                                         "positions": [{"ticker": "VOO"}, {"ticker": "NVDA"}, {"ticker": "SHY"}]}}}
        out = de.build(a3, mm, None)
        c = out["combined"]
        self.assertEqual(c["equity_cents"], 2_800_000)
        self.assertEqual(c["a3_weight_pct"], 64.29)
        self.assertTrue(c["needs_rebalance"])
        self.assertEqual(c["rebalance_cents"], -400_000)
        self.assertIn("NVDA", out["mm"]["detail"])

    def test_waits_when_sleeve_missing(self):
        out = de.build({"account": {"restoring": True}}, {}, None)
        self.assertTrue(out["waiting"])
        self.assertIsNone(out["combined"])

    def test_compare_rows_from_report(self):
        report = {"metrics_10y": {"combo_2x_mm": {"label": "x", "end_usd": 1, "cagr_pct": 2, "max_dd_pct": 3,
                                                   "sharpe_2": 1, "calmar": 1}},
                  "bootstrap_5y_4regimes": {"B_baseline": {"strategies": {"combo_2x_mm": {"cagr_p50": 19.97}}}}}
        out = de.build({}, {}, report)
        self.assertEqual(out["compare"][0]["base_p50"], 19.97)


if __name__ == "__main__":
    unittest.main()
