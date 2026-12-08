"""Dual-engine view: 50% Double 7 A3 (2x L2) + 50% Monthly Momentum (40/60).

No separate ledger: it composes the two existing independent paper accounts
(data/a3_2x_review.db and data/monthly_momentum.db) into one portfolio view,
tracks drift against the 50/50 target and compares against backtest/forecast data.
"""

from strategy_names import RESEARCH_NAMES, TAB_NAMES

TARGET_A3 = 0.5
COMPARE_KEYS = ("combo_2x_mm", "d7_a3_2x", "mm_ew_40_60", "combo_50_50", "QQQ", "VOO")


def _sleeve(label, equity_cents, capital_cents, detail):
    return {
        "label": label,
        "equity_cents": equity_cents,
        "capital_cents": capital_cents,
        "pnl_cents": equity_cents - capital_cents,
        "return_pct": round((equity_cents / capital_cents - 1) * 100, 2) if capital_cents else 0.0,
        "detail": detail,
    }


def build(a3_dash: dict, mm_view: dict, report: dict | None) -> dict:
    account = (a3_dash or {}).get("account") or {}
    mm_model = ((mm_view or {}).get("models") or {}).get("monthly_ew") or {}

    a3_ready = bool(account) and not account.get("restoring") and account.get("equity_cents") is not None
    mm_ready = bool(mm_model) and mm_model.get("equity_cents") is not None

    a3_sleeve = mm_sleeve = None
    if a3_ready:
        held = account.get("held") or "CASH"
        a3_sleeve = _sleeve(
            TAB_NAMES["a3_2x"],
            account["equity_cents"],
            account["initial_cents"],
            f"当前持有 {held}" + (f"（{account.get('mark_day')} {account.get('mark_basis')}）" if account.get("mark_day") else ""),
        )
    if mm_ready:
        held = [p["ticker"] for p in mm_model.get("positions", []) if p["ticker"] not in ("VOO", "SHY")]
        mm_sleeve = _sleeve(
            RESEARCH_NAMES["mm_ew_40_60"],
            mm_model["equity_cents"],
            mm_model["capital_cents"],
            "卫星持仓 " + ("、".join(held) if held else "空仓（卫星泊 SHY）"),
        )

    combined = None
    if a3_sleeve and mm_sleeve:
        equity = a3_sleeve["equity_cents"] + mm_sleeve["equity_cents"]
        capital = a3_sleeve["capital_cents"] + mm_sleeve["capital_cents"]
        a3_w = a3_sleeve["equity_cents"] / equity if equity else 0.0
        drift = a3_w - TARGET_A3
        target_a3 = round(equity * TARGET_A3)
        combined = {
            "equity_cents": equity,
            "capital_cents": capital,
            "pnl_cents": equity - capital,
            "return_pct": round((equity / capital - 1) * 100, 2) if capital else 0.0,
            "a3_weight_pct": round(a3_w * 100, 2),
            "mm_weight_pct": round((1 - a3_w) * 100, 2),
            "drift_pct": round(drift * 100, 2),
            "rebalance_cents": target_a3 - a3_sleeve["equity_cents"],
            "needs_rebalance": abs(drift) > 0.10,
        }

    compare = []
    metrics = (report or {}).get("metrics_10y") or {}
    base = ((report or {}).get("bootstrap_5y_4regimes") or {}).get("B_baseline", {}).get("strategies", {})
    bear = ((report or {}).get("bootstrap_5y_4regimes") or {}).get("D_bear_y1", {}).get("strategies", {})
    for key in COMPARE_KEYS:
        m = metrics.get(key)
        if not m:
            continue
        compare.append({
            "key": key,
            "label": RESEARCH_NAMES.get(key, m["label"]),
            "end_usd": m["end_usd"],
            "cagr_pct": m["cagr_pct"],
            "max_dd_pct": m["max_dd_pct"],
            "sharpe": m["sharpe_2"],
            "calmar": m["calmar"],
            "first_5y_cagr": (m.get("first_5y") or {}).get("cagr_pct"),
            "last_5y_cagr": (m.get("last_5y") or {}).get("cagr_pct"),
            "crisis": m.get("crisis") or {},
            "base_p10": (base.get(key) or {}).get("cagr_p10"),
            "base_p50": (base.get(key) or {}).get("cagr_p50"),
            "base_mdd50": (base.get(key) or {}).get("mdd_p50"),
            "base_mdd90": (base.get(key) or {}).get("mdd_p90"),
            "base_loss": (base.get(key) or {}).get("prob_loss_pct"),
            "bear_p50": (bear.get(key) or {}).get("cagr_p50"),
            "bear_mdd90": (bear.get(key) or {}).get("mdd_p90"),
        })

    return {
        "target_a3_pct": TARGET_A3 * 100,
        "a3": a3_sleeve,
        "mm": mm_sleeve,
        "combined": combined,
        "compare": compare,
        "waiting": not (a3_sleeve and mm_sleeve),
    }
