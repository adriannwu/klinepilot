"""User-facing strategy names. Tab IDs, research keys and account IDs stay stable."""
import re

TAB_NAMES = {
    "balanced": "双引擎 · 均衡",
    "leveraged": "双引擎 · 杠杆",
    "triple": "三引擎 · 海龟组合",
    "dual": "双引擎 · 子账户汇总",
    "double7": "Double 7 · 科技轮动",
    "a3": "Double 7 A3 · 1×",
    "a3_2x": "Double 7 A3 · 2×",
    "monthly_mom": "核心卫星 · 月度动量",
    "portfolio": "核心卫星 · 周度轮动",
    "donchian": "纯海龟突破 · 20 日",
    "donchian_core40": "VOO 核心＋海龟突破",
    "picks": "纳指 100 · 选股池",
    "intraday": "核心 12 · 日内",
    "swing": "核心 12 · 波段",
}

WEEKLY_ACCOUNT_NAMES = {
    "top5": TAB_NAMES["portfolio"] + "（原版轮换）",
    "buffer": TAB_NAMES["portfolio"] + "（前 8 留仓观察版）",
}


# Keep the historical variants distinct when several accounts share one workspace tab.
RESEARCH_NAMES = {
    "combo_50_50": TAB_NAMES["balanced"],
    "combo_2x_mm": TAB_NAMES["leveraged"],
    "d7_xlk": TAB_NAMES["double7"],
    "d7_a3_1x": TAB_NAMES["a3"],
    "d7_a3_2x": TAB_NAMES["a3_2x"],
    "cs_weekly_60_40": TAB_NAMES["portfolio"],
    "mm_ew_40_60": TAB_NAMES["monthly_mom"] + "（等权）",
    "mm_invvol_40_60": TAB_NAMES["monthly_mom"] + "（波动率倒数）",
    "donchian_20": TAB_NAMES["donchian"],
    "donchian_core40": TAB_NAMES["donchian_core40"],
    "core12_swing": TAB_NAMES["swing"],
    "core12_intraday": TAB_NAMES["intraday"],
    "ndx_unified": TAB_NAMES["picks"] + "（四策略共振 v1）",
    "ndx_unified_v2": TAB_NAMES["picks"] + "（双因子共振 v2）",
    "ndx_pullback": "纳指 100 · 趋势回踩",
    "bottom_reversal": "纳指 100 · 底部反转",
    "rs_mom_100": "卫星动量 · 周度轮动",
    "VOO": "持有 VOO（基准）",
    "QQQ": "持有 QQQ（基准）",
}


def is_retired(metrics, strategy_key):
    return metrics.get(strategy_key, {}).get("tier") == "X"


def render_names(template, metrics=None):
    def retired_badge(match):
        if is_retired(metrics or {}, match[1]):
            return ' <span class="badge b-neg">已淘汰</span>'
        return ""

    template = re.sub(r"\{\{retired:([a-z0-9_]+)\}\}", retired_badge, template)
    return re.sub(r"\{\{strategy:([a-z0-9_]+)\}\}", lambda match: TAB_NAMES[match[1]], template)
