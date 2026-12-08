#!/usr/bin/env python3
"""
KLinePilot（K线领航）— 全行业高流动性美股四策略共振选股扫描引擎（180 只标的 · 经 3 年 Alpaca SIP 样本外验证）
- 批量拉取 QQQ + 180 只高流动性美股（纳指 100 + 标普蓝筹与行业龙头）近 330 天 Alpaca SIP 日线（拆股复权，确保 SMA200 完整预热）
- 同时运行 4 套 3 年样本内外双正策略：
    1. RS-Momentum（截面动量 Top 5 · 主仓）：Close > EMA20 > SMA200、RSI<75、20D&60D 涨幅>0，按 0.5*60D+0.5*20D 选 Top 5；止损 2.0×ATR 或破 EMA20
    2. Donchian-20（海龟 20 日突破 · 进攻）：Close > SMA200、收盘创 20 日新高、量比≥1.2x；止损 2.0×ATR，10 日低点移动止盈（建议半仓风险）
    3. NDX-Pullback（趋势回踩 · S/A 两档）：Close > EMA20 > EMA50、RSI 45–68、跑赢 QQQ≥+0.3%、贴近 EMA20（≤1.5%/2.5%）、量比≥1.2x/1.0x
    4. Bottom-Reversal（右侧底部反转 · Stage1→2 筑底突破）：120D 深跌回撤≥15%、近 20 日至少 15 日在 EMA50 下方筑底、放量阳线（量比≥1.2x）站上 EMA50 且 MACD>0；止损 2.0×ATR，10 日低点移动止盈
- 自动合并多策略共振标的，附带 QQQ 大盘门控状态（EMA20 / EMA50 / SMA200）并保存至 data/latest_ndx100_picks.json
"""

import datetime as dt
import json
import os
from typing import Dict, List

from candidate_sources import OUTSIDE
from data_providers import load_env, signal_trigger_source
from exchange_calendar import NY, last_close
from ndx100_3y_lab import build_rich_indicators
from ndx100_backtest import (
    NDX100_TICKERS,
    TICKER_NAMES_ZH,
    UNIVERSE_TICKERS,
    fetch_batch_daily_1y,
)

from app_paths import BASE_DIR, DATA_DIR
NDX100_SET = set(NDX100_TICKERS)


def in_session_units(state, factor):
    # The scanner compares the price to $20 and rounds risk levels in contemporary cents.
    if not state or factor == 1:
        return state
    bar = state["bar"]
    keys = ("ema20", "ema50", "sma200", "atr14", "high_20d_prev", "low_10d_prev")
    return {
        **state,
        **{k: state[k] * factor for k in keys},
        **(
            {"high_120d_prev": state["high_120d_prev"] * factor}
            if "high_120d_prev" in state
            else {}
        ),
        "bar": {
            **bar,
            **({"open": bar["open"] * factor} if "open" in bar else {}),
            "close": bar["close"] * factor,
            "vwap": bar["vwap"] * factor,
            "volume": bar["volume"] / factor,
        },
    }


def scan_ndx100(env: Dict[str, str], *, portfolio=False, since=None, through=None) -> Dict:
    symbols = ["QQQ", "VOO", "SHY"] + UNIVERSE_TICKERS
    if portfolio:
        symbols = list(dict.fromkeys([*symbols, *OUTSIDE]))
    reference = through or dt.datetime.now(NY).date()
    gap = max(0, (reference - dt.date.fromisoformat(since)).days) if since else 0
    range_options = {"through": through} if through else {}
    bars_by_sym = fetch_batch_daily_1y(symbols, env, days_back=330 + gap, **range_options)
    qqq_ind_map = build_rich_indicators(bars_by_sym.get("QQQ") or [])
    if not qqq_ind_map:
        raise RuntimeError("未能获取足够的 QQQ 日 K 线数据（需 ≥210 根以预热 SMA200）")

    confirmed = (through or last_close(dt.datetime.now(NY))).isoformat()
    latest_date = max(d for d in qqq_ind_map if not through or d <= confirmed)
    states, closed_states = {}, {}
    history_days = sorted(d for d in qqq_ind_map if d <= confirmed)
    recent = {d:{} for d in history_days if d in history_days[-10:] or (since and d >= since)} if portfolio else {}
    for sym in UNIVERSE_TICKERS:
        history = build_rich_indicators(bars_by_sym.get(sym) or [])
        states[sym] = history.get(latest_date)
        for day, batch in recent.items():
            if day in history:
                batch[sym] = history[day]
        if confirmed in history:
            closed_states[sym] = history[confirmed]
    result = select_ndx100(latest_date, qqq_ind_map[latest_date], states, include_bottom_reversal=True)
    voo = bars_by_sym.get("VOO") or []
    if len(voo) >= 2 and voo[-1]["date"] == latest_date and voo[-2]["close"] > 0:
        result["core_quote"] = {"ticker": "VOO", "date": latest_date, "close": voo[-1]["close"],
                                "change_pct": round(100 * (voo[-1]["close"] / voo[-2]["close"] - 1), 2)}
    if confirmed in qqq_ind_map:
        q = qqq_ind_map[confirmed]
        ranked = result if confirmed == latest_date else select_ndx100(confirmed, q, closed_states)
        eligible = q["bar"]["close"] >= q["ema50"] and ranked["qqq"]["market_gate"] != "RED_HALT"
        result["momentum_plan"] = {
            "day": confirmed,
            "candidates": [
                {k: row[k] for k in ("ticker", "entry_zone", "stop_loss")}
                for row in ranked["by_strategy"]["RS-Momentum"] if eligible
            ],
            "marks": {sym: [st["bar"]["close"], st["ema20"]] for sym, st in closed_states.items()},
        }
    if portfolio:
        # Use actual contemporaneous prices for fills, including sessions before a split.
        try:
            from candidate_books import EXTRA_SYMBOLS
            raw_symbols = list(dict.fromkeys([*symbols, *EXTRA_SYMBOLS]))
            raw = fetch_batch_daily_1y(raw_symbols, env, days_back=max(22, gap + 3), adjustment="raw", **range_options)
        except (RuntimeError, OSError, ValueError) as exc:
            # Preserve the independent intraday scanner and make the failed source visible.
            result["_portfolio_market"] = {"error": "等待未复权日线 · " + type(exc).__name__}
            return result
        bars = {}
        for sym, history in raw.items():
            for b in history:
                if b["volume"] > 0 and 0 < b["low"] <= min(b["open"], b["close"]) <= max(b["open"], b["close"]) <= b["high"]:
                    bars.setdefault(b["date"], {})[sym] = {k: b[k] for k in ("open", "low", "close")}
        signals = {}
        for day, batch in recent.items():
            daily = bars.get(day, {})
            if through:
                batch = {sym: state for sym, state in batch.items() if sym in daily}
            if "VOO" not in daily or not batch or batch.keys() - daily.keys():
                continue
            # Indicators are split-adjusted. Apply the contemporary price basis before
            # the scanner's price floor, stop rounding and ranking.
            original = {}
            for sym, st in batch.items():
                factor = daily[sym]["close"] / st["bar"]["close"]
                if abs(factor - 1) > .001:
                    st = in_session_units(st, factor)
                original[sym] = st
            if not original:
                continue
            q = qqq_ind_map[day]
            sel_day = select_ndx100(day, q, original)
            signals[day] = {
                "day": day,
                "ranking": sel_day["rs_ranking"],
                "donchian_ranking": sel_day["donchian_ranking"],
                "gate": q["bar"]["close"] > q["sma200"],
                "core_close": daily["VOO"]["close"],
                "below_ema": [s for s, st in original.items() if st["bar"]["close"] < st["ema20"]],
                "below_low10": [s for s, st in original.items() if st["bar"]["close"] < st["low_10d_prev"]],
                "covered": list(original),
                "universe": list(UNIVERSE_TICKERS),
            }
        # Per-session returns keep retrospective split adjustments out of archived month endpoints.
        returns = {}
        from exchange_calendar import previous_day
        previous = {day: previous_day(dt.date.fromisoformat(day)).isoformat() for day in recent}
        for sym in ("VOO", *UNIVERSE_TICKERS, *OUTSIDE):
            history = bars_by_sym.get(sym, [])
            for prior, bar in zip(history, history[1:]):
                day = bar["date"]
                if previous.get(day) == prior["date"] and prior["close"] > 0 and bar["close"] > 0:
                    returns.setdefault(day, {})[sym] = bar["close"]/prior["close"] - 1
        result["_portfolio_market"] = {"confirmed": confirmed, "signals": signals, "bars": bars, "research_returns": returns}
    return result


def select_ndx100(latest_date: str, q: Dict, states: Dict, *, include_bottom_reversal: bool = False) -> Dict:
    """Rank one session. The frozen three-rule replay uses the original candidate pool."""
    qqq_close = q["bar"]["close"]
    qqq_ema20 = q["ema20"]
    qqq_ema50 = q["ema50"]
    qqq_sma200 = q["sma200"]
    qqq_chg = q["chg_1d"]

    if qqq_close <= qqq_sma200:
        market_gate = "RED_HALT"
        market_gate_label = "熊市防守门控（QQQ 跌破 SMA200 牛熊线，暂停主动多头开仓，闲置资金停泊 SHY）"
        suggested_scale = 0.0
    elif qqq_close < qqq_ema20 and qqq_chg < -1.0:
        market_gate = "RED_HALT"
        market_gate_label = "大盘熔断暂停（QQQ 低于 EMA20 且跌超 1%，暂停新开仓）"
        suggested_scale = 0.25
    elif qqq_close < qqq_ema50:
        market_gate = "CAUTION"
        market_gate_label = "中期偏弱谨慎（QQQ 低于 EMA50，动量/海龟按规则待收复 EMA50 或减半仓 0.5x）"
        suggested_scale = 0.5
    elif qqq_close < qqq_ema20:
        market_gate = "CAUTION"
        market_gate_label = "短线震荡谨慎（QQQ 低于 EMA20 但守住 EMA50，建议 0.5x 仓位）"
        suggested_scale = 0.5
    else:
        market_gate = "OPEN"
        market_gate_label = "多头正常（QQQ 站稳 EMA20 与 EMA50 上方，主力双因子 1.0x 正常执行）"
        suggested_scale = 1.0

    rs_cands: List[Dict] = []
    donchian_cands: List[Dict] = []
    pullback_picks: List[Dict] = []
    bottom_cands: List[Dict] = []
    near_miss: List[Dict] = []
    scanned_count = 0

    for sym, st in states.items():
        if not st:
            continue
        scanned_count += 1
        b = st["bar"]
        c = b["close"]
        ema20, ema50, sma200 = st["ema20"], st["ema50"], st["sma200"]
        atr14, rsi14 = st["atr14"], st["rsi14"]
        avg_dv20, vol_ratio = st["avg_dv20"], st["vol_ratio"]
        rs_diff = st["chg_1d"] - qqq_chg
        dist_ema20_pct = (c - ema20) / ema20 * 100.0 if ema20 > 0 else 99.0
        day_dv = b["volume"] * b["vwap"]

        if c < 20.0 or avg_dv20 < 1e8 or atr14 <= 0.01:
            continue

        common = {
            "ticker": sym,
            "name_zh": TICKER_NAMES_ZH.get(sym, ""),
            "is_ndx100": sym in NDX100_SET,
            "universe": "NDX100" if sym in NDX100_SET else "EXTENDED",
            "date": latest_date,
            "close": round(c, 2),
            "change_pct": round(st["chg_1d"], 2),
            "rs_vs_qqq": round(rs_diff, 2),
            "chg_20d": round(st["chg_20d"], 2),
            "chg_60d": round(st["chg_60d"], 2),
            "volume": round(b["volume"], 0),
            "dollar_volume": round(day_dv, 2),
            "vol_ratio": round(vol_ratio, 2),
            "vwap": round(b["vwap"], 2),
            "ema20": round(ema20, 2),
            "ema50": round(ema50, 2),
            "sma200": round(sma200, 2),
            "dist_ema20_pct": round(dist_ema20_pct, 2),
            "rsi_14": round(rsi14, 1),
            "atr_14": round(atr14, 2),
            "vol_20d": round(float(st.get("vol_20d", 2.0)), 3),
        }

        # 1. RS-Momentum（截面动量领涨龙头）
        if c > ema20 > sma200 and rsi14 < 75.0 and st["chg_20d"] > 0 and st["chg_60d"] > 0:
            mom_score = round(st["chg_60d"] * 0.5 + st["chg_20d"] * 0.5, 2)
            stop_loss = round(c - 2.0 * atr14, 2)
            risk_sh = round(max(c - stop_loss, 0.01), 2)
            rs_cands.append(
                {
                    **common,
                    "strategy_id": "RS-Momentum",
                    "strategy_label": "截面动量 Top5（主仓）",
                    "tier": "M",
                    "tier_label": "动量龙头",
                    "score": mom_score,
                    "entry_zone": f"{round(max(ema20, c - 0.3 * atr14), 2):.2f}-{round(c * 1.005, 2):.2f}",
                    "entry_mid": round(c, 2),
                    "stop_loss": stop_loss,
                    "risk_per_share": risk_sh,
                    "stop_pct": round(risk_sh / c * 100.0, 2),
                    "target_1": round(c + 2.0 * risk_sh, 2),
                    "target_2": round(c + 3.5 * risk_sh, 2),
                    "horizon": "5–10交易日（每周轮动）",
                    "rule_summary": f"60D({st['chg_60d']:+.1f}%)+20D({st['chg_20d']:+.1f}%) 动量领涨；硬止损 {stop_loss:.2f}(2×ATR)，收盘跌破 EMA20({ema20:.2f}) 离场",
                }
            )

        # 2. Donchian-20（海龟 20 日通道突破：C > EMA20 > SMA200 + 放量破前高）
        if c > ema20 > sma200 and c > st["high_20d_prev"] and vol_ratio >= 1.2:
            d_score = round((st["chg_60d"] - q["chg_60d"]) * 0.3 + vol_ratio * 1.5, 2)
            stop_loss = round(c - 2.0 * atr14, 2)
            risk_sh = round(max(c - stop_loss, 0.01), 2)
            low_10d = round(st["low_10d_prev"], 2)
            donchian_cands.append(
                {
                    **common,
                    "strategy_id": "Donchian-20",
                    "strategy_label": "海龟20日突破（主力）",
                    "tier": "D",
                    "tier_label": "海龟突破",
                    "score": d_score,
                    "low_10d": low_10d,
                    "entry_zone": f"{round(st['high_20d_prev'], 2):.2f}-{round(c * 1.005, 2):.2f}",
                    "entry_mid": round(c, 2),
                    "stop_loss": stop_loss,
                    "risk_per_share": risk_sh,
                    "stop_pct": round(risk_sh / c * 100.0, 2),
                    "target_1": round(c + 2.0 * risk_sh, 2),
                    "target_2": round(c + 4.0 * risk_sh, 2),
                    "horizon": "10–30交易日（趋势追踪）",
                    "rule_summary": f"站稳EMA20({ema20:.2f})且放量({vol_ratio:.2f}x)突破20日高点({st['high_20d_prev']:.2f})；硬止损 {stop_loss:.2f}(2×ATR)，收盘破10日低点({low_10d:.2f})或EMA20离场",
                }
            )

        # 3. NDX-Pullback（趋势回踩 S/A 两档）
        if c > ema20 > ema50:
            missing = []
            if not (45.0 <= rsi14 <= 68.0):
                missing.append(f"RSI={rsi14:.1f}(需45–68)")
            if dist_ema20_pct > 2.5:
                missing.append(f"距EMA20={dist_ema20_pct:.2f}%(需≤2.5%)")
            if c < b["vwap"] * 0.995:
                missing.append("收盘低于VWAP")
            if rs_diff < 0.3:
                missing.append(f"相对QQQ={rs_diff:+.2f}%(需≥+0.3%)")
            if vol_ratio < 1.0:
                missing.append(f"量比={vol_ratio:.2f}x(需≥1.0x)")

            p_score = round(rs_diff * 1.5 + min(vol_ratio, 3.0) * 1.2 + max(0.0, 2.5 - dist_ema20_pct), 2)
            if not missing:
                is_s = (dist_ema20_pct <= 1.5) and (vol_ratio >= 1.2)
                stop_mult = 1.5 if is_s else 2.0
                entry_lo = round(max(ema20, c - 0.5 * atr14), 2)
                entry_hi = round(c * 1.003, 2)
                entry_mid = round((entry_lo + entry_hi) / 2.0, 2)
                stop_loss = round(entry_mid - stop_mult * atr14, 2)
                risk_sh = round(max(entry_mid - stop_loss, 0.01), 2)
                pullback_picks.append(
                    {
                        **common,
                        "strategy_id": "NDX-Pullback",
                        "strategy_label": "趋势回踩（低回撤）",
                        "tier": "S" if is_s else "A",
                        "tier_label": "S级狙击" if is_s else "A级回踩",
                        "score": p_score,
                        "entry_zone": f"{entry_lo:.2f}-{entry_hi:.2f}",
                        "entry_mid": entry_mid,
                        "stop_loss": stop_loss,
                        "risk_per_share": risk_sh,
                        "stop_pct": round(risk_sh / entry_mid * 100.0, 2),
                        "target_1": round(entry_mid + 1.8 * risk_sh, 2),
                        "target_2": round(entry_mid + 3.0 * risk_sh, 2),
                        "horizon": "3–10交易日",
                        "rule_summary": f"回踩 {entry_lo:.2f}-{entry_hi:.2f} 分批入场；止损 {stop_loss:.2f}({stop_mult}×ATR)；1.8R减半移保本，破 EMA20({ema20:.2f}) 离场",
                    }
                )
            elif len(missing) <= 2:
                near_miss.append(
                    {
                        "ticker": sym,
                        "name_zh": TICKER_NAMES_ZH.get(sym, ""),
                        "is_ndx100": sym in NDX100_SET,
                        "close": round(c, 2),
                        "change_pct": round(st["chg_1d"], 2),
                        "rs_vs_qqq": round(rs_diff, 2),
                        "dist_ema20_pct": round(dist_ema20_pct, 2),
                        "vol_ratio": round(vol_ratio, 2),
                        "rsi_14": round(rsi14, 1),
                        "missing": "；".join(missing),
                        "score": p_score,
                    }
                )

        # 4. Bottom-Reversal（右侧底部反转：Stage1→Stage2 筑底放量突破 EMA50）
        high_120d_prev = st.get("high_120d_prev") or 0.0
        dd120 = (c - high_120d_prev) / high_120d_prev * 100.0 if high_120d_prev > 0 else 0.0
        if include_bottom_reversal and dd120 <= -15.0 and (st.get("below_ema50_cnt20") or 0) >= 15 and c > ema50 and c > b["open"] and (st.get("macd_hist") or 0.0) > 0 and vol_ratio >= 1.2:
            b_score = round(abs(dd120) * 0.2 + vol_ratio * 2.0 + rs_diff * 0.5, 2)
            stop_loss = round(c - 2.0 * atr14, 2)
            risk_sh = round(max(c - stop_loss, 0.01), 2)
            low_10d = round(st["low_10d_prev"], 2)
            bottom_cands.append(
                {
                    **common,
                    "strategy_id": "Bottom-Reversal",
                    "strategy_label": "底部反转突破（右侧筑底）",
                    "tier": "R",
                    "tier_label": "底部反转",
                    "score": b_score,
                    "entry_zone": f"{round(max(ema50, c - 0.3 * atr14), 2):.2f}-{round(c * 1.005, 2):.2f}",
                    "entry_mid": round(c, 2),
                    "stop_loss": stop_loss,
                    "risk_per_share": risk_sh,
                    "stop_pct": round(risk_sh / c * 100.0, 2),
                    "target_1": round(c + 2.0 * risk_sh, 2),
                    "target_2": round(c + 3.5 * risk_sh, 2),
                    "horizon": "10–30交易日（底部反转）",
                    "rule_summary": f"120D回撤({dd120:.1f}%)筑底后放量({vol_ratio:.2f}x)阳线突破EMA50({ema50:.2f})且MACD>0；硬止损 {stop_loss:.2f}(2×ATR)，收盘破10日低点({low_10d:.2f})离场",
                }
            )

    rs_ranked = sorted(rs_cands, key=lambda x: -x["score"])
    rs_top = rs_ranked[:5]
    donchian_ranked = sorted(
        donchian_cands,
        key=lambda x: (-round(x["chg_60d"] * 0.5 + x["chg_20d"] * 0.5, 2), -x["score"], x["ticker"]),
    )
    donchian_top = donchian_ranked[:5]
    pullback_top = sorted(pullback_picks, key=lambda x: (0 if x["tier"] == "S" else 1, -x["score"]))[:8]
    bottom_top = sorted(bottom_cands, key=lambda x: -x["score"])[:5]
    near_miss.sort(key=lambda x: (len(x["missing"]), -x["score"]))

    # v2 主力共振精选池：仅合并 RS-Momentum + Donchian-20 且要求 QQQ > SMA200 门控
    merged_map: Dict[str, Dict] = {}
    if qqq_close > qqq_sma200:
        for item in donchian_top + rs_top:
            sym = item["ticker"]
            if sym not in merged_map:
                merged_map[sym] = {
                    **item,
                    "matched_strategies": [item["strategy_id"]],
                    "matched_labels": [item["tier_label"]],
                    "resonance_count": 1,
                }
            else:
                m = merged_map[sym]
                if item["strategy_id"] not in m["matched_strategies"]:
                    m["matched_strategies"].append(item["strategy_id"])
                    m["matched_labels"].append(item["tier_label"])
                    m["resonance_count"] += 1
                    m["stop_loss"] = max(m["stop_loss"], item["stop_loss"])
                    m["rule_summary"] = m["rule_summary"] + " ｜ " + item["rule_summary"]

    unified_picks = list(merged_map.values())
    for u in unified_picks:
        if u["resonance_count"] >= 2:
            u["priority"] = 1
            u["priority_label"] = f"{u['resonance_count']}策略共振 · 优先"
        elif u["strategy_id"] == "Donchian-20":
            u["priority"] = 2
            u["priority_label"] = "海龟20日突破 · 主力"
        else:
            u["priority"] = 2
            u["priority_label"] = "动量主仓 Top5"

    unified_picks.sort(key=lambda x: (x["priority"], -x["resonance_count"], -(x["chg_60d"] * 0.5 + x["chg_20d"] * 0.5), -x["score"]))

    generated_at = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    trigger_source = signal_trigger_source()
    for row in (*unified_picks, *rs_top, *donchian_top, *pullback_top, *bottom_top, *near_miss[:8]):
        row["selected_at"] = generated_at
        row["trigger_source"] = trigger_source

    return {
        "generated_at": generated_at,
        "trigger_source": trigger_source,
        "signal_batch_id": os.environ.get("ORBIT_SIGNAL_BATCH"),
        "strategy": "双因子主力共振（RS-Momentum + Donchian-20）+ Pullback/Bottom 观察池",
        "as_of_date": latest_date,
        "scanned_count": scanned_count,
        "qqq": {
            "close": round(qqq_close, 2),
            "ema20": round(qqq_ema20, 2),
            "ema50": round(qqq_ema50, 2),
            "sma200": round(qqq_sma200, 2),
            "change_pct": round(qqq_chg, 2),
            "market_gate": market_gate,
            "market_gate_label": market_gate_label,
            "suggested_scale": suggested_scale,
        },
        "rs_ranking": [{"ticker": p["ticker"], "score": p["score"], "stop_loss": p["stop_loss"]} for p in rs_ranked],
        "donchian_ranking": [
            {
                "ticker": p["ticker"],
                "score": round(p["chg_60d"] * 0.5 + p["chg_20d"] * 0.5, 2),
                "d_score": p["score"],
                "close": p["close"],
                "chg_20d": p["chg_20d"],
                "chg_60d": p["chg_60d"],
                "vol_ratio": p["vol_ratio"],
                "rsi_14": p["rsi_14"],
                "ema20": p["ema20"],
                "low_10d": p["low_10d"],
                "stop_loss": p["stop_loss"],
                "vol_20d": p["vol_20d"],
            }
            for p in donchian_ranked
        ],
        "counts": {
            "total_unique": len(unified_picks),
            "ndx100_picks": sum(1 for x in unified_picks if x.get("is_ndx100")),
            "extended_picks": sum(1 for x in unified_picks if not x.get("is_ndx100")),
            "resonance": sum(1 for x in unified_picks if x["resonance_count"] >= 2),
            "rs_momentum": len(rs_top),
            "donchian_20": len(donchian_top),
            "pullback": len(pullback_top),
            "bottom_reversal": len(bottom_top),
        },
        "s_count": sum(1 for x in pullback_top if x["tier"] == "S"),
        "a_count": sum(1 for x in pullback_top if x["tier"] == "A"),
        "picks": unified_picks,
        "by_strategy": {
            "RS-Momentum": rs_top,
            "Donchian-20": donchian_top,
            "NDX-Pullback": pullback_top,
            "Bottom-Reversal": bottom_top,
        },
        "near_miss": near_miss[:8],
    }


def main() -> int:
    env = load_env()
    print(f"[INFO] 正在扫描四策略共振矩阵（{len(UNIVERSE_TICKERS)} 只高流动性美股 + QQQ）...")
    from satellite_paper import next_required
    from candidate_books import earliest_research_gap, next_required as candidate_since
    dates = (next_required(DATA_DIR / "market_review.db"), candidate_since(DATA_DIR), earliest_research_gap(DATA_DIR))
    res = scan_ndx100(env, portfolio=True, since=min((d for d in dates if d), default=None))
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    market = DATA_DIR / "core_satellite_market.json"
    staging = market.with_suffix(".tmp")
    payload = res.pop("_portfolio_market")
    if "error" in payload:
        res["portfolio_error"] = payload["error"]
    staging.write_text(json.dumps(payload), encoding="utf-8")
    staging.replace(market)
    out_path = DATA_DIR / "latest_ndx100_picks.json"
    out_path.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    c = res["counts"]
    q = res["qqq"]
    print(f"[OK] 日期={res['as_of_date']} | 已扫={res['scanned_count']}只 | QQQ={q['close']}({q['change_pct']:+.2f}%, EMA50={q['ema50']}) [{q['market_gate']}]")
    print(f"[OK] 入选合计={c['total_unique']}只（共振={c['resonance']} | RS-Momentum={c['rs_momentum']} | Donchian-20={c['donchian_20']} | Pullback={c['pullback']} | Bottom-Reversal={c['bottom_reversal']}）")
    for p in res["picks"]:
        tags = "+".join(p["matched_strategies"])
        print(f"  [{p['priority_label']}] {p['ticker']:5s} ({tags}) 收={p['close']:7.2f}({p['change_pct']:+.2f}%) 60D={p['chg_60d']:+.1f}% 量比={p['vol_ratio']:.2f}x 买区={p['entry_zone']} 止损={p['stop_loss']}")
    print(f"[DONE] 已保存至 {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
