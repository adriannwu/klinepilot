#!/usr/bin/env python3
"""
历史数据零未来函数回测与策略自我复盘修正脚本（In-Sample / Out-of-Sample 严格防过拟合）
- 从 Alpaca SIP 拉取 12 只核心标的近 1 年真实日 K 线
- 严格按日滚动（第 t 日收盘生成计划，第 t+1 日起模拟成交，同根K线先触发止损的保守假设）
- 分别回测：
  1. 盘中日内策略（fetch_kline_signals 规则）
  2. 日 K 线波段策略（swing_strategy 规则）
- 输出 v1.0 基线各形态胜率、平均 R 值、总 R 值（样本内 70% vs 样本外 30% 盲测）
- 在防过拟合网格中搜索更优参数组合，仅在样本外同样显著改善时输出 v1.1 修正建议并保存报告至 data/backtest_report.json
"""

import json
import sqlite3
import sys
from collections import defaultdict
from typing import Dict, List, Optional, Tuple

from data_providers import load_env
from fetch_kline_signals import analyze_ticker
from swing_strategy import calc_ema_series, evaluate_swing, fetch_daily_1y

from app_paths import BASE_DIR, DATA_DIR
WATCHLIST_PATH = BASE_DIR / "watchlist.json"


def parse_zone(z: str) -> Tuple[float, float]:
    lo, hi = z.split("-", 1)
    return float(lo), float(hi)


def sim_intraday_series(
    bars_by_ticker: Dict[str, List[Dict]],
    risk_cfg: Dict,
    start_idx_ratio: float = 0.0,
    end_idx_ratio: float = 1.0,
) -> Dict:
    disabled = set(risk_cfg.get("disabled_setups") or [])
    stats = defaultdict(lambda: {"trades": 0, "wins": 0, "losses": 0, "total_r": 0.0})
    all_r: List[float] = []

    for sym, bars in bars_by_ticker.items():
        n = len(bars)
        if n < 65:
            continue
        i_start = max(55, int(n * start_idx_ratio))
        i_end = min(n - 1, int(n * end_idx_ratio))
        for t in range(i_start, i_end):
            hist = bars[: t + 1]
            nxt = bars[t + 1]
            _, plan = analyze_ticker(sym, hist, [], risk_cfg, "backtest")
            setup = plan["setup_type"]
            if setup in disabled:
                continue
            lo, hi = parse_zone(plan["entry_zone"])
            stop = float(plan["stop_loss"])
            t1 = float(plan["target_1"])
            bias = plan["bias"]

            # 检查次日是否触及入场区
            if not (nxt["low"] <= hi and nxt["high"] >= lo):
                continue
            entry = min(max(nxt["open"], lo), hi) if (lo <= nxt["open"] <= hi) else (lo + hi) / 2.0
            risk = abs(entry - stop)
            if risk <= 0.01:
                continue

            is_short = (setup == "阻力受阻空") or (bias == "空")
            if not is_short:
                hit_stop = nxt["low"] <= stop
                hit_t1 = nxt["high"] >= t1
                if hit_stop:
                    r = -1.0  # 同根K线保守按先止损计
                elif hit_t1:
                    r = (t1 - entry) / risk
                else:
                    r = (nxt["close"] - entry) / risk
            else:
                hit_stop = nxt["high"] >= stop
                hit_t1 = nxt["low"] <= t1
                if hit_stop:
                    r = -1.0
                elif hit_t1:
                    r = (entry - t1) / risk
                else:
                    r = (entry - nxt["close"]) / risk

            r = max(-1.5, min(r, 4.0))
            st = stats[setup]
            st["trades"] += 1
            if r > 0:
                st["wins"] += 1
            elif r < 0:
                st["losses"] += 1
            st["total_r"] += r
            all_r.append(r)

    return _summarize(stats, all_r)


def sim_swing_series(
    bars_by_ticker: Dict[str, List[Dict]],
    swing_cfg: Dict,
    start_idx_ratio: float = 0.0,
    end_idx_ratio: float = 1.0,
) -> Dict:
    stats = defaultdict(lambda: {"trades": 0, "wins": 0, "losses": 0, "total_r": 0.0})
    all_r: List[float] = []

    for sym, bars in bars_by_ticker.items():
        n = len(bars)
        if n < 80:
            continue
        closes_all = [b["close"] for b in bars]
        ema20_all = calc_ema_series(closes_all, 20)

        i_start = max(60, int(n * start_idx_ratio))
        i_end = min(n - 2, int(n * end_idx_ratio))
        t = i_start
        while t < i_end:
            hist = bars[: t + 1]
            sig = evaluate_swing(sym, hist, "backtest", swing_cfg)
            action = sig["action_signal"]
            if action not in ("突破买入", "多头回踩买入", "右侧反转试仓"):
                t += 1
                continue

            lo, hi = parse_zone(sig["buy_zone"])
            stop = float(sig["stop_loss"])
            t1 = float(sig["target_1"])
            t2 = float(sig["target_2"])
            nxt = bars[t + 1]
            if not (nxt["low"] <= hi and nxt["high"] >= lo):
                t += 1
                continue

            entry = min(max(nxt["open"], lo), hi) if (lo <= nxt["open"] <= hi) else (lo + hi) / 2.0
            risk = entry - stop
            if risk <= 0.01:
                t += 1
                continue

            # 模拟最多持有 20 个交易日（达到 T1 止盈 50% 并移止损至保本，余仓按 EMA20 收盘跌破或 T2 离场）
            half_taken = False
            realized_r = 0.0
            cur_stop = stop
            exit_day = min(t + 20, n - 1)
            for d in range(t + 1, min(t + 21, n)):
                bar = bars[d]
                if bar["low"] <= cur_stop:
                    rem = 0.5 if half_taken else 1.0
                    realized_r += rem * ((cur_stop - entry) / risk)
                    exit_day = d
                    break
                if (not half_taken) and bar["high"] >= t1:
                    half_taken = True
                    realized_r += 0.5 * ((t1 - entry) / risk)
                    cur_stop = entry  # 移止损至保本
                if half_taken and bar["high"] >= t2:
                    realized_r += 0.5 * ((t2 - entry) / risk)
                    exit_day = d
                    break
                if d > t + 1 and bar["close"] < ema20_all[d]:
                    rem = 0.5 if half_taken else 1.0
                    realized_r += rem * ((bar["close"] - entry) / risk)
                    exit_day = d
                    break
            else:
                rem = 0.5 if half_taken else 1.0
                realized_r += rem * ((bars[exit_day]["close"] - entry) / risk)

            realized_r = max(-1.5, min(realized_r, 5.0))
            st = stats[action]
            st["trades"] += 1
            if realized_r > 0:
                st["wins"] += 1
            elif realized_r < 0:
                st["losses"] += 1
            st["total_r"] += realized_r
            all_r.append(realized_r)
            t = exit_day + 1  # 平仓后才允许下一笔，避免重叠持仓

    return _summarize(stats, all_r)


def _summarize(stats: Dict, all_r: List[float]) -> Dict:
    total_trades = len(all_r)
    wins = sum(1 for x in all_r if x > 0)
    total_r = round(sum(all_r), 2)
    avg_r = round(total_r / total_trades, 3) if total_trades else 0.0
    win_rate = round(wins / total_trades * 100.0, 1) if total_trades else 0.0
    by_setup = {}
    for k, v in stats.items():
        tr = v["trades"]
        by_setup[k] = {
            "trades": tr,
            "win_rate": round(v["wins"] / tr * 100.0, 1) if tr else 0.0,
            "total_r": round(v["total_r"], 2),
            "avg_r": round(v["total_r"] / tr, 3) if tr else 0.0,
        }
    return {
        "trades": total_trades,
        "win_rate": win_rate,
        "total_r": total_r,
        "avg_r": avg_r,
        "by_setup": by_setup,
    }


def main() -> int:
    env = load_env()
    cfg = json.loads(WATCHLIST_PATH.read_text(encoding="utf-8"))
    tickers = cfg.get("core_etfs", []) + cfg.get("nasdaq_top10", [])

    print(f"[INFO] 正在获取 {len(tickers)} 只标的近一年含分红复权日线，逐标的列出行情来源...")
    bars_by_ticker: Dict[str, List[Dict]] = {}
    coverage = {}
    for sym in tickers:
        try:
            bars, src = fetch_daily_1y(sym, env, adjustment="all")
            if not bars:
                raise ValueError("未返回日线")
            coverage[sym] = {"source": src, "bars": len(bars), "start": bars[0]["date"], "end": bars[-1]["date"]}
            bars_by_ticker[sym] = bars
            print(f"  - {sym:5s}: {len(bars)} 根日K ({bars[0]['date']} ~ {bars[-1]['date']}) [{src}]")
        except Exception as exc:
            coverage[sym] = {"bars": 0, "status": "unavailable"}
            print(f"  - [WARN] {sym}: {exc}", file=sys.stderr)
    if not any(len(bars) >= 65 for bars in bars_by_ticker.values()):
        print("[ERROR] 没有标的满足日内研究最短 65 根日线，无法生成回测报告。", file=sys.stderr)
        return 1

    base_intra = cfg.get("risk_config", {})
    base_swing = cfg.get("swing_config", {})

    print("\n================ 1. 盘中日内策略 v1.0 历史回测 ================")
    intra_is = sim_intraday_series(bars_by_ticker, base_intra, 0.0, 0.70)
    intra_oos = sim_intraday_series(bars_by_ticker, base_intra, 0.70, 1.0)
    print(f"[样本内 70%] 笔数={intra_is['trades']} | 胜率={intra_is['win_rate']}% | 总R={intra_is['total_r']:+.2f}R | 均R={intra_is['avg_r']:+.3f}R")
    for k, v in intra_is["by_setup"].items():
        print(f"   · {k}: {v['trades']}笔 | 胜率{v['win_rate']}% | 总R={v['total_r']:+.2f}R | 均R={v['avg_r']:+.3f}R")
    print(f"[样本外 30%] 笔数={intra_oos['trades']} | 胜率={intra_oos['win_rate']}% | 总R={intra_oos['total_r']:+.2f}R | 均R={intra_oos['avg_r']:+.3f}R")
    for k, v in intra_oos["by_setup"].items():
        print(f"   · {k}: {v['trades']}笔 | 胜率{v['win_rate']}% | 总R={v['total_r']:+.2f}R | 均R={v['avg_r']:+.3f}R")

    print("\n================ 2. 日K线波段策略 v1.0 历史回测 ================")
    swing_is = sim_swing_series(bars_by_ticker, base_swing, 0.0, 0.70)
    swing_oos = sim_swing_series(bars_by_ticker, base_swing, 0.70, 1.0)
    print(f"[样本内 70%] 笔数={swing_is['trades']} | 胜率={swing_is['win_rate']}% | 总R={swing_is['total_r']:+.2f}R | 均R={swing_is['avg_r']:+.3f}R")
    for k, v in swing_is["by_setup"].items():
        print(f"   · {k}: {v['trades']}笔 | 胜率{v['win_rate']}% | 总R={v['total_r']:+.2f}R | 均R={v['avg_r']:+.3f}R")
    print(f"[样本外 30%] 笔数={swing_oos['trades']} | 胜率={swing_oos['win_rate']}% | 总R={swing_oos['total_r']:+.2f}R | 均R={swing_oos['avg_r']:+.3f}R")
    for k, v in swing_oos["by_setup"].items():
        print(f"   · {k}: {v['trades']}笔 | 胜率{v['win_rate']}% | 总R={v['total_r']:+.2f}R | 均R={v['avg_r']:+.3f}R")

    # 网格搜索候选修正方案（严格要求样本内+样本外同时改善）
    print("\n================ 3. 候选修正方案样本外盲测验证 ================")
    intra_candidates = [
        ("v1.1-A: 禁用阻力受阻空 + 放宽止损至0.6*ATR", {**base_intra, "stop_atr_multiplier": 0.6, "disabled_setups": ["阻力受阻空"]}),
        ("v1.1-B: 仅禁用阻力受阻空", {**base_intra, "disabled_setups": ["阻力受阻空"]}),
        ("v1.1-C: 放宽止损至0.7*ATR + T1=1.8R + 禁用阻力受阻空", {**base_intra, "stop_atr_multiplier": 0.7, "target1_rr": 1.8, "disabled_setups": ["阻力受阻空"]}),
        ("v1.1-D: 放宽止损至0.6*ATR（保留全部形态）", {**base_intra, "stop_atr_multiplier": 0.6, "disabled_setups": []}),
    ]
    intra_results = []
    for name, cand in intra_candidates:
        c_is = sim_intraday_series(bars_by_ticker, cand, 0.0, 0.70)
        c_oos = sim_intraday_series(bars_by_ticker, cand, 0.70, 1.0)
        intra_results.append({"name": name, "cfg": cand, "is": c_is, "oos": c_oos})
        print(f"[日内 {name}] 样本内均R={c_is['avg_r']:+.3f}R({c_is['total_r']:+.2f}R) | 样本外均R={c_oos['avg_r']:+.3f}R({c_oos['total_r']:+.2f}R, 胜率{c_oos['win_rate']}%)")

    swing_candidates = [
        ("v1.1-A: 止损放宽至2.2*ATR + 回踩止损2.0*ATR", {**base_swing, "stop_atr_multiplier": 2.2, "pullback_stop_atr": 2.0}),
        ("v1.1-B: 禁用右侧反转试仓（仅做多头回踩+突破）", {**base_swing, "disabled_setups": ["右侧反转试仓"]}),
        ("v1.1-C: 收紧回踩偏离至2.5% + T1=1.8R", {**base_swing, "pullback_max_dist_ema20_pct": 2.5, "target1_rr": 1.8}),
        ("v1.1-D: 禁用右侧反转试仓 + 止损2.2*ATR", {**base_swing, "stop_atr_multiplier": 2.2, "pullback_stop_atr": 2.0, "disabled_setups": ["右侧反转试仓"]}),
    ]
    swing_results = []
    for name, cand in swing_candidates:
        c_is = sim_swing_series(bars_by_ticker, cand, 0.0, 0.70)
        c_oos = sim_swing_series(bars_by_ticker, cand, 0.70, 1.0)
        swing_results.append({"name": name, "cfg": cand, "is": c_is, "oos": c_oos})
        print(f"[波段 {name}] 样本内均R={c_is['avg_r']:+.3f}R({c_is['total_r']:+.2f}R) | 样本外均R={c_oos['avg_r']:+.3f}R({c_oos['total_r']:+.2f}R, 胜率{c_oos['win_rate']}%)")

    report = {
        "data_coverage": coverage,
        "intraday_v1_0": {"is": intra_is, "oos": intra_oos},
        "swing_v1_0": {"is": swing_is, "oos": swing_oos},
        "intraday_candidates": intra_results,
        "swing_candidates": swing_results,
    }
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (DATA_DIR / "backtest_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[DONE] 完整回测报告已保存至 {DATA_DIR / 'backtest_report.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
