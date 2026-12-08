#!/usr/bin/env python3
"""
KLinePilot（K线领航）— 纳斯达克 100 多策略 3 年历史零未来函数 Walk-Forward 实验室
- 使用 Alpaca SIP 批量拉取 QQQ + 100 只纳指 100 成分股近 3 年真实日 K 线（~750 交易日，拆股复权）
- 严格零未来函数（前 70% 样本内 ~2.1 年 / 后 30% 样本外盲测 ~0.9 年；同 K 线双触保守按先止损计；每笔扣除 0.10% 双边滑点费用折算为 R）
- 横向对比 6 大经典量化策略，并按自然年（2024 / 2025 / 2026）拆解稳健度：
    1. NDX-Pullback（现役基准：趋势回踩 + 跑赢 QQQ）
    2. VCP-Breakout（波动收缩 + 放量突破 20 日高点）
    3. Connors-RSI2（长期牛市趋势中的 RSI(2)≤10 急跌均值回归）
    4. RS-Momentum（截面动量 Top5 领涨龙头轮动）
    5. EMA-MACD-Launch（多头均线金叉 + MACD 柱转强启动）
    6. Donchian-20（海龟 20 日通道突破 + 10 日低点移动止盈）
- 结果保存至 data/ndx100_3y_lab_report.json
"""

import datetime as dt
import json
import sys
from collections import defaultdict
from typing import Dict, List, Tuple

from data_providers import load_env
from ndx100_backtest import UNIVERSE_TICKERS, fetch_batch_daily_1y

from app_paths import BASE_DIR, DATA_DIR
ROUND_TRIP_COST_PCT = 0.0010  # 双边合计 10bp（0.10%）滑点与交易成本


def calc_ema_arr(vals: List[float], period: int) -> List[float]:
    n = len(vals)
    out = [0.0] * n
    if n < period:
        return out
    k = 2.0 / (period + 1.0)
    out[period - 1] = sum(vals[:period]) / period
    for i in range(period, n):
        out[i] = vals[i] * k + out[i - 1] * (1.0 - k)
    return out


def calc_sma_arr(vals: List[float], period: int) -> List[float]:
    n = len(vals)
    out = [0.0] * n
    if n < period:
        return out
    s = sum(vals[:period])
    out[period - 1] = s / period
    for i in range(period, n):
        s += vals[i] - vals[i - period]
        out[i] = s / period
    return out


def calc_rsi_arr(closes: List[float], period: int) -> List[float]:
    n = len(closes)
    out = [50.0] * n
    if n <= period:
        return out
    gains = [0.0] * n
    losses = [0.0] * n
    for i in range(1, n):
        d = closes[i] - closes[i - 1]
        gains[i] = max(d, 0.0)
        losses[i] = max(-d, 0.0)
    ag = sum(gains[1 : period + 1]) / period
    al = sum(losses[1 : period + 1]) / period
    out[period] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    for i in range(period + 1, n):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period
        out[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    return out


def calc_atr_arr(bars: List[Dict], period: int) -> List[float]:
    n = len(bars)
    out = [0.0] * n
    if n <= period:
        return out
    trs = [0.0] * n
    for i in range(1, n):
        h, l, pc = bars[i]["high"], bars[i]["low"], bars[i - 1]["close"]
        trs[i] = max(h - l, abs(h - pc), abs(l - pc))
    out[period] = sum(trs[1 : period + 1]) / period
    for i in range(period + 1, n):
        out[i] = (out[i - 1] * (period - 1) + trs[i]) / period
    return out


def build_rich_indicators(bars: List[Dict]) -> Dict[str, Dict]:
    n = len(bars)
    if n < 210:
        return {}
    closes = [b["close"] for b in bars]
    highs = [b["high"] for b in bars]
    lows = [b["low"] for b in bars]

    sma5 = calc_sma_arr(closes, 5)
    ema12 = calc_ema_arr(closes, 12)
    ema20 = calc_ema_arr(closes, 20)
    ema26 = calc_ema_arr(closes, 26)
    ema50 = calc_ema_arr(closes, 50)
    sma200 = calc_sma_arr(closes, 200)

    dif = [ema12[i] - ema26[i] if i >= 26 else 0.0 for i in range(n)]
    dea = calc_ema_arr(dif, 9)
    macd_hist = [dif[i] - dea[i] for i in range(n)]

    atr5 = calc_atr_arr(bars, 5)
    atr14 = calc_atr_arr(bars, 14)
    atr20 = calc_atr_arr(bars, 20)
    rsi2 = calc_rsi_arr(closes, 2)
    rsi14 = calc_rsi_arr(closes, 14)
    ret_1d = [
        (closes[j] / closes[j - 1] - 1.0) * 100.0 if j > 0 and closes[j - 1] > 0 else 0.0
        for j in range(n)
    ]

    out: Dict[str, Dict] = {}
    for i in range(205, n):
        prev_vols = [bars[j]["volume"] for j in range(i - 20, i)]
        avg_vol20 = sum(prev_vols) / 20.0 if prev_vols else 1.0
        prev_dvs = [bars[j]["volume"] * bars[j]["vwap"] for j in range(i - 20, i)]
        avg_dv20 = sum(prev_dvs) / 20.0 if prev_dvs else 0.0
        vol_ratio = bars[i]["volume"] / avg_vol20 if avg_vol20 > 0 else 1.0

        win_rets = ret_1d[i - 19 : i + 1]
        mean_r = sum(win_rets) / 20.0
        var_r = sum((r - mean_r) ** 2 for r in win_rets) / 19.0
        vol_20d = max(var_r ** 0.5, 0.5)

        chg_1d = ret_1d[i]
        chg_20d = (closes[i] - closes[i - 20]) / closes[i - 20] * 100.0 if closes[i - 20] else 0.0
        chg_60d = (closes[i] - closes[i - 60]) / closes[i - 60] * 100.0 if closes[i - 60] else 0.0
        high_20d_prev = max(highs[i - 20 : i])
        high_60d_prev = max(highs[i - 60 : i])
        high_120d_prev = max(highs[i - 120 : i])
        low_10d_prev = min(lows[i - 10 : i])
        low_20d_prev = min(lows[i - 20 : i])
        rsi14_min10 = min(rsi14[i - 10 : i + 1])
        below_ema20_5d = any(closes[j] < ema20[j] for j in range(i - 5, i))
        below_ema50_cnt20 = sum(1 for j in range(i - 20, i) if closes[j] < ema50[j])

        out[bars[i]["date"]] = {
            "idx": i,
            "bar": bars[i],
            "sma5": sma5[i],
            "ema20": ema20[i],
            "ema50": ema50[i],
            "ema20_prev": ema20[i - 1],
            "ema50_prev": ema50[i - 1],
            "sma200": sma200[i],
            "sma200_prev20": sma200[i - 20],
            "macd_hist": macd_hist[i],
            "macd_hist_prev": macd_hist[i - 1],
            "atr5": atr5[i],
            "atr14": atr14[i],
            "atr20": atr20[i],
            "rsi2": rsi2[i],
            "rsi14": rsi14[i],
            "avg_dv20": avg_dv20,
            "vol_ratio": vol_ratio,
            "vol_20d": round(vol_20d, 3),
            "chg_1d": chg_1d,
            "chg_20d": chg_20d,
            "chg_60d": chg_60d,
            "high_20d_prev": high_20d_prev,
            "high_60d_prev": high_60d_prev,
            "high_120d_prev": high_120d_prev,
            "low_10d_prev": low_10d_prev,
            "low_20d_prev": low_20d_prev,
            "rsi14_min10": rsi14_min10,
            "below_ema20_5d": below_ema20_5d,
            "below_ema50_cnt20": below_ema50_cnt20,
        }
    return out


def summarize(trades: List[Dict]) -> Dict:
    n = len(trades)
    if not n:
        return {"trades": 0, "win_rate": 0.0, "total_r": 0.0, "avg_r": 0.0, "pf": 0.0, "max_dd_r": 0.0}
    wins = sum(1 for x in trades if x["r"] > 0)
    gw = sum(x["r"] for x in trades if x["r"] > 0)
    gl = abs(sum(x["r"] for x in trades if x["r"] < 0))
    tot = round(sum(x["r"] for x in trades), 2)
    avg = round(tot / n, 3)
    pf = round(gw / gl, 2) if gl > 0 else 99.0
    eq, pk, dd = 0.0, 0.0, 0.0
    for x in trades:
        eq += x["r"]
        if eq > pk:
            pk = eq
        if pk - eq > dd:
            dd = pk - eq
    return {"trades": n, "win_rate": round(wins / n * 100.0, 1), "total_r": tot, "avg_r": avg, "pf": pf, "max_dd_r": round(dd, 2)}


def yearly_breakdown(trades: List[Dict]) -> Dict[str, Dict]:
    by_yr = defaultdict(list)
    for t in trades:
        by_yr[t["date"][:4]].append(t)
    return {yr: summarize(by_yr[yr]) for yr in sorted(by_yr.keys())}


def _sim_exit_swing(
    bars: List[Dict],
    ind_map: Dict[str, Dict],
    idx_entry: int,
    entry: float,
    stop: float,
    t1_rr: float,
    t2_rr: float,
    max_hold: int,
    exit_rule: str = "ema20",
) -> Tuple[float, int]:
    risk = entry - stop
    if risk <= 0.01:
        return 0.0, idx_entry
    t1 = entry + t1_rr * risk if t1_rr > 0 else None
    t2 = entry + t2_rr * risk if t2_rr > 0 else None
    cost_r = (entry * ROUND_TRIP_COST_PCT) / risk

    half_taken = False
    realized_r = 0.0
    cur_stop = stop
    exit_idx = min(idx_entry + max_hold - 1, len(bars) - 1)

    for k in range(idx_entry, min(idx_entry + max_hold, len(bars))):
        kb = bars[k]
        # 1. 保守优先检查止损
        if kb["low"] <= cur_stop:
            rem = 0.5 if half_taken else 1.0
            fill = min(kb["open"], cur_stop) if k > idx_entry and kb["open"] < cur_stop else cur_stop
            realized_r += rem * ((fill - entry) / risk)
            exit_idx = k
            break
        # 2. 目标 T1 减半移保本
        if t1 is not None and (not half_taken) and kb["high"] >= t1:
            half_taken = True
            realized_r += 0.5 * t1_rr
            cur_stop = entry
        # 3. 目标 T2 全平
        if t2 is not None and half_taken and kb["high"] >= t2:
            realized_r += 0.5 * t2_rr
            exit_idx = k
            break
        # 4. 规则离场
        k_ind = ind_map.get(kb["date"])
        if k > idx_entry and k_ind:
            if exit_rule == "ema20" and kb["close"] < k_ind["ema20"]:
                rem = 0.5 if half_taken else 1.0
                realized_r += rem * ((kb["close"] - entry) / risk)
                exit_idx = k
                break
            elif exit_rule == "sma5_rsi2" and (kb["close"] >= k_ind["sma5"] or k_ind["rsi2"] >= 70.0):
                realized_r += (kb["close"] - entry) / risk
                exit_idx = k
                break
            elif exit_rule == "donchian10" and kb["close"] < k_ind["low_10d_prev"]:
                rem = 0.5 if half_taken else 1.0
                realized_r += rem * ((kb["close"] - entry) / risk)
                exit_idx = k
                break
    else:
        rem = 0.5 if half_taken else 1.0
        realized_r += rem * ((bars[exit_idx]["close"] - entry) / risk)

    net_r = max(-2.0, min(realized_r - cost_r, 6.0))
    return round(net_r, 3), exit_idx


def run_strategy(
    strat_id: str,
    bars_by_sym: Dict[str, List[Dict]],
    ind_by_sym: Dict[str, Dict[str, Dict]],
    dates: List[str],
) -> Tuple[Dict, Dict, Dict]:
    qqq_ind = ind_by_sym["QQQ"]
    split_idx = int(len(dates) * 0.70)
    is_trades: List[Dict] = []
    oos_trades: List[Dict] = []
    busy_until: Dict[str, int] = {}

    for di in range(0, len(dates) - 2):
        d_t = dates[di]
        d_next = dates[di + 1]
        q_t = qqq_ind.get(d_t)
        q_next = qqq_ind.get(d_next)
        if not q_t or not q_next:
            continue

        # 动量轮动仅每 5 个交易日调仓一次
        if strat_id == "RS-Momentum" and (di % 5 != 0):
            continue

        cands = []
        for sym, sym_ind in ind_by_sym.items():
            if sym == "QQQ" or busy_until.get(sym, -1) >= di + 1:
                continue
            st = sym_ind.get(d_t)
            if not st:
                continue
            b = st["bar"]
            c = b["close"]
            if st["avg_dv20"] < 1e8 or st["atr14"] <= 0.001:
                continue

            if strat_id == "NDX-Pullback":
                if q_t["bar"]["close"] < q_t["ema20"] and q_t["chg_1d"] < -1.0:
                    continue
                if not (c > st["ema20"] > st["ema50"] and 45.0 <= st["rsi14"] <= 68.0):
                    continue
                dist = (c - st["ema20"]) / st["ema20"] * 100.0
                rs = st["chg_1d"] - q_t["chg_1d"]
                if dist > 2.5 or c < b["vwap"] * 0.995 or rs < 0.3 or st["vol_ratio"] < 1.0:
                    continue
                score = rs * 1.5 + min(st["vol_ratio"], 3.0) * 1.2 + (2.5 - dist)
                cands.append((score, sym, st))

            elif strat_id == "VCP-Breakout":
                if q_t["bar"]["close"] < q_t["ema50"]:
                    continue
                if not (c > st["ema50"] > st["sma200"] and st["sma200"] >= st["sma200_prev20"]):
                    continue
                vol_contract = st["atr20"] > 0 and (st["atr5"] / st["atr20"] <= 0.92)
                if not (vol_contract and c > st["high_20d_prev"] and st["vol_ratio"] >= 1.35):
                    continue
                score = st["vol_ratio"] * 2.0 + (st["chg_20d"] - q_t["chg_20d"]) * 0.2
                cands.append((score, sym, st))

            elif strat_id == "Connors-RSI2":
                # 长期牛市过滤（个股与 QQQ 均在 SMA200 上方）+ 极短线急跌 RSI(2) <= 10
                if q_t["bar"]["close"] < q_t["sma200"]:
                    continue
                if not (c > st["sma200"] and st["rsi2"] <= 10.0 and c < st["sma5"]):
                    continue
                score = (10.0 - st["rsi2"]) * 2.0 + (c / st["sma200"] - 1.0) * 10.0
                cands.append((score, sym, st))

            elif strat_id == "RS-Momentum":
                if q_t["bar"]["close"] < q_t["ema50"]:
                    continue
                if not (c > st["ema20"] > st["sma200"] and st["rsi14"] < 75.0 and st["chg_20d"] > 0 and st["chg_60d"] > 0):
                    continue
                score = st["chg_60d"] * 0.5 + st["chg_20d"] * 0.5
                cands.append((score, sym, st))

            elif strat_id == "EMA-MACD-Launch":
                if q_t["bar"]["close"] < q_t["ema50"]:
                    continue
                macd_turn = st["macd_hist"] > 0 and st["macd_hist"] > st["macd_hist_prev"] and st["macd_hist_prev"] <= 0.15 * st["atr14"]
                if not (c > st["sma200"] and c > st["ema20"] and st["ema20"] > st["ema50"] and macd_turn and st["vol_ratio"] >= 1.1 and st["rsi14"] <= 68.0):
                    continue
                score = st["vol_ratio"] * 1.5 + (st["chg_20d"] - q_t["chg_20d"]) * 0.2
                cands.append((score, sym, st))

            elif strat_id == "Donchian-20":
                if q_t["bar"]["close"] < q_t["ema50"]:
                    continue
                if not (c > st["sma200"] and c > st["high_20d_prev"] and st["vol_ratio"] >= 1.2):
                    continue
                score = (st["chg_60d"] - q_t["chg_60d"]) * 0.3 + st["vol_ratio"] * 1.5
                cands.append((score, sym, st))

            elif strat_id == "Bottom-Reversal":
                # Stage1→Stage2 右侧筑底突破：120D回撤≥15% + EMA50下方盘整≥15日 + 放量阳线站上EMA50 + MACD>0 + QQQ>EMA50
                if q_t["bar"]["close"] < q_t["ema50"]:
                    continue
                dd120 = (c - st["high_120d_prev"]) / st["high_120d_prev"] * 100.0 if st["high_120d_prev"] > 0 else 0.0
                if dd120 > -15.0 or st["below_ema50_cnt20"] < 15:
                    continue
                if not (c > st["ema50"] and c > b["open"] and st["macd_hist"] > 0 and st["vol_ratio"] >= 1.2):
                    continue
                score = abs(dd120) * 0.2 + st["vol_ratio"] * 2.0 + (st["chg_1d"] - q_t["chg_1d"]) * 0.5
                cands.append((score, sym, st))

        cands.sort(key=lambda x: x[0], reverse=True)
        top_limit = 5
        for score, sym, st in cands[:top_limit]:
            bars = bars_by_sym[sym]
            idx_t = st["idx"]
            idx_next = idx_t + 1
            if idx_next >= len(bars):
                continue
            nxt = bars[idx_next]
            atr14 = st["atr14"]

            if strat_id == "NDX-Pullback":
                entry_lo = max(st["ema20"], st["bar"]["close"] - 0.5 * atr14)
                entry_hi = st["bar"]["close"] * 1.003
                if not (nxt["low"] <= entry_hi and nxt["high"] >= entry_lo):
                    continue
                entry = min(max(nxt["open"], entry_lo), entry_hi) if (entry_lo <= nxt["open"] <= entry_hi) else (entry_lo + entry_hi) / 2.0
                stop = entry - 2.0 * atr14
                r, ex_idx = _sim_exit_swing(bars, ind_by_sym[sym], idx_next, entry, stop, 1.8, 3.0, 10, "ema20")
            elif strat_id == "VCP-Breakout":
                entry = nxt["open"]
                stop = entry - 1.5 * atr14
                r, ex_idx = _sim_exit_swing(bars, ind_by_sym[sym], idx_next, entry, stop, 2.0, 4.0, 20, "ema20")
            elif strat_id == "Connors-RSI2":
                entry = nxt["open"]
                stop = entry - 2.5 * atr14
                r, ex_idx = _sim_exit_swing(bars, ind_by_sym[sym], idx_next, entry, stop, 0.0, 0.0, 7, "sma5_rsi2")
            elif strat_id == "RS-Momentum":
                entry = nxt["open"]
                stop = entry - 2.0 * atr14
                r, ex_idx = _sim_exit_swing(bars, ind_by_sym[sym], idx_next, entry, stop, 0.0, 0.0, 10, "ema20")
            elif strat_id == "EMA-MACD-Launch":
                entry = nxt["open"]
                stop = entry - 2.0 * atr14
                r, ex_idx = _sim_exit_swing(bars, ind_by_sym[sym], idx_next, entry, stop, 2.0, 3.5, 15, "ema20")
            elif strat_id == "Donchian-20":
                entry = nxt["open"]
                stop = entry - 2.0 * atr14
                r, ex_idx = _sim_exit_swing(bars, ind_by_sym[sym], idx_next, entry, stop, 0.0, 0.0, 30, "donchian10")
            elif strat_id == "Bottom-Reversal":
                entry = nxt["open"]
                stop = entry - 2.0 * atr14
                r, ex_idx = _sim_exit_swing(bars, ind_by_sym[sym], idx_next, entry, stop, 0.0, 0.0, 30, "donchian10")
            else:
                continue

            busy_until[sym] = di + (ex_idx - idx_t)
            rec = {"date": nxt["date"], "ticker": sym, "r": r}
            if di < split_idx:
                is_trades.append(rec)
            else:
                oos_trades.append(rec)

    all_tr = is_trades + oos_trades
    return summarize(is_trades), summarize(oos_trades), yearly_breakdown(all_tr)


def main() -> int:
    env = load_env()
    symbols = ["QQQ"] + UNIVERSE_TICKERS
    print(f"[INFO] 正在通过 Alpaca SIP 批量拉取 QQQ + {len(UNIVERSE_TICKERS)} 只高流动性美股近 3 年真实日 K 线...")
    bars_by_sym = fetch_batch_daily_1y(symbols, env, days_back=1120, adjustment="all")
    ind_by_sym: Dict[str, Dict[str, Dict]] = {}
    for sym, bars in bars_by_sym.items():
        ind = build_rich_indicators(bars)
        if ind:
            ind_by_sym[sym] = ind

    dates = sorted(ind_by_sym["QQQ"].keys())
    split_idx = int(len(dates) * 0.70)
    print(f"[OK] 成功加载 {len(ind_by_sym)-1} 只有效成分股（含 QQQ={len(bars_by_sym['QQQ'])} 根日K，SMA200 预热后有效区间 {dates[0]} ~ {dates[-1]}，共 {len(dates)} 交易日）")
    print(f"[INFO] 样本内 70%: {dates[0]} ~ {dates[split_idx-1]} | 样本外盲测 30%: {dates[split_idx]} ~ {dates[-1]}（每笔扣除 0.10% 双边滑点费用）\n")

    strategies = [
        ("NDX-Pullback", "趋势回踩 + 跑赢QQQ（现役基准）"),
        ("Connors-RSI2", "牛市急跌均值回归（RSI2≤10，站上SMA5止盈）"),
        ("VCP-Breakout", "波动收缩 + 放量突破20日新高"),
        ("RS-Momentum", "截面动量 Top5 领涨龙头轮动"),
        ("EMA-MACD-Launch", "多头均线 + MACD翻红启动"),
        ("Donchian-20", "海龟20日通道突破 + 10日低点移动止盈"),
        ("Bottom-Reversal", "右侧筑底突破（120D深跌≥15% + 放量阳线突破EMA50 + 10日低点移动止盈）"),
    ]

    results = []
    for sid, desc in strategies:
        is_s, oos_s, yr_s = run_strategy(sid, bars_by_sym, ind_by_sym, dates)
        print(f"=== {sid} | {desc} ===")
        print(f"  [样本内 70%] 笔数={is_s['trades']:4d} | 胜率={is_s['win_rate']:5.1f}% | 总R={is_s['total_r']:+7.2f}R | 均R={is_s['avg_r']:+.3f}R | PF={is_s['pf']:.2f} | 最大回撤={is_s['max_dd_r']:.2f}R")
        print(f"  [样本外 30%] 笔数={oos_s['trades']:4d} | 胜率={oos_s['win_rate']:5.1f}% | 总R={oos_s['total_r']:+7.2f}R | 均R={oos_s['avg_r']:+.3f}R | PF={oos_s['pf']:.2f} | 最大回撤={oos_s['max_dd_r']:.2f}R")
        yr_line = " | ".join(f"{yr}:{v['trades']}笔/{v['total_r']:+.1f}R(均{v['avg_r']:+.3f}R)" for yr, v in yr_s.items())
        print(f"  [分年表现]   {yr_line}")
        results.append({"id": sid, "desc": desc, "is": is_s, "oos": oos_s, "yearly": yr_s})

    out = {
        "generated_at": dt.datetime.now().isoformat(timespec="seconds"),
        "universe_loaded": len(ind_by_sym) - 1,
        "qqq_raw_bars": len(bars_by_sym["QQQ"]),
        "cost_round_trip_pct": ROUND_TRIP_COST_PCT * 100.0,
        "date_range": {"start": dates[0], "end": dates[-1], "split_oos_start": dates[split_idx], "total_days": len(dates)},
        "results": results,
    }
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    out_path = DATA_DIR / "ndx100_3y_lab_report.json"
    out_path.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[DONE] 3 年多策略盲测报告已保存至 {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
