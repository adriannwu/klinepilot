#!/usr/bin/env python3
"""
美股日 K 线波段买入卖出策略引擎（持仓周期：3–20 个交易日，零第三方依赖）
- 复用 Alpaca SIP 全市场历史日线（自动降级 Yahoo Finance），拉取近 1 年日 K 线
- 所有核心阈值由 watchlist.json 的 swing_config 驱动，支持复盘后自动修正策略参数
- 计算：EMA20 / EMA50 / SMA200 / MACD(12,26,9) / RSI(14) / ATR(14) / 20日高低点
- 持久化至 SQLite (data/market_review.db -> daily_swing_signals)、CSV 与 JSON
"""

import csv
import datetime as dt
import json
import os
import sqlite3
import sys
from typing import Dict, List, Optional, Tuple

from data_providers import _alpaca_headers, _fetch_alpaca_bars, fetch_yahoo_ohlcv, load_env, signal_trigger_source

from app_paths import BASE_DIR, DATA_DIR
DB_PATH = DATA_DIR / "market_review.db"
WATCHLIST_PATH = BASE_DIR / "watchlist.json"


def init_swing_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_swing_signals (
            date TEXT NOT NULL,
            ticker TEXT NOT NULL,
            close REAL,
            ema20 REAL,
            ema50 REAL,
            sma200 REAL,
            macd_dif REAL,
            macd_dea REAL,
            macd_hist REAL,
            rsi_14 REAL,
            atr_14 REAL,
            high_20d REAL,
            low_20d REAL,
            swing_trend TEXT,
            action_signal TEXT,
            buy_zone TEXT,
            stop_loss REAL,
            target_1 REAL,
            target_2 REAL,
            trailing_exit_rule TEXT,
            hold_horizon TEXT,
            notes TEXT,
            updated_at TEXT,
            PRIMARY KEY (date, ticker)
        )
        """
    )
    columns = {row[1] for row in conn.execute("PRAGMA table_info(daily_swing_signals)")}
    if "trigger_source" not in columns:
        conn.execute("ALTER TABLE daily_swing_signals ADD COLUMN trigger_source TEXT")
    conn.commit()


def fetch_daily_1y(symbol: str, env: Dict[str, str], *, adjustment: str = "split") -> Tuple[List[Dict], str]:
    alpaca_hdrs = _alpaca_headers(env)
    if alpaca_hdrs and not symbol.startswith("^"):
        primary_feed = env.get("ALPACA_HIST_FEED", "sip").lower()
        for feed in ([primary_feed] + (["iex"] if primary_feed != "iex" else [])):
            try:
                bars = _fetch_alpaca_bars(symbol, "1Day", 380, feed, alpaca_hdrs, adjustment=adjustment)
                if bars:
                    return bars, f"alpaca:{feed}"
            except Exception:
                continue
    if adjustment == "all":
        return fetch_yahoo_ohlcv(symbol, range_str="1y", interval="1d", total_return=True), "yahoo:adjclose"
    bars = fetch_yahoo_ohlcv(symbol, range_str="1y", interval="1d")
    return bars, "yahoo"


def calc_ema_series(values: List[float], period: int) -> List[float]:
    if not values:
        return []
    k = 2.0 / (period + 1)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def calc_macd(closes: List[float]) -> Tuple[float, float, float, float]:
    if len(closes) < 26:
        return 0.0, 0.0, 0.0, 0.0
    ema12 = calc_ema_series(closes, 12)
    ema26 = calc_ema_series(closes, 26)
    dif_series = [a - b for a, b in zip(ema12, ema26)]
    dea_series = calc_ema_series(dif_series, 9)
    hist_series = [d - s for d, s in zip(dif_series, dea_series)]
    prev_hist = hist_series[-2] if len(hist_series) >= 2 else 0.0
    return dif_series[-1], dea_series[-1], hist_series[-1], prev_hist


def calc_atr(bars: List[Dict], period: int = 14) -> float:
    if len(bars) < 2:
        return round(bars[-1]["high"] - bars[-1]["low"], 2) if bars else 0.0
    trs = []
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["high"], bars[i]["low"], bars[i - 1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    if len(trs) < period:
        return sum(trs) / len(trs)
    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr = (atr * (period - 1) + tr) / period
    return atr


def calc_rsi(closes: List[float], period: int = 14) -> float:
    if len(closes) <= period:
        return 50.0
    gains, losses = [], []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for g, l in zip(gains[period:], losses[period:]):
        avg_gain = (avg_gain * (period - 1) + g) / period
        avg_loss = (avg_loss * (period - 1) + l) / period
    if avg_loss == 0:
        return 100.0
    return 100.0 - (100.0 / (1.0 + avg_gain / avg_loss))


def evaluate_swing(ticker: str, bars: List[Dict], source_label: str, swing_cfg: Optional[Dict] = None) -> Dict:
    swing_cfg = swing_cfg or {}
    stop_mult = float(swing_cfg.get("stop_atr_multiplier", 2.0))
    pb_stop_mult = float(swing_cfg.get("pullback_stop_atr", 1.8))
    t1_rr = float(swing_cfg.get("target1_rr", 2.0))
    t2_rr = float(swing_cfg.get("target2_rr", 3.5))
    rsi_ob = float(swing_cfg.get("rsi_overbought", 75.0))
    pb_max_dist = float(swing_cfg.get("pullback_max_dist_ema20_pct", 3.5))
    disabled = set(swing_cfg.get("disabled_setups") or [])

    closes = [b["close"] for b in bars]
    last = bars[-1]
    close = last["close"]

    ema20 = calc_ema_series(closes, 20)[-1]
    ema50 = calc_ema_series(closes, 50)[-1]
    sma200 = sum(closes[-200:]) / len(closes[-200:]) if len(closes) >= 60 else ema50
    dif, dea, hist, prev_hist = calc_macd(closes)
    rsi14 = calc_rsi(closes, 14)
    atr14 = calc_atr(bars, 14)

    prev_20 = bars[-21:-1] if len(bars) > 21 else bars[:-1] or bars
    high_20d = max(b["high"] for b in prev_20)
    low_20d = min(b["low"] for b in prev_20)
    low_10d = min(b["low"] for b in bars[-10:])

    if close > ema20 > ema50 and close >= sma200:
        swing_trend = "上升主升浪"
    elif close > ema20 and close >= ema50:
        swing_trend = "多头确立"
    elif close > ema20 and close < ema50:
        swing_trend = "右侧修复"
    elif close < ema20 and close >= sma200:
        swing_trend = "高位回撤整理"
    else:
        swing_trend = "空头/寻底阶段"

    dist_ema20_pct = (close - ema20) / ema20 * 100.0 if ema20 else 0.0
    macd_turning_up = hist > prev_hist

    if rsi14 >= rsi_ob or (close - ema20) >= 2.5 * atr14:
        action_signal = "分批止盈/不追高"
        buy_lo, buy_hi = ema20, ema20 + 0.5 * atr14
        stop_loss = max(ema20 - 0.5 * atr14, close - stop_mult * atr14)
        trailing = f"RSI过热({rsi14:.1f})，先减仓30–50%，余仓以收盘跌破EMA20({ema20:.2f})离场"
        horizon = "减仓保护"
    elif "突破买入" not in disabled and close >= high_20d * 0.995 and close > ema20 > ema50 and hist >= 0:
        action_signal = "突破买入"
        buy_lo, buy_hi = high_20d * 0.995, high_20d + 0.3 * atr14
        stop_loss = max(ema20 - 0.5 * atr14, close - stop_mult * atr14)
        trailing = f"到达{t1_rr:g}R止盈半仓，余仓以日线收盘跌破EMA20({ema20:.2f})跟踪止盈"
        horizon = "5–20交易日"
    elif "多头回踩买入" not in disabled and close > ema50 and ema20 >= ema50 and -1.5 <= dist_ema20_pct <= pb_max_dist and 45 <= rsi14 <= 68:
        action_signal = "多头回踩买入"
        buy_lo, buy_hi = min(ema20, close), max(ema20 + 0.35 * atr14, close)
        stop_loss = max(low_10d - 0.3 * atr14, buy_lo - pb_stop_mult * atr14)
        trailing = f"波段持有，{t1_rr:g}R减半仓，收盘有效跌破EMA20({ema20:.2f})或EMA50({ema50:.2f})清仓"
        horizon = "5–15交易日"
    elif "右侧反转试仓" not in disabled and close > ema20 and macd_turning_up:
        action_signal = "右侧反转试仓"
        buy_lo, buy_hi = ema20, close
        stop_loss = max(low_10d - 0.3 * atr14, ema20 - 1.5 * atr14)
        trailing = f"反弹至EMA50({ema50:.2f})附近减半仓；收盘重新跌破EMA20({ema20:.2f})止损离场"
        horizon = "3–10交易日"
    else:
        action_signal = "空仓观望/等站上EMA20"
        buy_lo, buy_hi = ema20, ema20 + 0.3 * atr14
        stop_loss = max(low_20d, ema20 - stop_mult * atr14)
        trailing = f"当前低于EMA20({ema20:.2f})且弱势，若持仓以跌破20日低点({low_20d:.2f})硬止损；未持仓等放量站上EMA20"
        horizon = "等待右侧信号"

    mid_buy = (buy_lo + buy_hi) / 2.0
    risk = max(mid_buy - stop_loss, 0.5 * atr14)
    target_1 = mid_buy + t1_rr * risk
    target_2 = mid_buy + t2_rr * risk

    return {
        "date": last["date"],
        "ticker": ticker,
        "close": round(close, 2),
        "ema20": round(ema20, 2),
        "ema50": round(ema50, 2),
        "sma200": round(sma200, 2),
        "macd_dif": round(dif, 2),
        "macd_dea": round(dea, 2),
        "macd_hist": round(hist, 2),
        "rsi_14": round(rsi14, 1),
        "atr_14": round(atr14, 2),
        "high_20d": round(high_20d, 2),
        "low_20d": round(low_20d, 2),
        "swing_trend": swing_trend,
        "action_signal": action_signal,
        "buy_zone": f"{buy_lo:.2f}-{buy_hi:.2f}",
        "stop_loss": round(stop_loss, 2),
        "target_1": round(target_1, 2),
        "target_2": round(target_2, 2),
        "trailing_exit_rule": trailing,
        "hold_horizon": horizon,
        "notes": f"[{source_label}] 20D区间:{low_20d:.2f}-{high_20d:.2f}, MACD柱:{hist:+.2f}({'扩' if macd_turning_up else '缩'})",
        "updated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
    }


def main() -> int:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    init_swing_table(conn)

    env = load_env()
    cfg = json.loads(WATCHLIST_PATH.read_text(encoding="utf-8"))
    tickers = cfg.get("core_etfs", []) + cfg.get("nasdaq_top10", [])
    swing_cfg = cfg.get("swing_config", {})

    rows: List[Dict] = []
    trigger_source = signal_trigger_source()
    for sym in tickers:
        try:
            bars, src = fetch_daily_1y(sym, env)
            row = evaluate_swing(sym, bars, src, swing_cfg)
            row["trigger_source"] = trigger_source
            row["signal_batch_id"] = os.environ.get("ORBIT_SIGNAL_BATCH")
            rows.append(row)
            print(
                f"[SWING][{src:10s}] {sym:5s} close={row['close']:7.2f} | {row['swing_trend']:6s} | "
                f"{row['action_signal']:10s} | 买区:{row['buy_zone']} 止损:{row['stop_loss']:.2f} T1:{row['target_1']:.2f}"
            )
        except Exception as exc:
            print(f"[WARN] {sym}: {exc}", file=sys.stderr)

    if not rows:
        print("[ERROR] 未获取到任何日线数据。", file=sys.stderr)
        return 1

    cur = conn.cursor()
    for r in rows:
        cur.execute(
            """
            INSERT OR REPLACE INTO daily_swing_signals
            (date, ticker, close, ema20, ema50, sma200, macd_dif, macd_dea, macd_hist,
             rsi_14, atr_14, high_20d, low_20d, swing_trend, action_signal, buy_zone,
             stop_loss, target_1, target_2, trailing_exit_rule, hold_horizon, notes, updated_at, trigger_source)
            VALUES (:date, :ticker, :close, :ema20, :ema50, :sma200, :macd_dif, :macd_dea, :macd_hist,
                    :rsi_14, :atr_14, :high_20d, :low_20d, :swing_trend, :action_signal, :buy_zone,
                    :stop_loss, :target_1, :target_2, :trailing_exit_rule, :hold_horizon, :notes, :updated_at, :trigger_source)
            """,
            r,
        )
    conn.commit()

    cur.execute("SELECT * FROM daily_swing_signals ORDER BY date DESC, ticker ASC")
    cols = [d[0] for d in cur.description]
    all_rows = cur.fetchall()
    with open(DATA_DIR / "daily_swing_signals.csv", "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(all_rows)

    with open(DATA_DIR / "latest_swing_signals.json", "w", encoding="utf-8") as f:
        json.dump(
            {"generated_at": dt.datetime.now().isoformat(timespec="seconds"), "signals": rows},
            f,
            ensure_ascii=False,
            indent=2,
        )

    print(f"\n[DONE] 已保存 {len(rows)} 条日K线波段信号至 {DB_PATH} 与 {DATA_DIR}/daily_swing_signals.csv")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
