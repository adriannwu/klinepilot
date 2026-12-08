#!/usr/bin/env python3
"""
美股日交易 K 线指标计算、买卖点信号生成与本地数据沉淀脚本
- 零第三方依赖（仅使用 Python 标准库），macOS 开箱即用
- 优先用 Alpaca 取得日线与 15 分钟线，支持 Yahoo Finance 备用
- 计算 EMA20 / EMA50 / ATR(14) / RSI(14) / 20日量比 / 15m VWAP / 关键支撑阻力位
- 生成结构化日交易买卖点计划（入场区间、触发规则、硬止损、T1/T2、盈亏比、评级）
- 持久化至 SQLite (data/market_review.db)、CSV (data/*.csv) 与 JSON (data/latest_signals.json)
"""

import argparse
import csv
import gzip
import hashlib
import datetime as dt
import json
import math
import os
import sqlite3
import sys
from data_providers import fetch_daily_bars, fetch_intraday_15m_bars, fetch_yahoo_ohlcv as yahoo_bars, load_env, signal_trigger_source

from exchange_calendar import last_close, next_regular_day
import paper_review
from typing import Dict, List, Optional, Tuple

from app_paths import BASE_DIR, DATA_DIR
DB_PATH = DATA_DIR / "market_review.db"
WATCHLIST_PATH = BASE_DIR / "watchlist.json"
KEEP_GATE = object()

def init_db(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS kline_payload(digest TEXT PRIMARY KEY, compressed BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS kline_receipt(id INTEGER PRIMARY KEY,ticker TEXT NOT NULL,
            interval TEXT NOT NULL,requested_range TEXT NOT NULL,observed_at TEXT NOT NULL,
            digest TEXT NOT NULL REFERENCES kline_payload(digest), source TEXT NOT NULL DEFAULT 'yahoo');
        CREATE INDEX IF NOT EXISTS kline_receipt_lookup ON kline_receipt(ticker,interval,id);
    """)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_kline_levels (
            date TEXT NOT NULL,
            ticker TEXT NOT NULL,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            change_pct REAL,
            volume REAL,
            dollar_volume REAL,
            vol_ratio REAL,
            atr_14 REAL,
            ema20 REAL,
            ema50 REAL,
            rsi_14 REAL,
            vwap_15m REAL,
            trend_state TEXT,
            support_1 REAL,
            support_2 REAL,
            resistance_1 REAL,
            resistance_2 REAL,
            notes TEXT,
            updated_at TEXT,
            PRIMARY KEY (date, ticker)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_trade_plan (
            plan_date TEXT NOT NULL,
            ticker TEXT NOT NULL,
            bias TEXT,
            setup_type TEXT,
            entry_zone TEXT,
            trigger_rule TEXT,
            stop_loss REAL,
            target_1 REAL,
            target_2 REAL,
            rr_ratio REAL,
            grade TEXT,
            status TEXT DEFAULT '待触发',
            updated_at TEXT,
            PRIMARY KEY (plan_date, ticker)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS execution_log (
            trade_id TEXT PRIMARY KEY,
            date TEXT NOT NULL,
            ticker TEXT NOT NULL,
            side TEXT NOT NULL,
            setup_type TEXT,
            entry_price REAL NOT NULL,
            exit_price REAL NOT NULL,
            qty REAL NOT NULL,
            stop_loss REAL,
            pnl_usd REAL,
            pnl_r REAL,
            followed_plan TEXT DEFAULT 'Y',
            error_tag TEXT DEFAULT '',
            notes TEXT DEFAULT '',
            created_at TEXT
        )
        """
    )
    if "source" not in {row[1] for row in cur.execute("PRAGMA table_info(kline_receipt)")}:
        cur.execute("ALTER TABLE kline_receipt ADD COLUMN source TEXT NOT NULL DEFAULT 'yahoo'")
    if "fees_usd" not in {row[1] for row in cur.execute("PRAGMA table_info(execution_log)")}:
        cur.execute("ALTER TABLE execution_log ADD COLUMN fees_usd REAL")
    plan_cols = {row[1] for row in cur.execute("PRAGMA table_info(daily_trade_plan)")}
    if "trigger_source" not in plan_cols:
        cur.execute("ALTER TABLE daily_trade_plan ADD COLUMN trigger_source TEXT")
    if "signal_batch_id" not in plan_cols:
        cur.execute("ALTER TABLE daily_trade_plan ADD COLUMN signal_batch_id TEXT")
    kline_cols = {row[1] for row in cur.execute("PRAGMA table_info(daily_kline_levels)")}
    if "volume" not in kline_cols:
        cur.execute("ALTER TABLE daily_kline_levels ADD COLUMN volume REAL")
    if "dollar_volume" not in kline_cols:
        cur.execute("ALTER TABLE daily_kline_levels ADD COLUMN dollar_volume REAL")
    conn.commit()


def archiver(conn, symbol, interval, lookback):
    def with_source(source):
        span = {"1d": "180d", "15m": "7d"}[interval] if source.startswith("alpaca:") else lookback

        def save(raw):
            digest = hashlib.sha256(raw).hexdigest()
            with conn:
                conn.execute("INSERT OR IGNORE INTO kline_payload VALUES(?,?)", (digest, gzip.compress(raw)))
                return conn.execute(
                    """INSERT INTO kline_receipt(ticker,interval,requested_range,observed_at,digest,source)
                       VALUES(?,?,?,?,?,?)""",
                    (symbol, interval, span, dt.datetime.now(dt.timezone.utc).isoformat(), digest, source),
                ).lastrowid
        return save
    return with_source


def fetch_yahoo_ohlcv(symbol: str, range_str: str = "6mo", interval: str = "1d", conn=None) -> List[Dict]:
    archive = archiver(conn, symbol, interval, range_str)("yahoo") if conn is not None else None
    return yahoo_bars(symbol, range_str, interval, archive)


def calc_ema(values: List[float], period: int) -> Optional[float]:
    if not values:
        return None
    if len(values) < period:
        return sum(values) / len(values)
    k = 2.0 / (period + 1)
    ema = sum(values[:period]) / period
    for v in values[period:]:
        ema = v * k + ema * (1.0 - k)
    return ema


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
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def calc_session_vwap(daily_last: Dict, intraday_bars: List[Dict]) -> Optional[float]:
    if daily_last.get("vwap"):
        return float(daily_last["vwap"])
    if not intraday_bars:
        return None
    latest_date = intraday_bars[-1]["date"]
    day_bars = [b for b in intraday_bars if b["date"] == latest_date and b["volume"] > 0]
    if not day_bars:
        return None
    pv = sum(((b["high"] + b["low"] + b["close"]) / 3.0) * b["volume"] for b in day_bars)
    vol = sum(b["volume"] for b in day_bars)
    return pv / vol if vol > 0 else None


def next_trading_day(date_str: str) -> str:
    d = dt.date.fromisoformat(date_str)
    return next_regular_day(d).isoformat()


def short_resistance_gate(cfg, qqq_bars, vix, us10y):
    closes = [bar["close"] for bar in qqq_bars]
    valid = len(closes) >= 200 and all(math.isfinite(p) and p > 0 for p in closes[-200:])
    close = closes[-1] if valid else None
    ema50 = calc_ema(closes[-200:], 50) if valid else None
    sma200 = sum(closes[-200:]) / 200 if valid else None
    weak = valid and (close < ema50 or close < sma200)
    vix_high = vix is not None and vix >= max(20.0, cfg.get("min_vix", 20.0))
    yield_high = us10y is not None and us10y >= max(5.0, cfg.get("min_us10y_pct", 5.0))
    active = bool(cfg.get("enabled") and weak and (vix_high or yield_high))
    reason = (
        ("QQQ<EMA50" if close < ema50 else "QQQ<SMA200") + " & "
        + (f"VIX={vix:.2f}" if vix_high else f"10Y={us10y:.2f}%")
        if active else "大盘未触发弱势门控，仅观察不开空"
    )
    return dict(active=active, reason=reason, qqq_close=close, ema50=ema50, sma200=sma200,
                vix=vix, us10y_pct=us10y, as_of=qqq_bars[-1]["date"] if qqq_bars else None)


def analyze_ticker(
    ticker: str,
    daily_bars: List[Dict],
    intraday_bars: List[Dict],
    risk_cfg: Dict,
    source_label: str = "yahoo",
    *,
    short_gate_active: bool = False,
    gate_reason: str = "",
) -> Tuple[Dict, Dict]:
    last = daily_bars[-1]
    prev = daily_bars[-2] if len(daily_bars) >= 2 else last
    closes = [b["close"] for b in daily_bars]
    vols = [b["volume"] for b in daily_bars[:-1][-20:]] or [last["volume"] or 1.0]

    close = last["close"]
    change_pct = ((close - prev["close"]) / prev["close"] * 100.0) if prev["close"] else 0.0
    avg_vol_20 = sum(vols) / len(vols) if vols else 1.0
    vol_ratio = (last["volume"] / avg_vol_20) if avg_vol_20 > 0 else 1.0

    ema20 = calc_ema(closes, 20) or close
    ema50 = calc_ema(closes, 50) or close
    atr14 = calc_atr(daily_bars, 14)
    rsi14 = calc_rsi(closes, 14)
    vwap_15m = calc_session_vwap(last, intraday_bars) or close

    recent_5 = daily_bars[-5:]
    recent_20 = daily_bars[-20:]
    s1 = min(last["low"], ema20) if close >= ema20 else last["low"]
    s2 = min(b["low"] for b in recent_5)
    r1 = max(last["high"], ema20) if close < ema20 else last["high"]
    r2 = max(b["high"] for b in recent_20)
    if r2 <= r1:
        r2 = r1 + atr14

    if close > ema20 and ema20 > ema50:
        trend_state = "多头趋势"
    elif close > ema20 and ema20 <= ema50:
        trend_state = "超跌修复震荡"
    elif close <= ema20 and close >= s2:
        trend_state = "震荡偏弱"
    else:
        trend_state = "弱势寻底"

    stop_mult = float(risk_cfg.get("stop_atr_multiplier", 0.5))
    t1_rr = float(risk_cfg.get("target1_rr", 1.5))
    t2_rr = float(risk_cfg.get("target2_rr", 2.5))

    # Build actionable day-trading plan
    near_high = (last["high"] - close) <= 0.25 * max(atr14, 0.01)
    if trend_state == "多头趋势" and near_high:
        bias = "多"
        setup_type = "开盘区间突破ORB"
        entry_low, entry_high = r1, r1 + 0.15 * atr14
        stop_loss = max(r1 - stop_mult * atr14, last["low"])
        risk = max(entry_high - stop_loss, 0.2 * atr14)
        target_1 = entry_high + t1_rr * risk
        target_2 = entry_high + t2_rr * risk
        trigger = f"放量突破 {r1:.2f} 且 15m 收盘站稳（量比 ≥ {risk_cfg.get('vol_breakout_ratio', 1.3)}）"
        grade = "A"
    elif trend_state in ("多头趋势", "超跌修复震荡"):
        bias = "多"
        setup_type = "关键位回踩"
        entry_low = max(s1, close - 0.5 * atr14)
        entry_high = min(close, entry_low + 0.35 * atr14)
        stop_loss = entry_low - stop_mult * atr14
        risk = max(entry_high - stop_loss, 0.2 * atr14)
        target_1 = max(r1, entry_high + t1_rr * risk)
        target_2 = max(r2, entry_high + t2_rr * risk)
        trigger = f"回踩 {entry_low:.2f}-{entry_high:.2f}（近VWAP/支撑）不破且 15m 看涨吞没"
        grade = "A" if change_pct >= 2.0 else "B"
    elif rsi14 <= 35:
        bias = "观望"
        setup_type = "极值背离反抽"
        entry_low, entry_high = s1, s1 + 0.3 * atr14
        stop_loss = s1 - stop_mult * atr14
        risk = max(entry_high - stop_loss, 0.2 * atr14)
        target_1 = entry_high + t1_rr * risk
        target_2 = entry_high + t2_rr * risk
        trigger = f"守住 {s1:.2f} 且 15m RSI 底背离、VIX 回落时轻仓试多"
        grade = "B"
    else:
        bias = "观望"
        setup_type = "阻力受阻空"
        entry_low, entry_high = r1 - 0.2 * atr14, r1
        stop_loss = r1 + 0.5 * atr14
        midpoint = (entry_low + entry_high) / 2
        risk = stop_loss - midpoint
        target_1 = max(s1, midpoint - 1.5 * risk) if s1 < entry_low else midpoint - 1.5 * risk
        target_2 = max(s2, midpoint - 2.5 * risk) if s2 < target_1 else midpoint - 2.5 * risk
        trigger = "大盘未触发弱势门控，仅观察不开空"
        grade = "C"
        if short_gate_active and atr14 > 0 and 0 < round(target_2, 2) < round(target_1, 2) < round(entry_low, 2) < round(stop_loss, 2):
            bias, grade = "空", "B"
            trigger = (f"[门控B级空|仓位≤0.25x|T+0不隔夜] 反弹至 {r1:.2f} 附近"
                       f"放量滞涨/收长上影线时人工确认（{gate_reason}）")

    rr_ratio = round(abs(target_1 - ((entry_low + entry_high) / 2.0)) / max(abs(((entry_low + entry_high) / 2.0) - stop_loss), 0.01), 2)
    disabled_setups = set(risk_cfg.get("disabled_setups") or [])
    if setup_type in disabled_setups:
        bias = "观望"
        grade = "C"
        status = "已禁用形态"
        trigger = f"[已禁用:{setup_type}] 历史回测负期望，仅观察不触发"
    else:
        status = "待触发" if grade in ("A", "B") else "观察"
    now_iso = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")

    day_volume = float(last.get("volume") or 0.0)
    dollar_volume = round(day_volume * (vwap_15m or close), 2)

    kline_row = {
        "date": last["date"],
        "ticker": ticker,
        "open": round(last["open"], 2),
        "high": round(last["high"], 2),
        "low": round(last["low"], 2),
        "close": round(close, 2),
        "change_pct": round(change_pct, 2),
        "volume": round(day_volume, 0),
        "dollar_volume": dollar_volume,
        "vol_ratio": round(vol_ratio, 2),
        "atr_14": round(atr14, 2),
        "ema20": round(ema20, 2),
        "ema50": round(ema50, 2),
        "rsi_14": round(rsi14, 2),
        "vwap_15m": round(vwap_15m, 2),
        "trend_state": trend_state,
        "support_1": round(s1, 2),
        "support_2": round(s2, 2),
        "resistance_1": round(r1, 2),
        "resistance_2": round(r2, 2),
        "notes": f"[{source_label}] RSI14={rsi14:.1f}, VWAP={vwap_15m:.2f}",
        "updated_at": now_iso,
    }

    plan_row = {
        "plan_date": next_trading_day(last["date"]),
        "ticker": ticker,
        "bias": bias,
        "setup_type": setup_type,
        "entry_zone": f"{entry_low:.2f}-{entry_high:.2f}",
        "trigger_rule": trigger,
        "stop_loss": round(stop_loss, 2),
        "target_1": round(target_1, 2),
        "target_2": round(target_2, 2),
        "rr_ratio": rr_ratio,
        "grade": grade,
        "status": status,
        "updated_at": now_iso,
        "trigger_source": signal_trigger_source(),
        "signal_batch_id": os.environ.get("ORBIT_SIGNAL_BATCH"),
    }
    return kline_row, plan_row


def save_rows(conn: sqlite3.Connection, kline_rows: List[Dict], plan_rows: List[Dict]) -> None:
    cur = conn.cursor()
    for r in kline_rows:
        cur.execute(
            """
            INSERT OR REPLACE INTO daily_kline_levels
            (date, ticker, open, high, low, close, change_pct, volume, dollar_volume, vol_ratio, atr_14,
             ema20, ema50, rsi_14, vwap_15m, trend_state, support_1, support_2,
             resistance_1, resistance_2, notes, updated_at)
            VALUES (:date, :ticker, :open, :high, :low, :close, :change_pct, :volume, :dollar_volume, :vol_ratio, :atr_14,
                    :ema20, :ema50, :rsi_14, :vwap_15m, :trend_state, :support_1, :support_2,
                    :resistance_1, :resistance_2, :notes, :updated_at)
            """,
            {**r, "volume": r.get("volume", 0.0), "dollar_volume": r.get("dollar_volume", 0.0)},
        )
    for p in plan_rows:
        cur.execute(
            """
            INSERT OR REPLACE INTO daily_trade_plan
            (plan_date, ticker, bias, setup_type, entry_zone, trigger_rule,
             stop_loss, target_1, target_2, rr_ratio, grade, status, updated_at, trigger_source, signal_batch_id)
            VALUES (:plan_date, :ticker, :bias, :setup_type, :entry_zone, :trigger_rule,
                    :stop_loss, :target_1, :target_2, :rr_ratio, :grade, :status, :updated_at, :trigger_source, :signal_batch_id)
            """,
            {"signal_batch_id": None, **p},
        )
    conn.commit()


def export_csv_and_json(conn: sqlite3.Connection, short_gate=KEEP_GATE) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    cur = conn.cursor()

    paper_review.init(conn)
    for table, csv_name in [
        ("daily_kline_levels", "daily_kline_levels.csv"),
        ("daily_trade_plan", "daily_trade_plan.csv"),
        ("execution_log", "execution_log.csv"),
        ("paper_opportunity", "paper_opportunity.csv"),
        ("paper_round", "paper_round.csv"),
    ]:
        cur.execute(f"SELECT * FROM {table} ORDER BY 1 DESC, 2 ASC")
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        with open(DATA_DIR / csv_name, "w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f)
            writer.writerow(cols)
            writer.writerows(rows)

    cur.execute(
        """
        SELECT * FROM daily_trade_plan
        WHERE plan_date = (SELECT MAX(plan_date) FROM daily_trade_plan)
        ORDER BY grade ASC, ticker ASC
        """
    )
    cols = [d[0] for d in cur.description]
    latest_plans = [dict(zip(cols, r)) for r in cur.fetchall()]
    snapshot = DATA_DIR / "latest_signals.json"
    if short_gate is KEEP_GATE:
        try:
            short_gate = json.loads(snapshot.read_text(encoding="utf-8")).get("short_resistance_gate")
        except (OSError, ValueError):
            short_gate = None
    with snapshot.open("w", encoding="utf-8") as f:
        json.dump(
            {
                "generated_at": dt.datetime.now().isoformat(timespec="seconds"),
                "signals": latest_plans,
                "short_resistance_gate": short_gate,
            },
            f,
            ensure_ascii=False,
            indent=2,
        )


def seed_initial_20261127(conn: sqlite3.Connection) -> None:
    """写入 2026-11-27 真实验证基线数据，确保离线时数据库与CSV立即就绪。"""
    now_iso = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    kline_seed = [
        ("2026-11-27", "SPY", 725.86, 729.15, 719.61, 728.32, 1.62, 0.45, 10.50, 722.00, 735.00, 54.0, 725.40, "超跌修复震荡", 720.00, 716.70, 731.30, 736.00, "黑五半日市缩量上涨，盘后731.30"),
        ("2026-11-27", "QQQ", 645.72, 651.34, 636.72, 650.99, 2.69, 0.55, 14.60, 646.00, 662.00, 56.0, 645.10, "超跌修复震荡", 636.70, 633.90, 651.35, 660.00, "收复周二周三失地，逼近651双顶阻力"),
        ("2026-11-27", "AAPL", 358.21, 359.50, 355.64, 358.54, 0.83, 0.60, 5.20, 352.00, 340.00, 62.0, 357.80, "多头趋势", 355.60, 352.00, 360.83, 365.00, "逼近52周高点360.83"),
        ("2026-11-27", "MSFT", 499.76, 500.47, 488.83, 492.85, 0.60, 0.58, 11.60, 495.00, 505.00, 48.0, 492.10, "震荡偏弱", 488.80, 485.00, 500.50, 508.00, "早盘冲高500.47回落，盘后496.49"),
        ("2026-11-27", "NVDA", 151.90, 151.98, 145.39, 150.49, 0.80, 0.75, 7.80, 158.00, 172.00, 34.0, 148.50, "弱势寻底", 145.39, 142.00, 152.00, 158.00, "盘中创52周新低145.39后翻红"),
        ("2026-11-27", "GOOGL", 279.14, 279.58, 270.03, 274.96, 0.68, 0.65, 9.50, 285.00, 302.00, 36.0, 273.50, "弱势寻底", 270.03, 265.00, 279.60, 285.00, "盘中创52周新低270.03后尾盘收红"),
        ("2026-11-27", "AMZN", 250.45, 255.28, 248.45, 254.12, 3.96, 0.70, 7.20, 246.00, 242.00, 61.0, 252.90, "多头趋势", 248.45, 244.40, 255.30, 262.00, "黑五消费强劲+下周一re:Invent催化"),
        ("2026-11-27", "SPCX", 131.19, 134.44, 129.10, 133.59, 4.83, 0.48, 6.80, 128.00, 136.00, 58.0, 131.80, "事件驱动反弹", 129.10, 127.44, 134.50, 140.00, "马斯克捐赠计划+12/3特斯拉股东会预期"),
        ("2026-11-27", "META", 628.39, 636.62, 620.80, 628.96, 3.13, 0.62, 16.50, 622.00, 645.00, 53.0, 629.50, "超跌修复震荡", 620.80, 609.90, 636.60, 648.00, "假日广告向好+连续两日放量回补"),
        ("2026-11-27", "TSLA", 391.34, 401.18, 384.66, 400.00, 5.22, 0.55, 18.00, 388.00, 395.00, 59.0, 397.20, "事件驱动强势", 391.00, 384.66, 401.20, 415.00, "收复400关口，聚焦12/3股东大会"),
        ("2026-11-27", "AVGO", 305.21, 313.13, 304.75, 312.34, 3.82, 0.65, 10.20, 308.00, 325.00, 52.0, 310.60, "超跌修复震荡", 304.75, 300.86, 313.20, 322.00, "费半+4.69%带动，12/9盘后财报"),
        ("2026-11-27", "ANT", 84.99, 93.39, 84.51, 91.88, 10.98, 1.10, 8.90, 88.00, 88.00, 60.0, 89.80, "次新股高波动", 86.00, 83.00, 93.40, 98.00, "11/19上市，重返83美元IPO发行价上方"),
    ]
    plan_seed = [
        ("2026-11-30", "SPY", "多", "关键位回踩", "722.00-724.00", "回踩不破720且15m收看涨吞没+放量", 716.50, 731.30, 736.00, 1.8, "B", "待触发"),
        ("2026-11-30", "QQQ", "多", "开盘区间突破ORB", "651.50-652.50", "放量站稳652上方回踩确认（防半日市假突破）", 644.00, 660.00, 668.00, 1.9, "A", "待触发"),
        ("2026-11-30", "AAPL", "多", "开盘区间突破ORB", "360.85-361.50", "放量突破52周高点360.83并站稳15m收盘", 358.00, 365.00, 369.00, 2.2, "A", "待触发"),
        ("2026-11-30", "MSFT", "观望", "阻力受阻空", "499.50-500.50", "仅在500关口放量滞涨收长上影时轻仓试空", 504.50, 492.00, 488.80, 1.9, "C", "观察"),
        ("2026-11-30", "NVDA", "观望", "极值背离反抽", "145.50-147.00", "回踩145.39不破+15m RSI底背离方可轻仓反抽", 142.50, 152.00, 156.50, 2.0, "B", "待触发"),
        ("2026-11-30", "GOOGL", "观望", "极值背离反抽", "270.50-272.00", "守住52周低点270.03且VIX回落时试多", 266.50, 279.50, 285.00, 2.1, "C", "观察"),
        ("2026-11-30", "AMZN", "多", "关键位回踩", "250.00-252.00", "re:Invent开幕催化，回踩VWAP或250企稳放量", 246.50, 258.50, 262.00, 2.1, "A", "待触发"),
        ("2026-11-30", "SPCX", "多", "关键位回踩", "130.00-131.50", "回踩130关口企稳，博弈12/3合并预期", 127.00, 136.50, 140.00, 2.0, "B", "待触发"),
        ("2026-11-30", "META", "多", "关键位回踩", "622.00-625.00", "回踩621支撑不破且15m量能放大", 614.00, 636.60, 646.00, 1.9, "B", "待触发"),
        ("2026-11-30", "TSLA", "多", "开盘区间突破ORB", "401.20-402.50", "放量站稳400整数关口上方，控制股东会前仓位", 392.00, 415.00, 425.00, 1.8, "A", "待触发"),
        ("2026-11-30", "AVGO", "多", "开盘区间突破ORB", "313.20-314.00", "随半导体板块放量突破313.2，回踩确认", 307.50, 322.00, 328.00, 1.9, "B", "待触发"),
        ("2026-11-30", "ANT", "多", "关键位回踩", "87.50-89.00", "次新股高波动，仅回踩88附近企稳轻仓介入", 83.00, 95.00, 99.00, 1.7, "B", "待触发"),
    ]
    k_cols = [
        "date", "ticker", "open", "high", "low", "close", "change_pct", "vol_ratio",
        "atr_14", "ema20", "ema50", "rsi_14", "vwap_15m", "trend_state",
        "support_1", "support_2", "resistance_1", "resistance_2", "notes", "updated_at",
    ]
    p_cols = [
        "plan_date", "ticker", "bias", "setup_type", "entry_zone", "trigger_rule",
        "stop_loss", "target_1", "target_2", "rr_ratio", "grade", "status", "updated_at",
    ]
    k_rows = [dict(zip(k_cols, (*r, now_iso))) for r in kline_seed]
    p_rows = [dict(zip(p_cols, (*r, now_iso)), trigger_source="import") for r in plan_seed]
    save_rows(conn, k_rows, p_rows)


def main() -> int:
    parser = argparse.ArgumentParser(description="美股日交易K线指标计算与买卖点信号生成")
    parser.add_argument("--seed-initial", action="store_true", help="写入 2026-11-27 初始基线数据并导出 CSV/JSON")
    args = parser.parse_args()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    if args.seed_initial:
        seed_initial_20261127(conn)
        export_csv_and_json(conn, None)
        print(f"[OK] 已初始化基线数据至 {DB_PATH} 及 {DATA_DIR}/*.csv")
        return 0

    paper_review.init(conn)
    env = load_env()
    cfg = json.loads(WATCHLIST_PATH.read_text(encoding="utf-8"))
    tickers = cfg.get("core_etfs", []) + cfg.get("nasdaq_top10", [])
    risk_cfg = cfg.get("risk_config", {})

    kline_rows, plan_rows, errors = [], [], []
    now = dt.datetime.now(dt.timezone.utc)
    try:
        vix = fetch_yahoo_ohlcv("^VIX", range_str="5d", interval="15m", conn=conn)
    except (ValueError, OSError, RuntimeError) as exc:
        print(f"[WARN] VIX 回报待补: {exc}", file=sys.stderr)
        vix = []
    confirmed = last_close(now).isoformat()

    def gate_bars(symbol, span):
        try:
            return fetch_yahoo_ohlcv(symbol, range_str=span, conn=conn)
        except (ValueError, OSError, RuntimeError) as exc:
            print(f"[WARN] 做空门控 {symbol}: {exc}", file=sys.stderr)
            return []

    def latest_macro(samples):
        today = now.astimezone(paper_review.NY).date().isoformat()
        return next((b["close"] for b in reversed(samples)
                     if confirmed <= b["date"] <= today and math.isfinite(b["close"]) and b["close"] > 0), None)

    qqq = [b for b in gate_bars("QQQ", "1y") if b["date"] <= confirmed]
    gate = short_resistance_gate(risk_cfg.get("short_resistance_gate", {}),
                                 qqq if qqq and qqq[-1]["date"] == confirmed else [],
                                 latest_macro(vix), latest_macro(gate_bars("^TNX", "5d")))
    gate["plan_date"] = next_trading_day(confirmed)
    gate["checked_at"] = now.isoformat(timespec="seconds")
    if any(gate[key] is None for key in ("qqq_close", "ema50", "sma200", "vix", "us10y_pct")):
        gate.update(active=False, reason="门控快照待刷新（仅参考历史行情，不开空）")
    if "阻力受阻空" in risk_cfg.get("disabled_setups", []):
        gate.update(active=False, reason="阻力受阻空形态已禁用")
    pending = [r[0] for r in conn.execute("SELECT DISTINCT ticker FROM paper_opportunity WHERE result IS NULL")]
    for sym in dict.fromkeys(tickers + pending):
        try:
            try:
                intraday_bars, _ = fetch_intraday_15m_bars(sym, env, archiver(conn, sym, "15m", "5d"))
            except (OSError, ValueError, RuntimeError) as exc:
                print(f"[WARN] {sym} 15m: {exc}", file=sys.stderr)
                intraday_bars = []
            with conn:
                paper_review.settle(conn, sym, intraday_bars, vix, now)
            if sym not in tickers:
                continue
            requested_at = dt.datetime.now(dt.timezone.utc)
            daily_bars, source = fetch_daily_bars(sym, env, archiver(conn, sym, "1d", "6mo"))
            k_row, p_row = analyze_ticker(sym, daily_bars, intraday_bars, risk_cfg, source,
                                         short_gate_active=gate["active"] and daily_bars[-1]["date"] == gate["as_of"],
                                         gate_reason=gate["reason"])
            p_row["short_position_scale"] = min(0.25, max(0, risk_cfg.get("short_resistance_gate", {}).get("max_position_scale", .25)))
            p_row["source_receipts"] = {"1d":daily_bars[-1]["receipt_id"],
                                        "15m":intraday_bars[-1]["receipt_id"] if intraday_bars else None}
            p_row["requested_at"] = requested_at
            kline_rows.append(k_row)
            plan_rows.append(p_row)
            print(f"[OK] {sym:5s} close={k_row['close']:8.2f} ({k_row['change_pct']:+.2f}%) | {p_row['grade']}级 {p_row['setup_type']} 入场:{p_row['entry_zone']}")
        except Exception as exc:
            errors.append((sym, str(exc)))
            print(f"[WARN] {sym}: {exc}", file=sys.stderr)

    with conn:
        # Serialize reviews with registration so a plan never joins an already closed round.
        conn.execute("BEGIN IMMEDIATE")
        paper_review.review(conn, dt.datetime.now(dt.timezone.utc))
        for k_row, p_row in zip(kline_rows, plan_rows):
            paper_review.freeze(conn, p_row, k_row["date"], dt.datetime.now(dt.timezone.utc),
                                float(risk_cfg.get("vol_breakout_ratio", 1.3)))
    # Collect the portfolio base even when the separate Alpaca stock scan is unavailable.
    if "VOO" not in tickers:
        try:
            bars, source = fetch_daily_bars("VOO", env, archiver(conn, "VOO", "1d", "6mo"))
            if bars:
                quote, _ = analyze_ticker("VOO", bars, [], risk_cfg, source)
                save_rows(conn, [quote], [])
        except (OSError, ValueError, RuntimeError) as exc:
            print(f"[WARN] VOO 底仓行情待补: {exc}", file=sys.stderr)
    if kline_rows:
        gate["eligible_tickers"] = [p["ticker"] for p in plan_rows if p["setup_type"] == "阻力受阻空" and p["bias"] == "空"]
        save_rows(conn, kline_rows, plan_rows)
        export_csv_and_json(conn, gate)
        print(f"\n[DONE] 已更新 {len(kline_rows)} 个标的至 {DB_PATH} 与 {DATA_DIR}/latest_signals.json")
    else:
        export_csv_and_json(conn, None)
        print("[ERROR] 未获取到任何在线行情（请检查网络连接）。", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
