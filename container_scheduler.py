#!/usr/bin/env python3
"""
KLinePilot（K线领航）— 独立 OrbStack 容器常驻调度、健康检查与 Web 看板服务
- 以 Python 3.11 标准库为核心的独立本地看板与调度服务
- Web 看板与 API：
    GET  /                  -> 简洁单页 Web 看板（纳指100选股与买入池 / 盘中日内 / 日K波段 / v1.1与回测）
    GET  /api/dashboard     -> 聚合 JSON 数据（纳指100选股、核心12标的买入池、量价指标、日内、波段、回测、状态）
    GET  /api/ndx100        -> 仅返回纳指 100 选股扫描结果（S级狙击 + A级候选 + 接近达标观察池）
    GET  /api/picks         -> 仅返回核心 12 标的 v1.1 入选买入池
    POST /api/run/ndx100    -> 后台手动触发一次纳斯达克 100 选股扫描（ndx100_scanner）
    POST /api/run/daily     -> 后台手动触发一次双策略行情更新 + 纳指 100 扫描
    POST /api/run/backtest  -> 后台手动触发一次 1 年历史 Walk-Forward 回测（backtest_and_tune）
    GET  /healthz           -> 容器健康检查
    GET  /status            -> 运行状态与数据文件清单
- 内置轻量定时调度：
    1. 每日美股盘前（美西 06:00，周一至周五）：依次运行 fetch_kline_signals + swing_strategy + ndx100_scanner
    2. 美股开盘 5 分钟后及盘中每 15 分钟扫描，收盘 20 分钟后补查动量退出条件
    3. 每月 1 日（东京时间 10:00）：运行 backtest_and_tune 更新 1 年历史回测报告
"""

import csv
import datetime as dt
import gzip
import http.server
import json
import math
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import closing, nullcontext
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP
from functools import partial
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import a3
import a3_2x
import a3_review
import a3_weekly_ai
import strategy_ai
from strategy_names import RESEARCH_NAMES, WEEKLY_ACCOUNT_NAMES, is_retired, render_names
import ai_connections
import donchian_turtle
import dual_engine
import candidate_books
import candidate_reviews
import candidate_trials
import double7
import momentum_alerts
import monthly_momentum
import paper_review
import satellite_paper
import workspace_overview
import close_summary
from data_providers import fetch_live_price
from exchange_calendar import NY, is_regular_day, last_close, next_regular_day, previous_day, regular_bounds
from ndx100_backtest import NDX100_TICKERS, TICKER_NAMES_ZH

from app_paths import BASE_DIR, DATA_DIR
WATCHLIST_PATH = BASE_DIR / "watchlist.json"
APP_CONFIG_PATH = DATA_DIR / "app_config.json"
PORTFOLIO_CONFIG_PATH = DATA_DIR / "core_satellite_portfolio.json"
HOST = os.getenv("KLINEPILOT_HOST", "127.0.0.1")
PORT = int(os.environ.get("US_STOCK_PORT", "8899"))
DASHBOARD_VERSION = "v1.18"
SCHEDULER_ENABLED = os.getenv("KLINEPILOT_ENABLE_SCHEDULER", "false").lower() in ("1", "true", "yes")
RUN_ON_START = os.environ.get("RUN_ON_START", "false").lower() in ("1", "true", "yes")
# Let the host relay finish its 15-second Messages call and return the result.
IMESSAGE_WEBHOOK_TIMEOUT = 20

DEFAULT_APP_CONFIG = {
    "imessage_enabled": False,
    "imessage_target": "",
    "tailscale_dashboard_url": "",
    "imessage_webhook_url": "",
    "imessage_webhook_token": "",
    "default_account_usd": 100000,
    "default_risk_pct": 1.0,
    "ndx100_scan_interval_min": 15,
}

DEFAULT_PORTFOLIO_CONFIG = {
    "capital_usd": 10000.0,
    "core_pct": 60.0,
    "satellite_pct": 40.0,
    "satellite_slots": 5,
    "use_sma200_gate": True,
    "allow_fractional": True,
    "holdings": {},
}

TZ_PST = ZoneInfo("America/Los_Angeles")
TZ_JST = ZoneInfo("Asia/Tokyo")

STATE_LOCK = threading.Lock()
JOB_LOCK = threading.Lock()
DOUBLE7_LOCK = threading.Lock()
A3_LOCK = threading.Lock()
A3_2X_LOCK = threading.Lock()
SATELLITE_LOCK = threading.Lock()
MONTHLY_MOM_LOCK = threading.Lock()
DONCHIAN_LOCK = threading.Lock()
STATE = {
    "service": "us-stock-review",
    "started_at": dt.datetime.now(TZ_JST).isoformat(timespec="seconds"),
    "running_job": None,
    "last_daily_date": None,
    "last_daily_status": "idle",
    "last_daily_at": None,
    "last_ndx_slot": None,
    "last_ndx_status": "idle",
    "last_ndx_at": None,
    "last_monthly_ym": None,
    "last_monthly_status": "idle",
    "last_monthly_at": None,
}
STOP_EVENT = threading.Event()


def _read_json(path: Path, default):
    try:
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default


def _research_snapshot(name: str) -> Path:
    local = DATA_DIR / "research" / name
    return local if local.is_file() else BASE_DIR / name


# Preserve active notification rules independently of archived research data.
STRATEGY_METRICS = {key: {"tier": "X"} for key in ('core12_intraday', 'core12_swing')}


def _load_strategy_version() -> str:
    cfg = _read_json(WATCHLIST_PATH, {})
    return str(cfg.get("strategy_version", "unknown"))


def _load_latest_kline_levels() -> dict:
    db_path = DATA_DIR / "market_review.db"
    if db_path.is_file():
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            conn.row_factory = sqlite3.Row
            try:
                cols = {r[1] for r in conn.execute("PRAGMA table_info(daily_kline_levels)")}
                if cols:
                    vol_expr = "volume" if "volume" in cols else "NULL AS volume"
                    dv_expr = "dollar_volume" if "dollar_volume" in cols else "NULL AS dollar_volume"
                    ema_expr = "ema50" if "ema50" in cols else "NULL AS ema50"
                    rows = conn.execute(
                        f"""SELECT date, ticker, close, change_pct, {vol_expr}, {dv_expr}, vol_ratio, vwap_15m, {ema_expr}
                           FROM daily_kline_levels
                           WHERE date = (SELECT MAX(date) FROM daily_kline_levels)"""
                    ).fetchall()
                    if rows:
                        return {r["ticker"]: dict(r) for r in rows}
            finally:
                conn.close()
        except Exception:
            pass
    csv_path = DATA_DIR / "daily_kline_levels.csv"
    if csv_path.is_file():
        try:
            out = {}
            with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
                for row in csv.DictReader(f):
                    sym = row.get("ticker")
                    if sym and sym not in out:
                        out[sym] = {
                            "date": row.get("date"),
                            "ticker": sym,
                            "ema50": float(row["ema50"]) if row.get("ema50") else None,
                            "close": float(row["close"]) if row.get("close") else None,
                            "change_pct": float(row["change_pct"]) if row.get("change_pct") else None,
                            "volume": float(row["volume"]) if row.get("volume") else None,
                            "dollar_volume": float(row["dollar_volume"]) if row.get("dollar_volume") else None,
                            "vol_ratio": float(row["vol_ratio"]) if row.get("vol_ratio") else None,
                            "vwap_15m": float(row["vwap_15m"]) if row.get("vwap_15m") else None,
                        }
            return out
        except Exception:
            pass
    return {}


def _parse_zone_mid(zone_str: str):
    try:
        parts = str(zone_str).split("-", 1)
        if len(parts) == 2:
            return (float(parts[0]) + float(parts[1])) / 2.0
    except Exception:
        pass
    return None


def _in_buy_zone(close, zone) -> bool:
    try:
        low, high = (float(part) for part in str(zone).split("-", 1))
        price = float(close)
        return low <= price <= high
    except (TypeError, ValueError):
        return False


def _double7_today_summary(now):
    """Pending rotation due today in New York, for the dashboard reminder bar."""
    try:
        with closing(double7_db()) as conn:
            conn.execute("BEGIN")
            _, pending = double7.progress(conn)
    except sqlite3.Error:
        return None
    if pending is None or pending["due"] != now.astimezone(NY).date().isoformat():
        return None
    return {"due": pending["due"], "sell": pending["sell"], "buy": pending["buy"]}


SHORT_RESISTANCE = "阻力受阻空"
SHORT_GATE_FIELDS = ("qqq_close", "ema50", "sma200", "vix", "us10y_pct")
SHORT_REFRESH_MESSAGE = "门控快照待刷新（仅参考历史行情，不开空）"
def _inverse_etf(ticker, name_zh, leverage, *, proxy=False):
    return dict(ticker=ticker, name_zh=name_zh, leverage=leverage, proxy=proxy,
                note="纳指100大盘代理 · 无需融券" if proxy else "直接买入 · 无需融券")


SHORT_INVERSE_ETF_MAP = {
    "VOO": (
        _inverse_etf("SH", "ProShares Short S&P500", -1),
        _inverse_etf("SDS", "ProShares UltraShort S&P500", -2),
    ),
    "SPY": (
        _inverse_etf("SH", "ProShares Short S&P500", -1),
        _inverse_etf("SDS", "ProShares UltraShort S&P500", -2),
    ),
    "QQQ": (
        _inverse_etf("PSQ", "ProShares Short QQQ", -1),
        _inverse_etf("QID", "ProShares UltraShort QQQ", -2),
    ),
    "AAPL": (_inverse_etf("AAPD", "Direxion 1倍做空苹果 ETF", -1),),
    "MSFT": (_inverse_etf("MSFD", "Direxion 1倍做空微软 ETF", -1),),
    "NVDA": (
        _inverse_etf("NVDD", "Direxion 1倍做空英伟达 ETF", -1),
        _inverse_etf("NVD", "GraniteShares 2倍做空英伟达 ETF", -2),
        _inverse_etf("NVDQ", "T-Rex 2倍做空英伟达 ETF", -2),
    ),
    "GOOGL": (_inverse_etf("GGLS", "Direxion 1倍做空谷歌 ETF", -1),),
    "AMZN": (_inverse_etf("AMZD", "Direxion 1倍做空亚马逊 ETF", -1),),
    "META": (_inverse_etf("METD", "Direxion 1倍做空 Meta ETF", -1),),
    "TSLA": (
        _inverse_etf("TSLS", "Direxion 1倍做空特斯拉 ETF", -1),
        _inverse_etf("TSDD", "GraniteShares 2倍做空特斯拉 ETF", -2),
        _inverse_etf("TSLQ", "Tradr 2倍做空特斯拉 ETF", -2),
        _inverse_etf("TSLZ", "T-Rex 2倍做空特斯拉 ETF", -2),
    ),
    "AVGO": (_inverse_etf("AVS", "Direxion 1倍做空博通 ETF", -1),),
    "SPCX": (
        _inverse_etf("PSQ", "ProShares Short QQQ", -1, proxy=True),
        _inverse_etf("SNK", "GraniteShares 2倍做空 SpaceX ETF", -2),
    ),
    "ANT": (
        _inverse_etf("PSQ", "ProShares Short QQQ", -1, proxy=True),
        _inverse_etf("ANS", "GraniteShares 2倍做空 Anthropic ETF", -2),
    ),
}


def _positive_number(value):
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) and number > 0 and not isinstance(value, bool) else None


def _short_archived_macro(conn):
    if conn is None:
        return {}
    values = {}
    for symbol, field in (("^VIX", "vix"), ("^TNX", "us10y_pct")):
        try:
            rows = conn.execute(
                """SELECT p.compressed FROM kline_receipt r JOIN kline_payload p USING (digest)
                   WHERE r.ticker=? AND r.source='yahoo' ORDER BY r.id DESC LIMIT 3""", (symbol,)
            )
            for (blob,) in rows:
                try:
                    chart = json.loads(gzip.decompress(blob))["chart"]["result"][0]
                    closes = chart["indicators"]["quote"][0]["close"]
                    price = next((n for close in reversed(closes) if (n := _positive_number(close))), None)
                except (OSError, EOFError, ValueError, KeyError, IndexError, TypeError):
                    continue
                if price is not None:
                    values[field] = price
                    break
        except sqlite3.Error:
            break
    return values


def _short_gate(snapshot, levels, ndx, risk, now, conn):
    gate = dict(snapshot or {})
    source = {key: _positive_number(gate.get(key)) for key in SHORT_GATE_FIELDS}
    today = now.date().isoformat()
    confirmed = last_close(now)
    plan_date = gate.get("plan_date")
    try:
        dated = dt.date.fromisoformat(plan_date).isoformat() == plan_date and plan_date >= today
    except (TypeError, ValueError):
        dated = False
    if any(value is None for value in source.values()) or gate.get("data_status") == "fallback":
        status = "fallback"
        qqq, scan = levels.get("QQQ", {}), ndx.get("qqq", {})
        # Keep prices and averages on the same date when both snapshots are present.
        use_levels = (qqq.get("date") or "") >= (ndx.get("as_of_date") or "")
        quotes = dict(qqq_close=qqq.get("close") if use_levels else scan.get("close"),
                      ema50=qqq.get("ema50") if use_levels else scan.get("ema50"),
                      sma200=qqq.get("sma200") if use_levels else scan.get("sma200"))
        for key, value in zip(("qqq_close", "ema50", "sma200"), ("close", "ema50", "sma200")):
            if _positive_number(quotes[key]) is None:
                quotes[key] = scan.get(value) if use_levels else qqq.get(value)
        if source["vix"] is None or source["us10y_pct"] is None:
            quotes.update(_short_archived_macro(conn))
        source = {key: value if value is not None else _positive_number(quotes.get(key))
                  for key, value in source.items()}
        gate["as_of"] = gate.get("as_of") or (qqq.get("date") if use_levels else ndx.get("as_of_date"))
    elif not dated or gate.get("as_of") != confirmed.isoformat() or gate.get("data_status") == "stale":
        status = "stale"
    else:
        status = "live"

    config = risk.get("short_resistance_gate", {})
    enabled = config.get("enabled") is True and SHORT_RESISTANCE not in risk.get("disabled_setups", [])
    close, ema, sma, vix, yield_pct = (source[key] for key in SHORT_GATE_FIELDS)
    ema_pct = (close / ema - 1) * 100 if close is not None and ema is not None else None
    sma_pct = (close / sma - 1) * 100 if close is not None and sma is not None else None
    weak = any(value is not None and value < 0 for value in (ema_pct, sma_pct))
    vix_min = max(20.0, _positive_number(config.get("min_vix")) or 20.0)
    yield_min = max(5.0, _positive_number(config.get("min_us10y_pct")) or 5.0)
    vix_gap = vix - vix_min if vix is not None else None
    yield_gap = yield_pct - yield_min if yield_pct is not None else None
    vix_ok = vix_gap is not None and vix_gap >= 0
    yield_ok = yield_gap is not None and yield_gap >= 0
    stress = vix_ok or yield_ok
    active = status == "live" and gate.get("active") is True and enabled and weak and stress
    reasons = [
        label for passed, label in (
            (enabled, "阻力受阻空门控未启用"),
            (weak, "QQQ 未跌破 EMA50 或 SMA200"),
            (stress, f"VIX < {vix_min:.1f} 且 10Y < {yield_min:.2f}%"),
        ) if not passed
    ]
    candidate_day = plan_date if status == "live" else next_regular_day(confirmed).isoformat()
    _, session_close = regular_bounds(dt.date.fromisoformat(candidate_day))
    close_window = None
    if session_close:
        end = dt.datetime.fromtimestamp(session_close, NY)
        close_window = "–".join((end - dt.timedelta(minutes=m)).strftime("%H:%M") for m in (10, 5))
    inverse_map = [
        {"underlying": sym, "underlying_name_zh": TICKER_NAMES_ZH.get(sym, ""), **options[0],
         "inverse_etf_options": [dict(option) for option in options]}
        for sym, options in SHORT_INVERSE_ETF_MAP.items()
    ]
    gate.update(source, active=active, data_status=status, vix_min=vix_min, yield_min=yield_min,
                candidate_day=candidate_day, force_close_window_et=close_window,
                inverse_etf_map=inverse_map,
                reason=(SHORT_REFRESH_MESSAGE if status != "live" else " · ".join(reasons)
                        or gate.get("reason") or ("弱势门控已激活" if active else "扫描未确认门控，仅观察")),
                checks={
                    "trend_weak": dict(ok=weak, qqq_vs_ema50_pct=ema_pct, qqq_vs_sma200_pct=sma_pct),
                    "macro_stress": dict(ok=stress, vix_ok=vix_ok, vix_gap=vix_gap,
                                         yield_ok=yield_ok, yield_gap=yield_gap),
                    "config_enabled": enabled,
                })
    return gate


def _short_candidate(row, levels, risk, gate):
    sym = row.get("ticker")
    price = _positive_number(levels.get(sym, {}).get("close"))
    options = SHORT_INVERSE_ETF_MAP.get(sym, ())
    row["inverse_etf"] = dict(options[0]) if options else None
    row["inverse_etf_options"] = [dict(option) for option in options]
    low, high = (_positive_number(row.get(key)) for key in ("entry_low", "entry_high"))
    if low is None or high is None:
        parts = str(row.get("entry_zone", "")).split("-", 1)
        if len(parts) == 2:
            low, high = map(_positive_number, parts)
    in_zone = bool(price is not None and low and high and low <= price <= high)
    row.update(current_price=price, in_zone=in_zone, sizing=None,
               dist_to_entry_pct=0.0 if in_zone else (low - price) / price * 100 if price and low else None)
    if low and high and low <= high:
        entry = (low + high) / 2
        stop = _positive_number(row.get("stop_loss"))
        target = _positive_number(row.get("target_1"))
        if stop and stop > entry:
            per_share = max(.01, stop - entry)
            if _positive_number(row.get("rr_ratio")) is None and target and target < entry:
                row["rr_ratio"] = (entry - target) / (stop - entry)
            equity = _positive_number(risk.get("equity", risk.get("account_equity", 100000))) or 0
            risk_rate = _positive_number(risk.get("risk_per_trade", .01)) or 0
            configured = risk.get("short_resistance_gate", {}).get("max_position_scale", .25)
            scale = min(.25, _positive_number(configured) or 0)
            budget, notional_cap = equity * risk_rate * scale, equity * scale
            shares = int(min(budget / per_share, notional_cap / entry))
            cent = Decimal(".01")
            notional = min(Decimal(str(round(shares * entry, 2))),
                           Decimal(str(notional_cap)).quantize(cent, rounding=ROUND_DOWN))
            # A half cent must round down to keep 2x cash within the same exposure limit.
            half = (notional / 2).quantize(cent, rounding=ROUND_DOWN)
            row["sizing"] = dict(entry_mid=entry, risk_per_share=per_share, max_risk_usd=budget,
                                 max_notional_usd=notional_cap, suggested_shares=shares,
                                 notional_usd=float(notional), max_loss_usd=round(shares * per_share, 2),
                                 inverse_etf_cash_cap_usd={"-1": float(notional), "-2": float(half)})
    if not (gate["active"] and row.get("plan_date") == gate.get("plan_date")
            and row.get("ticker") in (gate.get("eligible_tickers") or [])
            and row.get("grade") == "B" and row.get("bias") == "空"
            and row.get("sizing") is not None):
        row.update(bias="观望", grade="C", status="观察",
                   trigger_rule="等待有效弱势门控及形态确认，仅观察不开空")


def _short_dashboard(intraday, levels, ndx, risk, now):
    path = DATA_DIR / "market_review.db"
    snapshot = intraday.get("short_resistance_gate")
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as conn:
            gate = _short_gate(snapshot, levels, ndx, risk, now, conn)
            paper = paper_review.short_resistance_summary(conn)
    except (sqlite3.Error, ValueError, TypeError, KeyError):
        gate = _short_gate(snapshot, levels, ndx, risk, now, None)
        paper = paper_review.short_resistance_summary(None)
    intraday["short_resistance_gate"] = gate
    for row in intraday.get("signals", []):
        if row.get("setup_type") == SHORT_RESISTANCE:
            _short_candidate(row, levels, risk, gate)
    return paper


def _annotate_today_actions(intra: dict, swing: dict, ndx: dict, watchlist: dict, now) -> dict:
    """Flag records that can be acted on in today's New York session."""
    today = now.astimezone(NY).date()
    trading = is_regular_day(today)
    last_session = previous_day(today).isoformat()
    disabled_intra = set((watchlist.get("risk_config") or {}).get("disabled_setups") or [])
    active_swing = {"突破买入", "多头回踩买入", "右侧反转试仓"} - set(
        (watchlist.get("swing_config") or {}).get("disabled_setups") or []
    )
    for row in (intra.get("signals") or []):
        row["action_today"] = bool(
            trading
            and row.get("plan_date") == today.isoformat()
            and row.get("bias") == "多"
            and row.get("grade") in ("A", "B")
            and row.get("setup_type") not in disabled_intra
            and row.get("status") != "已禁用形态"
        )
    for row in (swing.get("signals") or []):
        row["action_today"] = bool(
            trading and row.get("date") == last_session and row.get("action_signal") in active_swing
        )
    for row in (ndx.get("picks") or []):
        row["action_today"] = bool(trading and _in_buy_zone(row.get("close"), row.get("entry_zone")))
    return {"date": today.isoformat(), "trading_day": trading}


def _build_buy_picks(watchlist: dict, intraday: dict, swing: dict, kline_levels: dict) -> dict:
    """按当前生效策略（含 disabled_setups 过滤）挑选并排序核心 12 标的入选买入股票。"""
    risk_cfg = watchlist.get("risk_config") or {}
    swing_cfg = watchlist.get("swing_config") or {}
    disabled_intra = set(risk_cfg.get("disabled_setups") or [])
    disabled_swing = set(swing_cfg.get("disabled_setups") or [])

    intra_by_sym = {}
    filtered_out = []
    for r in (intraday.get("signals") or []):
        sym = r.get("ticker")
        setup = r.get("setup_type", "")
        if r.get("bias") == "多" and (setup in disabled_intra or r.get("status") == "已禁用形态"):
            filtered_out.append({"ticker": sym, "strategy": "盘中日内", "setup": setup, "reason": "v1.1已禁用负期望形态"})
            continue
        if r.get("bias") == "多" and r.get("grade") in ("A", "B") and float(r.get("rr_ratio") or 0) >= 1.5:
            intra_by_sym[sym] = r

    active_swing_actions = {"突破买入", "多头回踩买入", "右侧反转试仓"} - disabled_swing
    swing_by_sym = {}
    for r in (swing.get("signals") or []):
        sym = r.get("ticker")
        action = r.get("action_signal", "")
        if action in active_swing_actions:
            swing_by_sym[sym] = r

    picks = []
    for sym in sorted(set(intra_by_sym.keys()) | set(swing_by_sym.keys())):
        ir = intra_by_sym.get(sym)
        sr = swing_by_sym.get(sym)
        kl = kline_levels.get(sym) or {}

        if ir and sr:
            priority = 1
            priority_label = "双策略共振 · 优先"
            entry_zone = ir["entry_zone"]
            stop_loss = float(ir["stop_loss"])
            t1 = float(ir["target_1"])
            t2 = float(ir["target_2"])
            rr = float(ir.get("rr_ratio") or 0)
            strategy_tags = [f"日内 {ir['grade']}级 · {ir['setup_type']}", f"波段 · {sr['action_signal']}"]
            trigger_note = f"[日内] {ir['trigger_rule']} ｜ [波段] 买区 {sr['buy_zone']}，止损 {sr['stop_loss']}"
            horizon = f"日内 + {sr.get('hold_horizon', '3–15D')}"
        elif ir:
            priority = 2 if ir.get("grade") == "A" else 3
            priority_label = "重点候选" if priority == 2 else "轻仓试仓"
            entry_zone = ir["entry_zone"]
            stop_loss = float(ir["stop_loss"])
            t1 = float(ir["target_1"])
            t2 = float(ir["target_2"])
            rr = float(ir.get("rr_ratio") or 0)
            strategy_tags = [f"日内 {ir['grade']}级 · {ir['setup_type']}"]
            trigger_note = ir["trigger_rule"]
            horizon = "当日日内（收盘前平仓）"
        else:
            action = sr["action_signal"]
            priority = 2 if action in ("突破买入", "多头回踩买入") else 3
            priority_label = "重点候选" if priority == 2 else "轻仓试仓"
            entry_zone = sr["buy_zone"]
            stop_loss = float(sr["stop_loss"])
            t1 = float(sr["target_1"])
            t2 = float(sr["target_2"])
            mid = _parse_zone_mid(entry_zone) or float(sr.get("close") or 0)
            risk_per_sh = max(mid - stop_loss, 0.01)
            rr = round((t1 - mid) / risk_per_sh, 2) if mid > 0 else 0.0
            strategy_tags = [f"日K波段 · {action}"]
            trigger_note = sr["trailing_exit_rule"]
            horizon = sr.get("hold_horizon", "5–15交易日")

        mid_entry = _parse_zone_mid(entry_zone) or float(kl.get("close") or (sr.get("close") if sr else 0) or 0)
        risk_per_share = round(max(mid_entry - stop_loss, 0.01), 2) if mid_entry > 0 else 0.0
        stop_pct = round((risk_per_share / mid_entry) * 100.0, 2) if mid_entry > 0 else 0.0

        selection_sources = [
            {"strategy": strategy, "rule": signal.get("setup_type") if strategy == "日内" else signal.get("action_signal"),
             "selected_at": signal.get("updated_at"), "trigger_source": signal.get("trigger_source")}
            for strategy, signal in (("日内", ir), ("波段", sr))
            if signal
        ]
        picks.append(
            {
                "ticker": sym,
                "action_today": bool((ir and ir.get("action_today")) or (sr and sr.get("action_today"))),
                "priority": priority,
                "priority_label": priority_label,
                "strategies": strategy_tags,
                "selection_sources": selection_sources,
                "close": kl.get("close") if kl.get("close") is not None else (sr.get("close") if sr else None),
                "change_pct": kl.get("change_pct"),
                "volume": kl.get("volume"),
                "dollar_volume": kl.get("dollar_volume"),
                "vol_ratio": kl.get("vol_ratio"),
                "vwap_15m": kl.get("vwap_15m"),
                "entry_zone": entry_zone,
                "entry_mid": round(mid_entry, 2),
                "stop_loss": round(stop_loss, 2),
                "risk_per_share": risk_per_share,
                "stop_pct": stop_pct,
                "target_1": round(t1, 2),
                "target_2": round(t2, 2),
                "rr_ratio": rr,
                "horizon": horizon,
                "trigger_note": trigger_note,
            }
        )

    picks.sort(key=lambda x: (x["priority"], -float(x.get("rr_ratio") or 0), -float(x.get("vol_ratio") or 0)))
    return {
        "strategy_version": watchlist.get("strategy_version", "v1.1"),
        "count": len(picks),
        "picks": picks,
        "filtered_out": filtered_out,
    }


def init_ops_tables() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DATA_DIR / "market_review.db")
    try:
        # WAL keeps dashboard reads from blocking the scheduler's short writes.
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS job_runs_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_type TEXT NOT NULL,
                trigger_source TEXT NOT NULL,
                status TEXT NOT NULL,
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL,
                duration_ms INTEGER NOT NULL,
                summary TEXT DEFAULT '',
                error TEXT DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS idx_job_runs_started ON job_runs_log(started_at DESC);

            CREATE TABLE IF NOT EXISTS push_delivery_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel TEXT NOT NULL,
                target TEXT NOT NULL,
                title TEXT DEFAULT '',
                message TEXT NOT NULL,
                status TEXT NOT NULL,
                latency_ms INTEGER DEFAULT 0,
                detail TEXT DEFAULT '',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_push_delivery_created ON push_delivery_log(created_at DESC);

            CREATE TABLE IF NOT EXISTS double7_manual_holdings (
                ticker TEXT PRIMARY KEY CHECK (ticker IN ('VOO', 'XLK')),
                cost_price REAL NOT NULL CHECK (cost_price > 0),
                quantity REAL NOT NULL CHECK (quantity > 0)
            );
            CREATE TABLE IF NOT EXISTS double7_manual_trades (
                id INTEGER PRIMARY KEY,
                ticker TEXT NOT NULL CHECK (ticker IN ('VOO', 'XLK')),
                side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
                traded_at TEXT NOT NULL,
                price TEXT NOT NULL,
                quantity TEXT NOT NULL
            );
            """
        )
        double7.initialize(conn)
        momentum_alerts.initialize(conn)
        conn.commit()
    finally:
        conn.close()
    with closing(a3_db()) as a3_conn, a3_conn:
        a3.initialize(a3_conn)
        ai_connections.initialize(a3_conn)
    with closing(a3_2x_db()) as a3_2x_conn, a3_2x_conn:
        a3_2x.initialize(a3_2x_conn)
    with closing(monthly_mom_db()) as mm_conn, mm_conn:
        monthly_momentum.init(mm_conn)
    with closing(donchian_db()) as don_conn, don_conn:
        donchian_turtle.init(don_conn)
    with closing(pure_donchian_manual_db()) as conn, conn:
        donchian_turtle.init(conn)


def log_cleanup_cutoff(payload: dict) -> str | None:
    scope = payload.get("scope", "older")
    if scope == "all":
        return None
    if scope != "older":
        raise ValueError("请选择「几天前」或「全部」")
    days = payload.get("days", 1)
    if type(days) is not int or days < 1:
        raise ValueError("天数必须为大于 0 的整数")
    try:
        cutoff = dt.datetime.now(TZ_JST) - dt.timedelta(days=days)
    except OverflowError as exc:
        raise ValueError("天数超出可处理范围") from exc
    return cutoff.isoformat(timespec="seconds")


def read_log_page(kind: str, query: dict) -> dict:
    table, fields = {
        "pushes": ("push_delivery_log", ("channel", "status")),
        "jobs": ("job_runs_log", ("job_type",)),
    }[kind]
    # Existing callers without pagination request the latest 50 rows by default.
    default_limit = 10 if "page" in query else 50
    limit = max(1, min(200, int(query.get("limit", [default_limit])[0])))
    page = int(query.get("page", [1])[0])
    if page < 1:
        raise ValueError("页码必须是正整数")
    clauses, params = [], []
    for field in fields:
        value = query.get(field, [""])[0].strip()
        if value:
            clauses.append(f"{field} = ?")
            params.append(value)
    if "through_id" in query:
        through_id = int(query["through_id"][0])
        if not 0 <= through_id <= 2**63 - 1:
            raise ValueError("日志编号超出范围")
        clauses.append("id <= ?")
        params.append(through_id)
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    conn = sqlite3.connect(DATA_DIR / "market_review.db")
    conn.row_factory = sqlite3.Row
    try:
        # A concurrent insert or cleanup must not split the count and page across snapshots.
        conn.execute("BEGIN")
        total, newest_id = conn.execute(
            f"SELECT COUNT(*), COALESCE(MAX(id), 0) FROM {table}{where}", params
        ).fetchone()
        pages = max(1, (total + limit - 1) // limit)
        page = min(page, pages)
        items = [dict(row) for row in conn.execute(
            f"SELECT * FROM {table}{where} ORDER BY id DESC LIMIT ? OFFSET ?",
            (*params, limit, (page - 1) * limit),
        )]
    finally:
        conn.close()
    return {"items": items, "count": len(items), "total": total, "page": page,
            "pages": pages, "through_id": newest_id}


def record_job_log(
    job_type: str,
    trigger_source: str,
    status: str,
    started_at: str,
    duration_ms: int,
    summary: str = "",
    error: str = "",
) -> None:
    conn = sqlite3.connect(DATA_DIR / "market_review.db")
    try:
        conn.execute(
            """
            INSERT INTO job_runs_log
            (job_type, trigger_source, status, started_at, finished_at, duration_ms, summary, error)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job_type,
                trigger_source,
                status,
                started_at,
                dt.datetime.now(TZ_JST).isoformat(timespec="seconds"),
                int(duration_ms),
                summary[:500],
                error[:500],
            ),
        )
        conn.commit()
    finally:
        conn.close()


def record_push_log(
    channel: str,
    target: str,
    title: str,
    message: str,
    status: str,
    latency_ms: int = 0,
    detail: str = "",
) -> int:
    conn = sqlite3.connect(DATA_DIR / "market_review.db")
    try:
        cur = conn.execute(
            """
            INSERT INTO push_delivery_log
            (channel, target, title, message, status, latency_ms, detail, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                channel,
                target,
                title[:200],
                message[:1000],
                status,
                int(latency_ms),
                detail[:500],
                dt.datetime.now(TZ_JST).isoformat(timespec="seconds"),
            ),
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def dashboard_url(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError("看板地址请填写完整的 http 或 https 网址")
    url = value.strip()
    if not url:
        return ""
    parsed = urllib.parse.urlsplit(url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None
            or parsed.password is not None or parsed.port == 0 or "\\" in url
            or any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in url)
            or parsed.hostname in ("localhost", "0.0.0.0", "::", "::1", "host.docker.internal", "host.orb.internal")
            or parsed.hostname.startswith("127.")):
        raise ValueError("请填写手机可访问的 Tailscale 看板网址，含协议和所需端口，不含账号密码")
    return url


def format_imessage(body: str, url: str) -> str:
    message = "[KLP] " + body.strip()
    return message + "\n" + url if url else message


def _load_app_config(mask_secrets: bool = False) -> dict:
    cfg = {**DEFAULT_APP_CONFIG, "tailscale_dashboard_url": os.getenv("KLINE_TAILSCALE_URL", ""),
           **_read_json(APP_CONFIG_PATH, {})}
    if mask_secrets and cfg.get("imessage_webhook_token"):
        cfg["imessage_webhook_token"] = "******"
    return cfg


def _save_app_config(patch: dict) -> dict:
    current = _load_app_config(mask_secrets=False)
    for key in DEFAULT_APP_CONFIG:
        if key not in patch:
            continue
        if key == "imessage_webhook_token" and patch[key] == "******":
            continue
        current[key] = dashboard_url(patch[key]) if key == "tailscale_dashboard_url" else patch[key]
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    APP_CONFIG_PATH.write_text(json.dumps(current, ensure_ascii=False, indent=2), encoding="utf-8")

    if isinstance(patch.get("risk_config"), dict) or isinstance(patch.get("swing_config"), dict):
        wl = _read_json(WATCHLIST_PATH, {})
        if isinstance(patch.get("risk_config"), dict):
            wl["risk_config"] = {**(wl.get("risk_config") or {}), **patch["risk_config"]}
        if isinstance(patch.get("swing_config"), dict):
            wl["swing_config"] = {**(wl.get("swing_config") or {}), **patch["swing_config"]}
        WATCHLIST_PATH.write_text(json.dumps(wl, ensure_ascii=False, indent=2), encoding="utf-8")

    return _load_app_config(mask_secrets=True)


def _write_portfolio_config(cfg: dict) -> None:
    cfg = {**cfg, "capital_default_usd": DEFAULT_PORTFOLIO_CONFIG["capital_usd"]}
    PORTFOLIO_CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = PORTFOLIO_CONFIG_PATH.with_suffix(f".{uuid4().hex}.tmp")
    try:
        tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(PORTFOLIO_CONFIG_PATH)
    finally:
        tmp.unlink(missing_ok=True)


def _upgrade_portfolio_capital() -> None:
    cfg = _read_json(PORTFOLIO_CONFIG_PATH, {})
    if not isinstance(cfg, dict) or "capital_default_usd" in cfg:
        return
    try:
        saved = float(cfg.get("capital_usd") or 0)
    except (TypeError, ValueError):
        return
    if saved == 20_000:
        _write_portfolio_config({**cfg, "capital_usd": DEFAULT_PORTFOLIO_CONFIG["capital_usd"]})


def _load_portfolio_config() -> dict:
    raw = _read_json(PORTFOLIO_CONFIG_PATH, {})
    cfg = {**DEFAULT_PORTFOLIO_CONFIG, **(raw if isinstance(raw, dict) else {})}
    default_capital = DEFAULT_PORTFOLIO_CONFIG["capital_usd"]
    capital = max(100.0, float(cfg.get("capital_usd") or default_capital))
    core_pct = max(0.0, min(100.0, float(cfg.get("core_pct") if cfg.get("core_pct") is not None else 60.0)))
    sat_pct = round(100.0 - core_pct, 2)
    slots = max(1, min(10, int(cfg.get("satellite_slots") or 5)))
    holdings = {}
    raw_h = cfg.get("holdings")
    if isinstance(raw_h, dict):
        for k, v in raw_h.items():
            sym = str(k).strip().upper()
            try:
                qty = float(v)
            except (TypeError, ValueError):
                continue
            if sym and qty > 0:
                holdings[sym] = round(qty, 4)
    return {
        "capital_usd": round(capital, 2),
        "core_pct": round(core_pct, 2),
        "satellite_pct": sat_pct,
        "satellite_slots": slots,
        "use_sma200_gate": bool(cfg.get("use_sma200_gate", True)),
        "allow_fractional": bool(cfg.get("allow_fractional", True)),
        "holdings": holdings,
    }


def _save_portfolio_config(patch: dict) -> dict:
    current = _load_portfolio_config()
    if "capital_usd" in patch:
        val = float(patch["capital_usd"])
        if val < 100:
            raise ValueError("总本金需至少 $100")
        current["capital_usd"] = round(val, 2)
    if "core_pct" in patch:
        cp = float(patch["core_pct"])
        if not (0.0 <= cp <= 100.0):
            raise ValueError("核心底仓比例需在 0–100% 之间")
        current["core_pct"] = round(cp, 2)
        current["satellite_pct"] = round(100.0 - current["core_pct"], 2)
    elif "satellite_pct" in patch:
        sp = float(patch["satellite_pct"])
        if not (0.0 <= sp <= 100.0):
            raise ValueError("动量卫星比例需在 0–100% 之间")
        current["satellite_pct"] = round(sp, 2)
        current["core_pct"] = round(100.0 - current["satellite_pct"], 2)
    if "satellite_slots" in patch:
        sl = int(patch["satellite_slots"])
        if not (1 <= sl <= 10):
            raise ValueError("卫星槽位数需在 1–10 之间")
        current["satellite_slots"] = sl
    if "use_sma200_gate" in patch:
        current["use_sma200_gate"] = bool(patch["use_sma200_gate"])
    if "allow_fractional" in patch:
        current["allow_fractional"] = bool(patch["allow_fractional"])
    if "holdings" in patch:
        if not isinstance(patch["holdings"], dict):
            raise ValueError("holdings 必须是对象")
        cleaned = {}
        for k, v in patch["holdings"].items():
            sym = str(k).strip().upper()
            if not sym:
                continue
            qty = float(v or 0)
            if qty < 0:
                raise ValueError(f"{sym} 持仓股数不能为负")
            if qty > 0:
                cleaned[sym] = round(qty, 4)
        current["holdings"] = cleaned
    _write_portfolio_config(current)
    return _load_portfolio_config()


def _build_core_satellite_portfolio(kline_levels: dict, ndx: dict) -> dict:
    cfg = _load_portfolio_config()
    capital = cfg["capital_usd"]
    core_pct = cfg["core_pct"]
    sat_pct = cfg["satellite_pct"]
    slots = cfg["satellite_slots"]
    use_gate = cfg["use_sma200_gate"]
    allow_frac = cfg["allow_fractional"]
    holdings = cfg["holdings"]

    core_budget = round(capital * core_pct / 100.0, 2)
    sat_budget = round(capital - core_budget, 2)
    slot_budget = round(sat_budget / slots, 2) if slots > 0 else 0.0

    core_quote = (ndx or {}).get("core_quote") or {}
    daily_quote = kline_levels.get("VOO") or {}
    if (core_quote.get("ticker") != "VOO" or not core_quote.get("close")
            or (daily_quote.get("close") and (daily_quote.get("date") or "") > (core_quote.get("date") or ""))):
        core_quote = daily_quote
    core_close = float(core_quote.get("close") or 0.0)

    qqq = (ndx.get("qqq") or {}) if isinstance(ndx, dict) else {}
    qqq_close = float(qqq.get("close") or 0.0)
    qqq_sma200 = float(qqq.get("sma200") or 0.0)
    qqq_ema20 = float(qqq.get("ema20") or 0.0)
    qqq_chg = qqq.get("change_pct")
    gate_open = bool(qqq_close > 0 and qqq_sma200 > 0 and qqq_close > qqq_sma200)
    effective_sat_active = (not use_gate) or gate_open

    def _calc_shares(usd_amt: float, px: float):
        if px <= 0:
            return None
        return round(usd_amt / px, 4) if allow_frac else float(int(usd_amt // px))

    raw_rs = ((ndx.get("by_strategy") or {}).get("RS-Momentum") or []) if isinstance(ndx, dict) else []
    if not raw_rs and isinstance(ndx, dict):
        raw_rs = [p for p in (ndx.get("picks") or []) if "RS-Momentum" in (p.get("matched_strategies") or [p.get("strategy_id")])]
    raw_rs = sorted(raw_rs, key=lambda x: float(x.get("score") or 0.0), reverse=True)

    candidates = []
    cand_by_sym = {}
    for idx_c, p in enumerate(raw_rs[:slots], 1):
        sym = str(p.get("ticker") or "").upper()
        px = float(p.get("close") or 0.0)
        sh = _calc_shares(slot_budget, px)
        notional = round(sh * px, 2) if (sh is not None and px > 0) else 0.0
        item = {
            "rank": idx_c,
            "ticker": sym,
            "name_zh": p.get("name_zh") or TICKER_NAMES_ZH.get(sym, ""),
            "close": round(px, 2) if px > 0 else None,
            "change_pct": p.get("change_pct"),
            "score": round(float(p.get("score") or 0.0), 2),
            "chg_60d": p.get("chg_60d"),
            "chg_20d": p.get("chg_20d"),
            "ema20": p.get("ema20"),
            "stop_loss": p.get("stop_loss"),
            "stop_pct": p.get("stop_pct"),
            "slot_budget": slot_budget,
            "preview_shares": sh,
            "preview_notional": notional,
        }
        candidates.append(item)
        cand_by_sym[sym] = item

    allocations = []
    target_syms = set()

    def _append_alloc(role: str, sym: str, target_pct: float, target_usd: float, px, stop_loss=None, ema20=None, rule: str = ""):
        target_syms.add(sym)
        cur_sh = float(holdings.get(sym, 0.0))
        tgt_sh = _calc_shares(target_usd, px) if (px and px > 0) else None
        cur_usd = round(cur_sh * px, 2) if (px and px > 0) else None
        if tgt_sh is not None:
            delta_sh = round(tgt_sh - cur_sh, 4)
            delta_usd = round(delta_sh * px, 2)
            if abs(delta_usd) < 25.0:
                act_type, act_label = "hold", "持有不动"
            elif delta_sh > 0:
                act_type, act_label = "buy", f"买入 {delta_sh:g} 股"
            else:
                act_type, act_label = "sell", f"卖出 {abs(delta_sh):g} 股"
        else:
            delta_sh = None
            delta_usd = round(target_usd, 2)
            act_type = "park" if target_usd > 0 else "hold"
            act_label = f"停泊 ${target_usd:,.0f}" if target_usd > 0 else "持有不动"
        if sym == "VOO" and tgt_sh is None:
            act_type, act_label = "wait", "等待 VOO 行情"
            delta_usd = None
        allocations.append(
            {
                "role": role,
                "ticker": sym,
                "name_zh": TICKER_NAMES_ZH.get(sym, ""),
                "target_pct": round(target_pct, 2),
                "target_usd": round(target_usd, 2),
                "price": round(px, 2) if (px and px > 0) else None,
                "target_shares": tgt_sh,
                "current_shares": cur_sh,
                "current_usd": cur_usd,
                "delta_shares": delta_sh,
                "delta_usd": delta_usd,
                "action_type": act_type,
                "action_label": act_label,
                "stop_loss": stop_loss,
                "ema20": ema20,
                "rule": rule,
            }
        )

    if core_budget > 0:
        _append_alloc(
            "核心底仓",
            "VOO",
            core_pct,
            core_budget,
            core_close if core_close > 0 else None,
            rule="长期持有标普 500 底仓，每季/半年与卫星仓再平衡",
        )

    if sat_budget > 0:
        if effective_sat_active and candidates:
            used_sat_usd = 0.0
            per_slot_pct = round(sat_pct / slots, 2)
            for c in candidates:
                used_sat_usd += slot_budget
                _append_alloc(
                    f"动量卫星 #{c['rank']}",
                    c["ticker"],
                    per_slot_pct,
                    slot_budget,
                    c["close"],
                    stop_loss=c["stop_loss"],
                    ema20=c["ema20"],
                    rule=f"RS-Momentum 得分 {c['score']} · 破止损 {c['stop_loss']} 或收盘破 EMA20({c['ema20']}) 离场",
                )
            rem_usd = round(sat_budget - used_sat_usd, 2)
            if rem_usd >= 1.0:
                rem_pct = round(sat_pct - per_slot_pct * len(candidates), 2)
                _append_alloc(
                    "卫星余款停泊",
                    "SHY",
                    max(0.0, rem_pct),
                    rem_usd,
                    None,
                    rule="动量入选不足满槽，余款停泊 SHY / 货币基金吃息",
                )
        else:
            reason = (
                f"QQQ ({qqq_close:.2f}) ≤ SMA200 ({qqq_sma200:.2f})，避险门控关闭，卫星仓全额停泊 SHY 吃息"
                if (use_gate and not gate_open)
                else "当前无 RS-Momentum 达标标的，卫星仓暂泊 SHY / 现金"
            )
            _append_alloc("卫星避险停泊", "SHY", sat_pct, sat_budget, None, rule=reason)

    for sym, qty in sorted(holdings.items()):
        if sym in target_syms or qty <= 0:
            continue
        kl_px = (kline_levels.get(sym) or {}).get("close")
        px = float(kl_px) if kl_px else (cand_by_sym.get(sym, {}).get("close") or None)
        awaiting_voo = sym == "SPY" and core_budget > 0 and not core_close
        allocations.append(
            {
                "role": "待清仓退出",
                "ticker": sym,
                "name_zh": TICKER_NAMES_ZH.get(sym, ""),
                "target_pct": 0.0,
                "target_usd": 0.0,
                "price": round(px, 2) if (px and px > 0) else None,
                "target_shares": 0.0,
                "current_shares": qty,
                "current_usd": round(qty * px, 2) if (px and px > 0) else None,
                "delta_shares": round(-qty, 4),
                "delta_usd": round(-qty * px, 2) if (px and px > 0) else None,
                "action_type": "wait" if awaiting_voo else "sell",
                "action_label": "等待 VOO 行情后核对换仓" if awaiting_voo else f"清仓卖出 {qty:g} 股",
                "stop_loss": None,
                "ema20": None,
                "rule": "原 SPY 底仓调为 VOO，按各自价格核对股数" if sym == "SPY" else "已移出当前目标组合或门控已关闭，按纪律清仓转入 SHY / 现金",
            }
        )

    return {
        "config": cfg,
        "as_of_date": (ndx.get("as_of_date") if isinstance(ndx, dict) else None) or core_quote.get("date"),
        "core_quote": {"ticker": "VOO", "close": core_close or None, "change_pct": core_quote.get("change_pct"),
                       "date": core_quote.get("date")},
        "spy_quote": kline_levels.get("SPY") or {},
        "qqq_gate": {
            "close": round(qqq_close, 2) if qqq_close > 0 else None,
            "sma200": round(qqq_sma200, 2) if qqq_sma200 > 0 else None,
            "ema20": round(qqq_ema20, 2) if qqq_ema20 > 0 else None,
            "change_pct": qqq_chg,
            "gate_open": gate_open,
            "use_sma200_gate": use_gate,
            "effective_satellite_active": effective_sat_active,
        },
        "budgets": {
            "capital_usd": capital,
            "core_usd": core_budget,
            "satellite_usd": sat_budget,
            "slot_usd": slot_budget,
        },
        "allocations": allocations,
        "candidates": candidates,
        "backtest_5y": _read_json(_research_snapshot("portfolio_replay_voo.json"), {}),
    }


def _paper_db():
    conn = sqlite3.connect(DATA_DIR / "market_review.db", timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def _paper_view(conn, state, capital: int) -> dict:
    if state is None:
        return {
            "waiting": True,
            "capital_cents": capital,
            "cash_cents": capital,
            "equity_cents": capital,
            "pnl_cents": 0,
            "started_on": None,
            "last_signal_day": None,
            "positions": [],
            "trades": [],
        }
    positions, market = [], 0
    for row in conn.execute(
        "SELECT ticker,qty,cost_price,last_price,last_day FROM portfolio_paper_positions ORDER BY ticker"
    ):
        ticker = row["ticker"]
        qty, cost, price = float(row["qty"]), float(row["cost_price"]), float(row["last_price"])
        value = int(round(qty * price * 100))
        market += value
        positions.append(
            {
                "ticker": ticker,
                "name_zh": TICKER_NAMES_ZH.get(ticker, ""),
                "qty": round(qty, 4),
                "cost_price": round(cost, 4),
                "last_price": round(price, 4),
                "last_day": row["last_day"],
                "market_cents": value,
                "pnl_cents": int(round(qty * (price - cost) * 100)),
            }
        )
    cash = int(state["cash_cents"])
    equity = cash + market
    capital = int(state["capital_cents"])
    trades = [
        dict(row)
        for row in conn.execute(
            "SELECT day,ticker,side,qty,price,amount_cents,reason FROM portfolio_paper_trades "
            "ORDER BY id DESC LIMIT 30"
        )
    ]
    return {
        "waiting": False,
        "capital_cents": capital,
        "cash_cents": cash,
        "equity_cents": equity,
        "pnl_cents": equity - capital,
        "started_on": state["started_on"],
        "last_signal_day": state["last_signal_day"],
        "positions": positions,
        "trades": trades,
    }


def _paper_portfolio_reset() -> None:
    with SATELLITE_LOCK, closing(_paper_db()) as conn:
        satellite_paper.init(conn)
        with conn:
            for table in satellite_paper.TABLES:
                conn.execute(f"DELETE FROM {table}")


def _portfolio_payload(kline_levels: dict, ndx: dict) -> dict:
    pf = _build_core_satellite_portfolio(kline_levels, ndx)
    with closing(_paper_db()) as conn:
        conn.execute("BEGIN")
        books = satellite_paper.view(conn, round(pf["budgets"]["capital_usd"] * 100))
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='portfolio_paper'").fetchone():
            old = conn.execute("SELECT * FROM portfolio_paper WHERE id=1").fetchone()
            if old:
                books["legacy"] = _paper_view(conn, old, old["capital_cents"])
                books["legacy"]["status"] = "历史账户 · 信号日建议价成交，已归档"
        market_error = ndx.get("portfolio_error") if ndx else None
        if market_error:
            for model in satellite_paper.engine.MODELS:
                books[model]["status"] += " · " + market_error
        pf.update(paper=books["top5"], paper_accounts=books,
                  buffer_replay=_read_json(_research_snapshot("satellite_buffer_replay.json"), {}))
    return pf


def _refresh_paper_portfolio() -> None:
    """Advance both accounts even when the dashboard is closed."""
    market = _read_json(DATA_DIR / "core_satellite_market.json", {})
    if market:
        with SATELLITE_LOCK, closing(_paper_db()) as conn:
            satellite_paper.sync(conn, market, _load_portfolio_config())


def _refresh_monthly_momentum(notify: bool = True) -> tuple[bool, str]:
    """Advance Monthly Momentum Core+Satellite accounts and optionally send iMessage alerts."""
    market = _read_json(DATA_DIR / "core_satellite_market.json", {})
    if not market or "confirmed" not in market:
        return False, "尚未生成行情快照，请先执行「扫描纳指 100」或每日更新"
    with MONTHLY_MOM_LOCK, closing(monthly_mom_db()) as conn:
        monthly_momentum.sync(conn, market)
        sent = monthly_momentum.deliver(conn, dt.datetime.now(NY), partial(send_signal_digest, "mm_ew_40_60")) if notify else 0
    return True, f"已同步月度动量·核卫模拟账户（确认收盘 {market['confirmed']}，新推送 {sent} 条）"


def _refresh_donchian_turtle(notify: bool = True) -> tuple[bool, str]:
    """Advance Donchian-20 Turtle Breakout accounts and optionally send iMessage alerts."""
    market = _read_json(DATA_DIR / "core_satellite_market.json", {})
    if not market or "confirmed" not in market:
        return False, "尚未生成行情快照，请先执行「扫描纳指 100」或每日更新"
    with DONCHIAN_LOCK, closing(donchian_db()) as conn:
        donchian_turtle.sync(conn, market)
        sent = donchian_turtle.deliver(conn, dt.datetime.now(NY), partial(send_signal_digest, "donchian_20")) if notify else 0
    return True, f"已同步海龟突破·Donchian模拟账户（确认收盘 {market['confirmed']}，新推送 {sent} 条）"


def send_imessage(target: str, message: str, webhook_url: str = "", webhook_token: str = "") -> tuple[bool, str, int]:
    t0 = time.monotonic()
    if webhook_url:
        headers = {"Content-Type": "application/json"}
        if webhook_token:
            headers["Authorization"] = f"Bearer {webhook_token}"
        body = json.dumps({"target": target, "message": message}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(webhook_url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=IMESSAGE_WEBHOOK_TIMEOUT) as resp:
                ms = int((time.monotonic() - t0) * 1000)
                return True, f"webhook HTTP {resp.status}", ms
        except urllib.error.HTTPError as exc:
            with exc:
                detail = f"webhook HTTP {exc.code}"
                try:
                    payload = json.loads(exc.read(8192))
                    if isinstance(payload, dict):
                        reason = payload.get("detail") or payload.get("error")
                        if isinstance(reason, str) and reason:
                            detail += f": {reason}"
                except (OSError, ValueError):
                    pass
            return False, detail, int((time.monotonic() - t0) * 1000)
        except TimeoutError:
            ms = int((time.monotonic() - t0) * 1000)
            return False, f"等待 Webhook 响应超时（{IMESSAGE_WEBHOOK_TIMEOUT} 秒），请查看 Mac 转发器日志", ms
        except urllib.error.URLError as exc:
            ms = int((time.monotonic() - t0) * 1000)
            return False, f"无法连接 Webhook：{exc.reason}", ms
        except Exception as exc:
            ms = int((time.monotonic() - t0) * 1000)
            return False, f"webhook error: {exc}", ms

    if sys.platform != "darwin":
        ms = int((time.monotonic() - t0) * 1000)
        return False, "当前运行在 Linux 容器内无法直接调用 macOS Messages，请配置 imessage_webhook_url（如 http://host.docker.internal:9911/imessage）", ms

    applescript = (
        "on run {targetBuddy, msgText}\n"
        '  tell application "Messages"\n'
        "    set targetService to 1st account whose service type = iMessage\n"
        "    set targetChat to participant targetBuddy of targetService\n"
        "    send msgText to targetChat\n"
        "  end tell\n"
        "end run"
    )
    try:
        res = subprocess.run(
            ["osascript", "-e", applescript, target, message],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        ms = int((time.monotonic() - t0) * 1000)
        if res.returncode == 0:
            return True, "osascript ok", ms
        return False, (res.stderr or res.stdout or f"rc={res.returncode}").strip(), ms
    except Exception as exc:
        ms = int((time.monotonic() - t0) * 1000)
        return False, str(exc), ms


def strategy_imessage_enabled(strategy_key: str, cfg: dict) -> bool:
    return cfg.get("imessage_enabled") is True and not is_retired(STRATEGY_METRICS, strategy_key)


def send_signal_digest(strategy_key: str, title: str, lines: list[str]) -> str:
    if not lines:
        return "disabled"
    try:
        cfg = _load_app_config()
        if not strategy_imessage_enabled(strategy_key, cfg):
            return "disabled"
        target = (cfg.get("imessage_target") or "").strip()
        message = format_imessage("\n".join([title, *lines]), dashboard_url(cfg.get("tailscale_dashboard_url", "")))
        if target:
            ok, detail, latency = send_imessage(
                target, message, cfg.get("imessage_webhook_url") or "", cfg.get("imessage_webhook_token") or ""
            )
        else:
            ok, detail, latency = False, "请填写 iMessage 收件人", 0
        record_push_log("imessage", target, title, message, "ok" if ok else "failed", latency, detail)
        return "sent" if ok else "failed"
    except Exception as exc:
        print(f"[SCHED] iMessage digest failed: {type(exc).__name__}", file=sys.stderr, flush=True)
        return "failed"


def double7_db():
    conn = sqlite3.connect(DATA_DIR / "market_review.db", timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def a3_db():
    conn = sqlite3.connect(DATA_DIR / "a3_review.db", timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def a3_2x_db():
    conn = sqlite3.connect(DATA_DIR / "a3_2x_review.db", timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def monthly_mom_db():
    conn = sqlite3.connect(DATA_DIR / "monthly_momentum.db", timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def donchian_db():
    conn = sqlite3.connect(DATA_DIR / "donchian_turtle.db", timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def pure_donchian_manual_db():
    conn = sqlite3.connect(DATA_DIR / "donchian_pure_manual.db", timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def donchian_manual_route(path):
    prefix = "/api/donchian-pure/manual-"
    if path.startswith(prefix):
        return "/api/donchian/manual-" + path[len(prefix):], pure_donchian_manual_db
    return path, donchian_db


def save_double7_manual_holdings(holdings: dict, db=double7_db, tickers=("VOO", "XLK")) -> dict:
    if not isinstance(holdings, dict):
        raise ValueError("手动持仓格式无效。")
    normalized = {str(k).strip().upper(): v for k, v in holdings.items()}
    if normalized.keys() - set(tickers):
        label = "、".join(tickers) if len(tickers) <= 10 else f"股票池内 {len(tickers)} 只标的"
        raise ValueError(f"手动持仓只支持 {label}。")
    rows = []
    for ticker, holding in normalized.items():
        if not isinstance(holding, dict):
            raise ValueError(f"{ticker} 持仓格式无效。")
        cost_price, quantity = holding.get("cost_price"), holding.get("quantity")
        for value in (cost_price, quantity):
            if type(value) not in (int, float) or not 0.00000001 <= value <= 1000000000:
                raise ValueError(f"{ticker} 的成本价和数量须介于 0.00000001 和 10 亿之间。")
        rows.append((ticker, cost_price, quantity))
    with closing(db()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM double7_manual_trades LIMIT 1").fetchone():
            raise ValueError("已有成交记录，请通过买入或卖出更新持仓。")
        conn.execute("DELETE FROM double7_manual_holdings")
        conn.executemany("INSERT INTO double7_manual_holdings VALUES (?, ?, ?)", rows)
        return double7_manual_ledger(conn)


def double7_manual_ledger(conn) -> dict:
    positions = {
        row["ticker"]: (Decimal(str(row["quantity"])), Decimal(str(row["cost_price"])))
        for row in conn.execute("SELECT * FROM double7_manual_holdings")
    }
    trades = []
    wins = sells = 0
    profit = loss = Decimal(0)
    for row in conn.execute("SELECT * FROM double7_manual_trades ORDER BY traded_at, id"):
        trade = dict(row)
        ticker = row["ticker"]
        quantity, price = Decimal(row["quantity"]), Decimal(row["price"])
        held, average = positions.get(ticker, (Decimal(0), Decimal(0)))
        trade["pnl"] = None
        if row["side"] == "buy":
            positions[ticker] = (held + quantity, (held * average + quantity * price) / (held + quantity))
        else:
            if quantity > held:
                raise ValueError(f"{ticker} 在该笔卖出时持仓不足，请检查成交时间和数量。")
            pnl = ((price - average) * quantity).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            trade["pnl"] = str(pnl + Decimal(0))
            positions[ticker] = (held - quantity, average)
            sells += 1
            wins += pnl > 0
            profit += max(pnl, 0)
            loss += min(pnl, 0)
        trades.append(trade)
    return {
        "holdings": {
            ticker: {"quantity": str(quantity), "cost_price": str(average)}
            for ticker, (quantity, average) in positions.items() if quantity > 0
        },
        "trades": trades[::-1],
        "profit": str(profit),
        "loss": str(loss),
        "pnl": str(profit + loss),
        "wins": wins,
        "sells": sells,
    }


def double7_manual_valuation(db=double7_db, marks_db=None) -> dict:
    with closing(db()) as ledger_conn, (closing(marks_db()) if marks_db else nullcontext(ledger_conn)) as conn:
        ledger_conn.execute("BEGIN")
        holdings = double7_manual_ledger(ledger_conn)["holdings"]
        if marks_db:
            conn.execute("BEGIN")
        rows = conn.execute(
            "SELECT symbol, close FROM double7_symbol_marks "
            "WHERE day=(SELECT MAX(day) FROM double7_symbol_marks)"
        ).fetchall()
        closes = {row[0]: row[1] for row in rows}
        close_source = "最近收盘"
        if not closes:
            mark = conn.execute(
                "SELECT day, base_symbol, base_close, xlk FROM double7_marks ORDER BY day DESC LIMIT 1"
            ).fetchone()
            if mark:
                closes = {mark[1]: mark[2], "XLK": mark[3]}
                close_source = f"{mark[0]} 收盘"
    quotes = {}
    total = Decimal(0)
    for ticker, holding in holdings.items():
        try:
            value, _, source = fetch_live_price(ticker)
            price = Decimal(str(value))
            if not price.is_finite() or price <= 0:
                raise ValueError("invalid quote")
        except (OSError, ValueError, TypeError, RuntimeError, KeyError, InvalidOperation):
            value = closes.get(ticker)
            if not value:
                continue
            price, source = Decimal(str(value)), close_source
        pnl = (price - Decimal(holding["cost_price"])) * Decimal(holding["quantity"])
        total += pnl
        quotes[ticker] = {
            "price": str(price), "source": source,
            "pnl": str(pnl.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
        }
    return {
        "pnl": str(total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        if len(quotes) == len(holdings) else None,
        "quotes": quotes,
        "missing": sorted(holdings.keys() - quotes.keys()),
    }


def _manual_trade_values(body: dict, tickers=("VOO", "XLK")) -> tuple:
    ticker = str(body.get("ticker", "")).strip().upper()
    side = body.get("side")
    if ticker not in tickers or side not in ("buy", "sell"):
        label = "、".join(tickers) if len(tickers) <= 10 else "股票池内有效标的"
        raise ValueError(f"请选择 {label} 以及买卖方向。")
    try:
        traded_at = dt.datetime.fromisoformat(str(body.get("traded_at", "")))
        if traded_at.utcoffset() is None:
            raise ValueError
        traded_at = traded_at.astimezone(dt.timezone.utc)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("请填写有效的成交时间。") from None
    values = []
    for field, label in (("price", "成交价"), ("quantity", "数量")):
        try:
            value = Decimal(str(body.get(field)))
            if not value.is_finite() or not Decimal("0.00000001") <= value <= Decimal("1000000000"):
                raise InvalidOperation
            if value != value.quantize(Decimal("0.00000001")):
                raise InvalidOperation
        except InvalidOperation:
            raise ValueError(f"{label}须大于 0，不超过 10 亿，最多保留 8 位小数。") from None
        values.append(format(value.normalize(), "f"))
    return ticker, side, traded_at.isoformat(timespec="microseconds"), *values


def record_double7_manual_trade(body: dict, db=double7_db, tickers=("VOO", "XLK")) -> dict:
    params = _manual_trade_values(body, tickers)
    with closing(db()) as conn, conn:
        conn.execute(
            "INSERT INTO double7_manual_trades (ticker, side, traded_at, price, quantity) VALUES (?, ?, ?, ?, ?)",
            params,
        )
        return double7_manual_ledger(conn)


def _manual_trade_id(raw: str) -> int:
    try:
        trade_id = int(raw)
    except ValueError:
        raise ValueError("成交编号无效。") from None
    if trade_id < 1:
        raise ValueError("成交编号无效。")
    return trade_id


def update_double7_manual_trade(raw_id: str, body: dict, db=double7_db, tickers=("VOO", "XLK")) -> dict:
    params = _manual_trade_values(body, tickers)
    trade_id = _manual_trade_id(raw_id)
    with closing(db()) as conn, conn:
        if conn.execute("SELECT 1 FROM double7_manual_trades WHERE id=?", (trade_id,)).fetchone() is None:
            raise ValueError("该成交记录不存在。")
        conn.execute(
            """UPDATE double7_manual_trades
            SET ticker=?, side=?, traded_at=?, price=?, quantity=? WHERE id=?""",
            (*params, trade_id),
        )
        # An edit that breaks the share flow rolls the transaction back.
        return double7_manual_ledger(conn)


def delete_double7_manual_trade(raw_id: str, db=double7_db) -> dict:
    trade_id = _manual_trade_id(raw_id)
    with closing(db()) as conn, conn:
        if conn.execute("SELECT 1 FROM double7_manual_trades WHERE id=?", (trade_id,)).fetchone() is None:
            raise ValueError("该成交记录不存在。")
        conn.execute("DELETE FROM double7_manual_trades WHERE id=?", (trade_id,))
        # Deleting a buy can leave a later sell short; keep the ledger consistent.
        return double7_manual_ledger(conn)


def run_double7(trigger: str):
    if not DOUBLE7_LOCK.acquire(blocking=False):
        return 409, "Double 7 正在执行"
    started = dt.datetime.now(double7.NY)
    timer = time.monotonic()
    log_start = started.astimezone(TZ_JST).isoformat(timespec="seconds")
    try:
        with closing(double7_db()) as conn:
            try:
                message = double7.advance(conn, started, trigger)
            finally:
                double7.deliver(conn, dt.datetime.now(double7.NY), partial(send_signal_digest, "d7_xlk"))
        record_job_log("double7", trigger, "ok", log_start, int((time.monotonic() - timer) * 1000), message)
        return 200, message
    except Exception as exc:
        message = str(exc)
        record_job_log("double7", trigger, "warn", log_start, int((time.monotonic() - timer) * 1000), error=message)
        return 503, message
    finally:
        DOUBLE7_LOCK.release()


def double7_scheduler():
    while not STOP_EVENT.is_set():
        try:
            now = dt.datetime.now(double7.NY)
            with closing(double7_db()) as conn:
                due = double7.next_run(conn, now)
            if due <= now.timestamp():
                run_double7("schedule")
        except sqlite3.Error as exc:
            print(f"[Double 7] {exc}", file=sys.stderr, flush=True)
        STOP_EVENT.wait(30)


def _record_a3_run(trigger: str, status: str, started_at: str, duration_ms: int, *, summary: str = "", error: str = "") -> None:
    refreshed_at = dt.datetime.now(double7.NY).isoformat(timespec="seconds")
    with closing(a3_db()) as conn, conn:
        conn.execute(
            """INSERT INTO job_runs_log
            (job_type, trigger_source, status, started_at, finished_at, duration_ms, summary, error)
            VALUES('a3', ?, ?, ?, ?, ?, ?, ?)""",
            (trigger, status, started_at, refreshed_at, duration_ms, summary, error),
        )


def run_a3(trigger: str):
    if not A3_LOCK.acquire(blocking=False):
        return 409, "Double 7 A3 正在执行"
    started = dt.datetime.now(double7.NY)
    timer = time.monotonic()
    log_start = started.astimezone(TZ_JST).isoformat(timespec="seconds")
    try:
        with closing(a3_db()) as conn:
            a3.initialize(conn)
            started = dt.datetime.now(double7.NY)
            start_day = None
            if a3.bootstrap_needed(conn):
                # A new ruleset rebuilds the system ledger from START_DAY; manual trades are kept.
                a3.stash_sent_notices(conn)
                a3.reset_history(conn)
                start_day = a3.START_DAY
            try:
                message = a3.advance(conn, started, trigger, start_day=start_day)
            finally:
                a3.restore_sent_notices(conn)
                double7.deliver(conn, dt.datetime.now(double7.NY), partial(send_signal_digest, "d7_a3_1x"), label=a3.LABEL)
            if start_day:
                latest = double7.progress(conn)[0]
                if latest is not None and latest.isoformat() >= a3.START_DAY:
                    a3.mark_bootstrapped(conn)
            review_error = a3_review.refresh(conn, started)
            if review_error:
                message += " · 选股复盘待补齐 " + review_error
        elapsed = int((time.monotonic() - timer) * 1000)
        _record_a3_run(trigger, "ok", log_start, elapsed, summary=message)
        record_job_log("a3", trigger, "ok", log_start, elapsed, message)
        return 200, message
    except Exception as exc:
        message = str(exc)
        elapsed = int((time.monotonic() - timer) * 1000)
        _record_a3_run(trigger, "warn", log_start, elapsed, error=message)
        record_job_log("a3", trigger, "warn", log_start, elapsed, error=message)
        return 503, message
    finally:
        A3_LOCK.release()


def _record_a3_2x_run(trigger: str, status: str, started_at: str, duration_ms: int, *, summary: str = "", error: str = "") -> None:
    refreshed_at = dt.datetime.now(double7.NY).isoformat(timespec="seconds")
    with closing(a3_2x_db()) as conn, conn:
        conn.execute(
            """INSERT INTO job_runs_log
            (job_type, trigger_source, status, started_at, finished_at, duration_ms, summary, error)
            VALUES('a3_2x', ?, ?, ?, ?, ?, ?, ?)""",
            (trigger, status, started_at, refreshed_at, duration_ms, summary, error),
        )


def run_a3_2x(trigger: str):
    if not A3_2X_LOCK.acquire(blocking=False):
        return 409, "Double 7 A3 2x 正在执行"
    started = dt.datetime.now(double7.NY)
    timer = time.monotonic()
    log_start = started.astimezone(TZ_JST).isoformat(timespec="seconds")
    try:
        with closing(a3_2x_db()) as conn:
            a3_2x.initialize(conn)
            started = dt.datetime.now(double7.NY)
            start_day = None
            if a3_2x.bootstrap_needed(conn):
                a3_2x.stash_sent_notices(conn)
                a3_2x.reset_history(conn)
                start_day = a3_2x.START_DAY
            try:
                message = a3_2x.advance(conn, started, trigger, start_day=start_day)
            finally:
                a3_2x.restore_sent_notices(conn)
                double7.deliver(conn, dt.datetime.now(double7.NY), partial(send_signal_digest, "d7_a3_2x"), label=a3_2x.LABEL)
            if start_day:
                latest = double7.progress(conn)[0]
                if latest is not None and latest.isoformat() >= a3_2x.START_DAY:
                    a3_2x.mark_bootstrapped(conn)
        elapsed = int((time.monotonic() - timer) * 1000)
        _record_a3_2x_run(trigger, "ok", log_start, elapsed, summary=message)
        record_job_log("a3_2x", trigger, "ok", log_start, elapsed, message)
        return 200, message
    except Exception as exc:
        message = str(exc)
        elapsed = int((time.monotonic() - timer) * 1000)
        _record_a3_2x_run(trigger, "warn", log_start, elapsed, error=message)
        record_job_log("a3_2x", trigger, "warn", log_start, elapsed, error=message)
        return 503, message
    finally:
        A3_2X_LOCK.release()


def strategy_evidence(conn, topic, day=None):
    """Read strategy-owned snapshots; never run a scan or advance a paper account here."""
    if topic in candidate_books.PORTFOLIOS:
        if not isinstance(day, str) or ":" not in day:
            raise ValueError("请选择要解读的交易日或复盘期间")
        kind, period = day.split(":", 1)
        with closing(candidate_books.connect(DATA_DIR)) as source:
            source.execute("BEGIN")
            return candidate_reviews.evidence(source, topic, kind, period, candidate_books.PORTFOLIOS[topic][1])
    if topic == "trade":
        return strategy_ai.closed_trade(conn, day)
    if topic in ("intraday", "swing"):
        filename = "latest_signals.json" if topic == "intraday" else "latest_swing_signals.json"
        return strategy_ai.signal_packet(topic, _read_json(DATA_DIR / filename, {}))
    if topic == "picks":
        data = _read_json(DATA_DIR / "latest_ndx100_picks.json", {})
        packet = {}
        if data.get("as_of_date"):
            packet["N1"] = strategy_ai.fields(data, ("as_of_date","scanned_count","qqq","counts"))
            packet["N1"]["picks"] = [strategy_ai.fields(r, ("ticker","priority_label","matched_strategies",
                "score","entry_zone","stop_loss","target_1")) for r in data.get("picks", [])[:25]]
        intra = _read_json(DATA_DIR / "latest_signals.json", {})
        swing = _read_json(DATA_DIR / "latest_swing_signals.json", {})
        if intra.get("signals") or swing.get("signals"):
            pool = _build_buy_picks(_read_json(WATCHLIST_PATH, {}), intra, swing, _load_latest_kline_levels())
            packet["P1"] = {"intraday_at":intra.get("generated_at"), "swing_at":swing.get("generated_at"),
                            "picks":pool["picks"], "filtered_out":pool["filtered_out"]}
        return packet
    if topic == "backtest":
        packet = {}
        for label, path, keys in (
            ("B1", DATA_DIR / "backtest_report.json", ("intraday_v1_0","swing_v1_0")),
            ("B2", DATA_DIR / "ndx100_backtest_report.json", ("date_range","results")),
            ("B3", _research_snapshot("portfolio_comparison_10y.json"), ("first","last","capital","rows")),
            ("B4", DATA_DIR / "ndx100_3y_lab_report.json", ("date_range","cost_round_trip_pct","results")),
        ):
            summary = strategy_ai.fields(_read_json(path, {}), keys)
            if summary:
                packet[label] = summary
        return packet
    if topic == "donchian":
        path = DATA_DIR / "donchian_turtle.db"
        if not path.is_file():
            return {}
        market = _read_json(DATA_DIR / "core_satellite_market.json", {})
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as source:
            source.row_factory = sqlite3.Row
            source.execute("BEGIN")
            view = donchian_turtle.view(source, market, initialize=False)
        account = view["models"]["donchian_pure"]
        if account["waiting"] and not view["signal_day"]:
            return {}
        return {
            "T1": strategy_ai.fields(view, ("confirmed_day", "signal_day", "gate", "config", "daily_plan")),
            "T2": strategy_ai.fields(account, ("waiting", "last_signal_day", "status", "positions", "cash_cents",
                                                "equity_cents", "pnl_cents", "drawdown_pct", "preview")),
            "T3": {"recent_simulated_fills": account["trades"][:10], "candidates": view["candidates"][:10]},
        }
    if topic == "a3":
        view = a3_review.view(conn)
        if not view["through"] or not view["accounts"]:
            return {}
        risk = view.get("risk") or {}
        return {"A1":strategy_ai.fields(view, ("through","start","accounts","error")),
                "A2":strategy_ai.fields(risk, ("signal_day","next_target","voo_close","sma200","drawdowns")),
                "A3":{"recent_defense_periods":risk.get("periods", [])[-5:], "recent_entries":view["entries"][:5]}}
    with closing(double7_db()) as source:
        source.execute("BEGIN")
        if topic == "double7":
            view = double7.dashboard(source, dt.datetime.now(NY))
            if not view["last_check"]:
                return {}
            return {"D1":strategy_ai.fields(view, ("account","paid_fees","last_check")),
                    "D2":{"pending":strategy_ai.fields(view["pending"] or {}, ("due","sell","buy","signal_day"))}}
        if topic == "portfolio":
            books = satellite_paper.view(source, 1000000)
            paper = books["top5"]
            if paper["waiting"]:
                return {}
            return {"P1":strategy_ai.fields(paper, ("last_signal_day","capital_cents","cash_cents","equity_cents","pnl_cents","status","fees","dividends")),
                    "P2":{"positions":paper["positions"], "recent_trades":paper["trades"][:10]},
                    "P3":strategy_ai.fields(books["buffer"], ("last_signal_day","equity_cents","pnl_cents","fees","status"))}
    raise ValueError("无效策略")


def auto_trade_ai(conn):
    day = strategy_ai.pending_trade(conn)
    if day:
        strategy_ai.generate(conn, DATA_DIR, "trade", strategy_ai.closed_trade(conn, day), day)


def auto_candidate_ai(conn):
    since = conn.execute("SELECT since FROM ai_candidate_auto WHERE id=1").fetchone()[0]
    if not since:
        return
    for key in candidate_books.PORTFOLIOS:
        with closing(candidate_books.connect(DATA_DIR)) as source:
            reviews = candidate_reviews.periods(source, key)
        for kind, rows in reviews.items():
            for row in rows:
                if not row["complete"] or row["last"] < since:
                    continue
                subject = kind + ":" + row["period"]
                if conn.execute("SELECT 1 FROM ai_candidate_completed WHERE topic=? AND subject=?",
                                (key, subject)).fetchone():
                    continue
                evidence = strategy_evidence(conn, key, subject)
                report = strategy_ai.generate(conn, DATA_DIR, key, evidence, subject)
                with conn:
                    conn.execute("INSERT OR IGNORE INTO ai_candidate_completed VALUES(?,?,?)", (key, subject, report))
                break  # Backlog is recovered gradually in subsequent passes.


def weekly_ai_scheduler():
    retry_after = {}
    while not STOP_EVENT.is_set():
        for job in ("a3_weekly_ai", "a3_trade_ai", "candidate_review_ai"):
            if time.monotonic() < retry_after.get(job, 0):
                continue
            try:
                with closing(a3_db()) as conn:
                    if job == "a3_trade_ai":
                        auto_trade_ai(conn)
                    elif job == "candidate_review_ai":
                        auto_candidate_ai(conn)
                    else:
                        a3_weekly_ai.generate(conn, DATA_DIR, automatic=True)
            except (ValueError, OSError, sqlite3.Error) as exc:
                record_job_log(job, "schedule", "warn", dt.datetime.now(TZ_JST).isoformat(), 0, error=str(exc))
                retry_after[job] = time.monotonic() + 6 * 3600
        STOP_EVENT.wait(1800)


def a3_scheduler():
    try:
        with closing(a3_db()) as conn:
            a3.initialize(conn)
            needed = a3.bootstrap_needed(conn)
        if needed:
            run_a3("startup")
    except sqlite3.Error as exc:
        print(f"[Double 7 A3] {exc}", file=sys.stderr, flush=True)
    while not STOP_EVENT.is_set():
        try:
            now = dt.datetime.now(double7.NY)
            with closing(a3_db()) as conn:
                due = a3.next_run(conn, now)
            if due <= now.timestamp():
                run_a3("schedule")
        except sqlite3.Error as exc:
            print(f"[Double 7 A3] {exc}", file=sys.stderr, flush=True)
        STOP_EVENT.wait(30)


def a3_2x_scheduler():
    try:
        with closing(a3_2x_db()) as conn:
            a3_2x.initialize(conn)
            needed = a3_2x.bootstrap_needed(conn)
        if needed:
            run_a3_2x("startup")
    except sqlite3.Error as exc:
        print(f"[Double 7 A3 2x] {exc}", file=sys.stderr, flush=True)
    while not STOP_EVENT.is_set():
        try:
            now = dt.datetime.now(double7.NY)
            with closing(a3_2x_db()) as conn:
                due = a3_2x.next_run(conn, now)
            if due <= now.timestamp():
                run_a3_2x("schedule")
        except sqlite3.Error as exc:
            print(f"[Double 7 A3 2x] {exc}", file=sys.stderr, flush=True)
        STOP_EVENT.wait(30)


def notify_momentum(batch_id: str, scanned: bool) -> bool:
    doc = _read_json(DATA_DIR / "latest_ndx100_picks.json", {}) if scanned else {}
    plan = doc.get("momentum_plan", {}) if doc.get("signal_batch_id") == batch_id else {}
    try:
        with closing(double7_db()) as conn:
            return momentum_alerts.advance(conn, plan, partial(send_signal_digest, "ndx_unified_v2"))
    except (OSError, sqlite3.Error, TypeError, ValueError, AttributeError, KeyError) as exc:
        print(f"[SCHED] 动量通知检查失败: {exc}", file=sys.stderr, flush=True)
        return False


def _run_script(script_name: str, timeout: int = 300, *, trigger_source: str = "manual",
                batch_id: str | None = None) -> bool:
    cmd = [sys.executable, str(BASE_DIR / script_name)]
    print(f"[SCHED] Running {script_name}", flush=True)
    try:
        environment = dict(os.environ, ORBIT_SIGNAL_TRIGGER=trigger_source)
        if batch_id is not None:
            environment["ORBIT_SIGNAL_BATCH"] = batch_id
        res = subprocess.run(cmd, cwd=str(BASE_DIR), timeout=timeout, check=False, env=environment)
        ok = res.returncode == 0
        print(f"[SCHED] {script_name} finished rc={res.returncode}", flush=True)
        return ok
    except Exception as exc:
        print(f"[SCHED] {script_name} failed: {exc}", file=sys.stderr, flush=True)
        return False


def run_daily_pipeline(trigger_source: str = "manual") -> bool:
    if not JOB_LOCK.acquire(blocking=False):
        return False
    t0 = time.monotonic()
    started_at = dt.datetime.now(TZ_JST).isoformat(timespec="seconds")
    try:
        with STATE_LOCK:
            STATE["running_job"] = "daily"
            STATE["last_daily_status"] = "running"
        batch_id = uuid4().hex
        ok1 = _run_script("fetch_kline_signals.py", trigger_source=trigger_source, batch_id=batch_id)
        ok2 = _run_script("swing_strategy.py", trigger_source=trigger_source, batch_id=batch_id)
        ok3 = _run_script("ndx100_scanner.py", trigger_source=trigger_source, batch_id=batch_id)
        alerts_ok = notify_momentum(batch_id, ok3)
        ok = ok1 and ok2 and ok3 and alerts_ok
        if ok3:
            _refresh_paper_portfolio()
            _refresh_monthly_momentum(notify=True)
            _refresh_donchian_turtle(notify=True)
        now_s = dt.datetime.now(TZ_JST).isoformat(timespec="seconds")
        with STATE_LOCK:
            STATE["last_daily_status"] = "ok" if ok else "warn"
            STATE["last_daily_at"] = now_s
            STATE["last_ndx_status"] = "ok" if ok3 and alerts_ok else "warn"
            STATE["last_ndx_at"] = now_s
            STATE["running_job"] = None
        record_job_log(
            "daily",
            trigger_source,
            "ok" if ok else "warn",
            started_at,
            int((time.monotonic() - t0) * 1000),
            summary=f"kline={ok1}, swing={ok2}, ndx100={ok3}, momentum={alerts_ok}",
        )
        return ok
    finally:
        JOB_LOCK.release()


def run_ndx100_scan(trigger_source: str = "manual") -> bool:
    if not JOB_LOCK.acquire(blocking=False):
        return False
    t0 = time.monotonic()
    started_at = dt.datetime.now(TZ_JST).isoformat(timespec="seconds")
    try:
        with STATE_LOCK:
            STATE["running_job"] = "ndx100"
            STATE["last_ndx_status"] = "running"
        batch_id = uuid4().hex
        scanned = _run_script("ndx100_scanner.py", trigger_source=trigger_source, batch_id=batch_id)
        alerts_ok = notify_momentum(batch_id, scanned)
        ok = scanned and alerts_ok
        if scanned:
            _refresh_paper_portfolio()
            _refresh_monthly_momentum(notify=True)
            _refresh_donchian_turtle(notify=True)
        with STATE_LOCK:
            STATE["last_ndx_status"] = "ok" if ok else "warn"
            STATE["last_ndx_at"] = dt.datetime.now(TZ_JST).isoformat(timespec="seconds")
            STATE["running_job"] = None
        record_job_log(
            "ndx100",
            trigger_source,
            "ok" if ok else "warn",
            started_at,
            int((time.monotonic() - t0) * 1000),
            summary=f"ndx100={scanned}, momentum={alerts_ok}",
        )
        return ok
    finally:
        JOB_LOCK.release()


def run_monthly_backtest(trigger_source: str = "manual") -> bool:
    if not JOB_LOCK.acquire(blocking=False):
        return False
    t0 = time.monotonic()
    started_at = dt.datetime.now(TZ_JST).isoformat(timespec="seconds")
    try:
        with STATE_LOCK:
            STATE["running_job"] = "backtest"
            STATE["last_monthly_status"] = "running"
        ok = _run_script("backtest_and_tune.py", timeout=600, trigger_source=trigger_source)
        with STATE_LOCK:
            STATE["last_monthly_status"] = "ok" if ok else "warn"
            STATE["last_monthly_at"] = dt.datetime.now(TZ_JST).isoformat(timespec="seconds")
            STATE["running_job"] = None
        record_job_log(
            "backtest",
            trigger_source,
            "ok" if ok else "warn",
            started_at,
            int((time.monotonic() - t0) * 1000),
            summary="backtest_and_tune",
        )
        return ok
    finally:
        JOB_LOCK.release()


def candidate_observation_scheduler():
    while not STOP_EVENT.is_set():
        try:
            candidate_trials.observe(DATA_DIR, a3_db)
        except Exception as exc:
            print(f"[组合研究观察] {exc}", file=sys.stderr, flush=True)
        STOP_EVENT.wait(1800)


def candidate_scheduler():
    while not STOP_EVENT.is_set():
        try:
            market = _read_json(DATA_DIR / "core_satellite_market.json", {})
            candidate_books.sync(DATA_DIR, market, dt.datetime.now(NY))
            candidate_trials.replay(DATA_DIR, dt.datetime.now(NY))
        except Exception as exc:
            print(f"[候选组合] 同步失败：{exc}", file=sys.stderr, flush=True)
        STOP_EVENT.wait(300)


def close_summary_scheduler():
    while not STOP_EVENT.is_set():
        try:
            close_summary.update(DATA_DIR, dt.datetime.now(NY))
        except (sqlite3.Error, ValueError, TypeError) as exc:
            print(f"[收盘总结] {exc}", file=sys.stderr, flush=True)
        STOP_EVENT.wait(300)


def scheduler_loop() -> None:
    if RUN_ON_START:
        run_daily_pipeline("startup")

    while not STOP_EVENT.is_set():
        now_pst = dt.datetime.now(TZ_PST)
        now_jst = dt.datetime.now(TZ_JST)

        pst_date = now_pst.date().isoformat()
        if now_pst.weekday() < 5 and now_pst.hour == 6 and now_pst.minute >= 0:
            with STATE_LOCK:
                already = STATE["last_daily_date"] == pst_date
            if not already:
                with STATE_LOCK:
                    STATE["last_daily_date"] = pst_date
                run_daily_pipeline("schedule")

        opening, closing_time = double7.regular_bounds(now_pst.date())
        timestamp = now_pst.timestamp()
        intraday_scan = opening + 300 <= timestamp < closing_time
        close_scan = closing_time and closing_time + double7.CLOSE_DELAY <= timestamp < closing_time + 7200
        if intraday_scan or close_scan:
            slot = f"{pst_date}T{now_pst.hour:02d}:{(now_pst.minute // 15) * 15:02d}"
            with STATE_LOCK:
                due = STATE["last_ndx_slot"] != slot and (intraday_scan or STATE.get("last_ndx_close") != pst_date)
                if due:
                    STATE["last_ndx_slot"] = slot
            if due and run_ndx100_scan("schedule") and close_scan:
                with STATE_LOCK:
                    STATE["last_ndx_close"] = pst_date

        jst_ym = now_jst.strftime("%Y-%m")
        if now_jst.day == 1 and now_jst.hour == 10:
            with STATE_LOCK:
                already_m = STATE["last_monthly_ym"] == jst_ym
            if not already_m:
                with STATE_LOCK:
                    STATE["last_monthly_ym"] = jst_ym
                run_monthly_backtest("schedule")

        STOP_EVENT.wait(30.0)


_turtle_workspace = (BASE_DIR / "donchian_workspace.html").read_text(encoding="utf-8")


# The offline export and both workspace tabs share the same tables and renderer.
_research_page = _research_snapshot("comparisons.html").read_text(encoding="utf-8")
_research_workspace = _research_page.split("<!-- RESEARCH START -->", 1)[1].split("<!-- RESEARCH END -->", 1)[0]

_turtle_manual = (BASE_DIR / "donchian_manual.html").read_text(encoding="utf-8")

DASHBOARD_HTML = render_names(r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>KLinePilot（K线领航）· 美股策略与模拟交易工作台</title>
<style>
  :root {
    --bg: #f5f7fb;
    --card: #ffffff;
    --nav: #0f172a;
    --text: #0f172a;
    --muted: #64748b;
    --border: #e2e8f0;
    --primary: #2563eb;
    --green: #059669;
    --green-bg: #ecfdf5;
    --red: #dc2626;
    --red-bg: #fef2f2;
    --amber: #d97706;
    --amber-bg: #fffbeb;
    --gray-bg: #f1f5f9;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "PingFang SC", "Helvetica Neue", sans-serif;
    background: var(--bg);
    color: var(--text);
    font-size: 14px;
    line-height: 1.5;
  }
  header {
    background: var(--nav);
    color: #fff;
    padding: 14px 24px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }
  .brand { display: flex; align-items: center; gap: 10px; }
  .brand h1 { margin: 0; font-size: 17px; font-weight: 600; letter-spacing: 0.2px; }
  .pill {
    display: inline-block;
    padding: 2px 9px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
  }
  .pill-ver { background: #1d4ed8; color: #dbeafe; }
  .pill-ok { background: #065f46; color: #d1fae5; }
  .pill-run { background: #92400e; color: #fef3c7; }
  .actions { display: flex; gap: 8px; flex-wrap: wrap; }
  button {
    border: 1px solid rgba(255,255,255,0.2);
    background: rgba(255,255,255,0.08);
    color: #fff;
    padding: 6px 12px;
    border-radius: 6px;
    font-size: 13px;
    cursor: pointer;
    transition: background 0.15s;
  }
  button:hover { background: rgba(255,255,255,0.18); }
  button.primary { background: var(--primary); border-color: var(--primary); }
  button.primary:hover { background: #1d4ed8; }
  button.emerald { background: #059669; border-color: #059669; }
  button.emerald:hover { background: #047857; }
  button:disabled { opacity: 0.5; cursor: not-allowed; }
  main { max-width: 1420px; margin: 20px auto; padding: 0 20px 40px; }
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 14px;
    margin-bottom: 18px;
  }
  .kpi {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px 16px;
  }
  .workspace-overview .kpi { border-top: 3px solid var(--primary); }
  .workspace-overview .val { font-size: 18px; }
  .workspace-overview button { margin-top: 8px; }
  .workspace-overview .attention { color: #92400e; }
  .trade-alert { padding: 14px 18px; margin-bottom: 16px; border: 1px solid #fdba74;
    border-left: 6px solid #c2410c; border-radius: 10px; background: #fff7ed; color: #7c2d12; }
  .trade-alert h2 { margin: 0; font-size: 20px; }
  .trade-alert ul { margin: 8px 0 0; padding-left: 20px; }
  .trade-alert li { margin-top: 6px; }
  .trade-alert a { color: inherit; font-weight: 700; text-decoration: underline; }
  .kpi .label { color: var(--muted); font-size: 12px; margin-bottom: 6px; }
  .kpi .val { font-size: 22px; font-weight: 700; }
  .kpi .sub { color: var(--muted); font-size: 12px; margin-top: 4px; }
  .tabs {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 10px;
    margin-bottom: 12px;
  }
  .settings-sections { margin-bottom: 12px; }
  .tab-group { display: flex; gap: 6px; flex-wrap: wrap; }
  .tab-btn {
    border: 1px solid var(--border);
    background: var(--card);
    color: var(--text);
    padding: 7px 14px;
    border-radius: 8px;
    font-weight: 600;
  }
  .tab-btn[data-tab]:not(.active) {
    background: var(--tab-bg, #f1f5f9);
    border-color: var(--tab-border, #cbd5e1);
  }
  .tab-btn:is([data-tab="leveraged"], [data-tab="balanced"], [data-tab="triple"], [data-tab="dual"]) {
    --tab-bg: #e0e7ff; --tab-border: #a5b4fc;
  }
  .tab-btn:is([data-tab="donchian"], [data-tab="donchian_core40"]) {
    --tab-bg: #ccfbf1; --tab-border: #5eead4;
  }
  .tab-btn:is([data-tab="monthly_mom"], [data-tab="monthly_mom_invvol"], [data-tab="portfolio"], [data-tab="portfolio_buffer"]) {
    --tab-bg: #dcfce7; --tab-border: #86efac;
  }
  .tab-btn:is([data-tab="double7"], [data-tab="a3"], [data-tab="a3_2x"]) {
    --tab-bg: #ffedd5; --tab-border: #fdba74;
  }
  .tab-btn:is([data-tab="strategies"], [data-tab="comparisons"], [data-tab="outlook"], [data-tab="forecast5y"], [data-tab="backtest"]) {
    --tab-bg: #dbeafe; --tab-border: #93c5fd;
  }
  .tab-btn.active { background: var(--nav); color: #fff; border-color: var(--nav); }
  .stock-research-note { margin-top: 24px; scroll-margin-top: 16px; }
  .stock-research-header { border-top: 1px solid var(--border); padding-top: 16px; }
  .stock-research-header h2 { margin: 6px 0; }
  .stock-research-block { padding: 14px 0; border-top: 1px solid var(--border); }
  .stock-research-block h3, .stock-research-block h4 { margin: 0 0 10px; }
  .stock-research-block table :is(th, td):last-child { white-space: normal; min-width: 230px; }
  .stock-research-block blockquote { margin-left: 0; padding-left: 14px; border-left: 3px solid var(--border); color: var(--muted); }
  .strategy-guide {
    margin: 0 0 12px; padding: 12px 16px; background: var(--card); color: var(--text);
    border: 1px solid var(--border); border-left: 3px solid var(--primary); border-radius: 8px;
  }
  .strategy-guide h2 { margin: 0 0 4px; font-size: 15px; }
  .strategy-guide p, .strategy-guide ul { margin: 4px 0 0; }
  .strategy-guide ul { padding-left: 1.4em; }
  .filter-label { font-size: 13px; color: var(--muted); display: flex; align-items: center; gap: 6px; cursor: pointer; }
  .calc-bar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 14px;
    padding: 12px 16px;
    background: #f8fafc;
    border-bottom: 1px solid var(--border);
    font-size: 13px;
  }
  #tab-close-summary input[type="date"] { width: 12rem; max-width: 100%; min-height: 36px; }
  .calc-bar label { display: flex; align-items: center; gap: 6px; color: var(--muted); font-weight: 500; }
  .calc-bar input {
    width: 96px;
    padding: 4px 8px;
    border: 1px solid var(--border);
    border-radius: 6px;
    font-size: 13px;
    color: var(--text);
    background: #fff;
  }
  .gate-bar {
    padding: 10px 16px;
    font-size: 13px;
    font-weight: 600;
    border-bottom: 1px solid var(--border);
    display: flex;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 8px;
  }
  .gate-open { background: var(--green-bg); color: var(--green); }
  .gate-caution { background: var(--amber-bg); color: #92400e; }
  .gate-halt { background: var(--red-bg); color: var(--red); }
  .sub-header {
    padding: 12px 16px 8px;
    font-size: 14px;
    font-weight: 700;
    background: #fff;
    border-top: 1px solid var(--border);
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  .filter-note {
    padding: 10px 16px;
    background: var(--amber-bg);
    color: #92400e;
    border-top: 1px solid #fde68a;
    font-size: 12px;
  }
  .panel {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 10px;
    overflow: hidden;
    margin-bottom: 16px;
  }
  .table-wrap { overflow-x: auto; }
  .log-pager { display: flex; align-items: center; justify-content: flex-end; flex-wrap: wrap; gap: 8px; padding: 10px 16px; }
  .log-pager .muted { margin-right: auto; font-size: 13px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { padding: 10px 12px; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; }
  th { background: #f8fafc; color: var(--muted); font-weight: 600; font-size: 12px; }
  tr:hover td { background: #f8fafc; }
  td.wrap { white-space: normal; min-width: 220px; max-width: 360px; }
  .badge {
    display: inline-block;
    padding: 2px 8px;
    border-radius: 6px;
    font-size: 12px;
    font-weight: 600;
  }
  .b-s { background: #fef3c7; color: #b45309; border: 1px solid #fcd34d; }
  .b-a { background: var(--green-bg); color: var(--green); }
  .b-b { background: #eff6ff; color: var(--primary); }
  .b-c { background: var(--gray-bg); color: var(--muted); }
  .b-warn { background: var(--amber-bg); color: var(--amber); }
  .b-neg { background: var(--red-bg); color: var(--red); }
  .b-rev { background: #f3e8ff; color: #7e22ce; border: 1px solid #d8b4fe; }
  .pos { color: var(--green); font-weight: 600; }
  .neg { color: var(--red); font-weight: 600; }
  .muted { color: var(--muted); }
  .hidden { display: none; }
  .section-pad { padding: 16px; }
  .cfg-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 14px; margin-bottom: 16px; }
  .cfg-box { background: #f8fafc; border: 1px solid var(--border); border-radius: 8px; padding: 12px 14px; }
  .cfg-box h3 { margin: 0 0 8px; font-size: 14px; }
  .cfg-box pre { margin: 0; font-size: 12px; overflow-x: auto; color: #334155; }
  .form-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 14px; margin-bottom: 14px; }
  .field { display: flex; flex-direction: column; gap: 5px; }
  .field label { font-size: 12px; font-weight: 600; color: var(--muted); }
  .field input[type="text"], .field input[type="password"], .field input[type="number"], #d7ManualFields input {
    padding: 7px 10px; border: 1px solid var(--border); border-radius: 6px; font-size: 13px; color: var(--text); background: #fff;
  }
  #d7ManualFields input { box-sizing: border-box; width: 100%; max-width: 140px; }
  #d7ManualStatus:empty, #a3ManualStatus:empty, #a32xManualStatus:empty { display: none; }
  .field-check { flex-direction: row; align-items: center; gap: 8px; padding-top: 20px; }
  .field-check label { font-size: 13px; color: var(--text); cursor: pointer; }
  .btn-light { border: 1px solid var(--border); background: #fff; color: var(--text); }
  .btn-light:hover { background: #f1f5f9; }
  .btn-danger-light { border: 1px solid #fecaca; background: #fff; color: var(--red); }
  .btn-danger-light:hover { background: var(--red-bg); }
  .hint-box { padding: 10px 12px; background: #eff6ff; border: 1px solid #bfdbfe; border-radius: 8px; color: #1e3a8a; font-size: 12px; margin-bottom: 14px; }
  .test-res { margin-top: 10px; padding: 9px 12px; border-radius: 8px; font-size: 12px; display: none; }
  .test-ok { background: var(--green-bg); color: var(--green); border: 1px solid #a7f3d0; }
  .test-err { background: var(--red-bg); color: var(--red); border: 1px solid #fecaca; }
  .toast {
    position: fixed; right: 20px; bottom: 20px;
    background: var(--nav); color: #fff;
    padding: 10px 16px; border-radius: 8px; font-size: 13px;
    box-shadow: 0 6px 20px rgba(0,0,0,0.18);
    display: none;
  }
  /* ---------- Double 7：系统模拟 / 手工录入 淡色区分 ---------- */
  .d7-toolbar { display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap; margin: 0 0 12px; }
  .d7-toolbar .d7-legend { margin: 0; }
  .d7-nav { display: flex; gap: 6px; flex-wrap: wrap; }
  .d7-nav a { padding: 5px 12px; border: 1px solid var(--border); border-radius: 999px; background: #fff; color: var(--muted); font-size: 12px; font-weight: 600; text-decoration: none; transition: color 0.15s, border-color 0.15s, background 0.15s; }
  .d7-nav a:hover, .d7-nav a:focus-visible { color: var(--primary); border-color: #bfdbfe; background: #f0f7ff; }
  #tab-double7 .panel { scroll-margin-top: 12px; }
  .d7-today { --notice-accent: #475569; --notice-edge: #cbd5e1; --notice-bg: #f8fafc;
    display: grid; grid-template-columns: minmax(150px, max-content) minmax(0, 1fr); gap: 18px; align-items: center;
    padding: 15px 20px; margin: 0 0 14px; background: var(--notice-bg); border: 1px solid var(--notice-edge);
    border-left: 6px solid var(--notice-accent); border-radius: 10px; }
  .d7-today.action { --notice-accent: #9a3412; --notice-edge: #fb923c; --notice-bg: #fff3df; }
  .d7-today.settled { --notice-accent: #075985; --notice-edge: #7dd3fc; --notice-bg: #f0f9ff; }
  .d7-today-date { padding-right: 18px; border-right: 1px solid var(--notice-edge); }
  .daily-label { display: inline-block; padding: 2px 9px; border-radius: 4px; background: var(--notice-accent);
    color: white; font-size: 13px; font-weight: 700; }
  .d7-today-clock { margin-top: 4px; font-size: 15px; font-weight: 650; font-variant-numeric: tabular-nums; }
  .d7-today-tz { font-size: 12px; color: #475569; }
  .d7-today-title { font-size: clamp(19px, 1.5vw, 24px); font-weight: 750; line-height: 1.35; overflow-wrap: anywhere; }
  .d7-today.action .d7-today-title, .d7-today.settled .d7-today-title { color: var(--notice-accent); }
  .d7-operation-lines { white-space: pre-line; }
  .strategy-hold { display: flex; align-items: baseline; flex-wrap: wrap; gap: 6px 12px;
    margin: 0 0 14px; padding: 12px 16px; border: 1px solid #bfdbfe; border-left: 5px solid var(--primary);
    border-radius: 8px; background: #eff6ff; color: #1e3a8a; }
  .strategy-hold strong { font-size: 16px; }
  .strategy-hold span { white-space: pre-line; overflow-wrap: anywhere; }
  .d7-today-detail { font-size: 14px; color: #475569; margin-top: 4px; }
  @media (max-width: 640px) {
    .d7-today { grid-template-columns: 1fr; gap: 8px; padding: 12px 14px; }
    .d7-today-date { display: flex; flex-wrap: wrap; gap: 4px 10px; align-items: center; padding: 0; border: 0; }
    .d7-today-clock { margin: 0; }
  }
  .d7-legend { display: flex; align-items: center; gap: 16px; flex-wrap: wrap; margin: 0 0 12px; font-size: 12px; color: var(--muted); }
  .d7-legend b { color: var(--text); font-weight: 600; }
  .d7-legend .swatch { display: inline-block; width: 22px; height: 10px; border-radius: 3px; margin-right: 6px; vertical-align: -1px; }
  .d7-legend .sw-sim { background: #e8f1ff; border: 1px solid #c9dcff; }
  .d7-legend .sw-manual { background: #fff1dc; border: 1px solid #f6d7a6; }
  .d7-panel-sim { border-color: #dbeafe; box-shadow: inset 4px 0 0 #bfdbfe; }
  .d7-panel-sim > .sub-header { background: linear-gradient(90deg, #eef6ff, #f9fcff); border-top: 0; border-bottom: 1px solid #dbeafe; }
  .d7-panel-sim th { background: #f4f9ff; }
  .d7-panel-manual { border-color: #f3ddb6; box-shadow: inset 4px 0 0 #fcd9a8; }
  .d7-panel-manual > .sub-header { background: linear-gradient(90deg, #fff6e8, #fffdf8); border-top: 0; border-bottom: 1px solid #f3ddb6; }
  .d7-panel-manual th { background: #fff9ee; }
  .d7-panel-manual .calc-bar { background: #fffaf1; border-bottom-color: #f3e2c4; }
  .d7-panel-manual select, .d7-panel-manual input[type="date"] { padding: 5px 8px; border: 1px solid var(--border); border-radius: 6px; background: #fff; font-size: 13px; color: var(--text); }
  .tag-sim, .tag-manual { display: inline-block; padding: 1px 9px; border-radius: 999px; font-size: 11px; font-weight: 600; letter-spacing: 0.3px; margin-left: 8px; vertical-align: middle; }
  .tag-sim { background: #e3efff; color: #1d4ed8; border: 1px solid #c9dcff; }
  .tag-manual { background: #ffedcf; color: #b45309; border: 1px solid #f6d7a6; }
  #tab-double7 .kpi { border-top: 3px solid #e2e8f0; transition: box-shadow 0.15s; }
  #tab-double7 .kpi:hover { box-shadow: 0 4px 14px rgba(15, 23, 42, 0.07); }
  #tab-double7 .kpi .val { font-variant-numeric: tabular-nums; }
  #tab-double7 .kpi.k-equity { border-top-color: #10b981; }
  #tab-double7 .kpi.k-held { border-top-color: #3b82f6; }
  #tab-double7 .kpi.k-next { border-top-color: #f59e0b; }
  #tab-double7 .kpi.k-push { border-top-color: #94a3b8; }
  #tab-double7 .kpi.k-float { border-top-color: #3b82f6; }
  #tab-double7 .kpi.k-profit { border-top-color: #10b981; }
  #tab-double7 .kpi.k-loss { border-top-color: #ef4444; }
  #tab-double7 .kpi.k-realized { border-top-color: #f59e0b; }
  #tab-double7 .kpi.k-winrate { border-top-color: #94a3b8; }
  #tab-double7 tbody td { font-variant-numeric: tabular-nums; }
  #tab-double7 #d7Signal { margin: 14px 0 6px; padding: 10px 14px; background: #f8fafc; border: 1px solid var(--border); border-left: 4px solid var(--primary); border-radius: 8px; font-weight: 600; }
  /* ---------- 今日操作提醒 ---------- */
  .today-bar { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; padding: 10px 16px; margin-bottom: 12px; background: #fff7ed; border: 1px solid #fed7aa; border-left: 6px solid #c2410c; border-radius: 10px; font-size: 14px; }
  .today-bar.hidden { display: none; }
  .today-bar strong { background: #9a3412; color: white; border-radius: 5px; padding: 4px 10px; font-size: 16px; }
  #todayText { font-size: 15px; font-weight: 600; }
  .today-chips { display: flex; gap: 6px; flex-wrap: wrap; margin-left: auto; }
  .today-chip { border: 1px solid #fcd34d; background: #fffbeb; color: #b45309; border-radius: 999px; padding: 4px 12px; font-size: 12px; font-weight: 600; }
  .today-chip:hover { background: #fef3c7; }
  .badge-now { background: #ffedd5; color: #c2410c; border: 1px solid #fdba74; }
  tr.row-now td { background: #fff8ec; }
  tr.row-now td:first-child { box-shadow: inset 3px 0 0 #f97316; }
  #tab-double7 .kpi.due-now { border-color: #fdba74; background: #fff7ed; box-shadow: 0 0 0 3px rgba(249, 115, 22, 0.12); }
  #tab-double7 .kpi.due-now .val { color: #c2410c; }
  /* ---------- 核心+卫星：模拟盘 KPI ---------- */
  #tab-portfolio .kpi { border-top: 3px solid #e2e8f0; }
  #tab-portfolio .kpi .val { font-variant-numeric: tabular-nums; }
  #tab-portfolio .kpi.k-equity { border-top-color: #10b981; }
  #tab-portfolio .kpi.k-held { border-top-color: #3b82f6; }
  #tab-portfolio .kpi.k-next { border-top-color: #f59e0b; }
  #tab-portfolio .kpi.k-push { border-top-color: #94a3b8; }
  #tab-portfolio tbody td { font-variant-numeric: tabular-nums; }
  /* ---------- Double 7 A3 KPI ---------- */
  #tab-a3 .kpi { border-top: 3px solid #e2e8f0; transition: box-shadow 0.15s; }
  #tab-a3 .kpi:hover { box-shadow: 0 4px 14px rgba(15, 23, 42, 0.07); }
  #tab-a3 .kpi .val { font-variant-numeric: tabular-nums; }
  #tab-a3 .kpi.k-equity { border-top-color: #10b981; }
  #tab-a3 .kpi.k-held { border-top-color: #3b82f6; }
  #tab-a3 .kpi.k-next { border-top-color: #f59e0b; }
  #tab-a3 .kpi.k-push { border-top-color: #94a3b8; }
  #tab-a3 .kpi.k-float { border-top-color: #3b82f6; }
  #tab-a3 .kpi.k-profit { border-top-color: #10b981; }
  #tab-a3 .kpi.k-loss { border-top-color: #ef4444; }
  #tab-a3 .kpi.k-realized { border-top-color: #f59e0b; }
  #tab-a3 .kpi.k-winrate { border-top-color: #94a3b8; }
  .ai-report-body { max-width: 75ch; line-height: 1.65; padding: 12px 0; overflow-wrap: anywhere; }
  .ai-report-body h4 { color: var(--nav); margin: 12px 0 4px; }
  .ai-report-body h4:first-child { margin-top: 0; }
  .ai-report-body p { margin: 4px 0 10px; }
  .ai-report-body ul { margin: 4px 0 12px; padding-left: 22px; }
  .ai-report-body li + li { margin-top: 4px; }
  .ai-report-body .ai-citation { font-size: .85em; color: var(--nav); white-space: nowrap; }
  #tab-a3 tbody td, #tab-a3_2x tbody td { font-variant-numeric: tabular-nums; }
  #tab-a3_2x .kpi { border-top: 3px solid #e2e8f0; transition: box-shadow 0.15s; }
  #tab-a3_2x .kpi:hover { box-shadow: 0 4px 14px rgba(15, 23, 42, 0.07); }
  #tab-a3_2x .kpi .val { font-variant-numeric: tabular-nums; }
  #tab-a3_2x .kpi.k-equity { border-top-color: #10b981; }
  #tab-a3_2x .kpi.k-held { border-top-color: #f97316; }
  #tab-a3_2x .kpi.k-next { border-top-color: #f59e0b; }
  #tab-a3_2x .kpi.k-push { border-top-color: #94a3b8; }
  #tab-a3_2x .kpi.k-float { border-top-color: #3b82f6; }
  #tab-a3_2x .kpi.k-profit { border-top-color: #10b981; }
  #tab-a3_2x .kpi.k-loss { border-top-color: #ef4444; }
  #tab-a3_2x .kpi.k-realized { border-top-color: #f59e0b; }
  #tab-a3_2x .kpi.k-winrate { border-top-color: #94a3b8; }
  #tab-monthly_mom tbody td { font-variant-numeric: tabular-nums; }
  #tab-monthly_mom .kpi { border-top: 3px solid #e2e8f0; transition: box-shadow 0.15s; }
  #tab-monthly_mom .kpi:hover { box-shadow: 0 4px 14px rgba(15, 23, 42, 0.07); }
  #tab-monthly_mom .kpi .val { font-variant-numeric: tabular-nums; }
  #tab-monthly_mom .kpi.k-equity { border-top-color: #10b981; }
  #tab-monthly_mom .kpi.k-held { border-top-color: #3b82f6; }
  #tab-monthly_mom .kpi.k-next { border-top-color: #f59e0b; }
  #tab-monthly_mom .kpi.k-push { border-top-color: #94a3b8; }
  #tab-monthly_mom .kpi.k-float { border-top-color: #3b82f6; }
  #tab-monthly_mom .kpi.k-profit { border-top-color: #10b981; }
  #tab-monthly_mom .kpi.k-loss { border-top-color: #ef4444; }
  #tab-monthly_mom .kpi.k-realized { border-top-color: #f59e0b; }
  #tab-monthly_mom .kpi.k-winrate { border-top-color: #94a3b8; }
  :is(#tab-donchian, #tab-donchian_core40) tbody td, #tab-forecast5y tbody td { font-variant-numeric: tabular-nums; }
  .turtle-manual .kpi, #tab-forecast5y .kpi { border-top: 3px solid #e2e8f0; transition: box-shadow 0.15s; }
  .turtle-manual .kpi:hover, #tab-forecast5y .kpi:hover { box-shadow: 0 4px 14px rgba(15, 23, 42, 0.07); }
  .turtle-manual .kpi .val, #tab-forecast5y .kpi .val { font-variant-numeric: tabular-nums; }
  .turtle-manual .kpi.k-equity { border-top-color: #0d9488; }
  .turtle-manual .kpi.k-held { border-top-color: #3b82f6; }
  .turtle-manual .kpi.k-next { border-top-color: #f59e0b; }
  .turtle-manual .kpi.k-push { border-top-color: #94a3b8; }
  .turtle-manual .kpi.k-float { border-top-color: #3b82f6; }
  .turtle-manual .kpi.k-profit { border-top-color: #10b981; }
  .turtle-manual .kpi.k-loss { border-top-color: #ef4444; }
  .turtle-manual .kpi.k-realized { border-top-color: #f59e0b; }
  .turtle-manual .kpi.k-winrate { border-top-color: #94a3b8; }
  .guard-banner { padding: 10px 16px; background: #fffbeb; border-bottom: 1px solid #fde68a; border-left: 4px solid #d97706; color: #92400e; font-size: 13px; line-height: 1.5; }
  .guard-banner.danger { background: #fef2f2; border-bottom-color: #fecaca; border-left-color: #dc2626; color: #991b1b; }
  .tier-pill { display: inline-block; padding: 2px 7px; border-radius: 5px; font-weight: 700; font-size: 11px; margin-right: 4px; }
  .tier-S { background: #dcfce7; color: #166534; }
  .tier-A { background: #dbeafe; color: #1e40af; }
  .tier-B { background: #f1f5f9; color: #334155; }
  .tier-C { background: #fef3c7; color: #92400e; }
  .tier-X { background: #fee2e2; color: #991b1b; }
  .fc-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(230px, 1fr)); gap: 12px; margin: 12px 0; }
  .fc-card { border: 1px solid var(--border); border-radius: 8px; padding: 12px 14px; background: #f8fafc; }
  .fc-card h4 { margin: 0 0 6px; font-size: 14px; }
  .fc-card p { margin: 4px 0 0; font-size: 12px; color: var(--muted); line-height: 1.45; }
</style>
</head>
<body>
<header>
  <div class="brand">
    <h1>KLinePilot · K线领航</h1>
    <span id="verPill" class="pill pill-ver">{{dashboard_version}}</span>
    <span id="jobPill" class="pill">正在读取</span>
  </div>
  <div class="actions">
    <button class="emerald" id="btnNdx" onclick="triggerJob('ndx100')">扫描纳指 100</button>
    <button class="primary" id="btnDaily" onclick="triggerJob('daily')">更新日线与选股</button>
    <button id="btnBacktest" onclick="triggerJob('backtest')">重跑 1 年回测</button>
    <button onclick="refreshCurrentView()">刷新视图</button>
  </div>
</header>

<main>
  <section id="tradeAlert" class="trade-alert" aria-labelledby="tradeAlertTitle" hidden>
    <h2 id="tradeAlertTitle">今日有待核对的买卖</h2>
    <div aria-live="polite">
      <div id="tradeAlertTime"></div>
      <ul>
        <li data-trade-alert="leveraged" hidden><a href="?tab=leveraged">{{strategy:leveraged}}</a> · <span></span></li>
        <li data-trade-alert="donchian" hidden><a href="?tab=donchian">{{strategy:donchian}}</a> · <span></span></li>
        <li data-trade-alert="double7" hidden><a href="?tab=double7">{{strategy:double7}}</a> · <span></span></li>
      </ul>
    </div>
  </section>
  <div class="kpi-grid workspace-overview" aria-label="主策略与运行概览">
    <div class="kpi">
      <div class="label">美股交易时段 · 美东</div>
      <div class="val" id="overviewSession">正在读取</div><div class="sub" id="overviewWindow"></div>
      <button type="button" class="btn-light" onclick="switchTab('strategies')">查看策略排序</button>
    </div>
    <div class="kpi">
      <div class="label">{{strategy:leveraged}} · 自动模拟</div>
      <div class="val" id="leveragedOverviewTitle">正在读取</div>
      <div class="sub" id="leveragedOverviewPlan"></div><div class="sub" id="leveragedOverviewNav"></div>
      <button type="button" class="btn-light" onclick="switchTab('leveraged')">查看每日操作</button>
    </div>
    <div class="kpi">
      <div class="label">{{strategy:donchian}} · 自动模拟</div>
      <div class="val" id="donchianOverviewTitle">正在读取</div>
      <div class="sub" id="donchianOverviewPlan"></div><div class="sub" id="donchianOverviewNav"></div>
      <button type="button" class="btn-light" onclick="switchTab('donchian')">查看每日操作</button>
    </div>
    <div class="kpi">
      <div class="label">任务运行记录</div><div class="val" id="kpiSched">正在读取</div>
      <div class="sub" id="kpiSchedSub"></div>
      <button type="button" class="btn-light" onclick="switchTab('settings', true, '#job-logs')">查看运行日志</button>
    </div>
  </div>

  <div class="tabs">
    <div class="tab-group">
      <button type="button" class="tab-btn" data-tab="leveraged" onclick="switchTab('leveraged')">{{strategy:leveraged}} <span class="badge b-s">主策略</span></button>
      <button class="tab-btn" data-tab="a3_2x" onclick="switchTab('a3_2x')">{{strategy:a3_2x}}</button>
      <button class="tab-btn" data-tab="monthly_mom" onclick="switchTab('monthly_mom')">{{monthly:ew}}</button>
      <button class="tab-btn" data-tab="monthly_mom_invvol" onclick="switchTab('monthly_mom_invvol')">{{monthly:invvol}}</button>
      <button class="tab-btn active" data-tab="donchian" onclick="switchTab('donchian')">{{strategy:donchian}} <span class="badge b-s">主策略</span></button>
      <button type="button" class="tab-btn" data-tab="donchian_core40" onclick="switchTab('donchian_core40')">{{strategy:donchian_core40}}</button>
      <button type="button" class="tab-btn" data-tab="balanced" onclick="switchTab('balanced')">{{strategy:balanced}}</button>
      <button class="tab-btn" data-tab="picks" onclick="switchTab('picks')">{{strategy:picks}}</button>
      <button class="tab-btn" data-tab="a3" onclick="switchTab('a3')">{{strategy:a3}}</button>
      <button class="tab-btn" data-tab="portfolio" onclick="switchTab('portfolio')">{{weekly:top5}}</button>
      <button class="tab-btn" data-tab="portfolio_buffer" onclick="switchTab('portfolio_buffer')">{{weekly:buffer}}</button>
      <button class="tab-btn" data-tab="double7" onclick="switchTab('double7')">{{strategy:double7}}</button>
      <button type="button" class="tab-btn" data-tab="triple" onclick="switchTab('triple')">{{strategy:triple}}</button>
      <button class="tab-btn" data-tab="swing" onclick="switchTab('swing')">{{strategy:swing}}{{retired:core12_swing}}</button>
      <button class="tab-btn" data-tab="intraday" onclick="switchTab('intraday')">{{strategy:intraday}}{{retired:core12_intraday}}</button>
      <button class="tab-btn" data-tab="short_resistance" onclick="switchTab('short_resistance')">阻力受阻空 · B级门控</button>
      <button class="tab-btn" data-tab="dual" onclick="switchTab('dual')">{{strategy:dual}}</button>
      <button type="button" class="tab-btn" data-tab="strategies" onclick="switchTab('strategies')">策略排序</button>
      <button class="tab-btn" data-tab="comparisons" onclick="switchTab('comparisons')">策略对比</button>
      <a class="tab-btn" href="/comparison-standalone">独立收益对比</a>
      <a class="tab-btn" href="/simulation-continuous">策略模拟</a>
      <button type="button" class="tab-btn" data-tab="stock-research" onclick="switchTab('stock-research')">标的调研</button>
      <button class="tab-btn" data-tab="outlook" onclick="switchTab('outlook')"><span class="badge b-b">Codex 推演</span> 历史年度推演</button>
      <button class="tab-btn" data-tab="forecast5y" onclick="switchTab('forecast5y')">独立 AI · 四种宏观情景</button>
      <button class="tab-btn" data-tab="backtest" onclick="switchTab('backtest')">策略参数与回测</button>
      <button class="tab-btn" data-tab="close-summary" onclick="switchTab('close-summary')">每日收盘总结</button>
      <button class="tab-btn" data-tab="settings" onclick="switchTab('settings')">配置与日志</button>
    </div>
    <label class="filter-label" id="filterWrap" style="display:none;">
      <input type="checkbox" id="onlyActive" onchange="renderAll()" />
      <span id="filterText">仅看有效 A/B 级机会</span>
    </label>
  </div>

  <section id="tab-picks" class="hidden" aria-label="{{strategy:picks}}">
    <div class="strategy-hold" id="picksStrategyHold"><strong>按策略应持有</strong><span>按当日入场、止损和退出条件管理已成交仓位。选股信号仅列候选。</span></div>
    <div class="strategy-guide" id="rule-picks">
      <h2>策略说明 · 纳指 100 买入池如何入选</h2>
      <p>收盘价至少 20 美元、近 20 日平均成交额至少 1 亿美元，有足够日线计算指标，且 ATR14 大于 0.01 美元。</p>
      <ul>
        <li><b>动量</b>｜收盘价 &gt; EMA20 &gt; SMA200，RSI14 &lt; 75，20 日与 60 日涨幅均为正。两项涨幅各占一半，取前 5。入选名单在看板查看。上一交易日名单通过大盘门控后，盘中触及买区才发买入提醒；模拟跟踪中触及硬止损或收盘跌破 EMA20 才发卖出提醒。</li>
        <li><b>海龟突破</b>｜收盘价高于 SMA200，并突破此前 20 日最高价，量比 ≥ 1.2 倍。按策略评分取前 5。</li>
        <li><b>趋势回踩</b>｜收盘价 &gt; EMA20 &gt; EMA50，RSI14 在 45–68，距 EMA20 ≤ 2.5%，当日涨跌幅比 QQQ 高至少 0.3 个百分点，收盘 ≥ VWAP 的 99.5%，量比 ≥ 1 倍。距 EMA20 ≤ 1.5% 且量比 ≥ 1.2 倍为 S 级，优先取最多 8 只。</li>
        <li><b>底部反转</b>｜120 日最大回撤 ≥ 15%、近 20 日至少 15 日在 EMA50 下方筑底，放量阳线（量比 ≥ 1.2 倍）站上 EMA50 且 MACD 柱 &gt; 0，按评分取前 5。</li>
      </ul>
      <p>同一标的命中两种或以上策略优先排列。QQQ 大盘状态显示仓位与开仓提示。</p>
    </div>
  <div class="kpi-grid">
    <div class="kpi">
      <div class="label">合并选股池 · 纳指 100 与扩展标的</div>
      <div class="val pos" id="kpiNdx">--</div>
      <div class="sub" id="kpiNdxSub">等待扫描数据</div>
    </div>
    <div class="kpi">
      <div class="label">核心 12 标的 <span id="coreVerKpi">v1.2</span> 入选池</div>
      <div class="val" id="kpiPicks">--</div>
      <div class="sub" id="kpiPicksSub">--</div>
    </div>
    <div class="kpi">
      <div class="label">核心 12 · 日内规则版本</div>
      <div class="val" id="kpiVer">--</div>
      <div class="sub" id="kpiDisabled">加载中...</div>
    </div>
  </div>
  <div class="today-bar hidden" id="todayBar" role="status" aria-live="polite">
    <strong>选股观察提醒</strong>
    <span id="todayText"></span>
    <span class="today-chips" id="todayChips"></span>
  </div>

    <div class="panel">
      <div class="gate-bar gate-caution" id="qqqGateBar">
        <span id="qqqGateText">QQQ 大盘状态加载中...</span>
        <span id="ndxMetaText" class="muted">--</span>
      </div>
      <div class="calc-bar">
        <strong>仓位试算：</strong>
        <label>账户本金 ($) <input type="number" id="accSize" value="100000" step="10000" min="1000" oninput="renderAll()" /></label>
        <label>单笔风险 (%) <input type="number" id="riskPct" value="1.0" step="0.25" min="0.1" max="5" oninput="renderAll()" /></label>
        <label>宏观仓位系数 <input type="number" id="macroScale" value="1.0" step="0.25" min="0.25" max="1" oninput="renderAll()" /></label>
        <span class="muted" id="riskBudgetText">单笔最大止损预算: $1,000</span>
      </div>
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <span>一、全行业主力双因子共振选股池 v2（180 只美股 · RS-Momentum + Donchian-20 · QQQ&gt;SMA200 门控，10Y 回撤由 -48.3% 降至 -31.6%）</span>
        <div style="display:flex;gap:6px;flex-wrap:wrap;" id="stratFilterBar">
          <button class="tab-btn active" style="padding:4px 10px;font-size:12px;" data-sf="ALL" onclick="setStratFilter('ALL')">主力共振 v2</button>
          <button class="tab-btn" style="padding:4px 10px;font-size:12px;" data-sf="RES" onclick="setStratFilter('RES')">双因子共振</button>
          <button class="tab-btn" style="padding:4px 10px;font-size:12px;" data-sf="RS-Momentum" onclick="setStratFilter('RS-Momentum')">RS-Momentum 动量</button>
          <button class="tab-btn" style="padding:4px 10px;font-size:12px;" data-sf="Donchian-20" onclick="setStratFilter('Donchian-20')">Donchian-20 海龟</button>
          <button class="tab-btn" style="padding:4px 10px;font-size:12px;border-style:dashed;" data-sf="NDX-Pullback" onclick="setStratFilter('NDX-Pullback')">观察 · NDX-Pullback</button>
          <button class="tab-btn" style="padding:4px 10px;font-size:12px;border-style:dashed;" data-sf="Bottom-Reversal" onclick="setStratFilter('Bottom-Reversal')">观察 · Bottom-Reversal</button>
        </div>
      </div>
      <div class="sub-header" style="background:#f8fafc;padding:9px 16px;">
        <span style="font-size:13px;color:#1e293b;">（一）纳斯达克 100 成分股（100 只）</span>
        <span class="badge b-b" id="ndx100CountBadge">0 只</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>顺位 / 得分</th><th>代码 / 名称</th><th>入选时间</th><th>触发方式</th><th>优先级</th><th>命中策略</th><th>收盘 / 涨跌</th><th>60D / 20D 涨幅</th>
              <th>成交量 / 成交额</th><th>20日量比</th><th>RSI14</th>
              <th>建议买入区间</th><th>硬止损（幅度）</th><th>T1 / T2</th>
              <th>建议股数 / 资金</th><th>持有周期与退出规则</th>
            </tr>
          </thead>
          <tbody id="ndx100PicksBody"></tbody>
        </table>
      </div>
      <div class="sub-header" style="background:#f8fafc;padding:9px 16px;">
        <span style="font-size:13px;color:#1e293b;">（二）非纳指 100 扩展蓝筹与行业龙头（77 只）</span>
        <span class="badge b-rev" id="extCountBadge">0 只</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>顺位 / 得分</th><th>代码 / 名称</th><th>入选时间</th><th>触发方式</th><th>优先级</th><th>命中策略</th><th>收盘 / 涨跌</th><th>60D / 20D 涨幅</th>
              <th>成交量 / 成交额</th><th>20日量比</th><th>RSI14</th>
              <th>建议买入区间</th><th>硬止损（幅度）</th><th>T1 / T2</th>
              <th>建议股数 / 资金</th><th>持有周期与退出规则</th>
            </tr>
          </thead>
          <tbody id="extPicksBody"></tbody>
        </table>
      </div>
      <div id="nearMissWrap" class="hidden">
        <div class="sub-header" style="background:#f8fafc;">
          <span style="font-size:13px;color:#475569;">接近达标观察池（多头趋势，仅差 1–2 项条件，盘中放量回踩可随时转正）</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>代码 / 名称</th><th>观察时间</th><th>触发方式</th><th>收盘 / 涨跌</th><th>强于 QQQ</th><th>距 EMA20</th><th>20日量比</th><th>RSI14</th><th>未达标缺口</th>
              </tr>
            </thead>
            <tbody id="nearMissBody"></tbody>
          </table>
        </div>
      </div>
    </div>

    <div class="panel">
      <div class="sub-header">
        <span>二、核心 12 标的 <span id="coreVerSub">v1.2</span> 双策略入选买入池（SPY / QQQ + 纳指市值前 10）</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>代码 / 名称</th><th>入选时间</th><th>触发方式</th><th>优先级</th><th>入选策略与形态</th><th>收盘 / 涨跌</th>
              <th>成交量 / 成交额</th><th>20日量比</th><th>建议买入区间</th>
              <th>硬止损（幅度）</th><th>目标 T1 / T2</th><th>盈亏比</th>
              <th>建议股数 / 占用资金</th><th>持有周期</th><th>入场与风控条件</th>
            </tr>
          </thead>
          <tbody id="picksBody"></tbody>
        </table>
      </div>
      <div class="filter-note hidden" id="filteredNote"></div>
    </div>
  </section>

  <section id="tab-short_resistance" class="panel hidden" aria-labelledby="shortResistanceTitle">
    <div class="section-pad">
      <h3 id="shortResistanceTitle">阻力受阻空 · B级门控</h3>
      <div id="shortGateBanner" class="d7-today" role="status">
        <div class="d7-today-date"><strong>今日决策</strong><div id="shortGateDay" class="d7-today-tz"></div></div>
        <div><div id="shortGateState" class="d7-today-title"></div>
          <div id="shortGateQuotes" class="d7-today-detail"></div></div>
      </div>
      <div class="kpi-grid">
        <div class="kpi"><h4>趋势门控 · 满足一项</h4><div id="shortTrend"></div></div>
        <div class="kpi"><h4>宏观压力 · 满足一项</h4><div id="shortMacro"></div></div>
        <div class="kpi"><h4>风控与执行</h4><p id="shortConfig"></p>
          <p><span class="badge b-warn">仓位 ≤0.25x 等值空头</span> <span class="badge b-warn">T+0 尾盘强平</span> <span class="badge b-a">-1x / -2x 反向 ETF（无需融券）</span></p>
          <p>阻力位上方 0.5×ATR 硬止损。T1 减半，余仓止损移至入场均价。</p>
          <p>15:50–15:55 ET 强平，提前收盘日于收盘前 5–10 分钟强平。人工核对正股盘口后择一买入反向 ETF，禁自动跟单。-1x 资金上限 25%，-2x 资金上限 12.5%。</p>
        </div>
      </div>
      <div class="sub-header"><h3>候选执行与仓位</h3></div>
      <div class="table-wrap"><table>
        <thead><tr><th>正股标的</th><th>对应反向 ETF（无需融券）</th><th>计划日（美东）</th><th>级别 / 状态</th><th>现价 / 距入场区</th>
          <th>阻力入场区</th><th>硬止损（0.5×ATR）</th><th>T1 / T2</th><th>盈亏比</th>
          <th>建议等值空头仓位 / ETF 占用资金 / 止损预算</th><th>人工确认条件</th></tr></thead>
        <tbody id="shortResistanceBody"></tbody>
      </table></div>
      <details id="shortInverseMap">
        <summary>Core-12 + VOO 反向做空 ETF 映射速查表（13 只标的 · 无需融券）</summary>
        <div class="table-wrap"><table><thead><tr><th>正股代码 / 中文名</th><th>-1x 反向 ETF（≤0.25x）</th><th>-2x 反向 ETF（≤0.125x）</th><th>说明</th></tr></thead>
          <tbody id="shortInverseMapBody"></tbody></table></div>
      </details>
      <details id="shortHistory" hidden>
        <summary>最近扫描的观察记录</summary>
        <div class="table-wrap"><table><thead><tr><th>标的</th><th>计划日（美东）</th><th>阻力入场区</th><th>状态</th></tr></thead>
          <tbody id="shortHistoryBody"></tbody></table></div>
      </details>
      <div class="sub-header"><h3>纸面战绩与历史复盘</h3></div>
      <div class="kpi-grid">
        <div class="kpi"><h4>1Y 规范回测基准</h4>
          <p>样本内 190 笔 / 60.5% / +40.91R<br>样本外 121 笔 / 56.2% / +10.77R</p>
          <p class="muted">上述为原形态统计。</p>
        </div>
        <div class="kpi"><h4>本地纸面模拟跟踪</h4><div id="shortPaperSummary"></div>
          <p class="muted">胜率按有成交的结算单计算。尾盘强平按最后一根 15 分钟 K 线开盘价估算。</p>
        </div>
      </div>
      <p id="shortPaperEmpty" class="muted" hidden>门控尚未触发或未触及入场区，暂无已结算纸面单。</p>
      <div id="shortPaperTable" class="table-wrap" hidden><table>
        <thead><tr><th>交易日</th><th>标的</th><th>级别</th><th>入场区</th><th>结果 / 退出原因</th><th>净 R</th></tr></thead>
        <tbody id="shortPaperBody"></tbody>
      </table></div>
    </div>
  </section>

  <section id="tab-intraday" class="panel hidden" aria-label="{{strategy:intraday}}">
    <div class="strategy-hold" id="intradayStrategyHold"><strong>按策略应持有</strong><span>按当日成交和退出条件管理仓位，日内计划收盘前平仓。</span></div>
    <div class="strategy-guide" id="rule-intraday">
      <h2>策略说明 · {{strategy:intraday}}入选规则{{retired:core12_intraday}}</h2>
      <ul>
        <li><b>开盘区间突破</b>｜多头趋势（收盘价 &gt; EMA20 &gt; EMA50）且收盘距当日最高价不超过 0.25 倍 ATR，评 A 级。盘中触发看 15 分钟收盘是否放量站稳突破位。</li>
        <li><b>关键位回踩</b>｜多头趋势或收盘价站上 EMA20 的修复阶段可列入计划，当日涨幅达到 2% 为 A 级，其余为 B 级。盘中触发看支撑区和 15 分钟看涨吞没。</li>
      </ul>
      <p>「仅看有效 A/B」按评级筛选，包括观望计划。进入买入池还须方向为「多」、盈亏比 ≥ 1.5，并通过形态开关。</p>
      <p id="rule-intraday-config"></p>
    </div>
    <div class="guard-banner danger">
      <strong>10 年实证风险提示（严禁机械自动跟单）：</strong>统一 10 年历史回测显示，核心 12 标的 T+0 日内模型（哪怕已禁用 ORB 与极值背离反抽）受 <code>0.5×ATR</code> 窄止损被打穿及高频佣金/滑点磨损影响，累计 8,102 笔交易胜率仅 16.5%（年化 -37.0%，未来 5 年亏损概率 100%）。<b>本表仅供人工盯盘参考当日支撑/阻力观察位点，请勿分配自动量化实盘资金。</b>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>代码 / 名称</th><th>入选时间</th><th>触发方式</th><th>计划日</th><th>评级</th><th>方向</th><th>形态</th>
            <th>收盘 / 涨跌</th><th>成交量(股)</th><th>成交额($)</th><th>20日量比</th><th>VWAP</th>
            <th>入场区间</th><th>硬止损</th><th>目标 T1 / T2</th>
            <th>盈亏比</th><th>状态</th><th>触发规则</th>
          </tr>
        </thead>
        <tbody id="intraBody"></tbody>
      </table>
    </div>
  </section>

  <section id="tab-swing" class="panel hidden" aria-label="{{strategy:swing}}">
    <div class="strategy-hold" id="swingStrategyHold"><strong>按策略应持有</strong><span>按当日入场、止损和退出条件管理已成交仓位。选股信号仅列候选。</span></div>
    <div class="strategy-guide" id="rule-swing">
      <h2>策略说明 · {{strategy:swing}}入选规则{{retired:core12_swing}}</h2>
      <p>先排除过热机会。RSI14 达到配置上限，或收盘高出 EMA20 至少 2.5 倍 ATR 时显示「分批止盈/不追高」。</p>
      <ul>
        <li><b>突破买入</b>｜收盘 ≥ 此前 20 日最高价的 99.5%，收盘价 &gt; EMA20 &gt; EMA50，MACD 柱 ≥ 0。</li>
        <li><b>多头回踩买入</b>｜收盘高于 EMA50，EMA20 ≥ EMA50，距 EMA20 为 −1.5% 至配置上限，RSI14 在 45–68。</li>
        <li><b>右侧反转试仓</b>｜收盘站上 EMA20，且 MACD 柱高于上一交易日。</li>
      </ul>
      <p>按以上顺序取首个符合条件且启用的形态。</p>
      <p id="rule-swing-config"></p>
    </div>
    <div class="guard-banner">
      <strong>10 年实证风控提示（观察参考定位）：</strong>核心 12 标的日 K 波段策略 10 年复利年化仅 +0.61%（2022–2026 后 5 年 -4.65%，最大回撤 -46.1%，水下期长达 1,567 天），未来 5 年基准中性中位预期为 -1.80%（跑赢 VOO 概率仅 2.6%）。<b>建议仅作为大市值科技股短线节奏观察参考，组合级模拟结果可在「独立 AI · 四种宏观情景」查看。</b>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>代码 / 名称</th><th>入选时间</th><th>触发方式</th><th>日期</th><th>收盘价</th><th>成交量 / 成交额</th><th>20日量比</th>
            <th>趋势阶段</th><th>操作信号</th><th>买入区间</th><th>止损价</th><th>T1 / T2</th>
            <th>EMA20 / EMA50</th><th>RSI14</th><th>持有周期</th><th>移动止盈规则</th>
          </tr>
        </thead>
        <tbody id="swingBody"></tbody>
      </table>
    </div>
  </section>

  <section id="tab-double7" class="hidden" aria-label="{{strategy:double7}}">
    <div class="strategy-guide" id="rule-double7">
      <h2>策略说明 · {{strategy:double7}}如何在 VOO 与 XLK 之间切换</h2>
      <p>平时持有标普 500 ETF（VOO）。科技 ETF（XLK）收盘高于自身 200 日均线，且等于最近 7 个交易日最低收盘价时，计划卖 VOO、买 XLK。</p>
      <p>持有 XLK 时，若收盘达到最近 7 个交易日最高收盘价，计划卖 XLK、买回 VOO。两个窗口均包含当日。</p>
      <p>收盘后确认计划，下一交易日取得开盘价后记录模拟成交。启用 iMessage 后，计划和成交各发一条，卖出和买入合并显示。首次从现金建仓。</p>
      <p>本金 10,000 美元，按整股换仓，每边佣金 1 美元、滑点 0.05%，买入后预留 1 美元。新交易模拟 NYSE Arca 普通开盘竞价，买卖各计场内费，卖出另计 SEC 和 FINRA TAF。费用明细随订单保存。VOO、XLK 与 SPY 的分红按除息日持股数自动估算并入账（税前）；手工分红按实际扣税后的净额增加现金，并替换同季度的自动估算。</p>
    </div>
    <div class="d7-today" id="d7TodayBar" role="status" aria-live="polite">
      <div class="d7-today-date">
        <span class="daily-label">每日操作</span>
        <div class="d7-today-clock" id="d7TodayDate">—</div>
        <div class="d7-today-tz" id="d7TodayClock">美东时间（ET）</div>
      </div>
      <div class="d7-today-body">
        <div class="d7-today-title" id="d7TodayTitle">正在读取今日操作…</div>
        <div class="d7-today-detail" id="d7TodayDetail"></div>
      </div>
    </div>
    <div class="strategy-hold" id="d7StrategyHold"><strong>按策略应持有</strong><span>等待账户数据</span></div>
    <div class="d7-toolbar">
      <div class="d7-legend"><b>颜色区分：</b><span><span class="swatch sw-sim"></span>淡蓝 = 系统模拟成交</span><span><span class="swatch sw-manual"></span>淡橙 = 手动交易 · 手工录入</span></div>
      <nav class="d7-nav" aria-label="Double 7 页面分区">
        <a href="#d7-overview">模拟概览</a>
        <a href="#d7-manual">手动交易</a>
        <a href="#d7-dividends">现金分红</a>
      </nav>
    </div>
    <div class="panel d7-panel-sim" id="d7-overview">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px">
        <strong>一、系统模拟换仓 · VOO 底仓 / XLK 科技仓<span class="tag-sim">系统模拟</span></strong>
        <span class="muted" id="d7Times">正在读取执行时间…</span>
        <button type="button" class="primary" id="d7Run" onclick="runDouble7()">立即检查并执行</button>
      </div>
      <div class="section-pad" style="padding-bottom:4px;">
        <div class="kpi-grid">
          <div class="kpi k-equity"><div class="label">账户净值 · 初始本金 <span id="d7Initial">—</span></div><div class="val" id="d7Equity">—</div><div class="sub" id="d7Pnl"></div></div>
          <div class="kpi k-held"><div class="label">当前模拟持仓</div><div class="val" id="d7Held">—</div><div class="sub" id="d7Cash"></div></div>
          <div class="kpi k-next" id="d7NextCard"><div class="label">下一步 <span class="badge badge-now hidden" id="d7NextBadge">今日执行</span></div><div class="val" id="d7Target">—</div><div class="sub" id="d7Due"></div></div>
          <div class="kpi k-push"><div class="label">iMessage</div><div class="val" id="d7Push">—</div><button class="btn-light" onclick="switchTab('settings')">通知配置</button></div>
        </div>
        <p id="d7Signal">等待最新收盘信号。</p>
      </div>
      <div class="sub-header"><strong>换仓与推送记录<span class="tag-sim">系统模拟</span></strong><span class="muted">每页 5 笔 · 美东交易日 · 美元</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>信号日 / 来源</th><th>执行日</th><th>卖出</th><th>买入</th><th>费用 / 余款</th><th>模拟执行</th><th>计划 / 成交通知</th></tr></thead>
        <tbody id="d7History"></tbody>
      </table></div>
      <div class="log-pager">
        <span class="muted" id="d7HistoryInfo">正在读取换仓记录…</span>
        <button class="btn-light" id="d7HistFirst" onclick="loadDouble7(1)" disabled>首页</button>
        <button class="btn-light" id="d7HistPrev" onclick="loadDouble7(d7HistPage - 1)" disabled>上一页</button>
        <button class="btn-light" id="d7HistNext" onclick="loadDouble7(d7HistPage + 1)" disabled>下一页</button>
      </div>
      <div class="sub-header"><strong>指标与费用明细</strong><span class="muted">收盘信号指标 · 累计费用 · 费率来源</span></div>
      <div class="section-pad" style="padding-top:8px;">
        <p class="muted" id="d7Indicators"></p>
        <p class="muted" id="d7Costs"></p>
        <details><summary>查看交易费率与来源</summary>
          <p>按 NYSE Arca 普通开盘竞价单估算。成交价至少 1 美元时，买卖各收每股 0.0015 美元。卖出另计 SEC 每百万美元 20.60 美元，以及 FINRA TAF（2026 年每股 0.000195 美元，每笔最高 9.79 美元）。每边另计券商佣金 1 美元。</p>
          <p><a href="https://www.nyse.com/publicdocs/nyse/markets/nyse-arca/NYSE_Arca_Marketplace_Fees.pdf#page=3">NYSE Arca 费表</a> · <a href="https://www.sec.gov/rules-regulations/fee-rate-advisories/2026-2">SEC 公告</a> · <a href="https://www.finra.org/sites/default/files/2024-11/NOF-IMM-EFF-FINRA-2024-019.pdf#page=6">FINRA 年度费率</a></p>
        </details>
        <p id="d7State" role="status"></p>
      </div>
    </div>
    <div class="panel d7-panel-manual" id="d7-manual">
      <div class="sub-header"><strong>二、手动交易<span class="tag-manual">手工录入</span></strong><span class="muted">本地时间 · 美元</span></div>
      <div class="section-pad">
        <p id="d7ManualPositions"></p>
        <div class="kpi-grid">
          <div class="kpi k-float"><div class="label">当前持仓浮动盈亏</div><div class="val" id="d7ManualUnrealized">—</div><div class="sub" id="d7ManualQuotes"></div></div>
          <div class="kpi k-profit"><div class="label">盈利合计</div><div class="val" id="d7ManualProfit">—</div></div>
          <div class="kpi k-loss"><div class="label">亏损合计</div><div class="val" id="d7ManualLoss">—</div></div>
          <div class="kpi k-realized"><div class="label">已实现净盈亏</div><div class="val" id="d7ManualPnl">—</div></div>
          <div class="kpi k-winrate"><div class="label">卖出胜率</div><div class="val" id="d7ManualWinRate">—</div></div>
        </div>
        <p class="muted">浮动盈亏按当前股数 ×（行情价 − 平均成本）计算。已实现盈亏在卖出时按移动加权平均成本结算，未计手续费。胜率为盈利卖出笔数除以全部卖出笔数。</p>
      </div>
      <form id="d7ManualTradeForm" onsubmit="saveDouble7ManualTrade(event)">
        <fieldset id="d7ManualTradeFields" class="calc-bar" style="border:0;margin:0;min-width:0" disabled>
          <label>成交时间（本地）<input name="traded_at" type="datetime-local" style="width:auto" required></label>
          <label>标的 <select name="ticker"><option>VOO</option><option>XLK</option></select></label>
          <label>方向 <select name="side"><option value="buy">买入</option><option value="sell">卖出</option></select></label>
          <label>成交价（美元）<input name="price" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <label>数量（股）<input name="quantity" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <button type="submit" class="primary" id="d7ManualTradeSubmit">记录成交</button>
          <button type="button" class="btn-light hidden" id="d7ManualTradeCancel" onclick="cancelDouble7ManualTradeEdit()">取消编辑</button>
        </fieldset>
        <p id="d7ManualTradeStatus" class="section-pad" role="status">正在读取手动交易…</p>
      </form>
      <form id="d7ManualForm" class="hidden" onsubmit="saveDouble7ManualHoldings(event)">
        <fieldset id="d7ManualFields" class="section-pad" style="border:0;margin:0;min-width:0" disabled>
          <div class="table-wrap"><table>
            <thead><tr><th scope="col">标的</th><th scope="col">每股成本（美元）</th><th scope="col">数量（股）</th></tr></thead>
            <tbody>
              <tr><th scope="row">VOO</th><td><input name="VOO-cost" aria-label="VOO 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="VOO-qty" aria-label="VOO 数量（股）" type="number" min="0" step="any"></td></tr>
              <tr><th scope="row">XLK</th><td><input name="XLK-cost" aria-label="XLK 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="XLK-qty" aria-label="XLK 数量（股）" type="number" min="0" step="any"></td></tr>
            </tbody>
          </table></div>
          <p class="muted">可将已有持仓设为期初持仓。录入第一笔成交后锁定期初持仓。</p>
          <button type="submit" class="primary">保存期初持仓</button>
        </fieldset>
        <p id="d7ManualStatus" class="section-pad" role="status"></p>
      </form>
      <div class="sub-header"><strong>手动成交历史</strong><span class="muted">本地时间 · 美元 · 可编辑或删除后自动重算</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>成交时间</th><th>标的</th><th>方向</th><th>成交价</th><th>数量</th><th>已实现盈亏</th><th>操作</th></tr></thead>
        <tbody id="d7ManualHistory"></tbody>
      </table></div>
    </div>
    <div class="panel d7-panel-manual" id="d7-dividends">
      <div class="sub-header"><strong>三、现金分红记录<span class="tag-sim">自动同步</span><span class="tag-manual">手工录入</span></strong><span class="muted">美元 · 自动记录按除息日持股估算，税前</span></div>
      <form class="calc-bar" id="d7DividendForm" onsubmit="saveDividend(event)">
        <label>标的 <select name="symbol"><option>VOO</option><option>XLK</option><option>SPY</option></select></label>
        <label>派息日（美东） <input type="date" name="paid_on" required></label>
        <label>税前分红总额 <input type="number" name="gross_usd" min="0.01" step="0.01" required></label>
        <label>实际扣税 <input type="number" name="withheld_usd" min="0" step="0.01" value="0" required></label>
        <label>账单编号（选填） <input name="reference" maxlength="100"></label>
        <button type="submit" class="primary">分红入账</button>
        <span role="status" id="d7DividendStatus"></span>
      </form>
      <div class="section-pad muted">按账单填写整笔分红。净额在录入时计入现金和盈亏，供后续换仓使用。同一标的同日有多笔时，请分别填写账单编号。VOO、XLK 与 SPY 的分红会按除息日持股数自动估算入账（税前，除息日即入账日）；手工录入同一季度账单后，自动估算会被替换。</div>
      <div class="table-wrap"><table><thead><tr><th>派息日 / 除息日</th><th>标的</th><th>来源</th><th>每股</th><th>税前分红</th><th>实际扣税</th><th>净入账</th><th>账单编号</th></tr></thead><tbody id="d7Dividends"></tbody></table></div>
    </div>
  </section>

  <section id="tab-a3" class="hidden" aria-label="{{strategy:a3}}">
    <div class="strategy-guide" id="rule-a3">
      <h2>策略说明 · {{strategy:a3}}如何在 VOO 与三只科技 ETF 之间切换</h2>
      <p>平时持有 VOO。XLK、QQQM、SMH 中任一标的收盘高于自身 200 日均线，且收盘等于最近 7 个交易日最低收盘价时，次日开盘买入触发标的中 RSI(2) 最低者；RSI(2) 相同时按 SMH → XLK → QQQM 的顺序选择。</p>
      <p>持有进攻标的期间不中途换仓。当前持仓收盘达到最近 7 个交易日最高收盘价时，次日开盘卖回 VOO。两个窗口均包含当日。</p>
      <p>A3 是独立的模拟账户与账本（<code>data/a3_review.db</code>），不影响「{{strategy:double7}}」的历史、分红与推送记录。</p>
    </div>
    <div class="d7-today" id="a3TodayBar" role="status" aria-live="polite">
      <div class="d7-today-date">
        <span class="daily-label">每日操作</span>
        <div class="d7-today-clock" id="a3TodayDate">—</div>
        <div class="d7-today-tz" id="a3TodayClock">美东时间（ET）</div>
      </div>
      <div class="d7-today-body">
        <div class="d7-today-title" id="a3TodayTitle">正在读取今日操作…</div>
        <div class="d7-today-detail" id="a3TodayDetail"></div>
      </div>
    </div>
    <div class="strategy-hold" id="a3StrategyHold"><strong>按策略应持有</strong><span>等待账户数据</span></div>
    <div class="d7-toolbar">
      <div class="d7-legend"><b>颜色区分：</b><span><span class="swatch sw-sim"></span>淡蓝 = 系统模拟成交</span></div>
      <nav class="d7-nav" aria-label="Double 7 A3 页面分区">
        <a href="#a3-overview">模拟概览</a>
        <a href="#a3-review">选股复盘</a>
        <a href="#a3-weekly">AI 周复盘</a>
        <a href="#analysis-trade">逐笔 AI 复盘</a>
        <a href="#a3-history">换仓记录</a>
      </nav>
    </div>
    <div class="panel d7-panel-sim" id="a3-overview">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px">
        <strong>Double 7 A3 · VOO ↔ XLK / QQQM / SMH<span class="tag-sim">系统模拟</span></strong>
        <span class="muted" id="a3Times">正在读取执行时间…</span>
        <button type="button" class="primary" id="a3Run" onclick="runA3()">立即检查并执行</button>
      </div>
      <div class="section-pad" style="padding-bottom:4px;">
        <div class="kpi-grid">
          <div class="kpi k-equity"><div class="label">账户净值 · 初始本金 <span id="a3Initial">—</span></div><div class="val" id="a3Equity">—</div><div class="sub" id="a3Pnl"></div></div>
          <div class="kpi k-held"><div class="label">当前模拟持仓</div><div class="val" id="a3Held">—</div><div class="sub" id="a3Cash"></div></div>
          <div class="kpi k-next"><div class="label">下一步</div><div class="val" id="a3Target">—</div><div class="sub" id="a3Due"></div></div>
          <div class="kpi k-push"><div class="label">iMessage</div><div class="val" id="a3Push">—</div><button class="btn-light" onclick="switchTab('settings')">通知配置</button></div>
        </div>
        <p id="a3Signal">等待最新收盘信号。</p>
      </div>
      <div class="sub-header"><strong>三标的收盘指标</strong><span class="muted">200 日均线 · 7 日高低点 · RSI2</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>标的</th><th>收盘</th><th>SMA200</th><th>7 日低</th><th>7 日高</th><th>RSI2</th><th>状态</th></tr></thead>
        <tbody id="a3CandBody"></tbody>
      </table></div>
      <div class="sub-header" id="a3-review"><strong>选股复盘与策略对照</strong><span class="muted" id="a3ReviewDate"></span></div>
      <div class="section-pad muted">四个账户各从 $10,000 起步，按同一天的收盘信号、次日开盘成交。收盘净值包含整股、滑点、成交费与按除息日持股估算的税前分红。手工交易和个人税款不计入研究。</div>
      <div class="table-wrap"><table><thead><tr><th>策略</th><th>收盘持仓</th><th>净值</th><th>累计收益</th><th>年化（满一年）</th><th>最大回撤</th><th>成交费用</th><th>分红</th></tr></thead><tbody id="a3ReviewAccounts"></tbody></table></div>
      <div class="section-pad"><strong>底仓防守实验</strong><p>只在原 A3 应持有 VOO 且 VOO 收盘低于 200 日均线时，下一交易日开盘改持 BIL 短期美债 ETF。进攻信号优先。</p><div id="a3DefenseSignal"></div></div>
      <div class="table-wrap"><table><thead><tr><th>开始防守</th><th>结束</th><th>同期原 A3</th><th>防守账户</th><th>防守收益差</th></tr></thead><tbody id="a3DefensePeriods"></tbody></table></div>
      <div class="section-pad"><strong>原 A3 最大回撤归因</strong><p class="muted">按收盘净值列出最深的五段独立回撤。隔夜涨跌与分红归开盘前持仓，开盘后涨跌归新仓，滑点与费用单列。金额合计为高点至低点的净值变化。</p></div>
      <div class="table-wrap"><table><thead><tr><th>高点 → 低点</th><th>恢复前高</th><th>回撤</th><th>净值变化</th><th>各项贡献（美元）</th></tr></thead><tbody id="a3Drawdowns"></tbody></table></div>
      <div class="section-pad"><strong>开盘时还剩多少机会？</strong><p class="muted">按入选 ETF 自身跳空、相对 VOO 的跳空分别统计。±0.5%（相对指标为 ±0.5 个百分点）以内算平开附近。仅统计已退出且两只 ETF 当天均未除息的机会。</p></div>
      <div class="table-wrap"><table><thead><tr><th>开盘口径</th><th>分组</th><th>已结束</th><th>平均扣费收益</th><th>跑赢 VOO 比例</th></tr></thead><tbody id="a3GapGroups"></tbody></table></div>
      <div class="section-pad"><strong>每次入选的结果</strong><p class="muted">从同一笔资金和持仓出发，比较入选标的、当日其他触发标的和持有 VOO。统一在 A3 实际退出日开盘换回 VOO，未退出的机会暂不计入统计。</p><div id="a3ReviewSummary"></div></div>
      <div class="table-wrap"><table><thead><tr><th>机会类型</th><th>已结束</th><th>盈利</th><th>跑赢 VOO</th><th>平均超额收益</th></tr></thead><tbody id="a3ReviewGroups"></tbody></table></div>
      <div class="table-wrap"><table><thead><tr><th>信号日</th><th>入选 / 候选 RSI2</th><th>开盘入场 → 退出</th><th>入选 / VOO 跳空</th><th>相对跳空</th><th>同区间扣费收益</th><th>相对 VOO</th></tr></thead><tbody id="a3ReviewEntries"></tbody></table></div>
      <div class="sub-header" id="a3-weekly"><strong>A3 · AI 周复盘</strong>
        <button class="btn-light" onclick="switchTab('settings', true, '#ai-connections')">AI 连接配置</button>
        <button id="weeklyRun" class="primary" onclick="generateWeekly()">生成最近完整交易周报告</button></div>
      <div class="section-pad"><div id="weeklyStatus" role="status"></div><div id="weeklyReports"></div></div>
      <div class="sub-header" id="a3-history"><strong>换仓与推送记录<span class="tag-sim">系统模拟</span></strong><span class="muted">每页 5 笔 · 美东交易日 · 美元</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>信号日 / 来源</th><th>执行日</th><th>卖出</th><th>买入</th><th>费用 / 余款</th><th>模拟执行</th><th>计划 / 成交通知</th></tr></thead>
        <tbody id="a3History"></tbody>
      </table></div>
      <div class="log-pager">
        <span class="muted" id="a3HistoryInfo">正在读取换仓记录…</span>
        <button class="btn-light" id="a3HistFirst" onclick="loadA3(1)" disabled>首页</button>
        <button class="btn-light" id="a3HistPrev" onclick="loadA3(a3HistPage - 1)" disabled>上一页</button>
        <button class="btn-light" id="a3HistNext" onclick="loadA3(a3HistPage + 1)" disabled>下一页</button>
      </div>
      <div class="sub-header"><strong>指标与费用明细</strong><span class="muted">收盘信号 · 累计费用 · 费率来源</span></div>
      <div class="section-pad" style="padding-top:8px;">
        <p class="muted" id="a3Indicators"></p>
        <p class="muted" id="a3Costs"></p>
        <details><summary>查看交易费率与来源</summary>
          <p>按 NYSE Arca 普通开盘竞价单估算。成交价至少 1 美元时，买卖各收每股 0.0015 美元。卖出另计 SEC 每百万美元 20.60 美元，以及 FINRA TAF（2026 年每股 0.000195 美元，每笔最高 9.79 美元）。每边另计券商佣金 1 美元。</p>
          <p><a href="https://www.nyse.com/publicdocs/nyse/markets/nyse-arca/NYSE_Arca_Marketplace_Fees.pdf#page=3">NYSE Arca 费表</a> · <a href="https://www.sec.gov/rules-regulations/fee-rate-advisories/2026-2">SEC 公告</a> · <a href="https://www.finra.org/sites/default/files/2024-11/NOF-IMM-EFF-FINRA-2024-019.pdf#page=6">FINRA 年度费率</a></p>
        </details>
        <p id="a3State" role="status"></p>
      </div>
    </div>
    <div class="panel d7-panel-manual">
      <div class="sub-header"><strong>手动交易<span class="tag-manual">手工录入</span></strong><span class="muted">本地时间 · 美元</span></div>
      <div class="section-pad">
        <p id="a3ManualPositions"></p>
        <div class="kpi-grid">
          <div class="kpi k-float"><div class="label">当前持仓浮动盈亏</div><div class="val" id="a3ManualUnrealized">—</div><div class="sub" id="a3ManualQuotes"></div></div>
          <div class="kpi k-profit"><div class="label">盈利合计</div><div class="val" id="a3ManualProfit">—</div></div>
          <div class="kpi k-loss"><div class="label">亏损合计</div><div class="val" id="a3ManualLoss">—</div></div>
          <div class="kpi k-realized"><div class="label">已实现净盈亏</div><div class="val" id="a3ManualPnl">—</div></div>
          <div class="kpi k-winrate"><div class="label">卖出胜率</div><div class="val" id="a3ManualWinRate">—</div></div>
        </div>
        <p class="muted">浮动盈亏按当前股数 ×（行情价 − 平均成本）计算。已实现盈亏在卖出时按移动加权平均成本结算，未计手续费。胜率为盈利卖出笔数除以全部卖出笔数。</p>
      </div>
      <form id="a3ManualTradeForm" onsubmit="saveA3ManualTrade(event)">
        <fieldset id="a3ManualTradeFields" class="calc-bar" style="border:0;margin:0;min-width:0" disabled>
          <label>成交时间（本地）<input name="traded_at" type="datetime-local" style="width:auto" required></label>
          <label>标的 <select name="ticker"><option>VOO</option><option>XLK</option><option>QQQM</option><option>SMH</option></select></label>
          <label>方向 <select name="side"><option value="buy">买入</option><option value="sell">卖出</option></select></label>
          <label>成交价（美元）<input name="price" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <label>数量（股）<input name="quantity" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <button type="submit" class="primary" id="a3ManualTradeSubmit">记录成交</button>
          <button type="button" class="btn-light hidden" id="a3ManualTradeCancel" onclick="cancelA3ManualTradeEdit()">取消编辑</button>
        </fieldset>
        <p id="a3ManualTradeStatus" class="section-pad" role="status">正在读取手动交易…</p>
      </form>
      <form id="a3ManualForm" class="hidden" onsubmit="saveA3ManualHoldings(event)">
        <fieldset id="a3ManualFields" class="section-pad" style="border:0;margin:0;min-width:0" disabled>
          <div class="table-wrap"><table>
            <thead><tr><th scope="col">标的</th><th scope="col">每股成本（美元）</th><th scope="col">数量（股）</th></tr></thead>
            <tbody>
              <tr><th scope="row">VOO</th><td><input name="VOO-cost" aria-label="VOO 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="VOO-qty" aria-label="VOO 数量（股）" type="number" min="0" step="any"></td></tr>
              <tr><th scope="row">XLK</th><td><input name="XLK-cost" aria-label="XLK 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="XLK-qty" aria-label="XLK 数量（股）" type="number" min="0" step="any"></td></tr>
              <tr><th scope="row">QQQM</th><td><input name="QQQM-cost" aria-label="QQQM 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="QQQM-qty" aria-label="QQQM 数量（股）" type="number" min="0" step="any"></td></tr>
              <tr><th scope="row">SMH</th><td><input name="SMH-cost" aria-label="SMH 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="SMH-qty" aria-label="SMH 数量（股）" type="number" min="0" step="any"></td></tr>
            </tbody>
          </table></div>
          <p class="muted">可将已有持仓设为期初持仓。录入第一笔成交后锁定期初持仓。</p>
          <button type="submit" class="primary">保存期初持仓</button>
        </fieldset>
        <p id="a3ManualStatus" class="section-pad" role="status"></p>
      </form>
      <div class="sub-header"><strong>手动成交历史</strong><span class="muted">本地时间 · 美元 · 可编辑或删除后自动重算</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>成交时间</th><th>标的</th><th>方向</th><th>成交价</th><th>数量</th><th>已实现盈亏</th><th>操作</th></tr></thead>
        <tbody id="a3ManualHistory"></tbody>
      </table></div>
    </div>
  </section>

  <section id="tab-a3_2x" class="hidden" aria-label="{{strategy:a3_2x}}">
    <div class="strategy-guide" id="rule-a3-2x">
      <h2>策略说明 · {{strategy:a3_2x}}（L2：1× 信号、2× 执行）</h2>
      <p>平时持有 1x 底仓 VOO。全部信号（SMA200、7 日收盘低点/高点、RSI2）均基于 1x 原型 ETF（XLK / QQQM / SMH）计算，避免 2x 波动损耗污染指标。</p>
      <p>触发入场时映射买入对应 2x ETF：XLK → ROM（2x 科技）、QQQM → QLD（2x 纳指 100）、SMH → USD（2x 半导体）；RSI(2) 相同时按 SMH → XLK → QQQM 顺序选择。</p>
      <p>持有 2x 期间不中途换仓，等待对应 1x 标的收盘达到 7 日最高收盘价后，次日开盘卖回 VOO。账本完全独立（<code>data/a3_2x_review.db</code>）。</p>
    </div>
    <div class="d7-today" id="a32xTodayBar" role="status" aria-live="polite">
      <div class="d7-today-date">
        <span class="daily-label">每日操作</span>
        <div class="d7-today-clock" id="a32xTodayDate">—</div>
        <div class="d7-today-tz" id="a32xTodayClock">美东时间（ET）</div>
      </div>
      <div class="d7-today-body">
        <div class="d7-today-title" id="a32xTodayTitle">正在读取今日操作…</div>
        <div class="d7-today-detail" id="a32xTodayDetail"></div>
      </div>
    </div>
    <div class="strategy-hold" id="a32xStrategyHold"><strong>按策略应持有</strong><span>等待账户数据</span></div>
    <div class="d7-toolbar">
      <div class="d7-legend"><b>颜色区分：</b><span><span class="swatch sw-sim"></span>淡蓝 = 系统模拟成交（1x 信号 → 2x 执行）</span></div>
      <nav class="d7-nav" aria-label="Double 7 A3 2x 页面分区">
        <a href="#a32x-overview">模拟概览</a>
        <a href="#a32x-history">换仓记录</a>
        <a href="#a32x-manual">手动交易</a>
      </nav>
    </div>
    <div class="panel d7-panel-sim" id="a32x-overview">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px">
        <strong>Double 7 A3 · 2x · VOO ↔ ROM / QLD / USD<span class="tag-sim">系统模拟</span></strong>
        <span class="muted" id="a32xTimes">正在读取执行时间…</span>
        <button type="button" class="primary" id="a32xRun" onclick="runA32x()">立即检查并执行</button>
      </div>
      <div class="section-pad" style="padding-bottom:4px;">
        <div class="kpi-grid">
          <div class="kpi k-equity"><div class="label">账户净值 · 初始本金 <span id="a32xInitial">—</span></div><div class="val" id="a32xEquity">—</div><div class="sub" id="a32xPnl"></div></div>
          <div class="kpi k-held"><div class="label">当前模拟持仓</div><div class="val" id="a32xHeld">—</div><div class="sub" id="a32xCash"></div></div>
          <div class="kpi k-next"><div class="label">下一步</div><div class="val" id="a32xTarget">—</div><div class="sub" id="a32xDue"></div></div>
          <div class="kpi k-push"><div class="label">iMessage</div><div class="val" id="a32xPush">—</div><button class="btn-light" onclick="switchTab('settings')">通知配置</button></div>
        </div>
        <p id="a32xSignal">等待最新收盘信号。</p>
      </div>
      <div class="sub-header"><strong>1x 信号层 → 2x 执行层映射</strong><span class="muted">XLK→ROM · QQQM→QLD · SMH→USD（200 日均线 · 7 日高低点 · RSI2）</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>1x 信号标的</th><th>2x 执行标的</th><th>1x 收盘</th><th>SMA200</th><th>7 日低</th><th>7 日高</th><th>RSI2</th><th>状态</th></tr></thead>
        <tbody id="a32xCandBody"></tbody>
      </table></div>
      <div class="sub-header" id="a32x-history"><strong>换仓与推送记录<span class="tag-sim">系统模拟</span></strong><span class="muted">每页 5 笔 · 美东交易日 · 美元</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>信号日 / 来源</th><th>执行日</th><th>卖出</th><th>买入</th><th>费用 / 余款</th><th>模拟执行</th><th>计划 / 成交通知</th></tr></thead>
        <tbody id="a32xHistory"></tbody>
      </table></div>
      <div class="log-pager">
        <span class="muted" id="a32xHistoryInfo">正在读取换仓记录…</span>
        <button class="btn-light" id="a32xHistFirst" onclick="loadA32x(1)" disabled>首页</button>
        <button class="btn-light" id="a32xHistPrev" onclick="loadA32x(a32xHistPage - 1)" disabled>上一页</button>
        <button class="btn-light" id="a32xHistNext" onclick="loadA32x(a32xHistPage + 1)" disabled>下一页</button>
      </div>
      <div class="sub-header"><strong>指标与费用明细</strong><span class="muted">1x 信号 · 2x 成交 · 累计费用</span></div>
      <div class="section-pad" style="padding-top:8px;">
        <p class="muted" id="a32xIndicators"></p>
        <p class="muted" id="a32xCosts"></p>
        <p class="muted">风险提示：ROM / QLD / USD 为 2 倍日内杠杆 ETF，适合在 1x 标的站上 200 日均线的短线回调窗口使用，单笔最大回撤可达 -40% 级别，请按可承受风险配置仓位。</p>
        <p id="a32xState" role="status"></p>
      </div>
    </div>
    <div class="panel d7-panel-manual" id="a32x-manual">
      <div class="sub-header"><strong>手动交易<span class="tag-manual">手工录入</span></strong><span class="muted">本地时间 · 美元 · VOO / ROM / QLD / USD</span></div>
      <div class="section-pad">
        <p id="a32xManualPositions"></p>
        <div class="kpi-grid">
          <div class="kpi k-float"><div class="label">当前持仓浮动盈亏</div><div class="val" id="a32xManualUnrealized">—</div><div class="sub" id="a32xManualQuotes"></div></div>
          <div class="kpi k-profit"><div class="label">盈利合计</div><div class="val" id="a32xManualProfit">—</div></div>
          <div class="kpi k-loss"><div class="label">亏损合计</div><div class="val" id="a32xManualLoss">—</div></div>
          <div class="kpi k-realized"><div class="label">已实现净盈亏</div><div class="val" id="a32xManualPnl">—</div></div>
          <div class="kpi k-winrate"><div class="label">卖出胜率</div><div class="val" id="a32xManualWinRate">—</div></div>
        </div>
        <p class="muted">浮动盈亏按当前股数 ×（行情价 − 平均成本）计算。已实现盈亏在卖出时按移动加权平均成本结算，未计手续费。</p>
      </div>
      <form id="a32xManualTradeForm" onsubmit="saveA32xManualTrade(event)">
        <fieldset id="a32xManualTradeFields" class="calc-bar" style="border:0;margin:0;min-width:0" disabled>
          <label>成交时间（本地）<input name="traded_at" type="datetime-local" style="width:auto" required></label>
          <label>标的 <select name="ticker"><option>VOO</option><option>ROM</option><option>QLD</option><option>USD</option></select></label>
          <label>方向 <select name="side"><option value="buy">买入</option><option value="sell">卖出</option></select></label>
          <label>成交价（美元）<input name="price" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <label>数量（股）<input name="quantity" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <button type="submit" class="primary" id="a32xManualTradeSubmit">记录成交</button>
          <button type="button" class="btn-light hidden" id="a32xManualTradeCancel" onclick="cancelA32xManualTradeEdit()">取消编辑</button>
        </fieldset>
        <p id="a32xManualTradeStatus" class="section-pad" role="status">正在读取手动交易…</p>
      </form>
      <form id="a32xManualForm" class="hidden" onsubmit="saveA32xManualHoldings(event)">
        <fieldset id="a32xManualFields" class="section-pad" style="border:0;margin:0;min-width:0" disabled>
          <div class="table-wrap"><table>
            <thead><tr><th scope="col">标的</th><th scope="col">每股成本（美元）</th><th scope="col">数量（股）</th></tr></thead>
            <tbody>
              <tr><th scope="row">VOO</th><td><input name="VOO-cost" aria-label="VOO 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="VOO-qty" aria-label="VOO 数量（股）" type="number" min="0" step="any"></td></tr>
              <tr><th scope="row">ROM</th><td><input name="ROM-cost" aria-label="ROM 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="ROM-qty" aria-label="ROM 数量（股）" type="number" min="0" step="any"></td></tr>
              <tr><th scope="row">QLD</th><td><input name="QLD-cost" aria-label="QLD 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="QLD-qty" aria-label="QLD 数量（股）" type="number" min="0" step="any"></td></tr>
              <tr><th scope="row">USD</th><td><input name="USD-cost" aria-label="USD 每股成本（美元）" type="number" min="0" step="any"></td><td><input name="USD-qty" aria-label="USD 数量（股）" type="number" min="0" step="any"></td></tr>
            </tbody>
          </table></div>
          <p class="muted">可将已有持仓设为期初持仓。录入第一笔成交后锁定期初持仓。</p>
          <button type="submit" class="primary">保存期初持仓</button>
        </fieldset>
        <p id="a32xManualStatus" class="section-pad" role="status"></p>
      </form>
      <div class="sub-header"><strong>手动成交历史</strong><span class="muted">本地时间 · 美元 · 可编辑或删除后自动重算</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>成交时间</th><th>标的</th><th>方向</th><th>成交价</th><th>数量</th><th>已实现盈亏</th><th>操作</th></tr></thead>
        <tbody id="a32xManualHistory"></tbody>
      </table></div>
    </div>
  </section>

  <section id="tab-monthly_mom" class="hidden" aria-label="{{strategy:monthly_mom}}">
    <div class="strategy-guide" id="rule-monthly-mom">
      <h2 id="mmStrategyTitle">{{monthly:ew}}</h2>
      <p id="mmStrategyRule">卫星仓对入选标的等权分配。</p>
      <p><b>调仓频率：</b>每月首个交易日开盘轮换动量卫星（保留前 8 留仓缓冲），每季度初再平衡 40% VOO 核心底仓；闲置现金满 $25 自动停泊 SHY。</p>
      <p><b>双模型对照：</b><code>月度等权（主）</code> 10 年 CAGR 18.10% / 回撤 21.89% / Calmar 0.83；<code>月度波动率倒数</code> 按 20D 收益率标准差倒数配权，2025 年更有弹性。</p>
      <p><b>每日风控不断档：</b>每个交易日仍检查 QQQ&gt;SMA200 门控、收盘跌破 EMA20 及 2×ATR 硬止损，触发即清仓转入 SHY，账本完全独立（<code>data/monthly_momentum.db</code>）。</p>
    </div>

    <div class="d7-today" id="mmTodayBar" role="status" aria-live="polite">
      <div class="d7-today-date">
        <span class="daily-label">每日操作</span>
        <div class="d7-today-clock" id="mmTodayDate">—</div>
        <div class="d7-today-tz" id="mmTodayClock">美东时间（ET）</div>
      </div>
      <div class="d7-today-body">
        <div class="d7-today-title" id="mmTodayTitle">正在读取月度动量状态…</div>
        <div class="d7-today-detail" id="mmTodayDetail"></div>
      </div>
    </div>
    <div class="strategy-hold" id="mmStrategyHold"><strong>按策略应持有</strong><span>等待账户数据</span></div>
    <div class="d7-toolbar">
      <div class="d7-legend"><b>独立策略：</b><span><span class="swatch sw-sim"></span>40% VOO + 60% 月度动量 Top5（前8留仓）· 每日硬止损 &amp; EMA20 &amp; QQQ&gt;SMA200 风控</span></div>
      <nav class="d7-nav" aria-label="月度动量核卫页面分区">
        <a href="#mm-overview">双模拟盘对比</a>
        <a href="#mm-positions">当前持仓风控</a>
        <a href="#mm-candidates">月度动量池</a>
        <a href="#mm-replay">10年回测基准</a>
        <a id="mmManualLink" href="#mm-manual">手动交易账本</a>
      </nav>
    </div>

    <div class="panel d7-panel-sim" id="mm-overview">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px">
        <strong>一、双模拟盘并行对比<span class="tag-sim">独立账本</span></strong>
        <span class="muted" id="mmStatusMeta">正在加载…</span>
        <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">
          <button type="button" class="primary" id="mmRunBtn" onclick="runMonthlyMom()">立即同步 &amp; 推送检查</button>
          <button type="button" class="btn-light" onclick="resetMonthlyMom()">重置模拟盘</button>
        </div>
      </div>
      <form class="calc-bar" id="mmConfigForm" onsubmit="saveMonthlyMomConfig(event)">
        <label>初始本金($) <input name="capital_usd" type="number" min="1000" max="10000000" step="100" value="10000"></label>
        <label>VOO 核心比例(%) <input name="core_pct" type="number" min="0" max="90" step="5" value="40"></label>
        <label>卫星槽位 <input name="satellite_slots" type="number" min="1" max="10" step="1" value="5"></label>
        <label style="display:flex;align-items:center;gap:4px"><input name="use_sma200_gate" type="checkbox" checked> QQQ&gt;SMA200 门控</label>
        <button type="submit" class="btn-light">保存配置</button>
        <span class="muted" id="mmConfigMsg">默认 40% VOO / 60% 卫星（10 年 Calmar 最优比 0.83）</span>
      </form>
      <div class="section-pad">
        <div class="table-wrap"><table>
          <thead><tr><th>模拟模型</th><th>账户净值</th><th>累计收益 / 年化</th><th>最大回撤</th><th>已平仓胜率</th><th>累计手续费</th><th>可用现金</th><th>下次开盘预览</th></tr></thead>
          <tbody id="mmCompareBody"></tbody>
        </table></div>
      </div>
    </div>

    <div class="panel d7-panel-sim" id="mm-positions">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px">
        <strong>二、当前持仓与每日风控监控<span class="tag-sim">每日收盘核验</span></strong>
        <span class="muted" id="mmPosMeta">—</span>
      </div>
      <div class="table-wrap"><table>
        <thead><tr><th>标的</th><th>角色</th><th>股数</th><th>成本价</th><th>最新价</th><th>实际权重 / 目标权重</th><th>20D 波动率</th><th>2×ATR 硬止损</th><th>距 EMA20</th><th>浮动盈亏</th></tr></thead>
        <tbody id="mmPosBody"></tbody>
      </table></div>
      <div class="sub-header"><strong>最近模拟成交与通知日志</strong><span class="muted">仅在月度调仓 / 止损破位 / QQQ 门控切换时发 iMessage</span></div>
      <div class="section-pad" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:14px;">
        <div class="table-wrap"><table>
          <thead><tr><th>成交日</th><th>标的</th><th>方向</th><th>价格</th><th>数量</th><th>费用</th><th>原因</th></tr></thead>
          <tbody id="mmFillsBody"></tbody>
        </table></div>
        <div class="table-wrap"><table>
          <thead><tr><th>时间</th><th>执行日</th><th>类型</th><th>状态</th><th>摘要</th></tr></thead>
          <tbody id="mmNoticesBody"></tbody>
        </table></div>
      </div>
    </div>

    <div class="panel" id="mm-candidates">
      <div class="sub-header"><strong>三、最新月度动量池（Top 15 透视）</strong><span class="muted" id="mmCandMeta">0.5×60D + 0.5×20D · #1–#5 入选 · #6–#8 留仓缓冲</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>排名 / 区域</th><th>标的</th><th>最新价</th><th>动量得分</th><th>20D / 60D</th><th>RSI14</th><th>20D 波动率</th><th>硬止损 (2×ATR)</th><th>等权目标</th><th>波动率倒数目标</th><th>状态</th></tr></thead>
        <tbody id="mmCandBody"></tbody>
      </table></div>
    </div>

    <div class="panel" id="mm-replay">
      <div class="sub-header"><strong>四、10 年离线对照回测与核卫比例扫描（2016-12 ~ 2026-11）</strong><span class="muted">严格零未来函数 · 含滑点与手续费</span></div>
      <div class="section-pad" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:14px;">
        <div class="table-wrap"><table>
          <thead><tr><th>核/卫比例</th><th>等权 CAGR (回撤)</th><th>等权 Calmar</th><th>等权 样本外24-26</th><th>倒数 CAGR (回撤)</th><th>倒数 2025 收益</th></tr></thead>
          <tbody id="mmSweepBody"></tbody>
        </table></div>
        <div class="table-wrap"><table>
          <thead><tr><th>策略对照</th><th>10Y 总收益</th><th>CAGR</th><th>最大回撤</th><th>夏普 / Calmar</th><th>2019 / 2025</th></tr></thead>
          <tbody id="mmBenchBody"></tbody>
        </table></div>
      </div>
    </div>

    <div class="panel d7-panel-manual" id="mm-manual">
      <div class="sub-header"><strong>五、手动实盘账本<span class="tag-manual">独立手工录入</span></strong><span class="muted">支持 VOO / SHY 及 180 只股票池标的 · 自动算实时浮盈与已实现盈亏</span></div>
      <div class="section-pad">
        <p id="mmManualPositions"></p>
        <div class="kpi-grid">
          <div class="kpi k-float"><div class="label">当前持仓浮动盈亏</div><div class="val" id="mmManualUnrealized">—</div><div class="sub" id="mmManualQuotes"></div></div>
          <div class="kpi k-profit"><div class="label">盈利合计</div><div class="val" id="mmManualProfit">—</div></div>
          <div class="kpi k-loss"><div class="label">亏损合计</div><div class="val" id="mmManualLoss">—</div></div>
          <div class="kpi k-realized"><div class="label">已实现净盈亏</div><div class="val" id="mmManualPnl">—</div></div>
          <div class="kpi k-winrate"><div class="label">卖出胜率</div><div class="val" id="mmManualWinRate">—</div></div>
        </div>
      </div>
      <datalist id="mmSymbolList"></datalist>
      <form id="mmManualTradeForm" onsubmit="saveMmManualTrade(event)">
        <fieldset id="mmManualTradeFields" class="calc-bar" style="border:0;margin:0;min-width:0" disabled>
          <label>成交时间（本地）<input name="traded_at" type="datetime-local" style="width:auto" required></label>
          <label>标的 <input name="ticker" list="mmSymbolList" placeholder="如 NVDA / VOO" style="width:110px;text-transform:uppercase" required></label>
          <label>方向 <select name="side"><option value="buy">买入</option><option value="sell">卖出</option></select></label>
          <label>成交价（美元）<input name="price" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <label>数量（股）<input name="quantity" type="number" min="0.00000001" max="1000000000" step="0.00000001" required></label>
          <button type="submit" class="primary" id="mmManualTradeSubmit">记录成交</button>
          <button type="button" class="btn-light hidden" id="mmManualTradeCancel" onclick="cancelMmManualTradeEdit()">取消编辑</button>
        </fieldset>
        <p id="mmManualTradeStatus" class="section-pad" role="status">正在读取手动交易…</p>
      </form>
      <form id="mmManualForm" class="hidden" onsubmit="saveMmManualHoldings(event)">
        <fieldset id="mmManualFields" class="section-pad" style="border:0;margin:0;min-width:0" disabled>
          <div class="calc-bar" style="padding:0 0 8px 0">
            <label>期初持仓标的 <input name="initTicker" list="mmSymbolList" placeholder="如 VOO" style="width:110px;text-transform:uppercase"></label>
            <label>每股成本($) <input name="initCost" type="number" min="0.00000001" step="any"></label>
            <label>数量(股) <input name="initQty" type="number" min="0.00000001" step="any"></label>
            <button type="button" class="btn-light" onclick="addMmInitHolding()">添加/更新期初行</button>
            <button type="submit" class="primary">保存期初持仓</button>
          </div>
          <div class="table-wrap"><table>
            <thead><tr><th>标的</th><th>每股成本($)</th><th>数量(股)</th><th>操作</th></tr></thead>
            <tbody id="mmInitHoldingsBody"></tbody>
          </table></div>
          <p class="muted">录入第一笔成交后锁定期初持仓。</p>
        </fieldset>
        <p id="mmManualStatus" class="section-pad" role="status"></p>
      </form>
      <div class="sub-header"><strong>手动成交历史</strong><span class="muted">本地时间 · 美元 · 可编辑或删除后自动重算</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>成交时间</th><th>标的</th><th>方向</th><th>成交价</th><th>数量</th><th>已实现盈亏</th><th>操作</th></tr></thead>
        <tbody id="mmManualHistory"></tbody>
      </table></div>
    </div>
  </section>

  <section id="tab-donchian" aria-label="{{strategy:donchian}}">
    <div class="strategy-guide" id="rule-donchian">
      <h2>策略说明 · {{strategy:donchian}}</h2>
      <p><a href="#pure-manual">录入纯海龟实盘成交</a> · <a href="#analysis-donchian">查看 AI 解读</a></p>
      <p>默认 5 个个股槽位，每只股票占 1 槽。净值 1 万美元时，每个新仓目标约 2,000 美元。合格股票少时可以空槽，SHY 单独列示。</p>
      <p>默认在 QQQ 收盘高于 200 日均线时选股。个股收盘突破此前 20 日高点、量比至少 1.2，且收盘价高于 20 日指数均线、20 日指数均线高于 200 日均线时，按 60 日与 20 日涨幅的综合排名，在下一交易日开盘补空位。</p>
      <p>个股持续持有至触发 10 日低点、20 日指数均线、2 倍 ATR 止损或大盘门控退出。闲置资金可停泊在短期美债 ETF SHY。</p>
    </div>
    <!-- TURTLE_PURE -->
    <!-- TURTLE_PURE_MANUAL -->
    <div class="panel"><div class="sub-header"><strong>纯海龟推送记录</strong></div>
        <div class="table-wrap"><table>
          <thead><tr><th>时间</th><th>执行日</th><th>类型</th><th>状态</th><th>摘要</th></tr></thead>
          <tbody id="donNoticesBody"></tbody>
        </table></div>
    </div>
  </section>
  <section id="tab-donchian_core40" class="hidden" aria-label="{{strategy:donchian_core40}}">
    <div class="strategy-guide" id="rule-donchian_core40">
      <h2>策略说明 · {{strategy:donchian_core40}}</h2>
      <p>默认 40% 配置标普 500 ETF VOO，首次建仓及季度再平衡时调整底仓。其余 60% 用于海龟选股，默认分 5 槽。净值 1 万美元时，每个个股新仓目标约 1,200 美元。VOO 和 SHY 单独列示。</p>
      <p>默认在 QQQ 收盘高于 200 日均线时选股。个股收盘突破此前 20 日高点、量比至少 1.2，且收盘价高于 20 日指数均线、20 日指数均线高于 200 日均线时，按 60 日与 20 日涨幅的综合排名，在下一交易日开盘补空位。</p>
      <p>个股持续持有至触发 10 日低点、20 日指数均线、2 倍 ATR 止损或大盘门控退出。闲置资金可停泊在短期美债 ETF SHY。</p>
    </div>
    <!-- TURTLE_CORE -->
  </section>

  <!-- CANDIDATE_TABS -->
  <!-- RESEARCH_TABS -->
  <!-- STOCK_RESEARCH_TAB -->
  <section id="tab-dual" class="hidden" aria-label="{{strategy:dual}}">
    <div class="strategy-hold" id="dualStrategyHold"><strong>按策略应持有</strong><span>按各自子账户核对</span></div>
    <div class="strategy-guide">
      <h2>策略说明 · {{strategy:dual}}</h2>
      <p>本页合计「{{strategy:a3_2x}}」和「{{strategy:monthly_mom}}」已有账户的净值、收益和持仓。两个账户各自执行买卖，月度动量内部按 40% VOO 核心、60% 动量卫星配置。</p>
      <p>用 50% / 50% 作为两个子账户的权重参考。页面在偏离超过 10 个百分点时提示，可在年初复核再平衡。</p>
    </div>
    <div class="panel">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <strong>一、50% Double 7 A3 (2x L2) + 50% 月度动量 40/60 · 组合实时视图</strong>
        <span class="muted" id="dualMeta">正在读取…</span>
      </div>
      <div class="section-pad">
        <div class="kpi-grid" id="dualKpis"></div>
        <div class="table-wrap"><table>
          <thead><tr><th>子账户</th><th>净值</th><th>本金</th><th>盈亏 / 收益率</th><th>当前持仓</th></tr></thead>
          <tbody id="dualSleeves"></tbody>
        </table></div>
        <p class="muted" id="dualRebal"></p>
      </div>
    </div>
    <div class="panel">
      <div class="sub-header"><strong>二、10 年实证对比（2016-12 ~ 2026-11）</strong><span class="muted">组合 vs 单跑 A3 2x vs 月度动量 vs 基准</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>方案</th><th>10Y 期末($10K)</th><th>CAGR</th><th>最大回撤</th><th>夏普 / Calmar</th><th>前5年</th><th>后5年</th><th>2020 疫情</th><th>2022 熊市</th></tr></thead>
        <tbody id="dualHistBody"></tbody>
      </table></div>
    </div>
    <div class="panel">
      <div class="sub-header"><strong>三、未来 5 年推演对比（5,000 路径）</strong><span class="muted">情景 B 基准中性 / 情景 D 首年硬熊</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>方案</th><th>B · P10 年化</th><th>B · P50 年化</th><th>B · P50 回撤</th><th>B · P90 回撤</th><th>B · 亏损概率</th><th>D · P50 年化</th><th>D · P90 回撤</th></tr></thead>
        <tbody id="dualFcBody"></tbody>
      </table></div>
    </div>
  </section>

  <section id="tab-forecast5y" class="hidden" aria-label="独立 AI · 四种宏观情景推演报告">
    <div class="strategy-guide"><h2>「独立 AI」指哪份研究？</h2>
      <p>这是与「Codex 历史年度推演」分开保存的四情景研究。切换情景可查看同一策略在不同假设下的五年收益与回撤区间。页面读取已发布的研究快照，无需配置 AI 连接。快照未标注具体生成模型。</p>
    </div>
    <div class="panel">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <strong>一、独立 AI · 10 年实证评级与 2027–2031 宏观情景推演（19 条净值曲线 · 5,000 路径 Bootstrap）</strong>
        <span class="muted" id="fcMetaText">正在读取推演报告…</span>
      </div>
      <div class="section-pad">
        <div class="fc-grid" id="fcTierGrid"></div>
        <div class="fc-grid" id="fcUpgradeGrid"></div>
      </div>
    </div>

    <div class="panel">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <strong>二、未来 5 年四宏观情景交互对照（每条曲线起步 $10,000 · 1,260 交易日）</strong>
        <div style="display:flex;gap:6px;flex-wrap:wrap;" id="fcRegimeBar">
          <button type="button" class="tab-btn active" style="padding:4px 10px;font-size:12px;" data-rc="B_baseline" onclick="setForecastRegime('B_baseline')">情景 B · 基准中性</button>
          <button type="button" class="tab-btn" style="padding:4px 10px;font-size:12px;" data-rc="A_optimistic" onclick="setForecastRegime('A_optimistic')">情景 A · 乐观延续</button>
          <button type="button" class="tab-btn" style="padding:4px 10px;font-size:12px;" data-rc="C_stagflation" onclick="setForecastRegime('C_stagflation')">情景 C · 滞胀逆风</button>
          <button type="button" class="tab-btn" style="padding:4px 10px;font-size:12px;" data-rc="D_bear_y1" onclick="setForecastRegime('D_bear_y1')">情景 D · 首年硬熊压力</button>
        </div>
      </div>
      <div class="guard-banner" id="fcRegimeDesc">情景说明加载中…</div>
      <div class="table-wrap"><table>
        <thead>
          <tr>
            <th>评级 / 策略名称</th><th>类别</th><th>P10 年化 (悲观)</th><th>中位 P50 年化</th><th>中位 $10K 终值</th>
            <th>P90 年化 (乐观)</th><th>P50 最大回撤</th><th>P90 极值回撤</th><th>5年亏损概率</th><th>跑赢 VOO 概率</th>
          </tr>
        </thead>
        <tbody id="fcForecastBody"></tbody>
      </table></div>
    </div>

    <div class="panel">
      <div class="sub-header">
        <strong>三、10 年历史锚定与「前5年 (17–21) vs 后5年 (22–26)」衰减诊断</strong>
        <span class="muted">零未来函数 · 5bps 单边滑点 + SHY 闲置泊车</span>
      </div>
      <div class="table-wrap"><table>
        <thead>
          <tr>
            <th>评级 / 策略名称</th><th>10Y 期末</th><th>10Y CAGR</th><th>最大回撤</th><th>夏普(2%) / Calmar</th>
            <th>均值权益暴露</th><th>前5年 (17–21)</th><th>后5年 (22–26)</th><th>2022 熊市</th><th>2025 Q1 冲击</th><th>交易笔数 / 胜率</th>
          </tr>
        </thead>
        <tbody id="fcHistoryBody"></tbody>
      </table></div>
    </div>

    <div class="panel">
      <div class="sub-header">
        <strong>四、候选组合与风险验证</strong>
        <span class="muted">独立 AI · 四种宏观情景｜每行各用一份本金，月度动量采用 v1.10 核卫 40/60。</span>
      </div>
      <div class="table-wrap"><table>
        <thead>
          <tr>
            <th>候选与验证状态</th><th>组合权重</th><th>基准五年年化 P50</th><th>首年硬熊最大回撤 P90</th><th>基准最大回撤 P50</th><th>基准期末 P50（初始 $10,000）</th><th>首年硬熊五年年化 P50</th><th>五年期末亏损路径占比<br>基准 / 首年硬熊</th><th>验证依据</th>
          </tr>
        </thead>
        <tbody id="fcAllocBody"></tbody>
      </table></div>
      <p class="section-pad muted">基准为情景 B，首年硬熊为情景 D。年化和期末亏损均按完整五年统计。回撤从期间净值高点计算，P90 表示较重跌幅，实际跌幅可能更深。每笔交易的胜率需查成交记录。</p>
      <p class="section-pad muted" id="fcObservation"></p>
      <div class="calc-bar"><strong>查看组合实际持仓与宏观验证</strong>
        <button class="btn-light" onclick="switchTab('balanced')">{{strategy:balanced}}</button>
        <button class="btn-light" onclick="switchTab('leveraged')">{{strategy:leveraged}}</button>
        <button class="btn-light" onclick="switchTab('triple')">{{strategy:triple}}</button></div>
    </div>
  </section>

  <section id="tab-portfolio" class="hidden" aria-label="{{strategy:portfolio}}">
    <div class="strategy-guide" id="rule-portfolio">
      <h2 id="pfStrategyTitle">{{weekly:top5}}</h2>
      <p id="pfAccountRule">原版每周轮换前 5。</p>
      <p>收盘后冻结排名和计划，下一交易日取得开盘价后模拟成交。观察版仅放宽周度留仓排名，原版与观察版独立记账。盘中触及硬止损在完整日线到达后核验。手动执行表按录入的实际持仓计算。</p>
      <ul>
        <li><b>60% 核心底仓（$6,000）</b>｜长期持有标普 500 ETF（VOO），赚取美股长期复利，每季度或半年再平衡一次。</li>
        <li><b>40% 动量卫星（$4,000）</b>｜等权拆分为 5 个槽位（每槽 $800），每周五收盘后从 180 只全行业池买入 RS-Momentum 得分前 5 名。</li>
        <li><b>QQQ &gt; SMA200 避险门控</b>｜当 QQQ 收盘低于 200 日均线时，动量卫星自动关闭并全额停泊 1-3 年美债 ETF（SHY）或美元货币基金吃息避险。</li>
        <li><b>止损与换仓</b>｜卫星持仓跌破硬止损或收盘跌破 EMA20 时及时离场，资金暂泊 SHY 并在下周调仓日补位。</li>
      </ul>
    </div>
    <div class="d7-today" id="pfTodayBar" role="status" aria-live="polite">
      <div class="d7-today-date">
        <span class="daily-label">每日操作</span>
        <div class="d7-today-clock" id="pfTodayDate">—</div>
        <div class="d7-today-tz" id="pfTodayClock">美东时间（ET）</div>
      </div>
      <div class="d7-today-body">
        <div class="d7-today-title" id="pfTodayTitle">正在读取今日操作…</div>
        <div class="d7-today-detail" id="pfTodayDetail"></div>
      </div>
    </div>
    <div class="strategy-hold" id="pfStrategyHold"><strong>按策略应持有</strong><span>等待账户数据</span></div>
    <div class="panel d7-panel-sim" id="pf-paper">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <strong>一、模拟盘 · 收盘计划与次日成交<span class="tag-sim">系统模拟</span></strong>
        <span class="muted" id="pfPaperAsOf">正在读取模拟账户…</span>
        <label id="pfHistoryChoice" hidden>历史账户 <select id="pfBook" onchange="renderPortfolio()">
          <option value="top5">当前原版</option>
          <option value="legacy" hidden>旧版 · 历史记录</option></select></label>
        <button type="button" class="btn-light" onclick="resetPaperPortfolio()">重置两个模拟账户</button>
      </div>
      <div class="section-pad" style="padding-bottom:4px;">
        <div class="kpi-grid">
          <div class="kpi k-equity"><div class="label">模拟账户净值</div><div class="val" id="pfPaperEquity">—</div><div class="sub" id="pfPaperPnl">—</div></div>
          <div class="kpi k-held"><div class="label">可用现金</div><div class="val" id="pfPaperCash">—</div><div class="sub" id="pfPaperCashSub">余款可买入 SHY</div></div>
          <div class="kpi k-next"><div class="label">最近信号日</div><div class="val" id="pfPaperDay">—</div><div class="sub" id="pfPaperStatus">—</div></div>
          <div class="kpi k-push"><div class="label">起步本金</div><div class="val" id="pfPaperCapital">—</div><div class="sub" id="pfPaperStarted">—</div></div>
        </div>
      </div>
      <div class="section-pad muted" id="pfPaperPerformance"></div>
      <div class="section-pad" id="pfPendingPlan" aria-live="polite"></div>
      <div class="sub-header"><strong>模拟持仓</strong><span class="muted" id="pfPaperPosHint">按账户实际模拟股数与最近估值</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>代码 / 名称</th><th>股数</th><th>平均成本</th><th>最新价</th><th>市值</th><th>浮动盈亏</th></tr></thead>
        <tbody id="pfPaperPosBody"></tbody>
      </table></div>
      <div class="sub-header"><strong>模拟成交记录</strong><span class="muted">最近 30 笔 · 美元</span></div>
      <div class="table-wrap"><table>
        <thead><tr><th>信号日 / 成交日</th><th>操作</th><th>代码</th><th>股数</th><th>成交价</th><th>金额 / 费用</th><th>依据</th></tr></thead>
        <tbody id="pfPaperTradeBody"></tbody>
      </table></div>
    </div>

    <div class="panel">
      <div class="sub-header"><strong>策略验证 · $10,000 同口径回测</strong>
        <label>区间 <select id="pfStudyPeriod" onchange="renderPortfolioStudy(DATA.portfolio.buffer_replay)"></select></label></div>
      <div class="section-pad muted">原版每周轮换前 5。观察版允许已有持仓保留到第 8 名，空位只从前 5 补入。两个账户共用止损、QQQ 门控、分红和成交费用。预留验证期从 2024 年开始。</div>
      <div class="table-wrap"><table><thead><tr><th>账户</th><th>净收益</th><th>年化</th><th>最大回撤</th><th>成交笔数</th><th>换手倍数</th><th>费用</th><th>卫星平仓胜率</th></tr></thead>
      <tbody id="pfStudyBody"></tbody></table></div>
    </div>
    <div class="panel d7-panel-manual" id="pf-manual">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <strong>二、手动执行 · 实盘参数与调仓指令<span class="tag-manual">手工录入</span></strong>
        <span class="muted">实盘表按手填本金和持仓预估；模拟盘按账户净值周度轮换，核心仓按季再平衡。</span>
      </div>
      <div class="gate-bar gate-caution" id="pfGateBar">
        <span id="pfGateText">正在读取 QQQ 200 日均线门控状态…</span>
        <span id="pfAsOf" class="muted">--</span>
      </div>
      <div class="calc-bar" style="gap:12px;">
        <strong>组合参数：</strong>
        <label>总本金 ($) <input type="number" id="pfCapital" value="10000" step="1000" min="100" /></label>
        <label>核心 VOO (%) <input type="number" id="pfCorePct" value="60" step="5" min="0" max="100" style="width:72px;" oninput="syncPfSplit()" /></label>
        <label>动量卫星 (%) <input type="number" id="pfSatPct" value="40" step="5" min="0" max="100" style="width:72px;" readonly /></label>
        <label>卫星槽位数 <input type="number" id="pfSlots" value="5" step="1" min="1" max="10" style="width:62px;" /></label>
        <label style="cursor:pointer;"><input type="checkbox" id="pfUseGate" checked style="width:auto;" /> 启用 QQQ&gt;SMA200 避险门控</label>
        <label style="cursor:pointer;"><input type="checkbox" id="pfFrac" checked style="width:auto;" /> 支持零股/碎股</label>
        <button type="button" class="primary" id="btnSavePfCfg" onclick="savePortfolioConfig()">保存配置</button>
      </div>
      <div class="section-pad">
        <div class="kpi-grid" style="margin-bottom:0;">
          <div class="kpi"><div class="label">实盘配置总本金</div><div class="val" id="pfKpiCap">$10,000</div><div class="sub" id="pfKpiSplit">60% 核心 + 40% 卫星</div></div>
          <div class="kpi"><div class="label">核心底仓 · VOO（先锋标普500ETF）</div><div class="val" id="pfKpiCore">$6,000</div><div class="sub" id="pfKpiCoreSub">--</div></div>
          <div class="kpi"><div class="label">动量卫星预算 · RS-Momentum</div><div class="val" id="pfKpiSat">$4,000</div><div class="sub" id="pfKpiSatSub">最多 5 槽 · 每槽 $800</div></div>
          <div class="kpi"><div class="label">当前卫星状态</div><div class="val" id="pfKpiState">--</div><div class="sub" id="pfKpiStateSub">--</div></div>
        </div>
      </div>
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <span>目标配置与本周调仓指令</span>
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;">
          <input type="text" id="pfAddSym" placeholder="补充已持仓代码如 NVDA" style="padding:5px 8px;border:1px solid var(--border);border-radius:6px;font-size:12px;width:150px;" />
          <input type="number" id="pfAddQty" placeholder="股数" step="0.01" min="0" style="padding:5px 8px;border:1px solid var(--border);border-radius:6px;font-size:12px;width:76px;" />
          <button type="button" class="btn-light" onclick="addManualHolding()">加入核对</button>
          <button type="button" class="emerald" id="btnSavePfHoldings" onclick="savePortfolioHoldings()">保存实盘持仓</button>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>仓位角色</th><th>代码 / 名称</th><th>目标权重</th><th>目标金额</th><th>最新参考价</th>
              <th>目标股数</th><th>当前实盘持仓（可填）</th><th>调仓指令</th><th>硬止损 / EMA20</th><th>执行与风控规则</th>
            </tr>
          </thead>
          <tbody id="pfAllocBody"></tbody>
        </table>
      </div>
    </div>

    <div class="panel">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <span>三、RS-Momentum Top 5 动量候选池（门控开启后按单槽预算买入预览）</span>
        <span class="muted" id="pfCandHint">按 60D/20D 动量综合得分排序 · 跌破止损或收盘破 EMA20 离场</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>顺位 / 得分</th><th>代码 / 名称</th><th>收盘 / 涨跌</th><th>60D / 20D 涨幅</th>
              <th>EMA20 离场线</th><th>硬止损（幅度）</th><th>单槽预算</th><th>预计可买股数 / 资金</th>
            </tr>
          </thead>
          <tbody id="pfCandBody"></tbody>
        </table>
      </div>
    </div>

    <div class="panel">
      <div class="sub-header" style="flex-wrap:wrap;gap:8px;">
        <span>四、5 年历史回测基准速览（60% VOO + 40% RS-Momentum 对比 VOO 分红再投资）</span>
        <span class="muted" id="pfBtPeriod">--</span>
      </div>
      <div class="section-pad">
        <div class="hint-box" id="pfBtSummary" style="margin-bottom:12px;">--</div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr><th>年份</th><th>60/40 核心+卫星收益 (%)</th><th>VOO 基准收益 (%)</th><th>相对 VOO 超额（百分点）</th></tr>
            </thead>
            <tbody id="pfBtYearlyBody"></tbody>
          </table>
        </div>
        <p class="muted" style="font-size:12px;margin:10px 0 0;">提示：默认组合复算覆盖 158 只候选中的 157 只有行情标的，策略单边滑点 0.05%，基准按 VOO 分红再投资，存在一定幸存者偏差，且未扣除美股短期资本利得税；实盘请严格执行每周复核与 QQQ 200 日均线避险纪律。</p>
      </div>
    </div>
  </section>

  <section id="tab-backtest" class="panel hidden">
    <div class="section-pad">
      <h3>十年策略对比</h3>
      <p id="comparisonPeriod" class="muted"></p>
      <div class="table-wrap"><table>
        <thead><tr><th>账户</th><th>期末资产</th><th>累计收益</th><th>账户年化</th><th>定投入金年化</th><th>最大回撤</th>
          <th>信号仓胜率</th><th>跑赢 VOO 年数</th><th>跑赢 QQQ 年数</th></tr></thead>
        <tbody id="comparisonBody"></tbody>
      </table></div>
      <p class="muted">胜率按信号仓自然平仓计算。ETF 基准分红再投资。月定投将 $20,000 分为 120 期，每月首个交易日开盘买约 $166.67，待投资现金计零利息。账户年化和回撤含待投资现金，定投入金年化（XIRR）按每笔买入日至期末计算。历史选股采用当前名单，可能高估收益。日内账户每个交易日最多两笔。</p>
      <h3>生效参数与样本内外回测</h3>
      <div class="cfg-grid">
        <div class="cfg-box">
          <h3>盘中日内生效配置（risk_config）</h3>
          <pre id="cfgIntra">{}</pre>
        </div>
        <div class="cfg-box">
          <h3>日 K 波段生效配置（swing_config）</h3>
          <pre id="cfgSwing">{}</pre>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>策略 / 形态</th><th>样本内(70%)笔数</th><th>样本内胜率</th><th>样本内总R</th><th>样本内均R</th>
              <th>样本外(30%)笔数</th><th>样本外胜率</th><th>样本外总R</th><th>样本外均R</th>
            </tr>
          </thead>
          <tbody id="btBody"></tbody>
        </table>
      </div>
    </div>
  </section>

  <section id="tab-close-summary" class="hidden" aria-label="每日收盘总结">
    <div class="strategy-guide"><h2>每日收盘总结</h2>
      <p>按美东交易日查看当日触发的信号、模拟成交、iMessage 投递和异常。收盘 20 分钟后生成，后台每 5 分钟补记最近的执行和投递结果。</p>
    </div>
    <div class="panel">
      <div class="calc-bar">
        <label>美东交易日 <input type="date" id="closeSummaryDay" onchange="loadCloseSummary(this.value)"></label>
        <button type="button" class="btn-light" onclick="loadCloseSummary()">刷新总结</button>
        <label>补算交易日（美东） <input type="date" id="closeSummaryBackfillDay"></label>
        <button type="button" class="primary" id="closeSummaryBackfill" onclick="backfillCloseSummary()">生成／补算</button>
        <span id="closeSummaryStatus" role="status"></span>
      </div>
      <div class="section-pad" id="closeSummaryContent"></div>
    </div>
  </section>
  <section id="tab-settings" class="hidden" aria-label="配置与日志">
    <div class="tab-group settings-sections" role="group" aria-label="配置分类">
      <button type="button" class="tab-btn" id="settingsOpsButton" aria-controls="settingsOps" onclick="switchTab('settings', true, '')">通知配置与运行日志</button>
      <button type="button" class="tab-btn" id="settingsAIButton" aria-controls="ai-connections" onclick="switchTab('settings', true, '#ai-connections')">AI 连接</button>
    </div>
    <div id="ai-connections" hidden>
    <div class="panel"><div class="sub-header"><strong>模型连接</strong></div>
      <form id="aiForm" class="section-pad" method="post" onsubmit="event.preventDefault(); aiAction('save')">
        <fieldset id="aiControls" disabled>
        <label>维护连接 <select id="aiProfile" onchange="showAIProfile()"></select></label>
        <label>供应商 <select id="aiProvider" onchange="showAIProvider()"></select></label>
        <label id="aiNameLabel">连接名称 <input id="aiName" maxlength="80" placeholder="留空使用模型 ID"></label>
        <label>模型 ID <input id="aiModel" required maxlength="160" placeholder="服务商账户中的模型 ID"></label>
        <label>API Key <input type="password" id="aiKey" autocomplete="new-password" placeholder="留空沿用现有密钥"></label>
        <label id="aiBaseLabel" hidden>百炼官方端点 <input id="aiBase" type="url" placeholder="留空使用北京端点"></label>
        <label id="aiWorkspaceLabel" hidden>Claude 工作区 ID <input id="aiWorkspace"></label>
        <p id="aiKeyState" class="muted"></p><p id="aiEndpoint" class="muted"></p><p class="muted">测试使用当前表单。API Key 留空时沿用该连接的密钥，或使用该供应商的环境变量。测试通过后点「保存连接」。</p><button type="submit" class="primary">保存连接</button>
        <button type="button" onclick="aiAction('test')">测试连接</button>
        <button type="button" onclick="aiAction('test-report')">测试报告引用</button>
        <button id="aiDelete" type="button" onclick="aiAction('reset')">删除连接</button></fieldset></form>
    </div>
    <div class="panel"><div class="sub-header"><strong>策略解读与 A3 自动复盘设置</strong></div>
      <div class="section-pad"><label>分析模型 <select id="weeklyProvider"></select></label>
        <label><input type="checkbox" id="weeklyAuto">交易周结束后自动生成周报</label>
        <label><input type="checkbox" id="candidateAuto">组合开盘前 AI 防守对照与结算后日、周、月 AI 复盘</label>
        <label><input type="checkbox" id="tradeAuto">A3 退出后自动逐笔复盘</label>
        <button id="aiPrefSave" disabled onclick="aiAction('preference')">保存分析设置</button>
        <p class="muted">测试及生成报告将调用所选供应商。周报发送模拟账户净值与入选记录，保存在本机，可在 A3 页签查看。</p></div>
    </div><p id="aiStatus" role="status"></p>
    </div>
    <div id="settingsOps">
    <div class="panel">
      <div class="sub-header">
        <span>一、iMessage 通知与系统默认参数配置</span>
        <div style="display:flex;gap:8px;flex-wrap:wrap;">
          <button class="primary" id="btnSaveCfg" onclick="saveAppConfig()">保存配置</button>
          <button class="emerald" id="btnTestImsg" onclick="testImessage()">发送测试 iMessage</button>
        </div>
      </div>
      <div class="section-pad">
        <div class="hint-box">
          容器部署提示：当前看板运行在 OrbStack Linux 容器内，无法直接调用 macOS Messages。请在下方填写宿主机 Mac 转发地址（例如 <code>http://host.docker.internal:9911/imessage</code>），保存后点击「发送测试 iMessage」验证连通性。
        </div>
        <div class="form-grid">
          <div class="field field-check">
            <input type="checkbox" id="cfgImsgEnabled" />
            <label for="cfgImsgEnabled">启用 iMessage 推送通知</label>
          </div>
          <div class="field">
            <label for="cfgImsgTarget">接收人（手机号或 Apple ID）</label>
            <input type="text" id="cfgImsgTarget" placeholder="例如 +81xxxxxxxxxx 或 recipient@example.com" />
          </div>
          <div class="field">
            <label for="cfgTailscale">Tailscale 看板地址（附在每条 iMessage 末尾）</label>
            <input type="url" id="cfgTailscale" aria-describedby="cfgTailscaleHint" placeholder="粘贴手机可打开的看板网址" />
            <small id="cfgTailscaleHint">通过 Tailscale 域名或 IP 打开本页时会预填当前地址，保存后生效。</small>
          </div>
          <div class="field">
            <label for="cfgImsgWebhook">宿主机 iMessage Webhook URL</label>
            <input type="text" id="cfgImsgWebhook" placeholder="http://host.docker.internal:9911/imessage" />
          </div>
          <div class="field">
            <label for="cfgImsgToken">Webhook Bearer Token（可选，已脱敏）</label>
            <input type="password" id="cfgImsgToken" placeholder="留空或输入新 Token" />
          </div>
          <div class="field">
            <label for="cfgDefAcc">默认账户本金 ($)</label>
            <input type="number" id="cfgDefAcc" value="100000" step="10000" min="1000" />
          </div>
          <div class="field">
            <label for="cfgDefRisk">默认单笔风险 (%)</label>
            <input type="number" id="cfgDefRisk" value="1.0" step="0.25" min="0.1" max="5" />
          </div>
          <div class="field">
            <label for="cfgScanInt">盘中纳指 100 扫描间隔（分钟）</label>
            <input type="number" id="cfgScanInt" value="15" step="5" min="5" max="60" />
          </div>
          <div class="field">
            <label for="cfgTestMsg">测试消息内容（可选）</label>
            <input type="text" id="cfgTestMsg" placeholder="留空则发送默认测试文案" />
          </div>
        </div>
        <p class="muted">标记为「已淘汰」的策略自动静默，信号仍可在对应策略页查看。</p>
        <div id="imsgTestResult" class="test-res"></div>
      </div>
    </div>

    <div class="panel">
      <div class="sub-header">
        <span>二、推送投递历史</span>
        <div style="display:flex;gap:8px;flex-wrap:wrap;">
          <button class="btn-light" onclick="loadLogPage('pushes')">刷新日志</button>
          <label aria-label="推送投递历史清空范围">
            <select id="pushesClearScope" onchange="updateClearScope('pushes')">
              <option value="older" selected>几天前</option>
              <option value="all">全部</option>
            </select>
          </label>
          <label id="pushesClearDaysField">
            <input id="pushesClearDays" type="number" min="1" step="1" value="1"
                   aria-label="推送投递历史保留天数" style="width:5em" /> 天前
          </label>
          <button class="btn-danger-light" onclick="clearLogs('pushes')">清空历史</button>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>时间</th><th>渠道</th><th>接收目标</th><th>状态</th><th>耗时</th><th>消息内容</th><th>回执详情</th>
            </tr>
          </thead>
          <tbody id="pushLogsBody"><tr><td colspan="7" class="muted">加载中...</td></tr></tbody>
        </table>
      </div>
      <nav class="log-pager" aria-label="推送投递历史分页">
        <span class="muted" id="pushesPageInfo" aria-live="polite">每页 10 条</span>
        <button class="btn-light" id="pushesFirst" onclick="loadLogPage('pushes', 1)" disabled>首页</button>
        <button class="btn-light" id="pushesPrev" onclick="loadLogPage('pushes', logPages.pushes.page - 1)" disabled>上一页</button>
        <button class="btn-light" id="pushesNext" onclick="loadLogPage('pushes', logPages.pushes.page + 1)" disabled>下一页</button>
      </nav>
    </div>

    <div class="panel" id="job-logs">
      <div class="sub-header">
        <span>三、任务调度运行日志</span>
        <div style="display:flex;gap:8px;flex-wrap:wrap;">
          <button class="btn-light" onclick="loadLogPage('jobs')">刷新日志</button>
          <label aria-label="任务调度运行日志清空范围">
            <select id="jobsClearScope" onchange="updateClearScope('jobs')">
              <option value="older" selected>几天前</option>
              <option value="all">全部</option>
            </select>
          </label>
          <label id="jobsClearDaysField">
            <input id="jobsClearDays" type="number" min="1" step="1" value="1"
                   aria-label="任务调度运行日志保留天数" style="width:5em" /> 天前
          </label>
          <button class="btn-danger-light" onclick="clearLogs('jobs')">清空日志</button>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>开始时间</th><th>结束时间</th><th>任务类型</th><th>触发来源</th><th>状态</th><th>耗时</th><th>执行摘要</th>
            </tr>
          </thead>
          <tbody id="jobLogsBody"><tr><td colspan="7" class="muted">加载中...</td></tr></tbody>
        </table>
      </div>
      <nav class="log-pager" aria-label="任务调度运行日志分页">
        <span class="muted" id="jobsPageInfo" aria-live="polite">每页 10 条</span>
        <button class="btn-light" id="jobsFirst" onclick="loadLogPage('jobs', 1)" disabled>首页</button>
        <button class="btn-light" id="jobsPrev" onclick="loadLogPage('jobs', logPages.jobs.page - 1)" disabled>上一页</button>
        <button class="btn-light" id="jobsNext" onclick="loadLogPage('jobs', logPages.jobs.page + 1)" disabled>下一页</button>
      </nav>
    </div>
    <div class="panel" id="don-admin">
      <div class="sub-header"><strong>海龟模拟盘共用设置</strong>
        <button class="primary" id="donRunBtn" onclick="runDonchian()">同步两账户并检查纯海龟推送</button>
        <button class="btn-light" onclick="resetDonchian()">重置两个模拟账户</button>
      </div>
      <form class="calc-bar" id="donConfigForm" onsubmit="saveDonchianConfig(event)">
        <label>初始本金($) <input name="capital_usd" type="number" min="1000" max="10000000" step="100" value="10000"></label>
        <label>核卫版 VOO 核心(%) <input name="core_pct" type="number" min="0" max="90" step="5" value="40"></label>
        <label>海龟突破槽位 <input name="satellite_slots" type="number" min="1" max="10" step="1" value="5"></label>
        <label style="display:flex;align-items:center;gap:4px"><input name="use_sma200_gate" type="checkbox" checked> QQQ&gt;SMA200 门控</label>
        <button type="submit" class="btn-light">保存配置</button>
        <span class="muted" id="donConfigMsg">本金、槽位及门控用于两个模拟账户。VOO 比例仅用于核心版。</span>
      </form>
    </div>
    <!-- TURTLE_LEGACY_MANUAL -->
    </div>
  </section>
</main>

<div class="toast" id="toast"></div>

<script>
let DATA = null;
let CURRENT_TAB = document.querySelector('.tab-btn.active[data-tab]').dataset.tab;
let STRAT_FILTER = 'ALL';
let SCALE_INITIALIZED = false;

function setStratFilter(sf) {
  STRAT_FILTER = sf;
  document.querySelectorAll('#stratFilterBar button').forEach(b => b.classList.toggle('active', b.dataset.sf === sf));
  renderAll();
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function showToast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.style.display = 'block';
  setTimeout(() => { el.style.display = 'none'; }, 3200);
}

function refreshCurrentView() {
  if (candidateTabs.names.includes(CURRENT_TAB)) candidateTabs.refresh(CURRENT_TAB);
  else if (CURRENT_TAB === 'settings') showSettingsView(true);
  else if (CURRENT_TAB === 'close-summary') loadCloseSummary();
  else if (CURRENT_TAB === 'comparisons' || CURRENT_TAB === 'outlook') showResearchView(CURRENT_TAB);
  else if (CURRENT_TAB === 'a3') { loadA3(); loadWeeklyReports(); }
  else if (CURRENT_TAB === 'a3_2x') loadA32x();
  else if (isMonthlyMomTab(CURRENT_TAB)) loadMonthlyMom();
  else if (isDonchianTab(CURRENT_TAB)) loadDonchian();
  else if (CURRENT_TAB === 'forecast5y') loadForecast5y();
  else if (CURRENT_TAB === 'dual') loadDual();
  else if (CURRENT_TAB === 'double7') loadDouble7();
  else loadDashboard();
}

function showResearchView(tab) {
  researchTabs.show(tab, location.hash, hash => switchTab(tab, true, hash));
}

function showSettingsView(refresh = false) {
  const ai = location.hash === '#ai-connections';
  const aiPanel = document.getElementById('ai-connections');
  for (const [id, active] of [['settingsAIButton', ai], ['settingsOpsButton', !ai]]) {
    const button = document.getElementById(id);
    button.classList.toggle('active', active);
    button.setAttribute('aria-pressed', String(active));
  }
  aiPanel.hidden = !ai;
  document.getElementById('settingsOps').hidden = ai;
  if (ai) {
    if (refresh || !aiProfiles.length) openAIConnections(refresh ? aiEl('aiProfile').value : undefined);
  } else {
    loadSettings();
    loadDonchian();
  }
}

function switchTab(tab, updateHistory = true, hash = null) {
  if (updateHistory && (tab !== CURRENT_TAB || (hash !== null && hash !== location.hash))) {
    const url = new URL(location.href);
    url.searchParams.set('tab', tab);
    url.hash = hash || '';
    history.pushState(null, '', url);
  }
  CURRENT_TAB = tab;
  if (analysisPages[tab]) readAnalysis(tab);
  if (tab === 'a3') readAnalysis('trade');
  document.querySelectorAll('.tab-btn[data-tab]').forEach(b => b.classList.toggle('active', b.dataset.tab === tab));
  const section = {portfolio_buffer:'portfolio', monthly_mom_invvol:'monthly_mom'}[tab] || tab;
  document.querySelectorAll('main > section[id^="tab-"]').forEach(panel => {
    panel.classList.toggle('hidden', panel.id !== 'tab-' + section);
  });
  const fw = document.getElementById('filterWrap');
  fw.style.display = (tab === 'intraday' || tab === 'swing') ? 'flex' : 'none';
  document.getElementById('filterText').textContent =
    tab === 'intraday' ? '仅看有效 A/B 级机会' : '仅看活跃买入信号';
  if (candidateTabs.names.includes(tab)) {
    candidateTabs.refresh(tab);
  } else if (tab === 'comparisons' || tab === 'outlook') {
    showResearchView(tab);
  } else if (tab === 'close-summary') {
    loadCloseSummary();
  } else if (tab === 'settings') {
    showSettingsView();
    if (location.hash === '#job-logs') document.getElementById('job-logs').scrollIntoView();
  } else if (tab === 'double7') {
    loadDouble7();
  } else if (tab === 'a3') {
    loadA3();
    loadWeeklyReports();
  } else if (tab === 'a3_2x') {
    loadA32x();
  } else if (isMonthlyMomTab(tab)) {
    loadMonthlyMom();
  } else if (isDonchianTab(tab)) {
    loadDonchian();
  } else if (tab === 'forecast5y') {
    loadForecast5y();
  } else if (tab === 'dual') {
    loadDual();
  } else {
    renderAll();
  }
}

function fmtR(v) {
  const n = Number(v || 0);
  const cls = n > 0 ? 'pos' : (n < 0 ? 'neg' : 'muted');
  return `<span class="${cls}">${n >= 0 ? '+' : ''}${n.toFixed(2)}R</span>`;
}

function fmtAvgR(v) {
  const n = Number(v || 0);
  const cls = n > 0 ? 'pos' : (n < 0 ? 'neg' : 'muted');
  return `<span class="${cls}">${n >= 0 ? '+' : ''}${n.toFixed(3)}R</span>`;
}

function fmtShares(v) {
  const n = Number(v);
  if (!Number.isFinite(n) || n <= 0) return '<span class="muted">待更新</span>';
  if (n >= 1e9) return (n / 1e9).toFixed(2) + 'B';
  if (n >= 1e6) return (n / 1e6).toFixed(2) + 'M';
  if (n >= 1e3) return (n / 1e3).toFixed(1) + 'K';
  return String(Math.round(n));
}

function fmtUsd(v) {
  const n = Number(v);
  if (!Number.isFinite(n) || n <= 0) return '<span class="muted">待更新</span>';
  if (n >= 1e9) return '$' + (n / 1e9).toFixed(2) + 'B';
  if (n >= 1e6) return '$' + (n / 1e6).toFixed(1) + 'M';
  if (n >= 1e3) return '$' + (n / 1e3).toFixed(0) + 'K';
  return '$' + n.toFixed(0);
}

function fmtVolRatio(v) {
  const n = Number(v);
  if (!Number.isFinite(n) || n <= 0) return '<span class="muted">--</span>';
  const cls = n >= 1.2 ? 'pos' : (n < 0.7 ? 'muted' : '');
  return `<span class="${cls}">${n.toFixed(2)}x</span>`;
}

const signalClock = new Intl.DateTimeFormat('zh-CN', {
  year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
});
const signalTriggers = {manual: '手动', schedule: '自动 · 定时', startup: '自动 · 启动', import: '手动导入'};

function formatSignalTime(value) {
  if (!value) return '—';
  // Legacy exports stored a wall-clock time without an offset.
  if (!/(Z|[+-]\d{2}:\d{2})$/i.test(value)) return String(value).replace('T', ' ');
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '—' : signalClock.format(date);
}

function signalCells(sources) {
  const cell = getter => sources.map(row =>
    esc((sources.length > 1 ? row.strategy + ' · ' : '') + getter(row))
  ).join('<br>') || '—';
  return `<td>${cell(row => formatSignalTime(row.selected_at || row.updated_at))}</td>
    <td>${cell(row => signalTriggers[row.trigger_source] || '未记录')}</td>`;
}

function fmtTicker(sym, nameZh, large = false) {
  const zh = nameZh || (DATA && DATA.ticker_names && DATA.ticker_names[sym]) || '';
  const sz = large ? 'font-size:15px;' : '';
  return `<strong style="${sz}">${esc(sym)}</strong>` + (zh ? `<div class="muted" style="font-size:11px;line-height:1.25;">${esc(zh)}</div>` : '');
}

function fmtClosePct(kl) {
  if (!kl || kl.close == null) return '<span class="muted">--</span>';
  const p = Number(kl.change_pct || 0);
  const cls = p > 0 ? 'pos' : (p < 0 ? 'neg' : 'muted');
  const pctStr = kl.change_pct != null ? ` <span class="${cls}">(${p >= 0 ? '+' : ''}${p.toFixed(2)}%)</span>` : '';
  return `<strong>${Number(kl.close).toFixed(2)}</strong>${pctStr}`;
}

function renderTodayBar() {
  const bar = document.getElementById('todayBar');
  const text = document.getElementById('todayText');
  const chips = document.getElementById('todayChips');
  const info = (DATA && DATA.today) || {};
  const intra = ((DATA.intraday && DATA.intraday.signals) || []).filter(r => r.action_today);
  const swing = ((DATA.swing && DATA.swing.signals) || []).filter(r => r.action_today);
  const ndx = ((DATA.ndx100 && DATA.ndx100.picks) || []).filter(p => p.action_today);
  const core = ((DATA.buy_picks && DATA.buy_picks.picks) || []).filter(p => p.action_today);
  const items = [];
  if (intra.length) items.push({label: '日内 ' + intra.length + ' 只', tab: 'intraday'});
  if (swing.length) items.push({label: '波段 ' + swing.length + ' 只', tab: 'swing'});
  if (ndx.length) items.push({label: '纳指选股 ' + ndx.length + ' 只', tab: 'picks'});
  if (core.length) items.push({label: '核心 12 买点 ' + core.length + ' 只', tab: 'picks'});
  if (!items.length) { bar.classList.add('hidden'); return; }
  bar.classList.remove('hidden');
  text.textContent = (info.date || '') + ' 美东 · ' +
    '以下观察信号符合当日筛选条件';
  chips.replaceChildren();
  for (const item of items) {
    const chip = document.createElement('button');
    chip.type = 'button';
    chip.className = 'today-chip';
    chip.textContent = item.label;
    chip.onclick = () => switchTab(item.tab);
    chips.append(chip);
  }
}

function renderWorkspaceOverview(overview, running) {
  const set = (id, text) => { document.getElementById(id).textContent = text; };
  const jobName = key => ({daily:'日线与选股更新', ndx100:'纳指扫描', backtest:'策略回测',
    a3:'Double 7 A3', a3_2x:'Double 7 A3 · 2×', double7:'Double 7 换仓'}[key] || key);
  set('overviewSession', overview ? overview.date + ' · ' + overview.session : '概览读取失败');
  set('overviewWindow', overview ? '计划执行日 ' + overview.due + ' ｜ ' + openingTimes(overview.opening) : '请刷新工作台');
  const todayOpen = overview?.due === overview?.date &&
    ['盘前', '常规交易中'].includes(overview?.session);
  const rotation = DATA?.today?.double7;
  const alerts = {};
  if (todayOpen && rotation?.due === overview.date) {
    alerts.double7 = [rotation.sell !== 'CASH' && '预计卖出 ' + rotation.sell,
      rotation.buy !== 'CASH' && '预计买入 ' + rotation.buy].filter(Boolean).join('，');
  }
  for (const key of ['leveraged', 'donchian']) {
    const book = overview?.[key];
    const planned = book?.phase === 'planned' || book?.phase === 'pending';
    const fills = book?.fills?.filter(f => f.side === 'buy' || f.side === 'sell');
    let title = '等待本交易日计划', detail = '';
    if (!overview || book?.unavailable) title = '账本暂不可读';
    else if (planned) {
      title = book.preview ? '已保存开盘计划' : !fills ? '等待计划明细' : fills.length ? '预计开盘调仓' : '维持仓位';
      detail = book.preview || '';
      if (Date.parse(overview.checked) >= overview.opening * 1000) title = '等待开盘行情与模拟核算';
    } else if (book?.phase) {
      title = book.phase === 'closed' ? '已收盘结算' : '已核算开盘';
    }
    if (fills?.length) detail = fills.map(f =>
      (planned ? '预计' : '已模拟') + (f.side === 'buy' ? '买入 ' : '卖出 ') + f.ticker + ' ' + f.qty + ' 股').join('，');
    else if (!planned && book?.phase) detail = fills ? '本交易日暂无模拟买卖' : '等待成交明细';
    if (todayOpen && planned && (fills?.length || /预计买入|预计卖出/.test(book.preview || ''))) {
      alerts[key] = detail;
    }
    if (planned && book.note && book.note !== '等待下一交易日开盘') detail = [detail, book.note].filter(Boolean).join(' · ');
    set(key + 'OverviewTitle', title);
    set(key + 'OverviewPlan', [overview?.due, book?.rebuilt ? '历史补算' : book?.after_open ? '开盘后留存' : '', detail].filter(Boolean).join(' · '));
    const nav = book?.nav;
    set(key + 'OverviewNav', nav ? nav.day + ' 收盘净值 ' +
      (nav.equity / 100).toLocaleString('en-US', {style:'currency', currency:'USD'}) : '暂无已结算净值');
  }
  document.getElementById('tradeAlert').hidden = !Object.values(alerts).some(Boolean);
  const timing = todayOpen && overview.session === '盘前'
    ? openingTimes(overview.opening) : '已开盘 · 请在策略页核对最新模拟成交状态';
  const alertTime = document.getElementById('tradeAlertTime');
  const message = todayOpen ? overview.date + ' 美东 · ' + timing : '';
  if (alertTime.textContent !== message) alertTime.textContent = message;
  for (const row of document.querySelectorAll('[data-trade-alert]')) {
    const detail = alerts[row.dataset.tradeAlert] || '';
    row.hidden = !detail;
    const caption = row.querySelector('span');
    if (caption.textContent !== detail) caption.textContent = detail;
  }

  const job = overview?.last_job;
  const result = {ok:'成功', warn:'需核查', error:'失败', failed:'失败'}[job?.status] || job?.status;
  set('kpiSched', !overview ? '状态未知' : running ? jobName(running) + '执行中' :
    job?.unavailable ? '日志暂不可读' : result ? '最近任务' + result : '暂无运行记录');
  const stamp = job?.finished_at ? new Date(job.finished_at).toLocaleString('zh-CN', {timeZone:'America/New_York', hour12:false}) : '';
  set('kpiSchedSub', stamp ? [jobName(job.job_type), result, stamp + ' 美东'].join(' · ') : '');
  document.getElementById('kpiSched').classList.toggle('attention', !!result && job.status !== 'ok');
}

function renderShortResistance(intraday, paper) {
  const gate = intraday?.short_resistance_gate || {};
  const live = gate.data_status === 'live';
  const active = live && gate.active === true;
  const value = (n, suffix = '') => Number.isFinite(n) ? n.toFixed(2) + suffix : '—';
  const signed = (n, suffix = '') => Number.isFinite(n) && n > 0 ? '+' + value(n, suffix) : value(n, suffix);
  const put = (id, message) => { document.getElementById(id).textContent = message; };
  const flag = (ok, n) => n == null ? '<span class="badge b-c">缺数据</span>'
    : ok ? '<span class="badge b-a">达标</span>' : '<span class="badge b-c">未达标</span>';
  const candidates = (intraday?.signals || []).filter(row => row.setup_type === '阻力受阻空');
  const current = candidates.filter(row => row.plan_date === gate.candidate_day);
  const checked = new Date(gate.checked_at || '');
  const checkedET = Number.isFinite(checked.getTime())
    ? checked.toLocaleString('zh-CN', {timeZone:'America/New_York', hour12:false}) + ' ET' : '—';
  document.getElementById('shortGateBanner').classList.toggle('action', !live);
  document.getElementById('shortGateState').className = 'd7-today-title ' + (active ? 'badge b-neg' : !live ? 'badge b-warn' : '');
  put('shortGateState', active ? `弱势门控已激活 · B 级按 ≤0.25x 仓位人工确认做空 · ${gate.force_close_window_et || '收盘前 5–10 分钟'} ET 强平`
    : live ? 'C 级观察 · 不开空' : '门控快照待刷新 · 仅展示最近收盘参考 · 禁止 B 级开空');
  put('shortGateDay', '计划日 ' + (gate.candidate_day || '—') + ' ET');
  put('shortGateQuotes', [
    gate.reason, !live && gate.as_of ? '参考收盘 ' + gate.as_of : '',
    '候选 ' + current.length + ' · 已入区 ' + current.filter(row => row.in_zone).length,
    '最近检查 ' + checkedET
  ].filter(Boolean).join(' · '));

  const trend = gate.checks?.trend_weak || {};
  const macro = gate.checks?.macro_stress || {};
  document.getElementById('shortTrend').innerHTML = `<p>QQQ 参考价 ${value(gate.qqq_close)}</p>
    <p>EMA50 ${value(gate.ema50)} · ${signed(trend.qqq_vs_ema50_pct, '%')} ${flag(trend.qqq_vs_ema50_pct < 0, trend.qqq_vs_ema50_pct)}</p>
    <p>SMA200 ${value(gate.sma200)} · ${signed(trend.qqq_vs_sma200_pct, '%')} ${flag(trend.qqq_vs_sma200_pct < 0, trend.qqq_vs_sma200_pct)}</p>`;
  document.getElementById('shortMacro').innerHTML = `<p>VIX ${value(gate.vix)} · 阈值 ≥ ${value(gate.vix_min)}
    · 差 ${signed(macro.vix_gap)} ${flag(macro.vix_ok, macro.vix_gap)}</p>
    <p>US10Y ${value(gate.us10y_pct, '%')} · 阈值 ≥ ${value(gate.yield_min, '%')}
    · 差 ${signed(macro.yield_gap, ' 个百分点')} ${flag(macro.yield_ok, macro.yield_gap)}</p>`;
  put('shortConfig', gate.checks?.config_enabled ? '配置已启用' : '配置未启用或形态已禁用');

  const etfList = (options, leverage) => options.filter(etf => etf.leverage === leverage)
    .map((etf, index) => `<div>${fmtTicker(etf.ticker, etf.name_zh)}
      <span class="badge ${etf.proxy ? 'b-warn' : 'b-a'}">${leverage}x${etf.proxy ? ' 大盘代理' : ''}</span>
      ${index ? '<span class="badge b-c">备选</span>' : ''}</div>`).join('');

  document.getElementById('shortResistanceBody').innerHTML = current.map(row => {
    const allowed = active && row.grade === 'B' && row.bias === '空';
    const proximity = row.in_zone ? '<span class="badge b-warn">已入区</span>'
      : Number.isFinite(row.dist_to_entry_pct) && Math.abs(row.dist_to_entry_pct) <= 1
        ? '<span class="badge b-warn">接近触发</span>' : '';
    const size = row.sizing;
    const options = row.inverse_etf_options || (row.inverse_etf ? [row.inverse_etf] : []);
    const invCell = etfList(options, -1) + etfList(options, -2) || '<span class="muted">—</span>';
    const amounts = [-1, -2].filter(leverage => options.some(etf => etf.leverage === leverage))
      .map(leverage => {
        const cap = size?.inverse_etf_cash_cap_usd?.[leverage] ?? (leverage === -1 ? size?.notional_usd : null);
        return Number.isFinite(cap) ? `买 ${leverage}x $${value(cap)}` : '';
      }).filter(Boolean).join(' · 或');
    return `<tr><td>${fmtTicker(row.ticker, row.name_zh)}</td><td>${invCell}</td><td>${esc(row.plan_date)}</td>
      <td>${allowed ? '<span class="badge b-neg">B / 可买反向ETF</span>' : '<span class="badge b-c">C / 观察（不开仓）</span>'}</td>
      <td>${value(row.current_price)} / ${signed(row.dist_to_entry_pct, '%')} ${proximity}</td>
      <td>${esc(row.entry_zone)}</td><td>${value(row.stop_loss)}</td>
      <td>${value(row.target_1)} / ${value(row.target_2)}</td>
      <td>${value(row.rr_ratio, 'R')}</td>
      <td>${size ? `${allowed ? '' : '仅参考 · '}正股等值 ${size.suggested_shares} 股
        ${amounts ? `<div>${amounts}</div>` : ''}<div>止损预算 $${value(size.max_loss_usd)}</div>` : '—'}</td>
      <td class="wrap">核对盘口放量滞涨或长上影。 ${esc(row.trigger_rule)}</td></tr>`;
  }).join('') || '<tr><td colspan="11" class="muted">今日核心 12 标的中无阻力受阻空候选形态</td></tr>';
  document.getElementById('shortInverseMapBody').innerHTML = (gate.inverse_etf_map || []).map(item => {
    const options = item.inverse_etf_options || [item];
    const note = item.proxy ? '-1x 为纳指100大盘代理，-2x 跟踪对应正股。' : item.note;
    return `<tr><td>${fmtTicker(item.underlying, item.underlying_name_zh)}</td>
      <td>${etfList(options, -1) || '—'}</td><td>${etfList(options, -2) || '—'}</td>
      <td>${esc(note)}</td></tr>`;
  }).join('');
  const history = candidates.filter(row => row.plan_date && row.plan_date < gate.candidate_day);
  const lastDay = history.map(row => row.plan_date).sort().at(-1);
  document.getElementById('shortHistory').hidden = !lastDay;
  document.getElementById('shortHistoryBody').innerHTML = history.filter(row => row.plan_date === lastDay)
    .map(row => `<tr><td>${fmtTicker(row.ticker, row.name_zh)}</td><td>${esc(row.plan_date)}</td>
      <td>${esc(row.entry_zone)}</td><td>C / 历史观察</td></tr>`).join('');

  const summary = paper?.summary || {};
  const trades = paper?.recent_trades || [];
  put('shortPaperSummary', `已结算 ${summary.settled ?? 0} 条（成交 ${paper?.filled_count ?? 0} 笔） · 待结算 ${summary.pending ?? 0} 条 · 胜率 ${value(summary.win_rate_pct ?? 0, '%')} · 总净 R ${signed(summary.total_r ?? 0)} · 第 ${summary.current_round ?? 1} 轮（T${summary.live_target ?? 1}）`);
  document.getElementById('shortPaperEmpty').hidden = !!paper?.filled_count;
  document.getElementById('shortPaperTable').hidden = !trades.length;
  const labels = {pending:'已冻结 · 待结算', filled:'已成交', no_trigger:'未触发', missing:'行情缺失'};
  document.getElementById('shortPaperBody').innerHTML = trades.map(trade => `<tr>
    <td>${esc(trade.day)}</td><td>${fmtTicker(trade.ticker)}</td><td>${esc(trade.grade)}</td>
    <td>${esc(trade.entry_zone || '—')}</td><td>${esc(labels[trade.result] || trade.result)}
    ${esc(trade.exit_reason || '')}</td><td>${signed(trade.pnl_r)}</td></tr>`).join('');
}

function renderAll() {
  if (!DATA) return;
  const wl = DATA.watchlist || {};
  const st = DATA.status || {};
  const klMap = DATA.kline_levels || {};
  const bp = DATA.buy_picks || { count: 0, picks: [], filtered_out: [] };
  const ndx = DATA.ndx100 || {};
  const qqq = ndx.qqq || {};
  const disabled = new Set((wl.risk_config && wl.risk_config.disabled_setups) || []);
  const risk = wl.risk_config || {};
  const swingConfig = wl.swing_config || {};
  document.getElementById('rule-intraday-config').textContent =
    '当前量比门槛 ' + (risk.vol_breakout_ratio ?? 1.3) + ' 倍。' +
    (disabled.size ? '已禁用：' + Array.from(disabled).join('、') + '。' : '');
  document.getElementById('rule-swing-config').textContent =
    '当前 RSI14 过热上限 ' + (swingConfig.rsi_overbought ?? 75) +
    '，距 EMA20 上限 ' + (swingConfig.pullback_max_dist_ema20_pct ?? 3.5) + '%。' +
    (swingConfig.disabled_setups?.length ? '已禁用：' + swingConfig.disabled_setups.join('、') + '。' : '');
  const onlyActive = document.getElementById('onlyActive').checked;
  renderTodayBar();
  renderShortResistance(DATA.intraday, DATA.short_resistance_paper);

  if (!SCALE_INITIALIZED && qqq.suggested_scale != null) {
    document.getElementById('macroScale').value = qqq.suggested_scale;
    SCALE_INITIALIZED = true;
  }

  // Header & KPIs
  const ver = wl.strategy_version || st.strategy_version || 'v1.2';
  const dashVer = st.dashboard_version || '—';
  document.getElementById('verPill').textContent = dashVer;
  document.getElementById('kpiVer').textContent = ver;
  document.getElementById('coreVerKpi').textContent = ver;
  document.getElementById('coreVerSub').textContent = ver;
  document.getElementById('kpiDisabled').textContent =
    disabled.size ? '已禁用: ' + Array.from(disabled).join(' / ') : '全部形态开启';

  const jobPill = document.getElementById('jobPill');
  const running = st.running_job;
  jobPill.textContent = !DATA.overview ? '概览读取失败' : running ? ('执行中 · ' + running) : '工作台在线';
  jobPill.className = 'pill ' + (running ? 'pill-run' : 'pill-ok');
  document.getElementById('btnNdx').disabled = !!running;
  document.getElementById('btnDaily').disabled = !!running;
  document.getElementById('btnBacktest').disabled = !!running;

  const cnts = ndx.counts || {};
  document.getElementById('kpiNdx').textContent = `${cnts.total_unique || (ndx.picks || []).length} 只（共振 ${cnts.resonance || 0}）`;
  const gateNote = qqq.close != null && qqq.sma200 != null && Number(qqq.close) <= Number(qqq.sma200)
    ? 'QQQ 未高于 200 日均线，合并池暂停入选。' : '';
  document.getElementById('kpiNdxSub').textContent = gateNote + `单规则命中：动量 ${cnts.rs_momentum || 0} · 海龟 ${cnts.donchian_20 || 0} ｜ 观察：回踩 ${cnts.pullback || 0} · 反转 ${cnts.bottom_reversal || 0}`;

  const pickNames = (bp.picks || []).map(p => p.ticker).join('、') || '暂无';
  document.getElementById('kpiPicks').textContent = `${bp.count || 0} 只`;
  document.getElementById('kpiPicksSub').textContent = pickNames;

  renderWorkspaceOverview(DATA.overview, running);

  // QQQ Market Gate Bar
  const gBar = document.getElementById('qqqGateBar');
  const gCode = qqq.market_gate || 'CAUTION';
  gBar.className = 'gate-bar ' + (gCode === 'OPEN' ? 'gate-open' : (gCode === 'RED_HALT' ? 'gate-halt' : 'gate-caution'));
  document.getElementById('qqqGateText').textContent = qqq.close
    ? `QQQ ${qqq.close} (${qqq.change_pct >= 0 ? '+' : ''}${qqq.change_pct}%) ｜ EMA20=${qqq.ema20} · EMA50=${qqq.ema50 || '--'} ｜ ${qqq.market_gate_label}`
    : '尚未运行纳指 100 扫描，点击右上角「扫描纳指 100」立即生成';
  document.getElementById('ndxMetaText').textContent = ndx.as_of_date
    ? `行情日: ${ndx.as_of_date} · 已扫 ${ndx.scanned_count || 0} 只成分股`
    : '--';

  // Position Sizing Budget
  const accSize = Math.max(0, Number(document.getElementById('accSize').value) || 100000);
  const riskPct = Math.max(0.05, Number(document.getElementById('riskPct').value) || 1.0);
  const macroScale = Math.max(0.1, Math.min(1.0, Number(document.getElementById('macroScale').value) || 1.0));
  const riskBudget = accSize * (riskPct / 100.0) * macroScale;
  document.getElementById('riskBudgetText').textContent = `单笔最大止损预算: $${Math.round(riskBudget).toLocaleString()}`;

  // 全行业主力双因子共振选股池 v2（Pullback / Bottom-Reversal 从 by_strategy 仅作观察参考）
  const rawNdx = (STRAT_FILTER === 'NDX-Pullback' || STRAT_FILTER === 'Bottom-Reversal')
    ? ((ndx.by_strategy && ndx.by_strategy[STRAT_FILTER]) || [])
    : (ndx.picks || []);
  const filteredNdx = rawNdx.filter(p => {
    const ms = p.matched_strategies || [p.strategy_id];
    if (STRAT_FILTER === 'ALL' || STRAT_FILTER === 'NDX-Pullback' || STRAT_FILTER === 'Bottom-Reversal') return true;
    if (STRAT_FILTER === 'RES') return (p.resonance_count || 1) >= 2;
    return ms.includes(STRAT_FILTER);
  });
  const ndxSet = new Set(DATA.ndx100_tickers || []);
  const isNdx100 = p => (p.is_ndx100 !== undefined ? !!p.is_ndx100 : ndxSet.has(p.ticker));
  const ndx100List = filteredNdx.filter(isNdx100);
  const extList = filteredNdx.filter(p => !isNdx100(p));

  function renderPickRows(list, emptyMsg) {
    return list.map((p, idx) => {
      const pCls = (p.resonance_count || 1) >= 2 ? 'b-s' : (p.strategy_id === 'RS-Momentum' ? 'b-a' : (p.strategy_id === 'Bottom-Reversal' ? 'b-rev' : (p.strategy_id === 'Donchian-20' ? 'b-b' : 'b-warn')));
      const stratTags = (p.matched_strategies || [p.strategy_id]).map(s => `<span class="badge b-c" style="margin-right:4px;">${esc(s)}</span>`).join('');
      const shares = p.risk_per_share > 0 ? Math.max(0, Math.floor(riskBudget / p.risk_per_share)) : 0;
      const notional = shares * (p.entry_mid || 0);
      const sizeHtml = shares > 0
        ? `<strong>${shares} 股</strong> <span class="muted">($${Math.round(notional).toLocaleString()})</span>`
        : '<span class="muted">--</span>';
      const momStr = (p.chg_60d != null && p.chg_20d != null)
        ? `<span class="${p.chg_60d >= 0 ? 'pos' : 'neg'}">${p.chg_60d >= 0 ? '+' : ''}${p.chg_60d}%</span> / <span class="${p.chg_20d >= 0 ? 'pos' : 'neg'}">${p.chg_20d >= 0 ? '+' : ''}${p.chg_20d}%</span>`
        : '--';
      const scoreStr = p.score != null ? ` <span class="muted">(${Number(p.score).toFixed(1)})</span>` : '';
      const now = !!p.action_today;
      return `<tr class="${now ? 'row-now' : ''}">
        <td><strong>#${idx + 1}</strong>${scoreStr}${now ? ' <span class="badge badge-now">今日买区</span>' : ''}</td>
        <td>${fmtTicker(p.ticker, p.name_zh, true)}</td>
        ${signalCells([{selected_at: p.selected_at || ndx.generated_at, trigger_source: p.trigger_source || ndx.trigger_source}])}
        <td><span class="badge ${pCls}">${esc(p.priority_label || p.tier_label)}</span></td>
        <td>${stratTags}</td>
        <td>${fmtClosePct(p)}</td>
        <td>${momStr}</td>
        <td>${fmtShares(p.volume)} <span class="muted">/</span> ${fmtUsd(p.dollar_volume)}</td>
        <td>${fmtVolRatio(p.vol_ratio)}</td>
        <td>${esc(p.rsi_14)}</td>
        <td><strong>${esc(p.entry_zone)}</strong></td>
        <td class="neg">${esc(p.stop_loss)} <span class="muted">(-${esc(p.stop_pct)}%)</span></td>
        <td class="pos">${esc(p.target_1)} / ${esc(p.target_2)}</td>
        <td>${sizeHtml}</td>
        <td class="wrap muted">${esc(p.rule_summary)}</td>
      </tr>`;
    }).join('') || `<tr><td colspan="16" class="muted">${emptyMsg}</td></tr>`;
  }

  document.getElementById('ndx100CountBadge').textContent = `${ndx100List.length} 只`;
  document.getElementById('extCountBadge').textContent = `${extList.length} 只`;
  document.getElementById('ndx100PicksBody').innerHTML = renderPickRows(ndx100List, '当前筛选条件下暂无纳指 100 成分股入选');
  document.getElementById('extPicksBody').innerHTML = renderPickRows(extList, '当前筛选条件下暂无非纳指 100 扩展标的入选');

  // Near-miss watch table
  const nmWrap = document.getElementById('nearMissWrap');
  const nmList = ndx.near_miss || [];
  if (nmList.length) {
    nmWrap.classList.remove('hidden');
    document.getElementById('nearMissBody').innerHTML = nmList.map(nm => `<tr>
      <td>${fmtTicker(nm.ticker, nm.name_zh)}</td>
      ${signalCells([{selected_at: nm.selected_at || ndx.generated_at, trigger_source: nm.trigger_source || ndx.trigger_source}])}
      <td>${fmtClosePct(nm)}</td>
      <td class="${nm.rs_vs_qqq >= 0.3 ? 'pos' : 'muted'}">${nm.rs_vs_qqq >= 0 ? '+' : ''}${esc(nm.rs_vs_qqq)}%</td>
      <td>+${esc(nm.dist_ema20_pct)}%</td>
      <td>${fmtVolRatio(nm.vol_ratio)}</td>
      <td>${esc(nm.rsi_14)}</td>
      <td class="wrap muted">${esc(nm.missing)}</td>
    </tr>`).join('');
  } else {
    nmWrap.classList.add('hidden');
  }

  // Core-12 Buy Picks Table
  document.getElementById('picksBody').innerHTML = (bp.picks || []).map(p => {
    const pCls = p.priority === 1 ? 'b-a' : (p.priority === 2 ? 'b-b' : 'b-warn');
    const tagsHtml = (p.strategies || []).map(t => `<span class="badge b-c" style="margin-right:4px;">${esc(t)}</span>`).join('');
    const shares = p.risk_per_share > 0 ? Math.max(0, Math.floor(riskBudget / p.risk_per_share)) : 0;
    const notional = shares * (p.entry_mid || 0);
    const sizeHtml = shares > 0
      ? `<strong>${shares} 股</strong> <span class="muted">($${Math.round(notional).toLocaleString()})</span>`
      : '<span class="muted">--</span>';
    const now = !!p.action_today;
    return `<tr class="${now ? 'row-now' : ''}">
      <td>${fmtTicker(p.ticker, p.name_zh, true)}</td>
      ${signalCells(p.selection_sources || [])}
      <td><span class="badge ${pCls}">${esc(p.priority_label)}</span>${now ? ' <span class="badge badge-now">今日执行</span>' : ''}</td>
      <td>${tagsHtml}</td>
      <td>${fmtClosePct(p)}</td>
      <td>${fmtShares(p.volume)} <span class="muted">/</span> ${fmtUsd(p.dollar_volume)}</td>
      <td>${fmtVolRatio(p.vol_ratio)}</td>
      <td><strong>${esc(p.entry_zone)}</strong></td>
      <td class="neg">${esc(p.stop_loss)} <span class="muted">(-${esc(p.stop_pct)}%)</span></td>
      <td class="pos">${esc(p.target_1)} / ${esc(p.target_2)}</td>
      <td><strong>${esc(p.rr_ratio)}R</strong></td>
      <td>${sizeHtml}</td>
      <td>${esc(p.horizon)}</td>
      <td class="wrap muted">${esc(p.trigger_note)}</td>
    </tr>`;
  }).join('') || `<tr><td colspan="15" class="muted">当前无满足 ${esc(ver)} 买入条件的核心标的</td></tr>`;

  const fNote = document.getElementById('filteredNote');
  if (bp.filtered_out && bp.filtered_out.length) {
    const items = bp.filtered_out.map(x => `${x.ticker}（${x.strategy} · ${x.setup}）`).join('、');
    fNote.textContent = `已按 ${ver} 策略自动过滤的负期望形态：${items}`;
    fNote.classList.remove('hidden');
  } else {
    fNote.classList.add('hidden');
  }

  // Intraday Table
  const intra = (DATA.intraday && DATA.intraday.signals) || [];
  const intraValid = intra.filter(x => (x.grade === 'A' || x.grade === 'B') && !disabled.has(x.setup_type) && x.status !== '已禁用形态');
  const intraRows = onlyActive ? intraValid : intra;
  document.getElementById('intraBody').innerHTML = intraRows.map(r => {
    const kl = klMap[r.ticker] || {};
    const isDis = disabled.has(r.setup_type) || r.status === '已禁用形态';
    const gCls = isDis ? 'b-c' : (r.grade === 'A' ? 'b-a' : (r.grade === 'B' ? 'b-b' : 'b-c'));
    const now = !!r.action_today;
    const statusBadge = isDis ? `<span class="badge b-neg">${esc(ver)}已禁用</span>`
      : `<span class="badge ${gCls}">${esc(r.status)}</span>${now ? ' <span class="badge badge-now">今日执行</span>' : ''}`;
    return `<tr class="${now ? 'row-now' : ''}">
      <td>${fmtTicker(r.ticker, r.name_zh)}</td>
      ${signalCells([r])}
      <td>${esc(r.plan_date)}</td>
      <td><span class="badge ${gCls}">${esc(isDis ? 'C' : r.grade)}</span></td>
      <td>${esc(isDis ? '观望' : r.bias)}</td>
      <td>${esc(r.setup_type)}</td>
      <td>${fmtClosePct(kl)}</td>
      <td>${fmtShares(kl.volume)}</td>
      <td>${fmtUsd(kl.dollar_volume)}</td>
      <td>${fmtVolRatio(kl.vol_ratio)}</td>
      <td>${kl.vwap_15m != null ? Number(kl.vwap_15m).toFixed(2) : '--'}</td>
      <td>${esc(r.entry_zone)}</td>
      <td class="neg">${esc(r.stop_loss)}</td>
      <td class="pos">${esc(r.target_1)} / ${esc(r.target_2)}</td>
      <td>${esc(r.rr_ratio)}R</td>
      <td>${statusBadge}</td>
      <td class="wrap muted">${esc(r.trigger_rule)}</td>
    </tr>`;
  }).join('') || '<tr><td colspan="18" class="muted">暂无匹配的日内计划</td></tr>';

  // Swing Table
  const swing = (DATA.swing && DATA.swing.signals) || [];
  const activeActions = new Set(['突破买入', '多头回踩买入', '右侧反转试仓']);
  const swingValid = swing.filter(x => activeActions.has(x.action_signal));
  const swingRows = onlyActive ? swingValid : swing;
  document.getElementById('swingBody').innerHTML = swingRows.map(r => {
    const kl = klMap[r.ticker] || {};
    const isAct = activeActions.has(r.action_signal);
    const sigCls = isAct ? 'b-a' : 'b-c';
    const now = !!r.action_today;
    return `<tr class="${now ? 'row-now' : ''}">
      <td>${fmtTicker(r.ticker, r.name_zh)}</td>
      ${signalCells([r])}
      <td>${esc(r.date)}</td>
      <td><strong>${esc(r.close)}</strong></td>
      <td>${fmtShares(kl.volume)} <span class="muted">/</span> ${fmtUsd(kl.dollar_volume)}</td>
      <td>${fmtVolRatio(kl.vol_ratio)}</td>
      <td>${esc(r.swing_trend)}</td>
      <td><span class="badge ${sigCls}">${esc(r.action_signal)}</span>${now ? ' <span class="badge badge-now">今日执行</span>' : ''}</td>
      <td>${esc(r.buy_zone)}</td>
      <td class="neg">${esc(r.stop_loss)}</td>
      <td class="pos">${esc(r.target_1)} / ${esc(r.target_2)}</td>
      <td>${esc(r.ema20)} / ${esc(r.ema50)}</td>
      <td>${esc(r.rsi_14)}</td>
      <td>${esc(r.hold_horizon)}</td>
      <td class="wrap muted">${esc(r.trailing_exit_rule)}</td>
    </tr>`;
  }).join('') || '<tr><td colspan="16" class="muted">暂无匹配的波段信号</td></tr>';

  // Config & Backtest
  document.getElementById('cfgIntra').textContent = JSON.stringify(wl.risk_config || {}, null, 2);
  document.getElementById('cfgSwing').textContent = JSON.stringify(wl.swing_config || {}, null, 2);

  const comparison = DATA.comparison_10y;
  const body = document.getElementById('comparisonBody');
  body.replaceChildren();
  document.getElementById('comparisonPeriod').textContent = comparison?.rows?.length
    ? comparison.first + ' 至 ' + comparison.last + ' · ' + comparison.days + ' 个交易日 · 独立本金 $' +
      comparison.capital.toLocaleString('en-US') + ' · 单边滑点 ' + (comparison.slip_bps / 100).toFixed(2) + '%'
    : '十年研究快照暂不可用';
  for (const account of comparison?.rows || []) {
    const row = body.insertRow();
    const pct = value => value.toFixed(2) + '%';
    const beat = value => value == null ? '—' : value + '/' + comparison.full_years;
    const t = account.trades;
    const values = [account.label, account.end.toLocaleString('en-US', {style:'currency',currency:'USD'}),
      pct(account.return), pct(account.cagr), account.monthly_xirr == null ? '—' : pct(account.monthly_xirr), pct(account.max_dd), t?.closed ? pct(100*t.wins/t.closed) : '—',
      beat(account.beat.VOO), beat(account.beat.QQQ)];
    for (const value of values) row.insertCell().textContent = value;
  }

  const bt = DATA.backtest || {};
  const ndx3y = DATA.ndx100_3y || {};
  const rows = [];
  if (Array.isArray(ndx3y.results)) {
    for (const r of ndx3y.results) {
      const passed = (r.is.total_r > 0 && r.oos.total_r > 0);
      const retired = ['EMA-MACD-Launch', 'Connors-RSI2', 'VCP-Breakout'].includes(r.id);
      const bg = passed && !retired ? '#ecfdf5' : '#fef2f2';
      const tag = passed && !retired ? '<span class="badge b-a">3年通过</span>' : '<span class="badge b-neg">已淘汰</span>';
      rows.push(`<tr style="background:${bg};font-weight:600;">
        <td>[3年纳指100] ${esc(r.id)} ${tag}</td>
        <td>${r.is.trades}</td><td>${r.is.win_rate}%</td><td>${fmtR(r.is.total_r)}</td><td>${fmtAvgR(r.is.avg_r)}</td>
        <td>${r.oos.trades}</td><td>${r.oos.win_rate}%</td><td>${fmtR(r.oos.total_r)}</td><td>${fmtAvgR(r.oos.avg_r)}</td>
      </tr>`);
    }
  }
  function pushGroup(title, obj) {
    if (!obj || !obj.is || !obj.oos) return;
    rows.push(`<tr style="background:#f8fafc;font-weight:600;">
      <td>${esc(title)}（合计）</td>
      <td>${obj.is.trades}</td><td>${obj.is.win_rate}%</td><td>${fmtR(obj.is.total_r)}</td><td>${fmtAvgR(obj.is.avg_r)}</td>
      <td>${obj.oos.trades}</td><td>${obj.oos.win_rate}%</td><td>${fmtR(obj.oos.total_r)}</td><td>${fmtAvgR(obj.oos.avg_r)}</td>
    </tr>`);
    const keys = Array.from(new Set([...Object.keys(obj.is.by_setup || {}), ...Object.keys(obj.oos.by_setup || {})]));
    for (const k of keys) {
      const a = (obj.is.by_setup || {})[k] || {trades:0, win_rate:0, total_r:0, avg_r:0};
      const b = (obj.oos.by_setup || {})[k] || {trades:0, win_rate:0, total_r:0, avg_r:0};
      const tag = disabled.has(k) ? ' <span class="badge b-neg">已禁用</span>' : '';
      rows.push(`<tr>
        <td style="padding-left:24px;">· ${esc(k)}${tag}</td>
        <td>${a.trades}</td><td>${a.win_rate}%</td><td>${fmtR(a.total_r)}</td><td>${fmtAvgR(a.avg_r)}</td>
        <td>${b.trades}</td><td>${b.win_rate}%</td><td>${fmtR(b.total_r)}</td><td>${fmtAvgR(b.avg_r)}</td>
      </tr>`);
    }
  }
  pushGroup('核心12标的 · 盘中日内基线 v1.0', bt.intraday_v1_0);
  pushGroup('核心12标的 · 日 K 波段基线 v1.0', bt.swing_v1_0);
  if (Array.isArray(bt.swing_candidates)) {
    const v11s = bt.swing_candidates.find(c => c.name && c.name.includes('2.5%'));
    if (v11s) pushGroup('核心12标的 · 日 K 波段 v1.1（当前生效）', v11s);
  }
  document.getElementById('btBody').innerHTML = rows.join('') || '<tr><td colspan="9" class="muted">暂无回测报告</td></tr>';
  renderPortfolio();
}

let PF_FORM_SYNCED = false;
function syncPfSplit() {
  const cp = Math.max(0, Math.min(100, Number(document.getElementById('pfCorePct').value) || 0));
  document.getElementById('pfSatPct').value = (100 - cp).toFixed(0);
}

function strategyHoldingText(positions) {
  if (!positions) return '等待持仓数据';
  return positions.length ? positions.map(p => p.ticker + (p.qty ? ' ' + p.qty + ' 股' : '')).join('、') : '美元现金（无证券持仓）';
}

function setStrategyHolding(prefix, text) {
  document.querySelector('#' + prefix + 'StrategyHold span').textContent = text;
}

function rotationHolding(d) {
  const label = ticker => ticker === 'CASH' ? '美元现金' : ticker;
  if (d.account?.restoring) return '模拟账户补算中';
  const position = d.account?.held || d.held;
  const qty = d.account?.qty;
  const current = position ? '当前模拟持仓 · ' + label(position) + (position !== 'CASH' && qty ? ' ' + qty + ' 股' : '') : '等待模拟持仓';
  const pending = d.pending;
  if (!pending?.buy) return current;
  return current + '\n' + pending.due + ' 美东计划目标 · ' + label(pending.buy) +
    (pending.buy !== 'CASH' && pending.plan?.buy_qty ? '（预计 ' + pending.plan.buy_qty + ' 股）' : '');
}

function renderPortfolioToday(pf) {
  const bar = document.getElementById('pfTodayBar');
  if (!bar) return;
  const clock = etClockParts();
  document.getElementById('pfTodayDate').textContent = clock.date + ' · ' + clock.weekday;
  document.getElementById('pfTodayClock').textContent = '美东时间 ET · 现在 ' + clock.time;
  const money = value => Math.abs(Math.round(Number(value) || 0)).toLocaleString('en-US');
  const targets = (pf.allocations || []).filter(row => row.target_usd > 0);
  setStrategyHolding('pf', targets.length ? '最新配置目标 · ' + targets.map(row =>
    (row.action_type === 'park' ? 'SHY / 现金' : row.ticker) +
    (row.target_pct > 0 ? ' ' + row.target_pct + '%' : '')).join('、') : '等待配置目标');
  const acts = (pf.allocations || []).filter(a => ['buy', 'sell', 'park'].includes(a.action_type));
  const trades = acts.filter(a => a.action_type !== 'park');
  const parks = acts.filter(a => a.action_type === 'park');
  const holdingsKnown = Object.keys((pf.config || {}).holdings || {}).length > 0;
  const paper = pf.paper || {};
  const paperNote = paper.waiting
    ? '模拟盘等待建议数据'
    : (paper.last_signal_day ? '模拟盘最近计划 ' + paper.last_signal_day : '');
  const title = document.getElementById('pfTodayTitle');
  const detail = document.getElementById('pfTodayDetail');
  bar.classList.toggle('action', acts.length > 0);
  if (!acts.length) {
    title.textContent = '今日无需手动调仓 · 当前持仓已对齐目标配置';
    detail.textContent = [pf.as_of_date ? '参考 ' + pf.as_of_date + ' 收盘行情' : '', paperNote]
      .filter(Boolean).join(' · ');
    return;
  }
  if (!holdingsKnown) {
    title.textContent = '尚未录入实盘持仓 · 以下为初始建仓建议';
  } else if (trades.length) {
    title.textContent = '今日手动执行：' + trades.length + ' 笔调仓';
  } else {
    title.textContent = '今日手动执行：资金停泊';
  }
  const parts = trades.slice(0, 4).map(a => a.action_label + ' · ' + a.ticker + '（约 $' + money(a.delta_usd) + '）');
  if (trades.length > 4) parts.push('等 ' + trades.length + ' 笔');
  if (parks.length) parts.push('$' + money(parks.reduce((sum, a) => sum + Number(a.target_usd || 0), 0)) + ' 停泊 SHY / 现金');
  if (pf.as_of_date) parts.push('参考 ' + pf.as_of_date + ' 收盘');
  if (!holdingsKnown) parts.push('录入实盘持仓后自动改为差异调仓');
  if (paperNote) parts.push(paperNote);
  detail.textContent = parts.join(' · ');
}

function renderPortfolioStudy(report) {
  const choice = document.getElementById('pfStudyPeriod');
  const body = document.getElementById('pfStudyBody');
  body.replaceChildren();
  if (!report?.accounts?.top5) return;
  if (!choice.options.length) {
    const periods = {full:'全期', holdout:'预留验证期', before_holdout:'验证期之前'};
    for (const key of ['full','holdout','before_holdout',...Object.keys(report.accounts.top5).filter(k=>/^\d{4}$/.test(k)).reverse()]) {
      choice.add(new Option(periods[key] || key, key));
    }
  }
  for (const [key,label] of Object.entries({top5:'原版',buffer:'前 8 留仓',VOO:'持有 VOO',QQQ:'持有 QQQ'})) {
    const r = report.accounts[key][choice.value];
    const row = body.insertRow();
    for (const value of [label,r.return_pct+'%',/^\d{4}$/.test(choice.value) ? '—' : r.cagr_pct+'%',r.drawdown_pct+'%',r.orders,r.turnover_x+'×','$'+r.fees_usd.toFixed(2),
      r.win_pct == null ? '—' : r.win_pct+'%（'+r.closed+' 笔）']) row.insertCell().textContent = value;
  }
}

function renderPaperPortfolio(paper) {
  if (!paper) return;
  const usd = cents => cents == null ? '—' : (cents / 100).toLocaleString('en-US', {style:'currency', currency:'USD'});
  const num = value => Number(value).toLocaleString('en-US', {maximumFractionDigits: 4});
  const px = value => value == null ? '—' : '$' + Number(value).toFixed(2);
  document.getElementById('pfPaperEquity').textContent = usd(paper.equity_cents);
  const pnl = document.getElementById('pfPaperPnl');
  pnl.textContent = paper.waiting ? '等待第一份收盘建议' : '累计盈亏 ' + usd(paper.pnl_cents);
  pnl.className = 'sub ' + (paper.waiting ? '' : (paper.pnl_cents >= 0 ? 'pos' : 'neg'));
  document.getElementById('pfPaperCash').textContent = usd(paper.cash_cents);
  document.getElementById('pfPaperDay').textContent = paper.last_signal_day || '—';
  document.getElementById('pfPaperStatus').textContent = paper.status;
  document.getElementById('pfPendingPlan').textContent = paper.preview || '';
  document.getElementById('pfPaperPerformance').textContent = paper.closed == null ? '' :
    '卫星平仓胜率 ' + (paper.closed ? (100*paper.wins/paper.closed).toFixed(1)+'%（'+paper.wins+'/'+paper.closed+'）' : '等待首笔平仓') +
    ' · 收盘最大回撤 ' + (paper.drawdown_pct == null ? '等待收盘' : paper.drawdown_pct.toFixed(2)+'%');
  document.getElementById('pfPaperCashSub').textContent = paper.fees == null ? '历史账户' : '累计费用 ' + usd(paper.fees) + ' · 分红 ' + usd(paper.dividends);
  document.getElementById('pfPaperCapital').textContent = usd(paper.capital_cents);
  document.getElementById('pfPaperStarted').textContent = paper.started_on ? '起步日 ' + paper.started_on : '尚未建仓';
  document.getElementById('pfPaperAsOf').textContent = paper.waiting
    ? '等待建议数据…'
    : '起步 ' + paper.started_on + ' · 最近计划 ' + paper.last_signal_day;
  document.getElementById('pfPaperPosBody').innerHTML = (paper.positions || []).map(pos => `<tr>
      <td>${fmtTicker(pos.ticker, pos.name_zh, true)}</td>
      <td>${num(pos.qty)}</td>
      <td>${px(pos.cost_price)}</td>
      <td>${px(pos.last_price)}</td>
      <td>${usd(pos.market_cents)}</td>
      <td class="${pos.pnl_cents >= 0 ? 'pos' : 'neg'}">${usd(pos.pnl_cents)}</td>
    </tr>`).join('') || '<tr><td colspan="6" class="muted">模拟账户尚未建仓。</td></tr>';
  document.getElementById('pfPaperTradeBody').innerHTML = (paper.trades || []).map(t => `<tr>
      <td>${esc(t.signal_day || t.day)} / ${esc(t.day)}</td>
      <td><span class="badge ${t.side === 'buy' ? 'b-a' : 'b-neg'}">${t.side === 'buy' ? '买入' : '卖出'}</span></td>
      <td>${esc(t.ticker)}</td>
      <td>${num(t.qty)}</td>
      <td>${px(t.price)}</td>
      <td>${usd(t.amount_cents)} / ${usd(t.fee)}</td>
      <td class="wrap muted">${esc(t.reason)}</td>
    </tr>`).join('') || '<tr><td colspan="7" class="muted">暂无模拟成交。</td></tr>';
}

async function resetPaperPortfolio() {
  if (!window.confirm('确认清空原版和观察版的模拟持仓、计划和成交？下次扫描将从可执行的收盘计划重新开始。')) return;
  try {
    const res = await fetch('/api/portfolio/paper/reset', {method:'POST'});
    const j = await res.json();
    if (!j.ok) throw new Error(j.error || 'HTTP ' + res.status);
    DATA.portfolio = j.portfolio;
    renderPortfolio();
    showToast('两个模拟账户已重置，等待扫描');
  } catch (e) {
    showToast('重置失败: ' + e.message);
  }
}

function renderPortfolio() {
  if (!DATA || !DATA.portfolio) return;
  const pf = DATA.portfolio;
  const book = document.getElementById('pfBook');
  const buffer = CURRENT_TAB === 'portfolio_buffer';
  document.getElementById('pfStrategyTitle').textContent = buffer ? '{{weekly:buffer}}' : '{{weekly:top5}}';
  document.getElementById('pfAccountRule').textContent = buffer
    ? '已有持仓可留到第 8 名。空位从前 5 名补入。此页展示该观察账户的模拟结果。'
    : '原版每周轮换前 5。实盘手动执行与配置在此页查看。';
  document.getElementById('pf-manual').classList.toggle('hidden', buffer);
  document.getElementById('pfHistoryChoice').hidden = buffer || !pf.paper_accounts?.legacy;
  book.querySelector('[value=legacy]').hidden = !pf.paper_accounts?.legacy;
  const paper = buffer ? pf.paper_accounts?.buffer : pf.paper_accounts?.[book.value] || pf.paper;
  renderPaperPortfolio(paper || {waiting:true, status:'等待观察账户数据'});
  renderPortfolioStudy(pf.buffer_replay);
  renderPortfolioToday(pf);
  if (buffer) {
    document.getElementById('pfTodayBar').classList.remove('action');
    document.getElementById('pfTodayTitle').textContent = paper?.preview || '前 8 留仓 · 模拟计划';
    document.getElementById('pfTodayDetail').textContent = paper?.status || '等待观察账户数据';
    setStrategyHolding('pf', paper?.waiting ? '等待首次建仓计划' : '当前模拟持仓 · ' + strategyHoldingText(paper?.positions));
  }
  const cfg = pf.config || {};
  const gate = pf.qqq_gate || {};
  const bud = pf.budgets || {};
  const voo = pf.core_quote || {};
  const paperCap = (pf.paper && pf.paper.capital_cents) || 0;
  const cfgCap = Number((cfg.capital_usd || 0) * 100);
  document.getElementById('pfPaperPosHint').textContent =
    (!pf.paper || pf.paper.waiting || !paperCap || Math.abs(paperCap - cfgCap) < 100)
      ? '按账户实际模拟股数与最近估值'
      : '组合本金已调整，可点「重置模拟盘」按新本金重新建仓';

  if (!PF_FORM_SYNCED) {
    document.getElementById('pfCapital').value = cfg.capital_usd ?? 10000;
    document.getElementById('pfCorePct').value = cfg.core_pct ?? 60;
    document.getElementById('pfSatPct').value = cfg.satellite_pct ?? 40;
    document.getElementById('pfSlots').value = cfg.satellite_slots ?? 5;
    document.getElementById('pfUseGate').checked = cfg.use_sma200_gate !== false;
    document.getElementById('pfFrac').checked = cfg.allow_fractional !== false;
    PF_FORM_SYNCED = true;
  }

  const gBar = document.getElementById('pfGateBar');
  const satOn = !!gate.effective_satellite_active;
  gBar.className = 'gate-bar ' + (satOn ? 'gate-open' : 'gate-caution');
  const qTxt = gate.close != null
    ? `QQQ ${Number(gate.close).toFixed(2)} ${gate.gate_open ? '>' : '≤'} SMA200 (${gate.sma200 != null ? Number(gate.sma200).toFixed(2) : '--'})`
    : 'QQQ 行情待更新';
  const gateMsg = !cfg.use_sma200_gate
    ? `${qTxt} ｜ 已手动关闭 200 日均线门控 → 动量卫星强制开启`
    : (gate.gate_open
        ? `${qTxt} ｜ 避险门控开启 → 动量卫星可按 ${cfg.satellite_slots || 5} 槽正常配置`
        : `${qTxt} ｜ 避险门控关闭 → 卫星仓 $${Math.round(bud.satellite_usd || 0).toLocaleString()} 停泊 SHY（1-3年美债ETF）/ 现金吃息`);
  document.getElementById('pfGateText').textContent = gateMsg;
  document.getElementById('pfAsOf').textContent = pf.as_of_date ? `行情基准日: ${pf.as_of_date}` : '--';

  document.getElementById('pfKpiCap').textContent = '$' + Number(bud.capital_usd || 10000).toLocaleString();
  document.getElementById('pfKpiSplit').textContent = `${cfg.core_pct ?? 60}% 核心 + ${cfg.satellite_pct ?? 40}% 卫星（${cfg.allow_fractional ? '允许零股' : '仅整股'}）`;
  document.getElementById('pfKpiCore').textContent = '$' + Number(bud.core_usd ?? 6000).toLocaleString();
  const vooSh = voo.close ? (cfg.allow_fractional ? (bud.core_usd / voo.close).toFixed(2) : Math.floor(bud.core_usd / voo.close)) : '--';
  document.getElementById('pfKpiCoreSub').textContent = voo.close ? `VOO 参考价 $${Number(voo.close).toFixed(2)}（${voo.date || '日期待更新'}）· 约 ${vooSh} 股` : '等待 VOO 行情';
  document.getElementById('pfKpiSat').textContent = '$' + Number(bud.satellite_usd ?? 4000).toLocaleString();
  document.getElementById('pfKpiSatSub').textContent = `最多 ${cfg.satellite_slots || 5} 槽 · 每槽 $${Number(bud.slot_usd ?? 800).toLocaleString()}`;
  const stEl = document.getElementById('pfKpiState');
  stEl.textContent = satOn ? '动量运行中' : '避险停泊 SHY';
  stEl.className = 'val ' + (satOn ? 'pos' : 'neg');
  document.getElementById('pfKpiStateSub').textContent = satOn ? `已锁定 ${(pf.candidates || []).length} 只 RS-Momentum 候选` : 'QQQ 站回 SMA200 后自动切回动量';

  const allocs = pf.allocations || [];
  document.getElementById('pfAllocBody').innerHTML = allocs.map(r => {
    const rCls = r.role === '核心底仓' ? 'b-b' : (r.role.startsWith('动量卫星') ? 'b-a' : (r.role === '待清仓退出' ? 'b-neg' : 'b-warn'));
    const aCls = r.action_type === 'buy' ? 'b-a' : (r.action_type === 'sell' ? 'b-neg' : (r.action_type === 'park' ? 'b-warn' : 'b-c'));
    const pxStr = r.price != null ? '$' + Number(r.price).toFixed(2)  : (r.action_type === 'wait' ? '等待行情' : '<span class="muted">按市价/货基</span>');
    const tgtShStr = r.target_shares != null ? `<strong>${Number(r.target_shares).toFixed(cfg.allow_fractional ? 2 : 0)} 股</strong>` : (r.action_type === 'wait' ? '—' : '<span class="muted">按金额停泊</span>');
    const stopStr = (r.stop_loss != null || r.ema20 != null)
      ? `<span class="neg">${r.stop_loss ?? '--'}</span> / <span class="muted">${r.ema20 ?? '--'}</span>`
      : '<span class="muted">--</span>';
    const diffUsd = r.delta_usd != null && r.price != null
      ? `<div class="muted" style="font-size:11px;">${r.delta_usd >= 0 ? '+' : ''}$${Math.round(r.delta_usd).toLocaleString()}</div>`
      : '';
    return `<tr>
      <td><span class="badge ${rCls}">${esc(r.role)}</span></td>
      <td>${fmtTicker(r.ticker, r.name_zh, true)}</td>
      <td><strong>${Number(r.target_pct || 0).toFixed(1)}%</strong></td>
      <td><strong>$${Number(r.target_usd || 0).toLocaleString()}</strong></td>
      <td>${pxStr}</td>
      <td>${tgtShStr}</td>
      <td><input type="number" class="pf-hold-input" data-sym="${esc(r.ticker)}" value="${r.current_shares || 0}" step="0.01" min="0" style="width:88px;padding:4px 6px;border:1px solid var(--border);border-radius:6px;font-size:13px;" /></td>
      <td><span class="badge ${aCls}">${esc(r.action_label)}</span>${diffUsd}</td>
      <td>${stopStr}</td>
      <td class="wrap muted">${esc(r.rule)}</td>
    </tr>`;
  }).join('') || '<tr><td colspan="10" class="muted">暂无配置数据</td></tr>';

  const cands = pf.candidates || [];
  document.getElementById('pfCandBody').innerHTML = cands.map(c => {
    const momStr = (c.chg_60d != null && c.chg_20d != null)
      ? `<span class="${c.chg_60d >= 0 ? 'pos' : 'neg'}">${c.chg_60d >= 0 ? '+' : ''}${c.chg_60d}%</span> / <span class="${c.chg_20d >= 0 ? 'pos' : 'neg'}">${c.chg_20d >= 0 ? '+' : ''}${c.chg_20d}%</span>`
      : '--';
    const shStr = c.preview_shares != null
      ? `<strong>${Number(c.preview_shares).toFixed(cfg.allow_fractional ? 2 : 0)} 股</strong> <span class="muted">($${Math.round(c.preview_notional || 0).toLocaleString()})</span>`
      : '--';
    return `<tr>
      <td><strong>#${c.rank}</strong> <span class="muted">(${Number(c.score || 0).toFixed(1)})</span></td>
      <td>${fmtTicker(c.ticker, c.name_zh, true)}</td>
      <td>${fmtClosePct(c)}</td>
      <td>${momStr}</td>
      <td>${c.ema20 != null ? '$' + Number(c.ema20).toFixed(2) : '--'}</td>
      <td class="neg">${c.stop_loss != null ? '$' + Number(c.stop_loss).toFixed(2) : '--'} <span class="muted">(-${esc(c.stop_pct)}%)</span></td>
      <td>$${Number(c.slot_budget || 0).toLocaleString()}</td>
      <td>${shStr}</td>
    </tr>`;
  }).join('') || '<tr><td colspan="8" class="muted">当前暂无 RS-Momentum 候选标的</td></tr>';

  const bt5 = pf.backtest_5y || {};
  const s = bt5.portfolio, bench = bt5.benchmark;
  const summaryBox = document.getElementById('pfBtSummary');
  const yearBody = document.getElementById('pfBtYearlyBody');
  if (!s || !bench || bt5.base !== 'VOO') {
    document.getElementById('pfBtPeriod').textContent = '';
    summaryBox.textContent = '等待 VOO 版本的历史回放';
    yearBody.replaceChildren();
    return;
  }
  document.getElementById('pfBtPeriod').textContent = bt5.first + ' 至 ' + bt5.last + ' · ' + bt5.days +
    ' 个交易日' + (bt5.capital ? ' · 历史回测本金 $' + bt5.capital.toLocaleString('en-US') : '');
  const wins = bt5.full_years.filter(y => s.annual[y] > bench.annual[y]).length;
  summaryBox.textContent = `回测组合累计收益 ${s.return.toFixed(2)}%（VOO ${bench.return.toFixed(2)}%），年化 ${s.cagr.toFixed(2)}%（VOO ${bench.cagr.toFixed(2)}%），最大回撤 ${s.max_dd.toFixed(2)}%（VOO ${bench.max_dd.toFixed(2)}%）。完整年度跑赢 VOO：${wins}/${bt5.full_years.length}。`;
  const cell = v => `<td class="${v >= 0 ? 'pos' : 'neg'}">${v > 0 ? '+' : ''}${v.toFixed(2)}</td>`;
  yearBody.innerHTML = Object.entries(s.annual).map(([year, value]) =>
    `<tr><td>${esc(year)}${bt5.full_years.includes(year) ? '' : '（部分）'}</td>${cell(value)}${cell(bench.annual[year])}${cell(value - bench.annual[year])}</tr>`
  ).join('');
}

async function savePortfolioConfig() {
  const btn = document.getElementById('btnSavePfCfg');
  btn.disabled = true;
  try {
    const payload = {
      capital_usd: Number(document.getElementById('pfCapital').value) || 10000,
      core_pct: Number(document.getElementById('pfCorePct').value),
      satellite_slots: Number(document.getElementById('pfSlots').value) || 5,
      use_sma200_gate: document.getElementById('pfUseGate').checked,
      allow_fractional: document.getElementById('pfFrac').checked,
    };
    const res = await fetch('/api/portfolio', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const j = await res.json();
    if (j.ok) {
      DATA.portfolio = j.portfolio;
      PF_FORM_SYNCED = false;
      renderPortfolio();
      showToast('配置方案已保存');
    } else {
      showToast('保存失败: ' + (j.error || '未知错误'));
    }
  } catch (e) {
    showToast('保存异常: ' + e.message);
  } finally {
    btn.disabled = false;
  }
}

async function savePortfolioHoldings(extraHoldings = null) {
  const btn = document.getElementById('btnSavePfHoldings');
  btn.disabled = true;
  try {
    const holdings = {};
    document.querySelectorAll('.pf-hold-input').forEach(inp => {
      const sym = (inp.dataset.sym || '').trim().toUpperCase();
      const qty = Number(inp.value) || 0;
      if (sym && qty > 0) holdings[sym] = qty;
    });
    if (extraHoldings) Object.assign(holdings, extraHoldings);
    const res = await fetch('/api/portfolio', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ holdings }),
    });
    const j = await res.json();
    if (j.ok) {
      DATA.portfolio = j.portfolio;
      renderPortfolio();
      showToast('实盘持仓已更新并重算调仓指令');
    } else {
      showToast('更新失败: ' + (j.error || '未知错误'));
    }
  } catch (e) {
    showToast('更新异常: ' + e.message);
  } finally {
    btn.disabled = false;
  }
}

async function addManualHolding() {
  const symEl = document.getElementById('pfAddSym');
  const qtyEl = document.getElementById('pfAddQty');
  const sym = symEl.value.trim().toUpperCase();
  const qty = Number(qtyEl.value);
  if (!sym || !Number.isFinite(qty) || qty <= 0) {
    showToast('请输入有效的股票代码和正数股数');
    return;
  }
  symEl.value = '';
  qtyEl.value = '';
  await savePortfolioHoldings({ [sym]: qty });
}

let closeSummaryRequest = 0;
async function loadCloseSummary(day) {
  const picker = document.getElementById('closeSummaryDay');
  const status = document.getElementById('closeSummaryStatus');
  const content = document.getElementById('closeSummaryContent');
  const selected = day || picker.value;
  if (day) document.getElementById('closeSummaryBackfillDay').value = day;
  const request = ++closeSummaryRequest;
  status.textContent = '正在读取总结';
  try {
    const url = '/api/close-summary' + (selected ? '?' + new URLSearchParams({day:selected}) : '');
    const response = await fetch(url, {cache:'no-store'});
    if (!response.ok) throw new Error('HTTP ' + response.status);
    const data = await response.json();
    if (request !== closeSummaryRequest) return;
    picker.value = data.day || '';
    const input = document.getElementById('closeSummaryBackfillDay');
    if (!input.value && data.day) input.value = data.day;
    content.replaceChildren();
    const report = data.summary;
    if (!report) {
      status.textContent = data.day ? data.day + ' 暂无收盘总结，可尝试补算' : '暂无已保存的收盘总结';
      return;
    }
    const et = stamp => new Date(stamp).toLocaleString('zh-CN', {timeZone:'America/New_York', hour12:false});
    const failedPushes = report.pushes.filter(row => row.status !== 'ok').length;
    const failedJobs = report.jobs.filter(row => row.status !== 'ok');
    status.textContent = '最近更新 ' + et(data.updated_at) + ' 美东';
    const alerts = document.createElement('div');
    const count = (rows, side) => rows.filter(row => row.side === side).length;
    alerts.className = failedPushes || failedJobs.length || report.unavailable.length ? 'filter-note' : 'guard-banner';
    alerts.textContent = '触发买入 ' + count(report.signals,'buy') + ' · 卖出 ' + count(report.signals,'sell') +
      ' ｜ 模拟成交 ' + report.fills.length + ' 笔 ｜ 消息成功 ' + (report.pushes.length - failedPushes) +
      ' · 失败 ' + failedPushes + ' ｜ 任务异常 ' + failedJobs.length +
      (report.unavailable.length ? ' ｜ 数据未齐：' + report.unavailable.join('、') : '');
    content.append(alerts);
    const side = row => row.side === 'buy' ? '买入' : '卖出';
    const trade = row => [row.strategy, row.sleeve, side(row), row.ticker, row.qty, row.price, row.reason];
    const delivery = {sent:'已发送', ok:'成功', failed:'失败', expired:'已过期',
      pending:'待发送', disabled:'已停用', superseded:'已替换'};
    const sections = [
      ['当日触发的买卖', ['策略','子策略','方向','标的','数量','参考价','原因','计划执行日','信号投递状态'],
       report.signals.map(row => [...trade(row),row.due,delivery[row.delivery] || row.delivery])],
      ['当日模拟成交', ['策略','子策略','方向','标的','数量','成交参考价','原因'], report.fills.map(trade)],
      ['iMessage 投递流水', ['美东时间','标题','结果','内容','回执'], report.pushes.map(row =>
        [et(row.created_at),row.title,delivery[row.status] || row.status,row.message,row.detail])],
      ['失败或需核查的任务', ['美东时间','任务','结果','摘要','错误'], failedJobs.map(row =>
        [et(row.finished_at),row.job_type,delivery[row.status] || (row.status === 'warn' ? '需核查' : row.status),row.summary,row.error])],
    ];
    for (const [title, headers, rows] of sections) {
      const panel = document.createElement('div');
      panel.className = 'panel';
      const heading = document.createElement('div');
      heading.className = 'sub-header';
      heading.textContent = title + ' · ' + rows.length + ' 条';
      const wrap = document.createElement('div');
      wrap.className = 'table-wrap';
      const table = document.createElement('table');
      const head = table.createTHead().insertRow();
      for (const label of headers) {
        const cell = document.createElement('th');
        cell.scope = 'col';
        cell.textContent = label;
        head.append(cell);
      }
      const body = table.createTBody();
      for (const values of rows) {
        const row = body.insertRow();
        values.forEach(value => {
          const cell = row.insertCell();
          cell.textContent = value || value === 0 ? value : '—';
          if (String(value || '').length > 38) cell.className = 'wrap';
        });
      }
      if (!rows.length) {
        const cell = body.insertRow().insertCell();
        cell.colSpan = headers.length;
        cell.textContent = '这一天没有此类记录';
      }
      wrap.append(table);
      panel.append(heading, wrap);
      content.append(panel);
    }
  } catch (error) {
    if (request === closeSummaryRequest) {
      content.replaceChildren();
      status.textContent = '读取总结失败 · ' + error.message;
    }
  }
}

async function backfillCloseSummary() {
  const day = document.getElementById('closeSummaryBackfillDay').value;
  const status = document.getElementById('closeSummaryStatus');
  if (!day) { status.textContent = '请选择要补算的美东交易日'; return; }
  const button = document.getElementById('closeSummaryBackfill');
  button.disabled = true;
  ++closeSummaryRequest;
  status.textContent = '正在补算 ' + day;
  try {
    const response = await fetch('/api/close-summary', {
      method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({day}),
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || 'HTTP ' + response.status);
    await loadCloseSummary(result.day);
  } catch (error) {
    status.textContent = '补算失败 · ' + error.message;
  } finally {
    button.disabled = false;
  }
}

async function loadDashboard() {
  try {
    const res = await fetch('/api/dashboard', {cache:'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    DATA = await res.json();
    renderAll();
  } catch (e) {
    if (DATA) DATA.overview = null;
    renderWorkspaceOverview(null, null);
    document.getElementById('jobPill').textContent = '概览读取失败';
    showToast('加载失败: ' + e.message);
  }
}

let d7Submitting = false;
let d7Request = 0;
let d7HistPage = 1;
let d7EditingTradeId = null;
let d7ManualTrades = [];
let d7ManualLoading = false;
let a3Submitting = false;
let a3Request = 0;
let a3HistPage = 1;
let a3ManualLoading = false;
let a3EditingTradeId = null;
let a3ManualTrades = [];
let a3ValuationRequest = 0;
let a3ValuationLoading = false;
let a32xSubmitting = false;
let a32xRequest = 0;
let a32xHistPage = 1;
let a32xManualLoading = false;
let a32xEditingTradeId = null;
let a32xManualTrades = [];
let a32xValuationRequest = 0;
let a32xValuationLoading = false;
let mmData = null;
let mmRequest = 0;
let mmSubmitting = false;
let mmManualLoading = false;
let mmEditingTradeId = null;
let mmManualTrades = [];
let mmInitDraft = {};
let mmValuationRequest = 0;
let mmValuationLoading = false;
let donRequest = 0;
let donSubmitting = false;
let fcData = null;
let fcRegime = 'B_baseline';
let d7ValuationRequest = 0;
let d7ValuationLoading = false;
async function loadDouble7ManualValuation(reset = false) {
  if (d7ValuationLoading && !reset) return;
  d7ValuationLoading = true;
  const request = ++d7ValuationRequest;
  const pnl = document.getElementById('d7ManualUnrealized');
  const details = document.getElementById('d7ManualQuotes');
  const usd = (value, digits = 2) => Number(value).toLocaleString('en-US', {
    style:'currency', currency:'USD', maximumFractionDigits:digits,
  });
  if (reset) {
    pnl.textContent = '—';
    details.textContent = '正在读取行情…';
  }
  try {
    const res = await fetch('/api/double7/manual-valuation', {cache:'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const valuation = await res.json();
    if (request !== d7ValuationRequest) return;
    pnl.textContent = valuation.pnl === null ? '—' : usd(valuation.pnl);
    const quotes = Object.entries(valuation.quotes).map(([ticker, quote]) =>
      ticker + ' ' + usd(quote.price, 4) + '（' + quote.source + '）· ' + usd(quote.pnl));
    if (valuation.missing.length) quotes.push('暂无行情：' + valuation.missing.join('、'));
    details.textContent = quotes.join(' / ');
  } catch (err) {
    if (request !== d7ValuationRequest) return;
    pnl.textContent = '—';
    details.textContent = '暂时无法读取行情';
  } finally {
    if (request === d7ValuationRequest) d7ValuationLoading = false;
  }
}

function renderDouble7ManualLedger(ledger) {
  const put = (id, value) => { document.getElementById(id).textContent = value; };
  const money = value => Number(value).toLocaleString('en-US', {style:'currency', currency:'USD'});
  const shares = value => Number(value).toLocaleString('en-US', {maximumFractionDigits: 8});
  const cost = value => '$' + Number(value).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 8});
  const positions = Object.entries(ledger.holdings).map(([ticker, holding]) =>
    ticker + ' · ' + shares(holding.quantity) + ' 股 · 平均成本 ' + cost(holding.cost_price));
  put('d7ManualPositions', positions.length ? positions.join(' / ') : '当前手动持仓为空');
  put('d7ManualProfit', money(ledger.profit));
  put('d7ManualLoss', money(ledger.loss));
  put('d7ManualPnl', money(ledger.pnl));
  put('d7ManualWinRate', ledger.sells
    ? (ledger.wins / ledger.sells * 100).toFixed(1) + '%（' + ledger.wins + '/' + ledger.sells + '）'
    : '—');
  const history = document.getElementById('d7ManualHistory');
  d7ManualTrades = ledger.trades;
  history.replaceChildren();
  for (const trade of ledger.trades) {
    const row = history.insertRow();
    for (const value of [
      new Date(trade.traded_at).toLocaleString('zh-CN', {hour12:false}), trade.ticker,
      trade.side === 'buy' ? '买入' : '卖出', cost(trade.price), shares(trade.quantity),
      trade.pnl === null ? '—' : money(trade.pnl),
    ]) row.insertCell().textContent = value;
    const actions = row.insertCell();
    const edit = document.createElement('button');
    edit.type = 'button';
    edit.className = 'btn-light';
    edit.textContent = '编辑';
    edit.onclick = () => editDouble7ManualTrade(trade.id);
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.className = 'btn-danger-light';
    remove.style.marginLeft = '6px';
    remove.textContent = '删除';
    remove.onclick = () => deleteDouble7ManualTrade(trade.id);
    actions.append(edit, remove);
  }
  if (!ledger.trades.length) {
    const cell = history.insertRow().insertCell();
    cell.colSpan = 7;
    cell.textContent = '尚无手动成交。';
  }
  if (d7EditingTradeId !== null && !ledger.trades.some(trade => trade.id === d7EditingTradeId)) {
    setDouble7ManualTradeEditing(null);
  }
  const opening = document.getElementById('d7ManualForm');
  opening.classList.toggle('hidden', ledger.trades.length > 0);
  if (!ledger.trades.length) {
    for (const ticker of ['VOO', 'XLK']) {
      opening.elements[ticker + '-cost'].value = ledger.holdings[ticker]?.cost_price ?? '';
      opening.elements[ticker + '-qty'].value = ledger.holdings[ticker]?.quantity ?? '';
    }
  }
  loadDouble7ManualValuation(true);
}

async function loadDouble7ManualHoldings() {
  const fields = document.getElementById('d7ManualFields');
  const tradeFields = document.getElementById('d7ManualTradeFields');
  if (!tradeFields.disabled || d7ManualLoading) return;
  d7ManualLoading = true;
  const status = document.getElementById('d7ManualTradeStatus');
  try {
    const res = await fetch('/api/double7/manual-trades', {cache:'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    renderDouble7ManualLedger(await res.json());
    const time = document.getElementById('d7ManualTradeForm').elements.traded_at;
    const now = new Date();
    if (!time.value) time.value = new Date(now.getTime() - now.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
    fields.disabled = false;
    tradeFields.disabled = false;
    status.textContent = '';
  } catch (err) {
    status.textContent = '读取手动交易失败 · ' + err.message;
  } finally {
    d7ManualLoading = false;
  }
}

async function saveDouble7ManualHoldings(event) {
  event.preventDefault();
  const form = event.currentTarget;
  const fields = document.getElementById('d7ManualFields');
  const tradeFields = document.getElementById('d7ManualTradeFields');
  if (d7ManualLoading || fields.disabled) return;
  const status = document.getElementById('d7ManualStatus');
  const holdings = {};
  for (const ticker of ['VOO', 'XLK']) {
    const cost = form.elements[ticker + '-cost'].value;
    const qty = form.elements[ticker + '-qty'].value;
    if (cost !== '' || qty !== '') {
      holdings[ticker] = {cost_price: Number(cost), quantity: Number(qty)};
    }
  }
  d7ManualLoading = true;
  fields.disabled = true;
  tradeFields.disabled = true;
  status.textContent = '正在保存…';
  try {
    const res = await fetch('/api/double7/manual-holdings', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({holdings}),
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderDouble7ManualLedger(result.ledger);
    status.textContent = '期初持仓已保存。';
  } catch (err) {
    status.textContent = '保存失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    tradeFields.disabled = false;
    d7ManualLoading = false;
  }
}

function formatLocalInput(value) {
  const date = new Date(value), pad = n => String(n).padStart(2, '0');
  return date.getFullYear() + '-' + pad(date.getMonth() + 1) + '-' + pad(date.getDate()) + 'T' +
    pad(date.getHours()) + ':' + pad(date.getMinutes());
}

function setDouble7ManualTradeEditing(trade) {
  d7EditingTradeId = trade ? trade.id : null;
  const form = document.getElementById('d7ManualTradeForm');
  const status = document.getElementById('d7ManualTradeStatus');
  document.getElementById('d7ManualTradeSubmit').textContent = trade ? '保存修改' : '记录成交';
  document.getElementById('d7ManualTradeCancel').classList.toggle('hidden', !trade);
  if (trade) {
    form.elements.traded_at.value = formatLocalInput(trade.traded_at);
    form.elements.ticker.value = trade.ticker;
    form.elements.side.value = trade.side;
    form.elements.price.value = trade.price;
    form.elements.quantity.value = trade.quantity;
    status.textContent = '正在编辑第 ' + trade.id + ' 笔成交，保存后自动重算持仓。';
  } else {
    form.elements.price.value = '';
    form.elements.quantity.value = '';
    const time = form.elements.traded_at;
    const now = new Date();
    if (!time.value) time.value = new Date(now.getTime() - now.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
    status.textContent = '';
  }
}

function editDouble7ManualTrade(id) {
  const trade = d7ManualTrades.find(item => item.id === id);
  if (!trade) return;
  setDouble7ManualTradeEditing(trade);
  document.getElementById('d7ManualTradeForm').scrollIntoView({behavior: 'smooth', block: 'center'});
}

function cancelDouble7ManualTradeEdit() {
  setDouble7ManualTradeEditing(null);
}

async function deleteDouble7ManualTrade(id) {
  if (d7ManualLoading) return;
  if (!window.confirm('确认删除第 ' + id + ' 笔手动成交？删除后持仓与盈亏会重新计算。')) return;
  const fields = document.getElementById('d7ManualTradeFields');
  const status = document.getElementById('d7ManualTradeStatus');
  d7ManualLoading = true;
  fields.disabled = true;
  status.textContent = '正在删除…';
  try {
    const res = await fetch('/api/double7/manual-trades/' + id, {method: 'DELETE'});
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderDouble7ManualLedger(result);
    status.textContent = '成交已删除，持仓与盈亏已重新计算。';
  } catch (err) {
    status.textContent = '删除失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    d7ManualLoading = false;
  }
}

async function saveDouble7ManualTrade(event) {
  event.preventDefault();
  const form = event.currentTarget;
  const fields = document.getElementById('d7ManualTradeFields');
  const status = document.getElementById('d7ManualTradeStatus');
  if (d7ManualLoading || fields.disabled) return;
  const trade = Object.fromEntries(new FormData(form));
  const editing = d7EditingTradeId;
  d7ManualLoading = true;
  fields.disabled = true;
  status.textContent = editing ? '正在保存修改…' : '正在记录成交…';
  try {
    trade.traded_at = new Date(trade.traded_at).toISOString();
    const res = await fetch('/api/double7/manual-trades' + (editing ? '/' + editing : ''), {
      method: editing ? 'PUT' : 'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify(trade),
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderDouble7ManualLedger(result);
    if (editing) {
      setDouble7ManualTradeEditing(null);
      status.textContent = '成交已修改，持仓与盈亏已重新计算。';
    } else {
      form.elements.price.value = '';
      form.elements.quantity.value = '';
      status.textContent = '成交已记录。';
    }
  } catch (err) {
    status.textContent = (editing ? '修改失败 · ' : '记录失败 · ') + err.message;
  } finally {
    fields.disabled = false;
    d7ManualLoading = false;
  }
}

function etClockParts() {
  const now = new Date();
  const dateParts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(now);
  const pick = type => (dateParts.find(part => part.type === type) || {}).value || '';
  return {
    date: pick('year') + '-' + pick('month') + '-' + pick('day'),
    weekday: new Intl.DateTimeFormat('zh-CN', {timeZone: 'America/New_York', weekday: 'short'}).format(now),
    time: new Intl.DateTimeFormat('en-GB', {
      timeZone: 'America/New_York', hour12: false, hour: '2-digit', minute: '2-digit',
    }).format(now),
  };
}

function renderDouble7Today(d) {
  setStrategyHolding('d7', rotationHolding(d));
  const bar = document.getElementById('d7TodayBar');
  if (!bar) return;
  const clock = etClockParts();
  document.getElementById('d7TodayDate').textContent = clock.date + ' · ' + clock.weekday;
  document.getElementById('d7TodayClock').textContent = '美东时间 ET · 现在 ' + clock.time;
  const names = {CASH: '现金', VOO: 'VOO', SPY: 'SPY', XLK: 'XLK'};
  const label = value => names[value] || value;
  const p = d.pending, plan = p?.plan;
  const dueToday = !!d.due_today;
  bar.classList.toggle('action', dueToday);
  const title = document.getElementById('d7TodayTitle');
  const detail = document.getElementById('d7TodayDetail');
  if (dueToday && p) {
    title.textContent = p.sell === 'CASH'
      ? '今日操作：开盘后首次建仓买入 ' + label(p.buy)
      : '今日操作：开盘后卖出 ' + label(p.sell) + '，买入 ' + label(p.buy);
    const bits = [];
    if (plan) bits.push('预计买入 ' + plan.buy_qty + ' 股 · 参考价 $' + Number(plan.buy_price).toFixed(4));
    bits.push('执行时间 09:30 ET 开盘后 1 分钟');
    detail.textContent = bits.join(' · ');
  } else if (p) {
    const overdue = p.due < clock.date;
    title.textContent = overdue
      ? '待补记换仓 · 计划日 ' + p.due + '（美东）已过，下次检查时补记'
      : '今日无需操作 · 下一次换仓 ' + p.due + '（美东）';
    detail.textContent = (p.sell === 'CASH' ? '首次建仓买入 ' + label(p.buy)
      : '卖出 ' + label(p.sell) + '，买入 ' + label(p.buy)) +
      (plan ? ' · 预计买入 ' + plan.buy_qty + ' 股' : '');
  } else if (d.last_check) {
    title.textContent = '今日无需操作 · 持有 ' + label(d.held || 'CASH') + '，等待换仓信号';
    detail.textContent = d.last_check.day + ' 收盘 · ' + d.last_check.reason;
  } else {
    title.textContent = '等待首次收盘检查';
    detail.textContent = '收盘后生成换仓计划，需要操作时这里会醒目提示。';
  }
}

function renderA3Today(d) {
  setStrategyHolding('a3', rotationHolding(d));
  const bar = document.getElementById('a3TodayBar');
  if (!bar) return;
  const clock = etClockParts();
  document.getElementById('a3TodayDate').textContent = clock.date + ' · ' + clock.weekday;
  document.getElementById('a3TodayClock').textContent = '美东时间 ET · 现在 ' + clock.time;
  const names = {CASH: '现金', VOO: 'VOO', SPY: 'SPY', XLK: 'XLK', QQQ: 'QQQ', QQQM: 'QQQM', SMH: 'SMH'};
  const label = value => names[value] || value;
  const p = d.pending, plan = p?.plan;
  const dueToday = !!d.due_today;
  bar.classList.toggle('action', dueToday);
  const title = document.getElementById('a3TodayTitle');
  const detail = document.getElementById('a3TodayDetail');
  if (dueToday && p) {
    title.textContent = p.sell === 'CASH'
      ? '今日操作：开盘后首次建仓买入 ' + label(p.buy)
      : '今日操作：开盘后卖出 ' + label(p.sell) + '，买入 ' + label(p.buy);
    const bits = [];
    if (plan) bits.push('预计买入 ' + plan.buy_qty + ' 股 · 参考价 $' + Number(plan.buy_price).toFixed(4));
    bits.push('执行时间 09:30 ET 开盘后 1 分钟');
    detail.textContent = bits.join(' · ');
  } else if (p) {
    const overdue = p.due < clock.date;
    title.textContent = overdue
      ? '待补记换仓 · 计划日 ' + p.due + '（美东）已过，下次检查时补记'
      : '今日无需操作 · 下一次换仓 ' + p.due + '（美东）';
    detail.textContent = (p.sell === 'CASH' ? '首次建仓买入 ' + label(p.buy)
      : '卖出 ' + label(p.sell) + '，买入 ' + label(p.buy)) +
      (plan ? ' · 预计买入 ' + plan.buy_qty + ' 股' : '');
  } else if (d.last_check) {
    title.textContent = '今日无需操作 · 持有 ' + label(d.held || 'CASH') + '，等待换仓信号';
    detail.textContent = d.last_check.day + ' 收盘 · ' + d.last_check.reason;
  } else {
    title.textContent = '等待首次收盘检查';
    detail.textContent = '收盘后生成换仓计划，需要操作时这里会醒目提示。';
  }
}

let aiProfiles = [];
const aiEl = id => document.getElementById(id);
async function aiRequest(path, data) {
  const options = data === undefined ? {cache:'no-store'} :
    {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(data)};
  const res = await fetch(path, options);
  const result = await res.json();
  if (!res.ok) throw new Error(result.error || '请求失败');
  return result;
}
let aiSavedProfiles = [];
const profileValue = p => p.profile_id ? 'profile:' + p.profile_id : p.provider;
function findAIProfile(value) {
  return [...aiSavedProfiles, ...aiProfiles].find(p => profileValue(p) === value);
}
function profileOption(p) {
  const label = p.label && p.label !== p.model ? p.label + ' · ' : '';
  return new Option(p.name + ' · ' + label + (p.model || '环境变量') +
    (p.configured ? '' : ' · 待配置'), profileValue(p));
}
async function loadAIConnections(selected) {
  const d = await aiRequest('/api/ai/connections');
  aiProfiles = d.connections;
  aiSavedProfiles = d.profiles;
  const entries = [...aiSavedProfiles, ...aiProfiles.filter(p => p.saved || p.model)];
  const active = d.profile_id ? 'profile:' + d.profile_id : d.provider;
  const editor = aiEl('aiProfile');
  editor.replaceChildren(new Option('新增模型连接', ''), ...entries.map(profileOption));
  editor.value = selected ?? (entries.some(p => profileValue(p) === active) ? active : '');
  if (editor.selectedIndex < 0) editor.value = '';
  aiEl('aiProvider').replaceChildren(...aiProfiles.map(p => new Option(p.name, p.provider)));
  const available = entries.filter(p => p.configured || profileValue(p) === active);
  if (!available.some(p => profileValue(p) === active)) {
    available.push(findAIProfile(active));
  }
  aiEl('weeklyProvider').replaceChildren(...available.map(profileOption));
  aiEl('weeklyProvider').value = active;
  aiEl('weeklyAuto').checked = d.automatic;
  aiEl('tradeAuto').checked = d.trade_auto;
  aiEl('candidateAuto').checked = d.candidate_auto;
  aiEl('aiControls').disabled = aiEl('aiPrefSave').disabled = false;
  showAIProfile();
}
function showAIProfile() {
  const p = findAIProfile(aiEl('aiProfile').value);
  aiEl('aiProvider').value = p?.provider || aiEl('aiProvider').value;
  aiEl('aiProvider').disabled = Boolean(p);
  aiEl('aiNameLabel').hidden = Boolean(p && !p.profile_id);
  aiEl('aiName').value = p?.label || '';
  aiEl('aiModel').value = p?.model || '';
  aiEl('aiKey').value = '';
  aiEl('aiBase').value = p?.base_url || '';
  aiEl('aiWorkspace').value = p?.workspace_id || '';
  aiEl('aiDelete').hidden = !p?.saved;
  aiEl('aiDelete').textContent = p?.profile_id ? '删除连接' : '清除页面配置';
  aiEl('aiStatus').textContent = '';
  showAIProvider();
}
function showAIProvider() {
  const p = findAIProfile(aiEl('aiProfile').value);
  const provider = aiEl('aiProvider').value;
  const defaults = aiProfiles.find(profile => profile.provider === provider);
  if (!p) {
    aiEl('aiKey').value = '';
    aiEl('aiBase').value = '';
    aiEl('aiWorkspace').value = '';
  }
  aiEl('aiModel').placeholder = provider === 'deepseek' ? '例如 deepseek-flash' :
    provider === 'doubao' ? '控制台的模型或接入点 ID' : '服务商账户中的模型 ID';
  aiEl('aiEndpoint').textContent = '端点 · ' + (p || defaults).endpoint;
  aiEl('aiBaseLabel').hidden = provider !== 'qwen';
  aiEl('aiWorkspaceLabel').hidden = provider !== 'claude';
  aiEl('aiKeyState').textContent = p ? '密钥状态 · ' + p.key_status : '可填写独立 API Key';
}
async function aiAction(action) {
  const editor = aiEl('aiProfile').value;
  const p = action === 'preference' ? findAIProfile(aiEl('weeklyProvider').value) : findAIProfile(editor);
  const provider = p?.provider || aiEl('aiProvider').value;
  if (action === 'reset' && !window.confirm('删除这条连接的页面配置？正在使用的连接被删除时会暂停自动复盘。')) return;
  const data = {provider, profile_id:p?.profile_id || null};
  const testing = action === 'test' || action === 'test-report';
  if (testing && !aiEl('aiForm').reportValidity()) return;
  if (action === 'save' || testing) Object.assign(data, {
    create_profile:!editor, name:aiEl('aiName').value, model:aiEl('aiModel').value, api_key:aiEl('aiKey').value,
    base_url:provider === 'qwen' ? aiEl('aiBase').value : '', workspace_id:provider === 'claude' ? aiEl('aiWorkspace').value : ''
  });
  if (action === 'preference') Object.assign(data, {automatic:aiEl('weeklyAuto').checked, trade_auto:aiEl('tradeAuto').checked, candidate_auto:aiEl('candidateAuto').checked});
  aiEl('aiStatus').textContent = testing ? '正在调用当前表单中的模型…' : '正在保存…';
  aiEl('aiControls').disabled = aiEl('aiPrefSave').disabled = true;
  try {
    const result = await aiRequest('/api/ai/' + (action === 'save' ? 'connections' : testing ? 'test' : action),
      testing ? {...data, report:action === 'test-report'} : data);
    if (testing) {
      aiEl('aiStatus').textContent = (result.report ? '报告引用通过' : '连接通过') +
        ' · ' + result.model + ' · ' + result.latency_ms + ' ms';
    } else {
      const selected = result.profile_id ? 'profile:' + result.profile_id : action === 'reset' ? '' : editor;
      await loadAIConnections(selected);
      aiEl('aiStatus').textContent = action === 'reset' ? '连接已删除。' : '已更新。';
    }
  } catch (e) { aiEl('aiStatus').textContent = e.message; }
  finally { aiEl('aiControls').disabled = aiEl('aiPrefSave').disabled = false; }
}
async function openAIConnections(selected) {
  try { await loadAIConnections(selected); }
  catch (e) { aiEl('aiStatus').textContent = e.message; }
}
function renderAIReport(value) {
  const usd = new Intl.NumberFormat('en-US', {style:'currency', currency:'USD'});
  value = value.replace(/(\*\*)?([+−-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)(\*\*)?\s*美分/g,
    (match, start, amount, end) => {
      const formatted = usd.format(Number(amount.replaceAll(',', '').replace('−', '-')) / 100);
      return start && end ? start + formatted + end : (start || '') + formatted + (end || '');
    });
  const body = document.createElement('div');
  body.className = 'ai-report-body';
  function appendText(node, text) {
    for (const part of text.split(/(\*\*[^*]+\*\*|【[^】]+】)/)) {
      if (part.startsWith('**') && part.endsWith('**')) {
        const strong = document.createElement('strong');
        strong.textContent = part.slice(2, -2);
        node.append(strong);
      } else if (part.startsWith('【') && part.endsWith('】')) {
        const citation = document.createElement('span');
        citation.className = 'ai-citation';
        citation.textContent = part;
        node.append(citation);
      } else {
        node.append(part);
      }
    }
  }
  let list = null;
  for (const raw of value.split('\n')) {
    const line = raw.trim();
    const bullet = line.match(/^(?:[-*•]|\d+[.、)])\s+(.+)$/);
    if (bullet) {
      if (!list) {
        list = document.createElement('ul');
        body.append(list);
      }
      const item = document.createElement('li');
      appendText(item, bullet[1]);
      list.append(item);
      continue;
    }
    list = null;
    if (!line) continue;
    const heading = line.match(/^#{1,6}\s+(.+)$/);
    const block = document.createElement(heading ? 'h4' : 'p');
    appendText(block, heading ? heading[1] : line);
    body.append(block);
  }
  return body;
}
async function loadWeeklyReports() {
  try {
    const d = await aiRequest('/api/a3/weekly-reports');
    aiEl('weeklyReports').replaceChildren(...d.reports.map((r,i) => {
      const box = document.createElement('details'), title = document.createElement('summary');
      title.textContent = r.cutoff + ' · ' + r.provider + ' / ' + r.model;
      const report = renderAIReport(r.report);
      const evidence = document.createElement('details'), caption = document.createElement('summary');
      caption.textContent = '查看报告引用的本地记录';
      const pre = document.createElement('pre');
      pre.style.whiteSpace = 'pre-wrap';
      pre.textContent = JSON.stringify(JSON.parse(r.evidence), null, 2);
      evidence.append(caption, pre);
      box.append(title, report, evidence);
      box.open = i === 0;
      return box;
    }));
    aiEl('weeklyStatus').textContent = d.reports.length ? '' : '尚无周报。配置模型后，等待本周最后一个交易日的收盘复盘完成。';
  } catch (e) { aiEl('weeklyStatus').textContent = e.message; }
}
async function generateWeekly() {
  aiEl('weeklyRun').disabled = true;
  aiEl('weeklyStatus').textContent = '正在读取或生成周报…';
  try { await aiRequest('/api/a3/weekly-reports', {}); await loadWeeklyReports(); }
  catch (e) { aiEl('weeklyStatus').textContent = e.message; }
  finally { aiEl('weeklyRun').disabled = false; }
}

const analysisNames = {
  picks:'{{strategy:picks}}', intraday:'{{strategy:intraday}}', swing:'{{strategy:swing}}',
  portfolio:'{{strategy:portfolio}}', balanced:'{{strategy:balanced}}', leveraged:'{{strategy:leveraged}}',
  triple:'{{strategy:triple}}', double7:'{{strategy:double7}}', a3:'{{strategy:a3}}',
  donchian:'{{strategy:donchian}}', trade:'A3 已退出交易', backtest:'历史回测'
};
const analysisPages = {};
function installAnalysisPanels() {
  for (const [topic, name] of Object.entries(analysisNames)) {
    const tab = topic === 'trade' ? 'a3' : topic;
    const panel = document.createElement('div');
    panel.id = 'analysis-' + topic;
    panel.className = 'panel section-pad';
    const heading = document.createElement('h3');
    heading.textContent = name + ' · AI 解读';
    panel.append(heading);
    if (topic === 'trade') {
      const select = document.createElement('select');
      select.id = 'analysisTradeDay';
      select.setAttribute('aria-label','已退出的 A3 交易');
      panel.append(select);
    }
    const run = document.createElement('button');
    run.className = 'primary';
    run.textContent = '生成解读';
    run.onclick = () => runAnalysis(topic);
    const status = document.createElement('p');
    status.setAttribute('role','status');
    status.className = 'muted';
    const output = document.createElement('div');
    const prev = document.createElement('button'), next = document.createElement('button');
    prev.textContent = '上一页'; next.textContent = '下一页';
    prev.onclick = () => readAnalysis(topic, analysisPages[topic].page - 1);
    next.onclick = () => readAnalysis(topic, analysisPages[topic].page + 1);
    prev.hidden = next.hidden = true;
    panel.append(run, status, output, prev, next);
    document.getElementById('tab-' + tab).append(panel);
    analysisPages[topic] = {page:1, sequence:0, run, status, output, prev, next};
  }
}
async function readAnalysis(topic, page=1, focus=null) {
  const view = analysisPages[topic], sequence = ++view.sequence;
  try {
    const data = await aiRequest('/api/ai/strategy-reports?topic=' + topic + '&page=' + page + (focus ? '&id=' + focus : ''));
    if (view.sequence !== sequence) return;
    view.page = data.page;
    view.prev.hidden = data.page <= 1;
    view.next.hidden = data.page >= data.pages;
    view.output.replaceChildren(...data.reports.map((report, i) => {
      const box = document.createElement('details'), title = document.createElement('summary');
      title.textContent = (report.subject ? report.subject + (topic==='trade'?' 入选 · ':' · ') : '') +
        report.created + ' · ' + report.provider + ' / ' + report.model;
      const text = renderAIReport(report.report);
      const source = document.createElement('details'), label = document.createElement('summary');
      label.textContent = '核对当时的证据';
      const records = document.createElement('pre');
      records.style.whiteSpace = 'pre-wrap';
      records.textContent = JSON.stringify(JSON.parse(report.evidence), null, 2);
      source.append(label, records); box.append(title, text, source);
      box.open = focus ? report.id === focus : i === 0; return box;
    }));
    view.status.textContent = data.reports.length ? '本地报告 · 第 ' + data.page + ' / ' + data.pages + ' 页'
      : '暂无报告。使用「配置与日志 → AI 连接」中选定的模型生成解读。';
  } catch (e) { if (view.sequence === sequence) view.status.textContent = e.message; }
}
async function runAnalysis(topic, mode) {
  const view = analysisPages[topic], data = {topic};
  if (['balanced','leveraged','triple'].includes(topic)) {
    data.day = candidateTabs.subject(topic,mode);
    if (!data.day.split(':')[1]) { view.status.textContent='所选期间暂无记录。'; return; }
  }
  if (topic === 'trade') {
    data.day = aiEl('analysisTradeDay').value;
    if (!data.day) { view.status.textContent = '等待 A3 首笔已退出的机会。'; return; }
  }
  ++view.sequence;
  view.run.disabled = true;
  view.status.textContent = '正在读取本地证据并生成解读…';
  try { const result = await aiRequest('/api/ai/strategy-reports', data); await readAnalysis(topic, 1, result.id); }
  catch (e) { view.status.textContent = e.message; }
  finally { view.run.disabled = false; }
}

function renderA3Review(r, usd) {
  const pct = value => Number(value).toFixed(2) + '%';
  const table = id => {
    const body = document.getElementById(id);
    body.replaceChildren();
    return values => {
      const row = body.insertRow();
      for (const value of values) row.insertCell().textContent = value;
    };
  };
  document.getElementById('a3ReviewDate').textContent = [
    r.start ? r.start + ' 至 ' + r.through + ' · 美东收盘' : '等待首个可估值交易日',
    r.error ? '复盘待补齐 · ' + r.error : ''
  ].filter(Boolean).join(' · ');
  const accountRow = table('a3ReviewAccounts');
  const years = (Date.parse(r.through) - Date.parse(r.start)) / (365.25 * 86400000);
  for (const [name, account] of Object.entries(r.accounts)) {
    const annual = years >= 1 ? pct(100 * (Math.pow(account.equity / 1000000, 1 / years) - 1)) : '—';
    accountRow([name, account.held, usd(account.equity), pct((account.equity / 1000000 - 1) * 100),
      annual, pct(account.drawdown), usd(account.fees), usd(account.dividends)]);
  }
  const entryRow = table('a3ReviewEntries');
  const closed = r.entries.filter(e => e.exit);
  const tradeSelect = aiEl('analysisTradeDay'), previousDay = tradeSelect.value;
  tradeSelect.replaceChildren(...closed.map(e => new Option(e.day + ' · ' + e.selected + ' → ' + e.exit, e.day)));
  if (closed.some(e => e.day === previousDay)) tradeSelect.value = previousDay;
  analysisPages.trade.run.disabled = !closed.length;
  const risk = r.risk || {};
  document.getElementById('a3DefenseSignal').textContent = risk.signal_day
    ? risk.signal_day + ' 收盘 · VOO $' + risk.voo_close.toFixed(2) + ' / 200 日均线 $' +
      risk.sma200.toFixed(2) + ' · 次日目标 ' + risk.next_target
    : '等待均线和开盘行情';
  const defenseRow = table('a3DefensePeriods');
  for (const period of [...(risk.periods || [])].reverse()) {
    defenseRow([period.start, period.end || '防守中 · 收盘估值', pct(period.original_pct),
      pct(period.defense_pct), period.excess.toFixed(2) + ' 个百分点']);
  }
  if (!risk.periods?.length) defenseRow(['暂无防守区间']);
  const declineRow = table('a3Drawdowns');
  for (const episode of risk.drawdowns || []) {
    declineRow([episode.peak + ' → ' + episode.trough, episode.recovered || '尚未恢复',
      pct(episode.pct), usd(episode.loss), Object.entries(episode.parts).filter(([,v]) => v)
        .map(([key,v]) => key + ' ' + usd(v)).join(' / ')]);
  }
  if (!risk.drawdowns?.length) declineRow(['暂无回撤记录']);
  const gapRow = table('a3GapGroups');
  for (const [label, key] of [['入选标的', 'absolute_band'], ['相对 VOO', 'relative_band']]) {
    for (const band of ['低开', '平开附近', '高开']) {
      const sample = closed.filter(e => e.gap && !e.gap.ex_symbols.length && e.gap[key] === band);
      const n = sample.length;
      const wins = sample.filter(e => e.returns[e.selected] > e.returns.VOO).length;
      gapRow([label, band, n, n ? pct(sample.reduce((sum,e) => sum + e.returns[e.selected], 0) / n) : '—',
        n ? pct(100 * wins / n) + ' (' + wins + '/' + n + ')' : '—']);
    }
  }
  const multi = closed.filter(e => Object.keys(e.candidates).length > 1);
  const best = multi.filter(e => Object.keys(e.candidates).every(s => e.returns[e.selected] >= e.returns[s]));
  const score = (n, total) => total ? n + '/' + total : '暂无已结束样本';
  document.getElementById('a3ReviewSummary').textContent = '进攻盈利 ' +
    score(closed.filter(e => e.returns[e.selected] > 0).length, closed.length) + ' · 跑赢 VOO ' +
    score(closed.filter(e => e.returns[e.selected] > e.returns.VOO).length, closed.length) +
    ' · 多标的同时触发时选到收益最高者（含并列） ' + score(best.length, multi.length);
  const groupRow = table('a3ReviewGroups');
  const groups = [
    ['仅 XLK 触发', closed.filter(e => Object.keys(e.candidates).length === 1 && e.selected === 'XLK')],
    ['仅新增标的触发', closed.filter(e => Object.keys(e.candidates).length === 1 && e.selected !== 'XLK')],
    ['多只同时触发', multi],
  ];
  for (const [label, group] of groups) {
    const excess = group.map(e => e.returns[e.selected] - e.returns.VOO);
    groupRow([label, group.length, group.filter(e => e.returns[e.selected] > 0).length,
      excess.filter(v => v > 0).length,
      group.length ? (excess.reduce((a, b) => a + b, 0) / group.length).toFixed(2) + ' 个百分点' : '—']);
  }
  for (const e of r.entries) {
    const candidates = Object.entries(e.candidates).map(([s, v]) => s + ' ' + Number(v).toFixed(1)).join(' / ');
    entryRow([e.day, e.selected + ' · ' + candidates, (e.entry || '待开盘') + ' → ' + (e.exit || '待结算'),
      e.gap ? pct(e.gap.absolute) + ' / ' + pct(e.gap.voo) +
        (e.gap.ex_symbols.length ? ' · 除息 ' + e.gap.ex_symbols.join('/') : '') : '—',
      e.gap ? e.gap.relative.toFixed(2) + ' 个百分点' : '—',
      Object.entries(e.returns).map(([s, v]) => s + ' ' + pct(v)).join(' / ') || '—',
      e.exit ? (e.returns[e.selected] - e.returns.VOO).toFixed(2) + ' 个百分点' : '—']);
  }
  if (!r.entries.length) entryRow(['等待首次进攻入选信号']);
}

async function loadA3(page) {
  const target = page ?? a3HistPage;
  if (!a3ManualLoading && !document.getElementById('a3ManualTradeFields').disabled) {
    loadA3ManualValuation();
  }
  loadA3ManualHoldings();
  const request = ++a3Request;
  const put = (id, text) => { document.getElementById(id).textContent = text; };
  const names = {CASH: '现金', VOO: 'VOO 先锋标普500', SPY: 'SPY 原底仓', XLK: 'XLK 科技', QQQ: 'QQQ 纳指100', QQQM: 'QQQM 纳指100', SMH: 'SMH 半导体'};
  const notices = {pending: '待推送', sent: '已发送', disabled: '通知关闭', failed: '等待重试', expired: '计划已过期'};
  const when = value => value ? new Date(value).toLocaleString('zh-CN', {timeZone: 'America/New_York', hour12: false}) : '尚无记录';
  const price = value => value == null ? '' : ' $' + Number(value).toFixed(2);
  const usd = cents => cents == null ? '—' : (cents / 100).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  const leg = (o, side) => !o || !o[side + '_qty'] ? '—' : names[o[side]] + ' ' + o[side + '_qty'] + ' 股 × $' +
    o[side + '_price'].toFixed(4) + ' = ' + usd(o[side + '_cents']);
  const source = value => value === 'manual' ? '手动' : '自动';
  try {
    const res = await fetch('/api/a3' + (target > 1 ? '?history_page=' + target : ''), {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const d = await res.json(), p = d.pending, c = d.last_check, j = d.last_run;
    if (request !== a3Request) return;
    a3HistPage = d.history_page;
    renderA3Today(d);
    renderA3Review(d.selection_review, usd);
    put('a3Times', '美东 · 上次 ' + when(j?.finished_at) + ' · 预计下次 ' + when(d.next_run));
    const a = d.account, plan = p?.plan;
    put('a3Initial', usd(a.initial_cents));
    put('a3Equity', a.restoring ? '补算中' : usd(a.equity_cents));
    put('a3Pnl', a.restoring ? '按原成交顺序还原资金' : '累计净盈亏（含分红）' + usd(a.pnl_cents) +
      (a.mark_day ? ' · ' + a.mark_day + ' ' + a.mark_basis + '估值' : ''));
    put('a3Held', a.restoring ? '补算中' : names[d.held] + (a.qty ? ' · ' + a.qty + ' 股' : ''));
    put('a3Cash', a.restoring ? '' : '可用现金 ' + usd(a.cash_cents) + ' · 持仓市值 ' + usd(a.market_cents));
    const income = d.dividends;
    put('a3Costs', '累计成交费用 ' + usd(d.paid_fees) + ' · 税前分红 ' + usd(income.gross) +
      ' · 分红扣税 ' + usd(income.withheld) + ' · 净分红 ' + usd(income.net));
    put('a3Target', p ? (plan ? '预计买 ' + p.buy + ' ' + plan.buy_qty + ' 股' : '买入 ' + names[p.buy]) : (c ? '等待信号' : '等待首次收盘检查'));
    put('a3Due', p ? (p.sell === 'CASH' ? '首次建仓' : '卖出 ' + p.sell + (plan ? ' ' + plan.sell_qty + ' 股' : '')) +
      ' · ' + p.due + ' 开盘重算' + (plan ? ' · 预计买入 ' + usd(plan.buy_cents) : ' · 等待 ' + p.buy + ' 行情核算股数') : '');
    put('a3Push', d.imessage_enabled ? '已启用' : '已关闭');
    put('a3Signal', c ? c.day + ' 收盘 · ' + c.reason : '等待 200 个交易日的目标收盘数据。');
    put('a3Indicators', c ? '执行标的 ' + (c.active_symbol || '—') + ' · 收盘' + price(c.close) +
      ' · 200 日均线' + price(c.sma200) + ' · 7 日最低' + price(c.low7) + ' / 最高' + price(c.high7) +
      ' · RSI2 ' + (c.rsi2 == null ? '—' : Number(c.rsi2).toFixed(1)) + ' · ' + c.source : '');
    put('a3State', d.running ? '正在核对行情与模拟持仓…' : (j?.error || j?.summary || '调度器将自动检查。'));
    document.getElementById('a3Run').disabled = a3Submitting || d.running;
    document.getElementById('a3CandBody').innerHTML = ['XLK', 'QQQM', 'SMH'].map(sym => {
      const s = (d.candidates || {})[sym];
      if (!s) return `<tr><td>${fmtTicker(sym, null, true)}</td><td colspan="6" class="muted">行情缺失</td></tr>`;
      const triggered = s.close > s.sma200 && s.close === s.low7;
      const holding = d.held === sym;
      const status = holding ? '<span class="badge b-a">当前持有</span>'
        : (triggered ? '<span class="badge badge-now">入场触发</span>'
          : (s.close > s.sma200 ? '<span class="badge b-c">高于均线</span>' : '<span class="badge b-c">低于均线</span>'));
      return `<tr class="${holding || triggered ? 'row-now' : ''}">
        <td>${fmtTicker(sym, null, true)}</td>
        <td>$${Number(s.close).toFixed(2)}</td>
        <td>$${Number(s.sma200).toFixed(2)}</td>
        <td>$${Number(s.low7).toFixed(2)}</td>
        <td>$${Number(s.high7).toFixed(2)}</td>
        <td>${s.rsi2 == null ? '—' : Number(s.rsi2).toFixed(1)}</td>
        <td>${status}</td>
      </tr>`;
    }).join('');
    const body = document.getElementById('a3History');
    body.replaceChildren();
    for (const r of d.history) {
      const row = body.insertRow();
      if (!r.recorded_at && r.due === d.today) row.classList.add('row-now');
      const o = r.fill || r.plan, prefix = r.fill ? '' : '预计 ';
      const sell = o ? (o.sell_qty ? prefix + leg(o, 'sell') : '—') : names[r.sell] + price(r.sell_open);
      const buy = o ? (o.buy_qty ? prefix + leg(o, 'buy') : '资金不足 · 0 股') : names[r.buy] + price(r.buy_open);
      const execution = r.recorded_at ? (r.fill && !r.fill.buy_qty ? '持有现金' : '已成交') + ' · ' + source(r.fill_trigger) + ' · ' + when(r.recorded_at) : (r.due === d.today ? '今日待执行 · 等待开盘价' : '等待开盘价');
      const values = [r.signal_day + ' · ' + source(r.trigger), r.due, sell, buy,
        o ? prefix + usd(o.sell_fee + o.buy_fee) + ' / ' + usd(o.cash_after) : '待核算',
        execution,
        (notices[r.plan_notice] || '—') + ' / ' + (notices[r.fill_notice] || '—')];
      for (const value of values) row.insertCell().textContent = value;
    }
    if (!d.history.length) {
      const cell = body.insertRow().insertCell();
      cell.colSpan = 7;
      cell.textContent = '尚无换仓记录。首次完成收盘检查后生成建仓计划。';
    }
    document.getElementById('a3HistoryInfo').textContent = d.history_total
      ? '共 ' + d.history_total + ' 笔 · 每页 ' + d.history_page_size + ' 笔 · 第 ' + d.history_page + ' / ' + d.history_pages + ' 页'
      : '暂无换仓记录';
    document.getElementById('a3HistFirst').disabled = d.history_page <= 1;
    document.getElementById('a3HistPrev').disabled = d.history_page <= 1;
    document.getElementById('a3HistNext').disabled = d.history_page >= d.history_pages;
  } catch (err) { if (request === a3Request) put('a3State', '读取 Double 7 A3 失败 · ' + err.message); }
}

async function runA3() {
  if (a3Submitting) return;
  a3Submitting = true;
  const button = document.getElementById('a3Run');
  button.disabled = true;
  button.textContent = '正在检查…';
  try {
    const res = await fetch('/api/run/a3', {method: 'POST'});
    const result = await res.json();
    showToast(result.message);
  } catch (err) { showToast('检查失败 · ' + err.message); }
  finally {
    a3Submitting = false;
    button.disabled = false;
    button.textContent = '立即检查并执行';
    a3HistPage = 1;
    await loadA3();
  }
}

async function loadA3ManualValuation(reset = false) {
  if (a3ValuationLoading && !reset) return;
  a3ValuationLoading = true;
  const request = ++a3ValuationRequest;
  const pnl = document.getElementById('a3ManualUnrealized');
  const details = document.getElementById('a3ManualQuotes');
  const usd = (value, digits = 2) => Number(value).toLocaleString('en-US', {
    style: 'currency', currency: 'USD', maximumFractionDigits: digits,
  });
  if (reset) {
    pnl.textContent = '—';
    details.textContent = '正在读取行情…';
  }
  try {
    const res = await fetch('/api/a3/manual-valuation', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const valuation = await res.json();
    if (request !== a3ValuationRequest) return;
    pnl.textContent = valuation.pnl === null ? '—' : usd(valuation.pnl);
    const quotes = Object.entries(valuation.quotes).map(([ticker, quote]) =>
      ticker + ' ' + usd(quote.price, 4) + '（' + quote.source + '）· ' + usd(quote.pnl));
    if (valuation.missing.length) quotes.push('暂无行情：' + valuation.missing.join('、'));
    details.textContent = quotes.join(' / ');
  } catch (err) {
    if (request !== a3ValuationRequest) return;
    pnl.textContent = '—';
    details.textContent = '暂时无法读取行情';
  } finally {
    if (request === a3ValuationRequest) a3ValuationLoading = false;
  }
}

function renderA3ManualLedger(ledger) {
  const put = (id, value) => { document.getElementById(id).textContent = value; };
  const money = value => Number(value).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  const shares = value => Number(value).toLocaleString('en-US', {maximumFractionDigits: 8});
  const cost = value => '$' + Number(value).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 8});
  const positions = Object.entries(ledger.holdings).map(([ticker, holding]) =>
    ticker + ' · ' + shares(holding.quantity) + ' 股 · 平均成本 ' + cost(holding.cost_price));
  put('a3ManualPositions', positions.length ? positions.join(' / ') : '当前手动持仓为空');
  put('a3ManualProfit', money(ledger.profit));
  put('a3ManualLoss', money(ledger.loss));
  put('a3ManualPnl', money(ledger.pnl));
  put('a3ManualWinRate', ledger.sells
    ? (ledger.wins / ledger.sells * 100).toFixed(1) + '%（' + ledger.wins + '/' + ledger.sells + '）'
    : '—');
  const history = document.getElementById('a3ManualHistory');
  a3ManualTrades = ledger.trades;
  history.replaceChildren();
  for (const trade of ledger.trades) {
    const row = history.insertRow();
    for (const value of [
      new Date(trade.traded_at).toLocaleString('zh-CN', {hour12: false}), trade.ticker,
      trade.side === 'buy' ? '买入' : '卖出', cost(trade.price), shares(trade.quantity),
      trade.pnl === null ? '—' : money(trade.pnl),
    ]) row.insertCell().textContent = value;
    const actions = row.insertCell();
    const edit = document.createElement('button');
    edit.type = 'button';
    edit.className = 'btn-light';
    edit.textContent = '编辑';
    edit.onclick = () => editA3ManualTrade(trade.id);
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.className = 'btn-danger-light';
    remove.style.marginLeft = '6px';
    remove.textContent = '删除';
    remove.onclick = () => deleteA3ManualTrade(trade.id);
    actions.append(edit, remove);
  }
  if (!ledger.trades.length) {
    const cell = history.insertRow().insertCell();
    cell.colSpan = 7;
    cell.textContent = '尚无手动成交。';
  }
  if (a3EditingTradeId !== null && !ledger.trades.some(trade => trade.id === a3EditingTradeId)) {
    setA3ManualTradeEditing(null);
  }
  const opening = document.getElementById('a3ManualForm');
  opening.classList.toggle('hidden', ledger.trades.length > 0);
  if (!ledger.trades.length) {
    for (const ticker of ['VOO', 'XLK', 'QQQM', 'SMH']) {
      opening.elements[ticker + '-cost'].value = ledger.holdings[ticker]?.cost_price ?? '';
      opening.elements[ticker + '-qty'].value = ledger.holdings[ticker]?.quantity ?? '';
    }
  }
  loadA3ManualValuation(true);
}

async function loadA3ManualHoldings() {
  const fields = document.getElementById('a3ManualFields');
  const tradeFields = document.getElementById('a3ManualTradeFields');
  if (!tradeFields.disabled || a3ManualLoading) return;
  a3ManualLoading = true;
  const status = document.getElementById('a3ManualTradeStatus');
  try {
    const res = await fetch('/api/a3/manual-trades', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    renderA3ManualLedger(await res.json());
    const time = document.getElementById('a3ManualTradeForm').elements.traded_at;
    const now = new Date();
    if (!time.value) time.value = new Date(now.getTime() - now.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
    fields.disabled = false;
    tradeFields.disabled = false;
    status.textContent = '';
  } catch (err) {
    status.textContent = '读取手动交易失败 · ' + err.message;
  } finally {
    a3ManualLoading = false;
  }
}

async function saveA3ManualHoldings(event) {
  event.preventDefault();
  const form = event.currentTarget;
  const fields = document.getElementById('a3ManualFields');
  const tradeFields = document.getElementById('a3ManualTradeFields');
  if (a3ManualLoading || fields.disabled) return;
  const status = document.getElementById('a3ManualStatus');
  const holdings = {};
  for (const ticker of ['VOO', 'XLK', 'QQQM', 'SMH']) {
    const cost = form.elements[ticker + '-cost'].value;
    const qty = form.elements[ticker + '-qty'].value;
    if (cost !== '' || qty !== '') {
      holdings[ticker] = {cost_price: Number(cost), quantity: Number(qty)};
    }
  }
  a3ManualLoading = true;
  fields.disabled = true;
  tradeFields.disabled = true;
  status.textContent = '正在保存…';
  try {
    const res = await fetch('/api/a3/manual-holdings', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({holdings}),
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderA3ManualLedger(result.ledger);
    status.textContent = '期初持仓已保存。';
  } catch (err) {
    status.textContent = '保存失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    tradeFields.disabled = false;
    a3ManualLoading = false;
  }
}

function setA3ManualTradeEditing(trade) {
  a3EditingTradeId = trade ? trade.id : null;
  const form = document.getElementById('a3ManualTradeForm');
  const status = document.getElementById('a3ManualTradeStatus');
  document.getElementById('a3ManualTradeSubmit').textContent = trade ? '保存修改' : '记录成交';
  document.getElementById('a3ManualTradeCancel').classList.toggle('hidden', !trade);
  if (trade) {
    form.elements.traded_at.value = formatLocalInput(trade.traded_at);
    form.elements.ticker.value = trade.ticker;
    form.elements.side.value = trade.side;
    form.elements.price.value = trade.price;
    form.elements.quantity.value = trade.quantity;
    status.textContent = '正在编辑第 ' + trade.id + ' 笔成交，保存后自动重算持仓。';
  } else {
    form.elements.price.value = '';
    form.elements.quantity.value = '';
    const time = form.elements.traded_at;
    const now = new Date();
    if (!time.value) time.value = new Date(now.getTime() - now.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
    status.textContent = '';
  }
}

function editA3ManualTrade(id) {
  const trade = a3ManualTrades.find(item => item.id === id);
  if (!trade) return;
  setA3ManualTradeEditing(trade);
  document.getElementById('a3ManualTradeForm').scrollIntoView({behavior: 'smooth', block: 'center'});
}

function cancelA3ManualTradeEdit() {
  setA3ManualTradeEditing(null);
}

async function deleteA3ManualTrade(id) {
  if (a3ManualLoading) return;
  if (!window.confirm('确认删除第 ' + id + ' 笔手动成交？删除后持仓与盈亏会重新计算。')) return;
  const fields = document.getElementById('a3ManualTradeFields');
  const status = document.getElementById('a3ManualTradeStatus');
  a3ManualLoading = true;
  fields.disabled = true;
  status.textContent = '正在删除…';
  try {
    const res = await fetch('/api/a3/manual-trades/' + id, {method: 'DELETE'});
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderA3ManualLedger(result);
    status.textContent = '成交已删除，持仓与盈亏已重新计算。';
  } catch (err) {
    status.textContent = '删除失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    a3ManualLoading = false;
  }
}

async function saveA3ManualTrade(event) {
  event.preventDefault();
  const form = event.currentTarget;
  const fields = document.getElementById('a3ManualTradeFields');
  const status = document.getElementById('a3ManualTradeStatus');
  if (a3ManualLoading || fields.disabled) return;
  const trade = Object.fromEntries(new FormData(form));
  const editing = a3EditingTradeId;
  a3ManualLoading = true;
  fields.disabled = true;
  status.textContent = editing ? '正在保存修改…' : '正在记录成交…';
  try {
    trade.traded_at = new Date(trade.traded_at).toISOString();
    const res = await fetch('/api/a3/manual-trades' + (editing ? '/' + editing : ''), {
      method: editing ? 'PUT' : 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(trade),
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderA3ManualLedger(result);
    if (editing) {
      setA3ManualTradeEditing(null);
      status.textContent = '成交已修改，持仓与盈亏已重新计算。';
    } else {
      form.elements.price.value = '';
      form.elements.quantity.value = '';
      status.textContent = '成交已记录。';
    }
  } catch (err) {
    status.textContent = (editing ? '修改失败 · ' : '记录失败 · ') + err.message;
  } finally {
    fields.disabled = false;
    a3ManualLoading = false;
  }
}

function renderA32xToday(d) {
  setStrategyHolding('a32x', rotationHolding(d));
  const bar = document.getElementById('a32xTodayBar');
  if (!bar) return;
  const clock = etClockParts();
  document.getElementById('a32xTodayDate').textContent = clock.date + ' · ' + clock.weekday;
  document.getElementById('a32xTodayClock').textContent = '美东时间 ET · 现在 ' + clock.time;
  const names = {CASH: '现金', VOO: 'VOO', SPY: 'SPY', ROM: 'ROM (2x 科技)', QLD: 'QLD (2x 纳指100)', USD: 'USD (2x 半导体)'};
  const label = value => names[value] || value;
  const p = d.pending, plan = p?.plan;
  const dueToday = !!d.due_today;
  bar.classList.toggle('action', dueToday);
  const title = document.getElementById('a32xTodayTitle');
  const detail = document.getElementById('a32xTodayDetail');
  if (dueToday && p) {
    title.textContent = p.sell === 'CASH'
      ? '今日操作：开盘后首次建仓买入 ' + label(p.buy)
      : '今日操作：开盘后卖出 ' + label(p.sell) + '，买入 ' + label(p.buy);
    const bits = [];
    if (plan) bits.push('预计买入 ' + plan.buy_qty + ' 股 · 参考价 $' + Number(plan.buy_price).toFixed(4));
    bits.push('执行时间 09:30 ET 开盘后 1 分钟');
    detail.textContent = bits.join(' · ');
  } else if (p) {
    const overdue = p.due < clock.date;
    title.textContent = overdue
      ? '待补记换仓 · 计划日 ' + p.due + '（美东）已过，下次检查时补记'
      : '今日无需操作 · 下一次换仓 ' + p.due + '（美东）';
    detail.textContent = (p.sell === 'CASH' ? '首次建仓买入 ' + label(p.buy)
      : '卖出 ' + label(p.sell) + '，买入 ' + label(p.buy)) +
      (plan ? ' · 预计买入 ' + plan.buy_qty + ' 股' : '');
  } else if (d.last_check) {
    title.textContent = '今日无需操作 · 持有 ' + label(d.held || 'CASH') + '，等待换仓信号';
    detail.textContent = d.last_check.day + ' 收盘 · ' + d.last_check.reason;
  } else {
    title.textContent = '等待首次收盘检查';
    detail.textContent = '收盘后生成 1x 信号并映射为 2x 执行计划。';
  }
}

async function loadA32x(page) {
  const target = page ?? a32xHistPage;
  if (!a32xManualLoading && !document.getElementById('a32xManualTradeFields').disabled) {
    loadA32xManualValuation();
  }
  loadA32xManualHoldings();
  const request = ++a32xRequest;
  const put = (id, text) => { document.getElementById(id).textContent = text; };
  const names = {CASH: '现金', VOO: 'VOO 先锋标普500', SPY: 'SPY 原底仓', ROM: 'ROM 2x科技', QLD: 'QLD 2x纳指100', USD: 'USD 2x半导体'};
  const execMap = {XLK: 'ROM', QQQM: 'QLD', SMH: 'USD'};
  const notices = {pending: '待推送', sent: '已发送', disabled: '通知关闭', failed: '等待重试', expired: '计划已过期'};
  const when = value => value ? new Date(value).toLocaleString('zh-CN', {timeZone: 'America/New_York', hour12: false}) : '尚无记录';
  const price = value => value == null ? '' : ' $' + Number(value).toFixed(2);
  const usd = cents => cents == null ? '—' : (cents / 100).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  const leg = (o, side) => !o || !o[side + '_qty'] ? '—' : (names[o[side]] || o[side]) + ' ' + o[side + '_qty'] + ' 股 × $' +
    o[side + '_price'].toFixed(4) + ' = ' + usd(o[side + '_cents']);
  const source = value => value === 'backfill' ? '历史复算' : (value === 'manual' ? '手动' : '自动');
  try {
    const res = await fetch('/api/a3-2x' + (target > 1 ? '?history_page=' + target : ''), {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const d = await res.json(), p = d.pending, c = d.last_check, j = d.last_run;
    if (request !== a32xRequest) return;
    a32xHistPage = d.history_page;
    renderA32xToday(d);
    put('a32xTimes', '美东 · 上次 ' + when(j?.finished_at) + ' · 预计下次 ' + when(d.next_run));
    const a = d.account, plan = p?.plan;
    put('a32xInitial', usd(a.initial_cents));
    put('a32xEquity', a.restoring ? '补算中' : usd(a.equity_cents));
    put('a32xPnl', a.restoring ? '按原成交顺序还原资金' : '累计净盈亏（含分红）' + usd(a.pnl_cents) +
      (a.mark_day ? ' · ' + a.mark_day + ' ' + a.mark_basis + '估值' : ''));
    put('a32xHeld', a.restoring ? '补算中' : (names[d.held] || d.held) + (a.qty ? ' · ' + a.qty + ' 股' : ''));
    put('a32xCash', a.restoring ? '' : '可用现金 ' + usd(a.cash_cents) + ' · 持仓市值 ' + usd(a.market_cents));
    const income = d.dividends;
    put('a32xCosts', '累计成交费用 ' + usd(d.paid_fees) + ' · 税前分红 ' + usd(income.gross) +
      ' · 分红扣税 ' + usd(income.withheld) + ' · 净分红 ' + usd(income.net));
    put('a32xTarget', p ? (plan ? '预计买 ' + p.buy + ' ' + plan.buy_qty + ' 股' : '买入 ' + (names[p.buy] || p.buy)) : (c ? '等待信号' : '等待首次收盘检查'));
    put('a32xDue', p ? (p.sell === 'CASH' ? '首次建仓' : '卖出 ' + p.sell + (plan ? ' ' + plan.sell_qty + ' 股' : '')) +
      ' · ' + p.due + ' 开盘重算' + (plan ? ' · 预计买入 ' + usd(plan.buy_cents) : ' · 等待 ' + p.buy + ' 行情核算股数') : '');
    put('a32xPush', d.imessage_enabled ? '已启用' : '已关闭');
    put('a32xSignal', c ? c.day + ' 收盘 · ' + c.reason : '等待 200 个交易日的 1x 信号收盘数据。');
    put('a32xIndicators', c ? '执行标的 ' + (c.active_symbol || '—') + ' · 1x 信号收盘' + price(c.close) +
      ' · SMA200' + price(c.sma200) + ' · 7 日最低' + price(c.low7) + ' / 最高' + price(c.high7) +
      ' · RSI2 ' + (c.rsi2 == null ? '—' : Number(c.rsi2).toFixed(1)) + ' · ' + c.source : '');
    put('a32xState', d.running ? '正在核对 1x 信号与 2x 模拟持仓…' : (j?.error || j?.summary || '调度器将自动检查。'));
    document.getElementById('a32xRun').disabled = a32xSubmitting || d.running;
    document.getElementById('a32xCandBody').innerHTML = ['XLK', 'QQQM', 'SMH'].map(sym => {
      const s = (d.candidates || {})[sym];
      const execSym = (s && s.exec_symbol) || (d.exec_map && d.exec_map[sym]) || execMap[sym];
      if (!s) return `<tr><td>${fmtTicker(sym, null, true)}</td><td>${fmtTicker(execSym, null, true)}</td><td colspan="6" class="muted">行情缺失</td></tr>`;
      const triggered = s.close > s.sma200 && s.close === s.low7;
      const holding = d.held === execSym;
      const status = holding ? '<span class="badge b-a">当前持有 ' + execSym + '</span>'
        : (triggered ? '<span class="badge badge-now">触发 → 买 ' + execSym + '</span>'
          : (s.close > s.sma200 ? '<span class="badge b-c">高于均线</span>' : '<span class="badge b-c">低于均线</span>'));
      return `<tr class="${holding || triggered ? 'row-now' : ''}">
        <td>${fmtTicker(sym, null, true)}</td>
        <td>${fmtTicker(execSym, null, true)}</td>
        <td>$${Number(s.close).toFixed(2)}</td>
        <td>$${Number(s.sma200).toFixed(2)}</td>
        <td>$${Number(s.low7).toFixed(2)}</td>
        <td>$${Number(s.high7).toFixed(2)}</td>
        <td>${s.rsi2 == null ? '—' : Number(s.rsi2).toFixed(1)}</td>
        <td>${status}</td>
      </tr>`;
    }).join('');
    const body = document.getElementById('a32xHistory');
    body.replaceChildren();
    for (const r of d.history) {
      const row = body.insertRow();
      if (!r.recorded_at && r.due === d.today) row.classList.add('row-now');
      const o = r.fill || r.plan, prefix = r.fill ? '' : '预计 ';
      const sell = o ? (o.sell_qty ? prefix + leg(o, 'sell') : '—') : (names[r.sell] || r.sell) + price(r.sell_open);
      const buy = o ? (o.buy_qty ? prefix + leg(o, 'buy') : '资金不足 · 0 股') : (names[r.buy] || r.buy) + price(r.buy_open);
      const execution = r.recorded_at ? (r.fill && !r.fill.buy_qty ? '持有现金' : '已成交') + ' · ' + source(r.fill_trigger) + ' · ' + when(r.recorded_at) : (r.due === d.today ? '今日待执行 · 等待开盘价' : '等待开盘价');
      const values = [r.signal_day + ' · ' + source(r.trigger), r.due, sell, buy,
        o ? prefix + usd(o.sell_fee + o.buy_fee) + ' / ' + usd(o.cash_after) : '待核算',
        execution,
        (notices[r.plan_notice] || '—') + ' / ' + (notices[r.fill_notice] || '—')];
      for (const value of values) row.insertCell().textContent = value;
    }
    if (!d.history.length) {
      const cell = body.insertRow().insertCell();
      cell.colSpan = 7;
      cell.textContent = '尚无换仓记录。首次完成收盘检查后生成建仓计划。';
    }
    document.getElementById('a32xHistoryInfo').textContent = d.history_total
      ? '共 ' + d.history_total + ' 笔 · 每页 ' + d.history_page_size + ' 笔 · 第 ' + d.history_page + ' / ' + d.history_pages + ' 页'
      : '暂无换仓记录';
    document.getElementById('a32xHistFirst').disabled = d.history_page <= 1;
    document.getElementById('a32xHistPrev').disabled = d.history_page <= 1;
    document.getElementById('a32xHistNext').disabled = d.history_page >= d.history_pages;
  } catch (err) { if (request === a32xRequest) put('a32xState', '读取 Double 7 A3 2x 失败 · ' + err.message); }
}

async function runA32x() {
  if (a32xSubmitting) return;
  a32xSubmitting = true;
  const button = document.getElementById('a32xRun');
  button.disabled = true;
  button.textContent = '正在检查…';
  try {
    const res = await fetch('/api/run/a3-2x', {method: 'POST'});
    const result = await res.json();
    showToast(result.message);
  } catch (err) { showToast('检查失败 · ' + err.message); }
  finally {
    a32xSubmitting = false;
    button.disabled = false;
    button.textContent = '立即检查并执行';
    a32xHistPage = 1;
    await loadA32x();
  }
}

async function loadA32xManualValuation(reset = false) {
  if (a32xValuationLoading && !reset) return;
  a32xValuationLoading = true;
  const request = ++a32xValuationRequest;
  const pnl = document.getElementById('a32xManualUnrealized');
  const details = document.getElementById('a32xManualQuotes');
  const usd = (value, digits = 2) => Number(value).toLocaleString('en-US', {
    style: 'currency', currency: 'USD', maximumFractionDigits: digits,
  });
  if (reset) {
    pnl.textContent = '—';
    details.textContent = '正在读取行情…';
  }
  try {
    const res = await fetch('/api/a3-2x/manual-valuation', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const valuation = await res.json();
    if (request !== a32xValuationRequest) return;
    pnl.textContent = valuation.pnl === null ? '—' : usd(valuation.pnl);
    const quotes = Object.entries(valuation.quotes).map(([ticker, quote]) =>
      ticker + ' ' + usd(quote.price, 4) + '（' + quote.source + '）· ' + usd(quote.pnl));
    if (valuation.missing.length) quotes.push('暂无行情：' + valuation.missing.join('、'));
    details.textContent = quotes.join(' / ');
  } catch (err) {
    if (request !== a32xValuationRequest) return;
    pnl.textContent = '—';
    details.textContent = '暂时无法读取行情';
  } finally {
    if (request === a32xValuationRequest) a32xValuationLoading = false;
  }
}

function renderA32xManualLedger(ledger) {
  const put = (id, text) => { document.getElementById(id).textContent = text; };
  const money = value => Number(value).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  const positions = Object.entries(ledger.holdings).map(([t, p]) =>
    `${t} ${p.quantity} 股（均价 $${Number(p.cost_price).toFixed(4)}）`
  );
  put('a32xManualPositions', positions.length ? positions.join(' / ') : '当前手动持仓为空');
  put('a32xManualProfit', money(ledger.profit));
  put('a32xManualLoss', money(ledger.loss));
  put('a32xManualPnl', money(ledger.pnl));
  put('a32xManualWinRate', ledger.sells
    ? `${(ledger.wins * 100 / ledger.sells).toFixed(1)}%（${ledger.wins}/${ledger.sells}）`
    : '尚无卖出');
  const history = document.getElementById('a32xManualHistory');
  a32xManualTrades = ledger.trades;
  history.replaceChildren();
  for (const t of ledger.trades) {
    const row = history.insertRow();
    for (const v of [
      new Date(t.traded_at).toLocaleString('zh-CN', {hour12: false}), t.ticker, t.side === 'buy' ? '买入' : '卖出',
      '$' + t.price, t.quantity, t.pnl === null ? '—' : money(t.pnl)
    ]) row.insertCell().textContent = v;
    const actions = row.insertCell();
    const edit = document.createElement('button');
    edit.type = 'button';
    edit.className = 'btn-light';
    edit.textContent = '编辑';
    edit.onclick = () => editA32xManualTrade(t.id);
    const del = document.createElement('button');
    del.type = 'button';
    del.className = 'btn-light';
    del.style.marginLeft = '6px';
    del.textContent = '删除';
    del.onclick = () => deleteA32xManualTrade(t.id);
    actions.append(edit, del);
  }
  if (!ledger.trades.length) {
    const cell = history.insertRow().insertCell();
    cell.colSpan = 7;
    cell.textContent = '尚无手动成交记录。';
  }
  const opening = document.getElementById('a32xManualForm');
  opening.classList.toggle('hidden', ledger.trades.length > 0);
  for (const ticker of ['VOO', 'ROM', 'QLD', 'USD']) {
    const item = ledger.holdings[ticker];
    opening.elements[ticker + '-cost'].value = item ? item.cost_price : '';
    opening.elements[ticker + '-qty'].value = item ? item.quantity : '';
  }
  if (a32xEditingTradeId && !ledger.trades.some(t => t.id === a32xEditingTradeId)) setA32xManualTradeEditing(null);
  loadA32xManualValuation(true);
}

async function loadA32xManualHoldings() {
  const fields = document.getElementById('a32xManualFields');
  const tradeFields = document.getElementById('a32xManualTradeFields');
  if (!tradeFields.disabled || a32xManualLoading) return;
  a32xManualLoading = true;
  const status = document.getElementById('a32xManualTradeStatus');
  try {
    const res = await fetch('/api/a3-2x/manual-trades', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    renderA32xManualLedger(await res.json());
    const time = document.getElementById('a32xManualTradeForm').elements.traded_at;
    if (!time.value) time.value = formatLocalInput(new Date());
    status.textContent = '';
    fields.disabled = false;
    tradeFields.disabled = false;
  } catch (err) {
    status.textContent = '读取手动交易失败 · ' + err.message;
  } finally {
    a32xManualLoading = false;
  }
}

async function saveA32xManualHoldings(event) {
  event.preventDefault();
  const form = event.target;
  const fields = document.getElementById('a32xManualFields');
  const tradeFields = document.getElementById('a32xManualTradeFields');
  if (a32xManualLoading || fields.disabled) return;
  const status = document.getElementById('a32xManualStatus');
  const holdings = {};
  for (const ticker of ['VOO', 'ROM', 'QLD', 'USD']) {
    const cost = form.elements[ticker + '-cost'].value.trim();
    const qty = form.elements[ticker + '-qty'].value.trim();
    if (!cost && !qty) continue;
    if (!cost || !qty) { status.textContent = ticker + ' 需同时填写成本价和数量。'; return; }
    holdings[ticker] = {cost_price: Number(cost), quantity: Number(qty)};
  }
  a32xManualLoading = true;
  fields.disabled = true;
  tradeFields.disabled = true;
  status.textContent = '正在保存期初持仓…';
  try {
    const res = await fetch('/api/a3-2x/manual-holdings', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({holdings})
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    status.textContent = Object.keys(holdings).length ? '已保存期初持仓。' : '已清空期初持仓。';
    renderA32xManualLedger(result.ledger);
  } catch (err) {
    status.textContent = '保存失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    tradeFields.disabled = false;
    a32xManualLoading = false;
  }
}

function setA32xManualTradeEditing(trade) {
  a32xEditingTradeId = trade ? trade.id : null;
  const form = document.getElementById('a32xManualTradeForm');
  const status = document.getElementById('a32xManualTradeStatus');
  document.getElementById('a32xManualTradeSubmit').textContent = trade ? '保存修改' : '记录成交';
  document.getElementById('a32xManualTradeCancel').classList.toggle('hidden', !trade);
  if (trade) {
    form.elements.traded_at.value = formatLocalInput(trade.traded_at);
    form.elements.ticker.value = trade.ticker;
    form.elements.side.value = trade.side;
    form.elements.price.value = trade.price;
    form.elements.quantity.value = trade.quantity;
    status.textContent = '正在编辑 ' + trade.traded_at.replace('T', ' ') + ' 的 ' + trade.ticker + ' 成交。';
  } else {
    form.elements.traded_at.value = formatLocalInput(new Date());
    form.elements.price.value = '';
    form.elements.quantity.value = '';
    status.textContent = '';
  }
}

function editA32xManualTrade(id) {
  const trade = a32xManualTrades.find(item => item.id === id);
  if (!trade) return;
  setA32xManualTradeEditing(trade);
  document.getElementById('a32xManualTradeForm').scrollIntoView({behavior: 'smooth', block: 'center'});
}

function cancelA32xManualTradeEdit() {
  setA32xManualTradeEditing(null);
}

async function deleteA32xManualTrade(id) {
  if (a32xManualLoading) return;
  if (!confirm('确认删除这笔手动成交并重新计算持仓与盈亏吗？')) return;
  const fields = document.getElementById('a32xManualTradeFields');
  const status = document.getElementById('a32xManualTradeStatus');
  a32xManualLoading = true;
  fields.disabled = true;
  status.textContent = '正在删除成交…';
  try {
    const res = await fetch('/api/a3-2x/manual-trades/' + id, {method: 'DELETE'});
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderA32xManualLedger(result);
    status.textContent = '已删除成交，持仓与盈亏已重新计算。';
  } catch (err) {
    status.textContent = '删除失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    a32xManualLoading = false;
  }
}

async function saveA32xManualTrade(event) {
  event.preventDefault();
  const form = event.target;
  const fields = document.getElementById('a32xManualTradeFields');
  const status = document.getElementById('a32xManualTradeStatus');
  if (a32xManualLoading || fields.disabled) return;
  const editing = a32xEditingTradeId;
  const payload = Object.fromEntries(new FormData(form));
  a32xManualLoading = true;
  fields.disabled = true;
  status.textContent = editing ? '正在保存修改…' : '正在记录成交…';
  try {
    payload.traded_at = new Date(payload.traded_at).toISOString();
    const res = await fetch('/api/a3-2x/manual-trades' + (editing ? '/' + editing : ''), {
      method: editing ? 'PUT' : 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderA32xManualLedger(result);
    if (editing) {
      setA32xManualTradeEditing(null);
      status.textContent = '成交已修改，持仓与盈亏已重新计算。';
    } else {
      form.elements.price.value = '';
      form.elements.quantity.value = '';
      status.textContent = '成交已记录。';
    }
  } catch (err) {
    status.textContent = (editing ? '修改失败 · ' : '记录失败 · ') + err.message;
  } finally {
    fields.disabled = false;
    a32xManualLoading = false;
  }
}

function isMonthlyMomTab(tab) {
  return tab === 'monthly_mom' || tab === 'monthly_mom_invvol';
}

function renderMonthlyMom() {
  const d = mmData;
  if (!d) return;
  const usd = cents => cents == null ? '—' : (cents / 100).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  const clock = etClockParts();
  document.getElementById('mmTodayDate').textContent = clock.date + ' · ' + clock.weekday;
  document.getElementById('mmTodayClock').textContent = '美东时间 ET · 现在 ' + clock.time;
  const bar = document.getElementById('mmTodayBar');
  const inverse = CURRENT_TAB === 'monthly_mom_invvol';
  const mainModel = d.models?.[inverse ? 'monthly_invvol' : 'monthly_ew'] || {};
  document.getElementById('mmStrategyTitle').textContent = inverse ? '{{monthly:invvol}}' : '{{monthly:ew}}';
  document.getElementById('mmStrategyRule').textContent = inverse
    ? '卫星仓按近 20 个交易日的波动率倒数分配，波动较低的标的获得更高权重。'
    : '卫星仓对入选标的等权分配。现有手动账本和推送记录在此页。';
  document.getElementById('mm-manual').classList.toggle('hidden', inverse);
  document.getElementById('mmManualLink').hidden = inverse;
  const noticesBody = document.getElementById('mmNoticesBody');
  noticesBody.closest('.panel').classList.toggle('hidden', inverse);
  setStrategyHolding('mm', mainModel.waiting ? '等待首次建仓计划' : strategyHoldingText(mainModel.positions));
  const hasAction = !!mainModel.preview && /预计卖出|候选买入|配置 VOO|核对权重|再平衡/.test(mainModel.preview);
  bar.classList.toggle('action', hasAction);
  const gateText = d.gate === null ? '门控待确认' : (d.gate ? 'QQQ > SMA200（绿灯正常）' : 'QQQ <= SMA200（红灯全泊 SHY）');
  const [instruction, condition] = (mainModel.preview || '').split('。');
  document.getElementById('mmTodayTitle').textContent = instruction || mainModel.status || '等待收盘计划';
  document.getElementById('mmTodayDetail').textContent = [mainModel.preview && mainModel.status, condition, gateText,
    d.days_to_rebalance != null && `距下次月度调仓（${d.next_rebalance_day}）还有 ${d.days_to_rebalance} 个交易日`].filter(Boolean).join(' · ');
  document.getElementById('mmStatusMeta').textContent =
    `最新收盘 ${d.confirmed_day || '—'} · 默认 ${d.config.core_pct}% VOO / ${100 - d.config.core_pct}% 卫星(${d.config.satellite_slots}槽)`;

  const cfgForm = document.getElementById('mmConfigForm');
  cfgForm.elements.capital_usd.value = d.config.capital_usd;
  cfgForm.elements.core_pct.value = d.config.core_pct;
  cfgForm.elements.satellite_slots.value = d.config.satellite_slots;
  cfgForm.elements.use_sma200_gate.checked = !!d.config.use_sma200_gate;

  // 1. Dual paper comparison
  document.getElementById('mmCompareBody').innerHTML = ['monthly_ew', 'monthly_invvol'].map(mid => {
    const m = d.models[mid];
    if (!m) return '';
    const wr = m.closed ? `${(m.wins * 100 / m.closed).toFixed(1)}%（${m.wins}/${m.closed}）` : '暂无平仓';
    const retCls = m.pnl_cents >= 0 ? 'pos' : 'neg';
    const cagrTxt = m.cagr_pct == null ? '' : ` · 年化 ${m.cagr_pct}%`;
    return `<tr>
      <td><b>${esc(m.label)}</b><br><span class="muted">${esc(m.status)}</span></td>
      <td><b>${usd(m.equity_cents)}</b><br><span class="muted">本金 ${usd(m.capital_cents)}</span></td>
      <td class="${retCls}">${usd(m.pnl_cents)} (${m.return_pct >= 0 ? '+' : ''}${m.return_pct}%${cagrTxt})</td>
      <td class="neg">-${Number(m.drawdown_pct || 0).toFixed(2)}%</td>
      <td>${wr}</td>
      <td>${usd(m.fees)}</td>
      <td>${usd(m.cash_cents)}</td>
      <td class="muted">${esc(m.preview || '维持持仓')}</td>
    </tr>`;
  }).join('');

  // 2. Positions & fills & notices
  const cur = mainModel;
  document.getElementById('mmPosMeta').textContent = `${cur.label || ''} · 持仓 ${cur.positions?.length || 0} 项 · 净值 ${usd(cur.equity_cents)}`;
  document.getElementById('mmPosBody').innerHTML = (cur.positions && cur.positions.length) ? cur.positions.map(p => {
    const pnlCls = p.pnl_cents >= 0 ? 'pos' : 'neg';
    const emaCls = p.ema_cushion_pct == null ? 'muted' : (p.ema_cushion_pct >= 0 ? 'pos' : 'neg');
    return `<tr>
      <td>${fmtTicker(p.ticker, p.name_zh, true)}</td>
      <td><span class="badge b-c">${esc(p.role)}</span></td>
      <td>${Number(p.qty).toFixed(4)}</td>
      <td>$${Number(p.cost_price).toFixed(2)}</td>
      <td>$${Number(p.last_price).toFixed(2)}</td>
      <td>${p.actual_weight_pct.toFixed(1)}% / ${p.target_weight_pct.toFixed(1)}%</td>
      <td>${p.vol_20d == null ? '—' : p.vol_20d.toFixed(2) + '%'}</td>
      <td>${p.stop == null ? '—' : '$' + Number(p.stop).toFixed(2)}</td>
      <td class="${emaCls}">${p.ema_cushion_pct == null ? '—' : (p.ema_cushion_pct >= 0 ? '+' : '') + p.ema_cushion_pct.toFixed(2) + '%'}</td>
      <td class="${pnlCls}">${usd(p.pnl_cents)}</td>
    </tr>`;
  }).join('') : '<tr><td colspan="10" class="muted">暂无持仓（等待首个收盘计划后于次日开盘建仓）。</td></tr>';

  document.getElementById('mmFillsBody').innerHTML = (cur.trades && cur.trades.length) ? cur.trades.slice(0, 15).map(f => `<tr>
    <td>${esc(f.day)}</td>
    <td>${esc(f.ticker)}</td>
    <td>${f.side === 'buy' ? '<span class="pos">买入</span>' : '<span class="neg">卖出</span>'}</td>
    <td>$${Number(f.price).toFixed(2)}</td>
    <td>${Number(f.qty).toFixed(4)}</td>
    <td>${usd(f.fee)}</td>
    <td>${esc(f.reason)}</td>
  </tr>`).join('') : '<tr><td colspan="7" class="muted">尚无模拟成交记录。</td></tr>';

  noticesBody.innerHTML = (d.notices && d.notices.length) ? d.notices.map(n => `<tr>
    <td>${esc((n.sent_at || '').slice(0, 16).replace('T', ' '))}</td>
    <td>${esc(n.day)}</td>
    <td>${n.kind === 'plan' ? '开盘计划' : '成交通知'}</td>
    <td>${esc(n.status)}</td>
    <td>${esc(n.summary)}</td>
  </tr>`).join('') : '<tr><td colspan="5" class="muted">暂无推送记录（仅在月初调仓、止损或门控切换时发送）。</td></tr>';

  // 3. Candidates Top 15
  document.getElementById('mmCandMeta').textContent = `信号日 ${d.signal_day || '—'} · 0.5×60D + 0.5×20D · #1–#${d.config.satellite_slots} 入选`;
  document.getElementById('mmCandBody').innerHTML = (d.candidates && d.candidates.length) ? d.candidates.map(c => {
    const zoneCls = c.rank <= d.config.satellite_slots ? 'badge-now' : (c.rank <= d.config.satellite_slots + 3 ? 'b-a' : 'b-c');
    return `<tr class="${c.rank <= d.config.satellite_slots ? 'row-now' : ''}">
      <td>#${c.rank} <span class="badge ${zoneCls}">${esc(c.zone)}</span></td>
      <td>${fmtTicker(c.ticker, c.name_zh, true)}</td>
      <td>$${Number(c.close).toFixed(2)}</td>
      <td><b>${Number(c.score).toFixed(2)}</b></td>
      <td>${Number(c.chg_20d).toFixed(1)}% / ${Number(c.chg_60d).toFixed(1)}%</td>
      <td>${Number(c.rsi_14).toFixed(1)}</td>
      <td>${Number(c.vol_20d).toFixed(2)}%</td>
      <td>$${Number(c.stop_loss).toFixed(2)}</td>
      <td>${c.ew_weight_pct.toFixed(1)}%</td>
      <td>${c.invvol_weight_pct.toFixed(1)}%</td>
      <td>${c.in_below_ema ? '<span class="neg">破EMA20</span>' : '<span class="pos">正常</span>'}</td>
    </tr>`;
  }).join('') : '<tr><td colspan="11" class="muted">暂无候波动量标的。</td></tr>';

  // 4. 10Y Replay sweep & benchmarks
  const rp = d.replay || {};
  document.getElementById('mmSweepBody').innerHTML = (rp.ratio_sweep || []).map(row => {
    const isRec = row.core_pct === 40;
    const ew = row.monthly_ew, iv = row.monthly_invvol;
    return `<tr class="${isRec ? 'row-now' : ''}">
      <td><b>${row.core_pct}% / ${row.sat_pct}%</b>${isRec ? ' <span class="badge badge-now">推荐</span>' : ''}</td>
      <td>${ew.cagr_pct}% (-${ew.drawdown_pct}%)</td>
      <td><b>${ew.calmar}</b></td>
      <td>${ew.holdout_cagr_pct}%</td>
      <td>${iv.cagr_pct}% (-${iv.drawdown_pct}%)</td>
      <td class="pos">+${iv.y2025_ret}%</td>
    </tr>`;
  }).join('');

  const benchOrder = [
    ['monthly_ew_40_60', '月度等权 (40/60 推荐)'],
    ['monthly_invvol_40_60', '月度波动率倒数 (40/60)'],
    ['monthly_ew_60_40', '月度等权 (60/40)'],
    ['weekly_buf_60_40', '原版周度留仓 (60/40)'],
    ['VOO', 'VOO 买入持有'],
    ['QQQ', 'QQQ 买入持有'],
  ];
  document.getElementById('mmBenchBody').innerHTML = benchOrder.map(([k, lbl]) => {
    const item = (rp.accounts || {})[k];
    if (!item || !item.full) return '';
    const f = item.full, y19 = item.years['2019'], y25 = item.years['2025'];
    return `<tr class="${k === 'monthly_ew_40_60' ? 'row-now' : ''}">
      <td><b>${esc(lbl)}</b></td>
      <td>+${f.return_pct}%</td>
      <td><b>${f.cagr_pct}%</b></td>
      <td class="neg">-${f.drawdown_pct}%</td>
      <td>${f.sharpe} / ${f.calmar}</td>
      <td>${y19.return_pct >= 0 ? '+' : ''}${y19.return_pct}% / ${y25.return_pct >= 0 ? '+' : ''}${y25.return_pct}%</td>
    </tr>`;
  }).join('');

  // Populate datalist for manual ticker entry
  const dl = document.getElementById('mmSymbolList');
  if (dl && !dl.children.length && d.manual_symbols) {
    dl.innerHTML = d.manual_symbols.map(s => `<option value="${esc(s)}"></option>`).join('');
  }
}

async function loadMonthlyMom() {
  if (!mmManualLoading && !document.getElementById('mmManualTradeFields').disabled) {
    loadMmManualValuation();
  }
  loadMmManualHoldings();
  const request = ++mmRequest;
  try {
    const res = await fetch('/api/monthly-momentum', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const data = await res.json();
    if (request !== mmRequest) return;
    mmData = data;
    renderMonthlyMom();
  } catch (err) {
    if (request === mmRequest) {
      document.getElementById('mmStatusMeta').textContent = '读取失败 · ' + err.message;
    }
  }
}

async function saveMonthlyMomConfig(event) {
  event.preventDefault();
  const form = event.target;
  const payload = {
    capital_usd: Number(form.elements.capital_usd.value),
    core_pct: Number(form.elements.core_pct.value),
    satellite_slots: Number(form.elements.satellite_slots.value),
    use_sma200_gate: form.elements.use_sma200_gate.checked,
  };
  const msg = document.getElementById('mmConfigMsg');
  msg.textContent = '正在保存配置…';
  try {
    const res = await fetch('/api/monthly-momentum/config', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const out = await res.json();
    if (!res.ok) throw new Error(out.error || 'HTTP ' + res.status);
    msg.textContent = '配置已保存（新开仓或重置后生效于本金）。';
    showToast('月度动量配置已更新');
    await loadMonthlyMom();
  } catch (err) {
    msg.textContent = '保存失败 · ' + err.message;
  }
}

async function runMonthlyMom() {
  if (mmSubmitting) return;
  mmSubmitting = true;
  const btn = document.getElementById('mmRunBtn');
  btn.disabled = true;
  btn.textContent = '正在同步…';
  try {
    const res = await fetch('/api/run/monthly-momentum', {method: 'POST'});
    const result = await res.json();
    showToast(result.message || '同步完成');
  } catch (err) {
    showToast('同步失败 · ' + err.message);
  } finally {
    mmSubmitting = false;
    btn.disabled = false;
    btn.textContent = '同步两账户并检查纯海龟推送';
    await loadMonthlyMom();
  }
}

async function resetMonthlyMom() {
  if (!confirm('确认重置「{{strategy:monthly_mom}}」的双模拟账户与模拟成交记录吗？（不会影响你的手动实盘账本）')) return;
  try {
    const res = await fetch('/api/monthly-momentum/reset', {method: 'POST'});
    const out = await res.json();
    if (!res.ok) throw new Error(out.error || 'HTTP ' + res.status);
    showToast(out.message || '已重置模拟账户');
    await loadMonthlyMom();
  } catch (err) {
    showToast('重置失败 · ' + err.message);
  }
}

function renderMmInitDraft() {
  const body = document.getElementById('mmInitHoldingsBody');
  const entries = Object.entries(mmInitDraft);
  if (!entries.length) {
    body.innerHTML = '<tr><td colspan="4" class="muted">暂无期初持仓行（可添加或直接通过上方记录成交建仓）。</td></tr>';
    return;
  }
  body.innerHTML = entries.map(([sym, h]) => `<tr>
    <td><b>${esc(sym)}</b></td>
    <td>$${Number(h.cost_price).toFixed(4)}</td>
    <td>${h.quantity}</td>
    <td><button type="button" class="btn-light" onclick="removeMmInitHolding('${esc(sym)}')">移除</button></td>
  </tr>`).join('');
}

function addMmInitHolding() {
  const form = document.getElementById('mmManualForm');
  const sym = form.elements.initTicker.value.trim().toUpperCase();
  const cost = Number(form.elements.initCost.value);
  const qty = Number(form.elements.initQty.value);
  const status = document.getElementById('mmManualStatus');
  if (!sym || !(cost > 0) || !(qty > 0)) {
    status.textContent = '请填写有效标的、成本价和数量。';
    return;
  }
  mmInitDraft[sym] = {cost_price: cost, quantity: qty};
  form.elements.initTicker.value = '';
  form.elements.initCost.value = '';
  form.elements.initQty.value = '';
  status.textContent = `已暂存 ${sym}，点击「保存期初持仓」写入账本。`;
  renderMmInitDraft();
}

function removeMmInitHolding(sym) {
  delete mmInitDraft[sym];
  renderMmInitDraft();
}

async function loadMmManualValuation(reset = false) {
  if (mmValuationLoading && !reset) return;
  mmValuationLoading = true;
  const request = ++mmValuationRequest;
  const pnl = document.getElementById('mmManualUnrealized');
  const details = document.getElementById('mmManualQuotes');
  const usd = (value, digits = 2) => Number(value).toLocaleString('en-US', {
    style: 'currency', currency: 'USD', maximumFractionDigits: digits,
  });
  if (reset) {
    pnl.textContent = '—';
    details.textContent = '正在读取行情…';
  }
  try {
    const res = await fetch('/api/monthly-momentum/manual-valuation', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const valuation = await res.json();
    if (request !== mmValuationRequest) return;
    pnl.textContent = valuation.pnl === null ? '—' : usd(valuation.pnl);
    const quotes = Object.entries(valuation.quotes).map(([ticker, quote]) =>
      ticker + ' ' + usd(quote.price, 4) + '（' + quote.source + '）· ' + usd(quote.pnl));
    if (valuation.missing.length) quotes.push('暂无行情：' + valuation.missing.join('、'));
    details.textContent = quotes.join(' / ');
  } catch (err) {
    if (request !== mmValuationRequest) return;
    pnl.textContent = '—';
    details.textContent = '暂时无法读取行情';
  } finally {
    if (request === mmValuationRequest) mmValuationLoading = false;
  }
}

function renderMmManualLedger(ledger) {
  const put = (id, text) => { document.getElementById(id).textContent = text; };
  const money = value => Number(value).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  const positions = Object.entries(ledger.holdings).map(([t, p]) =>
    `${t} ${p.quantity} 股（均价 $${Number(p.cost_price).toFixed(4)}）`
  );
  put('mmManualPositions', positions.length ? positions.join(' / ') : '当前手动持仓为空');
  put('mmManualProfit', money(ledger.profit));
  put('mmManualLoss', money(ledger.loss));
  put('mmManualPnl', money(ledger.pnl));
  put('mmManualWinRate', ledger.sells
    ? `${(ledger.wins * 100 / ledger.sells).toFixed(1)}%（${ledger.wins}/${ledger.sells}）`
    : '尚无卖出');
  const history = document.getElementById('mmManualHistory');
  mmManualTrades = ledger.trades;
  history.replaceChildren();
  for (const t of ledger.trades) {
    const row = history.insertRow();
    for (const v of [
      new Date(t.traded_at).toLocaleString('zh-CN', {hour12: false}), t.ticker, t.side === 'buy' ? '买入' : '卖出',
      '$' + t.price, t.quantity, t.pnl === null ? '—' : money(t.pnl)
    ]) row.insertCell().textContent = v;
    const actions = row.insertCell();
    const edit = document.createElement('button');
    edit.type = 'button';
    edit.className = 'btn-light';
    edit.textContent = '编辑';
    edit.onclick = () => editMmManualTrade(t.id);
    const del = document.createElement('button');
    del.type = 'button';
    del.className = 'btn-light';
    del.style.marginLeft = '6px';
    del.textContent = '删除';
    del.onclick = () => deleteMmManualTrade(t.id);
    actions.append(edit, del);
  }
  if (!ledger.trades.length) {
    const cell = history.insertRow().insertCell();
    cell.colSpan = 7;
    cell.textContent = '尚无手动成交记录。';
  }
  const opening = document.getElementById('mmManualForm');
  opening.classList.toggle('hidden', ledger.trades.length > 0);
  if (!ledger.trades.length) {
    mmInitDraft = {};
    for (const [ticker, item] of Object.entries(ledger.holdings)) {
      mmInitDraft[ticker] = {cost_price: Number(item.cost_price), quantity: Number(item.quantity)};
    }
    renderMmInitDraft();
  }
  if (mmEditingTradeId && !ledger.trades.some(t => t.id === mmEditingTradeId)) setMmManualTradeEditing(null);
  loadMmManualValuation(true);
}

async function loadMmManualHoldings() {
  const fields = document.getElementById('mmManualFields');
  const tradeFields = document.getElementById('mmManualTradeFields');
  if (!tradeFields.disabled || mmManualLoading) return;
  mmManualLoading = true;
  const status = document.getElementById('mmManualTradeStatus');
  try {
    const res = await fetch('/api/monthly-momentum/manual-trades', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    renderMmManualLedger(await res.json());
    const time = document.getElementById('mmManualTradeForm').elements.traded_at;
    if (!time.value) time.value = formatLocalInput(new Date());
    status.textContent = '';
    fields.disabled = false;
    tradeFields.disabled = false;
  } catch (err) {
    status.textContent = '读取手动交易失败 · ' + err.message;
  } finally {
    mmManualLoading = false;
  }
}

async function saveMmManualHoldings(event) {
  event.preventDefault();
  const fields = document.getElementById('mmManualFields');
  const tradeFields = document.getElementById('mmManualTradeFields');
  if (mmManualLoading || fields.disabled) return;
  const status = document.getElementById('mmManualStatus');
  mmManualLoading = true;
  fields.disabled = true;
  tradeFields.disabled = true;
  status.textContent = '正在保存期初持仓…';
  try {
    const res = await fetch('/api/monthly-momentum/manual-holdings', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({holdings: mmInitDraft})
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    status.textContent = Object.keys(mmInitDraft).length ? '已保存期初持仓。' : '已清空期初持仓。';
    renderMmManualLedger(result.ledger);
  } catch (err) {
    status.textContent = '保存失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    tradeFields.disabled = false;
    mmManualLoading = false;
  }
}

function setMmManualTradeEditing(trade) {
  mmEditingTradeId = trade ? trade.id : null;
  const form = document.getElementById('mmManualTradeForm');
  const status = document.getElementById('mmManualTradeStatus');
  document.getElementById('mmManualTradeSubmit').textContent = trade ? '保存修改' : '记录成交';
  document.getElementById('mmManualTradeCancel').classList.toggle('hidden', !trade);
  if (trade) {
    form.elements.traded_at.value = formatLocalInput(trade.traded_at);
    form.elements.ticker.value = trade.ticker;
    form.elements.side.value = trade.side;
    form.elements.price.value = trade.price;
    form.elements.quantity.value = trade.quantity;
    status.textContent = '正在编辑 ' + trade.traded_at.replace('T', ' ') + ' 的 ' + trade.ticker + ' 成交。';
  } else {
    form.elements.traded_at.value = formatLocalInput(new Date());
    form.elements.price.value = '';
    form.elements.quantity.value = '';
    status.textContent = '';
  }
}

function editMmManualTrade(id) {
  const trade = mmManualTrades.find(item => item.id === id);
  if (!trade) return;
  setMmManualTradeEditing(trade);
  document.getElementById('mmManualTradeForm').scrollIntoView({behavior: 'smooth', block: 'center'});
}

function cancelMmManualTradeEdit() {
  setMmManualTradeEditing(null);
}

async function deleteMmManualTrade(id) {
  if (mmManualLoading) return;
  if (!confirm('确认删除这笔手动成交并重新计算持仓与盈亏吗？')) return;
  const fields = document.getElementById('mmManualTradeFields');
  const status = document.getElementById('mmManualTradeStatus');
  mmManualLoading = true;
  fields.disabled = true;
  status.textContent = '正在删除成交…';
  try {
    const res = await fetch('/api/monthly-momentum/manual-trades/' + id, {method: 'DELETE'});
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderMmManualLedger(result);
    status.textContent = '已删除成交，持仓与盈亏已重新计算。';
  } catch (err) {
    status.textContent = '删除失败 · ' + err.message;
  } finally {
    fields.disabled = false;
    mmManualLoading = false;
  }
}

async function saveMmManualTrade(event) {
  event.preventDefault();
  const form = event.target;
  const fields = document.getElementById('mmManualTradeFields');
  const status = document.getElementById('mmManualTradeStatus');
  if (mmManualLoading || fields.disabled) return;
  const editing = mmEditingTradeId;
  const payload = Object.fromEntries(new FormData(form));
  payload.ticker = String(payload.ticker || '').trim().toUpperCase();
  mmManualLoading = true;
  fields.disabled = true;
  status.textContent = editing ? '正在保存修改…' : '正在记录成交…';
  try {
    payload.traded_at = new Date(payload.traded_at).toISOString();
    const res = await fetch('/api/monthly-momentum/manual-trades' + (editing ? '/' + editing : ''), {
      method: editing ? 'PUT' : 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)
    });
    const result = await res.json();
    if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
    renderMmManualLedger(result);
    if (editing) {
      setMmManualTradeEditing(null);
      status.textContent = '成交已修改，持仓与盈亏已重新计算。';
    } else {
      form.elements.price.value = '';
      form.elements.quantity.value = '';
      status.textContent = '成交已记录。';
    }
  } catch (err) {
    status.textContent = (editing ? '修改失败 · ' : '记录失败 · ') + err.message;
  } finally {
    fields.disabled = false;
    mmManualLoading = false;
  }
}

function openingTimes(epoch) {
  if (!epoch) return '等待交易日历';
  const instant = new Date(epoch * 1000);
  const clock = timeZone => instant.toLocaleTimeString('zh-CN', {timeZone, hour:'2-digit', minute:'2-digit', hourCycle:'h23'});
  return '常规开盘 · 美东 ' + clock('America/New_York') + ' / 北京 ' + clock('Asia/Shanghai');
}

function isDonchianTab(tab) {
  return tab === 'donchian' || tab === 'donchian_core40';
}

function renderDonchianDaily(d, model, field) {
  const plan = d.daily_plan;
  const pending = plan?.phase === 'pending';
  const preview = pending ? model.preview : '';
  const action = !!preview && (preview.includes('预计买入') || preview.includes('预计卖出') || preview.includes('配置 VOO 底仓'));
  const bar = field('TodayBar');
  bar.classList.toggle('action', action);
  bar.classList.toggle('settled', !!plan && !pending);
  field('TodayDate').textContent = plan?.due || '等待交易日';
  let title = '等待收盘信号，暂无可执行计划';
  const lines = [];
  if (plan) {
    lines.push('信号日（美东收盘） ' + plan.signal_day + ' ｜ ' + openingTimes(plan.opening));
    if (pending) {
      title = (plan.rebuilt ? '历史补算 · ' : '') + (preview || '等待开盘计划');
      const status = plan.note === '等待下一交易日开盘' && Date.now() >= plan.opening * 1000
        ? '等待开盘行情与模拟核算' : plan.note;
      lines.push(status + '。模拟盘按当日开盘价计入滑点核算。');
    } else {
      const fills = (model.trades || []).filter(f => f.day === plan.due);
      title = (plan.rebuilt ? '历史补算 · ' : '') + (plan.phase === 'closed' ? '已收盘结算' : '已核算开盘');
      lines.push(fills.length ? '模拟成交 · ' + fills.slice().reverse().map(f =>
        (f.side === 'buy' ? '买入 ' : '卖出 ') + f.ticker + ' ' + f.qty + ' 股（' + f.reason + '）').join('，')
        : '本交易日暂无模拟成交');
      lines.push(plan.note);
    }
  }
  lines.push('个股开盘跌穿止损按开盘价处理；盘中触及止损，收盘后用当日最低价核验。');
  field('TodayTitle').textContent = title;
  field('TodayDetail').textContent = lines.join('\n');
}

function renderDonchian(d, tab) {
  const pure = tab === 'donchian';
  const model = pure ? 'donchian_pure' : 'donchian_core40';
  const prefix = pure ? 'don' : 'donCore';
  const field = name => document.getElementById(prefix + name);
  const cur = d.models[model];
  if (!cur) throw new Error('缺少该策略的模拟账户数据');
  const usd = cents => cents == null ? '—' : (cents / 100).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  setStrategyHolding(prefix, cur.waiting ? '等待首次建仓计划' : '当前模拟持仓 · ' + strategyHoldingText(cur.positions));
  renderDonchianDaily(d, cur, field);
  const slots = d.config.satellite_slots;
  const stocks = cur.positions.filter(p => p.role === '海龟突破').length;
  const allocation = pure ? '纯海龟' : `${d.config.core_pct}% VOO / ${100 - d.config.core_pct}% 海龟`;
  field('StatusMeta').textContent = `最新收盘 ${d.confirmed_day || '—'} · ${allocation} · 个股已用 ${stocks} / ${slots} 槽`;

  const wr = cur.closed ? `${(cur.wins * 100 / cur.closed).toFixed(1)}%（${cur.wins}/${cur.closed}）` : '暂无平仓';
  const retCls = cur.pnl_cents >= 0 ? 'pos' : 'neg';
  const cagrTxt = cur.cagr_pct == null ? '' : ` · 年化 ${cur.cagr_pct}%`;
  field('CompareBody').innerHTML = `<tr>
    <td><b>${esc(cur.label)}</b><br><span class="muted">${esc(cur.status)}</span></td>
    <td><b>${usd(cur.equity_cents)}</b><br><span class="muted">本金 ${usd(cur.capital_cents)}</span></td>
    <td class="${retCls}">${usd(cur.pnl_cents)} (${cur.return_pct >= 0 ? '+' : ''}${cur.return_pct}%${cagrTxt})</td>
    <td class="neg">-${Number(cur.drawdown_pct || 0).toFixed(2)}%</td>
    <td>${wr}</td>
    <td>${usd(cur.fees)}</td>
    <td>${usd(cur.cash_cents)}</td>
    <td class="muted">${esc(cur.preview || '延续持仓')}</td>
  </tr>`;
  field('PosMeta').textContent = `${cur.label || ''} · 持仓 ${cur.positions?.length || 0} 项 · 净值 ${usd(cur.equity_cents)}`;
  field('PosBody').innerHTML = (cur.positions && cur.positions.length) ? cur.positions.map(p => {
    const pnlCls = p.pnl_cents >= 0 ? 'pos' : 'neg';
    let riskHtml = '<span class="pos">趋势正常</span>';
    if (p.ticker === 'VOO' || p.ticker === 'SHY') riskHtml = '<span class="muted">—</span>';
    else if (p.in_below_low10) riskHtml = '<span class="neg">跌破10日低点</span>';
    else if (p.in_below_ema) riskHtml = '<span class="neg">破EMA20</span>';
    return `<tr>
      <td>${fmtTicker(p.ticker, p.name_zh, true)}</td>
      <td><span class="badge b-c">${esc(p.role)}</span></td>
      <td>${Number(p.qty).toFixed(4)}</td>
      <td>$${Number(p.cost_price).toFixed(2)}</td>
      <td>$${Number(p.last_price).toFixed(2)}</td>
      <td>${p.actual_weight_pct.toFixed(1)}% / ${p.target_weight_pct.toFixed(1)}%</td>
      <td>${p.stop == null ? '—' : '$' + Number(p.stop).toFixed(2)}</td>
      <td>${riskHtml}</td>
      <td class="${pnlCls}">${usd(p.pnl_cents)}</td>
    </tr>`;
  }).join('') : '<tr><td colspan="9" class="muted">暂无持仓（等待首个可执行计划后于次日开盘建仓）。</td></tr>';

  field('FillsBody').innerHTML = (cur.trades && cur.trades.length) ? cur.trades.slice(0, 15).map(f => `<tr>
    <td>${esc(f.day)}</td><td>${esc(f.ticker)}</td>
    <td>${f.side === 'buy' ? '<span class="pos">买入</span>' : '<span class="neg">卖出</span>'}</td>
    <td>$${Number(f.price).toFixed(2)}</td><td>${Number(f.qty).toFixed(4)}</td>
    <td>${usd(f.fee)}</td><td>${esc(f.reason)}</td>
  </tr>`).join('') : '<tr><td colspan="7" class="muted">尚无模拟成交记录。</td></tr>';

  if (pure) {
    field('NoticesBody').innerHTML = (d.notices && d.notices.length) ? d.notices.map(n => `<tr>
      <td>${esc((n.sent_at || '').slice(0, 16).replace('T', ' '))}</td>
      <td>${esc(n.day)}</td><td>${n.kind === 'plan' ? '开盘计划' : '成交通知'}</td>
      <td>${esc(n.status)}</td><td>${esc(n.summary)}</td>
    </tr>`).join('') : '<tr><td colspan="5" class="muted">暂无推送记录（仅在新突破买入或触发退出时发送）。</td></tr>';
  }

  field('CandMeta').textContent = `信号日 ${d.signal_day || '—'} · 放量 ≥ 1.2x 突破 20D 高点 · 共 ${(d.candidates || []).length} 只候选`;
  field('CandBody').innerHTML = (d.candidates && d.candidates.length) ? d.candidates.map(c => {
    const zoneCls = c.rank <= d.config.satellite_slots ? 'badge-now' : 'b-c';
    return `<tr class="${c.rank <= d.config.satellite_slots ? 'row-now' : ''}">
      <td>#${c.rank} <span class="badge ${zoneCls}">${esc(c.zone)}</span></td>
      <td>${fmtTicker(c.ticker, c.name_zh, true)}</td>
      <td>$${Number(c.close).toFixed(2)}</td>
      <td><b>${Number(c.score).toFixed(2)}</b></td>
      <td>${Number(c.chg_20d).toFixed(1)}% / ${Number(c.chg_60d).toFixed(1)}%</td>
      <td>${fmtVolRatio(c.vol_ratio)}</td>
      <td>${Number(c.rsi_14).toFixed(1)}</td>
      <td>$${Number(c.low_10d || 0).toFixed(2)}</td>
      <td>$${Number(c.stop_loss).toFixed(2)}</td>
      <td>${c.in_exit ? '<span class="neg">触及退出</span>' : '<span class="pos">突破有效</span>'}</td>
    </tr>`;
  }).join('') : '<tr><td colspan="10" class="muted">当前交易日暂无满足 20 日放量突破条件的标的（闲置仓位泊 SHY）。</td></tr>';

  const rp = d.replay || {};
  const researchKey = pure ? 'donchian_20' : 'donchian_core40';
  const cCols = [researchKey, 'QQQ', 'VOO'];
  field('BenchBody').innerHTML = (rp.benchmarks || []).filter(row => cCols.includes(row.key)).map(row => {
    const isHL = row.key === researchKey;
    return `<tr class="${isHL ? 'row-now' : ''}">
      <td><b>${esc(row.label)}</b></td>
      <td>$${Number(row.end_usd).toLocaleString('en-US', {maximumFractionDigits: 0})}</td>
      <td><b>${row.cagr_pct}%</b></td>
      <td class="neg">-${row.max_dd_pct}%</td>
      <td>${row.sharpe} / ${row.calmar}</td>
      <td class="${row.ret_2022 >= 0 ? 'pos' : 'neg'}">${row.ret_2022 >= 0 ? '+' : ''}${row.ret_2022}%</td>
      <td><b>${row.base_5y_p50}%</b></td>
      <td class="pos">${row.bear_5y_p50}%</td>
    </tr>`;
  }).join('');

  const cMap = rp.crisis || {};
  const cLabels = rp.crisis_labels || {};
  field('CrisisBody').innerHTML = Object.entries(cLabels).map(([ck, clbl]) => {
    const cells = cCols.map(k => {
      const v = (cMap[k] || {})[ck];
      if (v == null) return '<td>—</td>';
      return `<td class="${v >= 0 ? 'pos' : 'neg'}">${v >= 0 ? '+' : ''}${v}%</td>`;
    }).join('');
    return `<tr><td><b>${esc(clbl)}</b></td>${cells}</tr>`;
  }).join('');
}

function renderDonchianSettings(d) {
  const cfgForm = document.getElementById('donConfigForm');
  cfgForm.elements.capital_usd.value = d.config.capital_usd;
  cfgForm.elements.core_pct.value = d.config.core_pct;
  cfgForm.elements.satellite_slots.value = d.config.satellite_slots;
  cfgForm.elements.use_sma200_gate.checked = !!d.config.use_sma200_gate;

  donLedger.refresh(d.manual_symbols);
}

async function loadDonchian() {
  const tab = CURRENT_TAB;
  if (tab === 'settings') donLedger.refresh();
  if (tab === 'donchian') pureLedger.refresh();
  const request = ++donRequest;
  try {
    const res = await fetch('/api/donchian', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const data = await res.json();
    if (request !== donRequest) return;
    if (tab === 'settings') renderDonchianSettings(data);
    else if (isDonchianTab(tab)) {
      renderDonchian(data, tab);
      if (tab === 'donchian') pureLedger.setSymbols(data.manual_symbols);
    }
  } catch (err) {
    if (request === donRequest) {
      if (tab === 'settings') {
        document.getElementById('donConfigMsg').textContent = '读取失败 · ' + err.message;
      } else if (isDonchianTab(tab)) {
        const prefix = tab === 'donchian' ? 'don' : 'donCore';
        document.getElementById(prefix + 'StatusMeta').textContent = '读取失败 · ' + err.message;
        document.getElementById(prefix + 'TodayBar').classList.remove('action', 'settled');
        setStrategyHolding(prefix, '读取失败，请刷新后核对持仓');
        document.getElementById(prefix + 'TodayTitle').textContent = '读取失败，请刷新后核对最新计划';
        document.getElementById(prefix + 'TodayDetail').textContent = err.message;
      }
    }
  }
}

async function saveDonchianConfig(event) {
  event.preventDefault();
  const form = event.target;
  const payload = {
    capital_usd: Number(form.elements.capital_usd.value),
    core_pct: Number(form.elements.core_pct.value),
    satellite_slots: Number(form.elements.satellite_slots.value),
    use_sma200_gate: form.elements.use_sma200_gate.checked,
  };
  const msg = document.getElementById('donConfigMsg');
  msg.textContent = '正在保存配置…';
  try {
    const res = await fetch('/api/donchian/config', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const out = await res.json();
    if (!res.ok) throw new Error(out.error || 'HTTP ' + res.status);
    msg.textContent = '配置已保存（新开仓或重置后生效于本金）。';
    showToast('海龟突破配置已更新');
    await loadDonchian();
  } catch (err) {
    msg.textContent = '保存失败 · ' + err.message;
  }
}

async function runDonchian() {
  if (donSubmitting) return;
  donSubmitting = true;
  const btn = document.getElementById('donRunBtn');
  btn.disabled = true;
  btn.textContent = '正在同步…';
  try {
    const res = await fetch('/api/run/donchian', {method: 'POST'});
    const result = await res.json();
    showToast(result.message || '同步完成');
  } catch (err) {
    showToast('同步失败 · ' + err.message);
  } finally {
    donSubmitting = false;
    btn.disabled = false;
    btn.textContent = '同步两账户并检查纯海龟推送';
    await loadDonchian();
  }
}

async function resetDonchian() {
  if (!confirm('确认重置「海龟突破 · Donchian」的双模拟账户与模拟成交记录吗？（不会影响手动实盘账本）')) return;
  try {
    const res = await fetch('/api/donchian/reset', {method: 'POST'});
    const out = await res.json();
    if (!res.ok) throw new Error(out.error || 'HTTP ' + res.status);
    showToast(out.message || '已重置模拟账户');
    await loadDonchian();
  } catch (err) {
    showToast('重置失败 · ' + err.message);
  }
}

function makeDonManualLedger(prefix, api) {
  const field = name => document.getElementById(prefix + name);
  let donManualLoading = false;
  let donEditingTradeId = null;
  let donManualTrades = [];
  let donInitDraft = {};
  let donValuationRequest = 0;
  let donValuationLoading = false;

  function renderDonInitDraft() {
    const body = field('InitHoldingsBody');
    const entries = Object.entries(donInitDraft);
    if (!entries.length) {
      body.innerHTML = '<tr><td colspan="4" class="muted">暂无期初持仓行。</td></tr>';
      return;
    }
    body.innerHTML = entries.map(([sym, h]) => `<tr>
      <td><b>${esc(sym)}</b></td><td>$${Number(h.cost_price).toFixed(4)}</td><td>${h.quantity}</td>
      <td><button type="button" class="btn-light" data-remove-holding="${esc(sym)}">移除</button></td>
    </tr>`).join('');
  }

  function addDonInitHolding() {
    const form = field('ManualForm');
    const sym = form.elements.initTicker.value.trim().toUpperCase();
    const cost = Number(form.elements.initCost.value);
    const qty = Number(form.elements.initQty.value);
    const status = field('ManualStatus');
    if (!sym || !(cost > 0) || !(qty > 0)) {
      status.textContent = '请填写有效标的、成本价和数量。';
      return;
    }
    donInitDraft[sym] = {cost_price: cost, quantity: qty};
    form.elements.initTicker.value = ''; form.elements.initCost.value = ''; form.elements.initQty.value = '';
    status.textContent = `已暂存 ${sym}，点击「保存期初持仓」写入账本。`;
    renderDonInitDraft();
  }

  function removeDonInitHolding(sym) {
    delete donInitDraft[sym];
    renderDonInitDraft();
  }

  async function loadDonManualValuation(reset = false) {
    if (donValuationLoading && !reset) return;
    donValuationLoading = true;
    const request = ++donValuationRequest;
    const pnl = field('ManualUnrealized');
    const details = field('ManualQuotes');
    const usd = (v, d = 2) => Number(v).toLocaleString('en-US', {style: 'currency', currency: 'USD', maximumFractionDigits: d});
    if (reset) { pnl.textContent = '—'; details.textContent = '正在读取行情…'; }
    try {
      const res = await fetch(api + '/manual-valuation', {cache: 'no-store'});
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const val = await res.json();
      if (request !== donValuationRequest) return;
      pnl.textContent = val.pnl === null ? '—' : usd(val.pnl);
      const quotes = Object.entries(val.quotes).map(([t, q]) => `${t} ${usd(q.price, 4)}（${q.source}）· ${usd(q.pnl)}`);
      if (val.missing.length) quotes.push('暂无行情：' + val.missing.join('、'));
      details.textContent = quotes.join(' / ');
    } catch (err) {
      if (request === donValuationRequest) { pnl.textContent = '—'; details.textContent = '暂时无法读取行情'; }
    } finally {
      if (request === donValuationRequest) donValuationLoading = false;
    }
  }

  function renderDonManualLedger(ledger) {
    const put = (id, text) => { field(id).textContent = text; };
    const money = v => Number(v).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
    const positions = Object.entries(ledger.holdings).map(([t, p]) => `${t} ${p.quantity} 股（均价 $${Number(p.cost_price).toFixed(4)}）`);
    put('ManualPositions', positions.length ? positions.join(' / ') : '当前手动持仓为空');
    put('ManualProfit', money(ledger.profit));
    put('ManualLoss', money(ledger.loss));
    put('ManualPnl', money(ledger.pnl));
    put('ManualWinRate', ledger.sells ? `${(ledger.wins * 100 / ledger.sells).toFixed(1)}%（${ledger.wins}/${ledger.sells}）` : '尚无卖出');
    const history = field('ManualHistory');
    donManualTrades = ledger.trades;
    history.replaceChildren();
    for (const t of ledger.trades) {
      const row = history.insertRow();
      for (const v of [new Date(t.traded_at).toLocaleString('zh-CN', {hour12: false}), t.ticker, t.side === 'buy' ? '买入' : '卖出', '$' + t.price, t.quantity, t.pnl === null ? '—' : money(t.pnl)]) {
        row.insertCell().textContent = v;
      }
      const actions = row.insertCell();
      const edit = document.createElement('button');
      edit.type = 'button'; edit.className = 'btn-light'; edit.textContent = '编辑';
      edit.onclick = () => editDonManualTrade(t.id);
      const del = document.createElement('button');
      del.type = 'button'; del.className = 'btn-light'; del.style.marginLeft = '6px'; del.textContent = '删除';
      del.onclick = () => deleteDonManualTrade(t.id);
      actions.append(edit, del);
    }
    if (!ledger.trades.length) {
      const cell = history.insertRow().insertCell();
      cell.colSpan = 7; cell.textContent = '尚无手动成交记录。';
    }
    field('ManualForm').classList.toggle('hidden', ledger.trades.length > 0);
    if (!ledger.trades.length) {
      donInitDraft = {};
      for (const [ticker, item] of Object.entries(ledger.holdings)) {
        donInitDraft[ticker] = {cost_price: Number(item.cost_price), quantity: Number(item.quantity)};
      }
      renderDonInitDraft();
    }
    if (donEditingTradeId && !ledger.trades.some(t => t.id === donEditingTradeId)) setDonManualTradeEditing(null);
    loadDonManualValuation(true);
  }

  async function loadDonManualHoldings() {
    const fields = field('ManualFields');
    const tradeFields = field('ManualTradeFields');
    if (!tradeFields.disabled || donManualLoading) return;
    donManualLoading = true;
    const status = field('ManualTradeStatus');
    try {
      const res = await fetch(api + '/manual-trades', {cache: 'no-store'});
      if (!res.ok) throw new Error('HTTP ' + res.status);
      renderDonManualLedger(await res.json());
      const time = field('ManualTradeForm').elements.traded_at;
      if (!time.value) time.value = formatLocalInput(new Date());
      status.textContent = ''; fields.disabled = false; tradeFields.disabled = false;
    } catch (err) {
      status.textContent = '读取手动交易失败 · ' + err.message;
    } finally {
      donManualLoading = false;
    }
  }

  async function saveDonManualHoldings(event) {
    event.preventDefault();
    const fields = field('ManualFields');
    const tradeFields = field('ManualTradeFields');
    if (donManualLoading || fields.disabled) return;
    const status = field('ManualStatus');
    donManualLoading = true; fields.disabled = true; tradeFields.disabled = true;
    status.textContent = '正在保存期初持仓…';
    try {
      const res = await fetch(api + '/manual-holdings', {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({holdings: donInitDraft})
      });
      const result = await res.json();
      if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
      status.textContent = Object.keys(donInitDraft).length ? '已保存期初持仓。' : '已清空期初持仓。';
      renderDonManualLedger(result.ledger);
    } catch (err) {
      status.textContent = '保存失败 · ' + err.message;
    } finally {
      fields.disabled = false; tradeFields.disabled = false; donManualLoading = false;
    }
  }

  function setDonManualTradeEditing(trade) {
    donEditingTradeId = trade ? trade.id : null;
    const form = field('ManualTradeForm');
    const status = field('ManualTradeStatus');
    field('ManualTradeSubmit').textContent = trade ? '保存修改' : '记录成交';
    field('ManualTradeCancel').classList.toggle('hidden', !trade);
    if (trade) {
      form.elements.traded_at.value = formatLocalInput(trade.traded_at);
      form.elements.ticker.value = trade.ticker; form.elements.side.value = trade.side;
      form.elements.price.value = trade.price; form.elements.quantity.value = trade.quantity;
      status.textContent = '正在编辑 ' + trade.traded_at.replace('T', ' ') + ' 的 ' + trade.ticker + ' 成交。';
    } else {
      form.elements.traded_at.value = formatLocalInput(new Date());
      form.elements.price.value = ''; form.elements.quantity.value = ''; status.textContent = '';
    }
  }

  function editDonManualTrade(id) {
    const trade = donManualTrades.find(item => item.id === id);
    if (!trade) return;
    setDonManualTradeEditing(trade);
    field('ManualTradeForm').scrollIntoView({behavior: 'smooth', block: 'center'});
  }

  function cancelDonManualTradeEdit() { setDonManualTradeEditing(null); }

  async function deleteDonManualTrade(id) {
    if (donManualLoading || !confirm('确认删除这笔手动成交并重新计算持仓与盈亏吗？')) return;
    const fields = field('ManualTradeFields');
    const status = field('ManualTradeStatus');
    donManualLoading = true; fields.disabled = true; status.textContent = '正在删除成交…';
    try {
      const res = await fetch(api + '/manual-trades/' + id, {method: 'DELETE'});
      const result = await res.json();
      if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
      renderDonManualLedger(result);
      status.textContent = '已删除成交，持仓与盈亏已重新计算。';
    } catch (err) {
      status.textContent = '删除失败 · ' + err.message;
    } finally {
      fields.disabled = false; donManualLoading = false;
    }
  }

  async function saveDonManualTrade(event) {
    event.preventDefault();
    const form = event.target;
    const fields = field('ManualTradeFields');
    const status = field('ManualTradeStatus');
    if (donManualLoading || fields.disabled) return;
    const editing = donEditingTradeId;
    const payload = Object.fromEntries(new FormData(form));
    payload.ticker = String(payload.ticker || '').trim().toUpperCase();
    donManualLoading = true; fields.disabled = true; status.textContent = editing ? '正在保存修改…' : '正在记录成交…';
    try {
      payload.traded_at = new Date(payload.traded_at).toISOString();
      const res = await fetch(api + '/manual-trades' + (editing ? '/' + editing : ''), {
        method: editing ? 'PUT' : 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
      });
      const result = await res.json();
      if (!res.ok) throw new Error(result.error || 'HTTP ' + res.status);
      renderDonManualLedger(result);
      if (editing) {
        setDonManualTradeEditing(null); status.textContent = '成交已修改，持仓与盈亏已重新计算。';
      } else {
        form.elements.price.value = ''; form.elements.quantity.value = ''; status.textContent = '成交已记录。';
      }
    } catch (err) {
      status.textContent = (editing ? '修改失败 · ' : '记录失败 · ') + err.message;
    } finally {
      fields.disabled = false; donManualLoading = false;
    }
  }

  field('InitHoldingsBody').addEventListener('click', event => {
    const ticker = event.target.closest('[data-remove-holding]')?.dataset.removeHolding;
    if (ticker) removeDonInitHolding(ticker);
  });
  return {
    saveDonManualTrade, cancelDonManualTradeEdit, saveDonManualHoldings, addDonInitHolding,
    setSymbols(symbols) {
      const list = field('SymbolList');
      if (!list.children.length && symbols) list.replaceChildren(...symbols.map(symbol => new Option('', symbol)));
    },
    refresh(symbols) {
      this.setSymbols(symbols);
      if (donManualLoading) return;
      if (field('ManualTradeFields').disabled) loadDonManualHoldings();
      else loadDonManualValuation();
    },
  };
}

const donLedger = makeDonManualLedger('don', '/api/donchian');
const pureLedger = makeDonManualLedger('pure', '/api/donchian-pure');

async function loadDual() {
  try {
    const res = await fetch('/api/dual-engine', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    renderDual(await res.json());
  } catch (err) {
    document.getElementById('dualMeta').textContent = '读取失败 · ' + err.message;
  }
}

function renderDual(d) {
  setStrategyHolding('dual', '目标配置 · A3 2× 50% / 月度动量 50%\n' +
    [d.a3, d.mm].filter(Boolean).map(sleeve => sleeve.label + ' · ' + sleeve.detail).join('\n'));
  const usd = c => (c / 100).toLocaleString('en-US', {style: 'currency', currency: 'USD'});
  const sg = v => (v >= 0 ? '+' : '') + v;
  const pct = v => v == null ? '—' : Number(v).toFixed(2) + '%';
  document.getElementById('dualMeta').textContent = d.waiting ? '等待两个子账户完成首次建仓' : '目标权重 50% / 50%';
  const c = d.combined;
  document.getElementById('dualKpis').innerHTML = c ? `
    <div class="kpi k-equity"><div class="label">组合净值</div><div class="val">${usd(c.equity_cents)}</div><div class="sub">本金 ${usd(c.capital_cents)}</div></div>
    <div class="kpi ${c.pnl_cents >= 0 ? 'k-profit' : 'k-loss'}"><div class="label">累计盈亏</div><div class="val">${usd(c.pnl_cents)}</div><div class="sub">${sg(c.return_pct)}%</div></div>
    <div class="kpi k-held"><div class="label">A3 2x / 月度动量 权重</div><div class="val">${c.a3_weight_pct}% / ${c.mm_weight_pct}%</div><div class="sub">偏离 ${sg(c.drift_pct)} 个百分点</div></div>
    <div class="kpi ${c.needs_rebalance ? 'k-next' : 'k-push'}"><div class="label">再平衡</div><div class="val">${c.needs_rebalance ? '建议调仓' : '无需调仓'}</div><div class="sub">偏离 &gt; 10 个百分点提示</div></div>`
    : '<p class="muted">子账户数据尚未就绪。</p>';
  document.getElementById('dualSleeves').innerHTML = [d.a3, d.mm].filter(Boolean).map(s => `<tr>
    <td><b>${esc(s.label)}</b></td><td>${usd(s.equity_cents)}</td><td>${usd(s.capital_cents)}</td>
    <td class="${s.pnl_cents >= 0 ? 'pos' : 'neg'}">${usd(s.pnl_cents)} (${sg(s.return_pct)}%)</td><td class="muted">${esc(s.detail)}</td></tr>`).join('')
    || '<tr><td colspan="5" class="muted">暂无数据</td></tr>';
  document.getElementById('dualRebal').textContent = c
    ? (c.needs_rebalance ? `建议把 A3 2x 子账户 ${c.rebalance_cents < 0 ? '减少' : '增加'} ${usd(Math.abs(c.rebalance_cents))}，调回 50/50。` : '权重在容差内，按年初再平衡即可。')
    : '';
  const cs = k => c => (c.crisis || {})[k];
  document.getElementById('dualHistBody').innerHTML = (d.compare || []).map(r => `<tr class="${r.key === 'combo_2x_mm' ? 'row-now' : ''}">
    <td><b>${esc(r.label)}</b></td><td>$${Number(r.end_usd).toLocaleString('en-US', {maximumFractionDigits: 0})}</td>
    <td><b>${pct(r.cagr_pct)}</b></td><td class="neg">-${pct(r.max_dd_pct)}</td><td>${r.sharpe} / ${r.calmar}</td>
    <td>${pct(r.first_5y_cagr)}</td><td>${pct(r.last_5y_cagr)}</td>
    <td class="neg">${pct(cs('2020_COVID')(r))}</td><td class="neg">${pct(cs('2022_BEAR')(r))}</td></tr>`).join('');
  document.getElementById('dualFcBody').innerHTML = (d.compare || []).map(r => `<tr class="${r.key === 'combo_2x_mm' ? 'row-now' : ''}">
    <td><b>${esc(r.label)}</b></td><td>${pct(r.base_p10)}</td><td><b>${pct(r.base_p50)}</b></td>
    <td class="neg">-${pct(r.base_mdd50)}</td><td class="neg">-${pct(r.base_mdd90)}</td>
    <td>${r.base_loss == null ? '—' : r.base_loss + '%'}</td><td>${pct(r.bear_p50)}</td><td class="neg">-${pct(r.bear_mdd90)}</td></tr>`).join('');
}

function setForecastRegime(rc) {
  fcRegime = rc;
  document.querySelectorAll('#fcRegimeBar button').forEach(b => b.classList.toggle('active', b.dataset.rc === rc));
  renderForecast5y();
}

async function loadForecast5y() {
  if (fcData) { renderForecast5y(); return; }
  try {
    const res = await fetch('/api/forecast-5y', {cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    fcData = await res.json();
    renderForecast5y();
  } catch (err) {
    document.getElementById('fcMetaText').textContent = '报告加载失败 · ' + err.message;
  }
}

function renderForecast5y() {
  const d = fcData;
  if (!d || !d.keys_order) {
    document.getElementById('fcMetaText').textContent = '尚无本地情景推演快照。';
    return;
  }
  document.getElementById('fcMetaText').textContent =
    `锚定区间: ${d.period} (${d.trading_days} 日) · Bootstrap ${d.bootstrap_paths} 路径 × 1,260 天 · 版本 ${d.version}`;

  const tierColors = {S: '#166534', A: '#1e40af', B: '#334155', C: '#92400e', X: '#991b1b'};
  document.getElementById('fcTierGrid').innerHTML = (d.tiers_summary || []).map(t => {
    const names = (t.items || []).map(k => d.metrics_10y[k]?.label || k).join(' · ');
    return `<div class="fc-card">
      <h4 style="color:${tierColors[t.tier] || '#0f172a'}"><span class="tier-pill tier-${esc(t.tier)}">${esc(t.tier)}</span>${esc(t.title)}</h4>
      <p><b>纳入策略：</b>${esc(names)}</p>
      <p>${esc(t.summary)}</p>
    </div>`;
  }).join('');

  document.getElementById('fcUpgradeGrid').innerHTML = (d.upgrade_notes || []).map(u => `
    <div class="fc-card" style="background:#f0fdf4;border-color:#bbf7d0;">
      <h4 style="color:#166534;">${esc(u.title)}</h4>
      <p style="color:#14532d;">${esc(u.detail)}</p>
    </div>`).join('');

  const sc = (d.bootstrap_5y_4regimes || {})[fcRegime];
  if (sc) {
    document.getElementById('fcRegimeDesc').innerHTML = `<strong>当前情景：</strong>${esc(sc.label)}`;
    const sortedKeys = [...d.keys_order].sort((a, b) => (sc.strategies[b]?.cagr_p50 ?? -999) - (sc.strategies[a]?.cagr_p50 ?? -999));
    document.getElementById('fcForecastBody').innerHTML = sortedKeys.map(k => {
      const m = d.metrics_10y[k];
      const s = sc.strategies[k];
      const cls = s.cagr_p50 >= 14 ? 'pos' : (s.cagr_p50 < 0 ? 'neg' : '');
      const hi = ['donchian_20', 'donchian_core40', 'ndx_unified_v2', 'combo_50_50', 'combo_2x_mm', 'mm_ew_40_60'].includes(k);
      return `<tr class="${hi ? 'row-now' : ''}">
        <td><span class="tier-pill tier-${esc(m.tier)}">${m.tier === 'X' ? 'X · 已淘汰' : esc(m.tier)}</span><b>${esc(m.label)}</b></td>
        <td class="muted">${esc(m.category)}</td>
        <td class="${s.cagr_p10 >= 0 ? 'pos' : 'neg'}">${s.cagr_p10 >= 0 ? '+' : ''}${s.cagr_p10.toFixed(2)}%</td>
        <td class="${cls}"><b>${s.cagr_p50 >= 0 ? '+' : ''}${s.cagr_p50.toFixed(2)}%</b></td>
        <td><b>$${Number(s.end_usd_p50).toLocaleString()}</b></td>
        <td class="pos">${s.cagr_p90 >= 0 ? '+' : ''}${s.cagr_p90.toFixed(2)}%</td>
        <td class="neg">-${s.mdd_p50.toFixed(2)}%</td>
        <td class="neg">-${s.mdd_p90.toFixed(2)}%</td>
        <td class="${s.prob_loss_pct > 25 ? 'neg' : ''}">${s.prob_loss_pct.toFixed(1)}%</td>
        <td>${s.prob_beat_voo_pct == null ? '<span class="muted">基准</span>' : s.prob_beat_voo_pct.toFixed(1) + '%'}</td>
      </tr>`;
    }).join('');
  }

  const sorted10 = [...d.keys_order].sort((a, b) => (d.metrics_10y[b].sharpe_2 ?? -99) - (d.metrics_10y[a].sharpe_2 ?? -99));
  document.getElementById('fcHistoryBody').innerHTML = sorted10.map(k => {
    const m = d.metrics_10y[k];
    const ts = m.trade_stats || {};
    const f5 = m.first_5y?.cagr_pct;
    const l5 = m.last_5y?.cagr_pct;
    const y22 = m.crisis?.['2022_BEAR'];
    const y25 = m.crisis?.['2025_Q1'];
    const trStr = `${ts.trades ?? 0} / ${ts.win_rate_pct == null ? '—' : ts.win_rate_pct + '%'}`;
    return `<tr>
      <td><span class="tier-pill tier-${esc(m.tier)}">${m.tier === 'X' ? 'X · 已淘汰' : esc(m.tier)}</span><b>${esc(m.label)}</b></td>
      <td>$${Number(m.end_usd).toLocaleString()}</td>
      <td class="${m.cagr_pct >= 14 ? 'pos' : (m.cagr_pct < 0 ? 'neg' : '')}"><b>${m.cagr_pct.toFixed(2)}%</b></td>
      <td class="neg">-${m.max_dd_pct.toFixed(2)}%</td>
      <td>${m.sharpe_2.toFixed(2)} / ${m.calmar.toFixed(2)}</td>
      <td>${m.avg_eq_exposure.toFixed(2)}x</td>
      <td>${f5 == null ? '—' : f5.toFixed(2) + '%'}</td>
      <td class="${l5 != null && l5 < 1 ? 'neg' : 'pos'}"><b>${l5 == null ? '—' : l5.toFixed(2) + '%'}</b></td>
      <td class="${y22 >= 0 ? 'pos' : 'neg'}">${y22 == null ? '—' : (y22 >= 0 ? '+' : '') + y22.toFixed(1) + '%'}</td>
      <td class="${y25 >= 0 ? 'pos' : 'neg'}">${y25 == null ? '—' : (y25 >= 0 ? '+' : '') + y25.toFixed(1) + '%'}</td>
      <td>${trStr}</td>
    </tr>`;
  }).join('');

  const regimes = d.bootstrap_5y_4regimes || {};
  document.getElementById('fcAllocBody').innerHTML = (d.allocation_guide || []).map(a => {
    const base = regimes.B_baseline?.strategies[a.strategy_key];
    const bear = regimes.D_bear_y1?.strategies[a.strategy_key];
    const metrics = base && bear ? `
      <td>${base.cagr_p50.toFixed(2)}%</td><td class="neg">-${bear.mdd_p90.toFixed(2)}%</td>
      <td class="neg">-${base.mdd_p50.toFixed(2)}%</td><td>$${base.end_usd_p50.toLocaleString('en-US')}</td>
      <td>${bear.cagr_p50.toFixed(2)}%</td><td>${base.prob_loss_pct.toFixed(1)}% / ${bear.prob_loss_pct.toFixed(1)}%</td>`
      : '<td colspan="6" class="muted">待验证 · 暂无组合路径统计</td>';
    const page = {combo_50_50:'balanced', combo_2x_mm:'leveraged'}[a.strategy_key] || (a.profile?.startsWith('三引擎') ? 'triple' : '');
    const profile = page ? `<button type="button" class="btn-light" onclick="switchTab('${page}')">${esc(document.querySelector('.tab-btn[data-tab="'+page+'"]').textContent)}</button> <span class="muted">${esc(a.profile.split(' · ').slice(1).join(' · '))}</span>` : esc(a.profile);
    return `<tr><td>${profile}</td><td>${esc(a.mix)}</td>${metrics}<td class="wrap muted">${esc(a.note)}</td></tr>`;
  }).join('');
  const observation = d.observation_only;
  document.getElementById('fcObservation').textContent = observation
    ? '仅作观察：' + observation.mix + '。' + observation.note : '';
}

async function loadDouble7(page) {
  const target = page ?? d7HistPage;
  if (!d7ManualLoading && !document.getElementById('d7ManualTradeFields').disabled) {
    loadDouble7ManualValuation();
  }
  loadDouble7ManualHoldings();
  const request = ++d7Request;
  const put = (id, text) => { document.getElementById(id).textContent = text; };
  const names = {CASH:'现金', VOO:'VOO 先锋标普 500', SPY:'SPY 原底仓', XLK:'XLK 科技'};
  const notices = {pending:'待推送', sent:'已发送', disabled:'通知关闭', failed:'等待重试', expired:'计划已过期'};
  const when = value => value ? new Date(value).toLocaleString('zh-CN', {timeZone:'America/New_York', hour12:false}) : '尚无记录';
  const price = value => value == null ? '' : ' $' + Number(value).toFixed(2);
  const usd = cents => cents == null ? '—' : (cents / 100).toLocaleString('en-US', {style:'currency', currency:'USD'});
  const leg = (o, side) => !o || !o[side + '_qty'] ? '—' : names[o[side]] + ' ' + o[side + '_qty'] + ' 股 × $' +
    o[side + '_price'].toFixed(4) + ' = ' + usd(o[side + '_cents']);
  const source = value => value === 'manual' ? '手动' : '自动';
  try {
    const res = await fetch('/api/double7' + (target > 1 ? '?history_page=' + target : ''), {cache:'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const d = await res.json(), p = d.pending, c = d.last_check, j = d.last_run;
    if (request !== d7Request) return;
    d7HistPage = d.history_page;
    renderDouble7Today(d);
    put('d7Times', '美东 · 上次 ' + when(j?.finished_at) + ' · 预计下次 ' + when(d.next_run));
    const a = d.account, plan = p?.plan;
    put('d7Initial', usd(a.initial_cents));
    put('d7Equity', a.restoring ? '补算中' : usd(a.equity_cents));
    put('d7Pnl', a.restoring ? '按原成交顺序还原资金' : '累计净盈亏（含分红）' + usd(a.pnl_cents) +
      (a.mark_day ? ' · ' + a.mark_day + ' ' + a.mark_basis + '估值' : ''));
    put('d7Held', a.restoring ? '补算中' : names[d.held] + (a.qty ? ' · ' + a.qty + ' 股' : ''));
    put('d7Cash', a.restoring ? '' : '可用现金 ' + usd(a.cash_cents) + ' · 持仓市值 ' + usd(a.market_cents));
    const income = d.dividends;
    put('d7Costs', '累计成交费用 ' + usd(d.paid_fees) + ' · 税前分红 ' + usd(income.gross) +
      ' · 分红扣税 ' + usd(income.withheld) + ' · 净分红 ' + usd(income.net));
    const dividends = document.getElementById('d7Dividends');
    dividends.replaceChildren();
    for (const entry of income.recent) {
      const row = dividends.insertRow();
      const share = entry.per_share == null ? '—' : '$' + Number(entry.per_share).toFixed(4);
      const values = [entry.paid_on, entry.symbol, entry.source === 'auto' ? '自动' : '手工', share,
        usd(entry.gross), usd(entry.withheld), usd(entry.net),
        entry.reference ? entry.reference : (entry.source === 'auto' ? '除息日估算' : '—')];
      for (const value of values) row.insertCell().textContent = value;
    }
    if (!income.recent.length) {
      const cell = dividends.insertRow().insertCell();
      cell.colSpan = 8;
      cell.textContent = '暂无分红入账';
    }
    put('d7Target', p ? (plan ? '预计买 ' + p.buy + ' ' + plan.buy_qty + ' 股' : '买入 ' + names[p.buy]) : (c ? '等待信号' : '等待首次收盘检查'));
    put('d7Due', p ? (p.sell === 'CASH' ? '首次建仓' : '卖出 ' + p.sell + (plan ? ' ' + plan.sell_qty + ' 股' : '')) +
      ' · ' + p.due + ' 开盘重算' + (plan ? ' · 预计买入 ' + usd(plan.buy_cents) : ' · 等待 ' + p.buy + ' 行情核算股数') : '');
    document.getElementById('d7NextCard').classList.toggle('due-now', !!d.due_today);
    document.getElementById('d7NextBadge').classList.toggle('hidden', !d.due_today);
    put('d7Push', d.imessage_enabled ? '已启用' : '已关闭');
    put('d7Signal', c ? c.day + ' 收盘 · ' + c.reason : '等待 200 个交易日的 XLK 收盘数据。');
    put('d7Indicators', c ? 'XLK 收盘' + price(c.close) + ' · 200 日均线' + price(c.sma200) +
      ' · 7 日最低' + price(c.low7) + ' / 最高' + price(c.high7) + ' · ' + c.source : '');
    put('d7State', d.running ? '正在核对行情与模拟持仓…' : (j?.error || j?.summary || '调度器将自动检查。'));
    document.getElementById('d7Run').disabled = d7Submitting || d.running;
    const body = document.getElementById('d7History');
    body.replaceChildren();
    for (const r of d.history) {
      const row = body.insertRow();
      if (!r.recorded_at && r.due === d.today) row.classList.add('row-now');
      const o = r.fill || r.plan, prefix = r.fill ? '' : '预计 ';
      const sell = o ? (o.sell_qty ? prefix + leg(o, 'sell') : '—') : names[r.sell] + price(r.sell_open);
      const buy = o ? (o.buy_qty ? prefix + leg(o, 'buy') : '资金不足 · 0 股') : names[r.buy] + price(r.buy_open);
      const execution = r.recorded_at ? (r.fill && !r.fill.buy_qty ? '持有现金' : '已成交') + ' · ' + source(r.fill_trigger) + ' · ' + when(r.recorded_at) : (r.due === d.today ? '今日待执行 · 等待开盘价' : '等待开盘价');
      const values = [r.signal_day + ' · ' + source(r.trigger), r.due, sell, buy,
        o ? prefix + usd(o.sell_fee + o.buy_fee) + ' / ' + usd(o.cash_after) : '待核算',
        execution + (r.resized_fill ? ' · 按新本金复算' : '') + (r.revised_from ? ' · 原买入 ' + r.revised_from + ' 计划已撤销' : '') + (r.fill && r.plan ? ' · 收盘估算买 ' + r.plan.buy_qty + ' 股' : ''),
        (notices[r.plan_notice] || '—') + ' / ' + (notices[r.fill_notice] || '—')];
      for (const value of values) row.insertCell().textContent = value;
      if (o) {
        const detail = document.createElement('small');
        detail.style.display = 'block';
        detail.textContent = o.fee_schedule === 'legacy' ? '原账本费率' :
          '佣金 ' + usd(o.buy_fee + o.sell_fee - o.buy_venue - o.sell_venue - o.sec_fee - o.taf_fee) +
          ' · Arca ' + usd(o.buy_venue + o.sell_venue) + ' · SEC ' + usd(o.sec_fee) + ' · TAF ' + usd(o.taf_fee);
        row.cells[4].append(detail);
      }
    }
    if (!d.history.length) {
      const cell = body.insertRow().insertCell();
      cell.colSpan = 7;
      cell.textContent = '尚无换仓记录。首次完成收盘检查后生成建仓计划。';
    }
    document.getElementById('d7HistoryInfo').textContent = d.history_total
      ? '共 ' + d.history_total + ' 笔 · 每页 ' + d.history_page_size + ' 笔 · 第 ' + d.history_page + ' / ' + d.history_pages + ' 页'
      : '暂无换仓记录';
    document.getElementById('d7HistFirst').disabled = d.history_page <= 1;
    document.getElementById('d7HistPrev').disabled = d.history_page <= 1;
    document.getElementById('d7HistNext').disabled = d.history_page >= d.history_pages;
  } catch (err) { if (request === d7Request) put('d7State', '读取 Double 7 失败 · ' + err.message); }
}

async function saveDividend(event) {
  event.preventDefault();
  const form = event.currentTarget, button = form.querySelector('button'), status = document.getElementById('d7DividendStatus');
  button.disabled = true;
  try {
    const response = await fetch('/api/double7/dividends', {method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify(Object.fromEntries(new FormData(form)))});
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || '保存失败');
    status.textContent = result.created ? '净分红已入账' : '该笔分红已入账';
    form.reset();
    await loadDouble7();
  } catch (error) { status.textContent = error.message; }
  finally { button.disabled = false; }
}

async function runDouble7() {
  if (d7Submitting) return;
  d7Submitting = true;
  const button = document.getElementById('d7Run');
  button.disabled = true;
  button.textContent = '正在检查…';
  try {
    const res = await fetch('/api/run/double7', {method:'POST'});
    const result = await res.json();
    showToast(result.message);
  } catch (err) { showToast('检查失败 · ' + err.message); }
  finally {
    d7Submitting = false;
    button.disabled = false;
    button.textContent = '立即检查并执行';
    d7HistPage = 1;
    await loadDouble7();
  }
}

async function triggerJob(kind) {
  try {
    const res = await fetch('/api/run/' + kind, { method: 'POST' });
    const j = await res.json();
    showToast(j.message || '已提交任务');
    setTimeout(loadDashboard, 1200);
  } catch (e) {
    showToast('触发失败: ' + e.message);
  }
}

let CFG_LOADED = false;
const logPages = {
  pushes: { page: 1, throughId: null, request: 0, loading: false },
  jobs: { page: 1, throughId: null, request: 0, loading: false },
};

async function loadAppConfig() {
  try {
    const res = await fetch('/api/config');
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const {config: c} = await res.json();
    document.getElementById('cfgImsgEnabled').checked = !!c.imessage_enabled;
    document.getElementById('cfgImsgTarget').value = c.imessage_target || '';
    const host = location.hostname.toLowerCase();
    const ip = /^100\.(\d{1,3})\.\d{1,3}\.\d{1,3}$/.exec(host);
    const tailnet = host.endsWith('.ts.net') || (ip && Number(ip[1]) >= 64 && Number(ip[1]) <= 127)
      || host.startsWith('[fd7a:115c:a1e0:');
    document.getElementById('cfgTailscale').value = c.tailscale_dashboard_url || (tailnet ? location.origin + location.pathname : '');
    document.getElementById('cfgImsgWebhook').value = c.imessage_webhook_url || '';
    document.getElementById('cfgImsgToken').value = c.imessage_webhook_token || '';
    document.getElementById('cfgDefAcc').value = c.default_account_usd ?? 100000;
    document.getElementById('cfgDefRisk').value = c.default_risk_pct ?? 1.0;
    document.getElementById('cfgScanInt').value = c.ndx100_scan_interval_min ?? 15;
    if (!CFG_LOADED) {
      if (c.default_account_usd) document.getElementById('accSize').value = c.default_account_usd;
      if (c.default_risk_pct) document.getElementById('riskPct').value = c.default_risk_pct;
      CFG_LOADED = true;
    }
  } catch (e) {
    showToast('加载配置失败：' + e.message);
  }
}

function renderLogRows(kind, items) {
  if (kind === 'pushes') {
    document.getElementById('pushLogsBody').innerHTML = items.map(r => {
      const cls = r.status === 'ok' ? 'b-a' : 'b-neg';
      return `<tr>
        <td>${esc(r.created_at)}</td>
        <td><span class="badge b-b">${esc(r.channel)}</span></td>
        <td>${esc(r.target)}</td>
        <td><span class="badge ${cls}">${esc(r.status)}</span></td>
        <td>${esc(r.latency_ms)} ms</td>
        <td class="wrap">${esc(r.message)}</td>
        <td class="wrap muted">${esc(r.detail)}</td>
      </tr>`;
    }).join('') || '<tr><td colspan="7" class="muted">暂无推送记录</td></tr>';
  } else {
    document.getElementById('jobLogsBody').innerHTML = items.map(r => {
      const cls = r.status === 'ok' ? 'b-a' : (r.status === 'warn' ? 'b-warn' : 'b-neg');
      return `<tr>
        <td>${esc(r.started_at)}</td>
        <td>${esc(r.finished_at)}</td>
        <td><strong>${esc(r.job_type)}</strong></td>
        <td><span class="badge b-c">${esc(r.trigger_source)}</span></td>
        <td><span class="badge ${cls}">${esc(r.status)}</span></td>
        <td>${esc(r.duration_ms)} ms</td>
        <td class="wrap muted">${esc(r.summary || r.error || '--')}</td>
      </tr>`;
    }).join('') || '<tr><td colspan="7" class="muted">暂无任务运行记录</td></tr>';
  }
}

async function loadLogPage(kind, page) {
  const state = logPages[kind];
  if (page === undefined && state.loading) return;
  const target = page ?? state.page;
  const query = new URLSearchParams({ page: target, limit: 10 });
  if (target > 1 && state.throughId !== null) query.set('through_id', state.throughId);
  const request = ++state.request;
  state.loading = true;
  try {
    const res = await fetch('/api/logs/' + kind + '?' + query);
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const data = await res.json();
    if (request !== state.request) return;
    state.page = data.page;
    state.throughId = data.through_id;
    renderLogRows(kind, data.items);
    document.getElementById(kind + 'PageInfo').textContent =
      '共 ' + data.total + ' 条 · 每页 10 条 · 第 ' + data.page + ' / ' + data.pages + ' 页';
    document.getElementById(kind + 'First').disabled = data.page === 1;
    document.getElementById(kind + 'Prev').disabled = data.page === 1;
    document.getElementById(kind + 'Next').disabled = data.page >= data.pages;
  } catch (e) {
    if (request === state.request) showToast('加载日志失败：' + e.message);
  } finally {
    if (request === state.request) state.loading = false;
  }
}

function loadSettings() {
  return Promise.all([loadAppConfig(), loadLogPage('pushes'), loadLogPage('jobs')]);
}

async function saveAppConfig() {
  const btn = document.getElementById('btnSaveCfg');
  btn.disabled = true;
  try {
    const payload = {
      imessage_enabled: document.getElementById('cfgImsgEnabled').checked,
      imessage_target: document.getElementById('cfgImsgTarget').value.trim(),
      tailscale_dashboard_url: document.getElementById('cfgTailscale').value.trim(),
      imessage_webhook_url: document.getElementById('cfgImsgWebhook').value.trim(),
      imessage_webhook_token: document.getElementById('cfgImsgToken').value.trim(),
      default_account_usd: Number(document.getElementById('cfgDefAcc').value) || 100000,
      default_risk_pct: Number(document.getElementById('cfgDefRisk').value) || 1.0,
      ndx100_scan_interval_min: Number(document.getElementById('cfgScanInt').value) || 15,
    };
    const res = await fetch('/api/config', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const j = await res.json();
    if (j.ok) {
      document.getElementById('accSize').value = payload.default_account_usd;
      document.getElementById('riskPct').value = payload.default_risk_pct;
      showToast('配置已保存到 data/app_config.json');
      await loadSettings();
    } else {
      showToast('保存失败: ' + (j.error || '未知错误'));
    }
  } catch (e) {
    showToast('保存异常: ' + e.message);
  } finally {
    btn.disabled = false;
  }
}

async function testImessage() {
  const btn = document.getElementById('btnTestImsg');
  const box = document.getElementById('imsgTestResult');
  btn.disabled = true;
  box.style.display = 'none';
  try {
    const payload = {
      target: document.getElementById('cfgImsgTarget').value.trim(),
      webhook_url: document.getElementById('cfgImsgWebhook').value.trim(),
      tailscale_dashboard_url: document.getElementById('cfgTailscale').value.trim(),
      message: document.getElementById('cfgTestMsg').value.trim(),
    };
    const res = await fetch('/api/config/test-imessage', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const j = await res.json();
    box.style.display = 'block';
    if (j.ok) {
      box.className = 'test-res test-ok';
      box.textContent = `发送成功（耗时 ${j.latency_ms} ms，日志 #${j.log_id}）：${j.detail}`;
      showToast('测试 iMessage 发送成功');
    } else {
      box.className = 'test-res test-err';
      box.textContent = `发送失败：${j.detail || j.error || '未知错误'}`;
      showToast('测试 iMessage 发送失败');
    }
    await loadLogPage('pushes', 1);
  } catch (e) {
    box.style.display = 'block';
    box.className = 'test-res test-err';
    box.textContent = '请求异常: ' + e.message;
  } finally {
    btn.disabled = false;
  }
}

function updateClearScope(kind) {
  const all = document.getElementById(kind + 'ClearScope').value === 'all';
  document.getElementById(kind + 'ClearDaysField').hidden = all;
}

async function clearLogs(kind) {
  const label = kind === 'pushes' ? '推送投递历史' : '任务调度运行日志';
  const scope = document.getElementById(kind + 'ClearScope').value;
  const field = document.getElementById(kind + 'ClearDays');
  const days = field.valueAsNumber;
  if (scope === 'older' && (!Number.isSafeInteger(days) || days < 1)) {
    showToast('请输入大于 0 的整数天数');
    field.focus();
    return;
  }
  const range = scope === 'all' ? '全部' : days + ' 天前的';
  if (!confirm(
    `确认清空${range}${label}？此操作不可撤销。`
  )) return;
  try {
    const res = await fetch('/api/logs/' + kind + '/clear', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(scope === 'all' ? { scope } : { scope, days }),
    });
    const j = await res.json();
    if (j.ok) {
      showToast(`已清空 ${j.deleted ?? 0} 条${label}`);
      await loadLogPage(kind, 1);
    } else {
      showToast('清空失败: ' + (j.error || '未知错误'));
    }
  } catch (e) {
    showToast('清空异常: ' + e.message);
  }
}

installAnalysisPanels();
document.getElementById('tradeAlert').addEventListener('click', event => {
  const link = event.target.closest('a');
  if (!link || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
  event.preventDefault();
  switchTab(new URL(link.href).searchParams.get('tab'));
});
const defaultTab = CURRENT_TAB;
function openTabFromUrl() {
  const url = new URL(location.href);
  let tab = url.searchParams.get('tab');
  if (tab === 'ai' || (tab === 'comparisons' && url.hash.slice(1).split('/')[0] === 'outlook')) {
    if (tab === 'ai') url.hash = 'ai-connections';
    tab = tab === 'ai' ? 'settings' : 'outlook';
    url.searchParams.set('tab', tab);
    history.replaceState(null, '', url);
  }
  const known = [...document.querySelectorAll('.tab-btn[data-tab]')].some(button => button.dataset.tab === tab);
  switchTab(known ? tab : defaultTab, false);
}
window.addEventListener('popstate', openTabFromUrl);
openTabFromUrl();
loadDashboard();
if (CURRENT_TAB !== 'settings' || location.hash === '#ai-connections') loadAppConfig();
setInterval(() => {
  loadDashboard();
  if (CURRENT_TAB === 'double7') loadDouble7();
  if (CURRENT_TAB === 'a3') loadA3();
  if (CURRENT_TAB === 'a3_2x') loadA32x();
  if (isMonthlyMomTab(CURRENT_TAB)) loadMonthlyMom();
  if (isDonchianTab(CURRENT_TAB)) loadDonchian();
  if (CURRENT_TAB === 'forecast5y') loadForecast5y();
  if (CURRENT_TAB === 'dual') loadDual();
  if (!document.hidden && CURRENT_TAB !== 'strategies' && candidateTabs.names.includes(CURRENT_TAB)) candidateTabs.refresh(CURRENT_TAB);
  if (CURRENT_TAB === 'settings' && location.hash !== '#ai-connections') {
    donLedger.refresh();
    loadLogPage('pushes');
    loadLogPage('jobs');
  }
}, 30000);
</script>
</body>
</html>
""".replace("{{weekly:top5}}", WEEKLY_ACCOUNT_NAMES["top5"])
    .replace("{{dashboard_version}}", DASHBOARD_VERSION)
    .replace("{{weekly:buffer}}", WEEKLY_ACCOUNT_NAMES["buffer"])
    .replace("{{monthly:ew}}", RESEARCH_NAMES["mm_ew_40_60"])
    .replace("{{monthly:invvol}}", RESEARCH_NAMES["mm_invvol_40_60"])
    .replace("<!-- TURTLE_PURE -->", _turtle_workspace.replace("{{prefix}}", "don").replace("{{title}}", "纯海龟"))
    .replace("<!-- TURTLE_PURE_MANUAL -->", _turtle_manual.replace("{{ledger}}", "pure").replace("{{ledger_title}}", "纯海龟 · 手动实盘账本"))
    .replace("<!-- TURTLE_LEGACY_MANUAL -->", _turtle_manual.replace("{{ledger}}", "don").replace("{{ledger_title}}", "海龟 · 原共用实盘账本"))
    .replace("<!-- TURTLE_CORE -->", _turtle_workspace.replace("{{prefix}}", "donCore").replace("{{title}}", "VOO 核心＋海龟"))
    .replace("<!-- RESEARCH_TABS -->", _research_workspace)
    .replace("<!-- STOCK_RESEARCH_TAB -->", _research_snapshot("stock_research.html").read_text(encoding="utf-8"))
    .replace("<!-- CANDIDATE_TABS -->", (BASE_DIR / "candidate_portfolios.html").read_text(encoding="utf-8")),
    STRATEGY_METRICS).replace(
        "<body>",
        '<body><p style="margin:1rem">首次使用可直接打开'
        '<a href="/comparison-standalone">离线策略对比报告</a>。'
        '实时扫描需要联网，Alpaca 行情功能需要配置凭据。'
        + ("自动模拟任务已启用。" if SCHEDULER_ENABLED else "自动行情与模拟任务已暂停，可手动运行。")
        + "</p>",
        1,
    )


class HealthHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        return

    def _send_json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, code: int, html: str) -> None:
        body = html.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 1_000_000:
            raise ValueError("payload_too_large")
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("json_object_required")
        return data

    def _status_snapshot(self) -> dict:
        with STATE_LOCK:
            snap = dict(STATE)
        snap["dashboard_version"] = DASHBOARD_VERSION
        snap["strategy_version"] = _load_strategy_version()
        snap["data_files"] = sorted(p.name for p in DATA_DIR.glob("*") if p.is_file())
        return snap

    def _build_dashboard_payload(self) -> dict:
        wl = _read_json(WATCHLIST_PATH, {})
        kl = _load_latest_kline_levels()
        intra = _read_json(DATA_DIR / "latest_signals.json", {})
        swing = _read_json(DATA_DIR / "latest_swing_signals.json", {})
        bt = _read_json(DATA_DIR / "backtest_report.json", {})
        ndx = _read_json(DATA_DIR / "latest_ndx100_picks.json", {})
        ndx_bt = _read_json(DATA_DIR / "ndx100_backtest_report.json", {})
        ndx_3y = _read_json(DATA_DIR / "ndx100_3y_lab_report.json", {})
        now = dt.datetime.now(NY)
        short_paper = _short_dashboard(intra, kl, ndx, wl.get("risk_config", {}), now)
        today_info = _annotate_today_actions(intra, swing, ndx, wl, now)
        return {
            "status": self._status_snapshot(),
            "overview": workspace_overview.read(DATA_DIR, now),
            "watchlist": wl,
            "kline_levels": kl,
            "ticker_names": TICKER_NAMES_ZH,
            "ndx100_tickers": NDX100_TICKERS,
            "ndx100": ndx,
            "ndx100_backtest": ndx_bt,
            "ndx100_3y": ndx_3y,
            "buy_picks": _build_buy_picks(wl, intra, swing, kl),
            "portfolio": _portfolio_payload(kl, ndx),
            "intraday": intra,
            "short_resistance_paper": short_paper,
            "swing": swing,
            "backtest": bt,
            "comparison_10y": _read_json(_research_snapshot("portfolio_comparison_10y.json"), {}),
            "today": {**today_info, "double7": _double7_today_summary(now)},
        }

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path, manual_db = donchian_manual_route(parsed.path)
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/api/close-summary":
            day = qs.get("day", [None])[0]
            try:
                if day and dt.date.fromisoformat(day).isoformat() != day:
                    raise ValueError("日期应为 YYYY-MM-DD")
                self._send_json(200, close_summary.view(DATA_DIR, day))
            except ValueError:
                self._send_json(400, {"error": "日期应为 YYYY-MM-DD"})
            except sqlite3.Error:
                self._send_json(503, {"error": "收盘总结暂不可读"})
            return

        if path == "/api/ai/strategy-reports":
            try:
                topic = strategy_ai.topic_id(qs.get("topic", [""])[0])
                with closing(a3_db()) as conn:
                    result = strategy_ai.history(conn, topic, int(qs.get("page", ["1"])[0]),
                                                 int(qs["id"][0]) if "id" in qs else None)
                self._send_json(200, result)
            except ValueError:
                self._send_json(400, {"error": "无效策略或页码"})
            except sqlite3.Error:
                self._send_json(503, {"error": "无法读取解读记录"})
            return
        if path in ("/api/ai/connections", "/api/a3/weekly-reports"):
            try:
                with closing(a3_db()) as conn:
                    result = (a3_weekly_ai.public(conn, DATA_DIR) if path.endswith("connections")
                              else {"reports": a3_weekly_ai.reports(conn)})
                self._send_json(200, result)
            except (ValueError, OSError, sqlite3.Error):
                self._send_json(503, {"error": "无法读取 AI 设置或周报"})
            return
        key = path.rstrip("/").rsplit("/", 1)[-1]
        if path.rstrip("/") == "/strategies" or (key in candidate_books.PORTFOLIOS and path.rstrip("/") == "/portfolios/" + key):
            self.send_response(302)
            self.send_header("Location", "/?tab=" + key)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path == "/api/strategy-ranking":
            report = _read_json(_research_snapshot("forecast_5y_report.json"), {})
            if not report:
                self._send_json(503, {"error": "缺少本地四情景报告，请先导入研究快照"})
            else:
                self._send_json(200, {"rows": candidate_books.ranking(report),
                                      "codex": _read_json(_research_snapshot("codex_ranked_accounts.json"), {})})
            return
        if key in candidate_books.PORTFOLIOS and path == "/api/portfolios/" + key:
            try:
                market = _read_json(DATA_DIR / "core_satellite_market.json", {})
                with closing(candidate_books.connect(DATA_DIR)) as conn:
                    conn.execute("BEGIN")
                    self._send_json(200, candidate_books.view(
                        conn, key, market, lambda sleeve, day: candidate_books.frozen_target(DATA_DIR, sleeve, day)
                    ))
            except sqlite3.Error:
                self._send_json(503, {"error": "组合账本暂不可读"})
            return
        if path in ("/comparisons", "/comparisons/"):
            self.send_response(302)
            self.send_header("Location", "/?tab=comparisons")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path in ("/", "/index.html"):
            self._send_html(200, DASHBOARD_HTML)
            return
        if path == "/comparison-standalone":
            try:
                local = DATA_DIR / "reports" / "klinepilot_comparison.html"
                bundled = BASE_DIR / "reports" / "klinepilot_comparison.html"
                report = (local if local.is_file() else bundled).read_text(encoding="utf-8")
            except FileNotFoundError:
                self._send_html(404, "<p>独立收益对比报告尚未生成。</p>")
            except OSError:
                self._send_html(503, "<p>独立收益对比报告暂不可读。</p>")
            else:
                self._send_html(200, report)
            return
        if path in ("/simulation-2022", "/simulation-2026", "/simulation-continuous"):
            period = path.removeprefix("/simulation-")
            try:
                snapshot = f"strategy_simulation_{period}"
                try:
                    report = (DATA_DIR / f"{snapshot}.html").read_text(encoding="utf-8")
                except FileNotFoundError:
                    data = _research_snapshot(f"{snapshot}.json").read_text(encoding="utf-8")
                    template = (BASE_DIR / "strategy_simulation_2026.html").read_text(encoding="utf-8")
                    report = template.replace("__SIMULATION_DATA__", data.replace("<", "\\u003c"))
            except FileNotFoundError:
                self._send_html(404, "<p>策略模拟数据尚未生成。可先打开<a href=\"/comparison-standalone\">离线对比演示</a>。</p>")
            except OSError:
                self._send_html(503, "<p>策略模拟数据暂不可读。</p>")
            else:
                self._send_html(200, report)
            return
        if path == "/healthz":
            try:
                database = (DATA_DIR / "market_review.db").as_uri() + "?mode=ro"
                with closing(sqlite3.connect(database, uri=True, timeout=1)) as conn:
                    conn.execute("PRAGMA schema_version").fetchone()
            except sqlite3.Error:
                self._send_json(503, {"status": "unavailable", "reason": "local database"})
                return
            self._send_json(
                200,
                {
                    "status": "ok",
                    "service": "us-stock-review",
                    "dashboard_version": DASHBOARD_VERSION,
                    "strategy_version": _load_strategy_version(),
                },
            )
            return
        if path == "/status":
            self._send_json(200, self._status_snapshot())
            return
        if path == "/api/ndx100":
            self._send_json(200, _read_json(DATA_DIR / "latest_ndx100_picks.json", {}))
            return
        if path == "/api/picks":
            payload = self._build_dashboard_payload()
            self._send_json(200, payload["buy_picks"])
            return
        if path == "/api/dashboard":
            self._send_json(200, self._build_dashboard_payload())
            return
        if path == "/api/portfolio":
            kl = _load_latest_kline_levels()
            ndx = _read_json(DATA_DIR / "latest_ndx100_picks.json", {})
            self._send_json(200, _portfolio_payload(kl, ndx))
            return
        if path == "/api/double7":
            try:
                history_page_no = int(qs.get("history_page", ["1"])[0])
                if history_page_no < 1:
                    raise ValueError
            except ValueError:
                self._send_json(400, {"error": "页码必须是正整数"})
                return
            with closing(double7_db()) as conn:
                conn.execute("BEGIN")
                payload = double7.dashboard(conn, dt.datetime.now(double7.NY), history_page_no)
            payload["running"] = DOUBLE7_LOCK.locked()
            payload["imessage_enabled"] = strategy_imessage_enabled("d7_xlk", _load_app_config())
            self._send_json(200, payload)
            return
        if path == "/api/a3":
            try:
                history_page_no = int(qs.get("history_page", ["1"])[0])
                if history_page_no < 1:
                    raise ValueError
            except ValueError:
                self._send_json(400, {"error": "页码必须是正整数"})
                return
            with closing(a3_db()) as conn:
                conn.execute("BEGIN")
                payload = a3.dashboard(conn, dt.datetime.now(double7.NY), history_page_no)
            payload["running"] = A3_LOCK.locked()
            payload["imessage_enabled"] = strategy_imessage_enabled("d7_a3_1x", _load_app_config())
            self._send_json(200, payload)
            return
        if path == "/api/a3/manual-holdings":
            with closing(a3_db()) as conn:
                rows = conn.execute("SELECT ticker, cost_price, quantity FROM double7_manual_holdings")
                holdings = {
                    row["ticker"]: {"cost_price": row["cost_price"], "quantity": row["quantity"]}
                    for row in rows
                }
            self._send_json(200, holdings)
            return
        if path == "/api/a3/manual-trades":
            with closing(a3_db()) as conn:
                conn.execute("BEGIN")
                ledger = double7_manual_ledger(conn)
            self._send_json(200, ledger)
            return
        if path == "/api/a3/manual-valuation":
            self._send_json(200, double7_manual_valuation(a3_db))
            return
        if path == "/api/a3-2x":
            try:
                history_page_no = int(qs.get("history_page", ["1"])[0])
                if history_page_no < 1:
                    raise ValueError
            except ValueError:
                self._send_json(400, {"error": "页码必须是正整数"})
                return
            with closing(a3_2x_db()) as conn:
                conn.execute("BEGIN")
                payload = a3_2x.dashboard(conn, dt.datetime.now(double7.NY), history_page_no)
            payload["running"] = A3_2X_LOCK.locked()
            payload["imessage_enabled"] = strategy_imessage_enabled("d7_a3_2x", _load_app_config())
            self._send_json(200, payload)
            return
        if path == "/api/a3-2x/manual-holdings":
            with closing(a3_2x_db()) as conn:
                rows = conn.execute("SELECT ticker, cost_price, quantity FROM double7_manual_holdings")
                holdings = {
                    row["ticker"]: {"cost_price": row["cost_price"], "quantity": row["quantity"]}
                    for row in rows
                }
            self._send_json(200, holdings)
            return
        if path == "/api/a3-2x/manual-trades":
            with closing(a3_2x_db()) as conn:
                conn.execute("BEGIN")
                ledger = double7_manual_ledger(conn)
            self._send_json(200, ledger)
            return
        if path == "/api/a3-2x/manual-valuation":
            self._send_json(200, double7_manual_valuation(a3_2x_db))
            return
        if path == "/api/monthly-momentum":
            market = _read_json(DATA_DIR / "core_satellite_market.json", {})
            replay = _read_json(_research_snapshot("monthly_momentum_replay.json"), {})
            with closing(monthly_mom_db()) as conn:
                conn.execute("BEGIN")
                payload = monthly_momentum.view(conn, market, replay)
            payload["running"] = MONTHLY_MOM_LOCK.locked()
            payload["imessage_enabled"] = strategy_imessage_enabled("mm_ew_40_60", _load_app_config())
            self._send_json(200, payload)
            return
        if path == "/api/monthly-momentum/manual-holdings":
            with closing(monthly_mom_db()) as conn:
                rows = conn.execute("SELECT ticker, cost_price, quantity FROM double7_manual_holdings")
                holdings = {
                    row["ticker"]: {"cost_price": row["cost_price"], "quantity": row["quantity"]}
                    for row in rows
                }
            self._send_json(200, holdings)
            return
        if path == "/api/monthly-momentum/manual-trades":
            with closing(monthly_mom_db()) as conn:
                conn.execute("BEGIN")
                ledger = double7_manual_ledger(conn)
            self._send_json(200, ledger)
            return
        if path == "/api/monthly-momentum/manual-valuation":
            self._send_json(200, double7_manual_valuation(monthly_mom_db))
            return
        if path == "/api/donchian":
            market = _read_json(DATA_DIR / "core_satellite_market.json", {})
            replay = _read_json(_research_snapshot("donchian_replay.json"), {})
            with closing(donchian_db()) as conn:
                conn.execute("BEGIN")
                payload = donchian_turtle.view(conn, market, replay)
            payload["running"] = DONCHIAN_LOCK.locked()
            payload["imessage_enabled"] = strategy_imessage_enabled("donchian_20", _load_app_config())
            self._send_json(200, payload)
            return
        if path == "/api/donchian/manual-holdings":
            with closing(manual_db()) as conn:
                rows = conn.execute("SELECT ticker, cost_price, quantity FROM double7_manual_holdings")
                holdings = {
                    row["ticker"]: {"cost_price": row["cost_price"], "quantity": row["quantity"]}
                    for row in rows
                }
            self._send_json(200, holdings)
            return
        if path == "/api/donchian/manual-trades":
            with closing(manual_db()) as conn:
                conn.execute("BEGIN")
                ledger = double7_manual_ledger(conn)
            self._send_json(200, ledger)
            return
        if path == "/api/donchian/manual-valuation":
            self._send_json(200, double7_manual_valuation(manual_db, marks_db=donchian_db if manual_db is pure_donchian_manual_db else None))
            return
        if path == "/api/forecast-5y":
            report = _read_json(_research_snapshot("forecast_5y_report.json"), {})
            for key, metrics in report.get("metrics_10y", {}).items():
                if key in RESEARCH_NAMES:
                    metrics["label"] = RESEARCH_NAMES[key]
            self._send_json(200, report)
            return
        if path == "/api/dual-engine":
            market = _read_json(DATA_DIR / "core_satellite_market.json", {})
            with closing(a3_2x_db()) as conn:
                conn.execute("BEGIN")
                a3_dash = a3_2x.dashboard(conn, dt.datetime.now(double7.NY), 1)
            with closing(monthly_mom_db()) as conn:
                conn.execute("BEGIN")
                mm_payload = monthly_momentum.view(conn, market, {})
            report = _read_json(_research_snapshot("forecast_5y_report.json"), {})
            self._send_json(200, dual_engine.build(a3_dash, mm_payload, report))
            return
        if path == "/api/double7/manual-holdings":
            with closing(double7_db()) as conn:
                rows = conn.execute("SELECT ticker, cost_price, quantity FROM double7_manual_holdings")
                holdings = {
                    row["ticker"]: {"cost_price": row["cost_price"], "quantity": row["quantity"]}
                    for row in rows
                }
            self._send_json(200, holdings)
            return
        if path == "/api/double7/manual-trades":
            with closing(double7_db()) as conn:
                conn.execute("BEGIN")
                ledger = double7_manual_ledger(conn)
            self._send_json(200, ledger)
            return
        if path == "/api/double7/manual-valuation":
            self._send_json(200, double7_manual_valuation())
            return
        if path == "/api/config":
            wl = _read_json(WATCHLIST_PATH, {})
            self._send_json(
                200,
                {
                    "config": _load_app_config(mask_secrets=True),
                    "strategy_version": wl.get("strategy_version", "v1.1"),
                    "risk_config": wl.get("risk_config") or {},
                    "swing_config": wl.get("swing_config") or {},
                },
            )
            return
        if path in ("/api/logs/jobs", "/api/logs/pushes"):
            try:
                result = read_log_page(path.rsplit("/", 1)[1], qs)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
                return
            self._send_json(200, result)
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self) -> None:
        path, manual_db = donchian_manual_route(urllib.parse.urlsplit(self.path).path)
        if path == "/api/close-summary":
            try:
                day = close_summary.backfill(DATA_DIR, self._read_json_body().get("day"), dt.datetime.now(NY))
                self._send_json(200, {"day": day})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error:
                self._send_json(503, {"error": "暂时无法补算收盘总结"})
            return
        parts = path.strip("/").split("/")
        if len(parts) == 4 and parts[:2] == ["api", "portfolios"] and parts[2] in candidate_books.PORTFOLIOS and parts[3] == "manual":
            if self.headers.get_content_type() != "application/json":
                self._send_json(415, {"error": "请使用 JSON 请求"})
                return
            try:
                with closing(candidate_books.connect(DATA_DIR)) as conn:
                    candidate_books.record(conn, parts[2], self._read_json_body(), dt.datetime.now(NY))
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error:
                self._send_json(503, {"error": "暂时无法保存成交，请重试"})
            else:
                self._send_json(200, {"ok": True})
            return
        if path in ("/api/ai/connections", "/api/ai/test", "/api/ai/preference",
                    "/api/ai/reset", "/api/ai/strategy-reports", "/api/a3/weekly-reports"):
            if self.headers.get_content_type() != "application/json":
                self._send_json(415, {"error": "请使用 JSON 请求"})
                return
            try:
                data = self._read_json_body()
                with closing(a3_db()) as conn:
                    if path == "/api/ai/connections":
                        identifier = ai_connections.save(conn, DATA_DIR, data)
                        self._send_json(200, {"ok": True, "profile_id": identifier})
                        return
                    elif path == "/api/ai/preference":
                        a3_weekly_ai.preference(conn, DATA_DIR, data)
                    elif path == "/api/ai/strategy-reports":
                        topic = strategy_ai.topic_id(data.get("topic"))
                        day = data.get("day") if topic == "trade" or topic in candidate_books.PORTFOLIOS else ""
                        conn.execute("BEGIN")
                        evidence = strategy_evidence(conn, topic, day)
                        conn.commit()
                        report_id = strategy_ai.generate(conn, DATA_DIR, topic, evidence, day)
                        self._send_json(200, {"ok": True, "id": report_id})
                        return
                    elif path == "/api/ai/reset":
                        ai_connections.delete(conn, data)
                    elif path == "/api/ai/test":
                        config = ai_connections.test_settings(conn, DATA_DIR, data)
                        report = data.get("report", False)
                        if type(report) is not bool:
                            raise ValueError("测试类型无效")
                        started = time.monotonic()
                        if report:
                            a3_weekly_ai.cited_completion(config, "用一句中文说明测试信号，并引用【T1】。证据 T1：模拟信号已就绪。",
                                                         {"T1": "模拟信号已就绪"})
                        else:
                            ai_connections.complete(config, "Reply with OK.", probe=True)
                        self._send_json(200, {"ok": True, "provider": config["provider"], "model": config["model"],
                                              "report": report, "latency_ms": round((time.monotonic()-started)*1000)})
                        return
                    else:
                        a3_weekly_ai.generate(conn, DATA_DIR)
                self._send_json(200, {"ok": True})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except (sqlite3.Error, OSError):
                self._send_json(503, {"error": "无法读取或保存本地 AI 数据"})
            return
        if path == "/api/a3/manual-holdings":
            try:
                ledger = save_double7_manual_holdings(
                    self._read_json_body().get("holdings"), db=a3_db, tickers=("VOO", "XLK", "QQQM", "SMH"))
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3] Manual holdings write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法保存手动持仓，请重试。"})
            else:
                self._send_json(200, {"ok": True, "ledger": ledger})
            return
        if path == "/api/a3/manual-trades":
            try:
                ledger = record_double7_manual_trade(
                    self._read_json_body(), db=a3_db, tickers=("VOO", "XLK", "QQQM", "SMH"))
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3] Manual trade write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法记录成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path == "/api/double7/manual-holdings":
            try:
                ledger = save_double7_manual_holdings(self._read_json_body().get("holdings"))
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[D7] Manual holdings write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法保存手动持仓，请重试。"})
            else:
                self._send_json(200, {"ok": True, "ledger": ledger})
            return
        if path == "/api/double7/manual-trades":
            try:
                ledger = record_double7_manual_trade(self._read_json_body())
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[D7] Manual trade write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法记录成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path == "/api/run/double7":
            code, message = run_double7("manual")
            self._send_json(code, {"ok": code == 200, "message": message})
            return
        if path == "/api/run/a3":
            code, message = run_a3("manual")
            self._send_json(code, {"ok": code == 200, "message": message})
            return
        if path == "/api/a3-2x/manual-holdings":
            try:
                ledger = save_double7_manual_holdings(
                    self._read_json_body().get("holdings"), db=a3_2x_db, tickers=a3_2x.ALL_EXEC_SYMBOLS)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3-2X] Manual holdings write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法保存手动持仓，请重试。"})
            else:
                self._send_json(200, {"ok": True, "ledger": ledger})
            return
        if path == "/api/a3-2x/manual-trades":
            try:
                ledger = record_double7_manual_trade(
                    self._read_json_body(), db=a3_2x_db, tickers=a3_2x.ALL_EXEC_SYMBOLS)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3-2X] Manual trade write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法记录成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path == "/api/run/a3-2x":
            code, message = run_a3_2x("manual")
            self._send_json(code, {"ok": code == 200, "message": message})
            return
        if path == "/api/monthly-momentum/config":
            try:
                with MONTHLY_MOM_LOCK, closing(monthly_mom_db()) as conn:
                    monthly_momentum.init(conn)
                    cfg = monthly_momentum.save_config(conn, self._read_json_body())
                self._send_json(200, {"ok": True, "config": cfg})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            return
        if path == "/api/monthly-momentum/reset":
            with MONTHLY_MOM_LOCK, closing(monthly_mom_db()) as conn:
                monthly_momentum.reset(conn)
            ok, msg = _refresh_monthly_momentum(notify=False)
            self._send_json(200, {"ok": True, "message": "已重置月度动量模拟账户" + (f" · {msg}" if ok else "")})
            return
        if path == "/api/run/monthly-momentum":
            ok, msg = _refresh_monthly_momentum(notify=True)
            self._send_json(200 if ok else 400, {"ok": ok, "message": msg})
            return
        if path == "/api/monthly-momentum/manual-holdings":
            try:
                ledger = save_double7_manual_holdings(
                    self._read_json_body().get("holdings"),
                    db=monthly_mom_db,
                    tickers=monthly_momentum.ALL_MANUAL_SYMBOLS,
                )
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[MM] Manual holdings write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法保存手动持仓，请重试。"})
            else:
                self._send_json(200, {"ok": True, "ledger": ledger})
            return
        if path == "/api/monthly-momentum/manual-trades":
            try:
                ledger = record_double7_manual_trade(
                    self._read_json_body(),
                    db=monthly_mom_db,
                    tickers=monthly_momentum.ALL_MANUAL_SYMBOLS,
                )
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[MM] Manual trade write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法记录成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path == "/api/donchian/config":
            try:
                with DONCHIAN_LOCK, closing(donchian_db()) as conn:
                    donchian_turtle.init(conn)
                    cfg = donchian_turtle.save_config(conn, self._read_json_body())
                self._send_json(200, {"ok": True, "config": cfg})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            return
        if path == "/api/donchian/reset":
            with DONCHIAN_LOCK, closing(donchian_db()) as conn:
                donchian_turtle.reset(conn)
            ok, msg = _refresh_donchian_turtle(notify=False)
            self._send_json(200, {"ok": True, "message": "已重置海龟突破模拟账户" + (f" · {msg}" if ok else "")})
            return
        if path == "/api/run/donchian":
            ok, msg = _refresh_donchian_turtle(notify=True)
            self._send_json(200 if ok else 400, {"ok": ok, "message": msg})
            return
        if path == "/api/donchian/manual-holdings":
            try:
                ledger = save_double7_manual_holdings(
                    self._read_json_body().get("holdings"),
                    db=manual_db,
                    tickers=donchian_turtle.ALL_MANUAL_SYMBOLS,
                )
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[DT] Manual holdings write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法保存手动持仓，请重试。"})
            else:
                self._send_json(200, {"ok": True, "ledger": ledger})
            return
        if path == "/api/donchian/manual-trades":
            try:
                ledger = record_double7_manual_trade(
                    self._read_json_body(),
                    db=manual_db,
                    tickers=donchian_turtle.ALL_MANUAL_SYMBOLS,
                )
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[DT] Manual trade write failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法记录成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return

        if path == "/api/double7/dividends":
            try:
                entry = self._read_json_body()
                if not DOUBLE7_LOCK.acquire(blocking=False):
                    self._send_json(409, {"error": "Double 7 正在执行，请稍后重试"})
                    return
                try:
                    with closing(double7_db()) as conn:
                        created = double7.funds.record_dividend(conn, entry, dt.datetime.now(double7.NY))
                finally:
                    DOUBLE7_LOCK.release()
                self._send_json(201 if created else 200, {"created": created})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                self._send_json(503, {"error": str(exc)})
            return

        if path == "/api/portfolio":
            try:
                body = self._read_json_body()
                _save_portfolio_config(body)
                kl = _load_latest_kline_levels()
                ndx = _read_json(DATA_DIR / "latest_ndx100_picks.json", {})
                self._send_json(200, {"ok": True, "portfolio": _portfolio_payload(kl, ndx)})
            except Exception as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            return
        if path == "/api/portfolio/paper/reset":
            try:
                _paper_portfolio_reset()
                kl = _load_latest_kline_levels()
                ndx = _read_json(DATA_DIR / "latest_ndx100_picks.json", {})
                self._send_json(200, {"ok": True, "portfolio": _portfolio_payload(kl, ndx)})
            except Exception as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            return
        if path == "/api/config":
            try:
                body = self._read_json_body()
                saved = _save_app_config(body)
                self._send_json(200, {"ok": True, "config": saved})
            except Exception as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            return
        if path == "/api/config/test-imessage":
            try:
                body = self._read_json_body()
            except Exception as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            cfg = _load_app_config(mask_secrets=False)
            target = (body.get("target") or cfg.get("imessage_target") or "").strip()
            webhook_url = (body.get("webhook_url") or cfg.get("imessage_webhook_url") or "").strip()
            webhook_token = cfg.get("imessage_webhook_token") or ""
            try:
                url = dashboard_url(body.get("tailscale_dashboard_url", cfg.get("tailscale_dashboard_url", "")))
                msg = format_imessage((body.get("message") or "").strip() or "iMessage 测试", url)
            except (TypeError, ValueError, AttributeError) as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return

            if not target and not webhook_url:
                self._send_json(400, {"ok": False, "error": "请先填写 imessage_target 或 imessage_webhook_url"})
                return

            ok, detail, latency_ms = send_imessage(target, msg, webhook_url, webhook_token)
            log_id = record_push_log(
                channel="imessage",
                target=target or webhook_url,
                title="test-imessage",
                message=msg,
                status="ok" if ok else "failed",
                latency_ms=latency_ms,
                detail=detail,
            )
            self._send_json(
                200 if ok else 502,
                {
                    "ok": ok,
                    "log_id": log_id,
                    "channel": "imessage",
                    "target": target or webhook_url,
                    "latency_ms": latency_ms,
                    "detail": detail,
                },
            )
            return
        if path in ("/api/logs/pushes/clear", "/api/logs/jobs/clear"):
            try:
                cutoff = log_cleanup_cutoff(self._read_json_body())
            except ValueError as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            table, timestamp = (
                ("push_delivery_log", "created_at") if path.endswith("/pushes/clear")
                else ("job_runs_log", "finished_at")
            )
            sql, params = f"DELETE FROM {table}", ()
            if cutoff is not None:
                sql += f" WHERE julianday({timestamp}) < julianday(?)"
                params = (cutoff,)
            conn = sqlite3.connect(DATA_DIR / "market_review.db")
            try:
                cur = conn.execute(sql, params)
                conn.commit()
                deleted = cur.rowcount
            finally:
                conn.close()
            self._send_json(200, {"ok": True, "deleted": deleted})
            return
        if path == "/api/run/ndx100":
            with STATE_LOCK:
                if STATE["running_job"]:
                    self._send_json(409, {"ok": False, "message": f"已有任务正在运行：{STATE['running_job']}"})
                    return
            threading.Thread(target=run_ndx100_scan, args=("manual",), daemon=True).start()
            self._send_json(202, {"ok": True, "message": "已触发纳斯达克 100 选股扫描（约 5–10 秒完成，页面将自动刷新）"})
            return
        if path == "/api/run/daily":
            with STATE_LOCK:
                if STATE["running_job"]:
                    self._send_json(409, {"ok": False, "message": f"已有任务正在运行：{STATE['running_job']}"})
                    return
            threading.Thread(target=run_daily_pipeline, args=("manual",), daemon=True).start()
            self._send_json(202, {"ok": True, "message": "已触发全量双策略 + 纳指 100 更新（约 25–45 秒完成）"})
            return
        if path == "/api/run/backtest":
            with STATE_LOCK:
                if STATE["running_job"]:
                    self._send_json(409, {"ok": False, "message": f"已有任务正在运行：{STATE['running_job']}"})
                    return
            threading.Thread(target=run_monthly_backtest, args=("manual",), daemon=True).start()
            self._send_json(202, {"ok": True, "message": "已触发 1 年历史 Walk-Forward 回测（约 30–60 秒完成）"})
            return
        self._send_json(404, {"error": "not_found"})

    def do_PUT(self) -> None:
        prefix = "/api/double7/manual-trades/"
        a3_prefix = "/api/a3/manual-trades/"
        a3_2x_prefix = "/api/a3-2x/manual-trades/"
        mm_prefix = "/api/monthly-momentum/manual-trades/"
        don_prefix = "/api/donchian/manual-trades/"
        path, manual_db = donchian_manual_route(urllib.parse.urlsplit(self.path).path)
        if path.startswith(don_prefix):
            try:
                ledger = update_double7_manual_trade(
                    path[len(don_prefix):], self._read_json_body(), db=manual_db,
                    tickers=donchian_turtle.ALL_MANUAL_SYMBOLS)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[DT] Manual trade update failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法修改成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(mm_prefix):
            try:
                ledger = update_double7_manual_trade(
                    path[len(mm_prefix):], self._read_json_body(), db=monthly_mom_db,
                    tickers=monthly_momentum.ALL_MANUAL_SYMBOLS)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[MM] Manual trade update failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法修改成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(a3_2x_prefix):
            try:
                ledger = update_double7_manual_trade(
                    path[len(a3_2x_prefix):], self._read_json_body(), db=a3_2x_db,
                    tickers=a3_2x.ALL_EXEC_SYMBOLS)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3-2X] Manual trade update failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法修改成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(a3_prefix):
            try:
                ledger = update_double7_manual_trade(
                    path[len(a3_prefix):], self._read_json_body(), db=a3_db,
                    tickers=("VOO", "XLK", "QQQM", "SMH"))
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3] Manual trade update failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法修改成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(prefix):
            try:
                ledger = update_double7_manual_trade(path[len(prefix):], self._read_json_body())
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[D7] Manual trade update failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法修改成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        self._send_json(404, {"error": "not_found"})

    def do_DELETE(self) -> None:
        path, manual_db = donchian_manual_route(urllib.parse.urlsplit(self.path).path)
        parts = path.strip("/").split("/")
        if len(parts) == 5 and parts[:2] == ["api", "portfolios"] and parts[2] in candidate_books.PORTFOLIOS and parts[3] == "manual":
            try:
                with closing(candidate_books.connect(DATA_DIR)) as conn:
                    candidate_books.remove(conn, parts[2], _manual_trade_id(parts[4]))
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error:
                self._send_json(503, {"error": "暂时无法撤销记录"})
            else:
                self._send_json(200, {"ok": True})
            return
        prefix = "/api/double7/manual-trades/"
        a3_prefix = "/api/a3/manual-trades/"
        a3_2x_prefix = "/api/a3-2x/manual-trades/"
        mm_prefix = "/api/monthly-momentum/manual-trades/"
        don_prefix = "/api/donchian/manual-trades/"
        if path.startswith(don_prefix):
            try:
                ledger = delete_double7_manual_trade(path[len(don_prefix):], db=manual_db)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[DT] Manual trade delete failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法删除成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(mm_prefix):
            try:
                ledger = delete_double7_manual_trade(path[len(mm_prefix):], db=monthly_mom_db)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[MM] Manual trade delete failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法删除成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(a3_2x_prefix):
            try:
                ledger = delete_double7_manual_trade(path[len(a3_2x_prefix):], db=a3_2x_db)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3-2X] Manual trade delete failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法删除成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(a3_prefix):
            try:
                ledger = delete_double7_manual_trade(path[len(a3_prefix):], db=a3_db)
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[A3] Manual trade delete failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法删除成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        if path.startswith(prefix):
            try:
                ledger = delete_double7_manual_trade(path[len(prefix):])
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except sqlite3.Error as exc:
                print(f"[D7] Manual trade delete failed: {exc}", file=sys.stderr, flush=True)
                self._send_json(500, {"error": "暂时无法删除成交，请重试。"})
            else:
                self._send_json(200, ledger)
            return
        self._send_json(404, {"error": "not_found"})


def main() -> int:
    init_ops_tables()
    _upgrade_portfolio_capital()
    if SCHEDULER_ENABLED:
        _refresh_monthly_momentum(notify=False)
    server = http.server.ThreadingHTTPServer((HOST, PORT), HealthHandler)

    def _handle_stop(signum, _frame):
        print(f"[SCHED] Received signal {signum}, shutting down...", flush=True)
        STOP_EVENT.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    with closing(candidate_books.connect(DATA_DIR)) as conn:
        candidate_books.initialize(conn)
    workers = []
    if SCHEDULER_ENABLED:
        for target in (
            candidate_scheduler, close_summary_scheduler, candidate_observation_scheduler,
            scheduler_loop, double7_scheduler, a3_scheduler, a3_2x_scheduler, weekly_ai_scheduler,
        ):
            worker = threading.Thread(target=target, daemon=True)
            worker.start()
            workers.append(worker)
    print(f"[SCHED] KLinePilot dashboard listening on {HOST}:{server.server_port}", flush=True)
    with server:
        server.serve_forever()
    for worker in workers:
        worker.join(timeout=5)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
