#!/usr/bin/env python3
"""
零依赖多源美股行情适配层：Alpaca（主力） + Finnhub（可选辅助） + Yahoo Finance（兜底 & 宏观指数）
"""

import datetime as dt
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from exchange_calendar import NY, regular_bounds
from typing import Dict, List, Optional, Tuple

BASE_DIR = Path(__file__).resolve().parent
ALPACA_DATA_BASE = "https://data.alpaca.markets/v2"
FINNHUB_BASE = "https://finnhub.io/api/v1"
YAHOO_CHART_URL = (
    "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
    "?range={range_str}&interval={interval}&includePrePost=true"
)


def signal_trigger_source() -> str:
    source = os.environ.get("ORBIT_SIGNAL_TRIGGER", "manual")
    return source if source in {"manual", "schedule", "startup"} else "unknown"


def load_env() -> Dict[str, str]:
    """按优先级加载环境变量：系统环境变量 > .env"""
    env_vars: Dict[str, str] = {}
    for candidate in (BASE_DIR / ".env",):
        if not candidate.exists():
            continue
        for raw in candidate.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k:
                env_vars[k] = v
    for k in (
        "APCA_API_KEY_ID",
        "APCA_API_SECRET_KEY",
        "ALPACA_HIST_FEED",
        "ALPACA_LIVE_FEED",
        "FINNHUB_API_KEY",
    ):
        if os.environ.get(k):
            env_vars[k] = os.environ[k]
    return env_vars


def _http_get_json(url: str, headers: Optional[Dict[str, str]] = None, timeout: int = 12, archive=None) -> Dict:
    req_headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Accept": "application/json",
    }
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, headers=req_headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    receipt = archive(raw) if archive else None
    payload = json.loads(raw)
    if receipt is not None:
        payload["_orbit_receipt_id"] = receipt
    return payload


def _alpaca_headers(env: Dict[str, str]) -> Optional[Dict[str, str]]:
    key = env.get("APCA_API_KEY_ID", "").strip()
    secret = env.get("APCA_API_SECRET_KEY", "").strip()
    if not key or not secret:
        return None
    return {
        "APCA-API-KEY-ID": key,
        "APCA-API-SECRET-KEY": secret,
    }


def _fetch_alpaca_bars(
    symbol: str,
    timeframe: str,
    days_back: int,
    feed: str,
    headers: Dict[str, str],
    archive=None,
    adjustment: str = "split",
) -> List[Dict]:
    now_utc = dt.datetime.now(dt.timezone.utc)
    # 免费 Basic 版 SIP 限制最近 15 分钟，自动回退 16 分钟避免 403
    end_dt = now_utc - dt.timedelta(minutes=16) if feed == "sip" else now_utc
    start_dt = end_dt - dt.timedelta(days=days_back)

    params = {
        "timeframe": timeframe,
        "start": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "end": end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "limit": "1000",
        "adjustment": adjustment,
        "feed": feed,
        "sort": "asc",
    }
    url = f"{ALPACA_DATA_BASE}/stocks/{urllib.parse.quote(symbol)}/bars?{urllib.parse.urlencode(params)}"
    payload = _http_get_json(url, headers=headers, archive=archive)
    raw_bars = payload.get("bars") or []
    bars = []
    schedule = {}
    for b in raw_bars:
        ts_str = b.get("t", "")
        instant = dt.datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        day = instant.astimezone(NY).date()
        if timeframe == "15Min":
            if day not in schedule:
                schedule[day] = regular_bounds(day)
            start, end = schedule[day]
            if not start <= instant.timestamp() < end:
                continue
        else:
            start, end = 0, 0
        date_str = day.isoformat()
        bars.append(
            {
                "date": date_str, "ts": int(instant.timestamp()),
                "session_start": start, "session_end": end, "receipt_id": payload.get("_orbit_receipt_id"),
                "open": float(b["o"]),
                "high": float(b["h"]),
                "low": float(b["l"]),
                "close": float(b["c"]),
                "volume": float(b.get("v") or 0.0),
                "vwap": float(b["vw"]) if b.get("vw") is not None else None,
            }
        )
    return bars


YAHOO_REGULAR_CHART_URL = YAHOO_CHART_URL.replace("includePrePost=true", "includePrePost=false")


def fetch_yahoo_ohlcv(
    symbol: str, range_str: str = "6mo", interval: str = "1d", archive=None, *, total_return: bool = False
) -> List[Dict]:
    url = YAHOO_REGULAR_CHART_URL.format(symbol=urllib.parse.quote(symbol, safe=""), range_str=range_str, interval=interval)
    payload = _http_get_json(url, archive=archive)
    receipt_id = payload.get("_orbit_receipt_id")
    chart = payload.get("chart", {})
    if chart.get("error"):
        raise RuntimeError(f"Yahoo API error for {symbol}: {chart['error']}")
    result = (chart.get("result") or [None])[0]
    if not result:
        raise RuntimeError(f"No data returned for {symbol}")

    timestamps = result.get("timestamp") or []
    quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    volumes = quote.get("volume") or []

    adjusted = []
    if total_return:
        adj_series = (result.get("indicators") or {}).get("adjclose") or []
        adjusted = (adj_series[0] or {}).get("adjclose", []) if adj_series else []
        if not adjusted or len(adjusted) != len(timestamps):
            raise ValueError(f"Missing Yahoo adjusted close series for {symbol}")
        if any(len(values) != len(timestamps) for values in (opens, highs, lows, closes, volumes)):
            raise ValueError(f"Incomplete Yahoo daily bars for {symbol}")

    meta = result.get("meta", {})
    periods = meta.get("tradingPeriods", [])
    if isinstance(periods, dict):
        periods = periods.get("regular", [])
    windows = [p for group in periods for p in (group if isinstance(group, list) else [group]) if isinstance(p, dict)]
    windows.append((meta.get("currentTradingPeriod") or {}).get("regular", {}))
    session_dates = {dt.datetime.fromtimestamp(p["start"], NY).date().isoformat(): p
                     for p in windows if p.get("start") and p.get("end")}
    bars = []
    for i, (ts, o, h, l, c, v) in enumerate(zip(timestamps, opens, highs, lows, closes, volumes)):
        if None in (o, h, l, c):
            continue
        if total_return:
            adj = adjusted[i]
            if adj is None or not math.isfinite(adj) or adj <= 0 or not math.isfinite(c) or c <= 0:
                raise ValueError(f"Invalid Yahoo adjusted close for {symbol} at {ts}")
            factor = adj / c
            o, h, l, c = o * factor, h * factor, l * factor, adj
        day = dt.datetime.fromtimestamp(ts, NY).date().isoformat()
        regular = session_dates.get(day, {})
        bars.append(
            {
                "ts": ts, "receipt_id": receipt_id,
                "date": day, "session_start": regular.get("start", 0), "session_end": regular.get("end", 0),
                "open": float(o),
                "high": float(h),
                "low": float(l),
                "close": float(c),
                "volume": float(v or 0.0),
                "vwap": None,
            }
        )
    return bars


def fetch_daily_bars(symbol: str, env: Optional[Dict[str, str]] = None, archive=None) -> Tuple[List[Dict], str]:
    """返回 (日线bars, 实际数据源标识)"""
    env = env if env is not None else load_env()
    alpaca_hdrs = _alpaca_headers(env)
    is_index = symbol.startswith("^")

    if alpaca_hdrs and not is_index:
        primary_feed = env.get("ALPACA_HIST_FEED", "sip").lower()
        feeds_to_try = ["sip", "sip", "iex"] if primary_feed == "sip" else [primary_feed] + (["iex"] if primary_feed != "iex" else [])
        for feed in feeds_to_try:
            try:
                bars = _fetch_alpaca_bars(symbol, "1Day", 180, feed, alpaca_hdrs, archive(f"alpaca:{feed}") if archive else None)
                if bars:
                    return bars, f"alpaca:{feed}"
            except (OSError, ValueError, RuntimeError, KeyError):
                continue

    bars = fetch_yahoo_ohlcv(symbol, range_str="6mo", interval="1d", archive=archive("yahoo") if archive else None)
    return bars, "yahoo"


def fetch_intraday_15m_bars(symbol: str, env: Optional[Dict[str, str]] = None, archive=None) -> Tuple[List[Dict], str]:
    """返回 (15分钟bars, 实际数据源标识)"""
    env = env if env is not None else load_env()
    alpaca_hdrs = _alpaca_headers(env)
    is_index = symbol.startswith("^")

    if alpaca_hdrs and not is_index:
        primary_feed = env.get("ALPACA_HIST_FEED", "sip").lower()
        feeds_to_try = ["sip", "sip", "iex"] if primary_feed == "sip" else [primary_feed] + (["iex"] if primary_feed != "iex" else [])
        for feed in feeds_to_try:
            try:
                bars = _fetch_alpaca_bars(symbol, "15Min", 7, feed, alpaca_hdrs, archive(f"alpaca:{feed}") if archive else None)
                if bars:
                    return bars, f"alpaca:{feed}"
            except (OSError, ValueError, RuntimeError, KeyError):
                continue

    bars = fetch_yahoo_ohlcv(symbol, range_str="5d", interval="15m", archive=archive("yahoo") if archive else None)
    return bars, "yahoo"


def fetch_live_price(symbol: str, env: Optional[Dict[str, str]] = None) -> Tuple[float, float, str]:
    """盘中实时报价：Alpaca Snapshot -> Finnhub Quote -> Yahoo 1m，返回 (现价, 前收, 数据源)"""
    env = env if env is not None else load_env()
    is_index = symbol.startswith("^")

    # 1. Alpaca Snapshot（默认 iex 免费实时）
    alpaca_hdrs = _alpaca_headers(env)
    if alpaca_hdrs and not is_index:
        live_feed = env.get("ALPACA_LIVE_FEED", "iex").lower()
        try:
            url = f"{ALPACA_DATA_BASE}/stocks/{urllib.parse.quote(symbol)}/snapshot?feed={live_feed}"
            snap = _http_get_json(url, headers=alpaca_hdrs, timeout=8)
            latest_trade = snap.get("latestTrade") or {}
            prev_bar = snap.get("prevDailyBar") or {}
            daily_bar = snap.get("dailyBar") or {}
            price = latest_trade.get("p") or daily_bar.get("c")
            prev_close = prev_bar.get("c") or price
            if price is not None:
                return float(price), float(prev_close or price), f"alpaca:{live_feed}"
        except Exception:
            pass

    # 2. Finnhub Quote（可选免费辅助）
    finnhub_key = env.get("FINNHUB_API_KEY", "").strip()
    if finnhub_key and not is_index:
        try:
            url = f"{FINNHUB_BASE}/quote?symbol={urllib.parse.quote(symbol)}&token={urllib.parse.quote(finnhub_key)}"
            q = _http_get_json(url, timeout=8)
            if q.get("c"):
                return float(q["c"]), float(q.get("pc") or q["c"]), "finnhub"
        except Exception:
            pass

    # 3. Yahoo Finance 1m 兜底
    url = YAHOO_CHART_URL.format(symbol=urllib.parse.quote(symbol), range_str="1d", interval="1m")
    data = _http_get_json(url, timeout=10)
    result = ((data.get("chart") or {}).get("result") or [None])[0]
    if not result:
        raise RuntimeError(f"无行情返回: {symbol}")
    meta = result.get("meta") or {}
    price = meta.get("regularMarketPrice")
    prev_close = meta.get("chartPreviousClose") or meta.get("previousClose") or price
    if price is None:
        closes = (((result.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
        valid = [c for c in closes if c is not None]
        if not valid:
            raise RuntimeError(f"无有效成交价: {symbol}")
        price = valid[-1]
    return float(price), float(prev_close or price), "yahoo"


def fetch_latest_headline(symbol: str, env: Optional[Dict[str, str]] = None) -> Optional[str]:
    """若配置了 FINNHUB_API_KEY，拉取该标的最近 24 小时内最新一条新闻标题。"""
    env = env if env is not None else load_env()
    finnhub_key = env.get("FINNHUB_API_KEY", "").strip()
    if not finnhub_key or symbol.startswith("^"):
        return None
    today = dt.date.today()
    yesterday = today - dt.timedelta(days=1)
    url = (
        f"{FINNHUB_BASE}/company-news?symbol={urllib.parse.quote(symbol)}"
        f"&from={yesterday.isoformat()}&to={today.isoformat()}&token={urllib.parse.quote(finnhub_key)}"
    )
    try:
        items = _http_get_json(url, timeout=6)
        if isinstance(items, list) and items:
            headline = (items[0].get("headline") or "").strip()
            return headline[:80] if headline else None
    except Exception:
        pass
    return None
