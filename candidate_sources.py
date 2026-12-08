"""Free, timestamped research observations for the paper portfolio diagnostics."""

import csv
import io
import json
import math
import urllib.request
import zipfile
from datetime import date, timedelta
from xml.etree.ElementTree import ParseError

import candidate_funds

FUNDS = ("VOO", "XLK", "QQQM", "SMH")
PROXIES = {"ROM": "XLK", "QLD": "QQQM", "USD": "SMH"}
# Fixed outside-pool comparison sample; these tickers never enter the scanner ranking.
OUTSIDE = ("DUK", "SO", "TT", "HUBB", "PH", "APH", "EME", "JCI")
AI_ISSUERS = ("MSFT", "GOOGL", "AMZN", "META")
SERIES = ("DFF", "DFII10", "BAMLH0A0HYM2")


def finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def rates(day):
    start = date.fromisoformat(day) - timedelta(days=65)
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={','.join(SERIES)}&cosd={start}&coed={day}"
    with urllib.request.urlopen(url, timeout=15) as response:
        payload = response.read()
    if zipfile.is_zipfile(io.BytesIO(payload)):
        with zipfile.ZipFile(io.BytesIO(payload)) as bundle:
            bodies = [bundle.read(name) for name in bundle.namelist() if name.endswith(".csv")]
    else:
        bodies = [payload]
    rows = [row for body in bodies for row in csv.DictReader(io.StringIO(body.decode("utf-8-sig")))]
    result = {}
    for series in SERIES:
        points = [(r["observation_date"], finite(r[series])) for r in rows if series in r]
        points = [(d, v) for d, v in points if d <= day and v is not None]
        if len(points) >= 21 and (date.fromisoformat(day) - date.fromisoformat(points[-1][0])).days <= 7:
            result[series] = {
                "date": points[-1][0],
                "value": points[-1][1],
                "change_pp": round(points[-1][1] - points[-21][1], 4),
            }
    return result


def fund_data(ticker):
    data = ticker.funds_data
    members = {}
    for symbol, row in data.top_holdings.iterrows():
        weight = finite(row.get("Holding Percent"))
        if weight and 0 < weight <= 1:
            members[str(symbol).upper()] = weight
    sectors = {
        str(k): float(v) for k, v in (data.sector_weightings or {}).items() if finite(v) and 0 < float(v) <= 1
    }
    if not members or sum(members.values()) > 1.01 or sum(sectors.values()) > 1.01:
        raise ValueError("基金披露权重不可用")
    return {"members": members, "sectors": sectors, "source": "Yahoo Finance · 已披露主要持股"}


def issuer_data(ticker):
    # Report explicitly labels capex as total company capex, never AI-only spending.
    result = {}
    try:
        trend = ticker.eps_trend.loc["+1y"]
        current, previous = finite(trend["current"]), finite(trend["30daysAgo"])
        if current is not None and previous:
            result["forward_eps_change_pct"] = round(100 * (current - previous) / abs(previous), 3)
    except (IndexError, KeyError, ValueError, TypeError, AttributeError):
        pass
    flow = ticker.quarterly_cashflow
    if "Capital Expenditure" in flow.index:
        series = flow.loc["Capital Expenditure"].dropna().sort_index()
        if len(series) and finite(series.iloc[-1]) is not None:
            result.update(
                capex_total_usd=abs(float(series.iloc[-1])), fiscal_end=str(series.index[-1].date())
            )
    return result


def collect(day, direct, previous=None):
    import yfinance as yf

    packet = {"rates": {}, "funds": {}, "issuers": {}, "sectors": {}, "errors": {}}

    def read(group, key, fn):
        try:
            value = fn()
            if not value:
                raise ValueError("empty")
            packet[group][key] = value
        except Exception as exc:  # noqa: BLE001 -- isolate each third-party response
            packet["errors"][key] = type(exc).__name__

    try:
        packet["rates"] = rates(day)
        for key in set(SERIES) - packet["rates"].keys():
            packet["errors"][key] = "缺少近期观察"
    except (OSError, ValueError, KeyError) as exc:
        packet["errors"]["FRED"] = type(exc).__name__
    for symbol in FUNDS:
        read("funds", symbol, lambda s=symbol: fund_data(yf.Ticker(s)))
        if symbol in candidate_funds.URLS:
            try:
                official = candidate_funds.issuer_holdings(symbol, day)
                fund = packet["funds"].setdefault(symbol, {})
                fund.update(official)
                if symbol == "XLK":
                    fund["sectors"] = {"technology": sum(official["members"].values())}
            except (
                OSError,
                ValueError,
                KeyError,
                TypeError,
                IndexError,
                ParseError,
                zipfile.BadZipFile,
            ) as exc:
                packet["errors"][symbol + " 发行方清单"] = type(exc).__name__
    for symbol in AI_ISSUERS:
        read("issuers", symbol, lambda s=symbol: issuer_data(yf.Ticker(s)))
    for symbol in sorted(direct):
        known = (previous or {}).get("sectors", {}).get(symbol)
        if known:
            packet["sectors"][symbol] = known
        else:
            read("sectors", symbol, lambda s=symbol: yf.Ticker(s).get_info().get("sectorKey"))
    return packet


def macro_decision(packet):
    rates_now = packet["rates"]
    if any(s not in rates_now for s in SERIES):
        return None
    # Pre-registered thresholds in percentage points over 20 observations.
    stress = rates_now["BAMLH0A0HYM2"]["change_pp"] >= 0.5 or rates_now["DFII10"]["change_pp"] >= 0.35
    return {
        "mode": "defend" if stress else "base",
        "reason": "20 期信用利差或实际利率达到阈值" if stress else "未达到防守阈值",
    }


def ai_decision(config, packet):
    import ai_connections as ai

    if not macro_decision(packet) or not any(
        "capex_total_usd" in x and "forward_eps_change_pct" in x for x in packet["issuers"].values()
    ):
        return None
    evidence = {k: packet[k] for k in ("rates", "issuers")}
    prompt = (
        "仅用以下已观察数据判断下一交易日科技进攻仓是否需要切回 VOO。"
        "rates 为百分比及近20期百分点变化，issuers 为下一财年 EPS 预期近30天变化及公司总资本开支。"
        "输出 JSON 对象，mode 为 base 或 defend，reason 为一句中文理由。\n"
    )
    raw = ai.complete(config, prompt + json.dumps(evidence, allow_nan=False))
    if raw.startswith("```") and raw.endswith("```"):
        raw = "\n".join(raw.splitlines()[1:-1])
    value = json.loads(raw)
    if (
        not isinstance(value, dict)
        or value.get("mode") not in ("base", "defend")
        or not isinstance(value.get("reason"), str)
        or not value["reason"].strip()
    ):
        raise ValueError("AI 未返回有效研究判断")
    return {
        "mode": value["mode"],
        "reason": value["reason"][:300],
        "provider": config["provider"],
        "model": config["model"],
    }
