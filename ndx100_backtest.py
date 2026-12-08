#!/usr/bin/env python3
"""
KLinePilot（K线领航）— 纳斯达克 100 选股策略（NDX-Pullback v1.0）1 年历史零未来函数 Walk-Forward 回测
- 使用 Alpaca SIP 批量接口拉取纳指 100 成分股 + QQQ 近 1 年真实日 K 线（拆股复权）
- 严格零未来函数（前 70% 样本内 / 后 30% 样本外盲测，同 K 线双触保守按先止损结算）
- 验证同一套「NDX-Pullback v1.0」选股规则在两种持仓周期下的真实表现：
    1. 日内模式（当日回踩入场、硬止损 0.5×ATR、T1=1.8R、尾盘平仓）
    2. 短波段模式（3–10 交易日、硬止损 1.5×ATR、T1=1.8R 减半移保本、T2=3.0R 或收盘跌破 EMA20 离场）
- 同时测试大盘熔断过滤（QQQ 跌破 EMA20 或单日大跌）与候选参数微调，输出完整报告至 data/ndx100_backtest_report.json
"""

import datetime as dt
import json
import sys
import time
import urllib.parse
from collections import defaultdict
from typing import Dict, List, Optional, Tuple

from data_providers import ALPACA_DATA_BASE, _alpaca_headers, _http_get_json, load_env
from exchange_calendar import NY

from app_paths import BASE_DIR, DATA_DIR

# 纳斯达克 100 主力成分股池（100 只）
NDX100_TICKERS = [
    "AAPL", "MSFT", "NVDA", "AMZN", "META", "AVGO", "GOOGL", "TSLA", "COST", "NFLX",
    "TMUS", "AMD", "PEP", "LIN", "CSCO", "ADBE", "QCOM", "TXN", "INTU", "ISRG",
    "AMGN", "AMAT", "BKNG", "HON", "CMCSA", "VRTX", "PANW", "ADP", "GILD", "MU",
    "ADI", "SBUX", "LRCX", "MELI", "KLAC", "INTC", "REGN", "CRWD", "MDLZ", "SNPS",
    "CDNS", "CTAS", "MAR", "PYPL", "CEG", "ORLY", "CSX", "ASML", "MNST", "ABNB",
    "FTNT", "WDAY", "MRVL", "PCAR", "DASH", "ROP", "NXPI", "ADSK", "PAYX", "CPRT",
    "FANG", "ROST", "AEP", "ODFL", "FAST", "KDP", "EA", "CHTR", "EXC", "GEHC",
    "VRSK", "CTSH", "IDXX", "XEL", "DXCM", "BKR", "TEAM", "DDOG", "ZS", "TTD",
    "KHC", "MCHP", "CCEP", "ON", "CSGP", "CDW", "ANSS", "BIIB", "GFS", "LULU",
    "MDB", "WBD", "MRNA", "ILMN", "DLTR", "ARM", "PLTR", "APP", "MSTR", "AXON",
]

# 扩展标普核心蓝筹与高流动性行业龙头（金融/医疗/能源/工业/消费/云与AI/机器人与航天/电力核电电网）
SP_BLUECHIP_TICKERS = [
    "JPM", "BAC", "GS", "MS", "WFC", "V", "MA", "BLK", "AXP", "SCHW",
    "LLY", "UNH", "JNJ", "ABBV", "MRK", "TMO", "PFE", "BMY",
    "XOM", "CVX", "COP", "SLB", "OXY",
    "CAT", "DE", "GE", "BA", "RTX", "LMT", "UNP", "UPS", "ETN",
    "WMT", "HD", "LOW", "MCD", "NKE", "DIS", "KO", "PG", "PM", "TGT",
    "TSM", "CRM", "ORCL", "NOW", "SNOW", "UBER", "SHOP", "NET", "ANET", "DELL",
    "SMCI", "COIN", "HOOD", "SOFI", "SPOT", "RKLB",
    "SPCX", "ASTS", "AVAV", "KTOS", "NOC", "LHX",
    "TER", "ROK", "SYM", "EMR",
    "GEV", "VST", "VRT", "PWR", "CCJ", "NEE", "NRG", "TLN", "OKLO",
    "QNT", "IONQ", "IBM",
]

UNIVERSE_TICKERS = list(dict.fromkeys(NDX100_TICKERS + SP_BLUECHIP_TICKERS))

# 全池标的中文简称映射（覆盖 180 只全行业标的 + 核心 12 标的）
TICKER_NAMES_ZH: Dict[str, str] = {
    # ETF / 特殊核心标的
    "VOO": "先锋标普500ETF", "SPY": "标普500ETF", "QQQ": "纳指100ETF", "SHY": "1-3年美债ETF", "XLK": "科技行业ETF", "QQQM": "纳指100ETF(QQQM)", "SMH": "半导体ETF", "ROM": "2x科技ETF(ProShares)", "QLD": "2x纳指100ETF(ProShares)", "USD": "2x半导体ETF(ProShares)", "SPCX": "SpaceX", "ANT": "Anthropic",
    # 纳斯达克 100 成分股（100 只）
    "AAPL": "苹果", "MSFT": "微软", "NVDA": "英伟达", "AMZN": "亚马逊", "META": "Meta",
    "AVGO": "博通", "GOOGL": "谷歌A", "TSLA": "特斯拉", "COST": "开市客", "NFLX": "奈飞",
    "TMUS": "T-Mobile", "AMD": "超威半导体", "PEP": "百事可乐", "LIN": "林德气体", "CSCO": "思科",
    "ADBE": "奥多比", "QCOM": "高通", "TXN": "德州仪器", "INTU": "财捷", "ISRG": "直觉外科",
    "AMGN": "安进", "AMAT": "应用材料", "BKNG": "缤客", "HON": "霍尼韦尔", "CMCSA": "康卡斯特",
    "VRTX": "福泰制药", "PANW": "派拓网络", "ADP": "自动数据处理", "GILD": "吉利德科学", "MU": "美光科技",
    "ADI": "亚德诺", "SBUX": "星巴克", "LRCX": "泛林集团", "MELI": "美客多", "KLAC": "科磊",
    "INTC": "英特尔", "REGN": "再生元", "CRWD": "CrowdStrike", "MDLZ": "亿滋国际", "SNPS": "新思科技",
    "CDNS": "楷登电子", "CTAS": "信达思", "MAR": "万豪国际", "PYPL": "贝宝", "CEG": "星座能源",
    "ORLY": "奥莱利", "CSX": "CSX铁路", "ASML": "阿斯麦", "MNST": "怪物饮料", "ABNB": "爱彼迎",
    "FTNT": "飞塔信息", "WDAY": "工作日", "MRVL": "迈威尔科技", "PCAR": "帕卡", "DASH": "DoorDash",
    "ROP": "罗珀科技", "NXPI": "恩智浦", "ADSK": "欧特克", "PAYX": "沛齐", "CPRT": "科帕特",
    "FANG": "响尾蛇能源", "ROST": "罗斯百货", "AEP": "美国电力", "ODFL": "老道明货运", "FAST": "快扣",
    "KDP": "克里格胡椒", "EA": "艺电", "CHTR": "特许通讯", "EXC": "爱克斯龙", "GEHC": "GE医疗",
    "VRSK": "威瑞斯克", "CTSH": "高知特", "IDXX": "爱德士", "XEL": "埃克西尔能源", "DXCM": "德康医疗",
    "BKR": "贝克休斯", "TEAM": "Atlassian", "DDOG": "Datadog", "ZS": "Zscaler", "TTD": "萃弈",
    "KHC": "卡夫亨氏", "MCHP": "微芯科技", "CCEP": "可口可乐欧洲", "ON": "安森美", "CSGP": "科斯塔",
    "CDW": "CDW科技", "ANSS": "安世亚太", "BIIB": "渤健", "GFS": "格罗方德", "LULU": "露露乐蒙",
    "MDB": "MongoDB", "WBD": "华纳兄弟探索", "MRNA": "莫德纳", "ILMN": "因美纳", "DLTR": "美元树",
    "ARM": "Arm控股", "PLTR": "帕兰提尔", "APP": "AppLovin", "MSTR": "微策略", "AXON": "Axon安防",
    # 非纳指 100 扩展蓝筹与行业龙头（77 只）
    "JPM": "摩根大通", "BAC": "美国银行", "GS": "高盛", "MS": "摩根士丹利", "WFC": "富国银行",
    "V": "维萨", "MA": "万事达", "BLK": "贝莱德", "AXP": "美国运通", "SCHW": "嘉信理财",
    "LLY": "礼来", "UNH": "联合健康", "JNJ": "强生", "ABBV": "艾伯维", "MRK": "默沙东",
    "TMO": "赛默飞世尔", "PFE": "辉瑞", "BMY": "百时美施贵宝",
    "XOM": "埃克森美孚", "CVX": "雪佛龙", "COP": "康菲石油", "SLB": "斯伦贝谢", "OXY": "西方石油",
    "CAT": "卡特彼勒", "DE": "迪尔农机", "GE": "通用电气航空", "BA": "波音", "RTX": "雷神技术",
    "LMT": "洛克希德马丁", "UNP": "联合太平洋", "UPS": "联合包裹", "ETN": "伊顿",
    "WMT": "沃尔玛", "HD": "家得宝", "LOW": "劳氏", "MCD": "麦当劳", "NKE": "耐克",
    "DIS": "迪士尼", "KO": "可口可乐", "PG": "宝洁", "PM": "菲利普莫里斯", "TGT": "塔吉特",
    "TSM": "台积电", "CRM": "赛富时", "ORCL": "甲骨文", "NOW": "ServiceNow", "SNOW": "Snowflake",
    "UBER": "优步", "SHOP": "Shopify", "NET": "Cloudflare", "ANET": "Arista网络", "DELL": "戴尔科技",
    "SMCI": "超微电脑", "COIN": "Coinbase", "HOOD": "罗宾汉", "SOFI": "SoFi金融", "SPOT": "Spotify",
    "RKLB": "火箭实验室",
    # 商业航天与机器人/自动化龙头（10 只；SPCX 已在上方映射）
    "ASTS": "AST太空移动", "AVAV": "航空环境", "KTOS": "克瑞拓斯防务", "NOC": "诺斯罗普格鲁曼", "LHX": "L3哈里斯科技",
    "TER": "泰瑞达", "ROK": "罗克韦尔自动化", "SYM": "Symbotic机器人", "EMR": "艾默生电气",
    # AI 电力、核电、电网与液冷散热龙头（9 只）
    "GEV": "GE Vernova", "VST": "Vistra能源", "VRT": "维谛技术", "PWR": "广达服务", "CCJ": "卡梅科铀业",
    "NEE": "新纪元能源", "NRG": "NRG能源", "TLN": "Talen能源", "OKLO": "Oklo核能",
    # 量子计算龙头（3 只）
    "QNT": "Quantinuum量子", "IONQ": "IonQ量子", "IBM": "IBM",
}


def fetch_batch_daily_1y(symbols: List[str], env: Dict[str, str], days_back: int = 385, *, adjustment: str = "split", through: dt.date | None = None) -> Dict[str, List[Dict]]:
    headers = _alpaca_headers(env)
    if not headers:
        raise RuntimeError("未检测到 Alpaca API Key（请检查 us_stock_review/.env）")
    feed = env.get("ALPACA_HIST_FEED", "sip").lower()
    now_utc = dt.datetime.now(dt.timezone.utc)
    end_dt = now_utc - dt.timedelta(minutes=16) if feed == "sip" else now_utc
    if through is not None:
        end_dt = min(end_dt, dt.datetime.combine(through + dt.timedelta(days=1), dt.time(), NY).astimezone(dt.timezone.utc))
    start_dt = end_dt - dt.timedelta(days=days_back)

    all_bars: Dict[str, List[Dict]] = defaultdict(list)
    chunk_size = 25
    for idx in range(0, len(symbols), chunk_size):
        batch = symbols[idx : idx + chunk_size]
        page_token: Optional[str] = None
        while True:
            params = {
                "symbols": ",".join(batch),
                "timeframe": "1Day",
                "start": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "end": end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "limit": "10000",
                "adjustment": adjustment,
                "feed": feed,
                "sort": "asc",
            }
            if page_token:
                params["page_token"] = page_token
            url = f"{ALPACA_DATA_BASE}/stocks/bars?{urllib.parse.urlencode(params)}"
            payload = {}
            for attempt in range(3):
                try:
                    payload = _http_get_json(url, headers=headers, timeout=25)
                    break
                except Exception:
                    if attempt == 2:
                        raise
                    time.sleep(1.5)
            bars_map = payload.get("bars") or {}
            for sym, rows in bars_map.items():
                for b in rows:
                    day_str = dt.datetime.fromisoformat(b["t"].replace("Z", "+00:00")).astimezone(NY).date().isoformat()
                    all_bars[sym].append(
                        {
                            "date": day_str,
                            "open": float(b["o"]),
                            "high": float(b["h"]),
                            "low": float(b["l"]),
                            "close": float(b["c"]),
                            "volume": float(b.get("v") or 0.0),
                            "vwap": float(b["vw"]) if b.get("vw") is not None else float(b["c"]),
                        }
                    )
            page_token = payload.get("next_page_token")
            if not page_token:
                break
    return dict(all_bars)


def compute_indicators(bars: List[Dict]) -> Dict[str, Dict]:
    """为单只标的预计算全序列无未来函数指标（索引 t 仅使用 0..t 数据）。"""
    n = len(bars)
    if n < 60:
        return {}
    closes = [b["close"] for b in bars]
    k20, k50 = 2.0 / 21.0, 2.0 / 51.0

    ema20 = [0.0] * n
    ema50 = [0.0] * n
    ema20[19] = sum(closes[:20]) / 20.0
    for i in range(20, n):
        ema20[i] = closes[i] * k20 + ema20[i - 1] * (1.0 - k20)
    ema50[49] = sum(closes[:50]) / 50.0
    for i in range(50, n):
        ema50[i] = closes[i] * k50 + ema50[i - 1] * (1.0 - k50)

    # ATR(14)
    atr14 = [0.0] * n
    trs = [0.0] * n
    for i in range(1, n):
        h, l, pc = bars[i]["high"], bars[i]["low"], bars[i - 1]["close"]
        trs[i] = max(h - l, abs(h - pc), abs(l - pc))
    atr14[14] = sum(trs[1:15]) / 14.0
    for i in range(15, n):
        atr14[i] = (atr14[i - 1] * 13.0 + trs[i]) / 14.0

    # RSI(14)
    rsi14 = [50.0] * n
    gains = [0.0] * n
    losses = [0.0] * n
    for i in range(1, n):
        d = closes[i] - closes[i - 1]
        gains[i] = max(d, 0.0)
        losses[i] = max(-d, 0.0)
    ag = sum(gains[1:15]) / 14.0
    al = sum(losses[1:15]) / 14.0
    rsi14[14] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    for i in range(15, n):
        ag = (ag * 13.0 + gains[i]) / 14.0
        al = (al * 13.0 + losses[i]) / 14.0
        rsi14[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)

    by_date: Dict[str, Dict] = {}
    for i in range(55, n):
        prev_vols = [bars[j]["volume"] for j in range(i - 20, i)]
        avg_vol20 = sum(prev_vols) / 20.0 if prev_vols else 1.0
        prev_dvs = [bars[j]["volume"] * bars[j]["vwap"] for j in range(i - 20, i)]
        avg_dv20 = sum(prev_dvs) / 20.0 if prev_dvs else 0.0
        chg_1d = (bars[i]["close"] - bars[i - 1]["close"]) / bars[i - 1]["close"] * 100.0 if bars[i - 1]["close"] else 0.0
        chg_5d = (bars[i]["close"] - bars[i - 5]["close"]) / bars[i - 5]["close"] * 100.0 if bars[i - 5]["close"] else 0.0
        vol_ratio = bars[i]["volume"] / avg_vol20 if avg_vol20 > 0 else 1.0
        by_date[bars[i]["date"]] = {
            "idx": i,
            "bar": bars[i],
            "ema20": ema20[i],
            "ema50": ema50[i],
            "atr14": atr14[i],
            "rsi14": rsi14[i],
            "avg_vol20": avg_vol20,
            "avg_dv20": avg_dv20,
            "chg_1d": chg_1d,
            "chg_5d": chg_5d,
            "vol_ratio": vol_ratio,
        }
    return by_date


def summarize_trades(trades: List[Dict]) -> Dict:
    n = len(trades)
    if not n:
        return {"trades": 0, "win_rate": 0.0, "total_r": 0.0, "avg_r": 0.0, "profit_factor": 0.0, "max_dd_r": 0.0}
    wins = sum(1 for x in trades if x["r"] > 0)
    gross_win = sum(x["r"] for x in trades if x["r"] > 0)
    gross_loss = abs(sum(x["r"] for x in trades if x["r"] < 0))
    total_r = round(sum(x["r"] for x in trades), 2)
    avg_r = round(total_r / n, 3)
    pf = round(gross_win / gross_loss, 2) if gross_loss > 0 else 99.0
    eq, peak, max_dd = 0.0, 0.0, 0.0
    for x in trades:
        eq += x["r"]
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd
    return {
        "trades": n,
        "win_rate": round(wins / n * 100.0, 1),
        "total_r": total_r,
        "avg_r": avg_r,
        "profit_factor": pf,
        "max_dd_r": round(max_dd, 2),
    }


def run_ndx_backtest(
    bars_by_sym: Dict[str, List[Dict]],
    ind_by_sym: Dict[str, Dict[str, Dict]],
    dates: List[str],
    cfg: Dict,
    mode: str = "swing",
) -> Tuple[Dict, Dict, List[Dict]]:
    """
    严格零未来函数逐日推进回测：
    - 第 t 日收盘依据 0..t 数据做三道过滤（流动性、多头趋势+RSI、跑赢 QQQ + 贴近 EMA20/VWAP）并选出 Top N
    - 第 t+1 日按回踩入场区撮合，同根 K 线保守按先止损结算
    """
    qqq_ind = ind_by_sym["QQQ"]
    split_idx = int(len(dates) * 0.70)
    is_trades: List[Dict] = []
    oos_trades: List[Dict] = []

    top_n = int(cfg.get("top_n", 5))
    min_dv = float(cfg.get("min_dollar_vol", 1e8))
    min_price = float(cfg.get("min_price", 20.0))
    rsi_lo = float(cfg.get("rsi_lo", 45.0))
    rsi_hi = float(cfg.get("rsi_hi", 68.0))
    min_rs_pct = float(cfg.get("min_rs_pct", 0.3))
    max_dist_ema20_pct = float(cfg.get("max_dist_ema20_pct", 1.5))
    min_vol_ratio = float(cfg.get("min_vol_ratio", 1.2))
    use_qqq_gate = bool(cfg.get("use_qqq_gate", True))
    t1_rr = float(cfg.get("t1_rr", 1.8))
    t2_rr = float(cfg.get("t2_rr", 3.0))
    stop_atr = float(cfg.get("stop_atr", 0.5 if mode == "intraday" else 1.5))
    max_hold = int(cfg.get("max_hold", 10))

    # 跟踪波段持仓避免同标的重复开仓
    busy_until: Dict[str, int] = {}

    for di in range(0, len(dates) - 2):
        d_t = dates[di]
        d_next = dates[di + 1]
        q_t = qqq_ind.get(d_t)
        q_next = qqq_ind.get(d_next)
        if not q_t or not q_next:
            continue

        # 大盘熔断保护：第 t 日 QQQ 跌破 EMA20 且当日跌幅 > 1% 时暂停新开多单
        if use_qqq_gate and q_t["bar"]["close"] < q_t["ema20"] and q_t["chg_1d"] < -1.0:
            continue

        candidates = []
        for sym, sym_ind in ind_by_sym.items():
            if sym == "QQQ":
                continue
            if mode == "swing" and busy_until.get(sym, -1) >= di + 1:
                continue
            st = sym_ind.get(d_t)
            if not st:
                continue
            b = st["bar"]
            close = b["close"]
            ema20, ema50, atr14, rsi14 = st["ema20"], st["ema50"], st["atr14"], st["rsi14"]
            if close < min_price or st["avg_dv20"] < min_dv or atr14 <= 0.01:
                continue
            # 1. 日线多头趋势 + RSI 区间
            if not (close > ema20 > ema50 and rsi_lo <= rsi14 <= rsi_hi):
                continue
            # 2. 贴近 EMA20/VWAP 回踩位（不追高）
            dist_ema20_pct = (close - ema20) / ema20 * 100.0
            if dist_ema20_pct > max_dist_ema20_pct:
                continue
            if close < b["vwap"] * 0.995:
                continue
            # 3. 跑赢 QQQ + 量能确认
            rs_diff = st["chg_1d"] - q_t["chg_1d"]
            if rs_diff < min_rs_pct:
                continue
            if st["vol_ratio"] < min_vol_ratio:
                continue

            # 综合打分：相对 QQQ 超额 + 量比 + 贴近 EMA20
            score = rs_diff * 1.5 + min(st["vol_ratio"], 3.0) * 1.2 + (max_dist_ema20_pct - dist_ema20_pct) * 1.0
            candidates.append((score, sym, st))

        candidates.sort(key=lambda x: x[0], reverse=True)
        for score, sym, st in candidates[:top_n]:
            bars = bars_by_sym[sym]
            idx_t = st["idx"]
            if idx_t + 1 >= len(bars):
                continue
            nxt = bars[idx_t + 1]
            # 次日 QQQ 大盘熔断：开盘即大跌跳空超 1% 则放弃当日新开
            if use_qqq_gate:
                q_prev_c = q_t["bar"]["close"]
                q_gap_pct = (q_next["bar"]["open"] - q_prev_c) / q_prev_c * 100.0
                if q_gap_pct <= -1.0:
                    continue

            prev_c = st["bar"]["close"]
            ema20 = st["ema20"]
            atr14 = st["atr14"]
            entry_lo = max(ema20, prev_c - 0.5 * atr14)
            entry_hi = prev_c * 1.003

            # 次日是否触及回踩买区
            if not (nxt["low"] <= entry_hi and nxt["high"] >= entry_lo):
                continue
            entry = min(max(nxt["open"], entry_lo), entry_hi) if (entry_lo <= nxt["open"] <= entry_hi) else (entry_lo + entry_hi) / 2.0
            stop = entry - stop_atr * atr14
            risk = entry - stop
            if risk <= 0.01:
                continue
            t1 = entry + t1_rr * risk
            t2 = entry + t2_rr * risk

            if mode == "intraday":
                if nxt["low"] <= stop:
                    realized_r = -1.0  # 同根 K 线保守按先止损计
                elif nxt["high"] >= t1:
                    realized_r = t1_rr
                else:
                    realized_r = (nxt["close"] - entry) / risk
                realized_r = max(-1.5, min(realized_r, 3.5))
                rec = {"date": nxt["date"], "ticker": sym, "r": round(realized_r, 3), "score": round(score, 2)}
            else:
                half_taken = False
                realized_r = 0.0
                cur_stop = stop
                exit_idx = min(idx_t + max_hold, len(bars) - 1)
                for k in range(idx_t + 1, min(idx_t + max_hold + 1, len(bars))):
                    kb = bars[k]
                    if kb["low"] <= cur_stop:
                        rem = 0.5 if half_taken else 1.0
                        realized_r += rem * ((cur_stop - entry) / risk)
                        exit_idx = k
                        break
                    if (not half_taken) and kb["high"] >= t1:
                        half_taken = True
                        realized_r += 0.5 * t1_rr
                        cur_stop = entry  # 达 T1 移止损至保本
                    if half_taken and kb["high"] >= t2:
                        realized_r += 0.5 * t2_rr
                        exit_idx = k
                        break
                    k_ind = ind_by_sym[sym].get(kb["date"])
                    if k > idx_t + 1 and k_ind and kb["close"] < k_ind["ema20"]:
                        rem = 0.5 if half_taken else 1.0
                        realized_r += rem * ((kb["close"] - entry) / risk)
                        exit_idx = k
                        break
                else:
                    rem = 0.5 if half_taken else 1.0
                    realized_r += rem * ((bars[exit_idx]["close"] - entry) / risk)

                realized_r = max(-1.5, min(realized_r, 4.0))
                busy_until[sym] = di + (exit_idx - idx_t)
                rec = {"date": nxt["date"], "ticker": sym, "r": round(realized_r, 3), "score": round(score, 2)}

            if di < split_idx:
                is_trades.append(rec)
            else:
                oos_trades.append(rec)

    return summarize_trades(is_trades), summarize_trades(oos_trades), is_trades + oos_trades


def main() -> int:
    env = load_env()
    symbols = ["QQQ"] + NDX100_TICKERS
    print(f"[INFO] 正在通过 Alpaca SIP 批量拉取 QQQ + {len(NDX100_TICKERS)} 只纳指 100 成分股近 1 年真实日 K 线...")
    bars_by_sym = fetch_batch_daily_1y(symbols, env, adjustment="all")
    loaded = [s for s in NDX100_TICKERS if len(bars_by_sym.get(s, [])) >= 60]
    print(f"[OK] 成功加载 {len(loaded)} / {len(NDX100_TICKERS)} 只纳指成分股（含 QQQ={len(bars_by_sym.get('QQQ', []))} 根日K）")

    ind_by_sym: Dict[str, Dict[str, Dict]] = {}
    for sym, bars in bars_by_sym.items():
        ind = compute_indicators(bars)
        if ind:
            ind_by_sym[sym] = ind

    dates = sorted(ind_by_sym["QQQ"].keys())
    split_idx = int(len(dates) * 0.70)
    print(f"[INFO] 有效回测交易日: {dates[0]} ~ {dates[-1]}（共 {len(dates)} 日；样本内 70%: {dates[0]}~{dates[split_idx-1]} | 样本外 30%: {dates[split_idx]}~{dates[-1]}）\n")

    base_v1 = {
        "top_n": 5,
        "min_dollar_vol": 1e8,
        "min_price": 0.0,
        "rsi_lo": 45.0,
        "rsi_hi": 68.0,
        "min_rs_pct": 0.3,
        "max_dist_ema20_pct": 1.5,
        "min_vol_ratio": 1.2,
        "use_qqq_gate": True,
        "t1_rr": 1.8,
        "t2_rr": 3.0,
    }

    experiments = [
        ("NDX-Pullback v1.0（日内 T+0：止损0.5×ATR，T1=1.8R，尾盘平）", "intraday", {**base_v1, "stop_atr": 0.5}),
        ("NDX-Pullback v1.0（短波段 3–10D：止损1.5×ATR，T1=1.8R减半移保本）", "swing", {**base_v1, "stop_atr": 1.5, "max_hold": 10}),
        ("变体A（短波段 3–10D：放宽贴近EMA20至2.5% + 量比≥1.0x）", "swing", {**base_v1, "stop_atr": 1.5, "max_hold": 10, "max_dist_ema20_pct": 2.5, "min_vol_ratio": 1.0}),
        ("变体B（短波段 3–10D：止损2.0×ATR + 放宽贴近EMA20至2.5%）", "swing", {**base_v1, "stop_atr": 2.0, "max_hold": 10, "max_dist_ema20_pct": 2.5, "min_vol_ratio": 1.0}),
        ("变体C（日内 T+0：放宽贴近EMA20至2.5% + 量比≥1.0x）", "intraday", {**base_v1, "stop_atr": 0.5, "max_dist_ema20_pct": 2.5, "min_vol_ratio": 1.0}),
    ]

    report_rows = []
    for name, mode, cfg in experiments:
        is_s, oos_s, all_tr = run_ndx_backtest(bars_by_sym, ind_by_sym, dates, cfg, mode=mode)
        print(f"=== {name} ===")
        print(f"  [样本内 70%] 笔数={is_s['trades']:3d} | 胜率={is_s['win_rate']:5.1f}% | 总R={is_s['total_r']:+7.2f}R | 均R={is_s['avg_r']:+.3f}R | PF={is_s['profit_factor']:.2f} | 最大回撤={is_s['max_dd_r']:.2f}R")
        print(f"  [样本外 30%] 笔数={oos_s['trades']:3d} | 胜率={oos_s['win_rate']:5.1f}% | 总R={oos_s['total_r']:+7.2f}R | 均R={oos_s['avg_r']:+.3f}R | PF={oos_s['profit_factor']:.2f} | 最大回撤={oos_s['max_dd_r']:.2f}R")
        # 统计最常入选的前 8 只标的
        by_sym = defaultdict(lambda: [0, 0.0])
        for tr in all_tr:
            by_sym[tr["ticker"]][0] += 1
            by_sym[tr["ticker"]][1] += tr["r"]
        top_syms = sorted(by_sym.items(), key=lambda kv: kv[1][1], reverse=True)[:5]
        report_rows.append(
            {
                "name": name,
                "mode": mode,
                "cfg": cfg,
                "is": is_s,
                "oos": oos_s,
                "top_contributors": [{"ticker": k, "trades": v[0], "total_r": round(v[1], 2)} for k, v in top_syms],
            }
        )

    out = {
        "generated_at": dt.datetime.now().isoformat(timespec="seconds"),
        "universe_loaded": len(loaded),
        "qqq_bars": len(bars_by_sym.get("QQQ", [])),
        "date_range": {"start": dates[0], "end": dates[-1], "split_oos_start": dates[split_idx], "total_days": len(dates)},
        "results": report_rows,
    }
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    out_path = DATA_DIR / "ndx100_backtest_report.json"
    out_path.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[DONE] 完整纳指 100 历史验证报告已保存至 {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
