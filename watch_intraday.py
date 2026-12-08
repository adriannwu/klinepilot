#!/usr/bin/env python3
"""
美股盘中分钟级实时盯盘与 macOS 弹窗提醒脚本（零第三方依赖）
- 多源自动切换：Alpaca Snapshot (IEX/SIP) -> Finnhub Quote -> Yahoo 1m 兜底
- 若配置 FINNHUB_API_KEY，弹窗自动附带该标的最近 24 小时最新异动新闻
- 读取 data/daily_trade_plan.csv 中最新交易日的 A/B 级作战计划
- 触及 entry_zone、stop_loss、target_1、target_2 时立刻弹出 macOS 系统通知并去重记录日志
"""

import argparse
import csv
import datetime as dt
import subprocess
import sys
import time
from typing import Dict, List, Optional, Tuple

from container_scheduler import init_ops_tables, send_signal_digest
from data_providers import fetch_latest_headline, fetch_live_price, load_env
from exchange_calendar import NY, regular_bounds

from app_paths import BASE_DIR, DATA_DIR
PLAN_CSV = DATA_DIR / "daily_trade_plan.csv"
ALERT_LOG = DATA_DIR / "intraday_alerts.log"


def send_macos_notification(title: str, message: str, sound: str = "Glass") -> None:
    safe_title = title.replace('"', "'")
    safe_msg = message.replace('"', "'")
    script = f'display notification "{safe_msg}" with title "{safe_title}" sound name "{sound}"'
    try:
        subprocess.run(["osascript", "-e", script], check=False, timeout=5)
    except Exception:
        pass


def log_alert(line: str) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    record = f"[{ts}] {line}"
    print(record, flush=True)
    with open(ALERT_LOG, "a", encoding="utf-8") as f:
        f.write(record + "\n")


def parse_entry_zone(zone_str: str) -> Optional[Tuple[float, float]]:
    if not zone_str or "-" not in zone_str:
        return None
    parts = zone_str.split("-", 1)
    try:
        lo, hi = float(parts[0].strip()), float(parts[1].strip())
        return (min(lo, hi), max(lo, hi))
    except ValueError:
        return None


def load_latest_plans(grades: Tuple[str, ...] = ("A", "B")) -> List[Dict]:
    if not PLAN_CSV.exists():
        raise FileNotFoundError(f"未找到计划文件：{PLAN_CSV}，请先运行 ./run_daily.sh")
    with open(PLAN_CSV, "r", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        return []
    latest_date = max(r["plan_date"] for r in rows if r.get("plan_date"))
    return [
        r for r in rows
        if r.get("plan_date") == latest_date and r.get("grade") in grades
    ]


def evaluate_signal(
    plan: Dict,
    price: float,
    account_usd: float,
    risk_pct: float,
    pos_scale: float,
) -> List[Tuple[str, str]]:
    ticker = plan["ticker"]
    bias = plan.get("bias", "多")
    zone = parse_entry_zone(plan.get("entry_zone", ""))
    stop_loss = float(plan["stop_loss"])
    t1 = float(plan["target_1"])
    t2 = float(plan["target_2"])
    grade = plan.get("grade", "B")
    setup = plan.get("setup_type", "")

    max_risk_usd = account_usd * risk_pct * pos_scale
    entry_ref = sum(zone) / 2.0 if zone else price
    risk_per_share = max(abs(entry_ref - stop_loss), 0.01)
    est_shares = int(max_risk_usd / risk_per_share)

    events: List[Tuple[str, str]] = []
    if zone and zone[0] <= price <= zone[1]:
        events.append((
            f"{ticker}:ENTRY",
            f"[{grade}级触发入场] {ticker} 现价 ${price:.2f} 进入 {plan['entry_zone']} ({setup}) | 建议约 {est_shares} 股 | 硬止损 ${stop_loss:.2f} | T1 ${t1:.2f}",
        ))

    if bias == "多":
        if price <= stop_loss:
            events.append((
                f"{ticker}:STOP",
                f"[止损预警] {ticker} 现价 ${price:.2f} 跌破硬止损 ${stop_loss:.2f}，按纪律止损/放弃做多",
            ))
        elif price >= t2:
            events.append((
                f"{ticker}:T2",
                f"[命中T2] {ticker} 现价 ${price:.2f} 到达第二目标 ${t2:.2f}，建议落袋/移动止盈",
            ))
        elif price >= t1:
            events.append((
                f"{ticker}:T1",
                f"[命中T1] {ticker} 现价 ${price:.2f} 到达第一目标 ${t1:.2f}，建议减仓50%并移止损至保本",
            ))
    elif bias == "空":
        if price >= stop_loss:
            events.append((
                f"{ticker}:STOP",
                f"[空单止损预警] {ticker} 现价 ${price:.2f} 突破止损 ${stop_loss:.2f}",
            ))
        elif price <= t2:
            events.append((
                f"{ticker}:T2",
                f"[空单命中T2] {ticker} 现价 ${price:.2f} 到达第二目标 ${t2:.2f}",
            ))
        elif price <= t1:
            events.append((
                f"{ticker}:T1",
                f"[空单命中T1] {ticker} 现价 ${price:.2f} 到达第一目标 ${t1:.2f}",
            ))

    return events


def main() -> int:
    parser = argparse.ArgumentParser(description="美股盘中分钟级实时盯盘与弹窗提醒")
    parser.add_argument("--interval", type=int, default=60, help="轮询间隔秒数（默认60秒）")
    parser.add_argument("--once", action="store_true", help="仅检查一轮即退出")
    parser.add_argument("--dry-run", action="store_true", help="离线演练模式，验证读取计划与告警逻辑")
    parser.add_argument("--account", type=float, default=100000.0, help="账户总资金USD（默认100000）")
    parser.add_argument("--risk-pct", type=float, default=0.01, help="单笔基础风险比例（默认0.01）")
    parser.add_argument("--scale", type=float, default=0.5, help="当前宏观仓位系数（默认0.5）")
    args = parser.parse_args()

    env = load_env()
    has_alpaca = bool(env.get("APCA_API_KEY_ID") and env.get("APCA_API_SECRET_KEY"))
    has_finnhub = bool(env.get("FINNHUB_API_KEY"))
    source_desc = "Alpaca -> " if has_alpaca else ""
    source_desc += "Finnhub -> " if has_finnhub else ""
    source_desc += "Yahoo"

    plans = load_latest_plans(grades=("A", "B"))
    if not plans:
        print("最新计划中无 A/B 级标的。", file=sys.stderr)
        return 1

    plan_date = plans[0]["plan_date"]
    print(f"启动盘中盯盘 | 计划: {plan_date} | 源链路: {source_desc} | 标的 ({len(plans)}): {', '.join(p['ticker'] for p in plans)} | 间隔: {args.interval}s")

    if args.dry_run:
        sample = plans[0]
        zone = parse_entry_zone(sample["entry_zone"])
        test_price = sum(zone) / 2.0 if zone else float(sample["target_1"])
        events = evaluate_signal(sample, test_price, args.account, args.risk_pct, args.scale)
        for _, msg in events:
            log_alert(f"[DRY-RUN] {msg}")
        print("[OK] 离线演练通过（未弹系统通知）。")
        return 0

    init_ops_tables()
    sent_keys, push_keys = set(), set()
    event_names = {"ENTRY": "进入买区", "STOP": "止损", "T1": "达到目标 T1", "T2": "达到目标 T2"}
    while True:
        digest = []
        for plan in plans:
            sym = plan["ticker"]
            try:
                price, prev, src = fetch_live_price(sym, env)
                chg = (price - prev) / prev * 100.0 if prev else 0.0
                events = evaluate_signal(plan, price, args.account, args.risk_pct, args.scale)
                now = dt.datetime.now(NY)
                opening, closing = regular_bounds(now.date())
                current_session = plan["plan_date"] == now.date().isoformat() and opening <= now.timestamp() < closing
                for key, msg in events:
                    if current_session and key not in push_keys:
                        push_keys.add(key)
                        event = event_names[key.rsplit(":", 1)[-1]]
                        setup = plan.get("setup_type")
                        name = f"{sym}（{setup}）" if setup else sym
                        digest.append(f"{name} {event} · ${price:.2f}")
                    if key not in sent_keys:
                        sent_keys.add(key)
                        headline = fetch_latest_headline(sym, env)
                        suffix = f" | 新闻: {headline}" if headline else ""
                        full_msg = f"[{src}] {msg} (日内 {chg:+.2f}%){suffix}"
                        log_alert(full_msg)
                        send_macos_notification(f"美股盯盘信号: {sym}", full_msg)
            except Exception as exc:
                print(f"[WARN] {sym}: {exc}", file=sys.stderr)

        send_signal_digest("core12_intraday", "盘中触价", digest)
        if args.once:
            break
        time.sleep(max(args.interval, 15))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
