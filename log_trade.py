#!/usr/bin/env python3
"""
实盘成交录入与策略绩效统计脚本（写入本地 SQLite 与 execution_log.csv）
示例：
  python3 log_trade.py --ticker QQQ --side LONG --setup 开盘区间突破ORB \
      --entry 652.00 --exit 660.00 --qty 50 --stop 644.00 --followed Y
  python3 log_trade.py --stats
"""

import argparse
import datetime as dt
import sqlite3
import math
import uuid
from fetch_kline_signals import DATA_DIR, DB_PATH, export_csv_and_json, init_db


def print_stats(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    missing = cur.execute("SELECT count(*) FROM execution_log WHERE fees_usd IS NULL").fetchone()[0]
    print(f"待核对费用 {missing} 笔。以下统计按实付总费用计算净盈亏。")
    gross = cur.execute("SELECT count(*),sum(pnl_usd>0),sum(pnl_usd),avg(pnl_r) FROM execution_log").fetchone()
    if gross[0]:
        r = f"{gross[3]:.2f}R" if gross[3] is not None else "—"
        print(f"全部记录（毛值） · {gross[1]}/{gross[0]} 笔盈利 · 毛盈亏 ${gross[2]:.2f} · 平均 {r}")
    rows = cur.execute("""
        SELECT setup_type,count(*),sum(pnl_usd>fees_usd),round(sum(pnl_usd-fees_usd),2)
        FROM execution_log WHERE fees_usd IS NOT NULL GROUP BY setup_type ORDER BY 4 DESC
        """).fetchall()
    total = sum(row[1] for row in rows)
    if total:
        wins = sum(row[2] for row in rows)
        print(f"总体净胜率 {wins}/{total}（{wins/total:.1%}），总净盈亏 ${sum(row[3] for row in rows):.2f}")
    for setup, n, wins, pnl in rows:
        print(f"{setup} · {wins}/{n} 笔盈利（{wins/n:.1%}） · 净盈亏 ${pnl:.2f}")


def main() -> int:
    parser = argparse.ArgumentParser(description="录入美股日交易实盘记录并统计绩效")
    parser.add_argument("--stats", action="store_true", help="仅查看策略统计看板")
    parser.add_argument("--reconcile", metavar="TRADE_ID", help="按已有成交编号补录双边费用，配合 --fees")
    parser.add_argument("--date", default=dt.date.today().isoformat(), help="交易日期 YYYY-MM-DD")
    parser.add_argument("--ticker", help="标的代码，如 QQQ")
    parser.add_argument("--side", choices=["LONG", "SHORT"], default="LONG", help="方向 LONG/SHORT")
    parser.add_argument("--setup", default="关键位回踩", help="形态类型")
    parser.add_argument("--entry", type=float, help="入场价")
    parser.add_argument("--exit", type=float, help="出场价")
    parser.add_argument("--qty", type=float, help="股数")
    parser.add_argument("--fees", type=float, help="该笔买卖双边实际总费用（美元）；未核对费用的记录单列")
    parser.add_argument("--stop", type=float, help="计划硬止损价（用于计算R值）")
    parser.add_argument("--followed", choices=["Y", "N"], default="Y", help="是否遵守交易计划")
    parser.add_argument("--error-tag", default="", help="复盘错误标签，如 追高/扛单/早跑")
    parser.add_argument("--notes", default="", help="备注")
    args = parser.parse_args()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    if args.reconcile:
        if args.fees is None or not math.isfinite(args.fees) or args.fees < 0:
            parser.error("--reconcile 需要有效的 --fees")
        with conn:
            changed = conn.execute("UPDATE execution_log SET fees_usd=? WHERE trade_id=? AND (fees_usd IS NULL OR fees_usd=?)",
                                   (args.fees, args.reconcile, args.fees)).rowcount
            if not changed:
                parser.error("成交编号不存在或已登记其他费用")
        export_csv_and_json(conn)
        print_stats(conn)
        return 0
    if args.stats:
        print_stats(conn)
        return 0

    if not all([args.ticker, args.entry is not None, args.exit is not None, args.qty is not None]):
        parser.error("录入交易必须提供 --ticker, --entry, --exit, --qty")

    if not all(math.isfinite(v) and v > 0 for v in (args.entry, args.exit, args.qty)):
        parser.error("入场价、退出价、股数必须是正数")
    if args.fees is not None and (not math.isfinite(args.fees) or args.fees < 0):
        parser.error("总费用必须是非负数")
    sign = 1.0 if args.side == "LONG" else -1.0
    pnl_usd = round((args.exit - args.entry) * args.qty * sign, 2)
    pnl_r = None
    if args.stop is not None and abs(args.entry - args.stop) > 0:
        risk_per_share = abs(args.entry - args.stop)
        pnl_r = round(((args.exit - args.entry) * sign) / risk_per_share, 2)

    trade_id = f"{args.date.replace('-', '')}-{args.ticker.upper()}-{uuid.uuid4().hex[:12]}"
    conn.execute(
        """
        INSERT INTO execution_log
        (trade_id, date, ticker, side, setup_type, entry_price, exit_price, qty,
         stop_loss, pnl_usd, pnl_r, followed_plan, error_tag, notes, created_at, fees_usd)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            trade_id, args.date, args.ticker.upper(), args.side, args.setup,
            args.entry, args.exit, args.qty, args.stop, pnl_usd, pnl_r,
            args.followed, args.error_tag, args.notes, dt.datetime.now().isoformat(timespec="seconds"), args.fees,
        ),
    )
    conn.commit()
    export_csv_and_json(conn)
    print(f"[OK] 已记录 {trade_id}: {args.ticker.upper()} {args.side} 毛盈亏=${pnl_usd:+.2f} ({pnl_r if pnl_r is not None else '-'}R)")
    print_stats(conn)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
