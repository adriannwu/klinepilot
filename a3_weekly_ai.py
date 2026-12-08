"""Evidence-bound A3 week-end commentary, isolated from the trading job."""
import datetime as dt
import json
import re
import threading

import ai_connections as ai
from exchange_calendar import NY, next_regular_day

LOCK = threading.Lock()


def public(conn, directory):
    pref = conn.execute("SELECT provider,auto FROM ai_weekly_settings WHERE id=1").fetchone()
    profiles = [ai.settings(conn, directory, p, profile=i) for i,p in
                conn.execute("SELECT id,provider FROM ai_model_profiles ORDER BY id")]
    return dict(profiles=profiles, profile_id=ai.active_id(conn), connections=[ai.settings(conn, directory, p) for p in ai.PROVIDERS],
                provider=pref[0], automatic=bool(pref[1]),
                candidate_auto=bool(conn.execute("SELECT since FROM ai_candidate_auto WHERE id=1").fetchone()[0]),
                trade_auto=bool(conn.execute("SELECT since FROM ai_trade_auto WHERE id=1").fetchone()[0]))


def preference(conn, directory, data):
    provider = ai.provider_id(data.get("provider"))
    automatic = data.get("automatic")
    if type(automatic) is not bool:
        raise ValueError("请选择自动周报设置")
    trade_auto = data.get("trade_auto")
    if "trade_auto" in data and type(trade_auto) is not bool:
        raise ValueError("请选择逐笔复盘设置")
    candidate_auto = data.get("candidate_auto")
    if "candidate_auto" in data and type(candidate_auto) is not bool:
        raise ValueError("请选择组合自动复盘设置")
    identifier = ai.profile_id(data)
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        config = ai.settings(conn, directory, provider, profile=identifier)
        if (identifier is not None or automatic or trade_auto or candidate_auto) and not config["configured"]:
            raise ValueError("请先配置选中的供应商")
        conn.execute("UPDATE ai_active_model SET profile_id=? WHERE id=1", (identifier,))
        if candidate_auto is not None:
            conn.execute("UPDATE ai_candidate_auto SET since=CASE WHEN ? THEN coalesce(since,?) ELSE NULL END WHERE id=1",
                         (candidate_auto, dt.datetime.now(NY).date().isoformat()))
        if trade_auto is not None:
            conn.execute("UPDATE ai_trade_auto SET since=CASE WHEN ? THEN coalesce(since,?) ELSE NULL END WHERE id=1",
                         (trade_auto,dt.datetime.now(NY).date().isoformat()))
        conn.execute("UPDATE ai_weekly_settings SET provider=?,auto=? WHERE id=1", (provider, automatic))


def latest_week(conn):
    for (day,) in conn.execute("SELECT day FROM a3_review_daily ORDER BY day DESC LIMIT 10"):
        date = dt.date.fromisoformat(day)
        if date.isocalendar()[:2] != next_regular_day(date).isocalendar()[:2]:
            return day
    return None


def packet(conn, cutoff):
    day = dt.date.fromisoformat(cutoff)
    start = (day - dt.timedelta(days=day.weekday())).isoformat()
    baseline = conn.execute("SELECT result FROM a3_review_daily WHERE day<? ORDER BY day DESC LIMIT 1", (start,)).fetchone()
    prior = json.loads(baseline[0]) if baseline else {}
    evidence = {}
    for date, raw in conn.execute("SELECT day,result FROM a3_review_daily WHERE day BETWEEN ? AND ? ORDER BY day", (start, cutoff)):
        accounts = json.loads(raw)
        evidence["D:"+date] = {
            name: dict(close_equity_usd=a["equity"]/100, held=a["held"],
                       week_pnl_usd=(a["equity"]-prior.get(name, {"equity": 1000000})["equity"])/100)
            for name,a in accounts.items()
        }
    for date, raw in conn.execute("SELECT day,result FROM a3_review_entries WHERE day<=? ORDER BY day", (cutoff,)):
        item = json.loads(raw)
        if not any(start <= (item.get(k) or "") <= cutoff for k in ("day", "entry", "exit")):
            continue
        record = dict(selected=item["selected"], candidates=item["candidates"])
        if item["entry"] and item["entry"] <= cutoff:
            record.update(entry=item["entry"], gap=item.get("gap"))
        if item["exit"] and item["exit"] <= cutoff:
            record.update(exit=item["exit"], returns_pct=item["returns"])
        evidence["E:"+date] = record
    return evidence


REPORT_STYLE = (
    "用三个 Markdown 二级标题，顺序为「结论」「关键证据」「下一步观察」。"
    "结论用一两句话，每个其余部分最多三个短条目，用 **粗体** 标出核心数字或判断。"
    "全文约 350 个汉字以内，金额统一用美元（如 $1,234.56），保留样本数和证据引用，避免表格及重复结论。"
)


def cited_completion(config, prompt, evidence):
    report = ai.complete(config, prompt)
    refs = re.findall(r"【([^【】]+)】", report)
    if not refs or not set(refs).issubset(evidence):
        raise ValueError("模型未提供有效的本地证据引用，请重试或更换模型")
    return report


def generate(conn, directory, automatic=False):
    if not LOCK.acquire(blocking=False):
        if automatic:
            return
        raise ValueError("周复盘正在生成")
    try:
        provider, enabled = conn.execute("SELECT provider,auto FROM ai_weekly_settings WHERE id=1").fetchone()
        if automatic and not enabled:
            return
        cutoff = latest_week(conn)
        if not cutoff:
            if automatic:
                return
            raise ValueError("等待本周最后一个交易日收盘复盘完成")
        if conn.execute("SELECT 1 FROM ai_weekly_reports WHERE cutoff=?", (cutoff,)).fetchone():
            return cutoff
        config = ai.selected_settings(conn, directory, provider)
        evidence = packet(conn, cutoff)
        prompt = ("用简体中文为 A3 模拟账户写周复盘。数据截止 "+cutoff+
                  "。D 为每日收盘，week_pnl_usd 是相对周初的累计盈亏，不要把各日累计值相加。"
                  "E 为机会记录，returns_pct 为同区间百分比。总结收益来源、相对 VOO 与防守账户差异、"
                  "选股表现和下周可验证的问题。数据有限时说明样本数与缺口。只使用下列数据，"
                  "用【D:日期】或【E:日期】标记依据，每段判断至少引用一条实际记录。\n"+
                  REPORT_STYLE + "\n" + json.dumps(evidence, ensure_ascii=False))
        report = cited_completion(config, prompt, evidence)
        with conn:
            conn.execute("INSERT INTO ai_weekly_reports VALUES(?,?,?,?,?,?)",
                         (cutoff, provider, config["model"], dt.datetime.now(NY).isoformat(),
                          report, json.dumps(evidence, ensure_ascii=False)))
        return cutoff
    finally:
        LOCK.release()


def reports(conn):
    return [dict(row) for row in conn.execute(
        "SELECT cutoff,provider,model,created,report,evidence FROM ai_weekly_reports ORDER BY cutoff DESC")]
