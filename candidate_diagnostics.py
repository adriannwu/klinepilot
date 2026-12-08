"""Point-in-time look-through, observed opportunity sets and matched forward comparisons."""

import json
from collections import Counter
from datetime import date, datetime
from math import prod

import candidate_sources as sources
from exchange_calendar import previous_day, regular_bounds

SCHEMA = """
CREATE TABLE IF NOT EXISTS research_months(portfolio TEXT, month TEXT, through TEXT, summary TEXT, PRIMARY KEY(portfolio,month));
CREATE TABLE IF NOT EXISTS research_market(day TEXT PRIMARY KEY, bars TEXT, returns_json TEXT);
CREATE TABLE IF NOT EXISTS research_context(day TEXT PRIMARY KEY, observed TEXT NOT NULL, packet TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS research_observations(day TEXT, observed TEXT, packet TEXT NOT NULL, PRIMARY KEY(day,observed));
CREATE TABLE IF NOT EXISTS research_calls(day TEXT, arm TEXT, observed TEXT NOT NULL, decision TEXT NOT NULL,
    PRIMARY KEY(day,arm));
CREATE TABLE IF NOT EXISTS research_books(portfolio TEXT, day TEXT, arm TEXT, equity INTEGER NOT NULL,
    sleeve TEXT NOT NULL, fills TEXT NOT NULL, used INTEGER NOT NULL, PRIMARY KEY(portfolio,arm,day));
"""


def archive(conn, market):
    confirmed = market.get("confirmed", "")
    with conn:
        for day, bars in market.get("bars", {}).items():
            if day > confirmed or not bars:
                continue
            returns = market.get("research_returns", {}).get(day)
            # Freeze each first confirmed quote; a subsequent scan may supply missing tickers.
            existing = conn.execute(
                "SELECT bars,returns_json FROM research_market WHERE day=?", (day,)
            ).fetchone()
            if existing:
                old_bars, old_returns = json.loads(existing[0]), json.loads(existing[1] or "{}")
                if bars.keys() <= old_bars.keys() and (returns or {}).keys() <= old_returns.keys():
                    continue
                bars = {**bars, **old_bars}
                returns = {**(returns or {}), **old_returns}
            conn.execute("DELETE FROM research_months WHERE month=?", (day[:7],))
            conn.execute(
                "INSERT OR REPLACE INTO research_market VALUES(?,?,?)",
                (day, json.dumps(bars), json.dumps(returns) if returns else None),
            )


def company(ticker):
    return {"GOOG": "GOOGL", "BRK-A": "BRK-B"}.get(ticker, ticker)


def exposure(books, equity, context):
    companies, sectors = Counter(), Counter()
    unresolved = proxy = cash = bonds = 0
    for book in books.values():
        cash += 100 * book["cash"] / equity
        for s, pos in book["positions"].items():
            w = 100 * round(pos["qty"] * pos["mark"] * 100) / equity
            if s == "SHY":
                bonds += w
                continue
            if s in sources.PROXIES:
                w *= 2
                proxy += w
                s = sources.PROXIES[s]
            if s in sources.FUNDS:
                fund = context.get("funds", {}).get(s, {})
                for ticker, share in fund.get("members", {}).items():
                    companies[company(ticker)] += w * share
                for sector, share in fund.get("sectors", {}).items():
                    sectors[sector] += w * share
                sectors["待识别"] += w * max(0, 1 - sum(fund.get("sectors", {}).values()))
                unresolved += w * max(0, 1 - sum(fund.get("members", {}).values()))
            else:
                companies[company(s)] += w
                sector = context.get("sectors", {}).get(s) or "待识别"
                sectors[sector.replace("-", "_")] += w
    bench = context.get("funds", {}).get("VOO", {})
    ref = Counter()
    for ticker, share in bench.get("members", {}).items():
        ref[company(ticker)] += share * 100

    def rows(values, reference):
        return [
            {"name": s, "weight": w, "active": w - reference[s] if s in reference else None}
            for s, w in values.most_common()
            if w > 1e-8
        ]

    return {
        "companies": rows(companies, ref)[:10],
        "sectors": rows(sectors, {s: v * 100 for s, v in bench.get("sectors", {}).items()}),
        "cash": cash,
        "bonds": bonds,
        "unresolved": unresolved,
        "proxy": proxy,
    }


def risk(curve):
    start = peak = curve[0]
    age = longest = drawdown = 0
    for value in curve[1:]:
        if value >= peak:
            longest = max(longest, age)
            peak, age = value, 0
        else:
            age += 1
            drawdown = min(drawdown, 100 * (value / peak - 1))
    return {
        "net": 100 * (curve[-1] / start - 1),
        "drawdown": drawdown,
        "recovery": longest,
        "underwater": age,
    }


def comparisons(conn, key, through):
    base = dict(
        conn.execute(
            "SELECT day,equity FROM candidate_days WHERE portfolio=? AND day<=? ORDER BY day", (key, through)
        )
    )
    tracks = {}
    for arm, day, equity, used in conn.execute(
        """SELECT arm,day,equity,used FROM research_books
               WHERE portfolio=? AND day<=? ORDER BY day""",
        (key, through),
    ):
        tracks.setdefault(arm, {})[day] = (equity, used)
    result = []
    bench = tracks.get("voo", {})
    for arm, path in tracks.items():
        if arm == "voo":
            continue
        first = next((d for d, (_, used) in path.items() if used), None)
        if not first:
            continue
        days = [d for d in base if first <= d <= min(max(path), max(bench, default=""))]
        for window in (0, 63, 126, 252, 756, 1260):
            if not days or window > len(days):
                continue
            sample = days[-window:] if window else days
            anchor = previous_day(date.fromisoformat(sample[0])).isoformat()
            if anchor not in base or any(d not in path or d not in bench for d in sample):
                continue
            curves = [
                [base[d] for d in [anchor, *sample]],
                [path.get(anchor, (base[anchor],))[0], *(path[d][0] for d in sample)],
                [bench.get(anchor, (base[anchor],))[0], *(bench[d][0] for d in sample)],
            ]
            original, shadow, voo = map(risk, curves)
            result.append(
                {
                    "arm": arm,
                    "window": window,
                    "start": sample[0],
                    "end": sample[-1],
                    "days": len(sample),
                    "calls": sum(path[d][1] > 0 for d in sample),
                    "changed": sum(path[d][1] == 2 for d in sample),
                    "base": original,
                    "shadow": shadow,
                    "voo": voo,
                    "excess": shadow["net"] - voo["net"],
                }
            )
    return result


def attribution(conn, key, label):
    rows = conn.execute(
        """SELECT d.day,d.equity,d.books,d.fills,m.returns_json,p.inputs,p.created,p.phase
        FROM candidate_days d LEFT JOIN research_market m USING(day)
        LEFT JOIN candidate_plans p ON p.portfolio=d.portfolio AND p.due=d.day
        WHERE d.portfolio=? AND substr(d.day,1,7)=? AND d.day>(SELECT min(seed.day) FROM candidate_days seed WHERE seed.portfolio=d.portfolio) ORDER BY d.day""",
        (key, label),
    ).fetchall()
    if not rows:
        return {}
    first, last = rows[0]["day"], rows[-1]["day"]
    anchor = previous_day(date.fromisoformat(first)).isoformat()
    prior = conn.execute(
        "SELECT equity,books FROM candidate_days WHERE portfolio=? AND day=?", (key, anchor)
    ).fetchone()
    if not prior:
        return {}
    previous = json.loads(prior["books"])
    held_at_start = {s for b in previous.values() for s in b["positions"]}
    returns, first_buy = {}, {}
    fees = covered = turnover = 0
    pools = []
    sample_days = []
    for row in rows:
        fills = json.loads(row["fills"])
        turnover += sum(f["amount_cents"] for f in fills)
        fees += sum(f["fee"] for f in fills)
        daily = json.loads(row["returns_json"] or "{}")
        opening, _ = regular_bounds(date.fromisoformat(row["day"]))
        on_time = (
            row["created"]
            and row["phase"] != "rebuilt"
            and datetime.fromisoformat(row["created"]).timestamp() < opening
        )
        universe = set(json.loads(row["inputs"])["signal"].get("universe", [])) if on_time else set()
        if not universe or "VOO" not in daily:
            sample_days.clear()
            pools.clear()
            returns.clear()
            first_buy.clear()
            held_at_start = {s for b in json.loads(row["books"]).values() for s in b["positions"]}
            continue
        pools.append(universe)
        sample_days.append(row["day"])
        for f in fills:
            if f["side"] == "buy":
                first_buy.setdefault(f["ticker"], row["day"])
        covered += 1
        for s, v in daily.items():
            returns.setdefault(s, []).append((row["day"], v))

    # A ticker must have an unbroken series and stable membership throughout the period.
    leaders = {"outside": [], "inside": []}
    voo_prices = returns.get("VOO", [])
    voo_gain = (
        100 * (prod(1 + v for _, v in voo_prices) - 1)
        if sample_days and len(voo_prices) == len(sample_days)
        else None
    )
    if all(pools) and voo_gain is not None:
        for s, series in returns.items():
            if len(series) != len(sample_days) or s == "VOO":
                continue
            memberships = {s in pool for pool in pools}
            if len(memberships) != 1:
                continue
            inside = memberships.pop()
            if inside and (s in held_at_start or first_buy.get(s) == sample_days[0]):
                continue
            buy = first_buy.get(s)
            gain = 100 * (prod(1 + v for _, v in series) - 1)
            if gain <= voo_gain:
                continue
            missed = 100 * (prod(1 + v for day, v in series if not buy or day < buy) - 1)
            leaders["inside" if inside else "outside"].append(
                {"ticker": s, "gain": gain, "before_buy": missed, "buy": buy}
            )
    for k in leaders:
        leaders[k] = sorted(
            (x for x in leaders[k] if x["gain"] > 0 and x["before_buy"] > 0), key=lambda x: -x["before_buy"]
        )[:3]

    def change(arm):
        points = dict(
            conn.execute(
                """SELECT day,equity FROM research_books WHERE portfolio=? AND arm=?
                                  AND day IN (?,?)""",
                (key, arm, anchor, last),
            )
        )
        if last not in points:
            return None
        start = points.get(anchor)
        if (
            start is None
            and anchor
            == conn.execute("SELECT min(day) FROM candidate_days WHERE portfolio=?", (key,)).fetchone()[0]
        ):
            start = prior["equity"]
        return 100 * (points[last] / start - 1) if start else None

    net = 100 * (rows[-1]["equity"] / prior["equity"] - 1)
    voo, single = change("voo"), change("single")
    return dict(
        first=first,
        last=last,
        days=len(rows),
        covered=covered,
        opportunity_since=sample_days[0] if sample_days else None,
        universe_known=len(sample_days) == len(rows),
        net=net,
        voo=voo,
        excess=None if voo is None else net - voo,
        fees=fees,
        turnover_pct=100 * turnover / prior["equity"],
        fee_pct=100 * fees / prior["equity"],
        leverage_gap=None if single is None else net - single,
        **leaders,
    )


def report(conn, key, day, books, equity, cutoff=None):
    row = conn.execute("SELECT * FROM research_context WHERE day=?", (day,)).fetchone()
    if cutoff and row and datetime.fromisoformat(row["observed"]).timestamp() >= cutoff:
        row = conn.execute(
            """SELECT * FROM research_observations WHERE day=? AND CAST(strftime('%s',observed) AS INTEGER)<?
                              ORDER BY observed DESC LIMIT 1""",
            (day, cutoff),
        ).fetchone()
    context = json.loads(row["packet"]) if row else {}
    calls = {
        r["arm"]: json.loads(r["decision"])
        for r in conn.execute(
            "SELECT arm,decision FROM research_calls WHERE day=? AND (? IS NULL OR CAST(strftime('%s',observed) AS INTEGER)<?)",
            (day, cutoff, cutoff),
        )
    }
    return {
        "day": day,
        "observed": row["observed"] if row else None,
        "exposure": exposure(books, equity, context),
        "fund_sources": {
            s: {"source": f["source"], "as_of": f.get("as_of"), "count": len(f["members"])}
            for s, f in context.get("funds", {}).items()
        },
        "rates": context.get("rates", {}),
        "issuers": context.get("issuers", {}),
        "errors": context.get("errors", {}),
        "calls": calls,
        "settled": dict(
            conn.execute(
                "SELECT arm,max(day) FROM research_books WHERE portfolio=? AND day<=? GROUP BY arm",
                (key, day),
            )
        ),
        "trials": comparisons(conn, key, day),
    }


def save_months(conn, key):
    for month, through in conn.execute(
        """SELECT substr(day,1,7),max(day) FROM candidate_days
            WHERE portfolio=? AND day>(SELECT min(day) FROM candidate_days WHERE portfolio=?)
            GROUP BY substr(day,1,7)""",
        (key, key),
    ):
        if conn.execute(
            "SELECT 1 FROM research_months WHERE portfolio=? AND month=? AND through=?", (key, month, through)
        ).fetchone():
            continue
        value = attribution(conn, key, month)
        with conn:
            conn.execute(
                "INSERT OR REPLACE INTO research_months VALUES(?,?,?,?)",
                (key, month, through, json.dumps(value)),
            )
