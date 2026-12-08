"""Replay a calendar-year snapshot in isolated in-memory accounts."""
import datetime as dt
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

import a3_2x
import core_satellite
import donchian_turtle
import double7_account as funds
import monthly_momentum
from exchange_calendar import last_close, next_regular_day, previous_day, regular_bounds
from double7 import sessions_between
from ndx100_backtest import fetch_batch_daily_1y
from ndx100_scanner import scan_ndx100

INITIAL_CENTS = 1_000_000
# Cash consideration on the first session without a listed opening price.
CASH_MERGERS = {
    '2026-08-05': {'EA': 210.00},  # Nasdaq corporate actions alert 2026-545.
    '2026-10-06': {'WBD': 31.01666668},  # SEC closing filing 0001104659-26-113913.
}


def corporate_events(symbol):
    events = {}
    for day, numerator, denominator in funds.fetch_splits(symbol):
        events.setdefault(day, {})['split'] = numerator / denominator
    for day, amount in funds.fetch_dividends(symbol):
        events.setdefault(day, {})['dividend'] = amount
    return events


def portfolio_runs(market, days):
    with ThreadPoolExecutor(max_workers=8) as pool:
        events = {}
        strategies = {
            'donchian': (donchian_turtle, 'donchian_pure'),
            'monthly': (monthly_momentum, 'monthly_ew'),
        }
        books = {key: core_satellite.account(INITIAL_CENTS) for key in strategies}
        results = {key: {'nav': [], 'fills': []} for key in strategies}
        plans = {}
        first = market['signal_start']
        for day in days:
            plans[day] = {}
            for key, (engine, _) in strategies.items():
                plan = engine.terms(market['signals'][first], day, engine.DEFAULT_CONFIG)
                plans[day][key] = plan
                needed = engine.required_prices(books[key], plan) - CASH_MERGERS.get(day, {}).keys()
                for symbol in sorted(needed - events.keys()):
                    events[symbol] = pool.submit(corporate_events, symbol)
            first = day
        for day in days:
            bars = market['bars'][day]
            opens = {symbol: bar['open'] for symbol, bar in bars.items()}
            mergers = CASH_MERGERS.get(day, {})
            inputs = {}
            for key, (engine, _) in strategies.items():
                book = books[key]
                plan = plans[day][key]
                needed = engine.required_prices(book, plan) - mergers.keys()
                missing = needed - bars.keys()
                if missing:
                    raise ValueError(f'{day} 缺少行情 {sorted(missing)}')
                inputs[key] = plan, needed
            for key, (engine, model) in strategies.items():
                book = books[key]
                plan, needed = inputs[key]
                actions = {symbol: events[symbol].result().get(day, {}) for symbol in needed}
                fills = engine.process_open(book, plan, model, opens, actions, mergers=mergers)
                fills += engine.process_close(book, plan, bars)
                results[key]['fills'].extend(fills)
                results[key]['nav'].append(core_satellite.equity(book))
        return results


def a3_run(market, days):
    series = {s: {b['date']: b for b in bars} for s, bars in market['a3'].items()}
    raw = {s: {b['date']: b for b in bars} for s, bars in market.get('a3_execution', {}).items()}
    first = dt.date.fromisoformat(market['signal_start'])
    last = dt.date.fromisoformat(days[-1])
    warmup = first
    for _ in range(199):
        warmup = a3_2x.d7.previous_day(warmup)
    sessions = list(sessions_between(warmup, last))
    execution_symbols = sorted(set(a3_2x.EXEC_TARGETS) | {'VOO'})
    with sqlite3.connect(':memory:') as db:
        a3_2x.initialize(db)
        funds.sync_splits(db, market['quoted_on'], funds.fetch_splits, set(execution_symbols))
        dividends = {s: dict(funds.fetch_dividends(s)) for s in execution_symbols}
        held, target = 'CASH', 'VOO'
        fills, nav = [], []

        def execution_price(symbol, day, field):
            if raw:
                return Decimal(str(raw[symbol][day][field]))
            return funds.day_price(db, symbol, series[symbol][day][field], day, market['quoted_on'])

        for index, day in enumerate(days, 200):
            prior = sessions[index - 1]
            opening, closing = regular_bounds(dt.date.fromisoformat(day))
            assert sessions[index] == day
            for symbol, events in dividends.items():
                if day in events:
                    shares = funds.held_before(db, symbol, day)
                    gross = funds.cents(shares * Decimal(str(events[day])))
                    if gross > 0:
                        db.execute(
                            """INSERT INTO double7_dividends
                            (symbol,paid_on,reference,gross,withheld,posted_at,source,per_share)
                            VALUES(?,?,'auto',?,0,?,'auto',?)""",
                            (symbol, day, gross, opening, events[day]),
                        )
            if held != target:
                sold = execution_price(held, day, 'open') if held != 'CASH' else None
                bought = execution_price(target, day, 'open')
                held = funds.order(db, prior, 'fill', day, target, sold, bought)
                order = db.execute(
                    """SELECT sell,buy,sell_qty,buy_qty,sell_price,buy_price,sell_fee,buy_fee
                    FROM double7_orders WHERE day=? AND phase='fill'""", (day,),
                ).fetchone()
                for i, side in enumerate(('sell', 'buy')):
                    if order[2+i]:
                        fills.append(dict(day=day, ticker=order[i], side=side, qty=order[2+i],
                                          price=order[4+i], fee=order[6+i]))
            state = funds.balance(db, closing)
            mark = execution_price(held, day, 'close')
            shares = Decimal(state['qty']) * funds.factor(db, held, state['day'], day)
            nav.append(state['cash'] + funds.cents(shares * mark))
            lookback = sessions[index - 199:index + 1]
            target, _, _ = a3_2x.decision_a3_2x(
                held, {s: [series[s][d]['close'] for d in lookback] for s in a3_2x.SIGNAL_TARGETS}
            )
        return {'nav': nav, 'fills': fills}


def benchmark_runs(bars, days):
    results = {}
    for symbol in ('QQQ', 'VOO'):
        events = corporate_events(symbol)
        opening = Decimal(str(bars[days[0]][symbol]['open']))
        initial_shares = Decimal(INITIAL_CENTS) / (100 * opening)
        shares = initial_shares
        cash = 0
        nav = []
        for index, day in enumerate(days):
            action = events.get(day, {})
            if index:
                shares *= Decimal(str(action.get('split', 1)))
                cash += funds.cents(shares * Decimal(str(action.get('dividend', 0))))
            close = Decimal(str(bars[day][symbol]['close']))
            nav.append(cash + funds.cents(shares * close))
        results[symbol] = {
            'nav': nav,
            'fills': [dict(day=days[0], ticker=symbol, side='buy',
                           qty=float(initial_shares), price=float(opening), fee=0)],
        }
    return results


def replay(market):
    first_trade = next_regular_day(dt.date.fromisoformat(market['signal_start']))
    days = list(sessions_between(first_trade, dt.date.fromisoformat(market['confirmed'])))
    with ThreadPoolExecutor(max_workers=2) as pool:
        a3 = pool.submit(a3_run, market, days)
        portfolios = portfolio_runs(market, days)
        return {'days': days, 'strategies': {**portfolios, 'a3': a3.result()},
                'benchmarks': benchmark_runs(market['bars'], days)}


def fetch_market(year, *, continuous=False):
    env = dict(os.environ)
    end = last_close(dt.datetime.now(a3_2x.NY))
    if not continuous:
        end = min(end, previous_day(dt.date(year + 1, 1, 1)))
    start = previous_day(dt.date(year, 1, 1))
    market = scan_ndx100(env, portfolio=True, since=start.isoformat(), through=end)['_portfolio_market']
    market['signal_start'] = start.isoformat()
    if 'error' in market:
        raise RuntimeError(market['error'])
    symbols = sorted(set(a3_2x.SIGNAL_TARGETS) | set(a3_2x.EXEC_TARGETS) | {'VOO'})
    market['a3'] = fetch_batch_daily_1y(symbols, env, days_back=(end - start).days + 330, through=end)
    market['a3_execution'] = fetch_batch_daily_1y(
        sorted(set(a3_2x.EXEC_TARGETS) | {'VOO'}), env, days_back=(end - start).days + 2,
        through=end, adjustment='raw',
    )
    market['quoted_on'] = dt.datetime.now(a3_2x.NY).date().isoformat()
    return market


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('market', nargs='?', type=Path, help='optional cached market snapshot')
    parser.add_argument('--year', type=int, default=2026)
    parser.add_argument('--continuous', action='store_true', help='replay through the latest confirmed close')
    parser.add_argument('--template', type=Path, help='embed results in the standalone HTML template')
    args = parser.parse_args()
    market = json.loads(args.market.read_text()) if args.market else fetch_market(args.year, continuous=args.continuous)
    market.setdefault('signal_start', previous_day(dt.date(args.year, 1, 1)).isoformat())
    market.setdefault('quoted_on', dt.datetime.now(a3_2x.NY).date().isoformat())
    payload = json.dumps(replay(market), ensure_ascii=False)
    if args.template:
        payload = args.template.read_text().replace('__SIMULATION_DATA__', payload.replace('<', '\\u003c'))
    print(payload)
