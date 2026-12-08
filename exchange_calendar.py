"""Regular NYSE holidays for standalone runs without the application's exchange calendar."""

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
CLOSE_DELAY = 20 * 60


def observed(day):
    return day + timedelta(days={5: -1, 6: 1}.get(day.weekday(), 0))


def weekday_in_month(year, month, weekday, occurrence):
    first = date(year, month, 1)
    return first + timedelta(
        days=(weekday - first.weekday()) % 7 + 7 * (occurrence - 1)
    )


def good_friday(year):
    # Gregorian Easter computus (Meeus/Jones/Butcher).
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    offset = (32 + 2 * e + 2 * i - h - k) % 7
    correction = (a + 11 * h + 22 * offset) // 451
    month, zero_day = divmod(h + offset - 7 * correction + 114, 31)
    return date(year, month, zero_day + 1) - timedelta(days=2)


def is_regular_day(current):
    year = current.year
    may_end = date(year, 5, 31)
    new_year = date(year, 1, 1)
    holidays = {
        new_year + timedelta(days=new_year.weekday() == 6),
        weekday_in_month(year, 1, 0, 3),
        weekday_in_month(year, 2, 0, 3),
        good_friday(year),
        may_end - timedelta(days=may_end.weekday()),
        observed(date(year, 7, 4)),
        weekday_in_month(year, 9, 0, 1),
        weekday_in_month(year, 11, 3, 4),
        observed(date(year, 12, 25)),
        date(2025, 1, 9),
        date(2018, 12, 5),
        date(2012, 10, 29),
        date(2012, 10, 30),
    }
    if year >= 2022:
        holidays.add(observed(date(year, 6, 19)))
    return current.weekday() < 5 and current not in holidays


def next_regular_day(day):
    current = day + timedelta(days=1)
    while not is_regular_day(current):
        current += timedelta(days=1)
    return current


def regular_bounds(day):
    if not is_regular_day(day):
        return 0, 0
    thanksgiving = weekday_in_month(day.year, 11, 3, 4)
    early = day == thanksgiving + timedelta(days=1) or (day.month, day.day) in ((7, 3), (12, 24))
    opening = datetime.combine(day, time(9, 30), NY)
    closing = datetime.combine(day, time(13 if early else 16), NY)
    return int(opening.timestamp()), int(closing.timestamp())



def previous_day(day):
    day -= timedelta(days=1)
    while not is_regular_day(day):
        day -= timedelta(days=1)
    return day


def last_close(now):
    day = now.astimezone(NY).date()
    _, close = regular_bounds(day)
    if not close or now.timestamp() < close + CLOSE_DELAY:
        return previous_day(day)
    return day
