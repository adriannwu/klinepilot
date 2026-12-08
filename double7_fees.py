"""USD fees for the simulated NYSE Arca opening auction. Sources and assumptions in README."""
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP

COMMISSION = 100  # cents per executed side
FIRST_OFFICIAL_DAY = "2026-12-01"
ARCA_SCHEDULE = "arca-open-2026-12"
# FINRA Schedule A, covered equity sales. The final band continues until superseded.
TAF_BANDS = (
    ("2029-01-01", Decimal("0.000249"), 1250),
    ("2028-01-01", Decimal("0.000240"), 1205),
    ("2027-01-01", Decimal("0.000232"), 1161),
    ("2026-01-01", Decimal("0.000195"), 979),
)


def cents(dollars, rounding=ROUND_HALF_UP):
    return int((dollars * 100).to_integral_value(rounding=rounding))


def venue_fee(qty, price):
    if not qty:
        return 0
    per_share = Decimal("0.0015") if price >= 1 else price * Decimal("0.001")
    return cents(qty * per_share)


def sale_fees(day, qty, price, proceeds):
    """Return total, venue, Section 31 and TAF, in cents; proceeds are in cents."""
    if not qty:
        return 0, 0, 0, 0
    if day < FIRST_OFFICIAL_DAY:
        return COMMISSION + cents(qty * Decimal("0.003")), 0, 0, 0
    arca = venue_fee(qty, price)
    sec = int((Decimal(proceeds) * Decimal("0.00002060")).to_integral_value(rounding=ROUND_CEILING))
    _, rate, cap = next(band for band in TAF_BANDS if day >= band[0])
    taf = min(cap, cents(qty * rate, ROUND_CEILING)) if price >= rate else 0
    return COMMISSION + arca + sec + taf, arca, sec, taf


def size_purchase(day, budget, price):
    """Keep $1 cash after commission, rounded principal and opening auction fee."""
    available = Decimal(budget - 2 * COMMISSION)
    if day < FIRST_OFFICIAL_DAY:
        return max(0, int(available / (100 * price))), 0
    # The principal rounds to cents; the half-cent allowance also covers sub-dollar shares.
    low, high = 0, max(0, int((available + Decimal("0.5")) / (100 * price)))
    while low < high:
        qty = (low + high + 1) // 2
        if cents(price * qty) + venue_fee(qty, price) + 2 * COMMISSION <= budget:
            low = qty
        else:
            high = qty - 1
    return low, venue_fee(low, price)
