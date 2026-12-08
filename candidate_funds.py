"""Issuer-published equity weights, expressed as fractions of fund NAV."""

import io
import json
import re
import urllib.request
from collections import Counter
from datetime import date, datetime
from xml.etree import ElementTree
from zipfile import ZipFile

URLS = {
    "VOO": "https://investor.vanguard.com/vmf/api/VOO/portfolio-holding/stock?start=1&count=1000",
    "QQQM": "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/46138G649/holdings/fund?idType=cusip&productType=ETF",
    "XLK": "https://www.ssga.com/library-content/products/fund-data/etfs/us/holdings-daily-us-en-xlk.xlsx",
}


def xlk(payload):
    with ZipFile(io.BytesIO(payload)) as workbook:
        strings = [
            "".join(node.itertext()) for node in ElementTree.fromstring(workbook.read("xl/sharedStrings.xml"))
        ]
        sheet = ElementTree.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
    rows = []
    as_of = None
    for row in sheet.findall(".//{*}row"):
        cells = {}
        for cell in row.findall("{*}c"):
            value = cell.findtext("{*}v")
            if value is not None:
                cells[cell.get("r").rstrip("0123456789")] = (
                    strings[int(value)] if cell.get("t") == "s" else value
                )
        ticker = cells.get("B", "")
        if ticker.startswith("As of "):
            as_of = datetime.strptime(ticker[6:], "%d-%b-%Y").date().isoformat()
        elif (
            re.fullmatch(r"[A-Z]{1,5}(?:[.-][A-Z])?", ticker)
            and cells.get("C", "").isalnum()
            and cells.get("E") != "Weight"
        ):
            rows.append((ticker, cells["E"]))
    return as_of, rows


def issuer_holdings(symbol, day):
    with urllib.request.urlopen(URLS[symbol], timeout=12) as response:
        payload = response.read()
    if symbol == "XLK":
        as_of, rows = xlk(payload)
    elif symbol == "VOO":
        data = json.loads(payload)
        entities = data["fund"]["entity"]
        if len(entities) != data["size"]:
            raise ValueError("基金清单不全")
        as_of = data["asOfDate"][:10]
        rows = [(r["ticker"], r["percentWeight"]) for r in entities if r.get("ticker")]
    else:
        data = json.loads(payload)
        as_of = data["effectiveDate"]
        rows = [
            (r["ticker"], r["percentageOfTotalNetAssets"])
            for r in data["holdings"]
            if r.get("ticker") and r["securityTypeCode"] in ("COM", "ADR", "REIT", "PREF")
        ]
    if not as_of or not 0 <= (date.fromisoformat(day) - date.fromisoformat(as_of)).days <= 95:
        raise ValueError("基金清单日期超出当期")
    members = Counter()
    for ticker, weight in rows:
        percent = float(weight or 0)
        if 0 < percent <= 100:
            members[ticker.strip().upper().replace(" ", "-").replace(".", "-")] += percent / 100
    if not 0.90 <= sum(members.values()) <= 1.01:
        raise ValueError("基金清单股票权重异常")
    return {"members": dict(members), "as_of": as_of, "source": URLS[symbol]}
