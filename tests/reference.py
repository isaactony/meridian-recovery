"""
The star schema in plain Python: the same cleaning, history and fact rules as the warehouse, without any
database. The recovered tables are compared with what this gives for the correct files.
"""
import csv
from collections import defaultdict
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FOREVER, ALWAYS = date(9999, 12, 31), date(1900, 1, 1)
REGIONS = {"north": "North", "n.": "North", "south": "South", "sth": "South", "east": "East", "e.": "East",
           "west": "West", "central": "Central", "centre": "Central", "midlands": "Central"}
CENT = Decimal("0.01")


def parse_date(text):
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%b-%Y"):
        try:
            return datetime.strptime((text or "").strip(), fmt).date()
        except ValueError:
            pass
    return None


def money(text):
    for ch in "£$, ":
        text = (text or "").replace(ch, "")
    return Decimal(text).quantize(CENT) if text else None


class Star:
    def __init__(self, base):
        self.places = [Path(base) / "data", ROOT / "data"]
        self.customers, self.products = defaultdict(list), defaultdict(list)   # id -> versions, oldest first
        self.sales = {}

    def read(self, folder, pattern):
        rows = []
        for place in self.places:
            for path in sorted((place / folder).glob(pattern)):
                with open(path, newline="", encoding="utf-8") as f:
                    rows += list(csv.DictReader(f))
        return rows

    @staticmethod
    def new_version(versions, values, day):
        if versions and versions[-1]["values"] == values:
            return
        if versions:
            versions[-1]["valid_to"] = day
        versions.append({"values": values, "valid_from": day, "valid_to": FOREVER})

    @staticmethod
    def as_of(versions, day):
        return next((v for v in versions if v["valid_from"] <= day < v["valid_to"]), None)

    def load(self, folder, day=ALWAYS):
        best = {}
        for r in self.read(folder, "customers*.csv"):
            key, rank = r["customer_id"].strip(), (not r["email"].strip(), r["signup_date"])
            if key and (key not in best or rank < best[key][0]):
                best[key] = (rank, r)
        for key, (_, r) in best.items():
            self.new_version(self.customers[key], (r["city"].strip(), REGIONS.get(r["region"].strip().lower(), "Unknown"),
                                                   r["segment"].strip()), day)

        rows = self.read(folder, "products*.csv")
        category = defaultdict(set)
        for sub, cat in [(r["subcategory"].strip(), r["category"].strip()) for r in rows] + \
                        [(v[-1]["values"][3], v[-1]["values"][2]) for v in self.products.values()]:
            if cat:
                category[sub].add(cat)
        for r in rows:
            sub = r["subcategory"].strip()
            self.new_version(self.products[r["product_id"].strip()],
                             (money(r["unit_cost"]), money(r["list_price"]),
                              r["category"].strip() or max(category[sub], default=None), sub), day)

        orders = {}
        for r in sorted(self.read(folder, "orders*.csv"), key=lambda r: r["order_date"]):
            orders.setdefault(r["order_id"].strip(), r)
        by_order = defaultdict(list)
        for key in self.sales:
            by_order[key[0]].append(key)
        for oid, r in orders.items():
            for key in by_order.get(oid, []):
                if r["order_status"].strip() == "Cancelled":
                    del self.sales[key]
                else:
                    self.sales[key]["order_status"] = r["order_status"].strip()

        lines = {}
        for r in sorted(self.read(folder, "order_lines*.csv"), key=lambda r: r["product_id"]):
            lines.setdefault((r["order_id"].strip(), int(r["line_number"])), r)
        for key, r in lines.items():
            order, qty = orders.get(key[0]), int(r["quantity"])
            day_sold = parse_date(order["order_date"]) if order else None
            if day_sold is None or qty <= 0 or order["order_status"].strip() == "Cancelled" or key in self.sales:
                continue
            gross = qty * money(r["unit_price"])
            net = gross - (gross * Decimal(r["discount_pct"] or "0")).quantize(CENT, ROUND_HALF_UP)
            product = self.as_of(self.products.get(r["product_id"].strip(), []), day_sold)
            customer = self.as_of(self.customers.get(order["customer_id"].strip(), []), day_sold)
            cost = qty * product["values"][0] if product and product["values"][0] is not None else None
            self.sales[key] = {
                "order_date": day_sold, "order_status": order["order_status"].strip(),
                "customer_id": order["customer_id"].strip() if customer else "UNKNOWN",
                "customer_from": customer["valid_from"] if customer else ALWAYS,
                "product_id": r["product_id"].strip(), "product_from": product["valid_from"] if product else None,
                "quantity": qty, "net_sales": net, "cost_amount": cost,
                "gross_profit": net - cost if cost is not None else None}

    def totals(self, start=ALWAYS, end=FOREVER):
        rows = [(k, v) for k, v in self.sales.items() if start <= v["order_date"] < end]
        return {"lines": len(rows), "orders": len({k[0] for k, _ in rows}),
                "net_sales": sum(v["net_sales"] for _, v in rows),
                "gross_profit": sum(v["gross_profit"] or 0 for _, v in rows)}


HISTORY = [("raw", ALWAYS)] + [(f"incoming/2026-01-0{n}", date(2026, 1, n)) for n in (1, 2, 3, 4)]
BAD = ("incoming/2026-01-05", date(2026, 1, 5))
CORRECTED = ("corrected/2026-01-05", date(2026, 1, 5))
AFTER = [(f"incoming/2026-01-0{n}", date(2026, 1, n)) for n in (6, 7, 8)]


def build(base, loads):
    star = Star(base)
    for folder, day in loads:
        star.load(folder, day)
    return star


if __name__ == "__main__":
    import sys
    base = sys.argv[1] if len(sys.argv) > 1 else ROOT / "base"
    good, bad = build(base, HISTORY + [CORRECTED] + AFTER), build(base, HISTORY + [BAD] + AFTER)
    for name, star in (("correct", good), ("damaged", bad)):
        print(name, star.totals(), "customer versions", sum(map(len, star.customers.values())),
              "product versions", sum(map(len, star.products.values())))
        print("   15-21 Dec", star.totals(date(2025, 12, 15), date(2025, 12, 22)))
        print("   5-8 Jan  ", star.totals(date(2026, 1, 5), date(2026, 1, 9)))
    both = good.sales.keys() & bad.sales.keys()
    print("missing lines", len(good.sales.keys() - bad.sales.keys()), "extra", len(bad.sales.keys() - good.sales.keys()),
          "changed", sum(good.sales[k] != bad.sales[k] for k in both),
          "changed by day", sorted({str(good.sales[k]["order_date"]) for k in both if good.sales[k] != bad.sales[k]}))
