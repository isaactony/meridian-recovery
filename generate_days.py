"""
Generate six more daily files for Meridian Retail Co. (4 to 9 January 2026), one of them wrong.

The history and the first three days come from https://github.com/isaactony/meridian-warehouse-tsql.
This script continues from there:

    data/incoming/2026-01-04 ... 2026-01-09   what the source system delivered
    data/corrected/2026-01-05                 the file for 5 January as it should have been

The delivery of 5 January is wrong in two ways, and both get past the checks of the load:
  - products.csv lists every product with VAT included in the unit cost
  - orders.csv marks every order of 15 to 21 December 2025 as Cancelled

The days after it are correct, and three things in them matter for the recovery:
  - customer C00042 moves on 6 January and again on 8 January
  - two of the wrongly cancelled orders come back as Returned on 7 January
  - two products get a new price on 7 January, on top of the wrong cost

Standard library only:  python3 generate_days.py path/to/meridian-warehouse-tsql
"""
import csv
import random
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
BAD_DAY = date(2026, 1, 5)
WRONGLY_CANCELLED = (date(2025, 12, 15), date(2025, 12, 21))
CITY_REGION = {"Leeds": "North", "Bristol": "West", "Brighton": "South", "Norwich": "East",
               "Manchester": "North", "Cambridge": "East", "Exeter": "West", "York": "North"}
FEATURED = "C00042"
CUSTOMER_CHANGES = {
    date(2026, 1, 4): [("C01950", "city", "Norwich")],
    date(2026, 1, 5): [("C02871", "segment", "Corporate")],
    date(2026, 1, 6): [(FEATURED, "city", "Leeds"), ("C00311", "city", "Exeter")],
    date(2026, 1, 7): [("C04120", "segment", "Small Business")],
    date(2026, 1, 8): [(FEATURED, "city", "Norwich"), ("C00311", "city", "Bristol")],
    date(2026, 1, 9): [("C02310", "city", "Manchester")],
}
PRICE_CHANGES = {
    date(2026, 1, 5): [("P0012", 1.05), ("P0150", 0.92)],
    date(2026, 1, 7): [("P0030", 0.90), ("P0211", 1.08)],
}


def read(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write(folder, name, rows):
    path = HERE / "data" / folder
    path.mkdir(parents=True, exist_ok=True)
    with open(path / name, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"{folder:<22} {name:<16} {len(rows):>4} rows")


def money(text):
    return float(text.replace("£", "").replace("$", "").replace(",", "").strip())


def parse_date(text):
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%b-%Y"):
        try:
            return datetime.strptime(text.strip(), fmt).date()
        except ValueError:
            pass
    return None


def main(base):
    random.seed(20260104)
    data = Path(base) / "data"
    days = sorted(p for p in (data / "incoming").iterdir() if p.is_dir())
    customers, products, orders = {}, {}, {}
    for folder in [data / "raw", *days]:
        for row in read(folder / "customers.csv"):
            customers[row["customer_id"].strip()] = row
        if (folder / "products.csv").exists():
            for row in read(folder / "products.csv"):
                products[row["product_id"].strip()] = row
        for path in sorted(folder.glob("orders*.csv")):
            for row in read(path):
                key = row["order_id"].strip()
                if key in orders:
                    orders[key]["order_status"] = row["order_status"]
                else:
                    orders[key] = dict(row)
    stores = read(data / "raw" / "stores.csv")
    store_in = {s["city"]: s["store_id"] for s in stores if s["channel"] == "Store"}
    online = next(s["store_id"] for s in stores if s["channel"] == "Online")
    next_order = max(int(o[2:]) for o in orders) + 1
    next_customer = max(int(c[1:]) for c in customers) + 1

    history = {k: o for k, o in orders.items() if o["order_date"] and parse_date(o["order_date"])}
    wrong = sorted(k for k, o in history.items()
                   if WRONGLY_CANCELLED[0] <= parse_date(o["order_date"]) <= WRONGLY_CANCELLED[1]
                   and o["order_status"] != "Cancelled")
    returned_later = random.sample([k for k in wrong if history[k]["order_status"] == "Completed"], 2)
    early_december = sorted(k for k, o in history.items() if o["order_status"] == "Completed"
                            and date(2025, 12, 1) <= parse_date(o["order_date"]) < WRONGLY_CANCELLED[0])
    late = iter(random.sample(early_december, 24))

    for n in range(6):
        day = date(2026, 1, 4) + timedelta(n)
        folder = f"incoming/{day}"
        folders = [folder, f"corrected/{day}"] if day == BAD_DAY else [folder]

        changed = []
        for cid, field, value in CUSTOMER_CHANGES[day]:
            row = dict(customers[cid], **{field: value})
            if field == "city":
                row["region"] = CITY_REGION[value]
            customers[cid] = row
            changed.append(row)
        for _ in range(3):
            cid, city = f"C{next_customer:05d}", random.choice(list(CITY_REGION))
            next_customer += 1
            customers[cid] = {
                "customer_id": cid, "first_name": random.choice(["Amani", "Ruth", "Brian", "Wanjiru", "Tom"]),
                "last_name": random.choice(["Otieno", "Smith", "Kamau", "Patel", "Hughes"]),
                "email": f"{cid.lower()}@example.com",
                "phone": f"07{random.randint(100, 999)} {random.randint(100000, 999999)}",
                "city": city, "region": CITY_REGION[city], "segment": "Consumer",
                "signup_date": day.isoformat(), "marketing_opt_in": random.choice(["Y", "N", ""])}
            changed.append(customers[cid])
        for f in folders:
            write(f, "customers.csv", changed)

        price_rows = []
        for pid, factor in PRICE_CHANGES.get(day, []):
            products[pid] = dict(products[pid], list_price=f"{money(products[pid]['list_price']) * factor:.2f}")
            price_rows.append(products[pid])
        if day == BAD_DAY:
            write(f"corrected/{day}", "products.csv", price_rows)
            write(folder, "products.csv", [dict(p, unit_cost=f"{money(p['unit_cost']) * 1.2:.2f}")
                                           for _, p in sorted(products.items())])
        elif price_rows:
            write(folder, "products.csv", price_rows)

        new, lines = [], []
        for cid in [FEATURED] + random.sample(sorted(set(customers) - {FEATURED}), 59):
            oid, is_online = f"SO{next_order}", random.random() < 0.35
            next_order += 1
            store = online if is_online else store_in.get(customers[cid]["city"], random.choice(list(store_in.values())))
            new.append({"order_id": oid, "order_date": day.isoformat(), "customer_id": cid, "store_id": store,
                        "channel": "Online" if is_online else "Store",
                        "payment_method": random.choice(["Card", "Card", "Digital Wallet", "Cash"]),
                        "order_status": "Completed", "shipping_fee": "4.99" if is_online else "0.00"})
            for i, pid in enumerate(random.sample(sorted(products), random.randint(1, 3)), 1):
                lines.append({"order_id": oid, "line_number": i, "product_id": pid,
                              "quantity": random.randint(1, 4), "unit_price": f"{money(products[pid]['list_price']):.2f}",
                              "discount_pct": random.choice(["0.00", "0.00", "0.10"])})
        status = [dict(history[next(late)], order_status=s) for s in ("Returned", "Returned", "Returned", "Cancelled")]
        if day == date(2026, 1, 7):
            status += [dict(history[k], order_status="Returned") for k in returned_later]
        for f in folders:
            write(f, "order_lines.csv", lines)
        write(folders[-1], "orders.csv", new + status)
        if day == BAD_DAY:
            write(folder, "orders.csv", new + status + [dict(history[k], order_status="Cancelled") for k in wrong])


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else HERE / "base")
