"""Generate the retail-store demo drops shipped in src/mdif/demo_data/files/ (deterministic, seed 42).

    python demo/generate_store_demo.py

Three file datasets, two daily drops each, with deliberate quality problems for the DQ rules in
demo/project.yaml (each problem hits roughly 0.5-2% of rows, so every DQ outcome shows up):

  store_customers  day 1: 1,200 customers       day 2: 100 updated + 60 new
  store_products   day 1: 1,000 products        day 2: 80 repriced + 40 new
  store_orders     day 1: 5,000 orders          day 2: 300 status updates + 1,200 new, adds column coupon_code
                                                (schema drift: Bronze, Silver and quarantine gain the column)
"""

from __future__ import annotations

import csv
import io
import random
from datetime import date, datetime, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "src" / "mdif" / "demo_data" / "files"
DAY1, DAY2 = date(2026, 10, 1), date(2026, 10, 2)

FIRST = ["Aisha", "Omar", "Fatima", "Yusuf", "Layla", "Hassan", "Mariam", "Khalid", "Noor", "Ali", "Sara", "Ahmed",
         "Emma", "Liam", "Olivia", "Noah", "Ava", "Lucas", "Mia", "Ethan", "Sofia", "James", "Zara", "Adam",
         "Hana", "Rami", "Dina", "Karim", "Leila", "Samir", "Priya", "Arjun", "Meera", "Ravi", "Anya", "Ivan"]
LAST = ["Al Mansoori", "Haddad", "Khan", "Rahman", "Smith", "Johnson", "Brown", "Nasser", "Saleh", "Farouk",
        "Patel", "Sharma", "Andersson", "Nilsson", "Benali", "El Amrani", "Taylor", "Wilson", "Hamdan", "Aziz"]
COUNTRIES = {"AE": ["Dubai", "Abu Dhabi", "Sharjah"], "SA": ["Riyadh", "Jeddah"], "US": ["New York", "Austin"],
             "GB": ["London", "Manchester"], "SE": ["Stockholm"], "MA": ["Casablanca", "Rabat"]}
SEGMENTS = ["consumer", "consumer", "consumer", "smb", "smb", "enterprise"]
CATEGORIES = {"Electronics": ["Volt", "Nimbus", "Arcade"], "Home": ["Casa", "Dune"], "Grocery": ["Oasis", "Fresh"],
              "Fashion": ["Linea", "Thread"], "Sports": ["Stride", "Peak"], "Beauty": ["Glow", "Pure"]}
NOUNS = {"Electronics": ["Headphones", "Charger", "Speaker", "Monitor", "Keyboard", "Router"],
         "Home": ["Lamp", "Rug", "Kettle", "Pillow", "Vase"], "Grocery": ["Dates 1kg", "Coffee 500g", "Olive Oil 1L",
                                                                          "Honey 250g", "Tea 100 bags"],
         "Fashion": ["T-Shirt", "Scarf", "Sneakers", "Jacket", "Cap"], "Sports": ["Yoga Mat", "Dumbbell 5kg",
                                                                                 "Bottle", "Racket"],
         "Beauty": ["Serum", "Perfume 50ml", "Cream", "Shampoo"]}
STATUSES = ["new", "paid", "paid", "shipped", "shipped", "shipped", "delivered", "delivered", "cancelled"]
CHANNELS = ["web", "web", "app", "store", "marketplace"]
PAYMENTS = ["card", "card", "card", "cash", "wallet", "bank_transfer"]


def ts(d: date, rnd: random.Random) -> str:
    return datetime(d.year, d.month, d.day, rnd.randint(0, 23), rnd.randint(0, 59), rnd.randint(0, 59)).isoformat(" ")


def write(folder: str, name: str, header: list[str], rows: list[dict]) -> None:
    path = OUT / folder
    path.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=header, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    (path / name).write_text(buf.getvalue(), encoding="utf-8")
    print(f"{folder}/{name}: {len(rows)} rows")


# ------------------------------------------------------------------------------------------- customers
CUST_COLS = ["customer_id", "first_name", "last_name", "email", "phone", "country_code", "city", "segment",
             "signup_date", "loyalty_points", "updated_at"]


def customer(rnd: random.Random, cid: int, as_of: date) -> dict:
    fn, ln = rnd.choice(FIRST), rnd.choice(LAST)
    cc = rnd.choice(list(COUNTRIES))
    return {"customer_id": cid, "first_name": fn, "last_name": ln,
            "email": f"{fn}.{ln.replace(' ', '')}{cid}@example.com".lower(),
            "phone": f"+{rnd.randint(1, 999)} {rnd.randint(100, 999)} {rnd.randint(1000000, 9999999)}",
            "country_code": cc, "city": rnd.choice(COUNTRIES[cc]), "segment": rnd.choice(SEGMENTS),
            "signup_date": (date(2022, 1, 1) + timedelta(days=rnd.randint(0, 1700))).isoformat(),
            "loyalty_points": rnd.randint(0, 25000), "updated_at": ts(as_of, rnd)}


def dirty_customer(rnd: random.Random, row: dict, emails: list[str]) -> None:
    r = rnd.random()
    if r < 0.015:
        row["email"] = ""                                               # email_valid (error)
    elif r < 0.03:
        row["email"] = row["email"].replace("@", "#")                   # email_valid (error)
    elif r < 0.04:
        row["first_name"] = rnd.choice(["", "  "])                      # first_name_present (error)
    elif r < 0.05:
        row["country_code"] = rnd.choice(["XX", "ZZ", "U.S."])          # country_known (warn)
    elif r < 0.055:
        row["signup_date"] = "2027-0{}-1{}".format(rnd.randint(1, 9), rnd.randint(0, 9))  # signup_not_in_future
    elif r < 0.06:
        row["loyalty_points"] = -rnd.randint(1, 500)                    # loyalty_non_negative (error)
    elif r < 0.065 and emails:
        row["email"] = rnd.choice(emails)                               # email_unique (error, both rows)


def customers(rnd: random.Random) -> list[int]:
    rows, emails = [], []
    for cid in range(1, 1201):
        row = customer(rnd, cid, DAY1)
        dirty_customer(rnd, row, emails)
        emails.append(row["email"]) if "@" in row["email"] else None
        rows.append(row)
    write("store_customers", "customers_2026-10-01.csv", CUST_COLS, rows)

    day2 = []
    for row in rnd.sample(rows, 100):                                   # updates: segment / points / city
        upd = dict(row, segment=rnd.choice(SEGMENTS), loyalty_points=rnd.randint(0, 30000), updated_at=ts(DAY2, rnd))
        day2.append(upd)
    for cid in range(1201, 1261):                                       # new customers
        row = customer(rnd, cid, DAY2)
        dirty_customer(rnd, row, [])
        day2.append(row)
    write("store_customers", "customers_2026-10-02.csv", CUST_COLS, sorted(day2, key=lambda r: r["customer_id"]))
    return list(range(1, 1261))


# ------------------------------------------------------------------------------------------- products
PROD_COLS = ["product_id", "sku", "product_name", "category", "brand", "unit_price", "cost_price", "stock_qty",
             "is_active", "launched_on"]


def product(rnd: random.Random, pid: int) -> dict:
    cat = rnd.choice(list(CATEGORIES))
    price = round(rnd.uniform(3, 900 if cat == "Electronics" else 250), 2)
    return {"product_id": pid, "sku": f"{cat[:3].upper()}-{pid:05d}",
            "product_name": f"{rnd.choice(CATEGORIES[cat])} {rnd.choice(NOUNS[cat])}", "category": cat,
            "brand": rnd.choice(CATEGORIES[cat]), "unit_price": f"{price:.2f}",
            "cost_price": f"{price * rnd.uniform(0.45, 0.8):.2f}", "stock_qty": rnd.randint(0, 2500),
            "is_active": "true" if rnd.random() > 0.07 else "false",
            "launched_on": (date(2020, 1, 1) + timedelta(days=rnd.randint(0, 2400))).isoformat()}


def dirty_product(rnd: random.Random, row: dict, skus: list[str]) -> None:
    r = rnd.random()
    if r < 0.01:
        row["product_name"] = ""                                        # name_present (error)
    elif r < 0.02:
        row["unit_price"] = f"{-float(row['unit_price']):.2f}"          # price_non_negative (error)
    elif r < 0.04:
        row["cost_price"] = f"{float(row['unit_price']) * rnd.uniform(1.05, 1.6):.2f}"  # cost_not_above_price
    elif r < 0.05:
        row["category"] = rnd.choice(["Misc", "TBD", "Unknown"])        # category_known (warn)
    elif r < 0.055:
        row["stock_qty"] = -rnd.randint(1, 50)                          # stock_non_negative (error)
    elif r < 0.06 and skus:
        row["sku"] = rnd.choice(skus)                                   # sku_unique (error, both rows)


def products(rnd: random.Random) -> list[int]:
    rows, skus = [], []
    for pid in range(1, 1001):
        row = product(rnd, pid)
        dirty_product(rnd, row, skus)
        skus.append(row["sku"])
        rows.append(row)
    write("store_products", "products_2026-10-01.csv", PROD_COLS, rows)

    day2 = []
    for row in rnd.sample([r for r in rows if float(r["unit_price"]) > 0], 80):   # repricing
        price = float(row["unit_price"]) * rnd.uniform(0.85, 1.15)
        day2.append(dict(row, unit_price=f"{price:.2f}"))
    for pid in range(1001, 1041):
        row = product(rnd, pid)
        dirty_product(rnd, row, [])
        day2.append(row)
    write("store_products", "products_2026-10-02.csv", PROD_COLS, sorted(day2, key=lambda r: r["product_id"]))
    return list(range(1, 1041))


# ------------------------------------------------------------------------------------------- orders
ORDER_COLS = ["order_id", "customer_id", "product_id", "order_date", "ship_date", "quantity", "unit_price",
              "discount_pct", "order_total", "status", "channel", "payment_method", "updated_at"]


def order(rnd: random.Random, oid: int, cust_max: int, prod_max: int, day: date) -> dict:
    od = day - timedelta(days=rnd.randint(0, 60))
    status = rnd.choice(STATUSES)
    ship = (od + timedelta(days=rnd.randint(1, 6))).isoformat() if status in ("shipped", "delivered") else ""
    qty, price = rnd.choice([1, 1, 1, 2, 2, 3, 4, 5, 10]), round(rnd.uniform(3, 600), 2)
    disc = rnd.choice([0, 0, 0, 0.05, 0.1, 0.15, 0.2])
    return {"order_id": oid, "customer_id": rnd.randint(1, cust_max), "product_id": rnd.randint(1, prod_max),
            "order_date": od.isoformat(), "ship_date": ship, "quantity": qty, "unit_price": f"{price:.2f}",
            "discount_pct": f"{disc:.2f}", "order_total": f"{qty * price * (1 - disc):.2f}", "status": status,
            "channel": rnd.choice(CHANNELS), "payment_method": rnd.choice(PAYMENTS), "updated_at": ts(day, rnd)}


def dirty_order(rnd: random.Random, row: dict) -> None:
    r = rnd.random()
    if r < 0.01:
        row["customer_id"] = rnd.randint(9000, 9999)                    # customer_exists (error, orphan)
    elif r < 0.015:
        row["product_id"] = rnd.randint(7000, 7999)                     # product_exists (error, orphan)
    elif r < 0.025:
        row["quantity"] = rnd.choice([0, -1, 250, 999])                 # quantity_in_range (error)
    elif r < 0.035:
        od = date.fromisoformat(row["order_date"])
        row["status"], row["ship_date"] = "shipped", (od - timedelta(days=rnd.randint(1, 5))).isoformat()  # ship_after_order
    elif r < 0.045:
        row["status"] = rnd.choice(["pending??", "returned", "LOST"])   # status_known (error)
    elif r < 0.05:
        row["discount_pct"] = rnd.choice(["0.95", "-0.10", "1.50"])     # discount_in_range (error)
    elif r < 0.055:
        row["channel"] = rnd.choice(["fax", "unknown"])                 # channel_known (warn)


def orders(rnd: random.Random) -> None:
    rows = []
    for oid in range(100001, 105001):
        row = order(rnd, oid, 1200, 1000, DAY1)
        dirty_order(rnd, row)
        rows.append(row)
    write("store_orders", "orders_2026-10-01.csv", ORDER_COLS, rows)

    cols2 = ORDER_COLS + ["coupon_code"]                                # day 2 adds a column: schema drift
    day2 = []
    open_rows = [r for r in rows if r["status"] in ("new", "paid") and int(r["customer_id"]) < 9000]
    for row in rnd.sample(open_rows, 300):                              # status moves on
        od = date.fromisoformat(row["order_date"])
        day2.append(dict(row, status="shipped", ship_date=(od + timedelta(days=rnd.randint(1, 4))).isoformat(),
                         updated_at=ts(DAY2, rnd), coupon_code=""))
    for oid in range(105001, 106201):
        row = order(rnd, oid, 1260, 1040, DAY2)
        dirty_order(rnd, row)
        row["coupon_code"] = rnd.choice(["", "", "", "WELCOME10", "AUTUMN15", "VIP20"])
        day2.append(row)
    write("store_orders", "orders_2026-10-02.csv", cols2, sorted(day2, key=lambda r: r["order_id"]))


if __name__ == "__main__":
    rnd = random.Random(42)
    customers(rnd)
    products(rnd)
    orders(rnd)
