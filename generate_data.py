"""
Generate realistic raw e-commerce events data in JSON + CSV format
simulating data arriving from upstream systems into the landing zone.
"""

import json
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(99)

# ── Config ─────────────────────────────────────────────
PRODUCTS = [
    ("P001", "Laptop Pro 15",    "Electronics",  1299.99),
    ("P002", "Wireless Mouse",   "Electronics",    29.99),
    ("P003", "USB-C Hub",        "Electronics",    49.99),
    ("P004", "Office Chair",     "Furniture",     349.99),
    ("P005", "Standing Desk",    "Furniture",     599.99),
    ("P006", "Notebook Set",     "Stationery",     12.99),
    ("P007", "Pen Pack",         "Stationery",      8.99),
    ("P008", "Monitor 27in",     "Electronics",   399.99),
    ("P009", "Keyboard Mech",    "Electronics",   129.99),
    ("P010", "Desk Lamp",        "Furniture",      44.99),
]

CUSTOMERS = [
    ("C001", "Ahmed Hassan",    "Cairo",       "EG", 28),
    ("C002", "Sara Ali",        "Alexandria",  "EG", 32),
    ("C003", "Mohamed Karim",   "Giza",        "EG", 25),
    ("C004", "Nour Ibrahim",    "Cairo",       "EG", 35),
    ("C005", "Youssef Mostafa", "Luxor",       "EG", 29),
    ("C006", "Layla Omar",      "Aswan",       "EG", 41),
    ("C007", "Khaled Nasser",   "Cairo",       "EG", 22),
    ("C008", "Rana Samir",      "Alexandria",  "EG", 38),
    ("C009", "Tarek Fathy",     "Mansoura",    "EG", 27),
    ("C010", "Dina Wael",       "Cairo",       "EG", 33),
]

CHANNELS   = ["mobile_app", "web", "in_store", "phone"]
STATUSES   = ["completed", "completed", "completed", "returned", "cancelled"]
PAYMENT    = ["credit_card", "debit_card", "cash", "digital_wallet"]

start = datetime(2024, 1, 1)

# ── Orders JSON (raw events) ────────────────────────────
orders = []
for i in range(1, 601):
    cust    = random.choice(CUSTOMERS)
    product = random.choice(PRODUCTS)
    qty     = random.randint(1, 5)
    disc    = random.choice([0.0, 0.0, 0.05, 0.10, 0.15, 0.20])
    ts      = start + timedelta(days=random.randint(0, 364),
                                hours=random.randint(0, 23),
                                minutes=random.randint(0, 59))
    order = {
        "order_id":       f"ORD{i:05d}",
        "timestamp":      ts.isoformat(),
        "customer_id":    cust[0],
        "product_id":     product[0],
        "quantity":       qty if random.random() > 0.03 else None,   # 3% nulls
        "unit_price":     product[3],
        "discount":       disc,
        "channel":        random.choice(CHANNELS),
        "status":         random.choice(STATUSES),
        "payment_method": random.choice(PAYMENT),
        "session_id":     f"SES{random.randint(10000,99999)}",
    }
    # inject ~2% duplicate rows to simulate upstream double-sends
    orders.append(order)
    if random.random() < 0.02:
        orders.append(order)

Path("data/landing").mkdir(parents=True, exist_ok=True)
with open("data/landing/orders_raw.json", "w") as f:
    for o in orders:
        f.write(json.dumps(o) + "\n")   # newline-delimited JSON
print(f"✓ orders_raw.json  → {len(orders)} records")

# ── Customers CSV (reference data) ─────────────────────
with open("data/landing/customers.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["customer_id","full_name","city","country_code","age","signup_date","tier"])
    for c in CUSTOMERS:
        signup = (start - timedelta(days=random.randint(30, 1000))).strftime("%Y-%m-%d")
        tier   = random.choice(["bronze","silver","gold","platinum"])
        writer.writerow([c[0], c[1], c[2], c[3], c[4], signup, tier])
print(f"✓ customers.csv    → {len(CUSTOMERS)} records")

# ── Products CSV (reference data) ──────────────────────
with open("data/landing/products.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["product_id","product_name","category","unit_price","stock_qty","supplier"])
    suppliers = ["TechCorp","OfficeWorld","FurniturePlus","SupplyCo"]
    for p in PRODUCTS:
        writer.writerow([p[0], p[1], p[2], p[3],
                         random.randint(10, 500),
                         random.choice(suppliers)])
print(f"✓ products.csv     → {len(PRODUCTS)} records")
print("\n✅ Landing zone data generated.")
