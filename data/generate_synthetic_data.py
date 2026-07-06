"""
Deterministic synthetic data generator for the Nordic Fashion Lakehouse.

Produces raw source files in ./landing that mimic five real source systems of an
omnichannel fashion retailer:

    landing/customers/customers.csv     - CRM export (contains PII + some dirty rows)
    landing/products/products.json      - product catalog (messy free-text descriptions)
    landing/stores/stores.csv           - store master data
    landing/sales/sales_*.csv           - POS + e-commerce transactions (multiple files)

The generator is intentionally deterministic (fixed seed) so the pipeline output is
reproducible for a live demo, and it injects a controlled fraction of "dirty" rows so
the Silver data-quality layer has something real to catch.

Run:  python data/generate_synthetic_data.py
"""

from __future__ import annotations

import csv
import json
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

import yaml

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "pipeline_config.yaml"


def load_config() -> dict:
    with open(CONFIG_PATH) as f:
        return yaml.safe_load(f)


# ---------------------------------------------------------------------------
# Reference data — Nordic flavour on purpose (resonates with the Stockholm role)
# ---------------------------------------------------------------------------
NORDIC_CITIES = [
    ("Stockholm", "SE"), ("Gothenburg", "SE"), ("Malmö", "SE"), ("Uppsala", "SE"),
    ("Copenhagen", "DK"), ("Aarhus", "DK"), ("Odense", "DK"),
    ("Oslo", "NO"), ("Bergen", "NO"), ("Helsinki", "FI"), ("Espoo", "FI"),
]

CATEGORIES = {
    "Outerwear": ["Parka", "Wool Coat", "Puffer Jacket", "Trench Coat", "Windbreaker"],
    "Knitwear": ["Merino Sweater", "Cardigan", "Turtleneck", "Cable Knit Jumper"],
    "Denim": ["Slim Jeans", "Straight Jeans", "Denim Jacket", "Mom Jeans"],
    "Footwear": ["Chelsea Boots", "Leather Sneakers", "Winter Boots", "Loafers"],
    "Accessories": ["Wool Scarf", "Leather Belt", "Beanie", "Leather Gloves", "Tote Bag"],
    "Basics": ["Cotton Tee", "Oxford Shirt", "Chino Trousers", "Hoodie"],
}
COLORS = ["Black", "Navy", "Charcoal", "Camel", "Off-White", "Forest Green", "Burgundy"]
MATERIALS = ["100% Merino Wool", "Organic Cotton", "Recycled Polyester", "Full-Grain Leather", "Cotton Blend"]
CHANNELS = ["store", "web", "app"]
SEGMENTS = ["New", "Occasional", "Loyal", "VIP"]
GENDERS = ["F", "M", "U"]
FIRST = ["Erik", "Anna", "Lars", "Sofia", "Johan", "Emma", "Nils", "Elin", "Mikael",
         "Freja", "Oskar", "Ida", "Henrik", "Maja", "Anders", "Linnea"]
LAST = ["Andersson", "Johansson", "Karlsson", "Nilsson", "Eriksson", "Larsen",
        "Hansen", "Nielsen", "Berg", "Lindqvist", "Virtanen", "Korhonen"]


def _writer(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def generate_stores(cfg, rng) -> list[dict]:
    stores = []
    for i in range(cfg["n_stores"]):
        city, country = rng.choice(NORDIC_CITIES)
        stores.append({
            "store_id": f"ST{i+1:03d}",
            "store_name": f"{city} {rng.choice(['Central', 'Mall', 'Flagship', 'Outlet'])}",
            "city": city,
            "country": country,
            "opened_year": rng.randint(1998, 2023),
            "sqm": rng.choice([120, 250, 400, 800, 1500]),
        })
    return stores


def generate_customers(cfg, rng) -> list[dict]:
    customers = []
    start = datetime.strptime(cfg["start_date"], "%Y-%m-%d")
    for i in range(cfg["n_customers"]):
        city, country = rng.choice(NORDIC_CITIES)
        first, last = rng.choice(FIRST), rng.choice(LAST)
        signup = start - timedelta(days=rng.randint(0, 1800))
        customers.append({
            "customer_id": f"C{i+1:05d}",
            "first_name": first,
            "last_name": last,
            "email": f"{first.lower()}.{last.lower()}{rng.randint(1, 999)}@example.com",  # PII
            "gender": rng.choice(GENDERS),
            "birth_year": rng.randint(1955, 2006),
            "city": city,
            "country": country,
            "segment": rng.choices(SEGMENTS, weights=[40, 30, 20, 10])[0],
            "signup_date": signup.strftime("%Y-%m-%d"),
            "marketing_opt_in": rng.choice([True, False]),
        })
    return customers


def generate_products(cfg, rng) -> list[dict]:
    products = []
    for i in range(cfg["n_products"]):
        category = rng.choice(list(CATEGORIES.keys()))
        style = rng.choice(CATEGORIES[category])
        color = rng.choice(COLORS)
        material = rng.choice(MATERIALS)
        cost = round(rng.uniform(80, 1200), 2)
        margin = rng.uniform(1.6, 3.2)
        # deliberately messy free-text description -> the GenAI layer structures this
        description = (
            f"{color} {style} in {material.lower()}. "
            f"{rng.choice(['Timeless', 'Contemporary', 'Minimalist', 'Scandinavian'])} design, "
            f"{rng.choice(['relaxed', 'slim', 'regular', 'oversized'])} fit. "
            f"{rng.choice(['Machine washable.', 'Dry clean only.', 'Hand wash cold.', ''])}"
        ).strip()
        products.append({
            "product_id": f"P{i+1:05d}",
            "style_name": f"{color} {style}",
            "category": category,
            "color": color,
            "material": material,
            "unit_cost": cost,
            "list_price": round(cost * margin, 2),
            "sustainability_flag": rng.choice([True, False, False]),
            "description": description,
        })
    return products


def generate_sales(cfg, rng, customers, products, stores) -> list[dict]:
    start = datetime.strptime(cfg["start_date"], "%Y-%m-%d")
    end = datetime.strptime(cfg["end_date"], "%Y-%m-%d")
    span = (end - start).days
    dirty = cfg["dirty_fraction"]

    sales = []
    for i in range(cfg["n_transactions"]):
        cust = rng.choice(customers)
        prod = rng.choice(products)
        channel = rng.choices(CHANNELS, weights=[50, 35, 15])[0]
        # web/app orders can ship from a fulfillment centre -> no physical store
        store_id = rng.choice(stores)["store_id"] if channel == "store" else \
            (rng.choice(stores)["store_id"] if rng.random() > 0.4 else "")
        ts = start + timedelta(days=rng.randint(0, span),
                               hours=rng.randint(8, 21),
                               minutes=rng.randint(0, 59))
        qty = rng.choices([1, 1, 1, 2, 2, 3], weights=[40, 20, 15, 15, 5, 5])[0]
        # seasonal-ish discount
        discount = rng.choice([0, 0, 0, 0.1, 0.2, 0.3, 0.5])
        gross = round(prod["list_price"] * qty, 2)
        net = round(gross * (1 - discount), 2)

        row = {
            "transaction_id": f"T{i+1:08d}",
            "customer_id": cust["customer_id"],
            "product_id": prod["product_id"],
            "store_id": store_id,
            "channel": channel,
            "quantity": qty,
            "gross_amount": gross,
            "discount_pct": discount,
            "net_amount": net,
            "transaction_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
        }

        # --- inject controlled dirtiness so Silver DQ has real work ---
        if rng.random() < dirty:
            kind = rng.choice(["neg_amount", "bad_channel", "null_customer",
                               "dup", "huge_qty", "bad_ts"])
            if kind == "neg_amount":
                row["net_amount"] = -abs(row["net_amount"])
            elif kind == "bad_channel":
                row["channel"] = rng.choice(["STORE", "online", "kiosk", ""])
            elif kind == "null_customer":
                row["customer_id"] = ""
            elif kind == "huge_qty":
                row["quantity"] = rng.randint(60, 200)
            elif kind == "bad_ts":
                row["transaction_ts"] = "not-a-date"
            elif kind == "dup":
                sales.append(dict(row))  # exact duplicate row -> Silver must dedup
        sales.append(row)
    return sales


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with open(_writer(path), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    cfg_all = load_config()
    cfg = cfg_all["data_generation"]
    landing = Path(cfg_all["local"]["landing_dir"])
    rng = random.Random(cfg["seed"])

    print(f"[gen] seed={cfg['seed']} -> writing to {landing.resolve()}")

    stores = generate_stores(cfg, rng)
    customers = generate_customers(cfg, rng)
    products = generate_products(cfg, rng)
    sales = generate_sales(cfg, rng, customers, products, stores)

    write_csv(landing / "stores" / "stores.csv", stores)
    write_csv(landing / "customers" / "customers.csv", customers)
    # products as JSON lines (semi-structured source, like a catalog API dump)
    prod_path = _writer(landing / "products" / "products.json")
    with open(prod_path, "w") as f:
        for p in products:
            f.write(json.dumps(p) + "\n")

    # split sales across multiple files to mimic incremental Auto Loader micro-batches
    n_files = 4
    chunk = len(sales) // n_files
    for fidx in range(n_files):
        part = sales[fidx * chunk:(fidx + 1) * chunk] if fidx < n_files - 1 else sales[fidx * chunk:]
        write_csv(landing / "sales" / f"sales_{fidx+1:02d}.csv", part)

    print(f"[gen] stores={len(stores)} customers={len(customers)} "
          f"products={len(products)} sales={len(sales)} across {n_files} files")
    print("[gen] done. Next: python src/local_pipeline.py")


if __name__ == "__main__":
    main()
