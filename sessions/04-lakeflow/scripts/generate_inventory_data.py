"""Generate the Session 4 franchise inventory & waste CSV batches (presenter-only script).

Deterministic and standard-library only: every "random" number comes from a SHA-256 hash,
so the output is byte-identical on every machine and every Python 3 version.

    python3 sessions/04-lakeflow/scripts/generate_inventory_data.py            # writes ../data/
    python3 sessions/04-lakeflow/scripts/generate_inventory_data.py OUT_DIR    # writes OUT_DIR/

The block between the BEGIN/END SHARED markers is copied verbatim into the catch-up cell of
01_Setup_and_Catch_Up.sql. scripts/verify_and_simulate.py checks that the two copies match.
"""
import os
import sys

# --- BEGIN SHARED GENERATOR ---
import csv, hashlib, io

STORES = range(3000000, 3000048)          # samples.bakehouse.sales_franchises
PRODUCTS = {                              # product: (supplierID, base units baked, waste %)
    "Golden Gate Ginger":     (4000013, 40, 6),   # Ginger Gems
    "Outback Oatmeal":        (4000011, 50, 5),   # Oat Oasis
    "Austin Almond Biscotti": (4000002, 30, 4),   # Almond Delights
    "Tokyo Tidbits":          (4000016, 45, 7),   # Sesame Seeds
    "Pearly Pies":            (4000005, 25, 12),  # Pecan Pleasures
    "Orchard Oasis":          (4000015, 35, 8),   # Honey Hives
}
DAYS = {1: ["2026-11-23", "2026-11-24"], 2: ["2026-11-25", "2026-11-26"], 3: ["2026-11-27"]}
COLUMNS = ["report_id", "franchiseID", "report_date", "product", "baked_units", "sold_units",
           "wasted_units", "supplierID", "submitted_at", "operation"]

def h(*parts):
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:8], 16)

def report(store, day, product):
    supplier, base, waste_pct = PRODUCTS[product]
    baked = base * (80 + h("size", store) % 60) // 100 + h("b", store, day, product) % 9
    wasted = baked * (waste_pct + h("w", store, day, product) % 5 - 2) // 100
    sold = baked - wasted - h("l", store, day, product) % 3
    secs = h("t", store, day, product) % 10800
    stamp = f"{day} {20 + secs // 3600:02d}:{secs // 60 % 60:02d}:{secs % 60:02d}"
    return dict(franchiseID=store, report_date=day, product=product, baked_units=baked,
                sold_units=sold, wasted_units=wasted, supplierID=supplier,
                submitted_at=stamp, operation="UPSERT")

def fix(row, **changes):
    return {**row, **changes}

def build_batches():
    batches = {b: [report(s, d, p) for d in days for s in STORES for p in PRODUCTS]
               for b, days in DAYS.items()}
    def find(b, store, day, product):
        return next(r for r in batches[b] if (r["franchiseID"], r["report_date"], r["product"]) == (store, day, product))
    # Dirty rows (deliberate, see README "Dataset")
    d1 = find(1, 3000005, "2026-11-23", "Pearly Pies");    d1.update(wasted_units=d1["baked_units"] + 15, sold_units=0)
    d2 = find(1, 3000010, "2026-11-24", "Orchard Oasis");  d2.update(sold_units=d2["baked_units"] - d2["wasted_units"] + 3)
    d3 = find(1, 3000020, "2026-11-23", "Tokyo Tidbits");  good_d3 = dict(d3); d3.update(sold_units=-d3["sold_units"])
    batches[1].append(report(3000048, "2026-11-23", "Golden Gate Ginger"))                  # unknown store
    batches[1].append(fix(report(3000030, "2026-11-24", "Outback Oatmeal"), product=""))     # blank product
    batches[2].append(fix(report(3000040, "2026-11-25", "Outback Oatmeal"), report_date="2062-11-25"))  # future date
    find(2, 3000015, "2026-11-25", "Austin Almond Biscotti").update(supplierID=4000099)     # unknown supplier
    # Corrections and a void (CDC), all for earlier store-day-products
    story = find(1, 3000001, "2026-11-24", "Golden Gate Ginger")                            # Tokyo Treats
    c2 = find(1, 3000012, "2026-11-23", "Outback Oatmeal")
    c3 = find(1, 3000025, "2026-11-24", "Pearly Pies")
    c4 = find(1, 3000044, "2026-11-23", "Tokyo Tidbits")
    c7 = find(2, 3000033, "2026-11-26", "Austin Almond Biscotti")
    batches[2] += [
        fix(story, wasted_units=story["wasted_units"] + 5, sold_units=story["sold_units"] - 5, submitted_at="2026-11-25 09:15:00"),
        fix(c2, wasted_units=c2["wasted_units"] + 3, sold_units=c2["sold_units"] - 3, submitted_at="2026-11-25 08:40:00"),
        fix(c3, baked_units=c3["baked_units"] + 6, sold_units=c3["sold_units"] + 6, submitted_at="2026-11-25 12:02:00"),
        fix(c4, wasted_units=c4["wasted_units"] - 2, sold_units=c4["sold_units"] + 2, submitted_at="2026-11-26 10:30:00"),
        fix(find(1, 3000007, "2026-11-23", "Outback Oatmeal"), operation="DELETE", submitted_at="2026-11-25 11:11:00"),
    ]
    batches[3] += [
        fix(story, wasted_units=story["wasted_units"] + 3, sold_units=story["sold_units"] - 3, submitted_at="2026-11-27 10:05:00"),
        fix(good_d3, submitted_at="2026-11-27 09:00:00"),
        fix(c7, wasted_units=c7["wasted_units"] + 4, sold_units=c7["sold_units"] - 4, submitted_at="2026-11-27 11:45:00"),
    ]
    files, n = {}, 0
    for b, rows in batches.items():
        out = io.StringIO()
        writer = csv.DictWriter(out, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            n += 1
            writer.writerow(dict(row, report_id=f"R{n:06d}"))
        files[f"inventory_batch_{b}.csv"] = out.getvalue()
    return files
# --- END SHARED GENERATOR ---


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    out_dir = sys.argv[1] if len(sys.argv) > 1 else os.path.join(here, "..", "data")
    os.makedirs(out_dir, exist_ok=True)
    for name, text in build_batches().items():
        with open(os.path.join(out_dir, name), "w", encoding="utf-8", newline="") as f:
            f.write(text)
        print(f"{name}: {text.count(chr(10)) - 1} rows, {len(text.encode())} bytes")


if __name__ == "__main__":
    main()
