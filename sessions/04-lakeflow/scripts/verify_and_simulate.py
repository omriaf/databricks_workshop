"""Presenter-only checks for the Session 4 data (standard library only, no Databricks needed).

    python3 sessions/04-lakeflow/scripts/verify_and_simulate.py

1. Determinism: runs the generator twice and compares every byte with data/*.csv.
2. The catch-up cell in 01_Setup_and_Catch_Up.sql holds exactly the same generator code.
3. The CSVs parse, have the expected row counts, and every deliberate dirty case is present.
4. Simulates the pipeline (silver expectations + AUTO CDC SCD1/SCD2 + gold) to print the
   expected numbers used in the notebooks, after the first run (batches 1+2) and after batch 3.
Exits non-zero if any check fails.
"""
import csv
import datetime as dt
import os
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
SESSION = os.path.dirname(HERE)
DATA = os.path.join(SESSION, "data")
REPO = os.path.dirname(os.path.dirname(SESSION))
GEN = os.path.join(HERE, "generate_inventory_data.py")
SETUP = os.path.join(SESSION, "01_Setup_and_Catch_Up.sql")
FILES = [f"inventory_batch_{b}.csv" for b in (1, 2, 3)]
BEGIN, END = "# --- BEGIN SHARED GENERATOR ---", "# --- END SHARED GENERATOR ---"


def check(cond, msg):
    print(("PASS  " if cond else "FAIL  ") + msg)
    if not cond:
        check.failed = True


check.failed = False


def shared_block(lines, begin=BEGIN, end=END):
    text = "\n".join(lines)
    return text[text.index(begin): text.index(end) + len(end)]


def magic_lines(path):
    out = []
    for line in open(path, encoding="utf-8").read().splitlines():
        if line.startswith("-- MAGIC "):
            out.append(line[len("-- MAGIC "):])
        elif line == "-- MAGIC":
            out.append("")
    return out


# 1 · determinism -----------------------------------------------------------------------
runs = []
for _ in range(2):
    d = tempfile.mkdtemp()
    subprocess.run([sys.executable, "-I", GEN, d], check=True, capture_output=True)
    runs.append({f: open(os.path.join(d, f), "rb").read() for f in FILES})
committed = {f: open(os.path.join(DATA, f), "rb").read() for f in FILES}
check(runs[0] == runs[1], "generator output is identical across two runs")
check(runs[0] == committed, "generator output is byte-identical to the committed data/*.csv")
for f in FILES:
    check(len(committed[f]) < 200_000, f"{f} is {len(committed[f]):,} bytes (< 200 KB)")

# 2 · notebook cell == script -------------------------------------------------------------
script_block = shared_block(open(GEN, encoding="utf-8").read().splitlines())
check(shared_block(magic_lines(SETUP)) == script_block, "catch-up cell in 01_Setup_and_Catch_Up.sql has the same generator code")
FB, FE = "# --- BEGIN FIND CATALOG ---", "# --- END FIND CATALOG ---"
find_02 = shared_block(magic_lines(os.path.join(SESSION, "02_Explore_Schedule_and_Homework.sql")), FB, FE)
find_sol = shared_block(magic_lines(os.path.join(SESSION, "Instructor", "homework_SOLUTION.sql")), FB, FE)
check(find_02 == find_sol, "find-catalog cell is identical in notebook 02 and Instructor/homework_SOLUTION.sql")
for f in ["README.md", "01_Setup_and_Catch_Up.sql", "02_Explore_Schedule_and_Homework.sql", "pipeline/inventory_pipeline.sql",
          "Instructor/00_Lesson_Walkthrough.sql", "Instructor/homework_SOLUTION.sql"]:
    text = open(os.path.join(SESSION, f), encoding="utf-8").read()
    check("github.com/omriaf" not in text and "raw.githubusercontent" not in text,
          f"{f} has no branch-bound GitHub links")
# Dollar-sign SQL parameters ($param / ${param}) are deprecated: use :param / IDENTIFIER(:param).
# The only allowed ${...} is the bundle variable ${var.catalog} in code-first-job/job_definition.yaml (DABs, not SQL).
DOLLAR = re.compile(r"\$\{?[A-Za-z_]")
dollar_hits = []
for root, _, names in os.walk(SESSION):
    for n in names:
        if not n.endswith((".sql", ".py", ".md", ".yaml", ".yml")):
            continue
        p = os.path.join(root, n)
        if os.path.abspath(p) == os.path.abspath(__file__):
            continue  # this checker spells the pattern out
        for i, line in enumerate(open(p, encoding="utf-8"), 1):
            for m in DOLLAR.finditer(line):
                if n.endswith((".yaml", ".yml")) and line.startswith("${var.", m.start()):
                    continue
                dollar_hits.append(f"{os.path.relpath(p, SESSION)}:{i}")
check(not dollar_hits, f"no dollar-sign SQL parameters left ({dollar_hits or 'none'})")
pipeline_sql = open(os.path.join(SESSION, "pipeline", "inventory_pipeline.sql"), encoding="utf-8").read()
check("read_files(:source_path," in pipeline_sql, "pipeline reads the volume with the :source_path parameter marker")

# 3 · parse + dirty cases -------------------------------------------------------------------
batches = {}
for b, f in enumerate(FILES, start=1):
    with open(os.path.join(DATA, f), newline="", encoding="utf-8") as fh:
        batches[b] = list(csv.DictReader(fh))
check([len(batches[b]) for b in (1, 2, 3)] == [578, 582, 291], f"row counts per batch: {[len(batches[b]) for b in (1, 2, 3)]}")
allrows = [dict(r, batch=b) for b in (1, 2, 3) for r in batches[b]]
check(len({r["report_id"] for r in allrows}) == len(allrows), "report_id is unique across all batches")
for r in allrows:  # types parse like the silver CASTs
    r["franchiseID"], r["supplierID"] = int(r["franchiseID"]), int(r["supplierID"])
    for c in ("baked_units", "sold_units", "wasted_units"):
        r[c] = int(r[c])
    r["report_date"] = dt.date.fromisoformat(r["report_date"])
    r["submitted_at"] = dt.datetime.strptime(r["submitted_at"], "%Y-%m-%d %H:%M:%S")
    r["product"] = r["product"].strip() or None

TODAY = dt.date.today()
RULES = {  # name: (predicate, action) — same as pipeline/inventory_pipeline.sql
    "has_product": (lambda r: r["product"] is not None, "drop"),
    "non_negative_counts": (lambda r: min(r["baked_units"], r["sold_units"], r["wasted_units"]) >= 0, "drop"),
    "waste_within_baked": (lambda r: r["wasted_units"] <= r["baked_units"], "drop"),
    "not_in_future": (lambda r: r["report_date"] <= TODAY, "drop"),
    "known_store": (lambda r: 3000000 <= r["franchiseID"] <= 3000047, "warn"),
    "counts_add_up": (lambda r: r["sold_units"] + r["wasted_units"] <= r["baked_units"], "warn"),
}
HOMEWORK_RULE = ("known_supplier", lambda r: 4000000 <= r["supplierID"] <= 4000026)

print("\nDirty rows (rule → report_id, batch, key):")
for name, (pred, action) in list(RULES.items()) + [(HOMEWORK_RULE[0], (HOMEWORK_RULE[1], "homework"))]:
    bad = [r for r in allrows if not pred(r)]
    check(len(bad) >= 1, f"{name} ({action}) is violated by {len(bad)} row(s)")
    for r in bad:
        print(f"      {r['report_id']} b{r['batch']} {r['franchiseID']} {r['report_date']} {r['product']} "
              f"baked={r['baked_units']} sold={r['sold_units']} wasted={r['wasted_units']} supplier={r['supplierID']}")
check(sum(r["operation"] == "DELETE" for r in allrows) == 1, "exactly one DELETE (void)")

STORES = {int(r["franchiseID"]): r for r in csv.DictReader(open(os.path.join(
    REPO, "sessions/01-getting-started/additional-practice/data/bakehouse_stores.csv"), encoding="utf-8"))}
SUPPLIERS = {int(r["supplierID"]): r for r in csv.DictReader(open(os.path.join(
    REPO, "sessions/01-getting-started/data/bakehouse_suppliers.csv"), encoding="utf-8"))}


def rnd(x, places=1):
    return float(Decimal(x).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP))


# 4 · simulate ----------------------------------------------------------------------------
def simulate(upto, extra_rule=False):
    bronze = [r for r in allrows if r["batch"] <= upto]
    rules = dict(RULES)
    if extra_rule:
        rules[HOMEWORK_RULE[0]] = (HOMEWORK_RULE[1], "warn")
    failed = {n: sum(not p(r) for r in bronze) for n, (p, _) in rules.items()}
    silver = [r for r in bronze if all(p(r) for p, a in rules.values() if a == "drop")]
    events = defaultdict(list)
    for r in silver:
        events[(r["franchiseID"], r["report_date"], r["product"])].append(r)
    current, history = {}, []
    for key, evs in events.items():
        evs.sort(key=lambda r: r["submitted_at"])
        for i, r in enumerate(evs):
            if r["operation"] == "UPSERT":
                end = evs[i + 1]["submitted_at"] if i + 1 < len(evs) else None
                history.append(dict(r, __START_AT=r["submitted_at"], __END_AT=end))
        if evs[-1]["operation"] == "UPSERT":
            current[key] = evs[-1]
    return dict(bronze=bronze, silver=silver, failed=failed, current=current, history=history)


def agg(rows, keyf):
    out = defaultdict(lambda: [0, 0, 0])
    for r in rows:
        a = out[keyf(r)]
        a[0] += r["baked_units"]; a[1] += r["sold_units"]; a[2] += r["wasted_units"]
    return out


STORY = (3000001, dt.date(2026, 11, 24), "Golden Gate Ginger")
for label, upto in (("FIRST RUN (batches 1 + 2)", 2), ("AFTER THE LIVE DROP (batch 3)", 3)):
    s = simulate(upto)
    cur = list(s["current"].values())
    print(f"\n=== {label} ===")
    print(f"bronze_inventory rows: {len(s['bronze'])} | silver_inventory rows: {len(s['silver'])} "
          f"| inventory_current rows: {len(cur)} | inventory_history rows: {len(s['history'])} "
          f"(open versions: {sum(h['__END_AT'] is None for h in s['history'])})")
    print("expectation failed_records (cumulative):", s["failed"])
    if upto == 3:  # batch 3 alone (incremental update)
        print("batch 3 alone → bronze rows:", len(batches[3]))
    print("story key versions (Tokyo Treats 2026-11-24 Golden Gate Ginger):")
    for h in sorted((h for h in s["history"] if (h["franchiseID"], h["report_date"], h["product"]) == STORY),
                    key=lambda h: h["__START_AT"]):
        print(f"   {h['report_id']} sold={h['sold_units']} wasted={h['wasted_units']} start={h['__START_AT']} end={h['__END_AT']}")
    t = agg(cur, lambda r: 0)[0]
    print(f"total baked={t[0]} sold={t[1]} wasted={t[2]} waste_rate_pct={rnd(100 * t[2] / t[0])}")
    print("gold_waste_by_product:")
    for p, (b, so, w) in sorted(agg(cur, lambda r: r["product"]).items(), key=lambda kv: -kv[1][2] / kv[1][0]):
        print(f"   {p:24s} baked={b} sold={so} wasted={w} waste_rate_pct={rnd(100 * w / b)}")
    print("gold_waste_by_supplier:")
    for sid, (b, so, w) in sorted(agg(cur, lambda r: r["supplierID"]).items()):
        name = SUPPLIERS.get(sid, {}).get("name", "Unknown supplier")
        print(f"   {sid} {name:18s} baked={b} wasted={w} waste_rate_pct={rnd(100 * w / b)}")
    sd = agg(cur, lambda r: (r["franchiseID"], r["report_date"]))
    print(f"gold_waste_by_store_day rows: {len(sd)}")
    for k in [(3000001, dt.date(2026, 11, 24)), (3000048, dt.date(2026, 11, 23))]:
        b, so, w = sd[k]
        print(f"   {k[0]} {STORES.get(k[0], {}).get('name', 'Unknown store')} {k[1]} baked={b} sold={so} wasted={w} waste_rate_pct={rnd(100 * w / b)}")
    worst = sorted(sd.items(), key=lambda kv: (-kv[1][2] / kv[1][0], kv[0]))[:3]
    print("   top 3 store-days by waste rate:",
          [(k[0], STORES.get(k[0], {}).get("name", "Unknown store"), str(k[1]), rnd(100 * v[2] / v[0])) for k, v in worst])

# Homework ------------------------------------------------------------------------------------
print("\n=== HOMEWORK (all 3 batches) ===")
hw = simulate(3, extra_rule=True)
print("Task 1 · known_supplier failed_records after a normal update with no new files: 0")
print(f"Task 1 · known_supplier failed_records after Full refresh all: {hw['failed']['known_supplier']}")
print(f"         (rows evaluated: {len(hw['bronze'])}; silver rows unchanged: {len(hw['silver'])})")
city = agg(list(hw["current"].values()),
           lambda r: (STORES[r["franchiseID"]]["city"], STORES[r["franchiseID"]]["country"]) if r["franchiseID"] in STORES else ("Unknown store", None))
rows = sorted(((rnd(100 * so / b), c, n, b, so) for (c, n), (b, so, w) in city.items()), key=lambda x: (-x[0], x[1]))
print(f"Task 2 · gold_sell_through_by_city rows: {len(rows)}")
for r in rows[:3] + [x for x in rows if x[1] in ("Seattle", "Tokyo")] + rows[-1:]:
    print(f"   {r[1]:16s} {str(r[2]):10s} baked={r[3]} sold={r[4]} sell_through_pct={r[0]}")

versions = defaultdict(list)
for h in hw["history"]:
    versions[(h["franchiseID"], h["report_date"], h["product"])].append(h)
multi = sorted(k for k, v in versions.items() if len(v) > 1)
voided = sorted(k for k, v in versions.items() if all(h["__END_AT"] is not None for h in v))
print(f"Task 3 · keys with more than one version: {len(multi)} -> {[(k[0], str(k[1]), k[2], len(versions[k])) for k in multi]}")
print(f"Task 3 · keys with no open version (voided): {[(k[0], str(k[1]), k[2]) for k in voided]}")

print("\nALL CHECKS PASSED" if not check.failed else "\nSOME CHECKS FAILED")
sys.exit(1 if check.failed else 0)
