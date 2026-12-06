"""Presenter-only: does the hand-written job give the same numbers as the declarative pipeline?

    python3 sessions/04-lakeflow/code-first-job/check_equivalence.py

Standard library only, no Databricks. It replays the three CSV files through a Python model of the
hand-written notebooks, job run by job run and micro-batch by micro-batch:
  02  the six rules (NULL counts as failed), drop vs warn, per-batch quality metrics, idempotent appends
  03  SCD1: newest event per key in the micro-batch, applied only if strictly newer (submitted_at, report_id),
            voids kept as tombstones
      SCD2: rebuilt at the end of every run from ALL silver events: lag() change detection, lead() for valid_to
and compares, after every job run, with
  (a) a model of AUTO CDC that sees every event in sequence order (the logic of scripts/verify_and_simulate.py),
  (b) the figures printed by scripts/verify_and_simulate.py itself (parsed from its output) whenever exactly
      files {1, 2} or {1, 2, 3} have been read: 1150 / 1155 and 1439 / 1446.
Also checks that the three gold SELECTs in 04_gold.py are the pipeline's materialized-view queries, word for word, that
04_gold.py counts the same two gold rules as the pipeline's gold expectations (4 / 3 incomplete store-days), and
that the notebooks only name, and 99_reset only drops, the job's own *_code_first objects (never a schema).
Every scenario is required: any file order, one or many micro-batches, and retries must give the same result.
Exits non-zero if a check fails.
"""
import ast
import csv
import datetime as dt
import importlib.util
import itertools
import os
import re
import subprocess
import sys
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
SESSION = os.path.dirname(HERE)
DATA = os.path.join(SESSION, "data")
TODAY = dt.date.today()
KEYS = ("franchiseID", "report_date", "product")
VALUES = ("report_id", "baked_units", "sold_units", "wasted_units", "supplierID")
FAILED = []


def check(cond, msg, quiet=False):
    if not cond or not quiet:
        print(("PASS  " if cond else "FAIL  ") + msg)
    if not cond:
        FAILED.append(msg)
    return cond


# ---------- input: bronze rows per file, typed like 01 (explicit schema) + 02 (casts) ----------
def load(n):
    rows = []
    with open(os.path.join(DATA, f"inventory_batch_{n}.csv"), newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            rows.append(dict(
                report_id=r["report_id"], franchiseID=int(r["franchiseID"]),
                report_date=dt.date.fromisoformat(r["report_date"]), product=r["product"].strip() or None,
                baked_units=int(r["baked_units"]), sold_units=int(r["sold_units"]), wasted_units=int(r["wasted_units"]),
                supplierID=int(r["supplierID"]),
                submitted_at=dt.datetime.strptime(r["submitted_at"], "%Y-%m-%d %H:%M:%S"),
                operation=r["operation"].strip().upper()))
    return rows


FILES = {n: load(n) for n in (1, 2, 3)}


def ok(fn):  # a rule whose inputs are NULL counts as failed, like coalesce(cond, false) in 02
    def wrapped(r):
        try:
            return bool(fn(r))
        except TypeError:
            return False
    return wrapped


RULES = [  # same order and conditions as 02_silver_quality.py / the pipeline
    ("has_product", "drop", ok(lambda r: r["product"] is not None)),
    ("non_negative_counts", "drop", ok(lambda r: min(r["baked_units"], r["sold_units"], r["wasted_units"]) >= 0)),
    ("waste_within_baked", "drop", ok(lambda r: r["wasted_units"] <= r["baked_units"])),
    ("not_in_future", "drop", ok(lambda r: r["report_date"] <= TODAY)),
    ("known_store", "warn", ok(lambda r: 3000000 <= r["franchiseID"] <= 3000047)),
    ("counts_add_up", "warn", ok(lambda r: r["sold_units"] + r["wasted_units"] <= r["baked_units"])),
]


def passes(r):
    return all(p(r) for _, a, p in RULES if a == "drop")


def key(r):
    return tuple(r[k] for k in KEYS)


def seq(r):  # the hand-written sequence: ORDER BY submitted_at, report_id
    return (r["submitted_at"], r["report_id"])


# ---------- model of the hand-written job ----------
class HandWritten:
    def __init__(self):
        self.silver, self.metrics = [], []
        self.current = {}    # key -> row + is_deleted = silver.inventory_current_with_tombstones_code_first
        self.history = []    # silver.inventory_history_code_first, rebuilt at the end of every run
        self.committed = set()  # (table, batch_id) already appended: txnAppId / txnVersion

    def silver_batch(self, batch_id, bronze_rows):  # 02 · foreachBatch over bronze
        kept = [r for r in bronze_rows if passes(r)]
        if batch_id not in self.committed:  # a retried append is skipped by Delta
            self.committed.add(batch_id)
            self.silver.extend(kept)
            for name, action, p in RULES:
                self.metrics.append(dict(batch_id=batch_id, rule=name, action=action,
                                         failed_records=sum(not p(r) for r in bronze_rows)))
        return kept

    def scd1_batch(self, events):  # 03 · foreachBatch over silver: QUALIFY newest per key, then guarded MERGE
        newest = {}
        for e in events:
            if key(e) not in newest or seq(e) > seq(newest[key(e)]):
                newest[key(e)] = e
        for k, s in newest.items():
            t = self.current.get(k)
            if t is None or seq(s) > seq(t):
                self.current[k] = dict(s, is_deleted=s["operation"] == "DELETE")

    def rebuild_history(self):  # 03 · CREATE OR REPLACE TABLE silver.inventory_history_code_first AS ... over all of silver
        per_key = defaultdict(list)
        for r in self.silver:
            per_key[key(r)].append(r)
        self.history = []
        for evs in per_key.values():
            evs = sorted(evs, key=seq)
            changes = [e for i, e in enumerate(evs)  # lag(): drop an UPSERT that repeats the previous UPSERT exactly
                       if not (i > 0 and e["operation"] == "UPSERT" and evs[i - 1]["operation"] == "UPSERT"
                               and all(e[c] == evs[i - 1][c] for c in VALUES))]  # == on None is null-safe, like <=>
            for i, e in enumerate(changes):  # lead(): valid_to = next change; DELETE closes, adds no version
                if e["operation"] == "UPSERT":
                    self.history.append(dict({c: e[c] for c in KEYS + VALUES}, valid_from=e["submitted_at"],
                                             valid_to=changes[i + 1]["submitted_at"] if i + 1 < len(changes) else None))

    def visible_current(self):  # the view silver.inventory_current_code_first: WHERE NOT is_deleted
        return {k: r for k, r in self.current.items() if not r["is_deleted"]}


# ---------- reference: AUTO CDC sees all events in sequence order ----------
def reference(files):
    bronze = [r for f in sorted(files) for r in FILES[f]]
    silver = [r for r in bronze if passes(r)]
    events = defaultdict(list)
    for r in silver:
        events[key(r)].append(r)
    current, history = {}, []
    for k, evs in events.items():
        evs.sort(key=lambda r: r["submitted_at"])  # SEQUENCE BY submitted_at (no ties in this data, checked below)
        for i, r in enumerate(evs):
            if r["operation"] == "UPSERT":
                end = evs[i + 1]["submitted_at"] if i + 1 < len(evs) else None
                history.append(dict({c: r[c] for c in KEYS + VALUES}, valid_from=r["submitted_at"], valid_to=end))
        if evs[-1]["operation"] == "UPSERT":
            current[k] = evs[-1]
    failed = {n: sum(not p(r) for r in bronze) for n, _, p in RULES}
    return dict(silver=silver, current=current, history=history, failed=failed)


def gold_measures(current):
    """Keys and aggregate measures (baked, sold, wasted, and for store-days products_reported) of the three gold
    tables. The joined name columns are not modelled: they come from the same SQL in both versions (checked word for
    word below)."""
    out = {}
    for name, kf in (("store_day", lambda r: (r["franchiseID"], r["report_date"])),
                     ("product", lambda r: r["product"]), ("supplier", lambda r: r["supplierID"])):
        a = defaultdict(lambda: [0, 0, 0, set()])
        for r in current.values():
            v = a[kf(r)]
            v[0] += r["baked_units"]
            v[1] += r["sold_units"]
            v[2] += r["wasted_units"]
            v[3].add(r["product"])
        out[name] = {k: tuple(v[:3]) + ((len(v[3]),) if name == "store_day" else ()) for k, v in a.items()}
    return out


def round1(x):  # Spark ROUND(x, 1): half up
    return float(Decimal(x).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP))


GOLD_RULES = [  # same names and conditions as 04_gold.py and the pipeline's gold.waste_by_store_day expectations
    ("complete_store_day", "products_reported = 6", lambda b, s, w, n: n == 6),
    ("plausible_waste_rate", "waste_rate_pct BETWEEN 0 AND 15", lambda b, s, w, n: 0 <= round1(100 * w / b) <= 15),
]


def gold_failed(current):  # 04_gold.py: count_if(NOT coalesce(cond, false)) over every store-day, after every rebuild
    sd = gold_measures(current)["store_day"]
    return {name: sum(not p(*v) for v in sd.values()) for name, _, p in GOLD_RULES}


def cur_set(cur):
    return {k: tuple(r[c] for c in VALUES + ("submitted_at",)) for k, r in cur.items()}


def hist_set(hist):
    return sorted(tuple(h[c] for c in KEYS + VALUES) + (h["valid_from"], h["valid_to"]) for h in hist)


# ---------- figures printed by scripts/verify_and_simulate.py ----------
out = subprocess.run([sys.executable, "-I", os.path.join(SESSION, "scripts", "verify_and_simulate.py")],
                     capture_output=True, text=True)
check(out.returncode == 0, "scripts/verify_and_simulate.py runs and passes")
SIM = {}
for label, section in re.findall(r"=== (FIRST RUN|AFTER THE LIVE DROP)[^=]*===\n(.*?)(?=\n===|\Z)", out.stdout, re.S):
    nums = re.search(r"silver.inventory rows: (\d+) \| silver.inventory_current rows: (\d+) \| silver.inventory_history rows: (\d+) "
                     r"\(open versions: (\d+)\)", section)
    tot = re.search(r"total baked=(\d+) sold=(\d+) wasted=(\d+)", section)
    sd = re.search(r"gold.waste_by_store_day rows: (\d+)", section)
    gf = re.search(r"gold expectations failed_records \(full recompute, all store-days\): (\{.*?\})", section)
    SIM[frozenset({1, 2}) if label == "FIRST RUN" else frozenset({1, 2, 3})] = dict(
        silver=int(nums[1]), current=int(nums[2]), history=int(nums[3]), open=int(nums[4]),
        total=tuple(int(x) for x in tot.groups()), store_day=int(sd[1]), gold_failed=ast.literal_eval(gf[1]))
check(len(SIM) == 2, "parsed verify_and_simulate.py figures: " + "; ".join(
    f"files {sorted(k)}: current {v['current']}, history {v['history']} ({v['open']} open), gold rules {v['gold_failed']}"
    for k, v in SIM.items()))

# ---------- static checks ----------
silver_all = [r for f in (1, 2, 3) for r in FILES[f] if passes(r)]
ties = defaultdict(int)
for r in silver_all:
    ties[(key(r), r["submitted_at"])] += 1
check(all(n == 1 for n in ties.values()),
      "no two silver events of the same key share a submitted_at: the (submitted_at, report_id) tie-break "
      "gives the same result as the pipeline's SEQUENCE BY submitted_at")


def normalize(sql):
    # 04_gold.py reads {CURRENT_VIEW} (silver.inventory_current_code_first); the pipeline reads silver.inventory_current.
    return " ".join(sql.replace("{CURRENT_VIEW}", "silver.inventory_current").split())


pipeline_sql = open(os.path.join(SESSION, "pipeline", "inventory_pipeline.sql"), encoding="utf-8").read()
gold_py = open(os.path.join(HERE, "04_gold.py"), encoding="utf-8").read()
for name in ("waste_by_store_day", "waste_by_product", "waste_by_supplier"):
    # An optional constraint list "( CONSTRAINT ... EXPECT (...), ... )" may sit between the name and COMMENT.
    mv = re.search(rf"MATERIALIZED VIEW gold\.{name}(?: \((?:[^()]|\([^()]*\))*\))?\nCOMMENT '[^']*'\nAS (.*?GROUP BY ALL);",
                   pipeline_sql, re.S)
    hw = re.search(rf'"{name}": f"""\n(.*?GROUP BY ALL)"""', gold_py, re.S)
    check(bool(mv and hw) and normalize(mv[1]) == normalize(hw[1]),
          f"04_gold.py {name}: same SELECT as the pipeline's gold.{name} (joins, names, unknown fallbacks, rounding)")
check("CREATE OR REPLACE TABLE {GOLD_SCHEMA}.{name}_code_first" in gold_py,
      "04_gold.py writes gold.<name>_code_first, never the pipeline's gold.<name>")
pipe_rules = re.findall(r"CONSTRAINT (\w+)\s+EXPECT \((.*?)\)[,\n]", re.search(
    r"MATERIALIZED VIEW gold\.waste_by_store_day \((.*?)\n\)\nCOMMENT", pipeline_sql, re.S)[1] + "\n")
py_rules = re.findall(r'\("(\w+)", "([^"]+)"\)', re.search(r"GOLD_RULES = \[(.*?)\]", gold_py, re.S)[1])
check(pipe_rules == py_rules == [(n, c) for n, c, _ in GOLD_RULES],
      f"04_gold.py counts the same gold rules as the pipeline's gold.waste_by_store_day expectations: {py_rules}")
check("count_if(NOT coalesce({cond}, false))" in gold_py and "FROM {GOLD_SCHEMA}.waste_by_store_day_code_first" in gold_py,
      "04_gold.py counts every store-day of gold.waste_by_store_day_code_first that breaks a gold rule (NULL = failed)")


# ---------- code line counts: count_lines.py output == the numbers in the docs ----------
cl = subprocess.run([sys.executable, "-I", os.path.join(HERE, "count_lines.py")], capture_output=True, text=True).stdout
n_sql = int(re.search(r"inventory_pipeline\.sql\s+(\d+)", cl)[1])
n_job = int(re.search(r"the 5 job tasks\s+(\d+)", cl)[1])
n_dep = int(re.search(r"deployable \(\+ YAML\)\s+(\d+)", cl)[1])
DOCS = {
    "code-first-job/README.md": [f"| **{n_sql}** |", f"| **{n_job}** ({n_job / n_sql:.1f}×) |", f"| **{n_dep}** ({n_dep / n_sql:.1f}×) |"],
    "Instructor/slides_outline.md": [f"**{n_sql} lines** of SQL", f"Those {n_sql} lines", f"**{n_sql}** lines of SQL",
                                     f"**{n_job}** lines in 5 hand-wired tasks ({n_job / n_sql:.1f}×); **{n_dep}** with the job definition ({n_dep / n_sql:.1f}×)"],
    "Instructor/00_Lesson_Walkthrough.sql": [f"The {n_sql} lines of SQL", f"{n_sql} lines of SQL", f"{n_job} lines ({n_dep} with the job definition)"],
}
missing = [f"{f}: {t}" for f, ts in DOCS.items() for t in ts if t not in open(os.path.join(SESSION, f), encoding="utf-8").read()]
check(not missing, f"code lines {n_sql} / {n_job} / {n_dep} (count_lines.py) are the numbers in the code-first README, "
      f"the slide outline and the walkthrough: {missing or 'ok'}")


# ---------- names: the job only owns *_code_first objects in the shared bronze / silver / gold schemas ----------
CODE_FIRST = {
    "bronze.inventory_code_first", "silver.inventory_code_first", "silver.quality_metrics_code_first",
    "silver.inventory_current_with_tombstones_code_first", "silver.inventory_current_code_first",
    "silver.inventory_history_code_first", "gold.waste_by_store_day_code_first", "gold.waste_by_product_code_first",
    "gold.waste_by_supplier_code_first", "bronze.checkpoints_code_first",
}
task_src = {f: open(os.path.join(HERE, f), encoding="utf-8").read()
            for f in ("00_setup.py", "01_bronze_autoloader.py", "02_silver_quality.py", "03_cdc_scd1_scd2.py",
                      "04_gold.py", "99_reset.py")}
code = {f: "\n".join(l for l in t.splitlines() if not l.lstrip().startswith("#")) for f, t in task_src.items()}
named = set()
for f, t in code.items():
    named |= set(re.findall(r"\{catalog\}\.((?:bronze|silver|gold)\.\w+)", t))
    named |= {f"{a}.{b}" for a, b in re.findall(r"/Volumes/\{catalog\}/(bronze|silver|gold)/(\w+)", t)}
named |= {f"gold.{n}_code_first" for n in re.findall(r'^    "(waste_by_\w+)": f"""', gold_py, re.M)}
named -= {"bronze.lakeflow_raw"}  # the pipeline's raw volume: the job only reads it
check(named == CODE_FIRST, f"job notebooks name exactly the {len(CODE_FIRST)} *_code_first objects (+ read bronze.lakeflow_raw)"
      + ("" if named == CODE_FIRST else f": extra {sorted(named - CODE_FIRST)}, missing {sorted(CODE_FIRST - named)}"))
check(not any(re.search(r"\bDROP\s+(SCHEMA|DATABASE|CATALOG)\b", t, re.I) for t in code.values()),
      "no job notebook (00-04, 99) drops a schema, database or catalog")
reset = {}
exec(re.search(r"^VIEWS = .*?^VOLUMES = .*?$", task_src["99_reset.py"], re.S | re.M)[0], {}, reset)
check(set(reset["VIEWS"] + reset["TABLES"] + reset["VOLUMES"]) == CODE_FIRST,
      "99_reset.py drops exactly the *_code_first tables, view and checkpoint volume, one by one")
check(re.findall(r'spark\.sql\(f?"([^"]*)"', code["99_reset.py"]) == ["DROP {kind} IF EXISTS {catalog}.{name}"],
      "99_reset.py runs no other SQL than DROP {VIEW|TABLE|VOLUME} IF EXISTS on that list")

# Every write of every notebook, resolved from the code (spark.sql / session.sql strings, saveAsTable, toTable,
# insertInto, DeltaTable.forName, checkpoint locations, file writes): see ../scripts/ownership_guard.py.
sys.dont_write_bytecode = True  # no scripts/__pycache__ from loading the guard
_spec = importlib.util.spec_from_file_location("ownership_guard", os.path.join(SESSION, "scripts", "ownership_guard.py"))
guard = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(guard)
check(not guard.self_test(), f"ownership guard self-test: every known bypass is flagged ({guard.self_test() or 'ok'})")
writes = {f: guard.python_writes(t) for f, t in task_src.items()}
bad = sum((guard.violations(w, CODE_FIRST, {"bronze", "silver", "gold"},
                            ["/Volumes/{catalog}/bronze/checkpoints_code_first/"], f) for f, w in writes.items()), [])
check(not bad, f"every write in 00-04 and 99 resolves to a *_code_first object or bronze/checkpoints_code_first "
      f"({sum(map(len, writes.values()))} writes): {bad or 'none'}")
written = {t.split(".", 1)[1] for w in writes.values() for k, _, t, _ in w if k == "table"}
check(written == CODE_FIRST, "the job writes all 10 *_code_first objects (each resolved from the code)")


# ---------- scenarios ----------
def run_scenario(name, runs):
    """runs: list of job runs; a run is a list of steps; a step is a micro-batch [(file, slice), ...] or
    ("retry", batch_id): the task fails after committing that micro-batch and the job runs it again."""
    m, log, files_read, all_ok = HandWritten(), [], set(), True
    for n, steps in enumerate(runs, start=1):
        for step in steps:
            if step[0] == "retry":
                m.silver_batch(step[1], log[step[1]])  # skipped: already committed
                m.scd1_batch([r for r in log[step[1]] if passes(r)])  # the MERGE runs again
                m.rebuild_history()
            else:
                rows = [r for f, sl in step for r in FILES[f][sl]]
                log.append(rows)
                kept = m.silver_batch(len(log) - 1, rows)
                m.scd1_batch(kept)
                for f, sl in step:
                    if sl == ALL or sl.stop >= len(FILES[f]):
                        files_read.add(f)
        m.rebuild_history()
        ref = reference(files_read)
        cur = m.visible_current()
        t = tuple(sum(r[c] for r in cur.values()) for c in ("baked_units", "sold_units", "wasted_units"))
        got = dict(silver=len(m.silver), current=len(cur), history=len(m.history),
                   open=sum(h["valid_to"] is None for h in m.history), total=t,
                   store_day=len(gold_measures(cur)["store_day"]), gold_failed=gold_failed(cur))
        failed = defaultdict(int)
        for x in m.metrics:
            failed[x["rule"]] += x["failed_records"]
        label = f"{name} · run {n} (files read: {sorted(files_read)})"
        results = [
            check(cur_set(cur) == cur_set(ref["current"]), f"{label}: inventory_current row by row", quiet=True),
            check(hist_set(m.history) == hist_set(ref["history"]), f"{label}: inventory_history version by version", quiet=True),
            check(gold_measures(cur) == gold_measures(ref["current"]), f"{label}: gold keys + measures", quiet=True),
            check(gold_failed(cur) == gold_failed(ref["current"]), f"{label}: gold rule counts", quiet=True),
            check(dict(failed) == ref["failed"], f"{label}: quality_metrics totals", quiet=True),
        ]
        if frozenset(files_read) in SIM:
            results.append(check(got == SIM[frozenset(files_read)], f"{label}: equals verify_and_simulate.py {got}", quiet=True))
        all_ok &= all(results)
        print(f"{'PASS' if all(results) else 'FAIL'}  {label}: current {got['current']}, history {got['history']} "
              f"({got['open']} open), store-days {got['store_day']} (incomplete {got['gold_failed']['complete_store_day']}), tombstones {sum(r['is_deleted'] for r in m.current.values())}"
              + ("  = pipeline" if frozenset(files_read) in SIM and all(results) else ""))
    return all_ok


ALL = slice(None)


def whole(*fs):
    return [(f, ALL) for f in fs]


def chunks(f, size):
    return [[(f, slice(i, i + size))] for i in range(0, len(FILES[f]), size)]


print("\nHand-written job vs declarative pipeline (every scenario must match):")
scenarios = []
# The session: files 1 and 2 are in the volume for the first run, in either order, then the live drop.
scenarios.append(("session 1+2 in one micro-batch, then 3", [[whole(1, 2)], [whole(3)]]))
scenarios.append(("session 2+1 in one micro-batch, then 3", [[whole(2, 1)], [whole(3)]]))
# Every file order, one file per micro-batch, one job run per file (e.g. the file-arrival trigger).
for order in itertools.permutations((1, 2, 3)):
    scenarios.append((f"order {'-'.join(map(str, order))}, a run per file", [[whole(f)] for f in order]))
# The orders asked for by the review, as one run with one micro-batch per file.
for order in ((1, 2, 3), (2, 1, 3), (3, 2, 1), (2, 3, 1)):
    scenarios.append((f"order {'-'.join(map(str, order))}, one run, a micro-batch per file", [[whole(f) for f in order]]))
# Small micro-batches (97 rows): keys and corrections split across batches, in two orders.
scenarios.append(("97-row micro-batches, order 1-2-3", [sum((chunks(f, 97) for f in (1, 2)), []), chunks(3, 97)]))
scenarios.append(("97-row micro-batches, order 3-2-1", [chunks(3, 97), sum((chunks(f, 97) for f in (2, 1)), [])]))
# Retries: every micro-batch runs twice (task retry after the commit), also out of order.
scenarios.append(("retries, order 1-2-3", [[whole(1), ("retry", 0), whole(2), ("retry", 1), ("retry", 0)],
                                           [whole(3), ("retry", 2)]]))
scenarios.append(("retries, order 2-3-1", [[whole(2), ("retry", 0)], [whole(3), ("retry", 1), ("retry", 0)],
                                           [whole(1), ("retry", 2)]]))
passed = sum(run_scenario(n, r) for n, r in scenarios)
check(passed == len(scenarios), f"{passed} of {len(scenarios)} scenarios match the pipeline in every run")

# The story key after all three files.
m = HandWritten()
for f in (3, 1, 2):
    m.scd1_batch(m.silver_batch(f, FILES[f]))
m.rebuild_history()
story = sorted((h for h in m.history if key(h) == (3000001, dt.date(2026, 11, 24), "Golden Gate Ginger")),
               key=lambda h: h["valid_from"])
check([h["report_id"] for h in story] == ["R000295", "R001156", "R001449"] and story[-1]["valid_to"] is None,
      "story key (files read 3, 1, 2) has 3 versions R000295 → R001156 → R001449, the last one open")

print("\nALL CHECKS PASSED" if not FAILED else f"\n{len(FAILED)} CHECK(S) FAILED")
sys.exit(1 if FAILED else 0)
