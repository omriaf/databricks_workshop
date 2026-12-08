"""Presenter-only checks for the Session 4 data (standard library only, no Databricks needed).

    python3 sessions/04-lakeflow/scripts/verify_and_simulate.py

1. Determinism: runs the generator twice and compares every byte with data/*.csv.
2. The catch-up cell in 01_Setup_and_Catch_Up.sql holds exactly the same generator code.
3. The CSVs parse, have the expected row counts, and every deliberate dirty case is present.
4. Simulates the pipeline (silver expectations + AUTO CDC SCD1/SCD2 + gold + the gold expectations) to print the
   expected numbers used in the notebooks, after the first run (batches 1+2) and after batch 3.
5. The waste-alert job task (03_Waste_Alert.sql): expected alert rows at both stages and both If/else branches;
   the job spec Instructor/inventory_job.yaml (task keys, depends_on, outcome) and 04_lakeflow_waste_dashboard.lvdash.json.
Exits non-zero if any check fails.
"""
import ast
import csv
import datetime as dt
import importlib.util
import json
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
find_03 = shared_block(magic_lines(os.path.join(SESSION, "03_Waste_Alert.sql")), FB, FE)
check(find_02 == find_03, "find-catalog cell is identical in notebook 02 and 03_Waste_Alert.sql")
for f in ["README.md", "01_Setup_and_Catch_Up.sql", "02_Explore_Schedule_and_Homework.sql", "03_Waste_Alert.sql",
          "04_lakeflow_waste_dashboard.lvdash.json", "pipeline/inventory_pipeline.sql", "Instructor/00_Lesson_Walkthrough.sql",
          "Instructor/homework_SOLUTION.sql", "Instructor/inventory_job.yaml", "Instructor/slides_outline.md",
          "Instructor/genie_code_prompts.md", "code-first-job/README.md"]:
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
# 2a · lesson timing: the walkthrough's overview table and step headers run 0 → 45 min without gaps ------------
WALK = magic_lines(os.path.join(SESSION, "Instructor", "00_Lesson_Walkthrough.sql"))
table = [(int(m[1]), int(m[2]), int(m[3])) for m in (re.match(r"\| (\d+)-(\d+) \| (\d+) ·", l) for l in WALK) if m]
heads = [(int(m[3]), int(m[4]), int(m[1])) for m in (re.match(r"## Step (\d+) · (.*) \((\d+)-(\d+) min\)$", l) for l in WALK) if m]


def contiguous(spans):
    return bool(spans) and spans[0][0] == 0 and spans[-1][1] == 45 and all(a[1] == b[0] for a, b in zip(spans, spans[1:])) \
        and all(a < b for a, b, _ in spans) and [n for _, _, n in spans] == list(range(1, len(spans) + 1))


check(contiguous(table), f"walkthrough timing table: steps 1-{len(table)} contiguous from 0 to 45 min {[(a, b) for a, b, _ in table]}")
check(contiguous(heads), f"walkthrough step headers: contiguous from 0 to 45 min {[(a, b) for a, b, _ in heads]}")
check(table == heads, "walkthrough timing table and step headers agree")
# "(... about N min ...)" sub-timings on the bold sub-headings inside a step add up to the step's length
sub_ok, step = True, None
sums = defaultdict(float)
for l in WALK:
    m = re.match(r"## Step (\d+) · .* \((\d+)-(\d+) min\)$", l)
    if m:
        step = (int(m[1]), int(m[3]) - int(m[2]))
    elif l.startswith("## "):
        step = None
    elif step and l.startswith("**"):
        t = re.search(r"\(.*?about (\d+(?:\.\d+)?) min", l)
        if t:
            sums[step] += float(t[1])
for (n, length), total in sorted(sums.items()):
    sub_ok &= abs(total - length) < 1e-9
    print(f"      Step {n}: sub-timings {total:g} of {length} min")
check(sub_ok, "walkthrough sub-timings ('about N min') add up to each step's length")
# 2b · names: only Session 4's own objects, in the shared bronze / silver / gold schemas -------------------
# Session 2/3 own these tables in the same schemas. Nothing in this folder may create, replace, write or drop them.
PROTECTED = re.compile(r"\b(bronze\.transactions|silver\.transactions|gold\.sales\w*|gold\.store_details|gold\.customer_\w+)\b", re.I)
PIPELINE_TABLES = {"bronze.inventory", "silver.inventory", "silver.inventory_current", "silver.inventory_history",
                   "gold.waste_by_store_day", "gold.waste_by_product", "gold.waste_by_supplier"}
ALLOWED_SQL_TARGETS = PIPELINE_TABLES | {"gold.sell_through_by_city",  # homework MV (added to the pipeline)
                                         "gold.waste_alerts",          # 03 creates + writes it; optional 01 pre-creates it
                                         "bronze.lakeflow_raw"}        # the raw landing volume
WRITE = re.compile(r"\b(?:CREATE(?:\s+OR\s+(?:REFRESH|REPLACE))?(?:\s+TEMPORARY)?\s+(?:STREAMING\s+TABLE|MATERIALIZED\s+VIEW|TABLE|VIEW|VOLUME)"
                   r"(?:\s+IF\s+NOT\s+EXISTS)?|AUTO\s+CDC\s+INTO|INSERT\s+(?:INTO|OVERWRITE)(?:\s+TABLE)?|MERGE\s+INTO"
                   r"|DROP\s+(?:TABLE|VIEW|MATERIALIZED\s+VIEW|VOLUME)(?:\s+IF\s+EXISTS)?|TRUNCATE\s+TABLE|ALTER\s+(?:TABLE|VIEW)"
                   r"|DELETE\s+FROM)\s+([`\w.{}]+)|\bUPDATE\s+([`\w.{}]+)\s+SET\b")  # SQL keywords are upper case here
LIVE_HISTORY = os.path.join("Instructor", "live_validation.md")  # dated history: keeps the old names on purpose


def session_files(exts):
    for root, _, names in os.walk(SESSION):
        for n in sorted(names):
            p = os.path.join(root, n)
            if n.endswith(exts) and os.path.abspath(p) != os.path.abspath(__file__) \
                    and os.path.relpath(p, SESSION) != LIVE_HISTORY and "/data" not in os.path.relpath(p, SESSION):
                yield p


def code_text(path):
    """The executable lines of a file: SQL outside comments, the %python cells of a SQL notebook, Python outside
    comments, every line of YAML/JSON that is not a comment. Markdown (and # MAGIC markdown) is prose, not code."""
    out, py_cell = [], False
    for raw in open(path, encoding="utf-8").read().splitlines():
        line = raw.strip()
        if path.endswith(".sql"):
            if line.startswith("-- COMMAND"):
                py_cell = False
            elif line.startswith("-- MAGIC"):
                body = line[len("-- MAGIC"):].strip()
                py_cell = py_cell or body == "%python"  # a %skip line before %python keeps the cell code: it can be un-skipped
                if py_cell and body and not body.startswith(("#", "%")):
                    out.append(body)
            elif line and not line.startswith("--"):
                out.append(line)
        elif path.endswith(".py"):
            if line and not line.startswith("#"):
                out.append(line)
        elif path.endswith((".yaml", ".yml", ".json")):
            if line and not line.startswith("#"):
                out.append(line)
    return "\n".join(out)


bad_protected, bad_drop_schema, bad_schema_create = [], [], []
for p in session_files((".sql", ".py", ".yaml", ".yml", ".json")):
    rel, code = os.path.relpath(p, SESSION), code_text(p)
    if PROTECTED.search(code):
        bad_protected.append(rel)
    if re.search(r"\bDROP\s+(SCHEMA|DATABASE|CATALOG)\b", code, re.I):
        bad_drop_schema.append(rel)
    for m in re.finditer(r"\bCREATE\s+(OR\s+REPLACE\s+)?(SCHEMA|DATABASE)\b(\s+IF\s+NOT\s+EXISTS)?", code, re.I):
        if m.group(1) or not m.group(3):
            bad_schema_create.append(rel)
check(not bad_protected, "no code in this folder names Session 2/3's tables (bronze.transactions, silver.transactions, "
      f"gold.sales*, gold.store_details, gold.customer_*): {bad_protected or 'none'}")
check(not bad_drop_schema, f"no code in this folder drops a schema, database or catalog: {bad_drop_schema or 'none'}")
check(not bad_schema_create, f"every CREATE SCHEMA is IF NOT EXISTS (never OR REPLACE): {bad_schema_create or 'none'}")

pipe_code = code_text(os.path.join(SESSION, "pipeline", "inventory_pipeline.sql"))
created = re.findall(r"\bCREATE\s+OR\s+REFRESH\s+(?:STREAMING\s+TABLE|MATERIALIZED\s+VIEW)\s+([\w.]+)", pipe_code, re.I)
cdc_targets = re.findall(r"\bAUTO\s+CDC\s+INTO\s+([\w.]+)", pipe_code, re.I)
check(sorted(created) == sorted(PIPELINE_TABLES),
      f"pipeline SQL creates exactly the {len(PIPELINE_TABLES)} allowed schema-qualified names, once each: {sorted(created)}")
check(sorted(cdc_targets) == ["silver.inventory_current", "silver.inventory_history"],
      f"pipeline SQL: exactly two AUTO CDC flows, one into silver.inventory_current and one into silver.inventory_history: "
      f"{sorted(cdc_targets)}")
check(not re.search(r"\bUSE\s+(CATALOG|SCHEMA)\b|\b\w+\.(bronze|silver|gold)\.\w+", pipe_code, re.I),
      "pipeline SQL: no USE CATALOG / USE SCHEMA, no hardcoded catalog (uses the pipeline's default catalog)")
bad_targets = []
for p in session_files((".sql",)):
    text = "\n".join(l.strip()[len("-- MAGIC"):].strip() if l.strip().startswith("-- MAGIC") else l
                     for l in open(p, encoding="utf-8").read().splitlines())  # incl. SQL shown in markdown
    for m in WRITE.finditer(text):
        name = re.sub(r"^`?\{?\w*catalog\w*\}?`?\.", "", m.group(1) or m.group(2)).strip("`.")
        if name.lower() not in ALLOWED_SQL_TARGETS:
            bad_targets.append(f"{os.path.relpath(p, SESSION)}: {m.group(0)}")
check(not bad_targets, f"every SQL notebook writes only Session 4's own names: {bad_targets or 'none'}")
# The Python side of the notebooks (%python cells of the SQL notebooks, and any .py notebook outside code-first-job,
# which check_equivalence.py guards): every spark.sql / saveAsTable / toTable / checkpoint / file write must resolve
# to a Session 4 name or path. See scripts/ownership_guard.py.
sys.dont_write_bytecode = True  # no scripts/__pycache__ from loading the guard
_spec = importlib.util.spec_from_file_location("ownership_guard", os.path.join(HERE, "ownership_guard.py"))
guard = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(guard)
check(not guard.self_test(), f"ownership guard self-test: every known bypass is flagged ({guard.self_test() or 'ok'})")
# The one write whose target the guard cannot resolve: the catch-up cell's open(f"{VOLUME}/{name}", "w") in notebook 01.
# It is allowed only because of what we prove here: write_files() skips every name not in its `names` argument
# before it opens the file, and every write_files(...) call passes a literal list of the 3 batch file names.
CATCH_UP_WRITE = ("open(write)", "/Volumes/{catalog}/bronze/lakeflow_raw/{?}")
_tree = ast.parse(guard.sql_notebook_python(SETUP))
_wf = [n for n in ast.walk(_tree) if isinstance(n, ast.FunctionDef) and n.name == "write_files"]
_loop = _wf[0].body[0] if _wf and isinstance(_wf[0].body[0], ast.For) else None
_guard_first = bool(_loop) and any(
    isinstance(st, ast.If) and ast.unparse(st.test) == "name not in names" and isinstance(st.body[0], ast.Continue)
    for st in _loop.body[: [i for i, st in enumerate(_loop.body) if isinstance(st, ast.With)][0]]) \
    if _loop and any(isinstance(st, ast.With) for st in _loop.body) else False
_calls = [n for n in ast.walk(_tree) if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "write_files"]
_names = [ast.literal_eval(c.args[0]) if c.args and isinstance(c.args[0], ast.List) else None for c in _calls]
check(len(_wf) == 1 and _guard_first and _calls and all(isinstance(n, list) and set(n) <= set(FILES) for n in _names),
      f"catch-up cell: the only unresolved file write is limited to the 3 batch files ({_names})")
# %skip: Run all passes over the catch-up and live-drop cells of notebook 01, so neither writes files behind the
# attendee's back. %skip must be the first line of the cell, then %python (skip_cells() raises otherwise). The markdown
# before each one tells the attendee how to un-skip it. Skipped cells stay in the guard's source above.
skips = {}
for p in session_files((".sql",)):
    try:
        found = guard.skip_cells(p)
    except ValueError as e:
        found = [("misplaced", str(e))]
    if found:
        skips[os.path.relpath(p, SESSION)] = found
_setup_cells = open(SETUP, encoding="utf-8").read().split("-- COMMAND ----------")
_skipped_heads = [_setup_cells[i].strip().splitlines()[2] if i != "misplaced" else None for i, _ in skips.get("01_Setup_and_Catch_Up.sql", [])]
check(set(skips) == {"01_Setup_and_Catch_Up.sql"}
      and [lang for _, lang in skips["01_Setup_and_Catch_Up.sql"]] == ["%python", "%python"]
      and [h.split("·")[0].strip() for h in _skipped_heads] == ["-- MAGIC # CATCH-UP", "-- MAGIC # LIVE DROP"],
      f"%skip (first line, then %python) only on the catch-up and live-drop cells of notebook 01: {skips or 'none'}")
_unskip_ok = [("delete" in _setup_cells[i - 1] and "`%skip`" in _setup_cells[i - 1] and "**Run**" in _setup_cells[i - 1])
              for i, _ in skips.get("01_Setup_and_Catch_Up.sql", []) if i != "misplaced"]
check(len(_unskip_ok) == 2 and all(_unskip_ok), "the markdown before each %skip cell says: delete `%skip`, then click **Run**")
py_bad, py_writes = [], 0
for p in session_files((".sql", ".py")):
    rel = os.path.relpath(p, SESSION)
    if p.endswith(".py") and (rel.startswith(("code-first-job", "scripts")) or
                              not open(p, encoding="utf-8").read().startswith("# Databricks notebook source")):
        continue
    src = guard.sql_notebook_python(p) if p.endswith(".sql") else guard.py_notebook(p)
    writes = guard.python_writes(src)
    py_writes += len(writes)
    py_bad += guard.violations(writes, ALLOWED_SQL_TARGETS, {"bronze", "silver", "gold"},
                               ["/Volumes/{catalog}/bronze/lakeflow_raw/"], rel,
                               allowed_unresolved={CATCH_UP_WRITE} if p == SETUP else ())
check(not py_bad, f"Python cells of the notebooks write only Session 4 names / bronze.lakeflow_raw "
      f"({py_writes} writes found): {py_bad or 'none'}")
check(not re.search(r"session4", "".join(open(p, encoding="utf-8").read() for p in session_files(
          (".sql", ".py", ".yaml", ".yml", ".json")))),
      "no 'session4' object names left in code, notebooks, YAML or JSON (only the 'Session 4' prose title)")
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
# Gold business rules on gold.waste_by_store_day (warn), evaluated on each store-day of the aggregate:
# name: (condition as written in the pipeline, predicate on a store-day dict)
GOLD_RULES = {
    "complete_store_day": ("products_reported = 6", lambda d: d["products_reported"] == 6),
    "plausible_waste_rate": ("waste_rate_pct BETWEEN 0 AND 15", lambda d: 0 <= d["waste_rate_pct"] <= 15),
}
_gold_mv = re.search(r"MATERIALIZED VIEW gold\.waste_by_store_day \((.*?)\n\)\nCOMMENT", pipeline_sql, re.S)
_gold_constraints = re.findall(r"CONSTRAINT (\w+)\s+EXPECT \((.*?)\)(,|\s*$|\s*ON VIOLATION)", _gold_mv[1], re.M) if _gold_mv else []
check([(n, c) for n, c, _ in _gold_constraints] == [(n, c) for n, (c, _) in GOLD_RULES.items()]
      and all(t in (",", "") for _, _, t in _gold_constraints),
      f"pipeline: gold.waste_by_store_day has exactly the gold rules {list(GOLD_RULES)}, both warn (no ON VIOLATION): "
      f"{[(n, c) for n, c, _ in _gold_constraints]}")
check("COUNT(DISTINCT c.product) AS products_reported" in pipeline_sql,
      "pipeline: gold.waste_by_store_day has the column products_reported = COUNT(DISTINCT c.product)")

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


def store_days(current):
    """gold.waste_by_store_day: one dict per (franchiseID, report_date), with the columns the gold rules read."""
    out = defaultdict(lambda: dict(baked_units=0, sold_units=0, wasted_units=0, products=set()))
    for r in current:
        d = out[(r["franchiseID"], r["report_date"])]
        d["baked_units"] += r["baked_units"]; d["sold_units"] += r["sold_units"]; d["wasted_units"] += r["wasted_units"]
        d["products"].add(r["product"])
    for d in out.values():
        d["products_reported"] = len(d["products"])
        d["waste_rate_pct"] = rnd(100 * d["wasted_units"] / d["baked_units"])
    return out


def gold_failed(upto):
    """failed_records of each gold rule when gold.waste_by_store_day is computed in full: every store-day is checked
    (not cumulative, not only the new rows). The first run of a new view is always computed in full; for later updates
    the docs differ on incremental refresh of a view with expectations, so the docs give the batch 3 figure with that
    caveat and point to the query products_reported <> 6, which lists every incomplete store-day."""
    sd = store_days(simulate(upto)["current"].values())
    return {n: sorted(k for k, d in sd.items() if not pred(d)) for n, (_, pred) in GOLD_RULES.items()}, len(sd)


EXPECTED_GOLD = {  # store-days that fail complete_store_day; plausible_waste_rate fails none
    2: [(3000005, "2026-11-23"), (3000007, "2026-11-23"), (3000020, "2026-11-23"), (3000048, "2026-11-23")],
    3: [(3000005, "2026-11-23"), (3000007, "2026-11-23"), (3000048, "2026-11-23")],
}
STORY = (3000001, dt.date(2026, 11, 24), "Golden Gate Ginger")
for label, upto in (("FIRST RUN (batches 1 + 2)", 2), ("AFTER THE LIVE DROP (batch 3)", 3)):
    s = simulate(upto)
    cur = list(s["current"].values())
    print(f"\n=== {label} ===")
    print(f"bronze.inventory rows: {len(s['bronze'])} | silver.inventory rows: {len(s['silver'])} "
          f"| silver.inventory_current rows: {len(cur)} | silver.inventory_history rows: {len(s['history'])} "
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
    print("gold.waste_by_product:")
    for p, (b, so, w) in sorted(agg(cur, lambda r: r["product"]).items(), key=lambda kv: -kv[1][2] / kv[1][0]):
        print(f"   {p:24s} baked={b} sold={so} wasted={w} waste_rate_pct={rnd(100 * w / b)}")
    print("gold.waste_by_supplier:")
    for sid, (b, so, w) in sorted(agg(cur, lambda r: r["supplierID"]).items()):
        name = SUPPLIERS.get(sid, {}).get("name", "Unknown supplier")
        print(f"   {sid} {name:18s} baked={b} wasted={w} waste_rate_pct={rnd(100 * w / b)}")
    sd = agg(cur, lambda r: (r["franchiseID"], r["report_date"]))
    print(f"gold.waste_by_store_day rows: {len(sd)}")
    for k in [(3000001, dt.date(2026, 11, 24)), (3000048, dt.date(2026, 11, 23))]:
        b, so, w = sd[k]
        print(f"   {k[0]} {STORES.get(k[0], {}).get('name', 'Unknown store')} {k[1]} baked={b} sold={so} wasted={w} waste_rate_pct={rnd(100 * w / b)}")
    worst = sorted(sd.items(), key=lambda kv: (-kv[1][2] / kv[1][0], kv[0]))[:3]
    print("   top 3 store-days by waste rate:",
          [(k[0], STORES.get(k[0], {}).get("name", "Unknown store"), str(k[1]), rnd(100 * v[2] / v[0])) for k, v in worst])
    gf, n_sd = gold_failed(upto)
    print("gold expectations failed_records (full recompute, all store-days):", {n: len(v) for n, v in gf.items()},
          f"passed: { {n: n_sd - len(v) for n, v in gf.items()} }")
    gsd = store_days(cur)
    for k in gf["complete_store_day"]:
        d = gsd[k]
        missing = sorted({r["product"] for r in cur} - d["products"])
        print(f"   incomplete: {k[0]} {STORES.get(k[0], {}).get('name', 'Unknown store')} {k[1]} "
              f"products_reported={d['products_reported']} missing={missing}")
    check([(a, str(b)) for a, b in gf["complete_store_day"]] == EXPECTED_GOLD[upto] and not gf["plausible_waste_rate"],
          f"{label}: gold rules: complete_store_day fails {len(gf['complete_store_day'])} store-days, "
          f"plausible_waste_rate fails {len(gf['plausible_waste_rate'])}")
    rates = [d["waste_rate_pct"] for d in gsd.values()]
    print(f"   waste_rate_pct range over all store-days: {min(rates)} .. {max(rates)}")

# The gold rule numbers are stated where attendees and the presenter read them.
_gold_docs = {
    "README.md": ["`complete_store_day` **4** failed", "now has **3** incomplete store-days", "shows `complete_store_day` **3**"],
    "02_Explore_Schedule_and_Homework.sql": ["`complete_store_day` **4** failed of 193 store-days in the first run, **3** of 241",
                                             "Expected, first run: **4 rows**", "After batch 3: **3 rows**"],
    "Instructor/00_Lesson_Walkthrough.sql": ["`complete_store_day` **4** failed of 193", "complete_store_day 4 (of 193)",
                                             "complete_store_day 3 (of 241)", "Re-run **Q2**: **3** incomplete store-days"],
    "Instructor/homework_SOLUTION.sql": ["`complete_store_day` **3**, `plausible_waste_rate` **0**"],
}
_missing = [f"{f}: {t}" for f, ts in _gold_docs.items() for t in ts if t not in open(os.path.join(SESSION, f), encoding="utf-8").read()]
check(not _missing and len(EXPECTED_GOLD[2]) == 4 and len(EXPECTED_GOLD[3]) == 3,
      f"gold rule counts 4 / 3 / 0 are stated in the README, notebook 02, the walkthrough and the homework solution: {_missing or 'ok'}")

# Genie Code prompts (Instructor/genie_code_prompts.md) ------------------------------------------
# Each stage's "paste this" SQL must be the reference file at that stage: stage 1 = no CDC, no expectations, gold reads
# silver.inventory; stage 2 = stage 1 + the expectations; stage 3 = the reference file itself.
def pipeline_statements(text):
    code, out, cur = [l for l in text.splitlines() if l.strip() and not l.strip().startswith("--")], [], []
    for l in code:
        cur.append(l)
        if l.rstrip().endswith(";"):
            out.append("\n".join(cur))
            cur = []
    return out


def stage_sql(n):
    sts = pipeline_statements(pipeline_sql)
    if n == 3:
        return sts
    sts = [x.replace("silver.inventory_current", "silver.inventory") for x in sts
           if not re.search(r"inventory_current\b|inventory_history|AUTO CDC", x.split("AS SELECT")[0])]
    return [re.sub(r" \(\n  CONSTRAINT .*?\n\)\n", "\n", x, flags=re.S) for x in sts] if n == 1 else sts


GENIE = open(os.path.join(SESSION, "Instructor", "genie_code_prompts.md"), encoding="utf-8").read()
_blocks = re.findall(r"```sql\n(.*?)\n```", GENIE, re.S)
check(len(_blocks) == 3 and _blocks[0] == "\n\n".join(stage_sql(1))
      and all(x in stage_sql(2) for x in _blocks[1].split("\n\n")) and len(_blocks[1].split("\n\n")) == 2
      and all(x in stage_sql(3) for x in _blocks[2].split("\n\n")) and len(_blocks[2].split("\n\n")) == 4,
      "genie_code_prompts.md: the 'paste this' SQL of stages 1-3 is the reference pipeline at that stage, statement by statement")


def stage_gold(silver_rows):
    out = defaultdict(lambda: dict(baked_units=0, wasted_units=0, products=set()))
    for r in silver_rows:
        d = out[(r["franchiseID"], r["report_date"])]
        d["baked_units"] += r["baked_units"]; d["wasted_units"] += r["wasted_units"]
        if r["product"] is not None:  # COUNT(DISTINCT product) ignores NULL
            d["products"].add(r["product"])
    inc = sum(len(d["products"]) != 6 for d in out.values())
    rate = [rnd(100 * d["wasted_units"] / d["baked_units"]) for d in out.values()]
    return len(out), inc, sum(not 0 <= x <= 15 for x in rate), max(rate), len({r["product"] for r in silver_rows})


_b12 = [r for r in allrows if r["batch"] <= 2]
_s2 = [r for r in _b12 if all(p(r) for p, a in RULES.values() if a == "drop")]
st1, st2 = stage_gold(_b12), stage_gold(_s2)
print(f"\nGenie Code stages (batches 1 + 2): stage 1 silver={len(_b12)} store-days={st1[0]} products={st1[4]} "
      f"(if the gold rules ran on it: incomplete={st1[1]} rate>15={st1[2]} max={st1[3]}) · stage 2 after full refresh: "
      f"silver={len(_s2)} store-days={st2[0]} products={st2[4]} incomplete={st2[1]} rate>15={st2[2]}")
check((len(_b12), st1[0], st1[4], st1[1], st1[2], st1[3]) == (1160, 194, 7, 2, 1, 18.7)
      and (len(_s2), st2[0], st2[4], st2[1], st2[2]) == (1156, 193, 6, 3, 0)
      and gold_failed(2)[0]["complete_store_day"] and len(gold_failed(2)[0]["complete_store_day"]) == 4,
      "Genie Code stages: 1160 / 194 / 7 · without full refresh 2 + 1 (18.7 %) · after full refresh 1156 / 193 / 6, "
      "complete_store_day 3 · stage 3 complete_store_day 4")
_gtexts = ["**1160** in `bronze.inventory` and **1160** in `silver.inventory`", "has **194** rows", "`gold.waste_by_product` **7**",
           "**1156** rows (4 dropped). `gold.waste_by_store_day` **193**, `gold.waste_by_product` **6**",
           "`complete_store_day` **3** failed", "`complete_store_day` **2**", "`plausible_waste_rate` **1**", "**18.7 %**",
           "`silver.inventory_current` **1150**, `silver.inventory_history` **1155**", "`complete_store_day` **4**"]
check(all(t in GENIE for t in _gtexts), f"genie_code_prompts.md states the stage numbers: {[t for t in _gtexts if t not in GENIE] or 'ok'}")

# Waste alert job task (03_Waste_Alert.sql) ---------------------------------------------------
# The task flags store-days of gold.waste_by_store_day with waste_rate_pct > threshold (the MV's value, rounded to
# 1 decimal), and sets the task value alert_count. The If/else task runs the dashboard refresh when alert_count > 0.
ALERT = os.path.join(SESSION, "03_Waste_Alert.sql")
JOB_SPEC = os.path.join(SESSION, "Instructor", "inventory_job.yaml")
DASHBOARD = os.path.join(SESSION, "04_lakeflow_waste_dashboard.lvdash.json")
THRESHOLD, FALSE_BRANCH_THRESHOLD = 7.0, 8.0
alert_text = open(ALERT, encoding="utf-8").read()
check('dbutils.widgets.text("threshold", "7.0",' in alert_text, "03_Waste_Alert.sql: threshold box defaults to 7.0")
check(alert_text.count("waste_rate_pct > CAST(:threshold AS DOUBLE)") == 4,
      "03_Waste_Alert.sql: the same threshold rule in the display, the INSERT, the task value and the raise_error example")
check('dbutils.jobs.taskValues.set(key="alert_count"' in alert_text, "03_Waste_Alert.sql: sets the task value alert_count")
ddl_03 = re.search(r"CREATE TABLE IF NOT EXISTS gold\.waste_alerts \(.*?;\n", alert_text, re.S)
ddl_01 = re.search(r"CREATE TABLE IF NOT EXISTS gold\.waste_alerts \(.*?;\n", open(SETUP, encoding="utf-8").read(), re.S)
check(bool(ddl_03 and ddl_01) and ddl_01.group(0) == ddl_03.group(0),
      "gold.waste_alerts: the optional notebook 01 Part A pre-creates it with exactly the CREATE TABLE IF NOT EXISTS of 03_Waste_Alert.sql")
# README checklist step 9: the same DDL for the SQL editor, fully qualified and indented inside the list item.
_readme = open(os.path.join(SESSION, "README.md"), encoding="utf-8").read()
_ddl_md = re.search(r"```sql\n(     CREATE TABLE IF NOT EXISTS workspace\.gold\.waste_alerts \(.*?;)\n     ```", _readme, re.S)
_ddl_md = "\n".join(l[5:] for l in _ddl_md.group(1).split("\n")).replace("workspace.gold.waste_alerts", "gold.waste_alerts", 1) + "\n" \
    if _ddl_md else None
check(bool(ddl_03) and _ddl_md == ddl_03.group(0),
      "gold.waste_alerts: README checklist step 9 has the same CREATE TABLE IF NOT EXISTS as notebooks 03 and 01 "
      "(only the name is qualified: workspace.gold.waste_alerts)")


def store_day_rates(upto):
    sd = agg(list(simulate(upto)["current"].values()), lambda r: (r["franchiseID"], r["report_date"]))
    return {k: (b, w) for k, (b, so, w) in sd.items()}


def alerts(upto, threshold):
    rows = [(k, rnd(100 * w / b)) for k, (b, w) in store_day_rates(upto).items() if rnd(100 * w / b) > threshold]
    return sorted(rows, key=lambda x: (-x[1], x[0]))


def fmt_alerts(rows):
    return [(k[0], STORES.get(k[0], {}).get("name", "Unknown store"), str(k[1]), rate) for k, rate in rows]


EXPECTED_ALERTS = {
    2: [(3000001, "Tokyo Treats", "2026-11-24", 7.6), (3000002, "Golden Crumbs", "2026-11-24", 7.1)],
    3: [(3000033, "Chiba Chews", "2026-11-26", 7.7), (3000002, "Golden Crumbs", "2026-11-24", 7.1)],
}
print(f"\n=== WASTE ALERT TASK (threshold {THRESHOLD}: waste_rate_pct > {THRESHOLD}) ===")
for upto, label in ((2, "first run (batches 1 + 2)"), (3, "after batch 3")):
    got = fmt_alerts(alerts(upto, THRESHOLD))
    print(f"{label}: alert_count={len(got)} -> {got}")
    check(got == EXPECTED_ALERTS[upto], f"waste alerts {label}: {len(got)} rows, as in 03_Waste_Alert.sql")
    check(len(got) > 0, f"{label}: alert_count > 0, so check_alerts takes the true branch (refresh_dashboard runs)")
    none = alerts(upto, FALSE_BRANCH_THRESHOLD)
    check(not none, f"{label}: threshold {FALSE_BRANCH_THRESHOLD:g} gives alert_count 0, so the false branch runs")
    # Rounding guard: Spark's ROUND(double, 1) and this script could differ only on an exact .x5 tie at the edge.
    for t in (THRESHOLD, FALSE_BRANCH_THRESHOLD):
        ties = [k for k, (b, w) in store_day_rates(upto).items() if 2000 * w % b == 0 and 2000 * w // b in (20 * t - 1, 20 * t + 1)]
        check(not ties, f"{label}: no store-day has an exact rounding tie next to threshold {t:g}")
    top = alerts(upto, 0)[:6]
    print("   next store-days below the line:", [x for x in fmt_alerts(top) if x[3] <= THRESHOLD][:3])
check("Tokyo Treats 24 Nov **7.6 %** · Golden Crumbs 24 Nov **7.1 %**" in alert_text
      and "Chiba Chews 26 Nov **7.7 %** · Golden Crumbs 24 Nov **7.1 %**" in alert_text,
      "03_Waste_Alert.sql states the expected alert rows for both stages")


def job_tasks(path):
    """Tiny reader for the task list of Instructor/inventory_job.yaml (standard library only, no YAML module)."""
    tasks, cur, section = [], None, None
    for raw in open(path, encoding="utf-8").read().splitlines():
        line = raw.split(" #")[0].rstrip()
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        ind, text = len(line) - len(line.lstrip()), line.strip()
        if ind == 8 and text.startswith("- task_key:"):
            cur = {"key": text.split(":", 1)[1].strip(), "depends_on": [], "type": None, "fields": {}}
            tasks.append(cur)
            continue
        if cur is None:
            continue
        if ind == 8:
            cur = None
            continue
        if ind == 10:
            section = text.rstrip(":")
            if text.endswith(":") and section.endswith("_task"):
                cur["type"] = section
        elif section == "depends_on" and text.startswith("- task_key:"):
            cur["depends_on"].append({"task_key": text.split(":", 1)[1].strip()})
        elif section == "depends_on" and text.startswith("outcome:"):
            cur["depends_on"][-1]["outcome"] = text.split(":", 1)[1].strip().strip("'\"")
        elif ":" in text:
            k, v = text.split(":", 1)
            cur["fields"][k.strip()] = v.strip().strip("'\"")
    return tasks


tasks = job_tasks(JOB_SPEC)
by_key = {t["key"]: t for t in tasks}
print("job spec tasks:", [(t["key"], t["type"], t["depends_on"]) for t in tasks])
check([t["key"] for t in tasks] == ["run_pipeline", "waste_alert", "check_alerts", "refresh_dashboard"],
      "job spec: four tasks run_pipeline → waste_alert → check_alerts → refresh_dashboard")
check([t["type"] for t in tasks] == ["pipeline_task", "notebook_task", "condition_task", "dashboard_task"],
      "job spec: task types pipeline, notebook, condition, dashboard")
check(all(d["task_key"] in by_key and list(by_key).index(d["task_key"]) < list(by_key).index(t["key"])
          for t in tasks for d in t["depends_on"]), "job spec: every depends_on names an earlier task")
check([t["depends_on"] for t in tasks] == [[], [{"task_key": "run_pipeline"}], [{"task_key": "waste_alert"}],
                                           [{"task_key": "check_alerts", "outcome": "true"}]],
      "job spec: depends_on chain, refresh_dashboard only on the 'true' outcome of check_alerts")
check(all("outcome" not in d or by_key[d["task_key"]]["type"] == "condition_task" for t in tasks for d in t["depends_on"]),
      "job spec: outcome is used only on a dependency on a condition task")
cond = by_key.get("check_alerts", {"fields": {}})["fields"]
check(cond.get("left") == "{{tasks.waste_alert.values.alert_count}}" and cond.get("op") == "GREATER_THAN"
      and cond.get("right") == "0", "job spec: check_alerts is {{tasks.waste_alert.values.alert_count}} GREATER_THAN 0")
check(by_key.get("waste_alert", {"fields": {}})["fields"].get("threshold") == "7.0"
      and by_key["waste_alert"]["fields"].get("notebook_path") == "../03_Waste_Alert.sql",
      "job spec: waste_alert runs ../03_Waste_Alert.sql with the task parameter threshold = 7.0")
check({"dashboard_id", "warehouse_id"} <= set(by_key.get("refresh_dashboard", {"fields": {}})["fields"]),
      "job spec: refresh_dashboard has dashboard_id and warehouse_id")

dash = json.load(open(DASHBOARD, encoding="utf-8"))
check(True, "04_lakeflow_waste_dashboard.lvdash.json parses as JSON")
names = {d["name"] for d in dash["datasets"]}
sql = {d["name"]: "".join(d["queryLines"]) for d in dash["datasets"]}
check(all(l.endswith((" ", "\n")) for d in dash["datasets"] for l in d["queryLines"]), "dashboard: every queryLines entry ends in a space or newline")
check(all(re.findall(r"\bFROM\s+([\w.]+)", q) and all(t in ("gold.waste_by_store_day", "gold.waste_by_product", "gold.waste_alerts")
                                                         for t in re.findall(r"\bFROM\s+([\w.]+)", q)) for q in sql.values()),
      "dashboard: datasets read only gold.waste_by_store_day / gold.waste_by_product / gold.waste_alerts "
      "(schema.table, no hardcoded catalog)")
widgets = [l["widget"] for p in dash["pages"] for l in p["layout"]]
ok = True
for w in widgets:
    for q in w.get("queries", []):
        ok &= q["query"]["datasetName"] in names
        fields = {f["name"] for f in q["query"]["fields"]}
        enc = w["spec"]["encodings"]
        used = [c["fieldName"] for c in enc.get("columns", [])] + [v["fieldName"] for k, v in enc.items() if isinstance(v, dict) and "fieldName" in v]
        ok &= set(used) <= fields
check(ok, "dashboard: every widget uses a known dataset and every encoding fieldName is a query field")
check(len([w for w in widgets if "spec" in w]) <= 4 and all(p.get("layoutVersion") == "GRID_V1" and p.get("pageType") for p in dash["pages"])
      and len(dash["pages"]) == 1, "dashboard: one page (GRID_V1), at most 4 data widgets")
rows_ok = True
for p in dash["pages"]:
    for y in {l["position"]["y"] for l in p["layout"]}:
        rows_ok &= sum(l["position"]["width"] for l in p["layout"] if l["position"]["y"] == y) == 12
check(rows_ok, "dashboard: every layout row is 12 columns wide")

for f in ["README.md", "01_Setup_and_Catch_Up.sql", "02_Explore_Schedule_and_Homework.sql", "03_Waste_Alert.sql",
          "Instructor/00_Lesson_Walkthrough.sql", "Instructor/inventory_job.yaml"]:
    text = open(os.path.join(SESSION, f), encoding="utf-8").read()
    check(not re.search(r"\$\{(threshold|alert_count|catalog)\}|\$threshold\b", text), f"{f}: no $param / ${{param}} syntax for the job parameters")

# Homework ------------------------------------------------------------------------------------
print("\n=== HOMEWORK (all 3 batches) ===")
hw = simulate(3, extra_rule=True)
print("Task 1 · known_supplier failed_records after a normal update with no new files: 0")
print(f"Task 1 · known_supplier failed_records after Full refresh all: {hw['failed']['known_supplier']}")
print(f"         (rows evaluated: {len(hw['bronze'])}; silver rows unchanged: {len(hw['silver'])})")
print(f"Task 1 · gold rules unchanged by the full refresh: { {n: len(v) for n, v in gold_failed(3)[0].items()} }")
city = agg(list(hw["current"].values()),
           lambda r: (STORES[r["franchiseID"]]["city"], STORES[r["franchiseID"]]["country"]) if r["franchiseID"] in STORES else ("Unknown store", None))
rows = sorted(((rnd(100 * so / b), c, n, b, so) for (c, n), (b, so, w) in city.items()), key=lambda x: (-x[0], x[1]))
print(f"Task 2 · gold.sell_through_by_city rows: {len(rows)}")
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
