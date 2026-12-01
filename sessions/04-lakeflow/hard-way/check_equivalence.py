"""Presenter-only: does the hand-written job give the same numbers as the declarative pipeline?

    python3 sessions/04-lakeflow/hard-way/check_equivalence.py

Standard library only, no Databricks. It replays the three CSV batches through a Python model of the
hand-written notebooks, micro-batch by micro-batch:
  02  the six rules (NULL counts as failed), drop vs warn, per-batch quality metrics
  03  SCD1: newest per key in the batch, applied only if strictly newer, voids kept as tombstones
      SCD2: skip events at/before the stored watermark (parked as late), timeline = open version + new events,
            null-safe change detection, lead() for valid_to, close + insert
  04  the three gold aggregates
and compares the result with
  (a) a model of AUTO CDC that sees every event in global submitted_at order (the logic of
      scripts/verify_and_simulate.py), and
  (b) the figures printed by scripts/verify_and_simulate.py itself (parsed from its output).
Scenarios: the session flow, one file per micro-batch, small micro-batches, replays (retries), and files out of order.
Exits non-zero if an expected match fails. The out-of-order divergence of SCD2 is expected and reported.
"""
import csv
import datetime as dt
import os
import re
import subprocess
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
SESSION = os.path.dirname(HERE)
DATA = os.path.join(SESSION, "data")
TODAY = dt.date.today()
KEYS = ("franchiseID", "report_date", "product")
VALUES = ("report_id", "baked_units", "sold_units", "wasted_units", "supplierID")
FAILED = []


def check(cond, msg):
    print(("PASS  " if cond else "FAIL  ") + msg)
    if not cond:
        FAILED.append(msg)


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


def key(r):
    return tuple(r[k] for k in KEYS)


def order(r):  # ORDER BY submitted_at, report_id
    return (r["submitted_at"], r["report_id"])


# ---------- model of the hand-written job ----------
class HandWritten:
    def __init__(self):
        self.silver, self.metrics, self.late = [], [], []
        self.current = {}   # key -> row (+ is_deleted)  = inventory_current_with_tombstones
        self.history = []   # rows with valid_from / valid_to
        self.done_batches = set()  # txnVersion bookkeeping for the appends

    # 02 · foreachBatch over bronze
    def silver_batch(self, batch_id, bronze_rows):
        kept = [r for r in bronze_rows if all(p(r) for _, a, p in RULES if a == "drop")]
        if ("silver", batch_id) not in self.done_batches:  # txnAppId/txnVersion: a retried append is skipped
            self.done_batches.add(("silver", batch_id))
            self.silver.extend(kept)
            for name, action, p in RULES:
                self.metrics.append(dict(batch_id=batch_id, rule=name, action=action,
                                         failed_records=sum(not p(r) for r in bronze_rows),
                                         input_rows=len(bronze_rows), output_rows=len(kept)))
        return kept

    # 03 · foreachBatch over silver
    def cdc_batch(self, batch_id, events):
        # SCD1 MERGE: newest per key in the batch (QUALIFY row_number), applied only if strictly newer
        newest = {}
        for e in events:
            if key(e) not in newest or order(e) > order(newest[key(e)]):
                newest[key(e)] = e
        for k, s in newest.items():
            t = self.current.get(k)
            if t is None or s["submitted_at"] > t["submitted_at"]:
                self.current[k] = dict(s, is_deleted=s["operation"] == "DELETE")

        # SCD2: watermark, late events (append with txnVersion), plan, MERGE
        keys = {key(e) for e in events}
        wm = {}
        for h in self.history:
            if key(h) in keys:
                v = h["valid_to"] or h["valid_from"]
                wm[key(h)] = max(wm.get(key(h), v), v)
        late = [e for e in events if key(e) in wm and e["submitted_at"] <= wm[key(e)]]
        if ("late", batch_id) not in self.done_batches:
            self.done_batches.add(("late", batch_id))
            self.late.extend(late)
        fresh = [e for e in events if key(e) not in wm or e["submitted_at"] > wm[key(e)]]
        timeline = defaultdict(list)
        for e in fresh:
            timeline[key(e)].append(dict(e, is_stored=False))
        for h in self.history:
            if h["valid_to"] is None and key(h) in timeline:
                timeline[key(h)].append(dict({c: h[c] for c in KEYS + VALUES}, submitted_at=h["valid_from"],
                                             operation="UPSERT", is_stored=True, _row=h))
        for tl in timeline.values():
            tl.sort(key=order)
            changes, prev = [], None
            for ev in tl:  # null-safe change detection against the event just before (lag)
                same = (prev is not None and ev["operation"] == "UPSERT" and prev["operation"] == "UPSERT"
                        and all(ev[c] == prev[c] for c in VALUES))  # Python == on None is null-safe, like <=>
                if not same:
                    changes.append(ev)
                prev = ev
            for i, ev in enumerate(changes):
                nxt = changes[i + 1]["submitted_at"] if i + 1 < len(changes) else None
                if ev["is_stored"] and nxt is not None:
                    ev["_row"]["valid_to"] = nxt  # WHEN MATCHED: close the open version
                elif not ev["is_stored"] and ev["operation"] == "UPSERT":
                    self.history.append(dict({c: ev[c] for c in KEYS + VALUES}, submitted_at=ev["submitted_at"],
                                             valid_from=ev["submitted_at"], valid_to=nxt))

    def visible_current(self):
        return {k: r for k, r in self.current.items() if not r["is_deleted"]}


def run(plan):
    """plan: list of micro-batches; each is a list of (file, slice) or 'replay' markers.
    Every micro-batch of bronze flows through silver and CDC as one micro-batch (as with availableNow and tiny files)."""
    m = HandWritten()
    log = []  # (batch_id, bronze rows) for replays
    for step in plan:
        if step[0] == "replay":
            batch_id = step[1]
            rows = log[batch_id]
        else:
            batch_id = len(log)
            rows = [r for f, sl in step for r in FILES[f][sl]]
            log.append(rows)
        kept = m.silver_batch(batch_id, rows)
        m.cdc_batch(batch_id, kept)
    return m


# ---------- reference: AUTO CDC sees all events in global sequence order ----------
def reference(files):
    bronze = [r for f in files for r in FILES[f]]
    silver = [r for r in bronze if all(p(r) for _, a, p in RULES if a == "drop")]
    events = defaultdict(list)
    for r in silver:
        events[key(r)].append(r)
    current, history = {}, []
    for k, evs in events.items():
        evs.sort(key=order)
        for i, r in enumerate(evs):
            if r["operation"] == "UPSERT":
                history.append(dict({c: r[c] for c in KEYS + VALUES}, submitted_at=r["submitted_at"],
                                    valid_from=r["submitted_at"], valid_to=evs[i + 1]["submitted_at"] if i + 1 < len(evs) else None))
        if evs[-1]["operation"] == "UPSERT":
            current[k] = evs[-1]
    failed = {n: sum(not p(r) for r in bronze) for n, _, p in RULES}
    return dict(silver=silver, current=current, history=history, failed=failed)


def gold(current):
    out = {}
    for name, kf in (("store_day", lambda r: (r["franchiseID"], r["report_date"])),
                     ("product", lambda r: r["product"]), ("supplier", lambda r: r["supplierID"])):
        a = defaultdict(lambda: [0, 0, 0])
        for r in current.values():
            v = a[kf(r)]
            v[0] += r["baked_units"]
            v[1] += r["sold_units"]
            v[2] += r["wasted_units"]
        out[name] = {k: tuple(v) for k, v in a.items()}
    return out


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
    nums = re.search(r"silver_inventory rows: (\d+) \| inventory_current rows: (\d+) \| inventory_history rows: (\d+) "
                     r"\(open versions: (\d+)\)", section)
    tot = re.search(r"total baked=(\d+) sold=(\d+) wasted=(\d+)", section)
    sd = re.search(r"gold_waste_by_store_day rows: (\d+)", section)
    SIM["first" if label == "FIRST RUN" else "after"] = dict(
        silver=int(nums[1]), current=int(nums[2]), history=int(nums[3]), open=int(nums[4]),
        total=tuple(int(x) for x in tot.groups()), store_day=int(sd[1]))
check(set(SIM) == {"first", "after"}, f"parsed verify_and_simulate.py figures: {SIM}")


def summary(m):
    cur = m.visible_current()
    t = [sum(r[c] for r in cur.values()) for c in ("baked_units", "sold_units", "wasted_units")]
    return dict(silver=len(m.silver), current=len(cur), history=len(m.history),
                open=sum(h["valid_to"] is None for h in m.history), total=tuple(t), store_day=len(gold(cur)["store_day"]))


def compare(name, m, files, sim_label=None, expect_history_equal=True):
    ref = reference(files)
    s = summary(m)
    print(f"\n--- {name} ---\n      hand-written: {s} | tombstones: {sum(r['is_deleted'] for r in m.current.values())} "
          f"| late events parked: {len(m.late)}")
    if sim_label:
        check(s == SIM[sim_label], f"{name}: counts and totals equal verify_and_simulate.py ({sim_label})")
    check(cur_set(m.visible_current()) == cur_set(ref["current"]), f"{name}: inventory_current identical row by row")
    check(gold(m.visible_current()) == gold(ref["current"]), f"{name}: all three gold tables identical")
    failed = defaultdict(int)
    for x in m.metrics:
        failed[x["rule"]] += x["failed_records"]
    check(dict(failed) == ref["failed"], f"{name}: quality_metrics totals {dict(failed)}")
    same_hist = hist_set(m.history) == hist_set(ref["history"])
    if expect_history_equal:
        check(same_hist, f"{name}: inventory_history identical version by version")
    else:
        missing = [h for h in hist_set(ref["history"]) if h not in hist_set(m.history)]
        extra = [h for h in hist_set(m.history) if h not in hist_set(ref["history"])]
        print(f"INFO  {name}: inventory_history differs from AUTO CDC, as documented: "
              f"{len(m.history)} vs {len(ref['history'])} rows; missing {len(missing)}, different {len(extra)}")
        for h in missing:
            print(f"      AUTO CDC has      {h[3]} {h[0]} {h[1]} {h[2]} from {h[8]} to {h[9]}")
        for h in extra:
            print(f"      hand-written has  {h[3]} {h[0]} {h[1]} {h[2]} from {h[8]} to {h[9]}")
        for e in m.late:
            print(f"      parked as late:   {e['report_id']} submitted_at={e['submitted_at']}")
        check(not same_hist and len(m.late) > 0, f"{name}: the divergence is caught in cdc_late_events, not silent")
    return s


ALL = slice(None)
print("Hand-written job vs declarative pipeline")

# 1 · The session: batches 1 + 2 are both in the volume on the first run, then the live drop.
m = run([[(1, ALL), (2, ALL)]])
compare("session, first run (files 1+2 in one micro-batch)", m, (1, 2), "first")
m = run([[(1, ALL), (2, ALL)], [(3, ALL)]])
compare("session, after the live drop (file 3)", m, (1, 2, 3), "after")
story = sorted((h for h in m.history if key(h) == (3000001, dt.date(2026, 11, 24), "Golden Gate Ginger")),
               key=lambda h: h["valid_from"])
check([h["report_id"] for h in story] == ["R000295", "R001156", "R001449"] and story[-1]["valid_to"] is None,
      "story key has 3 versions R000295 → R001156 → R001449, last one open")

# 2 · One file per micro-batch (e.g. maxFilesPerTrigger = 1, or one job run per uploaded file).
m = run([[(1, ALL)], [(2, ALL)]])
compare("one file per micro-batch, files 1, 2", m, (1, 2), "first")
m = run([[(1, ALL)], [(2, ALL)], [(3, ALL)]])
compare("one file per micro-batch, files 1, 2, 3", m, (1, 2, 3), "after")

# 3 · Small micro-batches of 97 rows, in file order: many batches, keys split across them.
chunks = [[(f, slice(i, i + 97))] for f in (1, 2, 3) for i in range(0, len(FILES[f]), 97)]
compare(f"{len(chunks)} micro-batches of 97 rows", run(chunks), (1, 2, 3), "after")

# 4 · Retries: every micro-batch replayed once more after it committed (the task retry in the job).
m = run([[(1, ALL)], ("replay", 0), [(2, ALL)], ("replay", 1), ("replay", 0), [(3, ALL)], ("replay", 2)])
compare("every micro-batch replayed (task retries)", m, (1, 2, 3), "after")

# 5 · Files out of order: batch 3 is processed before batch 2.
m = run([[(1, ALL)], [(3, ALL)], [(2, ALL)]])
compare("files out of order: 1, 3, 2", m, (1, 2, 3), None, expect_history_equal=False)

print("\nALL EXPECTED MATCHES HOLD" if not FAILED else f"\n{len(FAILED)} CHECK(S) FAILED")
sys.exit(1 if FAILED else 0)
