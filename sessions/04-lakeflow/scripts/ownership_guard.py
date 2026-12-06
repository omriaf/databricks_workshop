"""Presenter-only: which tables, schemas and paths does a notebook WRITE to? (standard library only)

Used by scripts/verify_and_simulate.py (attendee notebooks) and code-first-job/check_equivalence.py (the job).
Session 4 shares the bronze / silver / gold schemas with Session 2/3, so every write must hit an allowed name.

It reads Python with the `ast` module (a .py notebook, or the %python cells of a SQL notebook, in order) and
resolves each write target from the code: string constants, f-strings, tuples, lists, dicts, and `for` loops over
them; `catalog`, `dbutils.widgets.get("catalog")` and `spark.catalog.currentCatalog()` become `{catalog}`.
Anything it cannot resolve is marked `{?}` and reported, never silently allowed: an unresolved .sql() argument
(or any part of it), table name or path is a violation. The one documented exception is passed in by the caller
(`allowed_unresolved`): the catch-up cell's file name, which verify_and_simulate.py proves is one of the 3 batch files.
`self_test()` replays known bypasses (.format(), + with a parameter, ...) and must flag every one.

Write sinks:
  SQL     the first argument of any `.sql(...)` call (spark.sql, session.sql): CREATE / REPLACE / INSERT / MERGE /
          DROP / TRUNCATE / ALTER / DELETE / UPDATE / COPY INTO / RESTORE / OPTIMIZE / VACUUM / COMMENT ON targets,
          CREATE / DROP / ALTER SCHEMA (string literals inside the SQL, e.g. COMMENT '...', are ignored)
  tables  .saveAsTable(x) .toTable(x) .insertInto(x) .writeTo(x) DeltaTable.forName(spark, x)
  paths   .option("checkpointLocation", x)  .save(x)  dbutils.fs.put / cp / mv / rm / mkdirs  open(x, "w"/"a"/"x")
          os.remove / os.makedirs / os.rename / shutil.rmtree / shutil.copy*
"""
import ast
import re

UNK = "{?}"
CATALOG = "{catalog}"


class _Unk:
    def __str__(self):
        return UNK


U = _Unk()

TABLE_WRITE = re.compile(
    r"\b(?:CREATE(?:\s+OR\s+(?:REFRESH|REPLACE))?(?P<temp>\s+(?:GLOBAL\s+)?TEMP(?:ORARY)?)?"
    r"\s+(?:STREAMING\s+TABLE|MATERIALIZED\s+VIEW|TABLE|VIEW|VOLUME)(?:\s+IF\s+NOT\s+EXISTS)?"
    r"|AUTO\s+CDC\s+INTO|INSERT\s+(?:INTO|OVERWRITE)(?:\s+TABLE)?|MERGE\s+INTO|COPY\s+INTO"
    r"|DROP\s+(?:TABLE|VIEW|MATERIALIZED\s+VIEW|VOLUME)(?:\s+IF\s+EXISTS)?|TRUNCATE\s+TABLE"
    r"|ALTER\s+(?:TABLE|VIEW|VOLUME|MATERIALIZED\s+VIEW|STREAMING\s+TABLE)|DELETE\s+FROM|RESTORE\s+TABLE"
    r"|OPTIMIZE|VACUUM|COMMENT\s+ON\s+(?:TABLE|VOLUME|VIEW))\s+(?P<t>[`\w.{}?]+)"
    r"|\bUPDATE\s+(?P<u>[`\w.{}?]+)\s+SET\b", re.I)
SCHEMA_OP = re.compile(r"\b(?P<op>CREATE(?P<repl>\s+OR\s+REPLACE)?|DROP|ALTER)\s+(?:SCHEMA|DATABASE|CATALOG)"
                       r"(?P<ine>\s+IF\s+NOT\s+EXISTS)?(?:\s+IF\s+EXISTS)?\s+(?P<t>[`\w.{}?]+)", re.I)
TABLE_SINKS = {"saveAsTable", "toTable", "insertInto", "writeTo"}
FS_WRITES = {"put": 0, "cp": 1, "mv": 1, "rm": 0, "mkdirs": 0}
OS_WRITES = {("os", "remove"), ("os", "unlink"), ("os", "makedirs"), ("os", "mkdir"), ("os", "rename"),
             ("os", "rmdir"), ("shutil", "rmtree"), ("shutil", "copy"), ("shutil", "copyfile"), ("shutil", "move")}


def _attr_chain(node):
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return list(reversed(parts))


def ev(node, env):
    """Static value of an expression: str / int / bool / list / tuple / dict, or U when it cannot be resolved.
    An f-string with an unresolved part keeps the resolved text and marks the rest {?} (so the target can still be
    reported); every other unresolved expression is U. Callers reject any SQL or path that contains {?}."""
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id in env:
            return env[node.id]
        return CATALOG if node.id == "catalog" else U
    if isinstance(node, ast.JoinedStr):
        out = []
        for v in node.values:
            x = ev(v.value, env) if isinstance(v, ast.FormattedValue) else v.value
            out.append(str(x) if isinstance(x, (str, int)) and not isinstance(x, bool) else UNK)
        return "".join(out)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        a, b = ev(node.left, env), ev(node.right, env)
        if isinstance(a, str) and isinstance(b, str):
            return a + b
        if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
            return list(a) + list(b)
        return U
    if isinstance(node, ast.Compare) and len(node.ops) == 1:
        a, b = ev(node.left, env), ev(node.comparators[0], env)
        if isinstance(a, _Unk) or isinstance(b, _Unk):
            return U
        op = node.ops[0]
        try:
            if isinstance(op, ast.Eq): return a == b
            if isinstance(op, ast.NotEq): return a != b
            if isinstance(op, ast.In): return a in b
            if isinstance(op, ast.NotIn): return a not in b
        except TypeError:
            return U
        return U
    if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
        vals = [ev(e, env) for e in node.elts]
        return tuple(vals) if isinstance(node, ast.Tuple) else vals
    if isinstance(node, ast.Dict):
        keys = [ev(k, env) if k is not None else U for k in node.keys]
        if all(isinstance(k, str) for k in keys):
            return {k: ev(v, env) for k, v in zip(keys, node.values)}
        return U
    if isinstance(node, (ast.ListComp, ast.GeneratorExp)):
        return _comprehension(node, env)
    if isinstance(node, ast.Call):
        chain = _attr_chain(node.func)
        if chain[-2:] == ["widgets", "get"] and node.args and ev(node.args[0], env) == "catalog":
            return CATALOG
        if chain[-1:] == ["currentCatalog"]:
            return CATALOG
        if isinstance(node.func, ast.Attribute) and node.func.attr in ("items", "keys", "values"):
            d = ev(node.func.value, env)
            if isinstance(d, dict):
                return list(getattr(d, node.func.attr)())
        if isinstance(node.func, ast.Attribute) and node.func.attr == "join" and len(node.args) == 1:
            sep, items = ev(node.func.value, env), ev(node.args[0], env)
            if isinstance(sep, str) and isinstance(items, (list, tuple)) and all(isinstance(i, str) for i in items):
                return sep.join(items)
    return U  # .format(), function calls, attributes, subscripts, ...: not resolved


def _comprehension(node, env, limit=200):
    """[elt for t in it (if cond)...] over resolvable iterables; U if anything is unresolved."""
    results = []

    def gen(i, local):
        if len(results) > limit:
            raise ValueError
        if i == len(node.generators):
            results.append(ev(node.elt, local))
            return
        g = node.generators[i]
        it = ev(g.iter, local)
        if isinstance(it, dict):
            it = list(it)
        if not isinstance(it, (list, tuple)):
            raise ValueError
        for item in it:
            inner = dict(local)
            _bind(g.target, item, inner)
            conds = [ev(c, inner) for c in g.ifs]
            if any(not isinstance(c, bool) for c in conds):
                raise ValueError
            if all(conds):
                gen(i + 1, inner)

    try:
        gen(0, dict(env))
    except ValueError:
        return U
    return results


def _bind(target, value, env):
    if isinstance(target, ast.Name):
        env[target.id] = value
    elif isinstance(target, (ast.Tuple, ast.List)):
        vals = value if isinstance(value, (list, tuple)) and len(value) == len(target.elts) else [U] * len(target.elts)
        for t, v in zip(target.elts, vals):
            _bind(t, v, env)


def _strip_literals(sql):
    return re.sub(r"'(?:[^'\\]|\\.|'')*'", "''", sql)


class _Walker:
    def __init__(self):
        self.writes = []  # (kind, op, resolved target, line)

    def sql(self, s, line):
        if not isinstance(s, str) or UNK in s:
            # A .sql() argument we cannot fully resolve could write anywhere: always a violation.
            self.writes.append(("sql", "unresolved SQL string", s if isinstance(s, str) else UNK, line))
            return
        s = _strip_literals(s)
        for m in TABLE_WRITE.finditer(s):
            if m.group("t") and m.group("temp"):
                continue  # temporary views live in the session only
            op = " ".join(m.group(0).split()[:-1]) if m.group("t") else "UPDATE ... SET"
            self.writes.append(("table", op, m.group("t") or m.group("u"), line))
        for m in SCHEMA_OP.finditer(s):
            op = m.group("op").split()[0].upper()
            ok_create = op == "CREATE" and not m.group("repl") and m.group("ine")
            self.writes.append(("schema", "CREATE SCHEMA IF NOT EXISTS" if ok_create else " ".join(m.group(0).split()[:-1]),
                                m.group("t"), line))

    def call(self, c, env):
        chain = _attr_chain(c.func)
        name = chain[-1] if chain else None
        args = [ev(a, env) for a in c.args]
        if name == "sql" and isinstance(c.func, ast.Attribute):
            self.sql(args[0] if args else U, c.lineno)
        elif name in TABLE_SINKS and isinstance(c.func, ast.Attribute):
            self.writes.append(("table", name, args[0] if args else U, c.lineno))
        elif name == "forName" and len(args) > 1:
            self.writes.append(("table", "DeltaTable.forName", args[1], c.lineno))
        elif name in ("option", "save") and isinstance(c.func, ast.Attribute):
            if name == "option" and args[:1] == ["checkpointLocation"]:
                self.writes.append(("path", "checkpointLocation", args[1] if len(args) > 1 else U, c.lineno))
            elif name == "save" and args:
                self.writes.append(("path", "save", args[0], c.lineno))
        elif len(chain) >= 2 and chain[-2] == "fs" and name in FS_WRITES:
            i = FS_WRITES[name]
            self.writes.append(("path", f"dbutils.fs.{name}", args[i] if len(args) > i else U, c.lineno))
        elif tuple(chain[-2:]) in OS_WRITES:
            for a in args[: (2 if name in ("rename", "copy", "copyfile", "move") else 1)]:
                self.writes.append(("path", ".".join(chain[-2:]), a, c.lineno))
        elif chain == ["open"]:
            mode = args[1] if len(args) > 1 else next((ev(k.value, env) for k in c.keywords if k.arg == "mode"), "r")
            if not isinstance(mode, str) or set(mode) & set("wax+"):
                self.writes.append(("path", "open(write)", args[0] if args else U, c.lineno))

    def calls_in(self, node, env):
        for n in ast.walk(node):
            if isinstance(n, ast.Call):
                self.call(n, env)

    def body(self, stmts, env):
        for st in stmts:
            self.stmt(st, env)

    def stmt(self, st, env):
        if isinstance(st, (ast.FunctionDef, ast.AsyncFunctionDef)):
            local = dict(env)
            for a in st.args.args + st.args.kwonlyargs:
                local[a.arg] = U
            self.body(st.body, local)
        elif isinstance(st, ast.ClassDef):
            self.body(st.body, dict(env))
        elif isinstance(st, (ast.For, ast.AsyncFor)):
            self.calls_in(st.iter, env)
            it = ev(st.iter, env)
            items = list(it) if isinstance(it, (list, tuple)) else (list(it) if isinstance(it, dict) else [U])
            for item in items[:50] or [U]:
                local = dict(env)
                _bind(st.target, item, local)
                self.body(st.body, local)
            self.body(st.orelse, env)
        elif isinstance(st, (ast.If, ast.While)):
            self.calls_in(st.test, env)
            self.body(st.body, env)
            self.body(st.orelse, env)
        elif isinstance(st, (ast.With, ast.AsyncWith)):
            for item in st.items:
                self.calls_in(item.context_expr, env)
                if item.optional_vars is not None:
                    _bind(item.optional_vars, U, env)
            self.body(st.body, env)
        elif isinstance(st, ast.Try):
            for part in (st.body, *[h.body for h in st.handlers], st.orelse, st.finalbody):
                self.body(part, env)
        else:
            self.calls_in(st, env)
            if isinstance(st, ast.Assign):
                value = ev(st.value, env)
                for t in st.targets:
                    _bind(t, value, env)
            elif isinstance(st, (ast.AugAssign, ast.AnnAssign)) and isinstance(st.target, ast.Name):
                env[st.target.id] = U


def python_writes(source):
    """Every write in a Python source: [(kind, op, target, line)], targets resolved as far as the code allows."""
    w = _Walker()
    w.body(ast.parse(source).body, {})
    return [(k, op, str(t) if not isinstance(t, str) else t, line) for k, op, t, line in w.writes]


def skip_cells(path):
    """The cells of a Databricks SQL notebook that start with %skip: [(cell_index, first_code_line)].
    %skip only works as the very first line of a cell (tested on serverless: `%python` then `%skip` fails with
    "UsageError: Line magic function `%skip` not found"), so a %skip anywhere else raises ValueError."""
    found, cell, seen, skipped = [], 0, False, False
    for n, raw in enumerate(open(path, encoding="utf-8").read().splitlines(), 1):
        line = raw.rstrip()
        if line.startswith("-- COMMAND"):
            cell, seen, skipped = cell + 1, False, False
            continue
        if not line.strip() or line.startswith("-- Databricks notebook source"):
            continue
        body = line[len("-- MAGIC "):].strip() if line.startswith("-- MAGIC ") else None
        if body == "%skip":
            if seen:
                raise ValueError(f"{path}:{n}: %skip must be the first line of its cell")
            seen = skipped = True
            continue
        if not seen or skipped:
            if skipped:
                found.append((cell, body if body is not None else line))
            seen, skipped = True, False
    return found


def sql_notebook_python(path):
    """The %python cells of a Databricks SQL notebook, in order, as one module (cells share state).
    A cell that starts with %skip (then %python) is included: Run all passes over it, but an attendee un-skips
    it by deleting that line, so it is guarded like any other cell. skip_cells() rejects a misplaced %skip."""
    skip_cells(path)
    out, in_py = [], False
    for raw in open(path, encoding="utf-8").read().splitlines():
        line = raw.rstrip()
        if line.startswith("-- COMMAND"):
            in_py = False
            out.append("")
        elif line.startswith("-- MAGIC"):
            body = line[len("-- MAGIC "):] if line.startswith("-- MAGIC ") else ""
            if body.strip() == "%skip" and not in_py:
                out.append("")  # the cell's language line follows
            elif body.strip() == "%python":
                in_py = True
                out.append("")
            else:
                out.append(body if in_py and not body.lstrip().startswith("%") else "")
        else:
            out.append("")
    return "\n".join(out)


def py_notebook(path):
    return open(path, encoding="utf-8").read()


def violations(writes, tables, schemas, path_prefixes, where, allowed_unresolved=()):
    """Compare writes with the allowlists. Tables: schema.name after removing `{catalog}.`. Schemas: only
    CREATE SCHEMA IF NOT EXISTS on an allowed schema. Paths: must start with an allowed prefix and be fully resolved.
    `allowed_unresolved`: exact (op, target) pairs that may contain {?}. The caller must prove separately what the {?}
    can be (verify_and_simulate.py does this for the catch-up cell: the file name is one of the 3 batch files)."""
    bad = []
    for kind, op, t, line in writes:
        t = t.strip("`") if isinstance(t, str) else UNK
        if (op, t) in allowed_unresolved:
            continue
        if kind == "sql":
            bad.append(f"{where}:{line}: {op}: {t[:120]}")
        elif kind == "table":
            name = t[len(CATALOG) + 1:] if t.startswith(CATALOG + ".") else t
            if UNK in name or name.lower() not in tables:
                bad.append(f"{where}:{line}: {op} {t}")
        elif kind == "schema":
            name = t[len(CATALOG) + 1:] if t.startswith(CATALOG + ".") else t
            if op != "CREATE SCHEMA IF NOT EXISTS" or name.lower() not in schemas:
                bad.append(f"{where}:{line}: {op} {t}")
        elif kind == "path":
            if UNK in t or not any(t.startswith(p) for p in path_prefixes):
                bad.append(f"{where}:{line}: {op} {t}")
    return bad


# Regression snippets (code-first allowlist): each must give at least one violation; GOOD must give none.
SELF_TEST_BAD = {
    ".format() in spark.sql": 'spark.sql("DROP TABLE {}".format(name))',
    "+ with a function parameter": 'def f(name):\n    spark.sql("DROP TABLE " + name)',
    ".format() into saveAsTable": 'df.write.saveAsTable("{}.gold.x".format(catalog))',
    "parameter into saveAsTable": 'def f(df, target):\n    df.write.saveAsTable(target)',
    "static lowercase SQL with +": 'spark.sql("drop table " + "gold.other")',
    "spark.table().write.mode().saveAsTable()": 'spark.table("gold.other").write.mode("overwrite").saveAsTable("gold.other")',
    "f-string with an unresolved call": 'spark.sql(f"DROP TABLE {catalog}.{pick()}")',
    "unresolved path": 'def f(p):\n    dbutils.fs.rm(p, True)',
}
SELF_TEST_GOOD = """
T = ["silver.inventory_code_first"]
for t in T:
    spark.sql(f"DROP TABLE IF EXISTS {catalog}.{t}")
K = ["a", "b"]
ON = " AND ".join(f"t.{k} <=> s.{k}" for k in K)
spark.sql(f"MERGE INTO {catalog}.silver.inventory_code_first t USING s ON {ON} WHEN MATCHED THEN DELETE")
"""


def self_test():
    """Returns a list of failures (empty = the guard catches every known bypass and accepts the good snippet)."""
    tables = {"silver.inventory_code_first"}
    fails = []
    for label, src in SELF_TEST_BAD.items():
        if not violations(python_writes(src), tables, {"bronze", "silver", "gold"}, ["/Volumes/{catalog}/bronze/x/"], label):
            fails.append(f"not flagged: {label}")
    good = violations(python_writes(SELF_TEST_GOOD), tables, set(), [], "good")
    if good:
        fails.append(f"good snippet flagged: {good}")
    return fails
