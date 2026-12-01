"""Count code lines: the declarative pipeline vs the hand-written job (standard library only).

    python3 sessions/04-lakeflow/code-first-job/count_lines.py

Method
- SQL (../pipeline/inventory_pipeline.sql): a code line is a line that is not blank and does not start with `--`
  once leading spaces are removed. Comment-only lines do not count; a line with code and a trailing comment counts.
- Python notebooks: Python's own tokenizer decides. A line counts if a token other than a comment, newline,
  indent or dedent starts or continues on it. So `# MAGIC` markdown, `# COMMAND ----------` separators and `#` comments
  do not count, and every line of a multi-line SQL string inside `spark.sql(...)` does count (it is code).
- YAML (job_definition.yaml): a line that is not blank and does not start with `#`. Reported as a second total,
  "deployable job": the 5 task notebooks plus the job definition.
"""
import io
import os
import tokenize

HERE = os.path.dirname(os.path.abspath(__file__))
PIPELINE = os.path.join(os.path.dirname(HERE), "pipeline", "inventory_pipeline.sql")
JOB_TASKS = ["00_setup.py", "01_bronze_autoloader.py", "02_silver_quality.py", "03_cdc_scd1_scd2.py", "04_gold.py"]
EXTRA = ["99_reset.py"]
JOB_YAML = "job_definition.yaml"
SKIP = {tokenize.COMMENT, tokenize.NL, tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT, tokenize.ENDMARKER}


def sql_lines(path):
    with open(path, encoding="utf-8") as fh:
        return sum(1 for line in fh if line.strip() and not line.strip().startswith("--"))


def yaml_lines(path):
    with open(path, encoding="utf-8") as fh:
        return sum(1 for line in fh if line.strip() and not line.strip().startswith("#"))


def py_lines(path):
    with open(path, encoding="utf-8") as fh:
        src = fh.read()
    rows = set()
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type not in SKIP:
            rows.update(range(tok.start[0], tok.end[0] + 1))
    return len(rows)


if __name__ == "__main__":
    sql = sql_lines(PIPELINE)
    print(f"{'pipeline/inventory_pipeline.sql':38s} {sql:4d}  (the whole declarative pipeline)")
    total = 0
    for f in JOB_TASKS:
        n = py_lines(os.path.join(HERE, f))
        total += n
        print(f"{'code-first-job/' + f:38s} {n:4d}")
    print(f"{'code-first-job, the 5 job tasks':38s} {total:4d}  ({total / sql:.1f}x the pipeline)")
    y = yaml_lines(os.path.join(HERE, JOB_YAML))
    print(f"{'code-first-job/' + JOB_YAML:38s} {y:4d}")
    print(f"{'code-first-job, deployable (+ YAML)':38s} {total + y:4d}  ({(total + y) / sql:.1f}x the pipeline)")
    for f in EXTRA:
        print(f"{'code-first-job/' + f:38s} {py_lines(os.path.join(HERE, f)):4d}  (not a job task; the pipeline's 'Full refresh all')")
