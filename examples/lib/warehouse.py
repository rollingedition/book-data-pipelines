"""The warehouse: one DuckDB file per run, the raw tables the loads fill, digests, comparisons and the dbt runner.

dbt reads its profile from the project (profiles.yml, which takes the database path and threads from the environment),
and needs a driver manifest that names DuckDB's own library, written here at run time. Nothing is installed.
"""
import hashlib
import json
import os
from pathlib import Path

import duckdb

from lib import dealer, files

STATE = {}                 # work folder and project folder, set by setup()
KEY = ("station", "day", "element")
COLS = ("value_tenths_c",)

RAW_DDL = """
create schema if not exists raw;
create table if not exists raw.reading_changes (file_end date, row_no bigint, kind varchar, station varchar,
  day date, element varchar, value int, mflag varchar, qflag varchar, sflag varchar, obs_time varchar);
create table if not exists raw.load_manifest (file_end date, start_date date, file varchar, sha256 varchar,
  rows bigint);
create table if not exists raw.full_file (station varchar, day date, element varchar, value int, qflag varchar);
create table if not exists raw.dealer_tanks (tank_id varchar, station varchar, k_factor double, size_gal int,
  filled_on date, updated_on timestamp, removed_on date);
"""


def setup(work, project, threads=4):
    """Write the driver manifest, and set the environment dbt reads. Call once per run, before any dbt call."""
    work = Path(work)
    (work / "adbc").mkdir(parents=True, exist_ok=True)
    so = Path(duckdb.__file__).resolve().parent.parent / "_duckdb.abi3.so"
    (work / "adbc" / "duckdb.toml").write_text(
        f'manifest_version = 1\nname = "duckdb"\nversion = "{duckdb.__version__}"\n\n'
        f'[Driver]\nshared = "{so}"\nentrypoint = "duckdb_adbc_init"\n')
    os.environ.update({"ADBC_DRIVER_PATH": str(work / "adbc"),
                       "PIPELINE_DB": str(work / "warehouse.duckdb"),
                       "PIPELINE_THREADS": str(threads)})
    STATE.update(work=work, project=Path(project))
    return work


def connect():
    """The run's warehouse. Each connection is closed by its caller."""
    return duckdb.connect(str(STATE["work"] / "warehouse.duckdb"))


def create_raw(con):
    con.execute(RAW_DDL)


def compare(con, table, source, key=KEY, cols=COLS):
    """Three lines, always in this order: rows the source has and the table lacks, rows the table has and the
    source lacks, and keys both have with a different value. `table` and `source` are SQL relations."""
    k = ", ".join(key)
    missing = con.sql(f"select count(*) from (select {k} from {source} except select {k} from {table})").fetchall()[0][0]
    extra = con.sql(f"select count(*) from (select {k} from {table} except select {k} from {source})").fetchall()[0][0]
    diff = " or ".join(f"t.{c} is distinct from s.{c}" for c in cols)
    different = con.sql(f"select count(*) from {table} t join {source} s using ({k}) where {diff}").fetchall()[0][0]
    print("missing:", missing)
    print("extra:", extra)
    print("different:", different)
    return missing, extra, different


def digest(con, sql):
    """Order-independent digest of a query's rows: the same rows give the same ten characters in any order.

    A DOUBLE is rounded to six places before it is hashed. A sum of doubles can differ in its last digits from one
    read to the next, because the order of the additions changes, and that would change the digest."""
    rows = [tuple(round(v, 6) if isinstance(v, float) else v for v in row) for row in con.sql(sql).fetchall()]
    text = "\n".join(sorted(repr(r) for r in rows))
    return hashlib.sha256(text.encode()).hexdigest()[:10]


def dbt(args, vars=None, extra=()):
    """Run dbt in-process, quietly, on the current project. Returns (success, {unique_id: status}, error text).

    dbt writes through its own DuckDB instance on the same file, so close any connection of yours before calling
    this, and open a new one after: an open connection does not see the tables dbt has just built."""
    from dbt.runner import dbtRunner
    work = STATE["work"]
    project = STATE["project"]
    argv = list(args) + ["--project-dir", str(project), "--profiles-dir", str(project),
                         "--target-path", str(work / "target"), "--log-path", str(work / "logs"),
                         "--quiet", *extra]
    if vars is not None:
        argv += ["--vars", json.dumps(vars, sort_keys=True)]
    res = dbtRunner().invoke(argv)
    nodes = {}
    if res.result is not None and hasattr(res.result, "results"):
        for r in res.result.results:
            nodes[r.unique_id] = r.status
    error = str(res.exception) if res.exception is not None else None
    return bool(res.success), dict(sorted(nodes.items())), error


def load_sources(con, night=None, only=None, hold=()):
    """Load every change file that ends on or before `night` and is new or has changed (or the files named in `only`).

    `hold` lists end dates to leave out, whichever way a file was asked for: a held file stays out of the raw table
    until a load leaves its date off the list. It holds back a load, and takes nothing out that is already loaded.

    Returns the end dates loaded now, in load order. The full file loads once. The dealer's export is refreshed
    to the night, so each build sees the tanks as the dealer had them then."""
    loaded = []
    for f in files.change_files():
        if f["end"] in hold:
            continue
        if only is not None:
            if f["end"] not in only:
                continue
        elif f["end"] > night:
            continue
        elif files.is_loaded(con, f):
            continue
        load_change_file(con, f)
        loaded.append(f["end"])
    if con.execute("select count(*) from raw.full_file").fetchall()[0][0] == 0:
        files.load_full_file(con)
    if night is not None:
        dealer.load_dealer(con, night)
    return loaded


def load_change_file(con, f):
    return files.load_change_file(con, f)
