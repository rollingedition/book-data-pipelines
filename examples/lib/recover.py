"""Shared setup for the chapter 10 examples: the chapter's project with a slow model added to the run's copy, the builds
of a list of nights (with a fault laid on when asked), a child process that runs a build so that it can be killed, and
the digests the examples compare. Each example keeps its own steps and what it prints. No connection is open while dbt
runs (warehouse.dbt asks for that)."""
import contextlib
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import duckdb

from lib import files, nightly, project
from lib import warehouse as w
from lib.incremental import TABLES

# A model that takes about a second. Its pre-hook writes the marker file when the build reaches it, before the model's
# SQL runs, so the kill lands as that SQL starts: a harness waits for that file, never for a time.
SLOW_MODEL = """-- Slow on purpose, for the kill: the pre-hook writes the marker when the build reaches this model.
{{ config(materialized='table', pre_hook="copy (select 'started') to '" ~ var('marker') ~ "' (format csv)") }}
select s.station, s.day, s.hdd65, t.x as k, hash(s.station, s.day, t.x) as h
from {{ ref('station_days') }} s cross join range(0, {{ var('width', 400) }}) t(x)
"""
FAULT = "10-recover-and-notice/faults/failing-model"  # a whole station_days.sql, laid on last when an example asks
WIDTH = 400  # rows per station-day: the model's size, and so its run time


@contextlib.contextmanager
def quiet():
    """Send what dbt prints during a build to nowhere, at the file-descriptor level, since dbt writes its error report
    to the process's output directly. The report names whichever bad value a thread reaches first, which can differ
    from one run to the next, so the examples print their own lines instead."""
    sys.stdout.flush()
    sys.stderr.flush()
    saved = os.dup(1), os.dup(2)
    with open(os.devnull, "w") as null:
        os.dup2(null.fileno(), 1)
        os.dup2(null.fileno(), 2)
        try:
            yield
        finally:
            sys.stdout.flush()
            sys.stderr.flush()
            os.dup2(saved[0], 1)
            os.dup2(saved[1], 2)
            os.close(saved[0])
            os.close(saved[1])


def make_project(work, fault=None, slow=False):
    """The chapter 10 project in `work`, with `fault` laid on last, and the slow model added when `slow` is set. Both
    go into this run's copy, never into the book's folder."""
    w.setup(work, project.make_project(work, 10, fault))
    if slow:
        (Path(work) / "project" / "models" / "marts" / "slow_station_days.sql").write_text(SLOW_MODEL)
    return Path(work) / "project"


def build_nights(work, nights, fault=None, extra=None, slow=False, hold=()):
    """Build the nights in order, each after loading its files, with the chapter 10 project in `work` (see make_project).
    The files whose end dates are in `hold` stay out. A build that fails ends the list. Returns {night: (ok, nodes, error)}."""
    make_project(work, fault, slow)
    done = {}
    for n in nights:
        with w.connect() as con:
            w.create_raw(con)
            w.load_sources(con, n, hold=hold)
        with quiet():
            done[n] = nightly.build(n, extra)
        if not done[n][0]:
            break
    return done


def start_build(work, marker):
    """A child process that runs `dbt build` on the slow model, so the parent can kill it. Returns the process."""
    code = "import sys; from dbt.runner import dbtRunner; r = dbtRunner().invoke(sys.argv[1:]); sys.exit(0 if r.success else 1)"
    proj = Path(work) / "project"
    variables = {"night": "2026-11-29", "marker": str(marker), "width": WIDTH}
    args = ["build", "--select", "slow_station_days", "--project-dir", str(proj), "--profiles-dir", str(proj),
            "--target-path", str(Path(work) / "target"), "--log-path", str(Path(work) / "logs"), "--quiet",
            "--vars", json.dumps(variables, sort_keys=True)]
    return subprocess.Popen([sys.executable, "-c", code, *args], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def wait_for_marker(proc, marker):
    """Wait until the marker file says the model has started, and return whether the build was still running then. The
    wait ends when the marker appears or the build exits, never after a set time."""
    while not marker.exists():
        if proc.poll() is not None:
            raise RuntimeError("the build ended before it reached the slow model")
        time.sleep(0.02)
    return proc.poll() is None


def table_digest(work, sql):
    """The digest of one table's business columns, read from the run's warehouse when no build is writing to it."""
    with duckdb.connect(str(Path(work) / "warehouse.duckdb"), read_only=True) as con:
        return w.digest(con, sql)


def tables_digests(work):
    """The digest of each of `readings`, `station_days` and `refill_list`, keyed by table name, as the chapter 5 check."""
    return {name: table_digest(work, sql) for name, sql in TABLES.items()}


def slow_digest(work):
    """The digest of the slow model's table, taken over integer aggregates: a row count, and sums of its integer columns.
    A sum of integers is exact in any order, so the digest is the same on every read, and a changed row changes it."""
    with duckdb.connect(str(Path(work) / "warehouse.duckdb"), read_only=True) as con:
        row = con.sql("select count(*), sum(k), sum(h), count(distinct (station, day)) from main.slow_station_days")
        return hashlib.sha256(repr(row.fetchall()[0]).encode()).hexdigest()[:10]


def run_nodes(nodes, names, status=None):
    """Node names, sorted, for the nodes of one dbt result (by status when given), with each test's name in place of
    its ID: dbt's ID of a generic test ends in a hash that a reader can't use."""
    return sorted(names.get(k, k) for k, v in nodes.items() if status is None or v == status)


def node_names(work):
    """Each node's name in the run's last dbt manifest, keyed by unique ID."""
    manifest = json.loads((Path(work) / "target" / "manifest.json").read_text())
    return {v["unique_id"]: v["name"] for section in ("nodes", "unit_tests") for v in manifest.get(section, {}).values()}


def list_called(work):
    """How many tanks the refill list calls, and how many it holds, as (called, on the list)."""
    with duckdb.connect(str(Path(work) / "warehouse.duckdb"), read_only=True) as con:
        return con.sql("select count(*) filter (where is_called), count(*) from main.refill_list").fetchall()[0]


def rerun(work, marker):
    """Run the killed build again, in this process, on the slow model alone. Returns (ok, nodes, error)."""
    variables = {"night": "2026-11-29", "marker": str(marker), "width": WIDTH}
    with quiet():
        return w.dbt(["build", "--select", "slow_station_days"], vars=variables)


def replay():
    """An in-memory warehouse with the raw change rows of every file, loaded in load order. For the volume check's look
    back over the season, which needs no dbt."""
    con = duckdb.connect()
    w.create_raw(con)
    for f in files.change_files():
        files.load_change_file(con, f)
    return con


def connection(work):
    """A read-only connection to the run's warehouse, for the replay. Close it before the next build."""
    return duckdb.connect(str(Path(work) / "warehouse.duckdb"), read_only=True)


def live_readings(work):
    """How many readings the table holds live, after the last build."""
    with connection(work) as con:
        return con.sql("select count(*) from main.readings where not is_deleted").fetchall()[0][0]


def warehouse(work):
    """The run's warehouse file, for the readers that take a path (history.refill_list, for one)."""
    return Path(work) / "warehouse.duckdb"


def season_silence(first="2026-10-02", last="2026-12-30"):
    """The days of the season, the change files' end dates, and the runs of consecutive days with no file, in order.
    Each run is a list of dates, so the longest one is the longest silence."""
    import datetime as dt
    days = [dt.date.fromisoformat(first) + dt.timedelta(n) for n in range((dt.date.fromisoformat(last) - dt.date.fromisoformat(first)).days + 1)]
    ends = sorted({dt.date.fromisoformat(f["end"]) for f in files.change_files()})
    runs, run = [], []
    for d in (d for d in days if d not in ends):
        if run and (d - run[-1]).days > 1:
            runs.append(run)
            run = []
        run.append(d)
    runs.append(run)
    return days, ends, runs


def age(ends, morning):
    """How many days old the newest file is at 6 a.m. on `morning`, for the file dates `ends`. Chapter 9's tick at that
    hour takes a file as here once its end date has passed, so a file that ends on `morning` itself doesn't count yet."""
    return (morning - max(e for e in ends if e < morning)).days
