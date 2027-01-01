"""Shared setup for chapter 11's examples: the season's nights built with the chapter 11 project (with an edit laid on last,
when an example names one), a second project built on a copy of a warehouse so that both hold the same files, nights
and snapshot history, and the state comparison that `dbt ls` makes between two manifests. Each example keeps its own steps:
what it edits, compares and prints. No connection is open while dbt runs (warehouse.dbt asks for that)."""
import contextlib
import os
import shutil
import sys
from pathlib import Path

from lib import nightly, project
from lib import warehouse as w

NIGHT = "2026-12-30"                    # the newest night: the season as it stands at the end of the book's data
KEEP_FLAGGED = "11-change-it-safely/faults/keep-flagged"
LAST_FILE_END = "11-change-it-safely/faults/add-last-file-end"


def season_nights(night=NIGHT):
    """The season's nights up to `night`, in order: the sixteen that nightly.season_plan gives."""
    return [n for n in nightly.season_plan() if n <= night]


@contextlib.contextmanager
def silenced():
    """Send the file descriptor for standard output to nothing while dbt runs. dbt's logger keeps its own stream, so a
    redirect of sys.stdout does not catch its lines; the descriptor does."""
    sys.stdout.flush()
    saved = os.dup(1)
    with open(os.devnull, "w") as null:
        os.dup2(null.fileno(), 1)
        try:
            yield
        finally:
            sys.stdout.flush()
            os.dup2(saved, 1)
            os.close(saved)


def switch_project(work, fault=None):
    """Lay the chapter 11 project in `work` (with `fault` on last, when given) and point the run's warehouse at it."""
    return w.setup(Path(work), project.make_project(work, 11, fault=fault))


def build_nights(work, nights, fault=None):
    """Build `nights` in order in `work`: each night loads its change files and the dealer's export as that night stood,
    then runs dbt, tests included, so the snapshot records each change on its night. Returns the warehouse's path."""
    switch_project(work, fault)
    for n in nights:
        with w.connect() as con:
            w.create_raw(con)
            w.load_sources(con, n)
        ok, _, error = nightly.build(n)
        if not ok:
            raise RuntimeError(error)
    return Path(work) / "warehouse.duckdb"


def copy_warehouse(source, work, fault=None):
    """A second project in `work` on a copy of the warehouse at `source`. The copy holds the same files, nights and
    snapshot history as the build it came from, so a build of the same night on it differs only in the edit."""
    work = Path(work)
    work.mkdir(parents=True, exist_ok=True)
    shutil.copy(source, work / "warehouse.duckdb")
    switch_project(work, fault)
    return work / "warehouse.duckdb"


def build_night(night=NIGHT):
    """One nightly build of `night` on the warehouse the run points at: the files and the dealer's export, then dbt."""
    with w.connect() as con:
        w.create_raw(con)
        w.load_sources(con, night)
    ok, _, error = nightly.build(night)
    if not ok:
        raise RuntimeError(error)


def read(path, sql):
    """The rows of one query on a warehouse that no build is writing to."""
    import duckdb
    with duckdb.connect(str(path), read_only=True) as con:
        return con.sql(sql).fetchall()


def refill_list(path):
    """The refill list a build left: {tank_id: (due day or None, is called)}."""
    rows = read(path, "select tank_id, due_on, is_called from main.refill_list")
    return {tank: (None if due is None else str(due), called) for tank, due, called in rows}


def selected(state, select):
    """The names of the resources that `select` picks, when compared with the manifest in the folder `state`, sorted.
    `dbt ls` only parses the project, so it reads no table and needs no build."""
    from dbt.runner import dbtRunner
    work, proj = w.STATE["work"], w.STATE["project"]
    argv = ["ls", "--select", select, "--state", str(state), "--output", "name",
            "--project-dir", str(proj), "--profiles-dir", str(proj), "--target-path", str(work / "target"),
            "--log-path", str(work / "logs"), "--quiet"]
    with silenced():                                    # dbt ls prints its names; the caller prints them instead
        res = dbtRunner().invoke(argv)
    if not res.success:
        raise RuntimeError(str(res.exception))
    return sorted(res.result)


def parse(work, fault=None):
    """Lay the chapter 11 project in `work` (with `fault` on last, when given) and parse it, so that its manifest describes
    the project. Returns the folder that holds the manifest, for `selected`."""
    switch_project(work, fault)
    with silenced():
        ok, _, error = w.dbt(["parse"])
    if not ok:
        raise RuntimeError(error)
    return save_manifest(work, Path(work) / "state")


def edit(work, file, old, new):
    """Lay the chapter 11 project in `work` and make one edit to it: in `file`, `old` becomes `new`. Raises when `old` isn't
    there exactly once, so that an edit that does nothing can't pass for one that selects nothing."""
    switch_project(work)
    path = Path(work) / "project" / file
    text = path.read_text()
    if text.count(old) != 1:
        raise ValueError(f"{file} holds the text to replace {text.count(old)} times, not once")
    path.write_text(text.replace(old, new))


def digest(path, sql):
    """The digest of one query's rows on a warehouse that no build is writing to (see warehouse.digest)."""
    import duckdb
    with duckdb.connect(str(path), read_only=True) as con:
        return w.digest(con, sql)


def moves_between(a, b):
    """What an edit moved between two builds of one night, read from their warehouses, as a dictionary:

    gained        station-days with no degree days in `a` and some in `b`
    flagged       how many of those hold a reading with a quality flag
    changed       station-days in both builds whose degree days differ in any other way
    lone_days     station-days that only one build has
    tanks         tanks with any figure of the list changed, or on one list only
    lone_tanks    the tanks on one list only, in order
    moved         the tanks on both lists whose due day differs: (tank, due day in `a`, due day in `b`, station-days gained
                  at its station), in order; a tank that isn't due has "none"

    The joins are full joins, because an inner join would leave out a tank or a day that one build lacks."""
    import duckdb
    with duckdb.connect() as con:
        con.execute(f"attach '{a}' as a (read_only)")
        con.execute(f"attach '{b}' as b (read_only)")
        con.execute("""create temp table days as select station, day, x.hdd65 as before, y.hdd65 as after,
            x.station is null or y.station is null as is_lone,
            not is_lone and before is null and after is not null as is_gain
            from a.main.station_days x full join b.main.station_days y using (station, day)""")
        gained, flagged, changed, lone_days = con.sql("""select count(*) filter (where is_gain),
            count(*) filter (where is_gain and exists (select 1 from a.main.readings r
                where r.station = days.station and r.day = days.day and r.qflag is not null)),
            count(*) filter (where not is_lone and not is_gain and before is distinct from after),
            count(*) filter (where is_lone) from days""").fetchall()[0]
        # Gallons are a sum of doubles, so they are rounded: the order of the additions can change the last digits.
        con.execute("""create temp table tanks as select tank_id, coalesce(x.station, y.station) as station,
            x.due_on as before, y.due_on as after, x.tank_id is null or y.tank_id is null as is_lone,
            is_lone or before is distinct from after or x.k_factor is distinct from y.k_factor
            or x.days_counted <> y.days_counted or x.days_without_reading <> y.days_without_reading
            or round(x.gallons_burned, 3) <> round(y.gallons_burned, 3) as is_changed
            from a.main.refill_list x full join b.main.refill_list y using (tank_id)""")
        tanks = con.sql("select count(*) from tanks where is_changed").fetchall()[0][0]
        lone_tanks = [t for (t,) in con.sql("select tank_id from tanks where is_lone order by 1").fetchall()]
        moved = con.sql("""select tank_id, coalesce(before::varchar, 'none'), coalesce(after::varchar, 'none'),
            (select count(*) from days where days.station = tanks.station and is_gain)
            from tanks where not is_lone and before is distinct from after order by 1""").fetchall()
    return dict(gained=gained, flagged=flagged, changed=changed, lone_days=lone_days, tanks=tanks,
                lone_tanks=lone_tanks, moved=moved)


def save_manifest(work, into):
    """Copy the manifest that the last parse or build left in `work` to the folder `into`, as the state for a later
    comparison. Returns the folder."""
    into = Path(into)
    into.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(Path(work) / "target" / "manifest.json", into / "manifest.json")
    return into
