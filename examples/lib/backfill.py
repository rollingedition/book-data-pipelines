"""Shared setup for chapter 8's examples: the pipeline as it stood on 30 December, a backfill as one nightly run with a
date range, the batches a backfill is cut into, the record of finished batches, the checks against NOAA's full file by
month, and the calendar of batches. Each example keeps its own steps: what it changes, what it compares and what it
prints. No connection is open while dbt runs (nightly.run_night and nightly.build ask for that)."""
import datetime as dt

from lib import nightly, project, warehouse as w

NIGHT = "2026-12-30"            # the newest night: the pipeline as it stands at the end of the season
JULY, SEPTEMBER = "2026-07-01", "2026-09-30"
NOVEMBER = ("2026-11-01", "2026-11-30")
# Live readings only: a key that a range finds in no source stays in the table as a deleted row, and nothing reads it.
READINGS = "select * from main.readings where not is_deleted"
TABLES = {
    "readings": READINGS,
    "readings, outside November": f"{READINGS} and (day < '2026-11-01' or day > '2026-11-30')",
    "readings, October to December": f"{READINGS} and day >= '2026-10-01'",
    "station_days": "select * from main.station_days",
    "station_days, October to December": "select * from main.station_days where day >= '2026-10-01'",
    "refill_list": "select * from main.refill_list",
}
# Live readings on the left, NOAA's full file on the right, both as the three-line comparison reads them.
LIVE = "(select station, day, element, value_tenths_c, qflag from main.readings where not is_deleted)"
NOAA = "(select station, day, element, value as value_tenths_c, qflag from raw.full_file)"


def start(work):
    """Point the run at `work` with chapter 8's project, and build the pipeline on NIGHT from every change file, NOAA's
    full file and the dealer's export. The book's copy of the change files starts on 1 October, and so do the readings. One
    build has none of the dbt snapshot's earlier versions, so its refill list isn't the one the season's nights gave."""
    w.setup(work, project.make_project(work, 8))
    with w.connect() as con:
        w.create_raw(con)
        w.load_sources(con, NIGHT)
    ok, _, error = nightly.build(NIGHT)
    if not ok:
        raise RuntimeError(error)


def digests(tables=TABLES):
    """The digest of every column of each table, by name: of the live rows only, for the readings."""
    with w.connect() as con:
        return {name: w.digest(con, sql) for name, sql in tables.items()}


def backfill(first, last):
    """One nightly run for NIGHT with a range: every reading of the days `first` to `last` is rebuilt from its source, and
    the models after it are built as usual. The range is recorded only when the whole build has succeeded, tests
    included. A run that stops before that line leaves no record, so it runs again, which changes nothing."""
    loaded, ok, _, error = nightly.run_night(NIGHT, {"backfill_from": first, "backfill_to": last})
    if not ok:
        raise RuntimeError(error or f"the build of {first} to {last} failed")
    with w.connect() as con:
        con.execute("""create table if not exists main.finished_batches
            (batch_start date, batch_end date, primary key (batch_start, batch_end))""")
        con.execute("insert or ignore into main.finished_batches values (?, ?)", [first, last])
    return loaded


def batches(first=JULY, last=SEPTEMBER, days=7):
    """A backfill cut into consecutive batches of `days` days, the last one shorter, as (first, last) date strings."""
    start_day, end = dt.date.fromisoformat(first), dt.date.fromisoformat(last)
    cut = []
    while start_day <= end:
        stop = min(start_day + dt.timedelta(days=days - 1), end)
        cut.append((start_day.isoformat(), stop.isoformat()))
        start_day = stop + dt.timedelta(days=1)
    return cut


def finished(con):
    """The batches the record holds, in order, as (first, last) date strings. Empty before any backfill."""
    if not con.execute("select count(*) from information_schema.tables where table_schema = 'main' and table_name = "
                       "'finished_batches'").fetchone()[0]:
        return []
    rows = con.execute("select batch_start, batch_end from main.finished_batches order by all").fetchall()
    return [(str(first), str(last)) for first, last in rows]


def run_batches(plan):
    """Run each batch of `plan` that the record doesn't hold, in order, one nightly run each. A batch is skipped only when
    both its days match, so a different cut runs. Raises at the first batch that fails. Returns the number run."""
    with w.connect() as con:
        done = finished(con)
    waiting = [batch for batch in plan if batch not in done]
    for first, last in waiting:
        backfill(first, last)
    return len(waiting)


def full_refresh():
    """A full refresh of NIGHT that keeps what was backfilled: its range runs from the earliest start in the record to the
    latest end, so days between two backfills are filled too. Raises if the build failed. Returns the range."""
    with w.connect() as con:
        done = finished(con)
    span = (min(first for first, _ in done), max(last for _, last in done)) if done else None
    variables = {"backfill_from": span[0], "backfill_to": span[1]} if span else None
    ok, _, error = nightly.build(NIGHT, extra_vars=variables, full_refresh=True)
    if not ok:
        raise RuntimeError(error or "the full refresh failed")
    return span


def days_reported(con, first, last):
    """For every station in the readings, the number of days from `first` to `last` with both a high and a low."""
    return dict(con.execute("""
        select station, count(*) filter (where elements = 2) from (
            select station, day, count(distinct element) filter (where day between ? and ?) as elements
            from main.readings where not is_deleted group by station, day)
        group by station""", [first, last]).fetchall())


def by_month(con):
    """Each month's live readings against NOAA's full file, reading by reading: how many came from the full file and how
    many from change rows, and the missing, extra and different counts. Rows are (month, live, from_file, from_changes,
    missing, extra, different)."""
    return con.execute(f"""
        select strftime(coalesce(l.day, n.day), '%Y-%m') as month,
               count(l.station) as live,
               count(*) filter (where l.source = 'full_file') as from_full_file,
               count(*) filter (where l.source = 'changes') as from_changes,
               count(*) filter (where l.station is null) as missing,
               count(*) filter (where n.station is null) as extra,
               count(*) filter (where l.station is not null and n.station is not null
                                and (l.value_tenths_c is distinct from n.value_tenths_c
                                     or l.qflag is distinct from n.qflag)) as different
        from (select station, day, element, value_tenths_c, qflag, source from main.readings where not is_deleted) l
        full join (select station, day, element, value as value_tenths_c, qflag from raw.full_file) n
          on l.station = n.station and l.day = n.day and l.element = n.element
        group by 1 order by 1""").fetchall()


def plant_november(con, station):
    """Damage November as a bad load might. Add five degrees Celsius to every reading of one station, mark one withdrawn
    reading live again, and add one that no source holds. Returns the number of readings whose value changed."""
    changed = con.execute("""update main.readings set value_tenths_c = value_tenths_c + 50
        where station = ? and day between '2026-11-01' and '2026-11-30' and not is_deleted""", [station]).fetchall()[0][0]
    con.execute("""update main.readings set is_deleted = false, value_tenths_c = 100 where (station, day, element) in
        (select station, day, element from main.readings
         where is_deleted and day between '2026-11-01' and '2026-11-30' order by all limit 1)""")
    con.execute("""insert into main.readings (station, day, element, value_tenths_c, is_deleted, source)
        values ('USC00000000', '2026-11-15', 'TMAX', 100, false, 'changes')""")
    return changed


def days_in(plan):
    """The number of days the batches of `plan` cover."""
    return sum((dt.date.fromisoformat(last) - dt.date.fromisoformat(first)).days + 1 for first, last in plan)


def calendar(plan, done, name):
    """Draw the batches as a calendar: one row a batch, each bar across its days from 1 July to 1 October. A finished
    batch is drawn solid in the accent colour; one not yet run is hatched, so the two read apart without colour."""
    from lib.figures import ACCENT, INK, MUTED, new_figure, save
    origin = dt.date.fromisoformat(JULY)
    fig, ax = new_figure(height=3.4)
    for row, (first, last) in enumerate(plan):
        left = (dt.date.fromisoformat(first) - origin).days
        width = (dt.date.fromisoformat(last) - dt.date.fromisoformat(first)).days + 1
        is_done = (first, last) in done
        ax.barh(row, width, left=left, height=0.7, color=ACCENT if is_done else MUTED,
                hatch=None if is_done else "////", edgecolor=ACCENT if is_done else INK, linewidth=0.6)
    ax.set_yticks(range(len(plan)), [f"batch {n + 1}" for n in range(len(plan))])
    ax.invert_yaxis()
    ax.set_xticks([0, 31, 62, 92], ["1 July", "1 August", "1 September", "1 October"])
    ax.set_xlim(0, 92)
    ax.grid(axis="y", visible=False)
    save(fig, name)
