"""Shared setup and queries for chapter 6's examples: load every change file, run the pipeline night by night, read back
what a build left, and compare it with NOAA's full file or with another build. Each example keeps its own steps: what it
sorts, compares or changes, and what follows. No connection is open while dbt runs (warehouse.dbt asks for that)."""
import datetime
from dataclasses import dataclass

from lib import files, nightly, project, refill
from lib import warehouse as w

# The two sides of every reconciliation in the chapter: the table's live rows, and NOAA's full file for the same days.
LIVE = "(select station, day, element, value_tenths_c, qflag from main.readings where not is_deleted)"
NOAA = """(select station, day, element, value as value_tenths_c, qflag from raw.full_file
    where day between '2026-10-01' and '2026-12-30')"""


def load_every_file(work):
    """A connection to a new warehouse in `work` that holds every change file, loaded in order. No dbt project is made."""
    w.setup(work, work)
    con = w.connect()
    w.create_raw(con)
    for f in files.change_files():
        files.load_change_file(con, f)
    return con


def start(work, chapter):
    """Point the run at `work`, with the dbt project as that chapter has it, and create the raw tables."""
    w.setup(work, project.make_project(work, chapter))
    with w.connect() as con:
        w.create_raw(con)


def build_night(night, **variables):
    """Load the change files that end by `night` and the dealer's tanks as of it, then build with dbt, tests included.
    `list_day` makes the refill list stand for an earlier night than the readings do. Raises if the build failed."""
    with w.connect() as con:
        w.load_sources(con, night)
    ok, _, error = nightly.build(night, extra_vars=variables)
    if not ok:
        raise RuntimeError(error)


def reconcile(con):
    """Print missing, extra and different for the live rows against NOAA's full file, on the value and the quality flag."""
    return w.compare(con, LIVE, NOAA, cols=("value_tenths_c", "qflag"))


def deleted(con):
    """The keys of the rows that the table holds as deleted, as a set of (station, day, element)."""
    return set(con.sql("select station, day, element from main.readings where is_deleted").fetchall())


def keys_in_file(con, file_end, kind=None):
    """The keys that one change file has rows for, as a set; with `kind`, only its rows of that kind."""
    return set(con.execute("""select station, day, element from raw.reading_changes
        where file_end = $1 and ($2 is null or kind = $2)""", [file_end, kind]).fetchall())


def last_change(con, station, day, element):
    """The newest change row for a reading, as (kind, the file's end date)."""
    return con.execute("""select kind, file_end from raw.reading_changes where station = ? and day = ? and element = ?
        order by file_end desc, row_no desc limit 1""", [station, day, element]).fetchall()[0]


@dataclass(frozen=True)
class Built:
    """What one build left. `due`, `gaps` and `gallons` are by tank: the due day or None, the days without a reading, and
    the gallons burned. `hdd` is {(station, day): degree days}, with no entry for a day that has none. `tanks` holds
    (tank, station, K-factor, fill day) for each tank on the books."""
    due: dict
    gaps: dict
    gallons: dict
    days_counted: int
    hdd: dict
    tanks: list

    @property
    def called(self):
        return {tank for tank, day in self.due.items() if day is not None}


def read_build():
    """The refill list that the newest build left, with the degree days and the tanks it was made from."""
    with w.connect() as con:
        rows = con.sql("""select tank_id, due_on, days_without_reading, gallons_burned, days_counted, is_called
            from main.refill_list""").fetchall()
        assert all(is_called == (due is not None) for _, due, *_, is_called in rows)
        hdd = {(s, d): h for s, d, h in con.sql("select station, day, hdd65 from main.station_days where hdd65 is not null").fetchall()}
        tanks = con.sql("select tank_id, station, k_factor, filled_on from raw.dealer_tanks where removed_on is null").fetchall()
    return Built({r[0]: r[1] for r in rows}, {r[0]: r[2] for r in rows}, {r[0]: r[3] for r in rows},
                 sum(r[4] for r in rows), hdd, tanks)


def compare_lists(first, second):
    """Print how the list in `second` differs from the one in `first`, tank by tank, for the night of 29 November. Returns
    ({tank called on both with another due day: days it moved, minus for earlier}, tanks called only by `second`)."""
    both = first.called & second.called
    moved = {tank: (second.due[tank] - first.due[tank]).days for tank in sorted(both) if second.due[tank] != first.due[tank]}
    new = sorted(second.called - first.called)
    print("tanks on the books, 29 November:", len(first.due))
    print("called as built, 29 November:", len(first.called))
    print("called from the final readings, 29 November:", len(second.called))
    print("called on both, due the same day:", len(both) - len(moved))
    print("called on both, due another day:", len(moved))
    print("due earlier in the final readings:", sum(days < 0 for days in moved.values()))
    print("due later in the final readings:", sum(days > 0 for days in moved.values()))
    print("largest move, days:", max(abs(days) for days in moved.values()))
    print("called only from the final readings:", len(new))
    print("called only as built:", len(first.called - second.called))
    return moved, new


def trace_later(con, first, second, moved):
    """For each tank due later in `second`: both due days, and the days whose low NOAA withdrew between the two builds.
    Each such day keeps its high, so it has a reading and no degree days."""
    station_of = {tank: station for tank, station, *_ in first.tanks}
    for tank in (tank for tank, days in moved.items() if days > 0):
        lost = sorted(day for station, day in first.hdd if station == station_of[tank] and (station, day) not in second.hdd)
        for day in lost:
            assert last_change(con, station_of[tank], day, "TMIN") == ("delete", datetime.date(2026, 12, 5))
            assert last_change(con, station_of[tank], day, "TMAX")[0] != "delete"
        print(f"{tank}, due day as built:", first.due[tank].isoformat())
        print(f"{tank}, due day from the final readings:", second.due[tank].isoformat())
        print(f"{tank}, days whose low NOAA withdrew after the night:", len(lost))


def days_to(night, filled_on):
    """Every date from a tank's fill day to the night, both included."""
    return [filled_on + datetime.timedelta(days=i) for i in range((datetime.date.fromisoformat(night) - filled_on).days + 1)]


def open_days(hdd, tanks, names, night):
    """For the named tanks, the days up to the night with no degree days, added up. Unlike the list's own count, this one
    doesn't stop at the day a tank is due, so two builds are counted over the same days."""
    return sum((station, day) not in hdd for tank, station, _, filled_on in tanks if tank in names
               for day in days_to(night, filled_on))


def due_days(hdd, tanks, night):
    """Each tank's due day worked out by hand from any set of degree days, or None if it isn't due by the night."""
    due = {}
    for tank, station, k_factor, filled_on in tanks:
        days = [day.isoformat() for day in days_to(night, filled_on)]
        by_day = {day.isoformat(): hdd.get((station, day)) for day in days_to(night, filled_on)}
        found = refill.due_on(by_day, dict.fromkeys(days, k_factor))
        due[tank] = None if found is None else datetime.date.fromisoformat(found)
    return due


def station_averages(hdd):
    """Each station's average degree days, over the days that have them."""
    by_station = {}
    for (station, _), value in sorted(hdd.items()):
        by_station.setdefault(station, []).append(value)
    return {station: sum(values) / len(values) for station, values in by_station.items()}
