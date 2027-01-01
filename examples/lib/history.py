"""Shared setup for chapter 7's examples: the season's builds up to a night, which keep the dealer's snapshot, and the
snapshot read back from them. Each example keeps its own steps: which versions it reads, and what it prints. No
connection is open while dbt runs (warehouse.dbt asks for that)."""
from pathlib import Path

import duckdb

from lib import nightly, project
from lib import warehouse as w

NIGHT = "2026-11-29"        # tonight, for every example in this chapter


def keep_history(work, night=NIGHT):
    """Build the season's nights up to `night` in `work`, with the chapter 7 project. Each night loads its change files
    and the dealer's export as it stood that night, and the snapshot records what it finds. Returns the warehouse's path,
    which a rebuild takes as `kept_db`."""
    w.setup(Path(work), project.make_project(work, 7))
    for n in [n for n in nightly.season_plan() if n <= night]:
        with w.connect() as con:
            w.create_raw(con)
            w.load_sources(con, n)
        ok, _, error = nightly.build(n)
        if not ok:
            raise RuntimeError(error)
    return Path(work) / "warehouse.duckdb"


def read(path, sql):
    """The rows of one query on a warehouse that no build is writing to."""
    with duckdb.connect(str(path), read_only=True) as con:
        return con.sql(sql).fetchall()


def snapshot_rows(path):
    """How many versions the snapshot holds, over every tank."""
    return read(path, "select count(*) from main.dealer_tanks_snapshot")[0][0]


def versions(path, tank_id):
    """Every version the snapshot holds for one tank, oldest first, as (K-factor, valid from, valid to). The dates are
    the day of the dealer's own change, and the open version's end is None."""
    rows = read(path, f"""select k_factor, dbt_valid_from, dbt_valid_to from main.dealer_tanks_snapshot
        where tank_id = '{tank_id}' order by dbt_valid_from""")
    return [(k, str(start.date()), None if end is None else str(end.date())) for k, start, end in rows]


def refill_list(path):
    """The refill list a build left: {tank_id: (gallons burned, due day or None, is called)}."""
    rows = read(path, "select tank_id, gallons_burned, due_on, is_called from main.refill_list")
    return {tank: (gallons, due, called) for tank, gallons, due, called in rows}


def station_digest(path):
    """The digest of every station-day's degree days. Two builds from the same files give the same digest."""
    with duckdb.connect(str(path), read_only=True) as con:
        return w.digest(con, "select station, day, hdd65 from main.station_days")


def burn_lines(built, kept, tank_id):
    """One tank's burn from 1 October, day by day, two ways, as (days, gallons with the K-factor in force that day,
    gallons with the one K-factor the build used). The degree days are the build's station-days, read as the model reads
    them: a day without them adds nothing. The K in force is the snapshot's version valid on that day."""
    station, k_one = read(built, f"select station, k_factor from main.refill_list where tank_id = '{tank_id}'")[0]
    hdd = dict(read(built, f"""select day, hdd65 from main.station_days
        where station = '{station}' and hdd65 is not null"""))
    kept_versions = versions(kept, tank_id)

    def k_in_force(day):
        """The K-factor of the version valid on `day`: from its start day up to, not including, its end day."""
        return next(k for k, start, end in kept_versions if start <= str(day) and (end is None or str(day) < end))

    days, in_force, one_k = [], [], []
    total_force = total_one = 0.0
    for day in sorted(d for d in hdd if str(d) >= "2026-10-01"):
        total_force += hdd[day] / k_in_force(day)
        total_one += hdd[day] / k_one
        days.append(day)
        in_force.append(total_force)
        one_k.append(total_one)
    return days, in_force, one_k
