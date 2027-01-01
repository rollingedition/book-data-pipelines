"""Chapter 1's first version of the pipeline: the least that loads, and the rough dbt project run over it.

`load_change_rows` inserts every row of every change file that ends by the night, and it inserts them again each time
it runs, because nothing records what was loaded before. Chapter 2 replaces it with a load that records each file.
`build` runs the rough project over the rows as they are. `values_noaa_changed` says, for the readings the load
lacks, whether NOAA's value was already loaded. `noaa_called_tanks` gives NOAA's answer for the same night,
counting each station and day once, from NOAA's full file. The rough project is in
examples/dbt/01-build-the-refill-pipeline, and nothing carries over from it.
"""
from pathlib import Path

from lib import dealer, files, warehouse as w

PROJECT = Path(__file__).resolve().parent.parent / "dbt" / "01-build-the-refill-pipeline"


def load_change_rows(con, night):
    """Insert each change file's rows, in order of end date, into raw.reading_changes. Returns the files loaded."""
    loaded = [f for f in files.change_files() if f["end"] <= night]
    for f in loaded:
        con.execute("""
            insert into raw.reading_changes (file_end, row_no, kind, station, day, element, value, mflag, qflag,
                                            sflag, obs_time)
            select ?::date, row_number() over (), kind, id, strptime(date, '%Y%m%d')::date, element, value::int,
                   mflag, qflag, sflag, obs_time
            from read_csv(?, header=true, all_varchar=true)
            """, [f["end"], str(f["path"])])
    return loaded


def build(work, night):
    """Load the rows, load the dealer's tanks as they stood on the night, and run the rough project with dbt.

    Returns (an open connection to the warehouse, dbt's status for each model). Every call loads the files again,
    so a second call on the same work folder doubles the rows."""
    w.setup(work, PROJECT)
    con = w.connect()
    w.create_raw(con)
    load_change_rows(con, night)
    dealer.load_dealer(con, night)
    con.close()  # dbt writes to the same file, so no connection of ours is open while it runs
    ok, nodes, error = w.dbt(["build"], vars={"night": night})
    if not ok:
        raise RuntimeError(error)
    return w.connect(), nodes


def called_tanks(con, readings):
    """The tanks that the degree-day arithmetic calls, from `readings`: a SQL query of station, day, element and value
    for 1 October to 29 November. Each station and day counts once, as the high and low it holds, and a tank burns
    from its fill date on. A tank with no readings burns nothing, so it is never called."""
    rows = con.sql(f"""
        with station_days as (
          select station, day,
                 max(case when element = 'TMAX' then value end) as tmax,
                 max(case when element = 'TMIN' then value end) as tmin
          from ({readings})
          group by station, day),
        degree_days as (
          select station, day, greatest(0, 65 - ((tmax + tmin) / 20.0 * 9 / 5 + 32)) as hdd
          from station_days
          where tmax is not null and tmin is not null),
        burn as (
          select t.tank_id, coalesce(sum(d.hdd), 0) / t.k_factor as gallons
          from raw.dealer_tanks t
          left join degree_days d on d.station = t.station and d.day >= t.filled_on
          where t.removed_on is null
          group by t.tank_id, t.k_factor)
        select tank_id from burn where round(gallons, 6) >= 175 order by tank_id
        """).fetchall()
    return {row[0] for row in rows}


def noaa_called_tanks(con):
    """The tanks NOAA's full file calls for the night of 29 November. The full file also holds readings NOAA sent after
    the night, which the pipeline could not have had on the night: this is NOAA's answer, not a forecast of the
    rough list."""
    return called_tanks(con, """select station, day, element, value from raw.full_file
        where day between '2026-10-01' and '2026-11-29' and element in ('TMAX', 'TMIN')""")


def distinct_inserts_called_tanks(con):
    """The tanks called when each distinct reading counts once, however many insert rows it has: the rough list with
    its repeats removed, and nothing else changed."""
    return called_tanks(con, """select distinct station, day, element, value from raw.reading_changes
        where kind = 'insert' and day between '2026-10-01' and '2026-11-29' and element in ('TMAX', 'TMIN')""")


def repeats(con):
    """Readings with two or more insert rows by the night, as (readings, readings with one value in every insert row,
    readings with a delete between their first and last insert)."""
    return con.sql("""
        with twice as (
          select station, day, element, min(file_end) as first_file, max(file_end) as last_file,
                 count(distinct value) as values_seen
          from raw.reading_changes where kind = 'insert'
          group by station, day, element having count(*) >= 2)
        select count(*), count(*) filter (where values_seen = 1),
               count(*) filter (where exists (select 1 from raw.reading_changes d
                   where d.kind = 'delete' and d.station = twice.station and d.day = twice.day
                     and d.element = twice.element and d.file_end between twice.first_file and twice.last_file))
        from twice
        """).fetchall()[0]


def values_noaa_changed(con):
    """Of the readings that `lacking` holds and that have an insert row, how many had NOAA's final value in the last
    change row loaded, and how many reached that value only after the night: (had_it, changed_after)."""
    return con.sql("""
        with last_row as (
          select l.station, l.day, l.element, l.value as final_value,
                 arg_max(c.kind, c.file_end) as last_kind, arg_max(c.value, c.file_end) as last_value
          from lacking l join raw.reading_changes c using (station, day, element)
          group by all)
        select count(*) filter (where last_kind = 'update' and last_value = final_value),
               count(*) filter (where last_kind = 'delete' or last_value <> final_value)
        from last_row""").fetchall()[0]
