"""Shared setup for the chapter 5 examples: start a run with the chapter's dbt project, load the change files that are
due by a night (leaving out a held file when asked), build, load every file for one build, load files in any order
and build every few of them, and compare tables by digest, by the three counts, or with the change rows they were built
from. Each example keeps its own steps: the shortcut, the comparison and what it prints. No connection is open while dbt
runs (warehouse.dbt asks for that)."""
import csv

import duckdb

from lib import dealer, files, nightly, project, warehouse as w

END = "2026-12-30"
HELD = "2026-11-29"  # the file the chapter holds back: NOAA sent it on time, and it is loaded late on purpose
SQL = "select station, day, element, value_tenths_c, qflag, is_deleted from main.readings"
TABLES = {  # each table's business columns: run records and dbt's own columns are left out
    "readings": SQL,
    "station_days": "select station, day, high_tenths_c, low_tenths_c, high_f, low_f, hdd65 from main.station_days",
    "refill_list": """select tank_id, station, size_gal, k_factor, days_counted, days_without_reading, gallons_burned,
                      due_on, is_called from main.refill_list""",
}
# The data test that chapter 4 doesn't have: it compares `readings` with the change rows it was built from, and returns a
# row for each reading that is missing, extra, or unlike its last change row. A full join keeps the keys of both sides.
UNLIKE_LAST_CHANGE = """
with last_change as (
  select station, day, element, kind = 'delete' as is_deleted,
         case when kind = 'delete' then null else value end as value_tenths_c,
         case when kind = 'delete' then null else qflag end as qflag
  from main.stg_reading_changes
  qualify row_number() over (partition by station, day, element
                             order by file_end desc, row_no desc) = 1
)
select station, day, element, c.is_deleted as should_be_deleted, r.is_deleted
from last_change c
full join main.readings r using (station, day, element)
where c.is_deleted is distinct from r.is_deleted
   or c.value_tenths_c is distinct from r.value_tenths_c
   or c.qflag is distinct from r.qflag
"""


def scalar(con, sql, params=None):
    """The one value that a query returns."""
    return con.execute(sql, params or []).fetchall()[0][0]


def start(work, fault=None):
    """Point the run at `work` with the chapter's project, its fault (if named) laid on last, and create the raw tables."""
    w.setup(work, project.make_project(work, 5, fault=fault))
    con = w.connect()
    w.create_raw(con)
    con.close()


def load_due(night, held=None, held_until=None):
    """Load every change file that ends by `night` and isn't loaded yet. `held` stays out while the night is on or
    before `held_until`, so it can arrive late."""
    con = w.connect()
    for f in files.change_files():
        if f["end"] > night or (f["end"] == held and night <= held_until) or files.is_loaded(con, f):
            continue
        files.load_change_file(con, f)
    dealer.load_dealer(con, night)   # the dealer's export as it stood that night, for the refill list
    con.close()


def build(night, full_refresh=False):
    """`dbt build` for a night, with the models and tests run together. Returns the results; raises if it failed.
    With `full_refresh`, an incremental model ignores what its table holds and is built from all its input."""
    ok, nodes, error = nightly.build(night, full_refresh=full_refresh)
    if not ok:
        raise RuntimeError(error)
    return nodes


def one_build(work, fault=None):
    """Every file loaded, then one build on the newest night: the table a full rebuild gives. Returns the results."""
    start(work, fault)
    con = w.connect()
    w.load_sources(con, END)
    con.close()
    return build(END)


def arrive(work, order, every, fault=None):
    """Load one change file at a time in `order`, building after every `every` files and after the last. Returns
    (readings digest, readings rows, readings keys, builds)."""
    start(work, fault)
    by_end = {f["end"]: f for f in files.change_files()}
    builds = 0
    for i, end in enumerate(order, 1):
        con = w.connect()
        files.load_change_file(con, by_end[end])
        con.close()
        if i % every == 0 or i == len(order):
            build(END)
            builds += 1
    con = w.connect()
    result = (w.digest(con, SQL), con.sql("select count(*) from main.readings").fetchall()[0][0],
              con.sql("select count(*) from (select distinct station, day, element from main.readings)").fetchall()[0][0],
              builds)
    con.close()
    return result


def digests(con, tables=TABLES):
    """The digest of each table, by name."""
    return {name: w.digest(con, sql) for name, sql in tables.items()}


def compare(con, label):
    """Three lines against the table `one.main.readings` (an attached build): missing, extra and different, in that
    order, each labelled with `label` so that a run with two comparisons prints two distinct sets."""
    same = "station, day, element"
    diff = ("t.value_tenths_c is distinct from o.value_tenths_c or t.qflag is distinct from o.qflag "
            "or t.is_deleted is distinct from o.is_deleted")
    counts = [con.sql(f"select count(*) from (select {same} from one.main.readings except select {same} from main.readings)").fetchall()[0][0],
              con.sql(f"select count(*) from (select {same} from main.readings except select {same} from one.main.readings)").fetchall()[0][0],
              con.sql(f"select count(*) from main.readings t join one.main.readings o using ({same}) where {diff}").fetchall()[0][0]]
    for name, n in zip(("missing", "extra", "different"), counts):
        print(f"{label}, {name}: {n}")


def first_lost(con):
    """The first reading, in order, that the table in `main` lacks and the attached build `one` holds, with its change rows."""
    station, day, element = con.sql("""select o.station, o.day, o.element from one.main.readings o
        anti join main.readings r using (station, day, element) order by 1, 2, 3 limit 1""").fetchall()[0]
    changes = con.execute("""select file_end, row_no, kind, value from raw.reading_changes
        where station = ? and day = ? and element = ? order by file_end, row_no""", [station, day, element]).fetchall()
    assert [str(end) for end, *_ in changes] == [HELD]   # the reading's only change row is in the held file
    return station, day, element, changes


def open_against(work, one):
    """A connection to the warehouse in `work`, with the one-build warehouse in `one` attached as `one`, read-only."""
    con = duckdb.connect(str(work / "warehouse.duckdb"))
    con.execute(f"attach '{one / 'warehouse.duckdb'}' as one (read_only)")
    return con


def edited_copy(work, end, edited, dropped):
    """A copy, in `work`, of the change file that ends on `end`, with 50 added to one reading's value (five degrees
    Celsius) and another reading's row left out. Returns the file's entry, pointing at the copy: same name, same dates."""
    f = next(f for f in files.change_files() if f["end"] == end)
    with open(f["path"], newline="") as source:
        header, *rows = csv.reader(source)
    place = [header.index(name) for name in ("id", "date", "element")]
    value = header.index("value")
    named = {tuple(str(part).replace("-", "") for part in key): key for key in (edited, dropped)}   # dates as 20261114
    kept = []
    for row in rows:
        key = named.get(tuple(row[i] for i in place))
        if key == dropped:
            continue
        if key == edited:
            row[value] = str(int(row[value]) + 50)
        kept.append(row)
    assert len(kept) == len(rows) - 1
    with open(work / f["file"], "w", newline="") as target:
        csv.writer(target).writerows([header, *kept])
    return dict(f, path=work / f["file"])


def sent_once(con, end):
    """The first two readings, in order, whose only change row so far is an insert in the file that ends on `end`."""
    return con.execute("""select station, day, element from raw.reading_changes group by all
        having count(*) = 1 and min(file_end) = ? and min(kind) = 'insert' order by all limit 2""", [end]).fetchall()


def season_duplicates(work, fault):
    """The season's nights in a run with `fault` laid on. Returns the counts by name. `grew` is the keys that had one row
    before a build and two or more after it; `wrong` is the keys with one row that isn't their last change row's state,
    and `hidden` is those of them that the table marks as deleted though their last change row is live."""
    start(work, fault)
    before, grew = {}, 0
    for night in nightly.season_plan():
        load_due(night)
        build(night)   # raises if the merge fails
        con = w.connect()
        after = {tuple(key): n for *key, n in con.sql(
            "select station, day, element, count(*) from main.readings group by all").fetchall()}
        con.close()
        grew += sum(before.get(key) == 1 and n > 1 for key, n in after.items())
        before = after
    con = w.connect()
    single = f"""from ({UNLIKE_LAST_CHANGE}) join (select station, day, element from main.readings group by all
        having count(*) = 1) using (station, day, element)"""
    counts = {
        "rows": sum(after.values()), "keys": len(after), "repeated": sum(n > 1 for n in after.values()), "grew": grew,
        "wrong": scalar(con, f"select count(*) {single}"),
        "hidden": scalar(con, f"select count(*) {single} where is_deleted and not should_be_deleted"),
        "changed_twice": scalar(con, """select count(*) from (select station, day, element from raw.reading_changes
            group by all having count(*) > 1)"""),
        "most_in_a_file": scalar(con, """select max(n) from (select count(*) as n from raw.reading_changes
            group by file_end, station, day, element)"""),
    }
    con.close()
    return counts


def small_write(strategy, table, batch):
    """Write `batch` into `table`, each a list of (key, value) rows, with one strategy. Returns the rows for key 1."""
    db = duckdb.connect()
    db.execute("create table t (k int, v int)")
    db.execute("create table s (k int, v int)")
    for name, rows in (("t", table), ("s", batch)):
        for row in rows:
            db.execute(f"insert into {name} values (?, ?)", row)
    if strategy == "merge":
        db.execute("""merge into t using s on t.k = s.k
            when matched then update set v = s.v
            when not matched then insert (k, v) values (s.k, s.v)""")
    else:   # delete+insert: remove the batch's keys, then insert every row of the batch
        db.execute("delete from t where k in (select k from s)")
        db.execute("insert into t select k, v from s")
    return scalar(db, "select count(*) from t where k = 1")
