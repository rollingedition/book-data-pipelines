"""The volume check: how much of the live data one night's file removes.

`share_before_load` is the guard itself. It reads the file and the raw table before the load, and writes nothing, so a
file that it stops was never in the table. The other functions look back: they replay the change rows of files that are
loaded, to work out what each night removed. None of them needs dbt. A key is live when its last change row, in load
order, is not a delete."""
from lib import warehouse as w

_LIVE_AFTER = """
with rows as (select station, day, element, kind, file_end, row_no from raw.reading_changes
              where file_end <= ?),
last as (select *, row_number() over (partition by station, day, element
                                      order by file_end desc, row_no desc) as last_row from rows)
select station, day, element from last where last_row = 1 and kind <> 'delete'
"""


def live_keys(con, night):
    """The set of live (station, day, element) keys after the files ending on or before `night`."""
    return set(con.execute(_LIVE_AFTER, [night]).fetchall())


def share_before_load(con, f):
    """The share of the live readings that loading the change file `f` would remove, counted before the load. The file
    has to be newer than every loaded one, since only then is its last row for a key the last word on that key."""
    before = live_keys(con, f["end"])
    rows = con.execute("""select id, strptime(date, '%Y%m%d')::date, element, kind
                          from read_csv(?, header=true, all_varchar=true)""", [str(f["path"])]).fetchall()
    last = {tuple(key): kind for *key, kind in rows}  # in the file's order, so a key's last row wins
    return sum(last.get(key) == "delete" for key in before) / len(before) if before else 0.0


def previous_night(night, nights):
    """The night before `night` in the given list of nights, or None for the first."""
    earlier = [n for n in nights if n < night]
    return earlier[-1] if earlier else None


def share_deleted(con, night, nights):
    """For one night: live before, rows in (keys that became live), rows out (keys that stopped being live),
    live after, and the share removed (out over live before)."""
    before_night = previous_night(night, nights)
    before = live_keys(con, before_night) if before_night else set()
    after = live_keys(con, night)
    out_n, in_n = len(before - after), len(after - before)
    share = out_n / len(before) if before else 0.0
    return {"live_before": len(before), "rows_in": in_n, "rows_out": out_n,
            "live_after": len(after), "share_out": share}


def back_in_next_file(con, night, nights):
    """How many of the readings that went out on `night` are live again once the next file is counted."""
    following = min(n for n in nights if n > night)
    went_out = live_keys(con, previous_night(night, nights)) - live_keys(con, night)
    return len(went_out & live_keys(con, following))


def nights_stopped(shares, limit):
    """The nights whose share removed is over `limit`, given {night: share}. These are the ones the guard stops."""
    return sorted(n for n, s in shares.items() if s > limit)
