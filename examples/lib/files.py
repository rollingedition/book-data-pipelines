"""The change files and NOAA's full file: list them in load order, load one file at a time, and check the dates.

A change file is named by its dates, superghcnd_diff_START_to_END.csv. Its key is END, the file's end date, and
files apply in the order of their end dates, never the order they arrived in. A file's rows replace the rows an
earlier load left under the same end date, so loading a file twice gives the same table as loading it once.
"""
import csv
import hashlib
import re
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / "data" / "ghcn-daily"
CHANGE_DIR = DATA / "changes"
FULL_FILE = DATA / "full" / "by_year_2026_tmax_tmin_20260701_20261230.csv.gz"
NAME = re.compile(r"superghcnd_diff_(\d{8})_to_(\d{8})\.csv$")


def _iso(stamp):
    return f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:]}"


def sha256(path):
    """The file's SHA-256, as the manifest records it."""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def change_files():
    """Every change file in load order: by end date. Each entry has the file name, its path, and its start and end."""
    found = []
    for path in sorted(CHANGE_DIR.glob("*.csv")):
        match = NAME.search(path.name)
        found.append({"file": path.name, "path": path,
                      "start": _iso(match.group(1)), "end": _iso(match.group(2))})
    return sorted(found, key=lambda f: (f["end"], f["start"]))


def load_change_file(con, f):
    """Replace one file's rows and its manifest row, in one transaction. Returns the number of rows the file holds.

    The transaction matters: a load that dies partway leaves the previous state, never half of a file. The hash is
    taken before the rows are read, so a file that changes in between is loaded again next time, never skipped."""
    digest = sha256(f["path"])
    con.execute("begin")
    try:
        con.execute("delete from raw.reading_changes where file_end = ?", [f["end"]])
        con.execute("delete from raw.load_manifest where file_end = ?", [f["end"]])
        con.execute("""
            insert into raw.reading_changes
            select ?::date, row_number() over (), kind, id, strptime(date, '%Y%m%d')::date, element,
                   value::int, mflag, qflag, sflag, obs_time
            from read_csv(?, header=true, all_varchar=true)
            """, [f["end"], str(f["path"])])
        rows = con.execute("select count(*) from raw.reading_changes where file_end = ?", [f["end"]]).fetchone()[0]
        con.execute("insert into raw.load_manifest values (?, ?, ?, ?, ?)",
                    [f["end"], f["start"], f["file"], digest, rows])
        con.execute("commit")
    except BaseException:  # an interrupt too, such as Ctrl-C, which isn't an Exception
        con.execute("rollback")
        raise
    return rows


def is_loaded(con, f):
    """Whether the manifest holds this file with these contents. A file edited since its load has another hash."""
    recorded = con.execute("select sha256 from raw.load_manifest where file_end = ?", [f["end"]]).fetchall()
    return bool(recorded) and recorded[0][0] == sha256(f["path"])


def load_full_file(con):
    """NOAA's full file for the same stations and dates. Replaced whole: it is one file."""
    con.execute("delete from raw.full_file")
    con.execute("""
        insert into raw.full_file
        select id, strptime(date, '%Y%m%d')::date, element, value::int, qflag
        from read_csv(?, header=true, all_varchar=true)
        """, [str(FULL_FILE)])


def gaps_and_overlaps(files):
    """The breaks in the chain of files, and the pairs of files that overlap, both in load order.

    A file holds the changes between its two dates, so each file must start no later than the latest end date
    before it. When one starts later, the changes in between were never loaded: a break is that pair of dates.
    A day on which no file ends is not a break, because the next file starts where the last one ended."""
    breaks, reached = [], None
    for f in sorted(files, key=lambda f: (f["start"], f["end"])):
        if reached is not None and f["start"] > reached:
            breaks.append((reached, f["start"]))
        reached = f["end"] if reached is None else max(reached, f["end"])
    # Two files overlap when each starts before the other ends. Files that only share a boundary date do not.
    overlaps = [(a["file"], b["file"]) for i, a in enumerate(files) for b in files[i + 1:]
                if a["start"] < b["end"] and b["start"] < a["end"]]
    return breaks, overlaps
