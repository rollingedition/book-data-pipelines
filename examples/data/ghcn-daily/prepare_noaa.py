#!/usr/bin/env python3
"""Cut NOAA's GHCN-Daily change files and full file down to the book's slice.

This script is NOT an example. It reads NOAA files that were downloaded from
NOAA's server, so it needs a download folder. Its outputs are the extracts that
the book's examples read. Read README.md in this folder for the source,
licence and attribution.

    python prepare_noaa.py DOWNLOAD_DIR

DOWNLOAD_DIR holds NOAA's files exactly as fetched, plus sources.csv, which
records each file's URL, fetch time (UTC), Last-Modified header, byte size and
SHA-256. The script checks every file against sources.csv before it reads it,
and stops if one differs.

The slice:
  stations  Vermont, New Hampshire and Maine stations (state codes VT, NH, ME)
            with a daily high or low (TMAX or TMIN) dated 2026-07-01 or later
            in NOAA's 2026 file. This gives 144 stations. Five of them stopped
            reporting before October, so the change files name only 139.
  elements  TMAX and TMIN only.
  dates     change files: reading dates from 2026-10-01.
            full file: reading dates from 2026-07-01 to 2026-12-30, the end date
            of the newest change file.

Writes into this folder (changes/, full/, stations.csv, manifest.csv). Running
it twice gives byte-identical files.
"""

import argparse
import csv
import gzip
import hashlib
import io
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent

STATE_CODES = ("VT", "NH", "ME")
STATIONS_FILE = "ghcnd-stations.txt"
FULL_FILE = "2026.csv.gz"  # NOAA's by_year file for 2026: the full file
CHANGE_GLOB = "superghcnd_diff_*.tar.gz"
KINDS = ("insert", "update", "delete")  # output order within each change file

HIGHS_LOWS_FROM = "20260701"  # a station counts if it has a high or low from here
CHANGES_FROM = "20261001"  # change files: reading dates from here
FULL_FROM = "20260701"  # full file: reading dates from here
FULL_TO = "20261230"  # full file: to the newest change file's end date

HEADER = ["kind", "id", "date", "element", "value", "mflag", "qflag", "sflag", "obs_time"]
FULL_HEADER = HEADER[1:]

# NOAA's column names: ID, YEAR/MONTH/DAY, ELEMENT, DATA VALUE, M-FLAG,
# Q-FLAG, S-FLAG, OBS-TIME. The files have no header line.
CSV_OPTIONS = """
    header = false, auto_detect = false, quote = '', escape = '',
    columns = {'id': 'VARCHAR', 'day': 'VARCHAR', 'element': 'VARCHAR',
               'value': 'VARCHAR', 'mflag': 'VARCHAR', 'qflag': 'VARCHAR',
               'sflag': 'VARCHAR', 'obs_time': 'VARCHAR'}
"""

ORDER = """ORDER BY id, day, element, value NULLS LAST, mflag NULLS LAST,
           qflag NULLS LAST, sflag NULLS LAST, obs_time NULLS LAST"""


def sql_path(path):
    """A file path as an SQL string literal."""
    return "'" + str(path).replace("'", "''") + "'"


def csv_source(path):
    """DuckDB expression that reads one NOAA CSV file as text columns."""
    return f"read_csv({sql_path(path)}, {CSV_OPTIONS})"


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def read_sources(download_dir):
    """Return sources.csv keyed by file name, after checking each file against it."""
    with open(download_dir / "sources.csv", newline="", encoding="utf-8") as f:
        sources = {row["file"]: row for row in csv.DictReader(f)}
    for name, row in sources.items():
        path = download_dir / name
        if path.stat().st_size != int(row["bytes"]) or sha256_of(path) != row["sha256"]:
            sys.exit(f"{name} does not match sources.csv; download it again")
    return sources


def read_stations(path):
    """Parse the fixed-width station file (NOAA's readme, section IV).

    Columns: ID 1-11, ELEVATION 32-37, STATE 39-40, NAME 42-71. Latitude and
    longitude are not kept: some stations are at observers' homes.
    Returns {id: (name, state, elevation)} for the three states only.
    """
    stations = {}
    with open(path, encoding="ascii") as f:
        for line in f:
            state = line[38:40].strip()
            if state in STATE_CODES:
                stations[line[0:11].strip()] = (
                    line[41:71].strip(),
                    state,
                    line[31:37].strip(),
                )
    return stations


def load_wanted_stations(con, download_dir, state_station_ids):
    """Stations with a high or low from HIGHS_LOWS_FROM in the 2026 file."""
    con.execute("CREATE TABLE state_stations (id VARCHAR)")
    con.executemany("INSERT INTO state_stations VALUES (?)", [(s,) for s in state_station_ids])
    rows = con.execute(
        f"""SELECT DISTINCT id FROM {csv_source(download_dir / FULL_FILE)}
            WHERE element IN ('TMAX', 'TMIN') AND day >= '{HIGHS_LOWS_FROM}'
              AND id IN (SELECT id FROM state_stations)
            ORDER BY id"""
    ).fetchall()
    wanted = [r[0] for r in rows]
    con.execute("CREATE TABLE wanted_stations (id VARCHAR)")
    con.executemany("INSERT INTO wanted_stations VALUES (?)", [(s,) for s in wanted])
    return wanted


def slice_change_file(con, member_path):
    """Rows of one change file's insert, update or delete CSV inside the slice."""
    return con.execute(
        f"""SELECT id, day, element, value, mflag, qflag, sflag, obs_time
            FROM {csv_source(member_path)}
            WHERE id IN (SELECT id FROM wanted_stations)
              AND element IN ('TMAX', 'TMIN') AND day >= '{CHANGES_FROM}'
            {ORDER}"""
    ).fetchall()


def write_csv(path, header, rows):
    """Write rows with a header line, always, and LF line endings."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def write_changes(con, download_dir, out_dir):
    """One CSV per change file. Returns {output path: per-kind row counts}."""
    counts = {}
    for archive in sorted(download_dir.glob(CHANGE_GLOB)):
        base = archive.name[: -len(".tar.gz")]
        rows = []
        with tempfile.TemporaryDirectory() as scratch:  # each archive in its own empty folder
            with tarfile.open(archive, "r:gz") as tar:
                tar.extractall(scratch, filter="data")
            for kind in KINDS:
                member = Path(scratch) / base / f"{kind}.csv"
                kind_rows = slice_change_file(con, member)
                rows += [(kind, *row) for row in kind_rows]
                counts.setdefault(base, {})[kind] = len(kind_rows)
        out_path = out_dir / "changes" / f"{base}.csv"
        write_csv(out_path, HEADER, rows)
        counts[base]["path"] = out_path
    return counts


def write_full(con, download_dir, out_path):
    """NOAA's full file for the slice, from FULL_FROM to FULL_TO, gzipped with mtime 0."""
    rows = con.execute(
        f"""SELECT id, day, element, value, mflag, qflag, sflag, obs_time
            FROM {csv_source(download_dir / FULL_FILE)}
            WHERE id IN (SELECT id FROM wanted_stations)
              AND element IN ('TMAX', 'TMIN') AND day BETWEEN '{FULL_FROM}' AND '{FULL_TO}'
            {ORDER}"""
    ).fetchall()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    # filename="" and mtime=0 keep the gzip header free of the output path and the clock.
    with open(out_path, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=9) as gz:
            with io.TextIOWrapper(gz, encoding="utf-8", newline="") as text:
                writer = csv.writer(text, lineterminator="\n")
                writer.writerow(FULL_HEADER)
                writer.writerows(rows)
    return len(rows)


def write_stations(path, stations, wanted):
    rows = [(sid, stations[sid][0], stations[sid][1], stations[sid][2]) for sid in sorted(wanted)]
    write_csv(path, ["id", "name", "state", "elevation"], rows)
    return len(rows)


def write_manifest(path, sources, outputs):
    """manifest.csv: every source file (URL, fetch time, Last-Modified, SHA-256) and
    every shipped file (rows, bytes, SHA-256). Nothing in it depends on the clock."""
    fields = ["role", "file", "rows", "inserts", "updates", "deletes", "bytes",
              "sha256", "url", "fetched_utc", "last_modified"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        for name in sorted(sources):
            s = sources[name]
            writer.writerow({"role": "source", "file": name, "bytes": s["bytes"],
                             "sha256": s["sha256"], "url": s["url"],
                             "fetched_utc": s["fetched_utc"],
                             "last_modified": s["last_modified"]})
        for rel in sorted(outputs):
            path_out = HERE / rel
            row = {"role": "output", "file": rel, "rows": outputs[rel]["rows"],
                   "bytes": path_out.stat().st_size, "sha256": sha256_of(path_out)}
            if "inserts" in outputs[rel]:
                row.update(inserts=outputs[rel]["inserts"], updates=outputs[rel]["updates"],
                           deletes=outputs[rel]["deletes"])
            writer.writerow(row)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("download_dir", type=Path, help="folder with NOAA's files and sources.csv")
    args = parser.parse_args()
    download_dir = args.download_dir.resolve()

    sources = read_sources(download_dir)
    stations = read_stations(download_dir / STATIONS_FILE)

    # Rebuild the owned folders from scratch so no old file survives a rerun.
    for folder in ("changes", "full"):
        shutil.rmtree(HERE / folder, ignore_errors=True)
    for name in ("stations.csv", "manifest.csv"):
        (HERE / name).unlink(missing_ok=True)

    con = duckdb.connect()
    wanted = load_wanted_stations(con, download_dir, sorted(stations))
    print(f"stations with a high or low from {HIGHS_LOWS_FROM}: {len(wanted)}")

    outputs = {}
    n_stations = write_stations(HERE / "stations.csv", stations, wanted)
    outputs["stations.csv"] = {"rows": n_stations}

    changes = write_changes(con, download_dir, HERE)
    for base, c in changes.items():
        rel = c["path"].relative_to(HERE).as_posix()
        total = c["insert"] + c["update"] + c["delete"]
        outputs[rel] = {"rows": total, "inserts": c["insert"], "updates": c["update"],
                        "deletes": c["delete"]}
    print(f"change files: {len(changes)}; rows in slice: "
          f"{sum(v['rows'] for k, v in outputs.items() if k.startswith('changes/'))}")

    full_path = HERE / "full" / "by_year_2026_tmax_tmin_20260701_20261230.csv.gz"
    full_rows = write_full(con, download_dir, full_path)
    outputs[full_path.relative_to(HERE).as_posix()] = {"rows": full_rows}
    print(f"full file rows: {full_rows}")

    write_manifest(HERE / "manifest.csv", sources, outputs)
    print("wrote stations.csv, changes/, full/, manifest.csv")


if __name__ == "__main__":
    main()
