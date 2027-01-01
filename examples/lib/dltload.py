"""The change files as a dlt resource, for chapter 2's dlt examples: one file's rows, merged on station, day and element.

Every column of the file reaches dlt, one that nobody expected included, so a schema contract sees what the source sent.
The four columns that can be empty throughout a file are declared as text, because dlt can't infer a type from empties.
"""
import csv

import dlt

RENAMED = {"id": "station", "date": "day"}  # the book's names for two of NOAA's columns
CAN_BE_EMPTY = ["mflag", "qflag", "sflag", "obs_time"]


def rows_of(path):
    """One file's change rows as dicts, with every column it has, the value as an integer and an empty field as None."""
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            row = {RENAMED.get(name, name): text or None for name, text in r.items()}
            row["value"] = int(r["value"]) if r["value"] else None
            yield row


def resource(path):
    """A dlt resource that loads one file into the table reading_changes. A row whose key is in the table replaces it."""
    @dlt.resource(name="reading_changes", write_disposition="merge", primary_key=["station", "day", "element"],
                  columns={name: {"data_type": "text"} for name in CAN_BE_EMPTY})
    def reading_changes():
        yield from rows_of(path)
    return reading_changes


def pipeline(name, work):
    """A dlt pipeline whose database and state live under the work folder, with progress off so output stays the same."""
    return dlt.pipeline(pipeline_name=name, destination=dlt.destinations.duckdb(str(work / "dlt" / f"{name}.duckdb")),
                        dataset_name="raw", pipelines_dir=str(work / "dlt" / "state"), progress=None)
