"""Checks of the shared code that need no dbt run: the dealer's counts, the refill arithmetic, the digest, the guard's
replay of the change rows, and the file chain. Run from examples/: `python -m pytest lib/tests`."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from lib import dealer, files, refill, warehouse  # noqa: E402


def test_dealer_counts():
    tanks = dealer.base_tanks()
    assert len(tanks) == dealer.N_TANKS == 240
    assert len(dealer.picked_hosts()) == dealer.N_HOSTS == 90
    assert len(dealer.ADDED_TANKS) == 2


def test_due_on_stops_on_the_due_day():
    hdd = {"2026-10-01": 100.0, "2026-10-02": 100.0, "2026-10-03": 100.0}
    k = {d: 4.0 for d in hdd}           # 25 gallons a day
    assert refill.due_on(hdd, k, due=50) == "2026-10-02"    # 25, 50: due on the second day, counting stops
    assert refill.due_on(hdd, k, due=75) == "2026-10-03"    # 75: due exactly on the third day
    assert refill.due_on(hdd, k, due=76) is None


def test_due_on_skips_days_without_reading():
    hdd = {"2026-10-01": 100.0, "2026-10-02": None, "2026-10-03": 100.0}
    k = {d: 4.0 for d in hdd}
    assert refill.due_on(hdd, k, due=50) == "2026-10-03"    # 25, nothing for the 2nd day, 50


def test_digest_ignores_row_order():
    import duckdb
    con = duckdb.connect()
    con.execute("create table t as select * from (values (1, 'a'), (2, 'b'), (3, 'c'))")
    a = warehouse.digest(con, "select * from t order by 1")
    b = warehouse.digest(con, "select * from t order by 2 desc")
    assert a == b


def test_digest_rounds_doubles():
    import duckdb
    con = duckdb.connect()
    x = con.sql("select 0.1 + 0.2 as v").fetchall()[0][0]
    y = con.sql("select 0.3 as v").fetchall()[0][0]
    assert warehouse.digest(con, "select 0.1 + 0.2 as v") == warehouse.digest(con, "select 0.3 as v")


def test_chain_of_dates():
    fs = files.change_files()
    uncovered, overlaps = files.gaps_and_overlaps(fs)
    assert uncovered == []
    assert overlaps == [("superghcnd_diff_20261213_to_20261214.csv", "superghcnd_diff_20261213_to_20261219.csv")]


def test_a_lost_file_breaks_the_chain():
    """The season has no break. Lose a file of eight days, or of one, and the break has its two dates."""
    season = files.change_files()
    assert files.gaps_and_overlaps(season)[0] == []
    for lost, start in (("2026-11-25", "2026-11-17"), ("2026-11-11", "2026-11-10")):
        left = [f for f in season if f["end"] != lost]
        assert files.gaps_and_overlaps(left)[0] == [(start, lost)]
