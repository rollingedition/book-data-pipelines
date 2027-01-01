"""The dealer's tanks, from one fixed seed, and the dealer's dated log of changes.

The dealer is invented for the book (see the book's running case). Its export is what `load_dealer` writes to
raw.dealer_tanks on a given night. Nothing here reads the clock.

Rules (decided for the book; the measurements in notes/pipeline-measured.md use them):
- Stations: the dealer picks the stations that reported most completely from July to
  September, which the dealer knows by 1 October. A station counts a day when it has
  both a high (TMAX) and a low (TMIN) in the full file. Candidates are stations with
  all 92 days (1 July to 30 September). 91 qualify; the dealer takes the 90 that sort
  first by station ID.
- Tanks: 240. One per picked station first, then 150 more on stations chosen at random.
  Each tank has a K-factor drawn uniformly from 4.0 to 7.5, rounded to 0.1.
- Every tank was filled on 1 October, so its burn is counted from that day.
- The dated log (K changes, a same-day typo, removals, additions) is the dealer's
  own and is invented from a second seed. It lives in the dealer's log, not in NOAA's data.
"""
import csv
import gzip
import random
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / 'data' / 'ghcn-daily'
FULL_GZ = DATA / 'full' / 'by_year_2026_tmax_tmin_20260701_20261230.csv.gz'
STATIONS_CSV = DATA / 'stations.csv'
SEED = 20261231
N_HOSTS = 90
N_TANKS = 240
TANK_GAL = 275
FILLED_ON = '2026-10-01'
JULY_SEP_DAYS = 92          # 1 July to 30 September
K_LOW, K_HIGH = 4.0, 7.5
N_K_CHANGES = 12            # each change moves a K-factor by 10 to 25 per cent

# Dated events. The typo and its fix share a date: a nightly snapshot never sees the typo.
EVENT_DATES = {
    'k_changes': '2026-11-04',
    'typo': '2026-11-20',
    'removals': '2026-11-20',
    'additions': '2026-12-01',
}


def july_september_days(full_gz=FULL_GZ):
    """Per station, the number of days from 1 Jul to 30 Sep with both a high and a low."""
    days = {}
    with gzip.open(full_gz, 'rt') as f:
        for r in csv.DictReader(f):
            if r['date'] > '20260930':
                continue
            if r['element'] in ('TMAX', 'TMIN'):
                days.setdefault(r['id'], {}).setdefault(r['date'], set()).add(r['element'])
    return {s: sum(1 for e in d.values() if {'TMAX', 'TMIN'} <= e) for s, d in days.items()}


def picked_hosts():
    """The 90 stations the dealer picks: complete July to September, first 90 by ID."""
    counts = july_september_days()
    complete = sorted(s for s, n in counts.items() if n == JULY_SEP_DAYS)
    return complete[:N_HOSTS]


def complete_candidates():
    """All stations with a complete July to September record (before the first 90 are cut)."""
    counts = july_september_days()
    return sorted(s for s, n in counts.items() if n == JULY_SEP_DAYS)


def base_tanks():
    """The 240 tanks as of 1 October, sorted by tank_id."""
    rng = random.Random(SEED)
    hosts = picked_hosts()
    slots = hosts + [rng.choice(hosts) for _ in range(N_TANKS - len(hosts))]
    tanks = []
    for i, station in enumerate(sorted(slots), start=1):
        tanks.append({
            'tank_id': f'T{i:03d}',
            'station': station,
            'k_factor': round(rng.uniform(K_LOW, K_HIGH), 1),
            'size_gal': TANK_GAL,
            'filled_on': FILLED_ON,
            'updated_on': FILLED_ON,
            'removed_on': None,
        })
    return tanks


def _events():
    """The dealer's log, from its own seed. Returns (log, added tanks).

    log entries are (date, tank_id, kind, value): kind is 'k' (value = new K-factor),
    'remove' or 'add'."""
    rng = random.Random(SEED + 1)
    tanks = base_tanks()
    hosts = picked_hosts()
    log = []
    changed = rng.sample(tanks, N_K_CHANGES)
    for t in changed:
        sign = rng.choice([-1, 1])
        pct = rng.uniform(0.10, 0.25)
        new_k = round(t['k_factor'] * (1 + sign * pct), 1)
        if not K_LOW <= new_k <= K_HIGH:      # keep every K in the dealer's 4.0 to 7.5 range
            new_k = round(t['k_factor'] * (1 - sign * pct), 1)
        log.append((EVENT_DATES['k_changes'], t['tank_id'], 'k', new_k))
    rest = [t for t in tanks if t not in changed]
    typo_tank = rng.choice(rest)
    net = round(typo_tank['k_factor'] + 0.5, 1)
    log.append((EVENT_DATES['typo'], typo_tank['tank_id'], 'k', 45.0))  # typed wrong
    log.append((EVENT_DATES['typo'], typo_tank['tank_id'], 'k', net))   # fixed the same day
    others = [t for t in rest if t is not typo_tank]
    for t in rng.sample(others, 3):
        log.append((EVENT_DATES['removals'], t['tank_id'], 'remove', None))
    adds = []
    for n, station in enumerate(rng.sample(hosts, 2), start=1):
        tank_id = f'T{N_TANKS + n:03d}'
        adds.append({
            'tank_id': tank_id, 'station': station,
            'k_factor': round(rng.uniform(K_LOW, K_HIGH), 1), 'size_gal': TANK_GAL,
            'filled_on': EVENT_DATES['additions'], 'updated_on': EVENT_DATES['additions'],
            'removed_on': None,
        })
        log.append((EVENT_DATES['additions'], tank_id, 'add', None))
    return log, adds


EVENT_LOG, ADDED_TANKS = _events()


def dealer_state(on):
    """The dealer's table as it stands at the end of day `on` (YYYY-MM-DD), soft deletes kept.

    Each row's updated_on is the day of its last change, which the snapshot uses."""
    rows = {t['tank_id']: dict(t) for t in base_tanks()}
    for add in ADDED_TANKS:
        if add['filled_on'] <= on:
            rows[add['tank_id']] = dict(add)
    for day, tank_id, kind, value in EVENT_LOG:
        if day > on or tank_id not in rows:
            continue
        row = rows[tank_id]
        if kind == 'k':
            row['k_factor'] = value
            row['updated_on'] = day
        elif kind == 'remove':
            row['removed_on'] = day
            row['updated_on'] = day
    return [rows[k] for k in sorted(rows) if rows[k]['filled_on'] <= on]


def load_dealer(con, on):
    """Replace raw.dealer_tanks with the dealer's export as it stands at the end of day `on` (YYYY-MM-DD)."""
    con.execute("delete from raw.dealer_tanks")
    con.executemany("insert into raw.dealer_tanks values (?, ?, ?, ?, ?, ?, ?)", [
        [r["tank_id"], r["station"], r["k_factor"], r["size_gal"], r["filled_on"],
         r["updated_on"] + " 00:00:00", r["removed_on"]] for r in dealer_state(on)])


if __name__ == '__main__':
    t = base_tanks()
    hosts = picked_hosts()
    print('candidates (complete Jul-Sep)', len(complete_candidates()), 'picked', len(hosts))
    print('tanks', len(t), 'stations', len({x['station'] for x in t}))
    print('k range', min(x['k_factor'] for x in t), max(x['k_factor'] for x in t))
    for e in EVENT_LOG:
        print(e)
    print('added', [a['tank_id'] for a in ADDED_TANKS])
