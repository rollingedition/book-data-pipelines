"""The refill arithmetic, by hand: the same rule as the refill_list model, with no database.

Burn is counted from the fill day. A day's burn is hdd65 divided by the K-factor in force that day. A day with no
hdd65 adds nothing. The tank is due on the first day its burn reaches `due` gallons, and counting stops there.
"""


def due_on(hdd_by_day, k_by_day, due=175):
    """The first day on which the burn reaches `due` gallons, or None if it has not by the last day given.

    hdd_by_day: {day: hdd65 or None}. k_by_day: {day: K-factor in force}. Days are ISO strings, counted in order."""
    burned = 0.0
    for day in sorted(k_by_day):
        hdd = hdd_by_day.get(day)
        if hdd is not None:
            burned += hdd / k_by_day[day]
        if burned >= due:
            return day
    return None


def called_by_hand(hdd, average, tanks, night, fill=False):
    """The tanks a list calls on `night`, worked out by hand with due_on. `hdd` is {(station, day): hdd65}, and
    `tanks` holds (tank, station, K-factor, fill day). With fill set, a missing day burns its station's average from
    `average`; a tank whose station has no average to fill from is listed instead of judged. Returns (called, no_average)."""
    import datetime
    last = datetime.date.fromisoformat(night)
    called, no_average = set(), []
    for tank, station, k, filled in tanks:
        days, day, gap = {}, filled, False
        while day <= last:
            value = hdd.get((station, day))
            if fill and value is None:
                value = average.get(station)
                gap = gap or value is None
            days[day.isoformat()] = value
            day += datetime.timedelta(days=1)
        if gap:
            no_average.append(tank)
        elif due_on(days, dict.fromkeys(days, k)) is not None:
            called.add(tank)
    return called, no_average
