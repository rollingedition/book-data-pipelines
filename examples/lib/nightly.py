"""One night of the pipeline: load what is due, refresh the dealer's export, build with dbt.

A night is the end date of a change file. `build` takes the night as an argument; nothing reads the clock.
"""
from lib import files, warehouse as w


def nights():
    """The nights: the end dates of the change files, in order. Each is a night that has a file."""
    return sorted({f["end"] for f in files.change_files()})


def season_plan():
    """Sixteen nights for a season build, in order, ending on the newest night (30 December).

    Seven nights are fixed. 4 November, 25 November and 1 December are the first nights on or after each day the
    dealer changed a tank (4 Nov the K-factors, 20 Nov the removals and the typo, 1 Dec the additions), so a build
    sees each change in the snapshot. 29 November is tonight, 14 and 19 December show a superseded file (chapter 6),
    and 30 December is the newest night. The other nine are spread evenly over the rest of the nights."""
    ends = nights()
    fixed = {"2026-11-04", "2026-11-25", "2026-11-29", "2026-12-01", "2026-12-14", "2026-12-19", "2026-12-30"}
    rest = [n for n in ends if n not in fixed]
    spread = [rest[round(i * (len(rest) - 1) / 8)] for i in range(9)]
    return sorted(fixed | set(spread))


def rebuild_night(night, work, chapter, kept_db=None, extra_vars=None):
    """Rebuild one past night in a fresh database, as the night stood, and build it.

    Every change file that ends by `night` is loaded, and the dealer's export is the one for `night`. A snapshot
    cannot be rebuilt from the files, so when `kept_db` names the warehouse that kept the history, every version that
    began by `night` is copied from it, the closed ones included, because the days before a change need them. A version
    that ended after `night` is opened again. The snapshot step is then left out of the build: a real export holds only
    today's tanks, and the step would write them over that history. The build then reads nothing from the export, and
    nothing that later builds wrote into `readings` is used. An incremental model keeps the rows it has written, so
    this is the rule instead of `--full-refresh`."""
    from lib import project
    from lib import warehouse as w2
    proj = project.make_project(work, chapter)
    w2.setup(work, proj)
    con = w2.connect()
    w2.create_raw(con)
    w2.load_sources(con, night)
    if kept_db:
        end = f"timestamp '{night} 23:59:59'"
        con.execute(f"attach '{kept_db}' as kept (read_only)")
        con.execute(f"""create table main.dealer_tanks_snapshot as
            select * exclude (dbt_valid_to),
                   case when dbt_valid_to > {end} then null else dbt_valid_to end as dbt_valid_to
            from kept.main.dealer_tanks_snapshot where dbt_valid_from <= {end}""")
        con.execute("detach kept")
    con.close()
    return build(night, extra_vars, exclude="dealer_tanks_snapshot" if kept_db else None)


def build(night, extra_vars=None, select=None, full_refresh=False, exclude=None):
    """`dbt build` for a night: models, tests and the dealer's snapshot, run together. Returns (ok, nodes, error)."""
    variables = {"night": night}
    variables.update(extra_vars or {})
    args = ["build"]
    if select:
        args += ["--select", select]
    if exclude:
        args += ["--exclude", exclude]
    if full_refresh:
        args += ["--full-refresh"]
    return w.dbt(args, vars=variables)


def run_night(night, extra_vars=None):
    """Load the files due by `night`, then build. Returns (files loaded, ok, nodes, error).

    It opens its own connection for the load and closes it before the build, because dbt writes through another
    DuckDB instance. Close any connection of yours first, and open a new one after."""
    con = w.connect()
    w.create_raw(con)
    loaded = w.load_sources(con, night)
    con.close()
    ok, nodes, error = build(night, extra_vars)
    return loaded, ok, nodes, error
