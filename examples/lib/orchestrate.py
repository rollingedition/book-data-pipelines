"""The nightly pipeline under Dagster, as chapter 9 builds it: one partition per change file, two jobs, one schedule.

The load asset is partitioned by change file and loads only its own file. The dbt assets have no partitions. They run
after the load and build for the newest night the warehouse holds (the largest file end in raw.load_manifest), after
the dealer's export is refreshed to that night. A partition is a file; it never names the night of the build.

`definitions(work)` makes the project and the warehouse in the run's own folder, so an example calls it once. It then
makes Dagster's own record with `instance(work)`, and wraps its runs in `quiet()`, so Dagster's and dbt's own output
stays off the example's stdout. PLANT holds the failures that an example plants, and each example clears what it sets.
"""
import collections
import contextlib
import datetime as dt
import io
import json
import shutil
import sys
from pathlib import Path

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from lib import dealer, files, project
from lib import warehouse as w

CHANGE_FILES = dg.DynamicPartitionsDefinition(name="change_files")
RETRY = dg.RetryPolicy(max_retries=2, delay=0)
# Dagster's run-by-run lines carry run IDs and times, so they stay off. An instance reads its telemetry setting from its
# own folder, not from Dagster's home, so each one is told.
SETTINGS = {"python_logs": {"python_log_level": "WARNING"}, "telemetry": {"enabled": False}}
UTC = dt.timezone.utc
PLANT = {}                             # {"commit": {key: failures left}, "fail_build": bool}
TRIES = collections.defaultdict(list)  # by partition key: the file's rows in the table as each try of its load began
BUILT = []                             # the night of each dbt build, in the order the builds ran
PLANTED_TEST = """-- Planted by the chapter 9 examples, in their own copy of the project: fails only when a build passes fail_build.
select * from {{ ref('stg_reading_changes') }} where {{ var('fail_build', false) }} limit 1
"""


@contextlib.contextmanager
def quiet():
    """Send what Dagster and dbt print during a run to nowhere: the example prints only what it checks."""
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        yield


def instance(work):
    """Dagster's own record of runs and partitions for one example, kept in the run's folder, with telemetry off."""
    folder = work / "instance"
    folder.mkdir()
    (folder / "dagster.yaml").write_text("telemetry:\n  enabled: false\n")
    inst = dg.DagsterInstance.local_temp(tempdir=str(folder), overrides=SETTINGS)
    assert not inst.telemetry_enabled
    return inst


class Flaky:
    """A connection whose commit fails for a planted file, after the file's rows are written.

    The load's own transaction then takes back what the failed try wrote. Every other statement goes to the real
    connection."""

    def __init__(self, con, key):
        self.con, self.key = con, key

    def execute(self, sql, *args):
        if sql == "commit" and PLANT.get("commit", {}).get(self.key, 0) > 0:
            PLANT["commit"][self.key] -= 1
            raise RuntimeError("transient failure before commit")
        return self.con.execute(sql, *args)


def plant_bad_value(work, end):
    """Write the word "warm" as the first value of the file ending on `end`, in a copy of the change files in the run's
    folder. Every load of this run then reads the copy, and the book's own files stay as NOAA sent them."""
    copy = work / "changes"
    shutil.copytree(files.CHANGE_DIR, copy)
    files.CHANGE_DIR = copy
    path = next(f["path"] for f in files.change_files() if f["end"] == end)
    header, first, *rest = path.read_text().splitlines()
    row = dict(zip(header.split(","), first.split(","))) | {"value": "warm"}
    path.chmod(0o644)  # the book's folder may be read-only, and the copy keeps its mode
    path.write_text("\n".join([header, ",".join(row.values()), *rest]) + "\n")


class Translator(DagsterDbtTranslator):
    """The dbt source raw.reading_changes is the table the change_file asset writes, so its asset is that asset."""

    def get_asset_key(self, dbt_resource_props):
        if dbt_resource_props["resource_type"] == "source" and dbt_resource_props["name"] == "reading_changes":
            return dg.AssetKey("change_file")
        return super().get_asset_key(dbt_resource_props)


def newest_night(con):
    """The newest night the load manifest holds, as an ISO date. The build's night, never a partition key."""
    return con.execute("select max(file_end) from raw.load_manifest").fetchall()[0][0].isoformat()


def definitions(work, plant_test=False):
    """The Dagster definitions for one run: the load, the dbt assets, two jobs and one schedule.

    `plant_test` adds one singular test to this run's copy of the project. It fails when a build passes fail_build."""
    proj = project.make_project(work, 8)
    if plant_test:
        (proj / "tests").mkdir(exist_ok=True)
        (proj / "tests" / "planted_failure.sql").write_text(PLANTED_TEST)
    w.setup(work, proj)
    target = work / "target"
    dbt_project = DbtProject(project_dir=proj, profiles_dir=proj, target_path=target)
    dbt = DbtCliResource(project_dir=proj, profiles_dir=proj, target_path=target,
                         dbt_executable=str(Path(sys.executable).with_name("dbt")))  # beside this Python, not on PATH
    w.dbt(["parse"])  # the manifest the dbt assets are read from

    @dg.asset(partitions_def=CHANGE_FILES, retry_policy=RETRY)
    def change_file(context: dg.AssetExecutionContext) -> None:
        """Load one change file: its own rows and manifest row, in one transaction. Nothing else."""
        key = context.partition_key
        con = w.connect()
        try:
            w.create_raw(con)
            TRIES[key].append(rows_loaded(con, key))
            w.load_sources(Flaky(con, key), None, only=[key])
        finally:
            con.close()

    @dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=Translator())
    def refill_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
        """Refresh the dealer's export to the newest night, then build that night with the project's dbt build."""
        con = w.connect()
        w.create_raw(con)
        night = newest_night(con)
        dealer.load_dealer(con, night)
        con.close()
        BUILT.append(night)
        variables = {"night": night, "fail_build": PLANT.get("fail_build", False)}
        yield from dbt.cli(["build", "--vars", json.dumps(variables, sort_keys=True)], context=context).stream()

    job = dg.define_asset_job("nightly_refill", selection=dg.AssetSelection.all())
    build_only = dg.define_asset_job("build_newest_night", selection=dg.AssetSelection.assets(refill_models))

    def night_tick(context: dg.ScheduleEvaluationContext):
        """Each tick: the change files that end before the tick's day and are not loaded, one partition and one run
        each. With none waiting, the tick skips and says which file is newest, so the skip is a result."""
        today = context.scheduled_execution_time.astimezone(UTC).date()
        loaded = set(context.instance.get_materialized_partitions(change_file.key))
        waiting = [f["end"] for f in files.change_files() if f["end"] < today.isoformat() and f["end"] not in loaded]
        if not waiting:
            newest = max(loaded, default="none")
            yield dg.SkipReason(f"every change file that ended before {today} is loaded; the newest ends {newest}")
            return
        context.instance.add_dynamic_partitions(CHANGE_FILES.name, waiting)
        for key in waiting:
            yield dg.RunRequest(run_key=key, partition_key=key)

    schedule = dg.ScheduleDefinition(name="six_am_nightly", cron_schedule="0 6 * * *", job=job,
                                     execution_timezone="UTC", execution_fn=night_tick)
    return dg.Definitions(assets=[change_file, refill_models], jobs=[job, build_only], schedules=[schedule],
                          resources={"dbt": dbt})


def rows_loaded(con, end):
    """How many change rows the raw table holds for the file ending on `end`."""
    return con.execute("select count(*) from raw.reading_changes where file_end = ?", [end]).fetchall()[0][0]


def loaded(inst, load):
    """The partition keys the load asset has materialised: the files it has loaded, whatever the build after it did."""
    return set(inst.get_materialized_partitions(load.key))


def tick(defs, inst, day):
    """The schedule's result for its tick at 06:00 UTC on `day` of December 2026, with the instance it reads."""
    when = dt.datetime(2026, 12, day, 6, tzinfo=UTC)
    repo = defs.get_repository_def()
    context = dg.build_schedule_context(instance=inst, scheduled_execution_time=when, repository_def=repo)
    return defs.resolve_schedule_def("six_am_nightly").evaluate_tick(context)


def built(work):
    """What the last build that got as far as each table left there: the newest file it took in, and the refill list."""
    with w.connect() as con:
        newest = con.execute("select max(file_end) from main.applied_files").fetchall()[0][0].isoformat()
        return newest, con.execute("select * from main.refill_list order by tank_id").fetchall()


def plain_build(work, night):
    """The digest of each table after the same loads and one build, made without Dagster in a folder of its own. Raises
    if the build fails. The warehouse functions then point at this folder, so call this last."""
    from lib import incremental
    plain = work / "plain"
    w.setup(plain, project.make_project(plain, 8))
    con = w.connect()
    w.create_raw(con)
    w.load_sources(con, night)
    con.close()
    ok, _, error = w.dbt(["build"], vars={"night": night})
    if not ok:
        raise RuntimeError(error or f"the build of {night} failed")
    with w.connect() as con:
        return incremental.digests(con)
