---
chapter_id: run-on-a-schedule
---

# Run the pipeline on a schedule

By the end of this chapter you can have the pipeline start itself each morning, and read from one place which change files are loaded, which are missing and what was started. You'll also know the mornings on which that record looks fine and the refill list is old.

Until now, someone has typed a command after NOAA's file landed, and read the output to learn whether it worked. The dealer's office plans its trucks from the list, so the list has to be there at a fixed time. Cron could run the command at six each morning. But suppose that the list looks short one day. Did last night's file come? Was it loaded? Was the list built from it? Cron ran the command on time, and that is all that cron has to tell. The answers are in the pipeline's own tables and output, and someone has to go and look for them.

## Ask what cron can't answer {#what-cron-cannot-answer}

What cron lacks is a memory of the work. An orchestrator is a program that starts a pipeline's steps at set times or on events, runs them in the order of their dependencies, and records how each run ended. A plain scheduler such as cron only starts commands. Ours looks each morning for change files that aren't loaded, starts a run for each, and keeps the results where the office's three questions can be answered.

Our orchestrator is Dagster {{version:dagster}}, with dagster-dbt {{version:dagster-dbt}} to run dbt inside it. The examples use it from one Python process, which starts dbt for each build, and they evaluate the [schedule](#decide-what-to-run) themselves. In use, something has to be awake at six. Dagster's schedules need a long-running process, `dagster-daemon`, as its [page on the daemon](https://docs.dagster.io/deployment/execution/dagster-daemon) says, and a schedule starts nothing until you turn it on.

The morning's record needs one word fixed before we build it. A file is missing when NOAA has sent it and the pipeline has never loaded it. That leaves three other questions out: whether tonight's file is late, whether the build after a load succeeded, and whether a loaded file has changed since. The second and third come up [later in this chapter](#loaded-but-not-built), and lateness in [chapter 10](#notice-when-no-file-comes).

## Give each change file a partition {#a-partition-per-change-file}

Dagster keeps its record by asset. An asset, in data orchestration, is a stored object that a run produces and the orchestrator tracks by name, such as a table, a file or a trained model. Its history shows which runs made it, and when. Here the raw change rows are one asset, called `change_file`, and each table that dbt builds is another.

One asset for all {{out:partitions-loaded-and-missing:partitions}} files can't show which file is missing, so the asset is divided. A partition, in data orchestration, is a slice of an asset, such as one day or one input file, that is run and tracked by itself, so it can be redone without the rest. It is a unit of work, not a layout of files. The morning's list is a list of partitions, and whether anyone goes on reading it depends on what one partition stands for.

For a nightly job, most people would start with a day. This source skips days. Between 2 October and 30 December there are {{out:partitions-loaded-and-missing:days with no file}} days on which no change file ends, and no load can ever fill a partition for one of them. The list would name them as missing every morning, and tonight's file, on the morning it matters, would be one more line among them. People learn to skip a list that is always long. So we give each change file a partition, and a missing partition is always one that a load can fill. Daily partitions are the better choice for a source that sends something every day.

The partition's key is the file's end date, which [chapter 2](#keep-a-load-manifest) made its key in the raw table. Nobody can list the keys in advance, so the partitions are [dynamic](https://docs.dagster.io/guides/build/partitions-and-backfills/partitioning-assets): the pipeline adds a key when a file appears. This is the load, without the lines that the examples use to count tries and plant a failure:

```python
CHANGE_FILES = dg.DynamicPartitionsDefinition(name="change_files")

@dg.asset(partitions_def=CHANGE_FILES, retry_policy=RETRY)
def change_file(context):
    key = context.partition_key
    con = w.connect()
    try:
        w.create_raw(con)
        w.load_sources(con, None, only=[key])
    finally:
        con.close()
```

The asset loads the file that its key names, and nothing else. When it finishes, the file's rows and its manifest row are both in the warehouse, and Dagster marks the partition as materialized. That mark is what this chapter calls loaded.

July to September has no change files, so it has no partitions either. Its backfill stays the command that [chapter 8](#one-code-path-for-both) runs.

To see the list at work, we hold back two files that NOAA sent on time, load the rest, and then fill the two:

[Example: partitions-loaded-and-missing](../examples/partitions-loaded-and-missing.py)

The list names the two files and nothing else: {{out:partitions-loaded-and-missing:missing before the fills}}. The other {{out:partitions-loaded-and-missing:loaded before the fills}} of the {{out:partitions-loaded-and-missing:partitions}} partitions are loaded.

To fill a partition, you run the job for its key, which loads the file and then builds. Look at the night that both fills built for: {{out:partitions-loaded-and-missing:night that both fills built for}}, the newest night in the warehouse, although one file ends in October and the other in November. The partition says which file to load. It never says which night to build.

A build for the late file's own night would do harm. It ranks only the changes up to that night, so readings that later files changed would go back to older states. [Chapter 5](#rebuild-the-touched-keys) built the file ending 29 November that way, and {{out:rebuild-touched-keys:built for the file's own night, different}} readings went back. The refill list would become the one for that night, too. So the build takes its night from the load manifest, as the largest end date there, and refreshes the dealer's export to that same night before dbt starts. If you want the list as it stood on a past night, build it in a fresh database, as [chapter 7](#rebuild-a-past-list) does.

After the fills, `readings`, `station_days` and `refill_list` equal those of one load and one build made without Dagster, which the example asserts. The two files went in last and out of order, and it made no difference, because each file replaces its own rows and each build is for the newest night. That's the property [chapter 5](#prove-incremental-equals-full) proved, and it is what makes a missing file safe to fill on any later day. Dagster adds the record. The tables are the ones the pipeline already made.

**Working rule:** Make a partition the unit that your source sends, so that every missing one can be filled. That's a day only when the source sends something every day. Take from the partition the file to load, and from the newest loaded file the night to build.

## Decide what to run at 6 a.m. {#decide-what-to-run}

With a partition for each file, starting the night's work comes down to one question: which files have come and aren't loaded? A schedule is the rule by which an orchestrator starts runs at set times, such as 6 a.m. each day, without a person. In some orchestrators it also works out, at each of those times, which runs are needed, and can start none. Dagster is one of these, and it calls each evaluation a tick.

Our schedule ticks at 06:00 UTC. In New York in December that is 1 a.m.; if six should mean six at the dealer's office, set the schedule's `execution_timezone` to the office's zone. This is the function that each tick runs:

```python
def night_tick(context):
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
```

The tick's time comes in as an argument. Nothing reads the clock, so an example can evaluate the tick of any morning.

The test is whether a file is loaded, not whether its partition exists. The tick adds the partition before the run starts, so if that run failed, a test for the partition would find it the next morning and leave the file out for good. A file that failed to load has to come back.

It comes back under the same `run_key`, the file's end date. Dagster rejects a tick that returns several requests without one. A schedule's key has to be unique only within its tick, so using it again the next morning starts another run. We checked that with the daemon running and a file that failed every time.

When nothing is waiting, the tick returns a reason and starts nothing. Compare two mornings in the output, 15 December and 16 December:

[Example: what-runs-tonight](../examples/what-runs-tonight.py)

On the 15th the tick requests one run, for the file ending {{out:what-runs-tonight:tick 15 December requests}}. On the 16th it starts nothing and gives its reason: "{{out:what-runs-tonight:reason on 16 December}}". That skip is a result. An operator who opens Dagster at seven sees either a run for a partition or, among the schedule's ticks, a skip that says why.

### Run one at a time {#one-run-at-a-time}

A tick can request many runs. If you turned the schedule on for the first time on 15 December, with nothing loaded, it would request {{out:what-runs-tonight:files waiting if nothing were loaded}}. Dagster's queue starts several of them together, and DuckDB lets one process at a time write to its file.

We ran the job from two processes at once, six times in each. Of the 12 runs, 10 failed with `Could not set lock on file`. Eight of those had loaded their file and failed in the build, which is the worse place, as the next section shows. So limit the queue to one run, in the `dagster.yaml` file in the folder that `DAGSTER_HOME` names:

```yaml
concurrency:
  runs:
    max_concurrent_runs: 1
```

This is Dagster's [run queue limit](https://docs.dagster.io/guides/operate/managing-concurrency/run-queue-limits), and it holds for every job in the installation. We tried it with the daemon running and four files waiting. With the limit, each run started after the one before it had ended, and all four succeeded. Without it, the four overlapped, and two failed. The limit covers the runs that Dagster launches, so don't start dbt from a terminal while one is going.

### When the load succeeds and the build fails {#loaded-but-not-built}

The run of 15 December in the example loads its file, and then its build fails. We planted that: the example's copy of the project has one more dbt test, on the staging model, which fails when it's told to. The partition is still {{out:what-runs-tonight:its partition}}, because the load did succeed. But dbt stopped before `readings`, so the refill list is the one that the run before it built, and the newest file in it ends {{out:what-runs-tonight:newest file in the list after the failure}}.

No tick repairs that. The next change file ends 19 December, so the ticks on {{out:what-runs-tonight:mornings in December that skip}} December all skip, truthfully, since every file is loaded. Counting the 15th, the office opens an old list on five mornings, and it looks like tonight's. Only on the 20th does a tick request another run, and the build in that run would take in both files.

So a failed build needs a person on the same morning. Tell the office that its list is a night old. Fix the cause. Then run the dbt assets alone. They have no partition and they take their night from the load manifest, so they build for the newest loaded night, and no file is loaded twice. A second job selects them:

```python
build_only = dg.define_asset_job("build_newest_night", selection=dg.AssetSelection.assets(refill_models))
```

The example clears the planted failure and runs this job, and the newest file in the list then ends {{out:what-runs-tonight:newest file in the list after the dbt assets ran alone}}. It builds every model again, which is quick at this size. It doesn't mend `readings` after a data test on that table has failed, because the night's files already count as built. [Chapter 10](#rerun-only-what-failed) gives the command for that case, and shows how to rerun only what failed.

**Working rule:** When a run fails, find out which step failed. After a failed load you can wait, because the next tick requests the file again. After a failed build you can't, because no tick will: fix the cause and run the dbt assets alone before anyone uses the list. If a test on `readings` failed, refresh that table in full instead.

### When a loaded file changes {#when-a-loaded-file-changes}

The tick has a second blind spot. [Chapter 2](#keep-a-load-manifest)'s load compares each file's hash with the manifest, so it takes an edited file again. The tick reads Dagster's record instead, where a partition stays materialized when its file changes. We edited one value in the file ending 14 December after it was loaded, and the tick on the 16th skipped.

`files.is_loaded`, which compares the hashes, finds such a file. Putting it right takes two steps, and both are yours to start. First materialize that file's partition again, which replaces its rows. Then run a full refresh, because the build doesn't take in an edited file that it has already used, as [chapter 5](#repair-after-an-edit) showed. In our trial the reading kept its old value after the first step and had the edited one after the second. If you have backfilled, give the refresh the backfill's range, or it drops those months: [chapter 8](#resume-from-finished-batches) shows how.

## Retry a load that failed {#retry-a-load-that-failed}

Some failures don't need the next morning, or a person. A retry is an automatic new attempt at a step that failed, up to a set number of times. It helps when the cause can pass, such as a dropped connection, and is safe only when repeating the step doesn't change the result. The load asset has a policy of two retries, so three tries in all:

```python
RETRY = dg.RetryPolicy(max_retries=2, delay=0)
```

The `delay` is 0 so that the example is quick. In use, set it to a minute or so, because a cause that needs time to pass can outlast three tries made at once.

Two properties from chapter 2 make the load safe to repeat, and each does its own job. The load [deletes the file's rows before it inserts them](#replace-instead-of-append), so a second try can't double them. And it does both [in one transaction](#one-transaction-per-file), so a try that fails takes back what it wrote. If the last try fails too, the table holds none of the file, never half of it.

The next example breaks two loads in different ways. For the file ending 3 October, the commit fails twice, after the rows are written. In a scratch copy of the file ending 4 October, we put the word `warm` where the first value belongs.

[Example: retry-a-failed-load](../examples/retry-a-failed-load.py)

The first file loads on its third try. Each new try begins with none of the file's rows in the table, although the try before it had written them all, because the transaction took them back. At the end the table holds {{out:retry-a-failed-load:2026-10-03 rows at the end}} rows, the file's own count.

The second file fails all {{out:retry-a-failed-load:2026-10-04 tries}} times, with the same error from DuckDB: `{{out:retry-a-failed-load:2026-10-04 error}}`. Nothing about the file changes between tries, so no retry can help it. The table has none of its rows. The next morning's tick requests it again, and doesn't request the file that loaded. A bad file therefore stays on the list, with a failed run each morning, until someone deals with it.

We put no retry on the build. When a build fails, it's often because a data test found bad rows, and the same rows would fail the same test again.

**Working rule:** Retry a step when its failure can pass and repeating it changes nothing. Allow a few tries, with a wait between them. When the last one fails, read the error before you start anything: a bad file has to be replaced or repaired, however often it's tried.

## Run dbt's models and tests as assets and checks {#run-dbt-as-assets-and-checks}

The job's other half is the dbt build. If Dagster ran it as one command, a failure would say only that dbt had failed. The dagster-dbt library reads the manifest file that `dbt parse` writes, and makes each model and dbt snapshot an asset. It makes each data test an [asset check](https://docs.dagster.io/guides/test/asset-checks), Dagster's name for a test that it reports against an asset. A failed test then shows beside the table that it tests.

[Example: dbt-inside-dagster](../examples/dbt-inside-dagster.py)

Everything in the project has a place in Dagster except the unit tests. They run in the build, and Dagster doesn't report them as checks:

| In the dbt project | In Dagster |
| --- | --- |
| {{out:dbt-inside-dagster:models}} models and {{out:dbt-inside-dagster:snapshots}} dbt snapshot | {{out:dbt-inside-dagster:dbt assets}} assets |
| {{out:dbt-inside-dagster:data tests}} data tests | {{out:dbt-inside-dagster:asset checks}} asset checks |
| {{out:dbt-inside-dagster:unit tests}} unit tests | run in the build, not reported |

The build has to wait for the load. In dbt, the change rows are the source table `raw.reading_changes`; in Dagster, they're the asset `change_file`. A translator tells Dagster that the two are one, and the order follows from it:

```python
class Translator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props):
        if dbt_resource_props["resource_type"] == "source" and dbt_resource_props["name"] == "reading_changes":
            return dg.AssetKey("change_file")
        return super().get_asset_key(dbt_resource_props)
```

The dbt assets have no partitions. They run once in each run, and this is where the build gets [its night](#a-partition-per-change-file):

```python
@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=Translator())
def refill_models(context, dbt):
    con = w.connect()
    w.create_raw(con)
    night = newest_night(con)
    dealer.load_dealer(con, night)
    con.close()
    variables = {"night": night, "fail_build": PLANT.get("fail_build", False)}
    yield from dbt.cli(["build", "--vars", json.dumps(variables, sort_keys=True)], context=context).stream()
```

`newest_night` reads the largest end date in the load manifest. The dealer's export is refreshed to that night, the connection is closed so that dbt can open the file, and dbt builds with `night` set to the same date. The `fail_build` variable is the planted failure, false everywhere else.

One job takes both halves. Leave `partitions_def` off the job: Dagster {{version:dagster}} deprecates it on asset jobs, and the job gets its partitions from the load. In the example, a run for the newest file makes {{out:dbt-inside-dagster:assets made by one run}} assets, `{{out:dbt-inside-dagster:first asset made}}` first, and all {{out:dbt-inside-dagster:checks passed}} checks pass. When a data test with severity `error` fails, its check fails, dbt skips the models that depend on the tested one, and the run fails. A test set to `warn` lets the build go on, as in [chapter 4](#contracts-and-severity).

## Find the same ideas in other orchestrators {#same-ideas-in-airflow-and-prefect}

Your team may already run Apache Airflow or Prefect. Both have most of what this chapter used, under other names. We ran only the Dagster column. The others come from the two projects' documentation, read on 31 December 2026.

| Idea | Dagster {{version:dagster}} | Airflow 3.4.1 | Prefect 3.9.9 |
| --- | --- | --- | --- |
| Start at set times | a schedule; its function returns run requests | [a timetable on the DAG](https://airflow.apache.org/docs/apache-airflow/3.4.1/authoring-and-scheduling/timetable.html) | [cron, interval or RRule schedules](https://www.prefect.io/docs/v3/concepts/schedules) |
| Fill in what was missed | the next tick requests every file not loaded | `catchup`, or [a backfill](https://airflow.apache.org/docs/apache-airflow/3.4.1/core-concepts/backfill.html) over a range | neither is on the schedules page |
| Give each file its own run | dynamic partitions | [asset partitions](https://airflow.apache.org/docs/apache-airflow/3.4.1/authoring-and-scheduling/assets.html), keys set as it runs | [a deployment run](https://www.prefect.io/docs/v3/how-to-guides/deployments/run-deployments), the file as a parameter |
| Retry a failed step | `RetryPolicy` on the asset | [`retries`](https://airflow.apache.org/docs/apache-airflow/3.4.1/core-concepts/dags.html) on the task | [`retries`](https://www.prefect.io/docs/v3/how-to-guides/workflows/retries) on the flow or the task |
| Skip, and show it | `SkipReason` on the tick | [`AirflowSkipException`](https://airflow.apache.org/docs/apache-airflow/3.4.1/core-concepts/tasks.html) skips a task | no skipped state in its [list of states](https://www.prefect.io/docs/v3/concepts/states) |
| Run one at a time | `max_concurrent_runs` for the installation | `max_active_runs` on the DAG | [`concurrency_limit`](https://www.prefect.io/docs/v3/concepts/deployments) on the deployment |

Airflow's two ways to fill a gap differ in who starts them. `catchup` is set on the DAG and is off by default; when it's on, the scheduler creates the runs that were missed. A backfill is started by a person, from the web page or the command line.

We recommend staying with the orchestrator that your team runs. What makes this pipeline safe to schedule is in the pipeline: loads that can repeat, files that can arrive in any order, and a build for the newest night. Each of the three products has a place to call them from.

Two of the three may come to share an owner. Dagster's founder [announced on 13 July 2026](https://dagster.io/blog/prefect-is-acquiring-dagster) that Prefect is acquiring Dagster Labs, and Dagster's [customer FAQ](https://dagster.io/dagster-customer-faq) says that Dagster will continue as a supported product. By 1 January 2027, [Dagster's pricing page](https://dagster.io/pricing) was marked as part of Prefect, and we had found no dated notice that the purchase had closed.

## Decisions about the nightly run {#decisions-about-the-nightly-run}

- A partition is one change file, so every missing one can be filled.
- The partition sets which file to load, and the newest loaded file sets which night to build.
- The schedule requests what isn't loaded, and a morning with nothing to do leaves a reason.
- Runs go one at a time, because one process can write to the warehouse.
- The load is retried, and the build isn't. A failed build is a person's to fix and run again, that morning.

The pipeline now starts itself, and it keeps a record that anyone in the office can read. The record is about files and runs, though, and the office relies on a list. A run can load its file, pass every check and still leave a wrong list behind it. And when NOAA sends nothing for a week, each morning's skip says that every file is loaded, which is true. Finding those failures, the ones that report success, is the work of [chapter 10](#recover-and-notice).
