---
chapter_id: recover-and-notice
---

# Recover from failures and catch the silent ones

By the end of this chapter you can bring the pipeline back after a run that failed, running only what has to run again, and set two checks for the failures that raise no error. A failed run costs the dealer a morning at most, because someone sees it. A run that succeeds on wrong data can cost weeks.

The night of 29 October shows the second kind. [Chapter 9](#run-on-a-schedule)'s record would list that night as a success: the change file loaded, the build finished and every test passed. The file had also withdrawn {{out:the-night-readings-vanished:readings that went out}} readings, {{out:the-night-readings-vanished:share of the live readings that went out}} of those that were live. While a reading is out, its day adds no burn to the tanks that depend on it, and their calls come late. In October no tank had yet burned enough to be called, so this loss moved no call. In January the same loss could leave a house without heat, and nothing in the record would look different.

So this chapter takes the failures in two groups. The loud ones stop a run with an error, and the work is to know what to run again. The silent ones have to be looked for in the data.

## Kill a build and run it again {#kill-a-build-and-rerun}

A build can die at any moment, because the machine restarts or the process runs out of memory. [Chapter 2](#one-transaction-per-file) made the load of each file all or nothing. A dbt build writes several tables, so it needs its own answer to two questions: what is in the warehouse after a kill, and does running the same command again put it right?

To find out, we start a real `dbt build` in a child process and kill it with no warning, ten times. The model it builds is slow on purpose. A pre-hook, which is SQL that dbt runs before the model's own, writes a marker file when the build reaches the model, and the script kills the build as soon as the marker appears. Waiting for a set time instead would sometimes kill a build that hadn't reached the model yet.

[Example: kill-and-rerun](../examples/kill-and-rerun.py)

Running the same command again put the table right in {{out:kill-and-rerun:trials with the rerun's digest equal to the good build's}} trials: its digest, the fingerprint of its rows, equals the one from before the first kill. In every trial the build was still running when it was killed, and the table that the last good build left was whole.

The old table survives because dbt doesn't write into it. As [chapter 5](#repair-after-an-edit) saw in dbt's log, the new table is filled under another name and takes the old one's place at the end. Each kill came as that filling began, so it left the old one alone.

That leaves the moment of the exchange. In the log of dbt {{version:dbt-oss}} on DuckDB it's two statements: the old table is renamed out of the way, and then the new one gets the name. For the few milliseconds between them, no table has the name. We aimed 42 kills at that gap. Each one left the warehouse without the table, so a reader would have had an error, not a wrong list. The same command put the table back every time.

So what you can rely on is the rerun, more than the old table. The trials cover one model at one size. We didn't kill a build during the snapshot step, which keeps history that no rerun can recreate, so back up the warehouse file before you depend on that history.

## Rerun only what failed {#rerun-only-what-failed}

Most failed builds aren't killed. A model or a test fails, and dbt stops there and reports it. By then some steps have succeeded, and those that depend on the failed one have been skipped. When a model failed, you can mend it and run the whole build again. That gives the right tables, and at this size it's quick. On a warehouse where the first steps take an hour, you'd want to start from the step that failed. That's what `dbt retry` does: it [runs the last command again from the point of failure](https://docs.getdbt.com/reference/commands/retry).

We plant a failure in `station_days`, the model that turns each day's high and low into degree days. The faulty version reads NOAA's quality flag as a number. That works for a reading with no flag, which is all that [chapter 4](#test-data-and-logic)'s unit tests contain, so they pass. The first real flag is a letter, and the build stops. The builds before it are for 2 October, which gives the snapshot the K-factors from before the dealer's change, and for 27 November. The build with the fault is for 29 November.

[Example: retry-what-failed](../examples/retry-what-failed.py)

After the failure, `readings` is up to date and the refill list isn't. dbt skipped `refill_list`, so the table still holds the {{out:retry-what-failed:called on the list built for 27 November}} calls of 27 November. With the right model back in place, retry ran `station_days`, `refill_list` and the seven data tests that were skipped with them, and left alone `readings` and the snapshot, which had succeeded. The list then calls {{out:retry-what-failed:called on the list after retry}} tanks and equals a clean build's.

Two things about retry can catch you out. The first is what it repeats. At the pinned version, retry keeps the failed build's `--full-refresh`, and drops its variables and its target. So pass the night again. Without it, `station_days` was rebuilt and `refill_list` then failed, because its variable `night` was missing. If your profile has more than one target, pass `--target` as well. In our trial with two, the retry of a build that had failed on the second target ran on the default one.

A missing range does more harm, because nothing fails. We made `readings` fail during a full refresh of a backfilled table, mended it, and retried with the night alone. Retry refreshed the table in full again, without the range. It reported success, and every reading from July to September was gone. So when the build that failed was a full refresh, give the retry the backfill's range too, which [chapter 8](#resume-from-finished-batches) takes from its record.

The second is where retry looks. It reads `run_results.json`, the record that the last dbt command left in the target folder, and the next command overwrites it. We ran `dbt compile` after the failure, and retry then stopped with the message that there was nothing to retry, while the old list stayed in place. So run retry before any other dbt command. A build that was killed leaves no record at all, and there the answer is the whole build again.

A build that Dagster started keeps its record somewhere else. dagster-dbt gives each build a folder of its own inside the project's `target` folder, so after a failed run of [chapter 9's job](#run-dbt-as-assets-and-checks), a plain `dbt retry` finds no `run_results.json` and stops. We tried it. Name the failed run's folder with `--target-path`, and retry runs what failed. Or start chapter 9's `build_newest_night` job, which builds everything and needs no record.

Retry also can't help when a data test fails, although that looks like the same case. The tested model did succeed. It wrote a wrong table, and only the test after it failed. So retry runs the test again on the same wrong table, and it fails again. Once you've mended the model, select it and everything that follows it: `dbt build --select station_days+`, with the night. We ran both on [chapter 4](#turn-a-grain-into-a-test)'s repeated join. After the retry, the refill list still hadn't been built. The build with the selector built it, and the list it made was the right one.

That works because every build makes `station_days` whole. `readings` is incremental, and there the same command leaves the wrong rows in place. Once `readings` is written, [a post-hook lists the night's files as built](#rebuild-the-touched-keys), and only then do the tests run. So when a test fails, the files already count as built, and the next build finds no keys to rewrite. We tried it with a planted fault: after the model was mended and built again, the wrong rows were still there and the test failed again. A full refresh put them right. Run `dbt build --full-refresh --select readings+` with the night, and with the backfill's range if you have one.

| What happened | What to run |
| --- | --- |
| The build was killed | Run it again, whole |
| A model failed | Mend it, then retry |
| A data test failed | Mend it, then build from it |
| A data test failed on `readings` | Mend it, then refresh it in full |
| A loaded file was edited | Reload it, then refresh |
| A file came late | Load it, then build |

The commands, row by row:

- **The build was killed:** run the same command again, whole.
- **A model failed:** mend it, then run `dbt retry --vars '{"night": "<night>"}'` before any other dbt command. Add `--target` if you have more than one, and the backfill's range if the build was a full refresh. If Dagster started the build, add `--target-path` with that run's folder.
- **A data test failed:** mend the model, then run `dbt build --select station_days+ --vars '{"night": "<night>"}'`.
- **A data test failed on `readings`:** mend the model, then run `dbt build --full-refresh --select readings+ --vars '{"night": "<night>"}'`. If you have a backfill, add its range to the variables, as `backfill_from` and `backfill_to`.
- **A loaded file was edited:** load it again, then run a full refresh, with the backfill's range if you have one ([chapter 8](#resume-from-finished-batches)).
- **A file came late:** load it, then build for the newest night ([chapter 9](#a-partition-per-change-file)).

The first four rows also answer the case that [chapter 9](#loaded-but-not-built) left open, a good load followed by a bad build: the file stays loaded, and only the build runs again.

Until the rerun has finished, the old list looks like tonight's, because no column names its night. We recommend that you add one, which takes a line in the last `select` of `refill_list.sql`:

```sql
date '{{ var("night") }}' as built_for,
```

We tried it on a failed build for 29 November, and the list went on saying 27 November until the repair. The book's own project leaves the column out, so that its lists keep the same columns from chapter to chapter. In yours, whoever sends the list can then read the night beside the calls.

**Working rule:** Send the list only after a run in which every step succeeded, and only when it names tonight. After a failed model, mend it and retry with the variables and the target that the failed build had. After a failed test, mend the model and build from it, with a full refresh if the model is incremental. After a killed build, run the same command again.

## Look inside a night that succeeded {#inside-a-night-that-succeeded}

Every failure so far announced itself. A silent failure is a fault that raises no error, so a pipeline's runs look healthy while its result is wrong, incomplete or out of date. It is found by checking the data itself, not the record of runs. Retry is no use here, because no step failed.

What would you look at on the morning after 29 October? Most likely the total. There were {{out:the-night-readings-vanished:live readings before the night}} live readings before the night and {{out:the-night-readings-vanished:live readings after the night}} after it. A change of {{out:the-night-readings-vanished:net change in live readings}} in a table of that size would worry nobody. The script takes the change apart:

[Example: the-night-readings-vanished](../examples/the-night-readings-vanished.py)

The small change hides two large ones. {{out:the-night-readings-vanished:readings that came live}} readings came live that night, and {{out:the-night-readings-vanished:readings that went out}} went out, which is {{out:the-night-readings-vanished:share of the live readings that went out}} of what was there. A total can't show that, since arrivals cover for losses, so count the two separately.

Now follow the withdrawn readings one file further. The next file sent {{out:the-night-readings-vanished:sent again by the next file}} of them again, and {{out:the-night-readings-vanished:still out after it}} stayed out for longer. So this wasn't data lost for good, and the pipeline made no mistake: it did what the file's delete rows said. [Chapter 6](#keep-a-deleted-key) found that most of NOAA's withdrawals end this way. But nobody knew that on the morning of the 30th. All that the counts could say was that one reading in sixteen had gone overnight, and that is worth a person's look before a list is built on it.

## Set a limit on the share deleted {#limit-the-share-deleted}

A person can't look every night, so a count has to say which nights need it. A volume check is a check on whether a data load adds or removes an unusual number of rows, often made before the load is accepted. It catches a load far too small or too large, but can't say whether the values are right. Ours is a guard: it runs before the load, and a file outside its limit waits for a person to look at it. It watches the share of live readings that a file would remove, because a removal is what a total hides and what makes a call late.

Where should the limit be? The season's own nights are the evidence. The script works out what each file removed, with every earlier file loaded, and tries three limits. For the largest nights it also counts how many of the readings were back in the next file.

[Example: share-deleted-each-night](../examples/share-deleted-each-night.py)

{{fig:share-deleted-by-night}} draws the shares. Three nights in late October stand far above the rest. All of them cross the dotted line at 3%, two cross the dashed line at 5%, and none reaches 10%. The highest night after those three is in early December, still under the lowest line.

![Three late-October nights rise above the 3% line, two of them above 5%, and no night reaches 10%](../examples/figures/share-deleted-by-night.svg "The share of live readings removed each night, with the 3%, 5% and 10% limits")

We recommend 3% for this season. It stops {{out:share-deleted-each-night:nights stopped at 3%}} nights of {{out:share-deleted-each-night:nights with a file in the season}}, few enough that someone will look each time. A limit of 10% would never have stopped a load, and one of 5% would have passed 23 October, when {{out:share-deleted-each-night:share removed on 23 October}} of the readings went.

Don't read more into the 3% than that. We chose it on the same nights that we're judging it by, so it was bound to separate them well. It's also a share of a growing table. The file of 5 December removed {{out:share-deleted-each-night:readings removed on 5 December}} readings, almost as many as that of 29 October, and by then they were {{out:share-deleted-each-night:share removed on 5 December}} of the table, which passes.

That December night is the more troublesome one, too. After each of the three stopped nights, the next file brought back nearly everything. After 5 December it brought back {{out:share-deleted-each-night:back in the file after 5 December}} of the withdrawn readings. A guard measures how large a removal is, not how long it will last.

### Hold a file and release it {#hold-and-release}

When the guard stops a file, something has to keep that file out. The load takes every file that isn't loaded, so without more it would take the held one on the next run. Our load has an argument for this, `hold`, a list of end dates to leave out. The guard counts from the file and the raw table before the load, so a file that it stops has never been in the table.

This example starts on 28 October and runs the guard before each of the next four loads. A second warehouse builds the same nights with every file, to show what the hold changed.

[Example: hold-a-suspicious-file](../examples/hold-a-suspicious-file.py)

The guard stops the file of 29 October, at {{out:hold-a-suspicious-file:share that the file of 29 October would remove}}. Nothing new is loaded that night, so nothing is built, and the list of the 28th stands. The next three nights load and build without the held file. Then it's released: its date comes off the list, the next load takes it, and the newest night is built again. All three tables equal those of one load and one build. A file can go in late because the build [works out each reading from all of its change rows](#prove-incremental-equals-full), in the files' order and not in the order they were loaded.

What did the hold buy? A person could look before a list was built on the change. That night the look would have cost nothing and changed nothing: neither warehouse called a tank on any of the four nights, and the next file sent most of the readings again anyway. Expect most stops to end that way. You keep the guard for the night when a file is damaged, or when the withdrawal is real and large in the middle of January.

Leaving the file held is what does harm. A change file brings readings as well as removing them, and by 1 November the held file's absence had left {{out:hold-a-suspicious-file:readings missing on 1 November because of the hold}} readings out of the table. The withdrawal itself was mostly over after one night. So a stop costs a list without that file's readings each night until the release, and it should be settled the same morning.

To look at a file, read which stations and days its delete rows name, and then compare your copy with the one that NOAA publishes. If they're the same, release it, even when the withdrawal looks odd, because the table's job is to equal its source. Keep it held only if your copy is damaged, and fetch it again, or if NOAA says that the file is wrong.

One part isn't built here. [Chapter 9](#decide-what-to-run)'s tick requests every file that has come and isn't loaded, so it would request the held one each morning, and the load would take it. The list of held dates therefore has to be kept where the schedule reads it too, such as a table in the warehouse, with a reason beside each date.

**Working rule:** Set the limit above the largest ordinary night of your own season, and work it out again as the table grows. When a file is stopped, look at it that morning and release it unless your copy is damaged or the source withdraws it. If your source never deletes, watch the number of rows added instead.

## Notice when no file comes {#notice-when-no-file-comes}

The guard needs a file to count. When none comes, nothing runs, and [chapter 9](#decide-what-to-run)'s tick truthfully reports that every file is loaded. [Chapter 2](#check-the-dates-join-up)'s check on the chain of dates is no help either, because it finds a file that's missing between two others and can't see one that's missing at the end.

What does change is the age of what we have. Source freshness is the age of the newest data that a source has sent, measured at the moment of the check. A high age shows that the source is quiet or that a file is missing, but not which of the two. We measure it by the end dates in the file names. *Business Intelligence with Agents*, another Rolling Edition book, measures the same thing by load times.

dbt has a check of this kind too. Its [page on source freshness](https://raw.githubusercontent.com/dbt-labs/docs.getdbt.com/current/website/docs/docs/build/sources.md) describes one that takes the newest load time, from a column or from the warehouse's own metadata, and compares it with the clock. For a live source that's a good default. It can't answer for a past morning, though, and nothing in this book reads the clock, so our check takes the morning as an argument.

It runs at 6 a.m. and counts as chapter 9's tick does, so a file counts from the morning after its end date. The files carry no arrival times, so that is a convention, and not a measurement of when NOAA sent them. The script counts the mornings on which three limits would have given a warning, and then builds the lists from either side of the longest silence.

[Example: is-the-source-late](../examples/is-the-source-late.py)

This source is often quiet. No file ends on {{out:is-the-source-late:days with no file, 2 October to 30 December}} days of the season, so people would learn to ignore a check that warned after one quiet day. The longest run is {{out:is-the-source-late:longest run without a file}}. In that run, a limit of three days warns first on {{out:is-the-source-late:first warning of the longest run, limit 3 days}}, and a limit of seven only on {{out:is-the-source-late:first warning of the longest run, limit 7 days}}, the day on which the next file ends.

Those days matter because the list waits with the source. It called {{out:is-the-source-late:tanks called on the list of 17 November}} tanks on 17 November, and stood like that for a week. The list of 25 November, the next that could be built, called {{out:is-the-source-late:tanks called on the list of 25 November}}. All {{out:is-the-source-late:new calls on 25 November}} new calls had waited for the one file that ended the silence.

Take T005. On the list of 17 November it had burned {{out:is-the-source-late:T005, gallons burned on the list of 17 November}} gallons, a few short of the 175 at which the dealer calls. In fact it had passed 175 on {{out:is-the-source-late:T005, due day on the list of 25 November}}, but no reading in the table was for a day after {{out:is-the-source-late:newest day with a reading on 17 November}}. That's usual, since [a reading reaches the table about three days after its day](#measure-how-late). What wasn't usual is that the following week brought nothing.

Most of the new calls are like T005: {{out:is-the-source-late:new calls due before it}} were due from 14 to 17 November, before the silence began, and only {{out:is-the-source-late:new calls due in the silence}} during it. So a silence delays more calls than the days it covers would suggest. It also holds up the days before it, whose readings were still on their way.

We recommend a limit of three days. It would have given a warning on {{out:is-the-source-late:mornings with a warning, limit 3 days}} mornings of the season, half of them around this silence and the rest after two shorter gaps in December. A limit of two gives {{out:is-the-source-late:mornings with a warning, limit 2 days}} mornings with a warning, and the first warning of the longest run comes a day earlier. A false warning costs little, because someone reads a web page and no list changes.

After a warning, look at NOAA's own listing of files. If a newer file is there, fetch it, because the fault is ours. If none is there, the source is quiet and you can't build a better list. Then tell the office how old the readings are, so that someone can read the gauges of the tanks that are nearly due.

**Working rule:** Every morning, compare the age of the newest file with a limit set from the source's own gaps, three days here. When it's over, read the source's listing before you touch the pipeline. For a source that sends something every day, use one day.

## What goes wrong in recovery {#what-goes-wrong-in-recovery}

The two checks leave gaps, and a held file falls into one of them. The freshness check reads file names, so a file that came and was held counts as fresh. Chapter 9's list of files that have come and aren't loaded does show it, but not that someone held it on purpose. A person who is new to the job would load it. Write down who held it, why, and when it should be settled.

The guard counts rows and never reads a value. A file that changes a thousand temperatures and withdraws nothing removes 0%, and passes. Only the [comparison with NOAA's full file](#reconcile-with-the-source) finds that.

The third gap is the person. Both checks end in someone looking, and a warning that is sent to nobody in particular is one more silent failure. Give each check an owner and a place where its warnings arrive, and test it once by lowering the limit until it warns.

## Decisions about recovery {#decisions-about-recovery}

- After a kill, run the same command. The rerun is what makes a build safe.
- After a failed model, retry with the failed build's variables and target, before any other dbt command. After a failed test, mend the model and build it and what follows, with a full refresh if it's incremental.
- A list goes out only from a run in which every step succeeded, and it should name its night.
- A file that would remove more than 3% of the live readings is held before it loads, looked at the same morning, and nearly always released.
- When the newest file is more than three days old at 6 a.m., someone reads the source's listing.

With these, the pipeline recovers from its own failures, and the source's surprises reach a person. One author of surprises is left, and it's us. The next change to a model may pass every test, in a run that raises no warning, and still move calls on the list. [Chapter 11](#change-it-safely) shows how to see which ones before the dealer does.
