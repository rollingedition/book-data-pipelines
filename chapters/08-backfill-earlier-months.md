---
chapter_id: backfill-earlier-months
---

# Backfill the months before the pipeline began

By the end of this chapter you can add a range of old days to a pipeline that began later, or rebuild one month, and show that no other day moved. The dealer matched each tank to a station that had reported on every day from July to September, yet the refill pipeline has never loaded those months.

Nothing dated before 1 October reaches its tables, because the book's copy of NOAA's change files keeps no older reading. So the pipeline can show how each station has done since October, and can't show how it did before. Nobody can check whether a good summer meant a good autumn. NOAA's full file holds July to September for the same stations. The work is to load those days without moving the ones already there, and to prove that they didn't move.

## Take old readings from the full file {#take-old-readings-from-the-full-file}

The pipeline has two sources, and only one of them can supply a summer. A change file lists what NOAA added, changed or withdrew between the two dates in its name. Those dates say when NOAA made the changes, not which days the readings are for, so NOAA's own change files do carry corrections to summer days. The book's copy leaves them out. The complete files wouldn't give us the summer either: a July reading that nobody has touched since 1 October isn't in them.

NOAA's full file has every reading for these stations from July on, each as it stood when the file was made. It has no history, and for old days that is enough.

A backfill is the work of running a data pipeline over past dates, in one run or several, to fill in dates it never processed or rebuild results that have to change. Ordinary scheduled runs usually handle only new or recent data. Ours takes its dates from two variables, `backfill_from` and `backfill_to`, and both days are included. Each reading in the range is rebuilt: from its change rows when it has any, and from the full file when it has none.

Without a backfill, nothing complains. The pipeline has no wrong row and no failed run. Its counts start on 1 October as if the weather did, and the dealer's question goes unasked.

Not everything can be filled in this way. The readings can, because a file still holds them. The dealer's record of its tanks can't, because no file says what the dealer had on a day in July. That is the limit [chapter 7](#what-a-snapshot-never-sees) found for a dbt snapshot.

## Run one code path for a night and a backfill {#one-code-path-for-both}

The range could be loaded by a script of its own, and that script would drift. Someone mends the nightly model and forgets the script, and the summer's rows then follow an older rule than the autumn's. So a backfill here is the nightly run with two variables more. `nightly.run_night` loads the files due by the night and builds every model, as it always does, and the range only adds to the keys that the readings model rebuilds.

Take two readings of station `USC00170409`, its highs on 5 July and 5 November. No change row in our copy holds the first, so its value comes from the full file. A change row holds the second, so its last change row gives the value, and the full file isn't used for it. One rule covers both.

Which keys does a range have to rebuild? Every key in its days, wherever it is held. If the model took them from the full file alone, it would pass over a withdrawn reading that a bad load had marked live again, because the full file doesn't hold that reading. So `touched`, in `dbt/08-backfill-earlier-months/models/marts/readings.sql`, collects keys from both sources and from the table itself:

```sql
touched as (
  select station, day, element from touched_changes
  union
  select station, day, element from full_range
  {% if backfill_from %}
  union
  select station, day, element from stg
  where day between date '{{ backfill_from }}' and date '{{ backfill_to }}'
  {% if is_incremental() %}
  union
  select station, day, element from {{ this }}
  where day between date '{{ backfill_from }}' and date '{{ backfill_to }}'
  {% endif %}
  {% endif %}
),
```

A key that neither source holds comes out marked deleted. With no range, the added lines disappear, and the model gives the same readings as chapter 6's.

[Chapter 5](#when-to-rebuild-in-full) would rebuild a table of this size in full, and says why this book keeps it incremental all the same. A backfill is one of the jobs that such a table makes harder.

The first backfill runs on 30 December, the newest night, and adds the whole summer in one run. Watch two things in its output: whether the later months moved, and how the dealer's stations did after the summer.

[Example: add-july-to-september](../examples/add-july-to-september.py)

The run added {{out:add-july-to-september:station-days added}} station-days, and all of their {{out:add-july-to-september:readings from NOAA's full file}} readings came from the full file. October to December didn't move, and neither did the refill list, since no tank's burn starts before 1 October.

The dealer's question has an answer, and it isn't the one hoped for. In the summer {{out:add-july-to-september:stations with a high and a low on all 92 days}} stations gave a high and a low on every day. Only {{out:add-july-to-september:of those, complete in October and November too}} of them did the same in October and November, about half. One, `{{out:add-july-to-september:station with a complete summer and no complete day since}}`, hasn't given a complete day since. It's the station of T065 and T066, the two tanks that [chapter 4](#count-days-without-a-reading) found with no readings at all. We stop counting at 30 November because December's readings are still arriving.

A complete summer is worth something. Of the {{out:add-july-to-september:stations without a complete summer}} stations without one, {{out:add-july-to-september:of the others, complete in October and November}} had a complete autumn, about a quarter. But the summer was all that the dealer had to go on, and it was never a promise. It can rank stations. It can't replace the count of days without a reading, which shows how each is doing this season.

One check has to change with the model. The [change-row test](#lose-a-late-file) compares the readings with their change rows, and the summer has none, so after this run it returns all {{out:add-july-to-september:readings from NOAA's full file}} of them. The model writes where each reading came from in its `source` column. Have the test leave out the rows whose `source` is `full_file`, and check those against NOAA's file, as the next section does.

Close your own connection to the warehouse before each of these runs, and open it again after. dbt writes through a connection of its own, and one that was open before the build may not show what dbt has written.

## Prove that the other months didn't move {#prove-other-months-held}

The last example said that October to December didn't move, and a claim like that needs a check for each way it could be wrong. We use two. A digest reduces a table's rows to ten characters, the same for the same rows in any order, so equal digests before and after a run mean that nothing in those rows changed. They can't say that the rows were right to begin with. For that we compare the readings with NOAA's full file.

| Comparison | Rules out | Can't rule out |
| --- | --- | --- |
| Digests of a table, before and after a run | A change to a live reading, station-day or tank | A value that was already wrong before the run |
| `missing`, `extra`, `different`, vs NOAA | A reading on one side, or a value that differs | A reading that the file also has wrong |

The first row covers a change to any column of those rows. The second compares with NOAA's full file, and also rules out a quality flag that differs.

A range can repair as well as add. This time we damage November in three ways, as a bad load might: five degrees added to every reading of one station, a withdrawn reading marked live again, and a reading that NOAA never sent. Then we rebuild November alone.

[Example: rebuild-november](../examples/rebuild-november.py)

The rebuild repairs all three. Before it, {{out:rebuild-november:different, before the rebuild}} readings differ from NOAA's file and {{out:rebuild-november:extra, before the rebuild}} are extra: the revived one and the invented one. After it, every count is zero. The full file supplied none of the values. All {{out:rebuild-november:November readings from change rows, after the rebuild}} live readings of November came from their change rows, as the rule says. The invented reading is still in the table as a deleted row, which no later model reads.

The digests show where the damage reached. The days outside November are the same at all three moments. `station_days` and `refill_list` never took the damage in, because only a run builds them. If a nightly run had come between the damage and the repair, it would have carried the wrong readings into both.

One kind of damage outlasts a range: a row whose key is itself bad, such as one with no station or with an element that we don't keep. It goes on failing its data test until a full refresh builds the table without it, and a backfilled table needs its range for that, as [the record of finished batches](#resume-from-finished-batches) shows.

The last comparison returns to the summer. It checks every live reading in the table against NOAA's full file, month by month, and counts where each came from. At the end it deletes one July reading from the table, which the chapter's [last section](#what-a-backfill-brings-back) takes up.

[Example: check-the-backfill](../examples/check-the-backfill.py)

All six months match, and only three of the matches prove anything. July to September came from the file that they're compared with, so their zeros show a true copy and no more. October to December came from change rows, {{out:check-the-backfill:readings from change rows, October to December}} of them, and none from the full file. There the two sources had every chance to disagree, and they don't.

That agreement is also our reason to trust the file for the summer. Where we can test it against rows of our own, it holds.

**Working rule:** Before you backfill from a file, compare it with your own rows on the days that both hold, and load the old days only when they agree there. When no days overlap, you have no such check, so say so to whoever uses the numbers.

## Choose the size of a batch {#choose-a-batch-size}

One run over 92 days worked. On a larger table it might stop on day 80, and then all of it would have to run again. A batch is a slice of a larger data job, such as one week of a long date range, that is processed as a unit. If each is saved whole or not at all, and doesn't depend on the others, one that fails can run again alone. We cut the summer into weeks, which gives {{out:resume-a-backfill:batches in the backfill}} batches, and the last one covers {{out:resume-a-backfill:days in the last batch}} day.

A smaller batch loses less when it fails, and costs more runs. Each batch here is a full nightly run: every model, every test and the dealer's dbt snapshot. `station_days` is a table that every run writes whole, so fourteen batches write it fourteen times. Our full file is loaded once, so a batch doesn't read it from the source again. Yours may: if each run calls a paid service, or scans a table that is billed by the scan, fourteen batches pay fourteen times.

dbt has a strategy that cuts a model into batches itself, called [microbatch](https://docs.getdbt.com/docs/build/incremental-microbatch). It cuts by event time. Event time is the moment when the thing that a row describes happened, as opposed to when the row was recorded or reached the system. Grouping rows by event time puts a late row in the period it belongs to. For a reading, it's the reading's day. You set `batch_size` to an hour, a day, a month or a year, and `event_time` on the model and on each model it reads. Where a model it reads has none, dbt warns, and reads all of that model for every batch.

We don't use it here, because of what a normal run rebuilds: today's batch, by the clock, and by default the one before it. Our nights come from the files' dates, and NOAA corrects days that are weeks old. We tried the strategy at the pinned versions, on a small table of our own and not on the readings. A normal run left an October correction unmade, and a run with `--event-time-start` and `--event-time-end` made it. dbt documents `dbt retry` for the batches that failed. In our trial it found nothing to retry, so we keep a record of our own.

**Working rule:** Choose the largest batch that you can afford to run again, since every batch pays for a whole run. Go smaller when runs often fail partway, and larger when the source charges for each read.

## Resume from the batches that finished {#resume-from-finished-batches}

A stopped backfill should cost only the batches that it didn't finish, so something has to list the ones that it did. That is `main.finished_batches`, with one row for each batch: its first day and its last. A retry skips a batch when both dates match a row, and runs the rest.

When the row is written matters more than what is in it. dbt runs a model's tests [after it writes the model](#contracts-and-severity). If the readings model wrote the row itself, the record would list a batch whose test then failed and whose station-days were never built, and the retry would pass over it. So `backfill`, the function in `lib/backfill.py` that starts the run, writes the row last, after `dbt build` has succeeded with its tests. The record can then be wrong in one direction only. If the run dies before the row is written, the batch runs again and writes the same rows.

To see it, we planted a fault. In the loaded copy of NOAA's file, one high on 6 August becomes 99.9 °C, and the run's copy of the project gains a test that no reading is above 60 °C. The sixth of the weekly batches, 5 to 11 August, holds that day.

[Example: resume-a-backfill](../examples/resume-a-backfill.py)

The run stopped at the sixth batch, and the two counts of days show why the record is needed. The readings hold {{out:resume-a-backfill:days of July to September in the readings}} days of the summer, and the record lists {{out:resume-a-backfill:days in the finished batches}}. The seven days between them are the failed batch, which was written and didn't pass. Anyone who judged by the table would have called it done.

We put the source right by loading NOAA's file again, and the retry ran {{out:resume-a-backfill:batches run on the retry}} batches: the one that failed and the eight that never started. The three tables then equal those of a single run over the 92 days.

{{fig:batches-of-the-backfill}} draws the record at the moment the run stopped, with one row for each batch and a bar across its days. The solid bars at the top are the {{out:resume-a-backfill:batches finished when the run stopped}} finished batches. The hatched ones are still to run, and the first of them is the batch that failed.

![Five finished batches run from 1 July into early August, and nine hatched batches, still to run, reach 30 September](../examples/figures/batches-of-the-backfill.svg "The batches of July to September when the run stopped")

Because both dates have to match, changing the cut halfway is safe: the new batches run, and repeat some work. To rebuild days that the record already lists, call `backfill` with their range, since `run_batches` would skip them.

The record has a blind spot. It lists the batches that finished, and it can't show that their rows are still in the table. A full refresh drops them. It builds the readings again from their input, and without a range that input is the change files alone. We backfill the summer again, in three batches this time, and then run the full refresh that [chapter 5](#repair-after-an-edit) uses to repair an edited file.

[Example: refresh-after-a-backfill](../examples/refresh-after-a-backfill.py)

The full refresh succeeds, and the summer is gone. The readings fall from {{out:refresh-after-a-backfill:readings after the backfill}} to {{out:refresh-after-a-backfill:readings after a full refresh without the range}}, and no test fails, because the rows that are left are all correct. The record still lists all {{out:refresh-after-a-backfill:batches the record still lists}} batches, so a retry runs {{out:refresh-after-a-backfill:batches a retry runs}} and repairs nothing.

The record also holds the repair. `full_refresh`, in `lib/backfill.py`, takes its range from it, from the earliest start to the last end, and every table comes back as the backfill left it. If two backfills had left days between them, this refresh would fill those days too.

dbt can also rule the accident out. With [`full_refresh: false`](https://docs.getdbt.com/reference/resource-configs/full_refresh) in a model's config, dbt ignores `--full-refresh` for that model. We tried it on the readings at the pinned versions, and a refresh with no range kept the whole summer. It has a cost: the refresh that repairs an edited file is ignored as well, until you take the setting out.

**Working rule:** Start a full refresh of a backfilled table only from code that reads its range from the record, and compare the row counts before and after. Add `full_refresh: false` when other people or jobs can start a build, and lift it for the one refresh that needs it.

## Know what a backfill brings back {#what-a-backfill-brings-back}

A rebuilt day takes on what its sources hold when the backfill runs, which may not be what it held before. Suppose NOAA corrects a July reading in a later copy of its full file. A nightly run won't bring the correction in, and neither will a backfill by itself, because `load_sources` loads the full file once. Load the later copy first, with `files.load_full_file`, and then backfill the range. A reading that the new copy corrects takes the new value, and one that it leaves out becomes deleted.

The old value is then gone. From October on, `raw.reading_changes` keeps every change that NOAA sent. For the summer nothing does, so keep a copy of each full file you load if you may have to explain an old number.

An erasure made only in the warehouse doesn't last either. [The check against NOAA's file](#prove-other-months-held) ended by deleting one July reading from the table and nowhere else. After a plain night the table had {{out:check-the-backfill:the erased reading's rows after a plain night}} rows for it. After a backfill of its day it had {{out:check-the-backfill:the erased reading's rows after a backfill of its day}}.

For weather that is a nuisance. For people's data it breaks a duty: someone erased from the warehouse, and still held by the source, comes back with the next backfill. *Data Governance as Code*, in its chapter on retention, consent and erasure, gives the rule. Erase in the source first, or in the same request, and keep a register of keyed hashes of the erased IDs that every load filters against. A backfill is a load, so it needs the same filter.

This chapter made five decisions to review before you adopt the pipeline:

- A backfill is the nightly run with a range, so old days and new ones follow one rule.
- A range rebuilds every key in its days, whether a source or only the table holds it.
- A file is trusted for old days because it agrees with our own rows on the days that both hold.
- A batch is finished when its whole build has passed, and the code that starts the run says so.
- A full refresh takes its range from the record of finished batches.

The pipeline can fill in its past, but someone still has to start it. Every run so far, nightly or not, was started by hand, and [chapter 9](#decide-what-to-run) hands that over to a scheduler.
