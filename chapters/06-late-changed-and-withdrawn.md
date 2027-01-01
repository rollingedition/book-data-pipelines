---
chapter_id: late-changed-and-withdrawn
---

# Handle readings that arrive late, change or vanish

By the end of this chapter you can bring a table into line with NOAA's own full file, row for row, and say how a past answer moved when readings arrived late, changed or were withdrawn.

[Chapter 5](#build-only-what-changed)'s nightly table equals a full rebuild, so the pipeline agrees with itself. It can still be wrong. NOAA publishes a full file of the same readings, and the table has yet to be set beside it. Three things can come between the two: readings that reach the pipeline days after the day they describe, readings that change after they arrive, and readings that NOAA withdraws, often to send them again.

The dealer's refill list shows the stakes. Built on the night of 29 November, from the readings that had arrived by then, it calls {{out:refills-that-moved:called as built, 29 November}} tanks. Built for the same night from the readings as they stand on 30 December, with the same tanks and the same K-factors, it calls {{out:refills-that-moved:called from the final readings, 29 November}}. Neither number is a bug. Every tank that the second list adds is there because of days that had no usable high and low on the night and have both on 30 December.

The chapter takes the changes one at a time: how late readings arrive, which updates change a value and which only a flag, and which withdrawals are final. Then it puts the table beside NOAA's full file, finds two readings too many, and mends their cause, a file that a later file replaced. Last, it returns to the dealer's two lists.

## Measure how late readings arrive {#measure-how-late}

The first difference is one of time. Late-arriving data is data that reaches a pipeline after the period it describes has already been processed. Results for that period stay incomplete until they are worked out again. Here the period is a day, and a reading reaches the pipeline on the night of the first change file that inserts it. Its lateness is the number of days from the reading's own day to that night. Some of the season's files cover several days, and a reading in one of those may have been ready sooner. The pipeline still had to wait for the file, so the file's end date is the one to count to.

How late should you expect a reading to be? [Menne and others](https://doi.org/10.1175/JTECH-D-11-00103.1), who described the database in 2012, give two yardsticks. Where a station reports in near real time, its latest daily summary should be one or two days behind the calendar date. Sources that send their data with a delay generally run one or two months behind. That was the network as they saw it, so this season needs its own measurement.

Run the example to take it. It loads every change file in order, finds the first one that inserts each reading, and subtracts the reading's day from that file's end date.

[Example: how-late-are-readings](../examples/how-late-are-readings.py)

The median reading reaches the table {{out:how-late-are-readings:median days late}} days after its day, close to the first yardstick. What a list has to live with is the other end: {{out:how-late-are-readings:share more than 7 days late}} of the readings came more than a week late. Even that share is low, because a December reading still on its way on 30 December isn't counted at all. Among readings for the days up to 30 November, which had at least 30 days to arrive, it's {{out:how-late-are-readings:share more than 7 days late, readings to 30 November}}.

{{fig:lateness-of-first-readings}} shows that the lateness doesn't fade out evenly. The bars peak at {{out:how-late-are-readings:most common lateness, days}} days and have almost gone after two weeks: {{out:how-late-are-readings:readings 16 to 29 days late}} readings came 16 to 29 days late. Then the last bar stands up again, with {{out:how-late-are-readings:readings 30 or more days late}} readings that came thirty days or more after their day. That's the range of the second yardstick, though we didn't trace each reading to its source. A few more days of waiting wouldn't have brought them in.

![Most readings first arrive one to four days after their day. The bars almost vanish after two weeks, and the last one, which holds the readings thirty or more days late, stands up again.](../examples/figures/lateness-of-first-readings.svg "How many days after its day each reading was first inserted, over the season")

This matters because of how a list counts. It counts only the readings that had arrived by its night, and a day without them adds no burn. So a reading that is still on its way can make the list call a tank late, never early. [Chapter 4](#count-days-without-a-reading) counted the gaps that this leaves on the night of 29 November, and [the last section of this chapter](#see-which-refills-moved) follows them to the tanks.

**Working rule:** Measure lateness on your own source before you tell anyone how complete a list is. Don't hold the list back for it: call a tank as soon as its burn reaches 175 gallons, because a reading that arrives later can only add to that burn. Use the 90th percentile, {{out:how-late-are-readings:90th percentile, days late}} days here, to say how many recent days are still filling in, and print that beside the list. Waiting is right only for a decision that later readings could undo, such as closing a month's accounts.

## Tell a changed value from a changed flag {#changed-value-or-changed-flag}

A reading the table already holds can change, and NOAA's update rows say how. The readme defines an update as a change to a value or a flag that was present on the earlier date ([NOAA's readme for the change files](https://www.ncei.noaa.gov/pub/data/ghcn/daily/superghcnd/readme-superghcnd_diff.txt)). Two kinds of change matter to the table, and they look alike in the file.

A changed value changes the degree days that the list adds up. A changed quality flag settles whether the value counts at all, because [chapter 3](#convert-units-in-one-place) leaves a flagged value out of the degree days. A table that applied only the updates with another value would go on using readings that NOAA has since flagged, and go on leaving out readings whose flag is gone. So the table takes the value and the quality flag together, from the newest row for each key. NOAA's rows carry two more flags, for how a value was measured and which source sent it, and the table keeps neither.

Sorting each update by the row before it for the same reading shows which kind of change it is.

[Example: what-updates-change](../examples/what-updates-change.py)

Almost every update leaves the value alone. Of the {{out:what-updates-change:updates after an insert}} that follow the insert of the same reading, {{out:what-updates-change:after an insert, only a flag changed}} change only a flag, and nearly all of those change NOAA's source flag, which the table doesn't keep. Only {{out:what-updates-change:after an insert, value changed}} change the value.

The few that change the quality flag are the ones to protect. There are {{out:what-updates-change:flag-only updates, quality flag changed}} of them among the flag-only updates: {{out:what-updates-change:quality flag cleared, flag-only updates}} clear the flag, which returns a value to the degree-day sums, and {{out:what-updates-change:quality flag set, flag-only updates}} set one, which takes a value out. A pipeline that skipped flag-only rows as noise would have every one of these readings wrong, and its values would all still match NOAA's.

A reading can also change twice. {{out:what-updates-change:updates after another update}} updates follow another update for the same reading, and every one of them changes the value. Of the value changes that follow an insert, {{out:what-updates-change:value changes, quality flag set}} carry a quality flag: the table holds the changed value, and `station_days` leaves it out.

## Keep a deleted reading's key {#keep-a-deleted-key}

NOAA also takes readings away. A delete row says that a reading that the earlier version of the dataset held isn't in the later one. [NOAA's readme for the change files](https://www.ncei.noaa.gov/pub/data/ghcn/daily/superghcnd/readme-superghcnd_diff.txt) defines it that way and gives no reason, so the row tells us that NOAA has withdrawn the reading, not that the reading was wrong. The table can remove its row, or keep the key and mark it. A soft delete is a way to delete a record by marking its row as deleted instead of removing it. Queries have to leave the marked rows out, but the table still shows that the record existed and was withdrawn. Our table does the second.

Removing the row looks tidier, and in an incremental table it's where a mistake starts. The build replaces only the keys that are in the model's result ([chapter 5](#build-only-what-changed)). If the model left a withdrawn reading out of its result, the build would find nothing to replace, and the old row would stay in the table, live, with its old value. Keeping the key avoids that: the model returns it with `is_deleted` set, and the build overwrites the old row. [Chapter 3](#state-each-grain) built `readings` that way from the start.

The mark also tells a reading that NOAA has withdrawn from one that it never sent. It says nothing about the past. A reading that was withdrawn and then came back looks like any other live row, so the history of withdrawals has to be read from the change rows, in `raw.reading_changes`.

Following each delete row to the reading's next row shows whether the reading comes back.

[Example: deleted-then-sent-again](../examples/deleted-then-sent-again.py)

Most withdrawals are short. Of the {{out:deleted-then-sent-again:delete rows}} delete rows, {{out:deleted-then-sent-again:sent again by the next row}} are followed by the same reading sent again, nearly always with the value that it had. The median wait is {{out:deleted-then-sent-again:median days out before it came back}} day.

Those are rows, not readings, because NOAA can withdraw one reading more than once. They fall on {{out:deleted-then-sent-again:readings withdrawn at least once}} readings, and {{out:deleted-then-sent-again:not sent again}} of those hadn't come back by 30 December.

One reading shows the pattern. The trace in the output follows station `USC00170409`'s high for 19 November. NOAA sent it in the file ending 25 November, withdrew it in the file ending 27 November, sent it back in the file ending 29 November, withdrew it again in the file ending 5 December and sent it back in the file ending 11 December. The value is 156 every time, in tenths of a degree Celsius. After the last of those files the table has one live row for the reading, with that value and no sign of either withdrawal. The degree days need nothing more. Only the change rows show that it was ever away.

A row that is still deleted at the end of the season is a claim about NOAA's full file: this reading shouldn't be in it. If the file did hold it, the comparison in the next section would count it as missing.

**Working rule:** Keep a withdrawn reading's key, and have the model return it marked as deleted, so that the build overwrites the old row. Read the count of deleted rows as what the source has withdrawn and not sent again so far, never as a count of wrong readings. To learn how often a source withdraws, count its delete rows. A table that is rebuilt in full every night can leave the withdrawn rows out, provided that nobody needs to tell them from readings that never came.

## Reconcile the table with NOAA's full file {#reconcile-with-the-source}

Reconciliation is a check that compares a table with its source, by totals or record by record, and reports where the two differ. It can find a mistake that a pipeline's own tests repeat, because the source doesn't depend on the pipeline. Ours goes record by record, and sorts what it finds into missing, extra and different. [Chapter 5](#build-only-what-changed)'s check compared the table with our own rebuild, so a mistake in the model was on both sides. NOAA's full file is the other side that this check needs: every reading that NOAA holds for these stations, as we fetched it on 31 December, with its value and its quality flag.

A reading is live when it isn't deleted, and the comparison takes live rows only. NOAA's file has no row for a reading that NOAA has withdrawn. Counting our deleted rows as extra would charge the table for a withdrawal that NOAA made.

The three lines come in one order throughout the book. A missing reading is in the file and not in the table. An extra one is in the table and not in the file. A different one is in both, with another value or another quality flag. The count of rows can't stand in for them, because a table that lacks one reading and holds one too many has the right total. They can't stand in for the count either. They compare keys, so a reading that is in the table twice changes none of the three.

Chapter 5's table, built over the season one night at a time, is the one set beside the file here.

[Example: reconcile-with-the-full-file](../examples/reconcile-with-the-full-file.py)

The table holds {{out:reconcile-with-the-full-file:extra}} readings that NOAA's full file doesn't. Nothing is missing, and no reading that both hold differs in its value or its quality flag. The counts agree with that: {{out:reconcile-with-the-full-file:live readings}} live readings in the table, and {{out:reconcile-with-the-full-file:readings in NOAA's full file, 1 October to 30 December}} in the file.

The output gives each extra reading's history in the change files. They are the high and the low for 13 December at station `USC00435982`. Each has a single change row, an insert in the file ending 14 December. No later file touches either one, and the file ending 19 December, which covers 13 to 19 December, has nothing for them. The next section explains why, and what the table should have done about it.

In production, nothing would have reported these two. Each is a well-formed row with a plausible value, every test on the table passes, and a full rebuild from the same files holds them too. No check that looks only at the table can find them.

**Working rule:** Reconcile live rows with the source's full file whenever the source publishes one, and compare every column that a later model reads, not only the key and the value. Read the three lines first, then the two counts, and count the rows for each key, because a repeated row shows in none of the three lines. Where there is no full file, that count and the chain of file dates ([chapter 2](#check-the-dates-join-up)) are what you have. Say in the table's notes that neither can show a reading that never came.

## Retire a superseded file {#retire-a-superseded-file}

A superseded file is one whose dates a later file covers again. The season has one, and it's where the two extra readings came from. The file ending 14 December holds the changes from 13 to 14 December, and the file ending 19 December holds the changes from 13 to 19 December. Both start from the same version of the dataset, the one for 13 December. [NOAA's readme for the change files](https://www.ncei.noaa.gov/pub/data/ghcn/daily/superghcnd/readme-superghcnd_diff.txt) allows that, since it defines a file by the two dates in its name. [NOAA's main readme](https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt) describes the files as differences between two successive update runs, and that description alone gives no warning of an overlap.

No row withdraws the earlier file, and our load manifest still lists it. What changes is whether its rows count. They do until the file ending 19 December is loaded. From that night the later file's rows take their place, which changes little: all but {{out:replace-a-superseded-file:keys in the superseded file only}} of the earlier file's readings are in the later one too.

Those are the high and the low for 13 December at station `USC00435982`. The file ending 19 December compares two versions, those of 13 and 19 December, and it can name a reading as deleted only if the first of them held it. The version for 13 December didn't, so the later file has no row for either reading. This is our reading of NOAA's definitions. The readme doesn't discuss a reading that only an overlapped file added.

So the model has to handle it. It rebuilds a key when a file that holds the key is new, or when that file's status has changed. The rebuild leaves out the superseded file's rows, and a key with no other row is written as deleted. Here is the predicate that changed, from the `readings` model of this chapter's dbt project:

```sql
touched as (
  select distinct s.station, s.day, s.element from stg s
  where not exists (select 1 from main.applied_files a
                    where a.file_end = s.file_end and a.is_superseded = s.is_superseded)
),
```

After each build the model writes every file's status to `applied_files`, so a file whose status has changed since then no longer matches its row there. Before this chapter, `applied_files` held only each file's end date, and a change of status couldn't be seen.

[Chapter 5's change-row test](#lose-a-late-file) needs the same rule. As it was written, it counts the superseded file's rows, so it returns these two readings on every run, although the table is right. Add `where not is_superseded` to its first query, before the `qualify`. Then compare `coalesce(c.is_deleted, true)` with the table's `is_deleted`, so that the test expects a key with no row left to be marked deleted.

The table is built on 14 December, then on 19 December, then on 30 December, and the last build is compared with NOAA's full file.

[Example: replace-a-superseded-file](../examples/replace-a-superseded-file.py)

On 19 December the build has to reach back to a file that it had already applied. The two files hold {{out:replace-a-superseded-file:keys in the new file or the superseded one}} keys between them, and {{out:replace-a-superseded-file:keys in the superseded file only}} of those are in the superseded file only. A build that touched only the new file's keys would have passed over them, which is how chapter 5's table came to keep them live.

The number of deleted readings goes from {{out:replace-a-superseded-file:deleted readings, built on 14 December}} to {{out:replace-a-superseded-file:deleted readings, built on 19 December}} between the two builds, and the superseded file accounts for only part of that. The output gives each reading's cause. NOAA's own delete rows, in the file ending 19 December, withdraw {{out:replace-a-superseded-file:withdrawn by NOAA's delete rows}} readings for 12 December at the same station. The other {{out:replace-a-superseded-file:held only by the superseded file}} are the pair for 13 December.

The table now matches its source. On 30 December none of its {{out:replace-a-superseded-file:live readings}} live readings is extra, none that NOAA holds is missing, and every value and quality flag agrees. The {{out:replace-a-superseded-file:deleted, left out of the comparison}} deleted readings are left out of the comparison, as before.

**Working rule:** When a later file covers a file's dates again, rebuild the keys of both. Then reconcile on the night that the file's status changes, because the build itself reports nothing when a reading is left behind. If your source promises that its files never overlap, you can leave this logic out, but test the promise on the load manifest ([chapter 2](#check-the-dates-join-up)) and stop the run when it breaks.

## See which refills moved {#see-which-refills-moved}

With the table equal to NOAA's full file, we can return to the dealer's two lists for the night of 29 November. One is the list built that night, from the readings that had arrived. The other stands for the same night and uses the final readings, which are the readings as they stand on 30 December. The example checks that those equal NOAA's full file before it uses them.

The two lists share their tanks and their K-factors, because every change to a K-factor in the dealer's log is dated before the night. Only the readings differ, so every difference between the lists comes from a reading that arrived, changed or was withdrawn after the night.

The next script compares the lists tank by tank and works out what moved each call. Then it sets beside them what chapter 4's station average would have done on the same night.

[Example: refills-that-moved](../examples/refills-that-moved.py)

The final readings call {{out:refills-that-moved:called only from the final readings}} tanks that the list built that night left out, and none of the {{out:refills-that-moved:called as built, 29 November}} that it called drops off. On the night, the added tanks had {{out:refills-that-moved:tank-days without a reading, the new tanks, as built}} tank-days without a reading between them. In the final readings, the same days have {{out:refills-that-moved:tank-days without a reading, the new tanks, the same days in the final readings}}. That is the whole cause. Give the night's list only the days it lacked, leave every other day as it was, and all of the added tanks are called.

The same days move some calls that both lists make. Most don't move: {{out:refills-that-moved:called on both, due the same day}} tanks keep their due day. {{out:refills-that-moved:due earlier in the final readings}} are due earlier in the final readings, by up to {{out:refills-that-moved:largest move, days}} days, and the added days alone take each of them to its new due day.

One tank moves the other way. T129 was due on {{out:refills-that-moved:T129, due day as built}}, and by the final readings it's due on {{out:refills-that-moved:T129, due day from the final readings}}. {{out:refills-that-moved:T129, days whose low NOAA withdrew after the night}} of its October days had both values on the night and only the high in the final readings, because NOAA withdrew the lows in the file ending 5 December. A day without a low has no degree days, so those days leave the tank's total, and it reaches 175 gallons a day later. This is the one call that a withdrawal moved.

What a gap can hide shows best in one tank. On the night, T240 had burned {{out:refills-that-moved:T240, gallons burned, 29 November}} gallons, short of the 175 that calls a tank, with {{out:refills-that-moved:T240, days without a reading, 29 November}} days without a reading. The list didn't call it. The final readings fill most of those days, and the tank was due on {{out:refills-that-moved:T240, due day from the final readings}}.

Could the dealer have done better that night? [Chapter 4](#count-days-without-a-reading) filled each gap with its station's average day. Set against the final readings, that finds most of the tanks that the night's list left out, and adds others that the final readings don't call:

| Tanks | List built that night | With the station's average |
| --- | --- | --- |
| Called | {{out:refills-that-moved:called as built, 29 November}} | {{out:refills-that-moved:called with the station's average in the gaps}} |
| Called, but not from the final readings | {{out:refills-that-moved:called only as built}} | {{out:refills-that-moved:added by the average, not called from the final readings}} |
| Left out, but called from the final readings | {{out:refills-that-moved:called only from the final readings}} | {{out:refills-that-moved:called from the final readings, missed by the average}} |

Nobody can say what a truck would have found at the {{out:refills-that-moved:added by the average, not called from the final readings}} tanks that only the average calls. In the final readings none of them reaches 175 gallons, but every one still has days without a reading, {{out:refills-that-moved:tank-days without a reading, those not called, in the final readings}} tank-days between them. The readings can't settle those calls either way.

That holds for the final list as a whole. Across all {{out:refills-that-moved:tanks on the books, 29 November}} tanks it still lacks a reading on {{out:refills-that-moved:tank-days without a reading, all tanks, from the final readings}} of {{out:refills-that-moved:tank-days counted, all tanks, from the final readings}} tank-days. Those are the days that [chapter 1](#check-against-the-full-file) warned of, now counted.

Which risk to carry is the dealer's to choose. The list built that night left some tanks off when they were up to {{out:refills-that-moved:longest time past due on the night, the new tanks, days}} days past their due day, and each of those days brings a tank closer to running dry in winter. The average would have sent trucks to most of them, and to others where the trip may have been wasted. Neither choice is free. The pipeline doesn't make it for the dealer by filling a gap with a guess: it keeps the gap and counts it. It also keeps only one list, the newest, so [chapter 7](#rebuild-a-past-list) works out how to rebuild the list as a past night had it.

**Working rule:** Store each list with a gap count for every tank, called or not, because the gaps that matter most lie under the tanks that it leaves out. Don't fill them inside the pipeline. If you fill them, do it in a separate, labelled measure, and once the late readings are in, count both the calls that it added without their support and the calls that it still missed. Treat the tanks that only the filled version calls as tanks to check. Where a check costs as much as a trip, and a dry tank far more than either, send the truck.

