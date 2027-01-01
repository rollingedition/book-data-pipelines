---
chapter_id: keep-the-history
---

# Keep the history that a rebuild loses

By the end of this chapter you can say what the dealer had to go on for a past night's list, and which K-factor was in force on any day that its history covers. You'll keep the dealer's tanks as a dbt snapshot, rebuild a past night's refill list in a fresh database, and see which history no rebuild can bring back.

A customer asks the dealer about one night: on what you knew on 29 November, should T203 have been called? Today's tables say yes, and give {{out:the-list-as-of-nov-29:T203, due day from today's tables}} as the day it was due. They can't answer for that night, for two reasons. `readings` matches NOAA's full file as NOAA has it today ([chapter 6](#retire-a-superseded-file)), so it holds readings that hadn't arrived by then. And the dealer's table holds one K-factor for each tank, today's, so the list burns the degree days from before 4 November at a rate that T203 has had only since that day. Take away both, and the answer is no.

The list that chapter 6's project builds for that night calls T203 too, because it uses today's K-factor for every day. That is our model's fault, not the dealer's, and this chapter puts it right.

A true answer needs two histories. One is what NOAA had sent by a given night. The change files already keep that: a rebuild loads every file that ends on or before the night. The other is what the dealer had on record, and the pipeline doesn't keep it yet, because each export shows the tanks only as they stand on the night it was taken. This chapter keeps that second history in a dbt snapshot, and then rebuilds from both.

## Snapshot the dealer's tanks {#snapshot-the-dealers-tanks}

The dealer's table is overwritten in place. When the dealer changes a tank's K-factor, the row takes the new value, and the old one is gone. Data warehouses have met this problem for a long time, and have a name for such a table. A **slowly changing dimension** is a table that describes things, such as customers or products, whose attributes change now and then. A change can overwrite the old value, which loses it, or add a dated row, which keeps it. Kimball Group calls the first of these [type 1](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-1/) and the second [type 2](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-2/). The dealer's table is type 1, and we build a type 2 table from it.

dbt has a tool for that. A **dbt snapshot** is a table in which dbt keeps each version of another table's rows that its runs have seen, with dates for when each version held. It preserves earlier values that the original overwrites. The dates come from a last-updated column or from the runs themselves. Each row carries the source's columns and four that dbt adds. Two of them matter here, `dbt_valid_from` and `dbt_valid_to`, because they give the version's validity interval.

A **validity interval** is the period over which one version of a record held, from the moment it took effect up to, but not including, the moment it was replaced. The current version's interval has no end yet. So a tank whose K-factor changed once has two rows with the same ID, and the day on which the first row ends is the second row's first day.

A dbt snapshot isn't the time travel that a table format offers. A table format's history is of what was written to the table. A dbt snapshot's history is of what the source said at each build, so it is only as complete as the builds that looked. The section [on what a snapshot never sees](#what-a-snapshot-never-sees) comes back to that limit.

One YAML file configures it, with the source, the key, and the column that dates each change:

```yaml
snapshots:
  - name: dealer_tanks_snapshot
    relation: source('raw', 'dealer_tanks')
    config:
      unique_key: tank_id
      strategy: timestamp
      updated_at: updated_on
```

Every build runs the snapshot as one of its steps, so each build looks at the dealer's export and records what it finds. Running the season's builds up to 29 November, the nights that [chapter 5](#build-only-what-changed) built, leaves a snapshot to read, and two tanks' versions show what it holds.

[Example: snapshot-the-tanks](../examples/snapshot-the-tanks.py)

A version's dates are the dealer's, not the build's. The first build ran on {{out:snapshot-the-tanks:the snapshot's first build}}, but T203's first version starts on {{out:snapshot-the-tanks:T203, first version valid from}}, the day the tank was filled, because dbt takes each version's start from the dealer's own `updated_on`.

T203's two versions meet with no gap and no overlap. The first has K-factor {{out:snapshot-the-tanks:T203, K-factor, first version}} and closes on {{out:snapshot-the-tanks:T203, first version valid to}}, and the second, with {{out:snapshot-the-tanks:T203, K-factor, second version}}, starts that day. Since an interval leaves out its end, the first K-factor held through 3 November and the second applies from the 4th.

T134 was removed on 20 November. The dealer keeps a removed tank in the export with a `removed_on` date, so the removal is a change like any other: the first version closes on {{out:snapshot-the-tanks:T134, first version valid to}}, and a second starts with `removed_on` set. The tank is never missing from the export, so nothing has to infer a removal.

**Working rule:** Snapshot each source table whose rows change in place and whose earlier values a later question may need. Start on the first build you ever run, because a dbt snapshot holds no version that was replaced before its first run. Give it the source's own change date as `updated_at`, once you've checked that the date moves whenever a row changes.

## Date versions by the source's clock {#date-versions-by-the-source}

T203's versions carry the dealer's dates because of one line in the configuration, the strategy. dbt has two, and they differ in how they find a change. The **timestamp** strategy looks at the source's `updated_at` column, and records a change only when its date is later than the one that dbt stored. The **check** strategy compares the values in the columns that `check_cols` lists.

The dealer's export suits the first. `updated_on` holds the day of each tank's last change, so the 4 November change is dated 4 November, whichever build first sees it.

The timestamp strategy trusts that column completely, and that is its weakness. If someone changes a K-factor and the date stays where it was, moves back or is empty, dbt records nothing and reports no error. The list then goes on using the old K-factor. [dbt's snapshot page](https://docs.getdbt.com/docs/build/snapshots) says as much: when the timestamps are unchanged, dbt takes no action. Compare the snapshot's open versions with the export, column by column, and such a row shows up as a difference.

The check strategy finds that change, because it compares the values. By default, it dates a change with the run's own time, so the date says when a build noticed, not when the source changed, and it differs from one run to the next. Give check an `updated_at` as well, and it takes the date from that column while still finding changes by value. That is the setting for a source whose date column is there but can't be trusted to move.

Deletes need the same care. A hard delete is the removal of a row from a table outright, with no mark left in the table to say that it was there. A copy that reads only new or changed rows misses it; finding it takes a full comparison or the database's own log of changes. When that happens in the source, the snapshot's `hard_deletes` option says what dbt does. The default, `ignore`, leaves the last version open, so a tank that vanished would stay on the list. With `invalidate`, dbt closes that version at the run's own time. The dealer's export needs neither, because a removed tank stays in it with `removed_on` set, and the removal keeps the dealer's date.

**Working rule:** Use the timestamp strategy where the source reliably moves a date whenever a row changes. Where the date exists but doesn't always move, use check with `updated_at` set. Where there is no date at all, use check alone, list every column whose change matters in `check_cols`, and read its dates as the day a build noticed.

## Join each day to the K-factor in force {#join-to-the-k-in-force}

With dated versions in hand, the list can use them. It works out each tank's burn one day at a time, as the day's degree days divided by a K-factor. Take a day of 31 degree days. At T203's old K-factor of 6.2 it burns 5.0 gallons, and at 4.7 it burns 6.6. A day in October needs the first, and today's table offers only the second.

Pairing each day with the right version is an as-of join. An **as-of join** matches each row of one table to the most recent row of another at or before its time, usually within a shared key, such as each sale of a product to that product's price when it was made. Unlike an equality join, it doesn't need the times to match. DuckDB has one built in, the [ASOF join](https://duckdb.org/docs/2.0/sql/query_syntax/from).

This chapter's `refill_list.sql` gets the same pairing without that keyword, in SQL that is plainer to read. Each version becomes the days it covers, from its `dbt_valid_from` up to, not including, its `dbt_valid_to`, and those days are joined to the station-days. The first day is cut at the tank's fill day and the last at the night.

Two limits come with that. A day before a tank's first version gets no row, so its burn is left out without a word; the [rebuild below](#rebuild-a-past-list) shows what that costs. And the list is each tank's first refill of the season, as it has been since [chapter 1](#build-the-refill-pipeline): after a refill the count must start again from the new fill day, and this book doesn't build that.

Which K-factor should a day use? "Today's K" is the value in the dealer's table on the night, the same for every day. "The K in force" is the value that held on that day. We use the K in force, because the dealer's changes are changes in the house. A new boiler or an added room changes how many degree days a gallon lasts, and the days before the change burned at the old rate. If the old value had been a mistake, today's K would be right for every day, and using the old one for the earlier days would make the list wrong. The dealer's log has one mistake, a typo for T076 that was fixed the same day, and [it never reached the snapshot](#between-builds).

To see what the rule changes, build the list for 29 November by each rule, from the same files and the same export.

[Example: k-factor-in-force](../examples/k-factor-in-force.py)

Two tanks leave the list. With today's K, {{out:k-factor-in-force:called with today's K, 29 November}} tanks are called, and with the K in force {{out:k-factor-in-force:called with the K in force, 29 November}}; {{out:k-factor-in-force:called only with today's K}} are the difference. The run asserts that both builds have the same degree days for every station-day, so the K-factor is the only cause.

Today's K had burned the oil from before 4 November too fast. By that rule T203 reaches 175 gallons on {{out:k-factor-in-force:T203, day it reaches 175 gallons, today's K}}, at {{out:k-factor-in-force:T203, gallons on that day, today's K}} gallons, and the list stops counting there. Counted on to the night, it would stand at {{out:k-factor-in-force:T203, gallons by the night, today's K}}, against {{out:k-factor-in-force:T203, gallons by the night, K in force}} with the K in force.

T232 follows the same course: due on {{out:k-factor-in-force:T232, day it reaches 175 gallons, today's K}} by today's K, and by the night {{out:k-factor-in-force:T232, gallons by the night, today's K}} gallons against {{out:k-factor-in-force:T232, gallons by the night, K in force}}.

{{fig:burn-by-k-in-force}} draws T203's burn day by day in both ways, with the 175-gallon line that calls a tank.

![With today's K-factor, T203's burn passes 175 gallons before the end of November, while with the K-factor in force it is still below the line on the last day with a reading](../examples/figures/burn-by-k-in-force.svg "T203's gallons burned since 1 October, by today's K-factor and by the K-factor in force")

The two lines part from 1 October, and today's K gives the upper one. From 4 November they climb by the same amount each day, since from then on both use the same K-factor, so the gap between them is all from the days before. Both lines stop on {{out:k-factor-in-force:T203, last day with degree days}}, the last day for which the readings that had arrived give T203's station its degree days. On that day the lower line is still under 175 gallons. That is as far as the night's list could see, and it doesn't show that the tank wasn't due by the 29th.

The rule also moves tanks that both lists call. With the K in force, the due day comes earlier for {{out:k-factor-in-force:called on both, due earlier with the K in force}} of them and later for {{out:k-factor-in-force:called on both, due later with the K in force}}. All of them had a K-factor change on 4 November. The earlier ones are the costly kind, because there today's K calls a tank late.

**Working rule:** Join each day to the value in force on that day wherever a change in the source records a change in the world. Use today's value for every day only when the earlier value was a mistake that the source has since corrected, and say so in the list's documentation.

## Rebuild the list as it stood {#rebuild-a-past-list}

The customer's question is about what was known on a night, so the list has to be built from that and nothing later. The files give NOAA's part: load each one that ends on or before the night. The [snapshot](#snapshot-the-dealers-tanks) gives the dealer's part, and it can't be rebuilt from the files, because they hold nothing about tanks. So the rebuild copies it from the warehouse that kept it.

Which versions to copy is where a rebuild goes wrong. Copy every version that began by the night, the closed ones included, and open again any that ended after it. The closed ones matter because the list counts from 1 October: T203's version that was open on 29 November starts on 4 November, and without the one before it, the days in October have no K-factor.

Build the past night in a fresh database, not in the warehouse you already have. `readings` is an incremental table, and an incremental table keeps the rows that it has already written ([chapter 5](#build-only-what-changed)). A build of 29 November in a warehouse that has taken in later files would still hold the readings from those files.

`nightly.rebuild_night` does all of this. It takes the night, a folder for the new database, the chapter whose project to use, and the warehouse that kept the history. The run below rebuilds 29 November, and then takes away or adds one thing at a time.

[Example: the-list-as-of-nov-29](../examples/the-list-as-of-nov-29.py)

The dealer can now answer the customer: no, not on what had arrived. The rebuilt list calls {{out:the-list-as-of-nov-29:called, 29 November, rebuilt from the history}} tanks. T203 is on it at {{out:the-list-as-of-nov-29:T203, gallons burned, 29 November}} gallons and T232 at {{out:the-list-as-of-nov-29:T232, gallons burned, 29 November}}, and neither is called.

That says what was known, not what was true. With the readings that came later, and the same K-factors in force, T203 was due on {{out:the-list-as-of-nov-29:T203, due day from the final readings, K in force}} and T232 on {{out:the-list-as-of-nov-29:T232, due day from the final readings, K in force}}, both before the night. The list missed them for want of readings, as [chapter 6](#see-which-refills-moved) found for other tanks.

Losing the history does more harm. With no kept versions, the snapshot is built from the export alone, and T203's only version starts on {{out:the-list-as-of-nov-29:T203, first version valid from, with no history}}. Its burn falls to {{out:the-list-as-of-nov-29:T203, gallons burned, with no history}} gallons, and the list calls {{out:the-list-as-of-nov-29:called, 29 November, with no history}} tanks. The build succeeds, and nothing in it says that tanks are missing from the calls. Copying only the versions that were open on the night gives the same short list, for the same reason.

### Leave the snapshot step out {#leave-the-snapshot-step-out}

A rebuilt night needs nothing from the dealer's export. Everything that the list reads about a tank is in the copied versions, so `rebuild_night` leaves the snapshot step out of the build. It matters because the export you have is today's, and the step would write today's tanks into the past night's history.

The run shows it on an earlier night, 15 November, with the export of 30 December loaded. With the step left out, the list has {{out:the-list-as-of-nov-29:tanks on the list, 15 November, snapshot step left out}} tanks. With the step left in, it has {{out:the-list-as-of-nov-29:tanks on the list, 15 November, snapshot step run on a later export}}: {{out:the-list-as-of-nov-29:tanks that the later export took off}} are gone. The dealer removed those three on 20 November, five days after the night, and on the 15th they were still its to fill.

### Know what the dates and the code leave out {#what-the-dates-and-code-leave-out}

The snapshot's dates say when a change took effect in the source, and nothing in it records when a build first saw the change. The two agree here, because the dealer dates each change on the day it's entered. If a change were entered on 10 November and dated the 4th, a rebuild of 5 November would use it, though nobody had known it that night. Where your source back-dates changes, also keep a copy of each night's export, which shows what each night had.

A past list depends on the code too. A rebuild runs the models that you have today, and today's model uses the K in force where the one before it didn't. To get the list as it was sent, check out the version of the project that built it.

**Working rule:** Rebuild a past night in a fresh database, from every file that ends on or before it and every snapshot version that began by it, with any that ended later opened again. Leave the snapshot step out. When the question is what was sent, not what was known, rebuild with that night's code as well.

## Know what a snapshot never sees {#what-a-snapshot-never-sees}

The [rebuild](#rebuild-a-past-list) is only as good as the versions it copies, and a dbt snapshot has three blind spots: the time between two builds, the time before its first run, and whatever was in a table that is lost.

### Between builds {#between-builds}

A dbt snapshot sees each tank at each build, and at no other time. If a row changes several times between two builds, the snapshot records only the state that the second one finds, whichever strategy it uses ([dbt's page](https://docs.getdbt.com/docs/build/snapshots)).

The dealer's log for T076 has such a case. On 20 November its K-factor was typed as 45.0, then corrected to 7.0 the same day. The nearest builds in our season are those of 12 and 25 November, so set the log beside what the snapshot holds.

[Example: changes-between-snapshots](../examples/changes-between-snapshots.py)

The log has {{out:changes-between-snapshots:T076, log entry 1, 2026-11-20, K-factor}} and then {{out:changes-between-snapshots:T076, log entry 2, 2026-11-20, K-factor}}. The snapshot goes straight from {{out:changes-between-snapshots:snapshot, T076, first version K-factor}} to {{out:changes-between-snapshots:snapshot, T076, second version K-factor}}, and the run asserts that 45.0 is in no version.

Here the gap did no harm, because the value it hid was a mistake. A true change that was reversed between two builds would vanish in the same way. If you need every change that the source ever made, keep the source's own log, where it has one.

### Before the first run {#before-the-first-run}

A dbt snapshot's first run records each row as it finds it, so any earlier version is already lost. Our season's first build ran on 2 October, before the dealer had changed anything, and nothing is missing. Had it run in December, T203's history would start on 4 November, and the days before that would have no K-factor.

You can't find this by comparing each first version's start with the source's change date. The timestamp strategy copies one from the other, so they always agree. Compare the start with something the snapshot didn't set: the day the tank was filled. A first version that starts later than that leaves part of the burn with no K-factor. Written as a data test, that check runs with every build. The [end of this section](#full-refresh-and-loss) runs it on a history that has lost its start.

### Full refresh and loss {#full-refresh-and-loss}

Every other table in this pipeline can be built again from the change files and the dealer's export. The snapshot can't. The export holds only today's row for each tank, so a rebuild from it could only lose versions. That is why a full refresh leaves a dbt snapshot alone: dbt documents that [snapshots ignore the flag](https://docs.getdbt.com/docs/build/snapshots). The run asserts that every version is still there after one.

Dropping the table, or losing the database file that holds it, is another matter. The run drops it and builds again. Of {{out:changes-between-snapshots:versions held, before the table was dropped}} versions, {{out:changes-between-snapshots:versions held, after the table was dropped and built again}} come back, one for each tank in the export, the three removed ones included. Every closed version is gone, and the list for 29 November is the short one again, with {{out:changes-between-snapshots:called, 29 November, after the table was dropped and built again}} tanks called.

The build reports success, and the fill-day check is what fails. Before the drop, {{out:changes-between-snapshots:first versions that start after the fill day, before}} tanks have a first version that starts after the day they were filled. Afterwards {{out:changes-between-snapshots:first versions that start after the fill day, after}} do, and those are the tanks whose history was lost.

Only a record kept elsewhere can repair this: a backup of the database, the dealer's own dated log, or a copy of each night's export, replayed in order. The last is a common alternative to a dbt snapshot. It takes more storage, a full copy of the table each night, and in return the snapshot can be built again. For a table of a few hundred rows, we recommend keeping both.

**Working rule:** Until you keep a second record, treat the snapshot's table as the only copy of its history. Back it up before any change that drops or recreates the database, and run the fill-day check after one. If the check fails, restore the table; don't rebuild it from the newest export.

## What goes wrong with history {#what-goes-wrong-with-history}

Lost history is usually noticed when someone asks about an old night, which is too late to save it. Run the checks in the last column before anyone asks.

| What happens | What the build does | What finds it |
| --- | --- | --- |
| A change made and reversed between builds | records neither | the source's own log of changes |
| A value changes and its date doesn't | records nothing, under the timestamp strategy | open versions against the export, by column |
| The snapshot's first run comes after a change | starts at what it found; earlier version missing | first version's start against the fill day |
| The check strategy has no source date | dates each change with the run's time | version's start against the source's log |
| Table dropped, or database file lost | starts again with one version for each tank | fill-day check; version count vs last build |
| A past night rebuilt with later nights loaded | keeps the readings from later files | rebuild in a fresh database, by digest |
| Past night rebuilt with snapshot step on | writes a later export's tanks over the night's | the same rebuild with the step left out |

## Decisions about history {#decisions-about-history}

- The dealer's tanks are a dbt snapshot with the timestamp strategy on `updated_on`, and it runs in every build from the season's first.
- A day's burn uses the K-factor in force that day, because a K-factor changes when the house does.
- A past night is rebuilt in a fresh database, from the files that end on or before it and every version that began by it, with the snapshot step left out.
- The snapshot's table is backed up, because no rebuild can bring back what it held.

A dbt snapshot keeps what the source said when a build looked. It has nothing from before its first look, and so our history starts on the day the pipeline did.
