---
chapter_id: change-it-safely
---

# Change the pipeline without breaking it

By the end of this chapter you can change a model, a column, or a version of dbt or DuckDB, and say what the change moves before anyone relies on it.

So far, every change to the dealer's list has come from outside: from NOAA, from the dealer's tanks, or from a machine that stopped. The next one comes from us, and it looks small. Since [chapter 3](#convert-units-in-one-place), a reading that NOAA marked as doubtful has counted as missing, so its day adds no burn. A colleague asks why. NOAA's flag says that a value failed one of its checks, not that the value is wrong ([NOAA's readme for the daily record](https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt)). Why not keep those readings, and have fewer days with nothing on them?

The colleague may be right. But the change is one line of SQL, and nothing in that line shows which tanks would be called on another day. The dealer shouldn't have to find out from a dry tank. So we find out what the edit moves first, and leave the decision to someone who can weigh it.

## List what an edit reaches {#list-what-an-edit-reaches}

The proposal edits `station_days`, in the step that sets a flagged value to NULL:

```sql
-- as the pipeline ships
case when qflag is null then value_tenths_c end as value_tenths_c
-- with the edit
value_tenths_c
```

We call it the keep-flagged edit. It is one line in one model, but the refill list is built from that model. Before we build anything, the project itself can show how far an edit reaches. **State comparison**, in dbt, is a way to find what an edit changed in a project, by checking each definition, such as a model or a test, against a saved record of an earlier version. It reads definitions, not data, so it can't show which values move. The comparison is a selector, `state:modified`, and the form with a plus sign, `state:modified+`, adds everything downstream.

The saved record is dbt's manifest file, which describes every node of the project: its models, its tests and the rest. You don't need an old build to have one. Check out the version before the edit and run `dbt parse` there, which writes the file and builds nothing. Then copy it out of dbt's target folder, because the next dbt command overwrites it.

The script makes that file from the project as it ships, and compares five edits with it: the keep-flagged edit, and four smaller ones that show what the comparison notices.

[Example: what-a-change-touches](../examples/what-a-change-touches.py)

That one line of SQL reaches {{out:what-a-change-touches:selected by the keep-flagged edit}} nodes. Two are the models `station_days` and `refill_list`, so the edit can change which tanks are called. The other nine are the tests on those two models. `readings` isn't among them, because it comes before `station_days`, and an edit moves nothing upstream of itself.

The four small edits show how far to trust such a list. A comment in the model selects the same {{out:what-a-change-touches:selected by a comment in the model}} nodes and changes no value, because dbt compares the file's text. That costs a reviewer a few minutes. The dangerous edit is the one that selects nothing. `refill_list` reads a variable, `list_day`, for the last day that it counts. Setting it in `dbt_project.yml` would stop the list at 29 November, and it selects {{out:what-a-change-touches:selected by another value for list_day}} nodes. dbt can't trace a variable's new value to the models that read it, as its [page on the limits of state comparison](https://docs.getdbt.com/reference/node-selection/state-comparison-caveats) says. A deleted test selects nothing either: we deleted one to see.

The same page says that a change to `tags` or `meta` doesn't count as a modification. At dbt-oss {{version:dbt-oss}} that held for a tag set in the YAML, which selected {{out:what-a-change-touches:selected by a tag in the YAML}} nodes, but not for a `meta` entry, which selected {{out:what-a-change-touches:selected by a meta entry in the YAML}}. A macro spreads the furthest. When one changes, dbt selects every model that uses it, even through another macro.

**Working rule:** Run the selection for every edit to the project, and put the names in the review. When a model that feeds a list is among them, build it and compare, as the next section does. When nothing is selected, read the diff for a variable or a deleted test before you believe it.

## Compare two builds before you ship {#compare-two-builds}

The selection reached `refill_list`, so some calls may move. To see which, build the list with the edit and without it, and compare the two. The hard part is making sure that the edit is the only difference between them.

Two lists can differ with no edit at all. [Chapter 6](#see-which-refills-moved) compared two for the night of 29 November, built from the same models and the same K-factors. The list built that night called {{out:refills-that-moved:called as built, 29 November}} tanks, and the one from the final readings called {{out:refills-that-moved:called from the final readings, 29 November}}. Only their files differed. If one of them had also held an edit, nobody could have said which of the added tanks the edit was responsible for.

So both builds must have the same files, the same night and the same history of K-factors. The history is the one that people forget, because a new, empty database looks like the cleanest place to try an edit. Its dbt snapshot starts on the day you build it. For a tank whose K-factor changed during the season, the list then starts counting on the day of the change, and the burn before it is lost.

A copy of the warehouse file has all three. The script builds the season's sixteen nights as the pipeline ships, up to 30 December, copies the warehouse, and builds 30 December again on the copy with the edit. It also builds that night in a fresh database, with no edit, to show what the missing history does.

[Example: compare-before-you-ship](../examples/compare-before-you-ship.py)

The edit moves {{out:compare-before-you-ship:tanks whose due day moves}} due days on a list of {{out:compare-before-you-ship:tanks on the shipped list}} tanks. It gives degree days to {{out:compare-before-you-ship:station-days that gain degree days}} station-days that had none, every one of them a day with a flagged reading, and it changes no other. Four of the tanks were already called and are now due earlier. T211 moves the furthest, {{out:compare-before-you-ship:T211, due day}}, and its station gains more days than those of the other four.

The fifth tank is the one to talk about. As the pipeline ships, T216 has burned {{out:compare-before-you-ship:T216, gallons burned, shipped}} gallons by 30 December, a little short of the 175 that calls a tank. With the flagged readings counted, its burn reaches 175, its due day goes {{out:compare-before-you-ship:T216, due day}}, and the list calls it. That one tank takes the count from {{out:compare-before-you-ship:tanks called, shipped}} to {{out:compare-before-you-ship:tanks called, edited}}.

A count of calls would have hidden the other four, and a comparison of due days alone would hide something too. Some figure changes for {{out:compare-before-you-ship:tanks with any figure changed}} tanks, and not all of them have a new due day. The script therefore compares every figure on the list. It names each column of the list one by one, so a column that you add to the list later has to be added to the comparison too. It also looks for tanks and days that only one build has, because an edit that dropped a tank would move no due day at all.

The fresh database calls {{out:compare-before-you-ship:tanks called, fresh database, no edit}} tanks, and nobody edited anything. Its snapshot has {{out:compare-before-you-ship:snapshot versions, fresh database}} versions, one for each tank the dealer ever had, the three removed ones included. The season's has {{out:compare-before-you-ship:snapshot versions, shipped}}, because each K-factor that changed and each tank that was removed added another. Compare the edited list with this one, and the edit seems to add more calls than it does.

Is the edit right? The comparison doesn't answer that. It shows what would move, and the choice belongs to whoever sends the trucks. We'd take them the five tanks by name, and suggest that someone reads the gauge on T216. They lose nothing by saying no, because the pipeline has kept every flagged reading as NOAA sent it since [chapter 1](#rows-in-a-change-file), and only `station_days` leaves them out. If they say yes next winter, no file has to be loaded again.

The comparison also covers one night. An edit that moves nothing on 30 December could still move a tank on another.

### Refresh an edited incremental model {#refresh-an-edited-incremental-model}

This comparison was a simple one, because dbt rebuilds `station_days` in full every night, so the edit reached every row. An edit to `readings` wouldn't. An incremental model [rewrites only the keys that unbuilt files touch](#rebuild-the-touched-keys), and the copied warehouse has already built every file it holds. There is nothing left for the edit to rewrite.

We tried it, with an edit to `readings` that lowered every value by 5 °C. The comparison found no change of any kind, and a reviewer would have approved it. After a full refresh of the same copy, almost every station-day had changed.

So when the edit is to an incremental model, or to a model that feeds one, build the edited copy with `--full-refresh`. If the warehouse holds a backfill, give the refresh the backfill's range, which [chapter 8](#resume-from-finished-batches) reads from its record, or the older months disappear and look like the edit's work. The shipped side can stay as it is while its table equals a full rebuild. If a loaded file has been [edited since](#repair-after-an-edit), it doesn't, so refresh both.

**Working rule:** Before you merge an edit that reaches a list, build the newest night on a copy of the warehouse, compare every row of the list with the shipped build's, and put what moved in the pull request. Refresh the copy in full if the edit touches an incremental model or anything upstream of one. Don't compare with a fresh database, or with a build that has read other files.

## Add a column to an incremental model {#add-a-column-to-an-incremental-model}

The rows that an incremental build leaves alone are also what makes a new column harder than it looks. A **schema change** is a change to a table's structure and not to its rows: a column added, removed, renamed or given another type. It matters to everything that reads or writes the table, because each was written for the old structure.

Ours adds one column to `readings`. When a value looks odd, the first question is which file it came from, so `last_file_end` holds the end date of the newest change file that has a row for the reading:

```sql
select station, day, element, max(file_end) as last_file_end
from stg
group by station, day, element
```

dbt has a setting for what happens to the table, `on_schema_change`, and [its guide to incremental models](https://docs.getdbt.com/docs/build/incremental-models) lists four values. The default, `ignore`, leaves a new column out of the table, and the run fails when the model drops an old one. `fail` stops the run on any difference. `append_new_columns` adds the new column and removes none, and `sync_all_columns` adds and removes. We use `append_new_columns`, because a column dropped from the model by mistake then stays in the table. None of the four fills the new column for the rows that are already there.

To see what that leaves, we build the season up to 29 December without the column, switch it on, and build 30 December as any other night. A full refresh follows.

[Example: add-a-column](../examples/add-a-column.py)

The build succeeds, and the column is empty in {{out:add-a-column:rows left empty by the incremental build}} of {{out:add-a-column:readings}} rows. Only the {{out:add-a-column:rows filled by the incremental build}} readings in the file ending 30 December have a date. No error says so. Someone who asks which readings came in during December gets one night's worth, and no sign that the rest are missing.

The full refresh leaves {{out:add-a-column:rows left empty by a full refresh}} rows empty and changes no other column. That count is worth checking, but it shows only that the column is full, not that it's right. Suppose that we had written the newest file loaded at each build, instead of each reading's own. The refresh would have put 30 December on every row, and the count of empty rows would still have been zero. So look at the values as well. Here they are {{out:add-a-column:different dates after a full refresh}} different dates, and the rows dated 30 December are the same ones that the incremental build had filled.

This warehouse has no backfill. With one, the refresh needs the backfill's range, and the readings that only NOAA's full file supplied stay empty, because no change file has a row for them. Leave those out of the count.

**Working rule:** Ship a new column in an incremental model together with a full refresh of that model. Then check that no row is empty that should have a value, and that the values differ where they should. If a full refresh costs too much, fill the old rows with an update of your own, and make the same two checks.

## Move from dbt v1 to v2 {#move-from-dbt-v1-to-v2}

Some changes come with the tools. This book runs dbt v2, and many projects are still on v1. We didn't run v1, so everything in this section about the move comes from [dbt's upgrade guide](https://docs.getdbt.com/docs/dbt-versions/core-upgrade/upgrading-to-v2), and none of it is a result of ours.

You can move gradually. The guide says that v1 remains fully supported, and that v1 can read the manifest file that v2 writes. So the two can run side by side, and `state:modified` works between them. On v1.12 you can also try v2's parser before you move, with `--use-v2-parser`.

Most of the work is in what v2 no longer lets pass. Every deprecation warning has to be resolved first. v1 ignored a misspelled config, an unexpected YAML key or an invalid flag without a word, and v2 raises an error for each. The old flags `--models`, `--model` and `-m` are errors too, and `--select` takes their place. A macro, a generic test or a variable that doesn't exist now fails at the parse. In v1 the parse passed and the compile failed, so v2 reports the same mistake earlier. The guide names a helper, dbt-autofix, that makes many of the repairs.

Two changes are easier to miss, because nothing stops. v2 checks each model's SQL before it runs, and by default it reports what it finds as warnings, so someone has to read them. And `dbt freshness` checks models as well as sources, where `dbt source freshness` still checks sources only.

**Working rule:** Clear the deprecation warnings on v1, then parse with v2 on a branch. Before v2 takes over the nightly run, build one night with each version on copies of the same warehouse, and compare the lists as you would for an edit of your own.

## Match dbt's driver to your DuckDB file {#match-the-driver-to-the-file}

DuckDB can change under the pipeline too, and here there are two copies of it to keep in step. Our Python code loads the files through one. dbt builds the models through another, a driver that it downloads for itself unless it's told otherwise. Both open the same warehouse file.

Whether they can depends on the file. A **storage version** is the label of a database file's on-disk format, which is separate from the version of the program that wrote it. It sets the oldest release of the database engine that can open the file. DuckDB's [page on storage](https://duckdb.org/docs/2.0/internals/storage) says that from 2.0 a new file gets the 2.0.0 format by default, and that earlier releases can't read it. A file made by an earlier release [keeps its storage version](https://duckdb.org/docs/2.0/operations_manual/migration) when 2.0 writes to it.

We met this when we set the project up. Left to itself, dbt downloaded a driver from a DuckDB release older than 2.0, and that driver couldn't open the warehouse that our Python code had made. So the pipeline now writes a small file, the driver manifest, that points dbt to the DuckDB library already installed for Python. To check that it works, ask each side which DuckDB it is:

[Example: which-duckdb-runs-dbt](../examples/which-duckdb-runs-dbt.py)

Both sides run {{out:which-duckdb-runs-dbt:DuckDB inside dbt}}, which the script asserts. The warehouse file's storage version is `{{out:which-duckdb-runs-dbt:storage version of the warehouse file}}`, where the plus sign means that release or any later one.

Ask for the versions, and don't wait for an error. An older driver fails only when the file's format is newer than it can read. We had DuckDB {{version:duckdb}} write a file for older releases, and a release older than 2.0 opened it without complaint. A pipeline in that position runs half its work on one engine and half on another, and nothing in its log says so.

Sometimes an older reader is the point, as when another team opens your file with a release that you don't control. Create the file for it with the `STORAGE_VERSION` option of `ATTACH`. The option applies when a file is created, so an existing file has to be copied into a new one.

**Working rule:** Point dbt at the DuckDB library that your own code uses, and assert that the two versions are equal in the nightly run. Before you share a file, find out the oldest release that will open it, and create the file with that storage version.

## What goes wrong with changes {#what-goes-wrong-with-changes}

In most of these cases the build finishes, so the last column is a check that someone has to run.

| The change | What happens | What finds it |
| --- | --- | --- |
| A variable gets another value | `state:modified` selects nothing | reading the diff |
| A shared macro is edited | every model that uses it is selected, and all that follows | the selection, and a comparison of builds |
| An incremental model is edited | the comparison shows no change | a full refresh of the edited copy |
| Two builds have different files or history | the difference looks like the edit's work | equal digests of the readings and the snapshot |
| A column is added to an incremental model | old rows stay empty | a count of empty rows, and of different values |
| dbt's driver is older than the file's format | the build fails to open the file | the error, or the version check before it |
| dbt's driver is older, and can read the file | two engines share the work | the version check |

## Decisions about changes {#decisions-about-changes}

- An edit's selection goes into its review, and an empty selection is a reason to read the diff.
- An edit that reaches a list is compared on a copy of the warehouse, so the files, the night and the history are the same.
- A person who answers for the list decides, with the tanks that move in front of them.
- An incremental model that gains a column, or changes its logic, is refreshed in full.
- A new version of a tool is a change like any other, and it's compared like one.

## Keep what outlasts the tools {#keep-what-outlasts-the-tools}

The first list in this book had faults that it gave no sign of. Four rows of [chapter 1's table](#name-each-fault) say "Can't yet tell", because a list that was wrong for one of those reasons looked like any other. Each of the four now shows somewhere, though none of them shows completely.

A day with no reading is counted beside its tank. The tanks to worry about are the ones that the list leaves out, and [someone can read those gauges first](#count-days-without-a-reading). A K-factor that changed [keeps its old value for the old days](#join-to-the-k-in-force), as long as the dealer dates the change. A change file that would remove too large a share of the readings [can be held before it loads](#limit-the-share-deleted), once the schedule reads the same list of held files, and a source that goes quiet [shows in the age of its newest file](#notice-when-no-file-comes). A wrong value in an ordinary file still gets past both. And an edit shows which tanks it moves, when the two builds differ in nothing else.

The tools under all this will change. Suppose that you inherit another pipeline next year, on a database and a scheduler that this book never mentions. You can still ask it four questions. What happens if tonight's load [runs twice](#one-transaction-per-file)? What does [one row of this table](#state-each-grain) stand for? When a key is rebuilt, does the build read [all of its rows](#rebuild-the-touched-keys), or only the newest? And when did anyone last compare the table with [the source's own copy](#reconcile-with-the-source)? If nobody can answer one of them, start there.

One thing no pipeline changes. On the night of 29 November the dealer's list was short. Built from the readings that had arrived, it called {{out:refills-that-moved:called as built, 29 November}} tanks. The same night from the final readings, with the same K-factors, calls {{out:refills-that-moved:called from the final readings, 29 November}}. Nothing had failed. The missing readings hadn't been sent, so no code could have said that night which tanks they would add, or how many. What the list could say was how many days it had no reading for. That is enough for someone in the office to pick up the phone, and ask a customer what the gauge says.
