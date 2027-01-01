---
chapter_id: load-each-file-once
---

# Load each file exactly once

By the end of this chapter you'll be able to write a load that you can run again, that never leaves half a file in the table, and that says when a file is missing between two others. You'll build it a step at a time, and each step answers a failure that the step before showed.

Run chapter 1's pipeline twice on one night, as its [second run](#run-the-same-night-again) did, and nearly every tank is called, with no error. The table has doubled, and the dealer's refill list is built from it. This chapter sets out what a load has to do so that the table holds each change file once, and how to tell that a file is missing. [Chapter 1's exercise](#turn-readings-into-a-list) removes the file ending 25 November, and nothing reports that either. The season's folder holds 65 change files, and some of them cover several days, so a load has to get all of them right: each file in the table once, the chain of files without a gap, and no file half loaded.

## Replace a file's rows instead of appending them {#replace-instead-of-append}

Each file holds the changes between the two dates in its name. A load that appends a file's rows has no record of which files it has added, so running it again adds them again. A load that replaces a file's rows first removes the rows that the file's end date already holds, and then writes the file's rows. Does a second run change the table? Here the load runs up to 29 November twice by appending and twice by replacing, and the insert rows print after each run:

[Example: load-twice](../examples/load-twice.py)

Appending gives {{out:load-twice:append, run 1, insert rows in raw.reading_changes}} insert rows after its first run and {{out:load-twice:append, run 2, insert rows in raw.reading_changes}} after its second. Replacing gives {{out:load-twice:replace, run 1, insert rows in raw.reading_changes}} after its first run and {{out:load-twice:replace, run 2, insert rows in raw.reading_changes}} after its second. Replacing gives the same table both times, which the example checks row by row. An **idempotent** load is a data load that leaves a table the same whether it runs once or many times on the same input. It can be repeated, by accident or on purpose, without adding or losing rows. Replacing makes this load idempotent, and appending does not.

RFC 9110 uses the word for HTTP requests, where repeating an identical request has the effect of sending it once ([RFC 9110, section 9.2.2](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.2.2)). Airflow's [best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html) say that tasks should produce the same outcome on every re-run, and warn against a plain `INSERT`. The idempotent load doesn't promise that nothing changes: a log that records when each run happened still gains a line.

The insert rows are the ones [chapter 1 counted](#turn-readings-into-a-list). A file also holds updates and deletes, so the table holds {{out:load-twice:replace, run 1, all rows in raw.reading_changes}} change rows in all. A reading can appear in several files, and replacing keeps every copy. Both copies stay in the table, because each file records the change it made on its own dates.

**Working rule:** Load a file by replacing the rows that its key already holds, not by appending. When you test the load, compare the table's contents after each run, because two different tables can have the same count.

## Put each file in one transaction {#one-transaction-per-file}

A replacement is two statements: delete the rows the file's end date holds, then insert the file's rows. If the load fails between them, the old rows are gone and the new ones never came. A load that inserts in several statements can also stop with some of its rows in. A **transaction** is a group of database statements that take effect all together or not at all. If the work stops partway, the changes already made are undone, so a failure never leaves a table half changed. DuckDB's documentation says it supports ACID transactions, and that a rollback discards the changes the transaction made ([DuckDB, transactions](https://duckdb.org/docs/2.0/sql/statements/transactions.html)). `files.load_change_file` runs a file's delete, its insert and its manifest row inside one transaction. The next example doesn't call it, so that the failure can happen partway through.

A bad value goes into row 60 of a copy of one file. It then inserts the rows one statement at a time, first without a transaction and then inside one, to show what a failure partway through leaves behind:

[Example: fail-mid-load](../examples/fail-mid-load.py)

Without a transaction the load stops at row 60 with a `ConversionException`, and {{out:fail-mid-load:no transaction, rows of the file left in the table}} rows of the file stay in the table. That is half a file, and nothing in the table marks it. Inside a transaction the rollback leaves {{out:fail-mid-load:transaction, rows of the file left in the table}} rows, and the good copy of the file loads whole, with {{out:fail-mid-load:good file, rows loaded}} rows.

The example's error is raised in a live process, which rolls back its own work, so it doesn't show a killed job. A process that is killed runs no rollback, and needs none: DuckDB writes a transaction to its file at the commit, so what wasn't committed isn't there when the file is next opened. The [DuckDB transactions page](https://duckdb.org/docs/2.0/sql/statements/transactions.html) says that a commit writes to persistent storage. [Chapter 10 kills a real build](#kill-a-build-and-rerun) and reruns it.

We keep one transaction per file, not one for the whole season. That choice has a price. A run that stops leaves the season partly loaded, up to a file boundary. The manifest says how far it got, and the next run carries on from there. One transaction for all 65 files would undo 64 good files for one bad one.

## Keep a manifest of loaded files {#keep-a-load-manifest}

A replacement stops a rerun from doubling, but it still reloads all 65 files on every run. It can't tell a file that has changed from one that hasn't, and a file's name doesn't change when its contents do. A **load manifest** is a data pipeline's record of the files it has loaded, each with a fingerprint of its contents, such as a hash. It lets a later run skip what is already loaded and notice a file that has changed. Ours is a table with one row for each file: the file's name, the SHA-256 hash of its bytes, and the number of rows it held. The load writes the manifest row in the same transaction as the file's rows. On the next run, it compares each file's hash with the manifest, skips the file when they match, and loads the file when they don't.

Each file also has a place in the order the load applies them. **Load order** is the order in which the changes from several files take effect in a table, which need not be the order in which the files arrive. When two files change the same record, the value from the later one in load order stands. Ours is set by the files' end dates, not by when they reach us. Take the file ending 25 November, which arrives after the file ending 27 November. Numbered as it arrives, it would take a later number and apply last, so a reading that both files change would end with the older value. Ordered by its end date, it applies before the 27th, in its place. Our raw table keeps every file's rows under its end date, so the table comes out the same in whatever order the files are loaded. The order matters when [chapter 3](#state-each-grain) picks each reading's last change.

What should a second night do when one of the files has changed? Load the season through the manifest, then again, then once more after one file has been edited in scratch:

[Example: skip-what-is-loaded](../examples/skip-what-is-loaded.py)

The first pass loads all of the season's files. A second run adds nothing: it loads {{out:skip-what-is-loaded:second pass, files loaded}} files and skips {{out:skip-what-is-loaded:second pass, files skipped}}. The test that skips a file is `files.is_loaded`, which compares the manifest's hash with the file's. Every later chapter's load uses the same test.

The third pass edits the file ending 3 October: one value changes, and the name stays the same. A check on the name or the row count would have skipped this file, because neither changed. Only the hash shows the edit. The changed file loads again, and its manifest row holds {{out:skip-what-is-loaded:changed file, rows in the manifest}} rows, the same count as before the edit. Each run reads every file to hash it. For files of this size that is cheap. For large files, compare size and modification date first, and accept that a file can change without either showing it.

The end date is the file's key in the manifest, in the table and in the list of nights. The check confirms that the season's {{out:skip-what-is-loaded:files in the season}} files have {{out:skip-what-is-loaded:distinct end dates}} distinct end dates. Check your own files the same way before you key on their end dates. Two files that share an end date would delete each other's rows: the second deletes the first one's rows and its manifest row, and every run then loads both again. If yours can share one, key on both dates or on the file's name, and decide which of the two applies last.

## Check the chain of dates {#check-the-dates-join-up}

Chapter 1 promised that a missing file would show. A load can't show it, because a load works on the files it has, and a file that never arrived gives it nothing to fail on. The check has to read the dates of the files, and three things look alike there:

- A **day with no file** is a day that no file ends on. The next file starts where the last one ended, so the day lies inside that file. The season has {{out:check-the-chain:days with no file}} such days, and none of them is missing.
- An **empty file** has dates and no rows: in this extract, its two dates hold no changes, and the chain is whole through it. The season has {{out:check-the-chain:empty files}} empty files, the ones ending 2 October and 7 October.
- A **missing file** is a break in the chain. A file starts after the end of the file before it, and the changes between those two dates aren't in any file we have.

A fourth case is an overlap, where two files cover some of the same changes. The season has one such pair, the files ending 14 and 19 December, and chapter 6 says what that does to a table.

Here the check reads every file's dates and reports each of the three cases:

[Example: check-the-chain](../examples/check-the-chain.py)

The season has {{out:check-the-chain:breaks in the chain}} breaks. Of its files, {{out:check-the-chain:files spanning more than one day}} span more than one day, and the check names the overlap. Then it leaves out a file, as chapter 1's exercise did, and reads the break that results. Left out, the file ending 25 November leaves a break from 17 to 25 November: the changes from those dates aren't in any file we have. Leave out a file of one day, the one ending 11 November, and the break is from 10 to 11 November.

A check that counted the days that no file's dates cover would catch the eight-day gap and miss the one-day gap. Without the file ending 25 November, {{out:check-the-chain:days no file touches, without the file ending 2026-11-25}} days go uncovered; without the file ending 11 November, {{out:check-the-chain:days no file touches, without the file ending 2026-11-11}} do, because the files on either side of the one-day file still cover its dates. So the check compares the start of each file with the greatest end date reached so far.

The check can't see every loss. Leave out each file in turn, and {{out:check-the-chain:files whose loss leaves a break}} of the files leave a break. A file at either end of the chain leaves none, because nothing comes before the first or after the last. Neither does the file ending 14 December, whose dates the overlapping file covers. So if tonight's file never comes, the chain looks whole until the next one arrives. The check reads the names of the files in the folder, so it reports what arrived. A file that arrived and failed to load shows no break. To learn what loaded, run the same check on `raw.load_manifest`, which holds both dates. [Chapter 10 checks how late the source is](#notice-when-no-file-comes).

**Working rule:** Run the chain check before anything is built on the table, and read every break it names. Treat a break as a reason to stop the load, and let an empty file or a day with no file pass, because neither is a missing file.

## Hand the load to dlt {#hand-the-load-to-dlt}

dlt is a Python library that loads rows into a database and creates and alters the table to fit them. It takes over part of this chapter's work. It writes each [merge](#choose-merge-or-delete-insert) in one transaction and can check the columns. As we use it here, it doesn't record which files it has loaded or check the chain of dates, so the two steps in [keeping a manifest](#keep-a-load-manifest) and [checking the dates](#check-the-dates-join-up) stay ours.

A dlt resource is a source of rows, and a pipeline writes them to a table. With the `merge` write disposition and a primary key, dlt replaces a row whose key is already in the table and adds a row whose key is new. Its default merge keeps one row for each key, and which duplicate survives is arbitrary unless you set an order ([dlt, merge loading](https://dlthub.com/docs/general-usage/merge-loading)). The examples merge on station, day and element, so the table's counts are keys, not change rows.

A **schema contract**, in dlt, is a rule for what a data load does when the incoming data doesn't match the table it goes into, as with a new column or a changed type. The load can accept the change, stop, or drop what doesn't fit. You can set the rule for tables, columns and types, and we set it for columns only. Its `evolve` contract accepts a new column, and its `freeze` contract stops the load ([dlt, schema contracts](https://dlthub.com/docs/general-usage/schema-contracts)). `evolve` is dlt's default, so a pipeline that sets nothing accepts every new column. A table's first load has nothing to compare with, so even `freeze` accepts all of its columns. The resource and its pipeline are in `examples/lib/dltload.py`, which both dlt examples import.

Is a rerun as safe here as it was for our own load? The first file of the season has no rows, so dlt writes no table for it, and the count has to allow for a table that isn't there. The first three files that have rows load in turn, then the first of them again:

[Example: load-with-dlt](../examples/load-with-dlt.py)

The table grows by keys, not by the rows of each file. After the file ending 3 October it holds {{out:load-with-dlt:after file ending 2026-10-03, rows in table}} rows. The file ending 4 October holds {{out:load-with-dlt:change rows in file ending 2026-10-04}} change rows, and the table reaches only {{out:load-with-dlt:after file ending 2026-10-04, rows in table}} rows, because merge replaces each row whose key is already there and adds only the new keys. The rerun of the file ending 3 October leaves the table at {{out:load-with-dlt:rerun of file ending 2026-10-03, rows in table}} rows.

The count is the same after the rerun, and the table is wrong. {{out:load-with-dlt:rerun, readings put back to an older value}} readings go back to older values, and nothing in the count shows it. Take station USC00173295's high for 1 October. After NOAA's update it held {{out:load-with-dlt:its value before the rerun, tenths of a degree}} tenths of a degree, and the rerun puts back the first value, {{out:load-with-dlt:its value after the rerun, tenths of a degree}}, so the day looks colder than it was. The cause is that a merge keeps whatever was loaded last, and doesn't use the files' end dates. Our own load keeps each file's rows under its end date, so rerunning an old file changes nothing. Loading the two later files again repairs the table, and the example checks the contents row by row.

A new column is the case the contract exists for, and no file of the season has one. A scratch copy of the file ending 4 October gains a `unit` column, as a source might add one. It loads the file ending 3 October, then the copy, under `evolve`, and then under `freeze`:

[Example: refuse-a-new-column](../examples/refuse-a-new-column.py)

Under `evolve` the column is added, and the table holds {{out:refuse-a-new-column:evolve, rows}} rows. Under `freeze` the load stops at `normalize`, the step where dlt fits the rows to the table. The table keeps its {{out:refuse-a-new-column:freeze, rows}} rows without the column. The stopped package stays pending. Each later run tries it again before anything else and fails the same way, so the next night's file doesn't load either, even if you switch the contract to `evolve`. Once someone has read the change, `pipe.abort_packages()` clears the package, and the file can be loaded again under the contract they chose. That step runs in the example, and the table then holds {{out:refuse-a-new-column:freeze, then accepted, rows}} rows with the column. `drop_pending_packages` is the older name for the same step, and the pinned dlt deprecates it, so use `abort_packages`. Our own load would drop the new column without an error, because `files.load_change_file` names the columns it reads.

Which contract a pipeline uses is a decision. We recommend `freeze` for a table that others build on, because a new column can mean that an old one has changed its meaning: a file that starts to state its `unit` may be about to change it. Its cost is a late load until someone looks. Choose `evolve` for a landing table that nothing reads directly.

We recommend dlt where the source has many tables or a schema that moves, and where the newest row is all you need. The rest of the book keeps its own load, because the raw table must hold every file's change rows under their end dates, and a merge keeps one row for each key. Add one caution: a `delete` row is merged in like any other, with `kind` as a column, so this resource would keep readings that NOAA withdrew. None of the three files loaded here has one.

**Working rule:** After you rerun an old file through a merge, load every later file again, in load order, and compare the table's contents, not its count.

## Decisions about the load {#decisions-about-the-load}

- Each file's rows replace the rows that its end date holds, because appending doubles the table on every run.
- Each file has its own transaction, so a load that stops leaves each file whole or absent, and the manifest says how far it got.
- The manifest keeps a hash, because a file's contents can change while its name and its row count don't.
- The end date orders the files, and no two files may share one.
- A break in the chain stops the load. A day with no file and an empty file don't.
- A table that others build on has a frozen schema contract, so a new column waits for a person.

Two of the failures in this chapter pass without a sign: a file that never arrives, and one that the source edits after it was loaded. The chain check finds the first when it falls between two others, and the manifest's hashes find the second on the next run. A run that finishes shows only that it finished.

Each file is now in the table once, but a reading may not be. One that NOAA inserted, withdrew and inserted again has a row for each of those changes, and [chapter 3](#state-each-grain) shows which row to count.
