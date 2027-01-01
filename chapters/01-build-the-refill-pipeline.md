---
chapter_id: build-the-refill-pipeline
---

# Build a pipeline that says which tanks to fill

By the end of this chapter you'll have built a working pipeline from NOAA's daily change files to a refill list, and you'll be able to say what is wrong with it. You'll load the files into DuckDB, turn their readings into the list with dbt, and then check the list against NOAA's own full file for the same night, reading by reading and then tank by tank.

Tonight a heating-fuel dealer has to decide which tanks its trucks fill tomorrow, and all it has is a folder of weather files. The dealer is Ledgeback Fuel & Heat Co., which this book calls the dealer. It keeps its customers' 275-gallon tanks filled without being asked. Each tank has a K-factor of its own, a number that turns cold weather into gallons burned. The dealer works out how much each tank has burned since it was filled, from the weather at the station nearest it, and calls a tank when its burn reaches 175 gallons. A truck fills the called tanks the next day. A tank called late can run dry in winter, and a tank called early wastes a truck's trip. The dealer and its tanks are invented for this book, but the stations are NOAA's, so each tank has a real weather station behind it. On 29 November 2026 the dealer has {{out:build-the-refill-list:tanks on the books}} tanks on its books.

This chapter builds a data pipeline. A data pipeline is a series of automated steps that takes data from a source, reshapes it, and delivers it in a form that someone relies on. It is built to run again and again, as new data arrives. Here the pipeline takes NOAA's change files to the dealer's refill list. It is rough on purpose, because the rest of the book fixes what it gets wrong.

This book is for a data engineer, an analytics engineer or an analyst who owns a job that runs every night, and who writes SQL and Python. You need Python and SQL at a working level and the idea of a daily job, and nothing else: the examples run in one Python environment, with no account, server, container or key. Every example turns off usage reporting in the tools it runs.

## Read a change file {#rows-in-a-change-file}

The pipeline starts where the data does, with its source. A data source is the organization or system that a data pipeline takes its data from. What it sends, when it sends it and how it corrects a mistake are usually outside the pipeline's control. Here the source is NOAA's National Centers for Environmental Information, which publishes the Global Historical Climatology Network-Daily (GHCN-Daily), a record of daily weather from many stations. Each reading holds a station's daily high (TMAX) or low (TMIN) temperature in tenths of a degree Celsius, so 178 means 17.8 °C. NOAA's full file is the whole record. NOAA also publishes change files: a change file lists the readings that NOAA added, changed or withdrew between the two dates in its name.

NOAA's readme for the change files defines the three kinds of row. An insert is a value that the later version has and the earlier one doesn't. An update changes a value or a flag that the earlier version had. A delete is a value that the earlier version had and the later one doesn't ([NOAA's readme for the change files](https://www.ncei.noaa.gov/pub/data/ghcn/daily/superghcnd/readme-superghcnd_diff.txt)).

This book names each change file by its end date, and a night is that end date, not a time on the clock: tonight is 29 November 2026, and nothing in the book reads the clock. A file's name carries two dates, its start and its end, so the file ending 3 October is `superghcnd_diff_20261002_to_20261003.csv`. The first file with any rows ends on 3 October. The file before it holds only a header.

Before we write any code to load a change file, what does one file hold? Count that file's rows by kind, and print its first lines as they are written:

[Example: read-a-change-file](../examples/read-a-change-file.py)

The file holds {{out:read-a-change-file:insert rows}} inserts and no updates or deletes. Nothing in it warns you that updates and deletes matter. A first version built from this file would read the inserts and stop there, and ours does. The first line is a header in NOAA's column order, with a `kind` column in front. The book's copy adds that column. NOAA's archive holds the three kinds as separate CSV files, and the preparation script joins them and records each row's kind. The first two rows say station `USC00170409` had a high of 17.8 °C and a low of 13.9 °C on 1 October. The last two fields are NOAA's source flag, `H`, and the time of observation, `0700`; this chapter uses neither.

Each reading also carries a quality flag. A quality flag is a code stored beside a measured value that says whether the value passed its publisher's checks. It marks a doubtful value without removing it, so each user can decide whether to use it. Here the flag is the empty `qflag` column above. A blank flag means the value passed NOAA's quality checks, and a letter means it failed one: `O` marks an outlier ([GHCN-Daily's readme](https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt)). The book keeps flagged readings as NOAA sent them.

The book's files are a modified extract. They keep 144 stations in Vermont, New Hampshire and Maine, only the TMAX and TMIN elements, and readings from 1 October 2026 onward in the change files. The values and flags are NOAA's own, and NOAA doesn't endorse the extract. NOAA's data are in the public domain in the United States ([NCEI's open data policy](https://www.ncei.noaa.gov/sites/default/files/2023-12/NCEI%20PD-10-2-02%20-%20Open%20Data%20Policy%20Signed.pdf)), and NOAA's readme gives the citation for GHCN-Daily as Menne et al. (2012) ([doi](https://doi.org/10.7289/V5D21VHZ)).

## Load the new readings into DuckDB {#load-the-new-readings}

The quickest way to get these files into a table is to insert every row of each one, and to check nothing. Every row of every change file that ends by the night goes in, with the files taken in order of end date and nothing left out. The examples run DuckDB {{version:duckdb}} as the warehouse, one DuckDB file for each [run](#run-the-same-night-again), and each example starts in a fresh folder, so one example never reads another example's tables.

The load is one SQL statement per file. It reads the file with `read_csv`, keeps every column as text, and casts only the value the table needs. The file's end date goes in beside each of its rows:

```sql
insert into raw.reading_changes (file_end, row_no, kind, station, day, element, value, mflag, qflag, sflag, obs_time)
select ?::date, row_number() over (), kind, id, strptime(date, '%Y%m%d')::date, element, value::int,
       mflag, qflag, sflag, obs_time
from read_csv(?, header=true, all_varchar=true)
```

Because every column arrives as text, the statement converts only the value and the dates: `value::int` is the only place in this load where a NOAA value becomes a number. The dealer's tanks come in the same way, from the dealer's export for the night: one row per tank, with its station, [K-factor](#turn-readings-into-a-list), size, fill date, last change and removal date.

The load keeps each file's end date with its rows and reads the files in order, but it checks nothing. It doesn't record which files it has loaded, so it can't tell a file it has seen from one it hasn't. [The second run](#run-the-same-night-again) shows what that costs.

## Turn readings into a list with dbt {#turn-readings-into-a-list}

A tank's burn depends on the weather, and the weather is counted in degree days. Heating degree days measure how much heating a day's weather calls for: the number of degrees by which the day's mean temperature falls below a base temperature. A day at or above the base counts zero, and days are added up for a month or a season. The National Weather Service uses a base of 65 °F, and so does this book ([NWS glossary](https://forecast.weather.gov/glossary.php?word=HDD)). The mean is the day's high plus its low, divided by two ([EIA](https://www.eia.gov/energyexplained/units-and-calculators/degree-days.php)).

A tank converts degree days into gallons with its K-factor. A K-factor, in heating fuel delivery, is the number of degree days over which a building burns one gallon of fuel. A supplier divides degree days by it to estimate the fuel burned, so a higher K-factor means a slower burn. This dealer uses it that way, and so does the whole book: a day's gallons burned are its degree days divided by K. [FuelMor](https://fuelmor.freshdesk.com/support/solutions/articles/64000310662-k-factor-in-location), which sells software to fuel dealers, defines K the same way. [Griffith Energy Services](https://www.griffithenergyservices.com/degree-days-and-the-k-factor) describes K as gallons per degree day, and then works an example the way this book does: 800 degree days over 100 gallons give a K-factor of 8.0. A K-factor is a trade convention, not an industry standard, so check which way a K-factor is defined before you divide by it.

Take one day first. On 1 October, station `USC00170409` had a high of 17.8 °C and a low of 13.9 °C. Their mean is 15.85 °C, which is 60.5 °F, so the day counts about 4.5 degree days against 65 °F. A tank with a K-factor of 5 burns about 0.9 gallons that day, which is 4.5 divided by 5.

dbt reads which tables each query names and builds them in the right order. dbt here means dbt-oss: the Apache 2.0 distribution of dbt's second version, pinned at {{version:dbt-oss}}. dbt's licensing page describes it as the open-source runtime for teams whose organization requires one. It shares its engine code with the proprietary dbt v2, which adds features to it ([dbt's licensing page](https://docs.getdbt.com/docs/dbt-licensing.md)). dbt loads its DuckDB driver by name and, without help, downloads an older release from the internet. `lib/warehouse.py` writes a small file that points dbt at the DuckDB library that the pinned package installs, so nothing is downloaded.

The first version of the list is three dbt queries in one project, `examples/dbt/01-build-the-refill-pipeline`:

- `rough_readings` keeps the insert rows of the files that end by the night. It ignores updates and deletes.
- `rough_station_days` pairs each TMAX row with each TMIN row for the same station and day. Each pair is meant to be one station-day.
- `rough_refill_list` turns each pair into degree days, sums them from each tank's fill date, divides the sum by the tank's K-factor, and calls the tank when the total reaches 175 gallons.

The refill list is the dealer's table of tanks, with each tank's gallons burned and whether it is called. dbt builds each query as a table. The arithmetic is one line of `rough_refill_list`:

```sql
sum(greatest(0, 65 - ((s.tmax + s.tmin) / 20.0 * 9 / 5 + 32))) / t.k_factor as gallons_burned
```

`20.0` takes the mean of two readings, which are in tenths of a degree, and `* 9 / 5 + 32` converts it to Fahrenheit. `greatest(0, ...)` stops a warm day from burning less than nothing.

Run the load and the build for the night of 29 November, and print what the list says:

[Example: build-the-refill-list](../examples/build-the-refill-list.py)

The rough list calls {{out:build-the-refill-list:tanks called}} of the {{out:build-the-refill-list:tanks on the list}} tanks on it, and the tanks it leaves out matter as much as that count. The dealer has {{out:build-the-refill-list:tanks on the books}} tanks on its books, so two are missing. T065 and T066 never reach the list. Their station, `USC00272174`, has readings only up to 30 September, so the join finds no station-days for them after 1 October, and the query returns no row for either tank. A tank with no row is not called, so the count can't show the loss, and nothing in the list says the tanks are gone. By the night, the files held {{out:build-the-refill-list:update rows loaded}} updates and {{out:build-the-refill-list:delete rows loaded}} deletes, which the rough list ignores.

Look at the top of the list. It says that T179 has burned {{out:build-the-refill-list:T179, gallons burned}} gallons since 1 October, out of a tank that holds 275 and hasn't been filled since. That's impossible. The list gives T179 {{out:build-the-refill-list:T179, station-day rows}} station-day rows, against {{out:build-the-refill-list:days from 1 October to the night}} days from 1 October to the night. A station-day should count once, so this station's rows shouldn't outnumber the days, and this one has more than six times as many. The surplus comes from repeated readings, and the join is where they multiply. It pairs each TMAX row with each TMIN row on nothing but the station and the day:

```sql
on a.station = b.station and a.day = b.day
```

That key identifies a day but not a row, so a day with two highs and two lows makes four pairs, and each pair adds its degree days again. The [check against NOAA's full file](#check-against-the-full-file) says where the repeats come from.

Try this: lose a file. In `load_change_rows`, in `examples/lib/rough.py`, change the condition `if f["end"] <= night` to `if f["end"] <= night and f["end"] != "2026-11-25"`, and run `build-the-refill-list` again. How many tanks leave the called list, and could any join it? Then look for anything in the output that says a file is missing. Undo the edit before you go on. No tank can join, because removing rows only lowers a sum, and nothing reports the gap: the list has as many rows as before, and chapter 2 makes a missing file show.

## Run the same night again {#run-the-same-night-again}

A run is one execution of a data pipeline or another job, with its own start, end and result. The same job can succeed in one run and fail in the next. A job runs again after a failure, or someone reruns it to check a result, and the list should come out the same both times. Run the build twice on one warehouse:

[Example: run-it-twice](../examples/run-it-twice.py)

The second run doubles the rows, and the list changes with them. The first run loaded {{out:run-it-twice:run 1, insert rows in raw.reading_changes}} insert rows and called {{out:run-it-twice:run 1, tanks called}} tanks. The second loaded {{out:run-it-twice:run 2, insert rows in raw.reading_changes}} rows and calls {{out:run-it-twice:run 2, tanks called}} tanks: that would send a truck to nearly every customer, and the run finished without an error. Nothing removes the first run's rows before the second run loads its own, and the load keeps no record of what it has loaded. Each run rebuilt every query as well, because the rough project keeps nothing from one run to the next.

The insert rows double, but the gallons quadruple, and the join is the reason. Doubling both the highs and the lows of a day multiplies its pairs by four, however many it had. T179's station-day rows went from {{out:run-it-twice:run 1, T179 station-day rows}} to {{out:run-it-twice:run 2, T179 station-day rows}}.

**Working rule:** Run each load twice, with no new file between the runs, before you build on it. If the second run changes a row count, the table now holds rows it should not, and a list built on it counts them.

## Check the list against NOAA's full file {#check-against-the-full-file}

A list that changes when it runs again needs a check, and the source can supply one for the night. NOAA's full file holds each reading once, as it stood when the book fetched it on 31 December 2026, without the readings that NOAA withdrew. Put it through the same arithmetic, with the same K-factors and the same 175 gallons, and it gives the list for 29 November with hindsight, because {{out:compare-with-noaa:with no insert row}} of its readings came after the night. Call that the full file's list, and use the name from here on.

Before you run the check, predict how many of the rough list's {{out:build-the-refill-list:tanks called}} tanks the full file's list also calls. Then run it and compare:

[Example: compare-with-noaa](../examples/compare-with-noaa.py)

The rough list calls {{out:compare-with-noaa:tanks called by the rough list}} tanks, and the full file's list calls {{out:compare-with-noaa:tanks called from NOAA's full file}}. The totals look close, but the lists are not. {{out:compare-with-noaa:called by both}} tanks are on both lists, and that overlap is the answer to the prediction. The lists disagree on {{out:compare-with-noaa:called by one list only}} tanks. The rough list calls {{out:compare-with-noaa:called by the rough list only}} tanks that the full file's list doesn't call, and the full file's list calls {{out:compare-with-noaa:called from NOAA's full file only}} tanks that the rough list misses.

The two errors cost different things. Each extra tank is a trip that NOAA's readings don't support, and probably a wasted one. The missed tanks are the dangerous ones, tanks at the call point that no truck will visit tomorrow. The two errors run in opposite directions, so the total came out near right by luck.

The {{out:compare-with-noaa:called by the rough list only}} extra tanks were called because of repeated readings, and T179, at the top of the rough list, is one of them. Count each distinct reading once, and none of them is called. The repeats come from NOAA's sending. {{out:compare-with-noaa:readings with two or more insert rows}} readings have two or more insert rows by the night, and in every case a delete falls between the first insert and the last. NOAA inserted those readings, withdrew them and inserted them again. The rough query reads inserts only, so it never reads the withdrawal and counts each reading every time it is inserted.

The missed tanks have the other cause: readings that hadn't arrived. Add those readings, count each once, and all {{out:compare-with-noaa:called from NOAA's full file only}} missed tanks are called. The load lacks {{out:compare-with-noaa:full-file readings the rough load lacks at that value}} readings that the full file holds for 1 October to 29 November, at the value that the full file gives. Of those, {{out:compare-with-noaa:with no insert row}} have no insert row at all, and {{out:compare-with-noaa:with an insert row, all with another value}} have an insert row with another value.

Not one of the {{out:compare-with-noaa:with no insert row}} readings with no insert row has a change row of any kind by the night. NOAA hadn't sent them by 29 November, so no pipeline could have had them that night, and the pipeline isn't at fault for them. What the list lacks is any sign that they are missing, or any way to say how it will change when they arrive. The other {{out:compare-with-noaa:with an insert row, all with another value}} readings had arrived, and they divide. For {{out:compare-with-noaa:with another value, NOAA's value already loaded as an update}}, the value in NOAA's full file was already in the warehouse, in an update row that the rough query never reads: that's our fault. For {{out:compare-with-noaa:with another value, NOAA's value sent only after the night}}, NOAA sent that value only after the night, and nothing in the list says that it may change, or how. The comparison is against that file, so its fetch date is part of the result.

The full file's list calls {{out:compare-with-noaa:tanks called from NOAA's full file}} tanks, the best answer the source supports. It isn't the truth. Some days have no reading at all, and neither list says how many days are missing.

**Working rule:** Before you trust a list, build it a second way from the source's own full file, over the same days, and compare the two tank by tank, never by their totals. Where a source publishes no full file, count the rows for each key instead: that finds the repeats, though not what never arrived.

## Name each fault, and where it's fixed {#name-each-fault}

The table below names the rough list's faults, one row for each chapter that fixes some. The row fixed in chapter 3 covers three faults: a resent reading is counted again, because the join multiplies it; updates and deletes are ignored; and two tanks are missing from the list. The row fixed in chapter 6 covers readings that arrive late or change after the night, and nothing yet says how the list will change when they do. "Seen" marks one that you met while building, running or checking it. "Can't yet tell" marks one that the list gives no way to rule out: the dealer's export, for example, holds only today's K-factor, so a tank whose K changed in the middle of the season looks like any other.

| What you saw or can't yet tell | Seen here | Fixed in |
| --- | --- | --- |
| A second run doubles the rows | Seen | 2 |
| Resent readings counted again; edits ignored | Seen | 3 |
| A day with no reading leaves no mark | Can't yet tell | 4 |
| Every run rebuilds everything | Seen | 5 |
| {{out:compare-with-noaa:with no insert row}} hadn't arrived; {{out:compare-with-noaa:with another value, NOAA's value sent only after the night}} changed after the night | Seen | 6 |
| Today's K-factor is used for every day | Can't yet tell | 7 |
| Nothing before 1 October | Seen | 8 |
| Someone has to start it | Seen | 9 |
| It would say nothing if the source sent something strange | Can't yet tell | 10 |
| Nothing shows what an edit would move | Can't yet tell | 11 |

Nothing failed. Every file loaded, every query built and no step reported a problem, yet the list was still wrong about {{out:compare-with-noaa:called by one list only}} tanks. So a run that finishes tells you nothing about whether its table is right, and the rest of the book builds the checks that do. Chapter 2 starts from the first: a second run doubles every row.
