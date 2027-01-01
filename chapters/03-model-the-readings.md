---
chapter_id: model-the-readings
---

# Model readings into station-days and a refill list

By the end of this chapter you can turn the loaded change rows into three tables, each with one job and one stated grain, and a refill list that keeps every tank on the books. You'll also see one place where two engines agree and are still wrong.

The problem is in the readings. The dealer's truck fills a tank once its burn reaches 175 gallons, and chapter 1's list said that T179 had burned {{out:follow-one-day:T179's gallons on the rough list}} gallons, out of a tank that holds 275. Nobody pumped that oil. NOAA inserted some of its station's readings, withdrew them and inserted them again, and the list counted each insert. [Chapter 2](#keep-a-load-manifest) made each file load once, which doesn't help, because the repeats sit in different files. A tank whose cold days were counted twice looked nearly empty, so the truck went out early. Nothing in that run failed. The list had a number for every tank, and the numbers were built on rows that didn't say what they were.

So the question is which of a table's rows count. This chapter answers it for each table by saying what one of its rows stands for, and then by checking that each table keeps its rows the way it claims.

## Give each model one job {#give-each-model-one-job}

A **model**, in dbt, is a transformation, usually one SQL query, kept in its own file, whose result dbt usually stores as a table or a view. Other models can read that result by name, so one long calculation becomes a chain of short queries. dbt reads every model in the project, works out which ones read which, and builds them in that order, so a model never runs before the tables it reads.

The load fills the raw tables before dbt runs. A **source table** is a table that a data transformation project reads but doesn't build, because a load or another system fills it. dbt calls such a table a source; this book always says source table, because the source is still NOAA.

Chapter 1's three queries read the inserts, paired highs with lows and summed degree days, and none of them made each reading appear once. When the pairing multiplied a repeated row, nothing in the project said how many rows there should have been. This project has four models, and each one does one job:

- `stg_reading_changes` is a **staging model**. A staging model, in dbt, is a model that tidies one source table, by steps such as renaming columns and setting types, and leaves joins and sums to the models after it. Those models then all start from the same tidy rows. This one keeps every change row up to the night, and keeps each row's place in load order, since the load records it.
- `readings` keeps one row for each reading.
- `station_days` converts the units and works out degree days. A **station-day** is one station and one day that has a live reading, meaning a reading whose last change is not a withdrawal.
- `refill_list` keeps one row for each tank on the books, says how much each tank has burned, when it is due (`due_on`), and whether it is called.

When a number looks wrong, count one day's rows in each model in turn. The fault is in the first model whose count isn't what its first line promises, and [the day followed through the models](#state-each-grain) shows how that count goes.

Each file opens with a comment that says what the model holds and what one of its rows stands for, so the answer comes before the query.

Every model here is materialized as a `table`. A **materialization**, in dbt, is the choice of whether and how a model's result is kept in the database, such as a view or a table. It sets how much of the work is done at each build and how much at each read. A third form is a table that each build adds to. A view stores only the query and runs it at each read. A table stores the rows once for each build, as [dbt's materializations guide](https://docs.getdbt.com/docs/build/materializations) describes. The project's `dbt_project.yml` sets every model to `table`, so each run rebuilds each one in full, until chapter 5 changes that for `readings`. dbt's [staging guide](https://docs.getdbt.com/best-practices/how-we-structure/2-staging) says that staging models should typically be views. We recommend that in production, and tables for models that several others or a person read. This project makes all four tables, to keep one setting for the whole project. dbt has other forms that this book doesn't use.

The raw tables are the **source tables** defined above. [dbt's sources guide](https://docs.getdbt.com/docs/build/sources) says that a `source()` call names one of them and makes the model depend on it, and `sources.yml` here declares four. dbt's [staging guide](https://docs.getdbt.com/best-practices/how-we-structure/2-staging) says that only staging models read a source table, with one staging model for each. This project keeps that rule for the change rows. `refill_list` reads `raw.dealer_tanks` directly, since the dealer's table has nothing to tidy, and that is the one exception.

The dealer's tanks could have been a seed, a CSV file that `dbt seed` loads into the warehouse. [dbt's seeds guide](https://docs.getdbt.com/docs/build/seeds) says seeds are not for raw exports, and this project's dealer export can change on any night, so the pipeline loads it into the warehouse each night as a source table instead.

A **dependency graph** is a map of which parts of a project read the results of which others. From it, a tool can build each part after everything that the part reads, and can find all that a change affects. In dbt's graph, each model and each source table is a node. Each `ref()` adds an arrow to it, as [dbt's `ref` reference](https://docs.getdbt.com/reference/dbt-jinja-functions/ref) describes, and each `source()` adds one as [dbt's sources guide](https://docs.getdbt.com/docs/build/sources) describes. {{fig:dependency-graph}} draws this project's graph, read from the manifest that dbt writes when it parses the project, before any data is loaded. It has {{out:draw-the-dependency-graph:nodes}} nodes and {{out:draw-the-dependency-graph:arrows}} arrows.

![One chain runs from the change rows through staging, readings and station-days to the refill list, which also reads the dealer's tanks](../examples/figures/dependency-graph.svg "The project's dependency graph, read from dbt's manifest")

Follow the top row from left to right: the change rows become staged rows, readings, station-days and the refill list. The dealer's tanks join only at the end. So a fault in `station_days` can reach the list but not `readings`, and that tells you where to look. The two dashed boxes, `raw.full_file` and `raw.load_manifest`, are source tables that no model in this chapter reads.

[Example: draw-the-dependency-graph](../examples/draw-the-dependency-graph.py)

**Working rule:** Give each model one job, and write its grain on the first line of its file. A model that has to state two grains is two models.

## State the grain of each model {#state-each-grain}

Each model's file opens by stating its table's **grain**. The grain of a table is what one of its rows stands for, such as one order, or one customer on one day. It says which columns together identify a row, so a repeat can be recognized as a fault. Settle it before you write the query, because the query's joins and sums inherit whatever the answer turns out to be.

A reading has a station, a day and an element, where the element is `TMAX` for the high or `TMIN` for the low. If the table has one row for each reading, every reading appears once. The Kimball Group's guidance on fact tables, in [its note on declaring the grain](https://www.kimballgroup.com/2003/03/declaring-the-grain/), says the same thing: saying exactly what a record stands for comes first, because leaving that out is the most frequent design error, and the declaration is a contract that every column has to keep.

Take one day to see what a repeated row does. T179 is the tank at the top of chapter 1's list, and its station's day was 4 October. By 29 November NOAA had inserted that day's high {{out:follow-one-day:change rows for the high, insert}} times and withdrawn it {{out:follow-one-day:change rows for the high, delete}} times, always at the same value, and had done the same to the low: {{out:follow-one-day:change rows, high and low}} change rows in all.

The rough list joined every inserted high to every inserted low, so its table held {{out:follow-one-day:station-day rows in the rough list's table}} rows for the day, and the tank burned that day's oil that many times over.

Here the same rows become {{out:follow-one-day:readings}} readings, then {{out:follow-one-day:station-days}} station-day. T179 goes from {{out:follow-one-day:T179's gallons on the rough list}} gallons, which its 275-gallon tank can't hold, to {{out:follow-one-day:T179's gallons on this list}}, and is no longer called. Every step down is a change of grain, and each one happens in a model whose first line says so.

[Example: follow-one-day](../examples/follow-one-day.py)

NOAA's change files hold change rows, not readings. Each row is an insert, an update or a delete for one station, day and element. Chapter 2 set the order of the files, by end date. Within a file, this model takes rows in the order they sit. For `readings`, the grain is one row for each station, day and element, so for each key, the last change row in load order gives the reading. A delete is a row like any other. When a delete is the last row for its key, the key stays in `readings`, marked `is_deleted`, with no value.

It's tempting to throw the deletes away first, since a deleted reading has no value to use. Do that and the last row left for the key is the old insert, so a reading that NOAA withdrew comes back. That would happen to all {{out:follow-one-day:withdrawn readings that dropping the deletes would bring back}} readings that are withdrawn on 29 November. The model keeps the deletes, and `models/marts/readings.sql` numbers each key's change rows from the newest, then keeps the one numbered 1:

```sql
row_number() over (partition by station, day, element
                   order by file_end desc, row_no desc) as last_row
```

The key stays, marked `is_deleted`, because a missing row could mean that NOAA never sent the reading or that it withdrew it, and the mark tells the two apart.

That is the rule chapter 1's list left out. It read inserts and ignored updates and deletes, so an update's new value never reached the list. Chapter 1 counted those updates as its own fault, and this table applies them. Chapter 6 checks the rule against NOAA's full file.

[Example: run-the-models](../examples/run-the-models.py)

Each model holds one row for each key of its grain, and the example asserts it for the three tables after staging. On 29 November, `readings` holds {{out:run-the-models:readings rows}} rows, of which {{out:run-the-models:readings deleted}} are withdrawn. `station_days` holds {{out:run-the-models:station_days rows}} station-days, and `refill_list` holds {{out:run-the-models:refill_list rows}} tanks, one row each.

The grain also changes the answer. This list calls {{out:run-the-models:called, this list}} tanks. The rough list from chapter 1 called {{out:run-the-models:called by the rough list only}} tanks that this list doesn't, and this list calls none that the rough list missed. Those are stops that the readings in hand didn't justify. In nearly every case the cause is the one that T179 shows, a repeated day multiplied in the join. T082 is the exception: the rough list counted 19 November for it, a day that NOAA had sent and then withdrawn. Some of those tanks will be due once later readings arrive, which chapter 6 covers.

To try this yourself, add `models/marts/days_per_station.sql` to the project. It reads `ref('station_days')` and counts the station-days in each station, so its grain is one row for each station. Run `run-the-models`, and it lists the model as built. Then ask a question worth answering: does every station that serves a tank have a row? It doesn't. `USC00272174` has no row, because a table grouped from station-days can't have a row for a station that sent none. Two tanks use that station, and [the join](#join-without-losing-a-tank) has to keep them. Delete the file afterwards, because later chapters build on this folder.

**Working rule:** State a model's grain before you write it, and check it after every build: count the rows, count the distinct keys, and fail the build when the two differ. If the key isn't unique, fix the model that first repeats it, never the total at the end.

## Convert units in one place {#convert-units-in-one-place}

A day's degree days measure how far its temperature falls below a base. This book uses a base of 65 °F. A day's degree days are 65 minus the mean of its high and low, or zero when that mean is above 65. A cold day burns more heating fuel than a mild one, so the burn follows degree days, and a warm day adds nothing to it.

NOAA gives each temperature in tenths of a degree Celsius, so `178` means 17.8 °C. The model keeps NOAA's units in `readings` and converts once, in `station_days`, to degrees Fahrenheit, the unit the dealer works in. Each column says its unit in its name: `high_tenths_c`, `high_f`, and `hdd65` for the degree days. Three expressions from `station_days.sql` do the conversion and the degree days:

```sql
high_tenths_c / 10.0 * 9 / 5 + 32 as high_f,
low_tenths_c / 10.0 * 9 / 5 + 32 as low_f,
greatest(0, 65 - (high_f + low_f) / 2) as hdd65
```

The first two convert the high and the low from tenths of a degree Celsius to degrees Fahrenheit: divide by ten, multiply by nine, divide by five, and add 32. The third takes 65 minus their mean, and keeps the larger of that and zero.

Take 4 October at T179's station. Its high is `178` and its low is `72`, which are 17.8 °C and 7.2 °C, or {{out:follow-one-day:high in F}} °F and {{out:follow-one-day:low in F}} °F. Their mean is 54.5 °F, so the day has {{out:follow-one-day:degree days}} degree days, and at T179's K-factor of 5.6 it burns about 1.9 gallons.

Why do the conversion in one place? Suppose that a second model converted for itself and forgot to divide the high by ten. The high would be 352.4 °F, the mean far above 65, and `greatest` would turn the day into 0 degree days. Nothing would fail. The day would look warm, and the tank would be called late. With one conversion, there is one line to get right and one line to test.

NOAA also sets a quality flag on some values. A flag means that a value failed one of NOAA's checks, which doesn't prove the value wrong. We leave a flagged value out of the degree days, as our judgement, because a wrong temperature would enter the burn looking like any other, while a missing one can be counted. The price is that some good values go unused. `readings` keeps each value and its flag, so changing this decision means changing one line of `station_days`. What the formula does when one of the two values is missing is the subject of [the last section](#write-one-step-in-polars), and of chapter 4.

[Example: degree-days-by-station](../examples/degree-days-by-station.py)

The model and a calculation straight from NOAA's files agree on every day of the week, and the example asserts that. Over 1 to 7 October, station `USC00170409` comes to {{out:degree-days-by-station:degree days, 1 to 7 October, by hand}} degree days, across {{out:degree-days-by-station:days in the model}} station-days.

## Join without losing a tank {#join-without-losing-a-tank}

The list has to keep every tank on the books, including one whose station has gone quiet.

`refill_list` needs each tank's burn, which the list adds up day by day from the tank's fill day: the station's degree days divided by the tank's K-factor, which is the number of degree days that burn one gallon. [Chapter 1](#turn-readings-into-a-list) built the list from that sum. The list stops on the first day the total reaches 175 gallons, because that's the day the truck was due, and records it as `due_on`. A tank that hasn't reached 175 gallons is counted to the night, and its `due_on` is empty. The model rounds the total to six places first, so that a difference in the last digits of a sum can't change whether a tank is called.

To get the degree days, the list joins each tank to the station-days for its station and its days. An inner join keeps a tank only when it finds at least one match. A left join keeps every tank on the books, and a day with no match adds nothing. `refill_list` uses the left join.

The left join rests on one rule, which the list states in its file. A day with no station-day adds no burn, so a gap can make a tank late and never early. A gap means less burn gets counted, and the tank reaches 175 gallons on a later day. The pipeline doesn't guess the missing day's degree days, because the guess would be a number nobody measured. A day with only a high or only a low does have a station-day, but this chapter's formula gives it 0 degree days, so it adds no burn either. That errs late too, and it is harder to see: `days_without_reading` counts a day with no station-day, and doesn't count this one. [The last section](#write-one-step-in-polars) shows why, and chapter 4 fixes it.

[Example: keep-every-tank](../examples/keep-every-tank.py)

An inner join would lose two customers. The example joins the tanks both ways on 29 November. The inner join keeps {{out:keep-every-tank:tanks with a station-day, inner join}} of the {{out:keep-every-tank:tanks on the books}} tanks on the books. The two it drops are T065 and T066, which both use station `USC00272174`, a station with no reading from 1 October on. The left join keeps all of them, so the list carries {{out:keep-every-tank:tanks on the list, left join}} tanks. T065 counts {{out:keep-every-tank:T065, days counted}} days, and none of them has a reading, so it burns nothing and is not called. That is the rule at work: the tank is not called early, but it has no burn to show either.

T240 is the case to worry about. It isn't called, at {{out:keep-every-tank:T240, gallons burned}} gallons, less than half a gallon short of the call point, and {{out:keep-every-tank:T240, days without a reading}} of its {{out:keep-every-tank:T240, days counted}} days have no reading. Any cold day among those eight would have called it. We still leave the gap empty, because a guess stored as burn looks like a measurement, whereas `days_without_reading` puts the doubt on the list beside the gallons, where the dealer can act on it.

In production the inner join is a common edit to make by mistake. The run still succeeds, and a list two tanks shorter looks like any other list. It does something quieter to the tanks that stay. An inner join keeps only the days that have a station-day, so `days_without_reading` is 0 for every one of them, and T240's {{out:keep-every-tank:T240, days without a reading}} missing days vanish from the list. Counting the rows doesn't catch that. The check that the list has a row for every tank on the books, which the example makes, is what catches the dropped tanks.

**Working rule:** Start a join from the table whose rows must all survive, make it a left join, and check that the result has a row for each of them. Use an inner join when a row with no match really doesn't belong in the answer.

## Write one step in Polars {#write-one-step-in-polars}

Every call rests on `station_days`, so it is worth computing a second way. Polars is a library that runs column arithmetic in Python, on tables held in memory. This chapter's models stay in SQL, because dbt builds them in the warehouse, where the data already is. We recommend Python for a step when a library that the warehouse lacks does the work, or when a second implementation is needed to check a warehouse result by a different route. This section does the second: it computes the degree days of every station-day again in Polars, and compares the two.

The Polars version groups the readings by station and day, converts the two temperatures, and then takes `pl.max_horizontal(0, ...)` in place of `greatest(0, ...)`. It is the same formula, with no guard for a missing value.

[Example: same-step-in-polars](../examples/same-step-in-polars.py)

The two engines agree on all {{out:same-step-in-polars:station-days in Polars}} station-days. That covers the pairing, the conversion and the formula. Polars starts from the same `readings` table, so it would catch a slip in either version, such as a forgotten division by ten. It can't see a fault in `readings`, or one written into the formula that both share.

A missing value is the harder case. 0 is a measurement: it says that the day needed no heat. A missing low says that nobody knows. Yet DuckDB gives `greatest(0, NULL)` the value {{out:same-step-in-polars:greatest(0, NULL) in DuckDB}}, and Polars gives `max_horizontal` with a null the value {{out:same-step-in-polars:max_horizontal(0, null) in Polars}}. Whether other engines treat that NULL the same way is chapter 4's question. That is how both engines come to give 0 degree days to the {{out:same-step-in-polars:station-days missing a high or a low}} station-days that lack a high or a low, {{out:same-step-in-polars:of those, NOAA sent the other value with a flag}} of them because the other value is flagged.

Agreement isn't correctness. Agreement between two engines shows that they compute the same thing, not the right thing, and chapter 4 finds the days where both are wrong.
