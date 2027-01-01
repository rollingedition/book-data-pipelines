---
chapter_id: test-data-and-logic
---

# Test the data and the logic

By the end of this chapter you'll be able to write the tests that catch the mistakes that the pipeline has made so far, and say what no test on a table can see. You'll write a data test that finds the days where a missing reading became a zero, a unit test that runs the degree-day formula on inputs you choose, a test on a table's grain, and a model contract that stops a changed column type.

On 2 October one station reported a high of {{out:tests-that-pass-on-wrong-data:first of them, high in degrees F}} °F and no low. The table that the dealer's list is built from gives that day {{out:tests-that-pass-on-wrong-data:first of them, hdd65}} degree days, which says that nobody needed heat, and nothing in the pipeline objects. [Two engines](#write-one-step-in-polars) computed that table and agreed on it, every station and day appears once, and no key is null. Yet on the night of 29 November {{out:tests-that-pass-on-wrong-data:station-days given 0 with a value missing}} station-days are like this one: a high or a low is missing, and the table says 0.

A tank's gallons come from these degree days, so a wrong value here can become a wrong call. These zeros don't change tonight's list, as you'll see, but they hide gaps that the dealer should hear about. So this chapter first writes the checks that find a wrong value, and then counts what no check can repair: the days that no usable reading covers.

## Know what a data test checks {#know-what-a-data-test-checks}

A data test is a query that looks in a table for rows that break a rule, such as a key that appears twice. It checks only the rows that the table holds, so it says nothing about a case that isn't there. By default the test passes when the query returns no rows, and each row that comes back is a failure. A singular test, in dbt, is a data test written as a SQL query for one particular rule, such as a total that two tables must share. Unlike a generic test, it takes no parameters, so it can't be applied by name to other tables. It is a file in the `tests/` folder that returns the failing rows. A generic test, in dbt, is a data test written once as a query with parameters, so that it can be applied by name to many columns or models. Two of them are `not_null` and `unique`. The [dbt documentation](https://docs.getdbt.com/docs/build/data-tests) describes both.

So a data test checks values. It sees what each row says, and nothing about how the row came to say it. A rule about `hdd65` alone, such as that it's a number and never negative, passes a 0 that stands for a missing low, because 0 is also the right value for a warm day. A rule that compares columns can do more, and the next section needs one.

The quickest tests to write are about single columns and keys. We gave this project {{out:tests-that-pass-on-wrong-data:tests that ran}} of them: that a station, a day or a tank's ID is never null, that an element is `TMAX` or `TMIN`, that each station and day appears once, and that each tank does. Each is a fair rule. None of them reads `hdd65`.

## Find the null that became a zero {#find-the-null-that-became-zero}

Would those tests have found the station with no low? Build the night of 29 November with the formula from [chapter 3](#convert-units-in-one-place), run all {{out:tests-that-pass-on-wrong-data:tests that ran}}, and then count the station-days that have 0 degree days and a value missing.

[Example: tests-that-pass-on-wrong-data](../examples/tests-that-pass-on-wrong-data.py)

Every test passes, on a table with {{out:tests-that-pass-on-wrong-data:station-days given 0 with a value missing}} wrong days in it. Missing means one of two things here. On {{out:tests-that-pass-on-wrong-data:of those, no reading there}} of those days the high or the low wasn't there on the night. On the other {{out:tests-that-pass-on-wrong-data:of those, a reading set aside for its quality flag}} it had arrived, and `station_days` set its value aside because NOAA had put a quality flag on it.

The first of them is the day that opened this chapter, 2 October at station `USC00276550`. With a mild night that day needed no heat, and with a cold one it did. Nobody knows which, and the table states the first as a fact. None of the {{out:tests-that-pass-on-wrong-data:tests that ran}} tests looks at `hdd65`, so none could fail on that row. But the row does hold the evidence, a 0 beside an empty low, and a test that compares the columns will find it.

The cause is one line of the chapter 3 model, `greatest(0, 65 - (high_f + low_f) / 2)`: 65 minus the day's mean temperature, and never below zero. When both readings are there, that is right. When the low is missing, `low_f` is NULL, so the sum is NULL, and `greatest` is left to choose between 0 and a NULL.

What it returns depends on the engine. DuckDB gives {{out:tests-that-pass-on-wrong-data:greatest(0, NULL) in DuckDB}}. Its [NULL documentation](https://duckdb.org/docs/2.0/sql/data_types/nulls.html) doesn't mention `greatest`, so the printed line is the evidence. PostgreSQL [ignores NULL arguments](https://www.postgresql.org/docs/current/functions-conditional.html), which gives the same 0. [Snowflake](https://docs.snowflake.com/en/sql-reference/functions/greatest) and [BigQuery](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/mathematical_functions) document the opposite: one NULL argument makes the result NULL, which is the right answer here. We ran only DuckDB. So the same model can be wrong in one warehouse and right in another, and yours may hide the fault or not have it.

The fix is a guard, not a different function. The chapter 4 model computes the degree days only when both values are there, and writes NULL otherwise:

```sql
case when high_f is not null and low_f is not null
     then greatest(0, 65 - (high_f + low_f) / 2) end as hdd65
```

The guard keeps the NULL on every engine, because it no longer depends on what `greatest` does with one. The test that checks the rule is a singular test in the project's `tests/` folder. It returns each station-day that breaks it:

```sql
-- Rows that break the rule: hdd65 is NULL exactly when a high or a low is missing, and it is never negative.
select * from {{ ref('station_days') }}
where (hdd65 is null) <> (high_tenths_c is null or low_tenths_c is null)
   or hdd65 < 0
```

Run against the chapter 3 formula, this test fails and returns the {{out:tests-that-pass-on-wrong-data:station-days given 0 with a value missing}} rows. It sees what the others missed because its rule compares `hdd65` with the two values that it should come from.

Fixing the formula doesn't change the list. A gap and a 0 both add no burn, so {{out:tests-that-pass-on-wrong-data:tanks called on this build}} tanks are called with the fault, and {{out:days-without-a-reading:tanks called as built}} without it. What changes is the count of gaps. The list counts a tank's days without degree days, and that total goes from {{out:tests-that-pass-on-wrong-data:tank-days without a reading on this build}} to {{out:days-without-a-reading:tank-days without a reading}}, because the guarded days no longer pass for warm ones. The [last section](#count-days-without-a-reading) rests on that count.

## Test the formula with inputs you choose {#test-the-formula-with-chosen-inputs}

A data test counts the rows that break a rule, from whatever rows the table holds. A unit test works the other way. A unit test is a check that runs one piece of code, such as a single query, on chosen inputs and compares its output with the output expected. It checks the logic and not the data, so it can cover cases that haven't occurred yet. In dbt, the piece of code is a model. Each unit test is written in a YAML file beside the model, with the input rows under `given` and the output under `expect`.

The unit test for the NULL case is the one the old formula fails. It gives `station_days` one reading, a high and no low, and expects the day to have no degree days:

```yaml
unit_tests:
  - name: hdd_is_null_when_a_value_is_missing
    model: station_days
    given:
      - input: ref('readings')
        rows:
          - {station: S1, day: '2026-10-05', element: TMAX, value_tenths_c: 150, qflag: null, is_deleted: false}
    expect:
      rows:
        - {station: S1, day: '2026-10-05', high_tenths_c: 150, low_tenths_c: null, hdd65: null}
```

The script runs the two unit tests of `station_days` on the chapter 3 formula, and then on the chapter 4 one. It uses `dbt test`, because in `dbt build` a failing unit test stops its model and everything that depends on it. It builds `readings` first, because dbt takes the types of a unit test's input rows from that table in the warehouse.

[Example: unit-test-the-formula](../examples/unit-test-the-formula.py)

On the chapter 3 formula, the test whose expected row holds a NULL fails, and dbt prints the difference: NULL expected, 0.0 found. Notice the status, `error`. dbt-oss gives it to a unit test that failed and also to one that couldn't run, so read the message before you trust the status. Here the other test, on a day with both readings, passed in the same run, so the tests did run. On the chapter 4 formula both pass.

For a formula, the unit test is the stronger of the two checks. It names the input that gave the wrong answer, and it puts the expected value beside the actual one. But it sees only the rows that you write, and it never reads the table, so it can't say how many real days have the fault. The data test can.

**Working rule:** Write the unit test for a formula before the data test for its output, with a case for each input that you already know can go wrong: a missing value, a zero, a reading with no pair. Run unit tests when the code changes. Their inputs never do, so [dbt recommends](https://docs.getdbt.com/docs/build/unit-tests) leaving them out of production runs, which `--exclude-resource-type unit_test` does. Run the data tests every night, because the data is new every night.

## Turn a grain into a test {#turn-a-grain-into-a-test}

A table has a grain, which is what one of its rows stands for. The grain of `station_days` is one station and one day with a live reading, as [chapter 3](#state-each-grain) set out. A join can break that without changing a single value: when a row on one side matches two rows on the other, it comes out twice.

To see it happen, we planted a join in a copy of the model. It keeps only the days that fall inside one of the dealer's seasons, which come from a table of two rows:

```sql
with seasons as (
  select * from (values (date '2026-04-01', date '2026-10-01'),
                        (date '2026-10-01', date '2027-04-01')) as season(starts_on, ends_on)
)
...
join seasons on units.day between seasons.starts_on and seasons.ends_on
```

The edit reads well, and it's wrong on one day. `between` includes both ends, so 1 October is in both seasons, and each of its station-days matches twice. Every degree-day value is still right, but the list would count that day's burn twice for every tank at those stations. The test that catches it is a singular test on the key, which returns each station and day that appears more than once:

```sql
-- The composite key (station, day) is unique. Each row returned is a key that appears more than once.
select station, day, count(*) as copies
from {{ ref('station_days') }}
group by station, day
having count(*) > 1
```

The key has two columns on purpose. `day` repeats because many stations report on one day, and `station` repeats because a station reports on many days, so a test on either column alone would fail on the good table. Only the pair is meant to be unique.

The next script builds the table with the join and without it, and runs the key test on each.

[Example: test-the-grain](../examples/test-the-grain.py)

The test finds {{out:test-the-grain:planted join, keys that appear more than once}} repeated keys, and all of them are on 1 October, where the table has {{out:test-the-grain:planted join, station-days on 1 October}} rows in place of {{out:test-the-grain:chapter 4 model, station-days on 1 October}}. That shared date is the clue to the join. Without the join no key repeats, and the same test passes.

A failing grain test names the keys, not the cause. The two copies here are identical, so a `select distinct` would turn the test green and leave the join as it was. Mend the join instead: with `day >= starts_on and day < ends_on`, 1 October belongs to one season only.

A grain test also says nothing about a row that isn't there. When a station-day is absent, every key that remains is still unique. [Counting the gaps](#count-days-without-a-reading) is a separate job.

## Refuse a changed type, and warn on the rest {#contracts-and-severity}

Some mistakes aren't in the values at all. An edit changes a column's type, or drops a column, and whatever reads the table gets an error or, worse, text where a number should be. A model contract, in dbt, is a declared list of the columns that a model must return, with the type of each. When it's enforced, the build stops if the query's column names or types don't match. It guards the table's shape, not what its values mean. dbt [checks the contract before it writes](https://docs.getdbt.com/docs/mesh/govern/model-contracts), so a table that already exists is left as it was. The check compares kinds of type, [not size or precision](https://docs.getdbt.com/reference/resource-configs/contract): a `decimal` passes for a `double`, and is stored as one. You set the contract in the model's YAML, with a `data_type` for each column:

```yaml
  - name: station_days
    config:
      contract: {enforced: true}
    columns:
      - name: high_f
        data_type: double
```

A contract stops a build, and a data test can do so too, but they stop it at different moments. The script shows both. It first casts `high_f` to text in a copy of the model, as a careless edit might. Then it builds the chapter 3 formula twice, with the missing-value test set first to stop the run and then only to warn.

[Example: enforce-a-contract](../examples/enforce-a-contract.py)

The contract stops the text before any row is written. dbt names the column and the two types, `text` against `float8`, which is another name for `double`. `station_days` isn't built, so `refill_list`, which reads it, is {{out:enforce-a-contract:text for a number, refill_list}}. A contract checks shape and nothing else: the chapter 3 formula satisfies it, because a wrong 0 is still a double.

A data test acts later. dbt builds a model and then runs its data tests, so when one fails, the wrong table is already there. The severity of a data test is the setting that says what a failure does: stop the work that comes next, or only give a warning. It separates a fault that nothing should be built on from one that a person should look at. At `error`, the default, dbt skips the models that depend on the failed one and ends with exit code 1. At [`warn`](https://docs.getdbt.com/reference/resource-configs/severity) it reports the failure and goes on, unless you tell dbt to treat warnings as errors. In the output, `refill_list` is {{out:enforce-a-contract:severity error, refill_list}} at `error` and built at `warn`, and either way the {{out:enforce-a-contract:severity error, wrong rows left in station_days}} wrong rows stay in `station_days`.

So a failed test doesn't take the old list away. Last night's `refill_list` stays in the warehouse and looks like tonight's, which means that whoever starts the run must check that it succeeded before the dealer reads anything.

We recommend `error` for a rule whose failure makes a table say something false. The missing-value rule is one, although it doesn't move tonight's list: its zeros say that days were warm when nobody measured them, and they hide those days from the count of gaps. Use `warn` where some failures are normal and a person has to judge how many are too many, such as a limit on the share of days without a reading.

**Working rule:** Give a contract to each model that the list reads, and set every test on a grain or a formula to `error`. Set a test to `warn` only when you can name the person who reads its warnings, and name that role in the test's comment.

## Count the days without a reading {#count-days-without-a-reading}

The guard leaves a NULL where nobody measured a day, so those days can be counted. [Chapter 3](#join-without-losing-a-tank) set the rule for them: a day without a reading adds no burn, so a gap can make a call late and never early. How much of tonight's list rests on that rule?

Count in tank-days: one tank on one day, from its fill date to the night, or to the day it was due if that came first. A tank-day is without a reading when its station has no usable high and low for that day. The script counts those, and then works out which tanks would be called if each of them had been an ordinary day at its station.

[Example: days-without-a-reading](../examples/days-without-a-reading.py)

Nearly all of the gaps are under tanks that the list doesn't call. Of {{out:days-without-a-reading:tank-days counted}} tank-days, {{out:days-without-a-reading:tank-days without a reading}} are without a reading, or {{out:days-without-a-reading:share of tank-days without a reading}}, and only {{out:days-without-a-reading:days without a reading under called tanks}} of those belong to called tanks. A called tank reached 175 gallons on measured days alone, and filling its gaps could only make it due sooner. A tank that isn't called is less certain, because every one of them has at least one gap.

To see what those gaps could hide, the script gives each one the average of its station's degree days since 1 October, and works out the calls by hand, tank by tank. With the gaps left empty, the same arithmetic gives the list as built. With them filled, {{out:days-without-a-reading:tanks called with the station's average}} tanks are called: the {{out:days-without-a-reading:tanks called as built}}, and {{out:days-without-a-reading:called only because of the average}} more. Those {{out:days-without-a-reading:called only because of the average}} are the tanks that an ordinary day in each gap would have put on the list, and the output names them.

Two tanks couldn't be tried. T065 and T066 share a station that has sent no reading for any day since they were filled, so it has no average. Both are still among the {{out:days-without-a-reading:tanks on the books}} tanks on the books, and they supply {{out:days-without-a-reading:days without a reading under those tanks}} of the days without a reading. The list shows them with no gallons burned, which is the least believable figure on it.

Don't take {{out:days-without-a-reading:tanks called with the station's average}} for the better list. The average assumes that each missing day was an ordinary one, and nobody measured whether it was. It's also likely to be low for a gap in November: the mean station-day had {{out:days-without-a-reading:mean degree days in November}} degree days then and {{out:days-without-a-reading:mean degree days in October}} in October, and the average covers both. So some of the {{out:days-without-a-reading:called only because of the average}} may not be due, and a tank that even the average leaves out may be. This night's data can show which calls hang on the gaps. It can't show which of those tanks are due.

That's why the average stays out of the pipeline, and why the rest is a job for people. We recommend that the dealer sends the trucks to the {{out:days-without-a-reading:tanks called as built}} called tanks, and has someone read the gauge, or ring the customer, for the others in this order:

1. T065 and T066, because the readings say nothing about them. Until their station reports again, or they're given another, the list can't call them.
2. The {{out:days-without-a-reading:called only because of the average}}, filling those that are low. Adding all of them to the route unchecked could waste trips.

The tanks on neither list aren't settled, since each has a gap of its own. These are where to look first. [Chapter 6](#see-which-refills-moved) returns to this night once later readings are in.

A test can count the gaps. It can't say what the weather was, and a list is honest when it says how many days it had to leave out.

Decisions this chapter made:

- The degree-day formula has a guard, so a day with a missing value has no degree days on any engine.
- A data test compares `hdd65` with the values it comes from, because a rule about one column can't tell a warm day from a missing one. A unit test pins each input that is known to go wrong.
- Grain is tested on the pair (station, day), and a repeat is mended in the join, not removed after it.
- A contract stops a wrong type before the table is written. A data test at `error` stops only what comes after the table, so someone must check that the run succeeded.
- A gap adds no burn and is counted. The station's average measures how much hangs on the gaps, and it never enters the pipeline.

All of these checks run on tables that are rebuilt from 1 October every night. [Chapter 5](#lose-a-late-file) rebuilds only what changed, and its first attempt loses readings while every one of these tests passes.
