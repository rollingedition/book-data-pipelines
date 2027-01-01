-- Planted fault: the seasons table repeats a day. Its two rows both include 1 October, the end of one season and the
-- start of the next, and `between` keeps both ends, so the join below gives each 1 October station-day twice.
-- One row per station and day that has a live reading. Temperatures stay in tenths of a degree Celsius, as NOAA
-- gives them, and are converted to degrees Fahrenheit. A value with a quality flag counts as missing (decided in
-- chapter 3): it is kept in readings, but not used here. hdd65 is NULL unless both the high and the low are there.
-- A missing value is not a zero: greatest(0, NULL) is 0 in DuckDB, so the guard below is what keeps it NULL.
with seasons as (
  select * from (values (date '2026-04-01', date '2026-10-01'),
                        (date '2026-10-01', date '2027-04-01')) as season(starts_on, ends_on)
),
grid as (
  select distinct station, day from {{ ref('readings') }} where not is_deleted
),
live as (
  select station, day, element,
         case when qflag is null then value_tenths_c end as value_tenths_c
  from {{ ref('readings') }}
  where not is_deleted
),
pivoted as (
  select g.station, g.day,
         max(l.value_tenths_c) filter (where l.element = 'TMAX') as high_tenths_c,
         max(l.value_tenths_c) filter (where l.element = 'TMIN') as low_tenths_c
  from grid g
  left join live l using (station, day)
  group by g.station, g.day
),
units as (
  select *, high_tenths_c / 10.0 * 9 / 5 + 32 as high_f, low_tenths_c / 10.0 * 9 / 5 + 32 as low_f
  from pivoted
)
select station, day, high_tenths_c, low_tenths_c, high_f, low_f,
       case when high_f is not null and low_f is not null
            then greatest(0, 65 - (high_f + low_f) / 2) end as hdd65
from units
join seasons on units.day between seasons.starts_on and seasons.ends_on
