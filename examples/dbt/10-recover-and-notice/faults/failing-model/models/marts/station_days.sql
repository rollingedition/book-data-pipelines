-- One row per station and day that has a live reading. Temperatures stay in tenths of a degree Celsius, as NOAA
-- gives them, and are converted to degrees Fahrenheit. A value with a quality flag counts as missing (decided in
-- chapter 3): it is kept in readings, but not used here. hdd65 is NULL unless both the high and the low are there.
-- A missing value is not a zero: greatest(0, NULL) is 0 in DuckDB, so the guard below is what keeps it NULL.
with grid as (
  select distinct station, day from {{ ref('readings') }} where not is_deleted
),
live as (
  select station, day, element,
         -- The fault: NOAA's quality flag is a letter, and this reads it as a number. A reading with no flag passes.
         case when coalesce(cast(qflag as integer), 0) = 0 then value_tenths_c end as value_tenths_c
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
