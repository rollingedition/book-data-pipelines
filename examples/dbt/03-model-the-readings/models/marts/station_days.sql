-- One row per station and day that has a live reading. Temperatures stay in tenths of a degree Celsius, as NOAA
-- gives them, and are converted to degrees Fahrenheit. A value with a quality flag counts as missing (decided in
-- chapter 3): it is kept in readings, but not used here. In this version hdd65 is computed from whatever is there,
-- so a missing high or low gives 0 degree days, not NULL. Chapter 4 fixes that.
with grid as (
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
       greatest(0, 65 - (high_f + low_f) / 2) as hdd65
from units
