-- Chapter 7: the same list as chapter 3, but each day's burn uses the K-factor in force on that day. The dealer's
-- snapshot keeps every version of a tank's row, with the dates each version was in force. A tank removed by the
-- night is off the books and leaves the list.
with snap as (
  select tank_id, station, size_gal, filled_on, removed_on, cast(k_factor as double) as k_factor,
         cast(dbt_valid_from as date) as valid_from,
         cast(coalesce(dbt_valid_to, timestamp '9999-12-31') as date) as valid_to
  from {{ ref('dealer_tanks_snapshot') }}
),
gone as (
  select distinct tank_id from snap where removed_on is not null
),
spans as (
  select *, greatest(valid_from, filled_on) as d0, least(valid_to - 1, date '{{ var("list_day", var("night")) }}') as d1
  from snap
  where tank_id not in (select tank_id from gone)
),
tank_days as (
  select tank_id, station, size_gal, k_factor,
         cast(unnest(generate_series(d0, d1, interval 1 day)) as date) as day
  from spans
  where d0 <= d1
),
daily as (
  select d.tank_id, d.station, d.size_gal, d.k_factor, d.day, s.hdd65, s.hdd65 / d.k_factor as gallons
  from tank_days d
  left join {{ ref('station_days') }} s on s.station = d.station and s.day = d.day
),
burn as (
  select *, round(coalesce(sum(gallons) over (partition by tank_id order by day), 0), 6) as burned from daily
),
called as (
  select tank_id, min(day) filter (where burned >= 175) as due_on from burn group by tank_id
),
counted as (
  select b.* from burn b join called c using (tank_id)
  where c.due_on is null or b.day <= c.due_on
)
select k.tank_id, k.station, k.size_gal,
       arg_max(k.k_factor, k.day) as k_factor,
       count(*) as days_counted,
       count(*) - count(k.hdd65) as days_without_reading,
       max(k.burned) as gallons_burned,
       c.due_on,
       c.due_on is not null as is_called
from counted k
join called c using (tank_id)
group by k.tank_id, k.station, k.size_gal, c.due_on
