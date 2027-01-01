-- One row per tank on the books at the night (`list_day`, if given, is the day the list stands for: it lets a list
-- for an earlier day use readings that arrived later, for the comparison in chapter 6). Burn starts on the fill day. A day's burn is hdd65 divided by the
-- tank's K-factor, with today's K for every day (chapter 7 uses the K in force on each day).
-- A tank is due on the first day its burn reaches 175 gallons, and counting stops there: the truck fills it.
-- A tank not yet due shows the burn so far. A day with no hdd65 adds no burn, and is counted as a day without a reading.
with tanks as (
  select tank_id, station, size_gal, k_factor, filled_on
  from {{ source('raw', 'dealer_tanks') }}
  where removed_on is null
),
tank_days as (
  select tank_id, station, size_gal, k_factor,
         cast(unnest(generate_series(filled_on, date '{{ var("list_day", var("night")) }}', interval 1 day)) as date) as day
  from tanks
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
       max(k.k_factor) as k_factor,
       count(*) as days_counted,
       count(*) - count(k.hdd65) as days_without_reading,
       max(k.burned) as gallons_burned,
       c.due_on,
       c.due_on is not null as is_called
from counted k
join called c using (tank_id)
group by k.tank_id, k.station, k.size_gal, c.due_on
