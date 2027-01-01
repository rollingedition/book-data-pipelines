-- Chapter 1: each tank's burn, from its fill day to the end of the rows, with today's K-factor. Each station-day
-- row adds its degree days, so repeats count again. A tank whose station has no paired rows drops out (the inner join).
select t.tank_id, t.station, t.k_factor,
       sum(greatest(0, 65 - ((s.tmax + s.tmin) / 20.0 * 9 / 5 + 32))) / t.k_factor as gallons_burned,
       count(*) as station_day_rows,
       sum(greatest(0, 65 - ((s.tmax + s.tmin) / 20.0 * 9 / 5 + 32))) / t.k_factor >= 175 as is_called
from {{ source('raw', 'dealer_tanks') }} t
join {{ ref('rough_station_days') }} s on s.station = t.station and s.day >= t.filled_on
where t.removed_on is null
group by t.tank_id, t.station, t.k_factor
