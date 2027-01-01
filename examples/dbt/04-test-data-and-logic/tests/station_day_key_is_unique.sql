-- The composite key (station, day) is unique. Each row returned is a key that appears more than once.
select station, day, count(*) as copies
from {{ ref('station_days') }}
group by station, day
having count(*) > 1
