-- Chapter 1: pair each TMAX row with the TMIN row for the same station and day. Repeated rows multiply here:
-- a day whose high and whose low both repeat is counted four times.
select a.station, a.day, a.value as tmax, b.value as tmin
from (select * from {{ ref('rough_readings') }} where element = 'TMAX') a
join (select * from {{ ref('rough_readings') }} where element = 'TMIN') b
  on a.station = b.station and a.day = b.day
