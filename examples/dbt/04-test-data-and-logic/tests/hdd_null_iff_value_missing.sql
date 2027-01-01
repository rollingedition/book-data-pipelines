-- Rows that break the rule: hdd65 is NULL exactly when a high or a low is missing, and it is never negative.
select * from {{ ref('station_days') }}
where (hdd65 is null) <> (high_tenths_c is null or low_tenths_c is null)
   or hdd65 < 0
