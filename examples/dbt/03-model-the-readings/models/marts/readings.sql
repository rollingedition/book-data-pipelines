-- One row per station, day and element: the last change row for the key, in load order. A delete is a row too,
-- so a key whose last row is a delete stays in the table, marked is_deleted, and is not read as a value.
with ranked as (
  select *,
         row_number() over (partition by station, day, element order by file_end desc, row_no desc) as last_row
  from {{ ref('stg_reading_changes') }}
)
select station, day, element,
       case when kind = 'delete' then null else value end as value_tenths_c,
       case when kind = 'delete' then null else qflag end as qflag,
       kind = 'delete' as is_deleted
from ranked
where last_row = 1
