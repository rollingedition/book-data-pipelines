-- Built incrementally. For a backfill (vars backfill_from and backfill_to) every key in that range is also touched: those
-- of NOAA's full file, of the change rows, and of this table. A key that no change row holds takes its value from the
-- full file, and one that neither holds becomes deleted. Without the backfill vars this is the chapter 6 model.
-- last_file_end is the end date of the newest change file that holds a row for the reading. It is NULL when only the full
-- file, or this table, holds the reading.
{% set backfill_from = var('backfill_from', none) %}
{% set backfill_to = var('backfill_to', none) %}
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    unique_key=['station', 'day', 'element'],
    post_hook="create or replace table main.applied_files as select distinct file_end, is_superseded from main.stg_reading_changes"
) }}
with stg as (
  select * from {{ ref('stg_reading_changes') }}
),
{% if is_incremental() %}
touched_changes as (
  select distinct s.station, s.day, s.element from stg s
  where not exists (select 1 from main.applied_files a
                    where a.file_end = s.file_end and a.is_superseded = s.is_superseded)
),
{% else %}
touched_changes as (
  select distinct station, day, element from stg
),
{% endif %}
full_range as (
  select station, day, element, value, qflag
  from {{ source('raw', 'full_file') }}
  {% if backfill_from %}
  where day between date '{{ backfill_from }}' and date '{{ backfill_to }}'
  {% else %}
  where false
  {% endif %}
),
touched as (
  select station, day, element from touched_changes
  union
  select station, day, element from full_range
  {% if backfill_from %}
  union
  select station, day, element from stg
  where day between date '{{ backfill_from }}' and date '{{ backfill_to }}'
  {% if is_incremental() %}
  union
  select station, day, element from {{ this }}
  where day between date '{{ backfill_from }}' and date '{{ backfill_to }}'
  {% endif %}
  {% endif %}
),
ranked as (
  select s.*, row_number() over (partition by s.station, s.day, s.element
                                 order by s.file_end desc, s.row_no desc) as last_row
  from stg s
  join touched t using (station, day, element)
  where not s.is_superseded
),
last_files as (
  select station, day, element, max(file_end) as last_file_end from stg group by station, day, element
)
select t.station, t.day, t.element,
       case when r.station is null then f.value when r.kind = 'delete' then null else r.value end as value_tenths_c,
       case when r.station is null then f.qflag when r.kind = 'delete' then null else r.qflag end as qflag,
       case when r.station is not null then r.kind = 'delete' else f.station is null end as is_deleted,
       case when r.station is null and f.station is not null then 'full_file' else 'changes' end as source,
       n.last_file_end
from touched t
left join ranked r on r.station = t.station and r.day = t.day and r.element = t.element and r.last_row = 1
left join full_range f on f.station = t.station and f.day = t.day and f.element = t.element
left join last_files n on n.station = t.station and n.day = t.day and n.element = t.element
