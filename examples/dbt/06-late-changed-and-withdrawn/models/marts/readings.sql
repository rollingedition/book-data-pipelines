-- Built incrementally, as in chapter 5, with one change: a file's status counts. A key is touched when a file it
-- belongs to is new, or has changed from superseded to not (or back). A superseded file's rows are not read. A key
-- that only a superseded file holds is withdrawn: it stays in the table, marked deleted.
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['station', 'day', 'element'],
    post_hook=["create or replace table main.applied_files as select distinct file_end, is_superseded from " ~ 'main.stg_reading_changes']
) }}
with stg as (
  select * from {{ ref('stg_reading_changes') }}
),
{% if is_incremental() %}
touched as (
  select distinct s.station, s.day, s.element from stg s
  where not exists (select 1 from main.applied_files a
                    where a.file_end = s.file_end and a.is_superseded = s.is_superseded)
),
{% else %}
touched as (
  select distinct station, day, element from stg
),
{% endif %}
ranked as (
  select s.*, row_number() over (partition by s.station, s.day, s.element
                                 order by s.file_end desc, s.row_no desc) as last_row
  from stg s
  join touched t using (station, day, element)
  where not s.is_superseded
)
select t.station, t.day, t.element,
       case when r.kind is null or r.kind = 'delete' then null else r.value end as value_tenths_c,
       case when r.kind is null or r.kind = 'delete' then null else r.qflag end as qflag,
       r.kind is null or r.kind = 'delete' as is_deleted
from touched t
left join ranked r on r.station = t.station and r.day = t.day and r.element = t.element and r.last_row = 1
