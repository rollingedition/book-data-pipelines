-- Built incrementally. A build recomputes only the keys that the files it has not yet applied touch, and writes
-- them with delete+insert: every other key is left as it was. applied_files records the files the table is built
-- from, and is rewritten after each build.
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['station', 'day', 'element'],
    post_hook=["create or replace table main.applied_files as select distinct file_end from " ~ 'main.stg_reading_changes']
) }}
with stg as (
  select * from {{ ref('stg_reading_changes') }}
),
{% if is_incremental() %}
touched as (
  select distinct station, day, element from stg
  where file_end not in (select file_end from main.applied_files)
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
)
select station, day, element,
       case when kind = 'delete' then null else value end as value_tenths_c,
       case when kind = 'delete' then null else qflag end as qflag,
       kind = 'delete' as is_deleted
from ranked
where last_row = 1
