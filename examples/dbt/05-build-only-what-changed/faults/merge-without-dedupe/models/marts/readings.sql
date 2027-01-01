-- FAULT merge-without-dedupe. The `merge` strategy, but the source keeps every change row of the touched keys, not
-- the last one: the source has two or more rows for a key whenever NOAA sent that reading in more than one file.
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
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
)
{% else %}
touched as (
  select distinct station, day, element from stg
)
{% endif %}
select s.station, s.day, s.element,
       case when s.kind = 'delete' then null else s.value end as value_tenths_c,
       case when s.kind = 'delete' then null else s.qflag end as qflag,
       s.kind = 'delete' as is_deleted
from stg s
join touched t using (station, day, element)
