-- FAULT newer-than-newest. The usual shortcut: a build reads only the change rows of files newer than the newest
-- file it has applied. The watermark comes from the load manifest, so an empty file still counts as applied. Each file is then judged against the newest one, not against what the table holds, so a file
-- that arrives late (older than the newest applied) is never read, and its readings are lost. No test fails.
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['station', 'day', 'element'],
    post_hook=["create or replace table main.applied_files as select file_end from raw.load_manifest where file_end <= date '" ~ var('night') ~ "'"]
) }}

with stg as (
  select * from {{ ref('stg_reading_changes') }}
  {% if is_incremental() %}
  where file_end > (select max(file_end) from main.applied_files)
  {% endif %}
),
ranked as (
  select s.*, row_number() over (partition by s.station, s.day, s.element
                                 order by s.file_end desc, s.row_no desc) as last_row
  from stg s
)
select station, day, element,
       case when kind = 'delete' then null else value end as value_tenths_c,
       case when kind = 'delete' then null else qflag end as qflag,
       kind = 'delete' as is_deleted
from ranked
where last_row = 1
