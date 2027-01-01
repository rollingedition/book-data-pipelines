-- Change rows of the files loaded by the night, each marked superseded or not. A file is superseded when a loaded
-- file starts on or before its start and ends later: the later file's changes cover the same dates, so it replaces the
-- earlier one. It need not hold every reading of the earlier one: a reading that only the earlier file added gets no row.
-- The status is worked out from the files loaded by the night, so it can change as later files arrive.
with loaded as (
  select file_end, start_date from {{ source('raw', 'load_manifest') }}
  where file_end <= date '{{ var("night") }}'
),
status as (
  select f.file_end,
         exists (select 1 from loaded g where g.start_date <= f.start_date and g.file_end > f.file_end) as is_superseded
  from loaded f
)
select c.file_end, c.row_no, c.kind, c.station, c.day, c.element, c.value, c.qflag, s.is_superseded
from {{ source('raw', 'reading_changes') }} c
join status s using (file_end)
where c.file_end <= date '{{ var("night") }}'
