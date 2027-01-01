-- One row per change row: every change row of a file that ends on or before the night. The row's file end and row
-- number give its place in load order: files apply in order of end date, and rows in order within a file.
select file_end, row_no, kind, station, day, element, value, qflag
from {{ source('raw', 'reading_changes') }}
where file_end <= date '{{ var("night") }}'
