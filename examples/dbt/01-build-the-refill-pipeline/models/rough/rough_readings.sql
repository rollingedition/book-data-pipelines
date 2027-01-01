-- Chapter 1, the first version: every insert row of every file that ends by the night, with no dedupe.
-- A reading that NOAA inserted, withdrew and inserted again is here twice. Updates and deletes are ignored.
select station, day, element, value
from {{ source('raw', 'reading_changes') }}
where kind = 'insert' and file_end <= date '{{ var("night") }}'
