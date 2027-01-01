-- A tank never shows more burn than it holds: counting stops on the day it is called.
select tank_id, gallons_burned, size_gal
from {{ ref('refill_list') }}
where gallons_burned > size_gal
