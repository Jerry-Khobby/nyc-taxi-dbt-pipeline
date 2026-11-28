-- Spec 7.3: drop-off is never earlier than pickup in fct_trips.
-- Returns the offending trips; the test passes when none are returned.

select
    trip_id,
    pickup_at,
    dropoff_at
from {{ ref('fct_trips') }}
where dropoff_at < pickup_at
