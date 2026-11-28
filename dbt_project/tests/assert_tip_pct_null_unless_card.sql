-- Spec 7.3: tip percentage is null whenever the payment type is not credit
-- card (payment_type_id 1). Cash tips are not recorded, so a tip % on a
-- non-card trip would be meaningless.
-- Returns the offending trips; the test passes when none are returned.

select
    trip_id,
    payment_type_id,
    tip_pct
from {{ ref('fct_trips') }}
where payment_type_id is distinct from 1
  and tip_pct is not null
