select
    rate_id,
    carrier_id,
    lane_id,
    mode,
    cast(effective_start as date) as effective_start,
    cast(effective_end as date) as effective_end,
    base_rate_per_cwt as contract_rate_per_cwt,
    minimum_charge as contract_minimum_charge,
    service_level_target,
    contract_transit_days
from {{ source('freight_run', 'carrier_rates') }}
