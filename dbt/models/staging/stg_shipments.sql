select
    shipment_id,
    cast(ship_date as date) as ship_date,
    cast(date_trunc('week', cast(ship_date as date)) as date) as week_start,
    lane_id,
    origin_state,
    destination_state,
    carrier_id,
    mode,
    weight_lbs,
    -- same rule as the tracker's trusted monetary values (baselines.MAX_TRUSTED_WEIGHT_LBS)
    weight_lbs > 0 and weight_lbs <= 1000000 as has_valid_weight,
    freight_class,
    rate_id,
    base_rate_per_cwt as billed_rate_per_cwt,
    fuel_surcharge_rate as billed_fuel_surcharge_rate,
    base_cost,
    fuel_surcharge,
    total_cost,
    on_time_flag = 1 as is_on_time,
    transit_days
from {{ source('freight_run', 'shipments') }}
