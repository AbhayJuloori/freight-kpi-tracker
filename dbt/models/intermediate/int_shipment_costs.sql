-- Reprice every shipment from its contract rate and the published fuel curve for its mode and week.
with priced as (
    select
        s.*,
        r.contract_rate_per_cwt,
        r.contract_minimum_charge,
        f.published_surcharge_rate,
        greatest(s.weight_lbs / 100 * r.contract_rate_per_cwt, r.contract_minimum_charge) as contract_base_cost
    from {{ ref('stg_shipments') }} s
    join {{ ref('stg_carrier_rates') }} r using (rate_id)
    join {{ ref('stg_fuel_surcharges') }} f
        on f.mode = s.mode and f.week_start = s.week_start
)

select
    *,
    contract_base_cost * (1 + published_surcharge_rate) as contract_total_cost,
    total_cost - contract_base_cost * (1 + published_surcharge_rate) as contract_variance,
    case when has_valid_weight then total_cost / weight_lbs end as cost_per_lb,
    has_valid_weight
        and abs(total_cost - contract_base_cost * (1 + published_surcharge_rate)) > 0.02 as is_billing_exception
from priced
