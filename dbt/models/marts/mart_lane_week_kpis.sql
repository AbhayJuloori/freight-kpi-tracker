with flagged as (
    select
        shipment_id,
        sum(case when is_flagged then 1 else 0 end) as flagging_methods,
        -- detector score relative to its own threshold; above 1 means flagged
        max(case when is_evaluable then score / nullif(threshold, 0) end) as max_score_to_threshold
    from {{ ref('stg_anomaly_flags') }}
    group by shipment_id
)

select
    c.lane_id,
    c.mode,
    c.week_start,
    count(*) as shipments,
    sum(case when not c.has_valid_weight then 1 else 0 end) as invalid_weight_shipments,
    sum(c.total_cost) as billed_cost,
    sum(c.contract_total_cost) as contract_cost,
    sum(c.contract_variance) as contract_variance,
    sum(case when c.has_valid_weight then c.total_cost end)
        / nullif(sum(case when c.has_valid_weight then c.weight_lbs end), 0) as cost_per_lb,
    avg(case when c.is_on_time then 1.0 else 0.0 end) as on_time_rate,
    sum(case when c.is_billing_exception then 1 else 0 end) as billing_exceptions,
    sum(case when fl.flagging_methods > 0 then 1 else 0 end) as detector_flagged_shipments,
    sum(case when fl.max_score_to_threshold between 0.8 and 1 then 1 else 0 end) as near_threshold_shipments,
    max(fl.max_score_to_threshold) as max_score_to_threshold
from {{ ref('int_shipment_costs') }} c
left join flagged fl using (shipment_id)
group by c.lane_id, c.mode, c.week_start
