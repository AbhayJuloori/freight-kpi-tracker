with flagged as (
    select
        shipment_id,
        count(*) filter (where is_flagged) as flagging_methods,
        -- detector score relative to its own threshold; above 1 means flagged
        max(score / nullif(threshold, 0)) filter (where is_evaluable) as max_score_to_threshold
    from {{ ref('stg_anomaly_flags') }}
    group by shipment_id
)

select
    c.lane_id,
    c.mode,
    c.week_start,
    count(*) as shipments,
    count(*) filter (where not c.has_valid_weight) as invalid_weight_shipments,
    sum(c.total_cost) as billed_cost,
    sum(c.contract_total_cost) as contract_cost,
    sum(c.contract_variance) as contract_variance,
    sum(c.total_cost) filter (where c.has_valid_weight)
        / nullif(sum(c.weight_lbs) filter (where c.has_valid_weight), 0) as cost_per_lb,
    avg(case when c.is_on_time then 1.0 else 0.0 end) as on_time_rate,
    count(*) filter (where c.is_billing_exception) as billing_exceptions,
    count(*) filter (where fl.flagging_methods > 0) as detector_flagged_shipments,
    count(*) filter (where fl.max_score_to_threshold between 0.8 and 1) as near_threshold_shipments,
    max(fl.max_score_to_threshold) as max_score_to_threshold
from {{ ref('int_shipment_costs') }} c
left join flagged fl using (shipment_id)
group by c.lane_id, c.mode, c.week_start
