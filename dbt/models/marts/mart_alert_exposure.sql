-- Alert exposure per lane and severity, with the contract variance billed on that lane inside alert windows.
with alert_variance as (
    select
        a.alert_id,
        sum(c.contract_variance) filter (where c.has_valid_weight) as contract_variance_in_window,
        count(c.shipment_id) as shipments_in_window
    from {{ ref('stg_operational_alerts') }} a
    left join {{ ref('int_shipment_costs') }} c
        on c.lane_id = a.lane_id
        and c.mode = a.mode
        and c.ship_date between a.window_start and a.window_end
    group by a.alert_id
)

select
    a.lane_id,
    a.mode,
    a.severity,
    count(*) as alerts,
    sum(a.affected_shipment_count) as affected_shipments,
    sum(a.estimated_excess_cost) as estimated_excess_cost,
    sum(v.contract_variance_in_window) as contract_variance_in_windows,
    max(a.priority_score) as max_priority_score
from {{ ref('stg_operational_alerts') }} a
join alert_variance v using (alert_id)
group by a.lane_id, a.mode, a.severity
