-- Alert exposure per lane, mode and severity. Shipments are matched on lane, mode (or ALL), carrier scope
-- (or ALL) and alert window by shipment week, and each shipment counts once per group even when alert windows overlap.
with alerts as (
    select * from {{ ref('stg_operational_alerts') }}
),

matched as (
    select distinct
        a.lane_id,
        a.mode,
        a.severity,
        c.shipment_id,
        c.contract_variance,
        c.has_valid_weight
    from alerts a
    join {{ ref('int_shipment_costs') }} c
        on c.lane_id = a.lane_id
        and (a.mode = 'ALL' or c.mode = a.mode)
        and (a.carrier_scope = 'ALL' or c.carrier_id = a.carrier_scope)
        and c.week_start between a.window_start and a.window_end  -- the tracker windows by week start
),

shipment_exposure as (
    select
        lane_id,
        mode,
        severity,
        count(*) as shipments_in_windows,
        sum(case when has_valid_weight then contract_variance end) as contract_variance_in_windows
    from matched
    group by lane_id, mode, severity
)

select
    a.lane_id,
    a.mode,
    a.severity,
    count(*) as alerts,
    sum(a.affected_shipment_count) as affected_shipments,
    sum(a.estimated_excess_cost) as estimated_excess_cost,
    max(a.priority_score) as max_priority_score,
    coalesce(max(e.shipments_in_windows), 0) as shipments_in_windows,
    max(e.contract_variance_in_windows) as contract_variance_in_windows
from alerts a
left join shipment_exposure e using (lane_id, mode, severity)
group by a.lane_id, a.mode, a.severity
