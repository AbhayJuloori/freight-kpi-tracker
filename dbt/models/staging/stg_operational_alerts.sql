select
    alert_id,
    lane_id,
    mode,
    carrier_scope,
    cast(window_start as date) as window_start,
    cast(window_end as date) as window_end,
    primary_signal,
    severity,
    affected_shipment_count,
    estimated_excess_cost,
    confidence_score,
    priority_score
from {{ source('freight_run', 'operational_alerts') }}
