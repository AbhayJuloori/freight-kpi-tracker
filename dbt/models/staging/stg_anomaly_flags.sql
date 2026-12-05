select
    flag_id,
    shipment_id,
    method,
    method_family,
    score,
    threshold,
    is_flagged = 1 as is_flagged,
    is_evaluable,
    estimated_excess_cost
from {{ source('freight_run', 'anomaly_flags') }}
