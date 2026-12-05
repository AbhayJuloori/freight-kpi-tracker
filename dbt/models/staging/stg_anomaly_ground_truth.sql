-- Synthetic labels from the generator; used only to measure the billing exception rule.
select
    shipment_id,
    is_anomaly = 1 as is_anomaly,
    anomaly_type
from {{ source('freight_run', 'anomaly_ground_truth') }}
