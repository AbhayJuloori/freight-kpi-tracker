-- base cost + fuel surcharge must equal the billed total on every shipment
select shipment_id
from {{ ref('stg_shipments') }}
where abs(base_cost + fuel_surcharge - total_cost) > 0.01
