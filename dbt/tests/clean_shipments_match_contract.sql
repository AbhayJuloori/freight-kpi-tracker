-- shipments the generator left clean must reprice to the billed amount
select c.shipment_id
from {{ ref('int_shipment_costs') }} c
join {{ ref('stg_anomaly_ground_truth') }} g using (shipment_id)
where not g.is_anomaly and c.is_billing_exception
