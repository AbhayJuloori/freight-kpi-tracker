{% docs int_shipment_costs %}
Each shipment repriced from its contract rate card and the published fuel surcharge for its mode
and week. The contract base cost is the greater of weight x rate per cwt and the minimum charge.

`contract_variance` is billed minus contract cost. `is_billing_exception` marks variances over two
cents on shipments with a trusted weight (above 0 and at most 1,000,000 lb, the tracker's rule). The
comparison uses the unrounded contract cost; billing rounds base, fuel and total, each by at most
half a cent, so a correct invoice stays within about 1.6 cents.

The data has no distance field, so the unit cost is `cost_per_lb`, not cost per mile.
{% enddocs %}

{% docs mart_lane_week_kpis %}
One row per lane, mode and week: billed and contract cost, contract variance, cost per lb on trusted
weights, on-time rate, billing exceptions, and detector exposure (shipments flagged by any
detector, shipments scoring 0.8 to 1.0 of a threshold, and the highest score-to-threshold ratio).
{% enddocs %}

{% docs mart_alert_exposure %}
One row per lane, mode and severity of operational alerts. Shipments are matched on lane, mode or
ALL, carrier scope or ALL, and the alert window by shipment week start. Each shipment counts once
per group even when alert windows overlap.
{% enddocs %}

{% docs mart_billing_exception_quality %}
Share of each injected anomaly type that the contract repricing rule marks, on generator labels.
The build writes it to `results/billing_exception_quality.csv`.
{% enddocs %}
