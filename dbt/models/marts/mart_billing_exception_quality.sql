-- How well the contract repricing rule finds the generator's injected billing anomalies, by anomaly type.
-- Written to results/billing_exception_quality.csv so the README numbers have a committed source.
-- The CSV export is DuckDB-only; on Snowflake the evidence script pulls this table instead.
{{ config(post_hook="copy (select * from {{ this }} order by anomaly_type) to 'results/billing_exception_quality.csv' (header)" if target.type == 'duckdb' else "") }}
select
    coalesce(g.anomaly_type, 'NONE') as anomaly_type,
    count(*) as shipments,
    sum(case when c.is_billing_exception then 1 else 0 end) as billing_exceptions,
    avg(case when c.is_billing_exception then 1.0 else 0.0 end) as exception_rate
from {{ ref('int_shipment_costs') }} c
left join {{ ref('stg_anomaly_ground_truth') }} g using (shipment_id)
group by 1
