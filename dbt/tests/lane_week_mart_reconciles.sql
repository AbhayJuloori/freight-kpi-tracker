-- the lane-week mart keeps every shipment and every billed dollar
select 1
from (select sum(shipments) as n, sum(billed_cost) as cost from {{ ref('mart_lane_week_kpis') }}) m,
     (select count(*) as n, sum(total_cost) as cost from {{ ref('stg_shipments') }}) s
where m.n <> s.n or abs(m.cost - s.cost) > 0.01
