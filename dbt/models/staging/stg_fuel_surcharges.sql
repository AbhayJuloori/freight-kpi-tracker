select
    cast(week_start as date) as week_start,
    mode,
    fuel_index,
    surcharge_rate as published_surcharge_rate,
    curve_basis
from {{ source('freight_run', 'fuel_surcharges') }}
