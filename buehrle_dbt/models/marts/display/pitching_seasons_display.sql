select * replace (
    {{ pitching_display_columns() }},
    {{ display_decimals(['er_lg', 'fip_weighted', 'fip_weight'], 1) }}
)
from {{ ref('pitching_seasons') }}
