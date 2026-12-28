select * replace (
    {{ batting_display_columns() }},
    {{ display_decimals(['tob_lg', 'tb_lg', 'woba_weighted', 'wrc_plus_weighted'], 1) }},
    {{ display_integers(['woba_weight', 'wrc_plus_weight']) }}
)
from {{ ref('batting_seasons') }}
