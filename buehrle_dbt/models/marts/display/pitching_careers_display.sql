select * replace (
    {{ pitching_display_columns() }}
)
from {{ ref('pitching_careers') }}
