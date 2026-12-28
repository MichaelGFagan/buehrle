select * replace (
    {{ batting_display_columns() }}
)
from {{ ref('batting_careers') }}
