{#- Fixed formats for the *_display views. Decimal types always show the same number
    of places and still sort as numbers. Undefined values (NaN, infinity) come out NULL. Use inside `select * replace (...)`. -#}

{% macro display_decimals(columns, places) -%}
    {%- for column in columns %}
    try_cast({{ column }} as decimal(18, {{ places }})) as {{ column }}
    {%- if not loop.last %},{% endif %}
    {%- endfor %}
{%- endmacro %}

{% macro display_integers(columns) -%}
    {%- for column in columns %}
    try_cast(round({{ column }}) as bigint) as {{ column }}
    {%- if not loop.last %},{% endif %}
    {%- endfor %}
{%- endmacro %}

{% macro batting_display_columns() -%}
    {{ display_decimals(['avg', 'obp', 'slg', 'ops', 'woba'], 3) }},
    {{ display_integers(['ops_plus', 'wrc_plus']) }},
    {{ display_decimals(['bwar', 'fwar'], 1) }}
{%- endmacro %}

{% macro pitching_display_columns() -%}
    {{ display_decimals(['win_pct'], 3) }},
    {{ display_decimals(['era', 'fip', 'whip', 'k_bb'], 2) }},
    {{ display_decimals(['ip', 'h_9', 'hr_9', 'bb_9', 'k_9', 'bwar', 'fwar'], 1) }},
    {{ display_integers(['era_plus']) }}
{%- endmacro %}
