{#- Helpers for the expansion columns of the player marts. Each column is listed
    once, in batting_columns.sql or pitching_columns.sql, as
    [name, rule, arguments...]. The rule says how to build a total row:

      count             add up whole numbers
      sum               add up run values, wins, and other decimals
      max               largest value
      blank             cannot be rebuilt, so total rows are blank
      wavg, weight      average weighted by the weight expression
      ratio, top, bottom  sum(top) / sum(bottom), over rows that have both
      expr, sql         any other aggregate

    With keep_single, a group of one row keeps its value as it is. Every macro
    writes a leading comma, so put it after the last column of a select. -#}

{% macro total_columns(columns, keep_single=false) -%}
    {%- for column in columns %}
    {%- set name = column[0] %}
    {%- set rule = column[1] %}
    {%- if rule == 'count' %}
    , cast(sum({{ name }}) as bigint) as {{ name }}
    {%- elif rule in ['sum', 'max'] %}
    , {{ rule }}({{ name }}) as {{ name }}
    {%- else %}
    {%- if rule == 'blank' %}
        {%- set total = 'null' %}
    {%- elif rule == 'wavg' %}
        {%- set total = weighted_average(name, column[2]) %}
    {%- elif rule == 'ratio' %}
        {%- set both = '(' ~ column[2] ~ ') is not null and (' ~ column[3] ~ ') is not null' %}
        {%- set total = 'sum(case when ' ~ both ~ ' then ' ~ column[2] ~ ' end) / nullif(sum(case when ' ~ both ~ ' then ' ~ column[3] ~ ' end), 0)' %}
    {%- else %}
        {%- set total = column[2] %}
    {%- endif %}
    {%- if keep_single %}
    , case when count(*) = 1 then max({{ name }}) else {{ total }} end as {{ name }}
    {%- elif rule == 'blank' %}
    , cast(null as double) as {{ name }}
    {%- else %}
    , {{ total }} as {{ name }}
    {%- endif %}
    {%- endif %}
    {%- endfor %}
{%- endmacro %}

{#- The column names, each with an optional table prefix. -#}
{% macro column_names(columns, prefix='') -%}
    {%- for column in columns %}
    , {{ prefix }}{{ column[0] }}
    {%- endfor %}
{%- endmacro %}

{#- Every column, read from `alias` under its own name unless `sources` gives an
    expression for it. -#}
{% macro source_columns(columns, sources, alias) -%}
    {%- for column in columns %}
    , {{ sources.get(column[0], alias ~ '.' ~ column[0]) }} as {{ column[0] }}
    {%- endfor %}
{%- endmacro %}

{#- Only the columns that `sources` renames or computes. For use after `select *`. -#}
{% macro renamed_columns(sources) -%}
    {%- for name, expression in sources.items() %}
    , {{ expression }} as {{ name }}
    {%- endfor %}
{%- endmacro %}
