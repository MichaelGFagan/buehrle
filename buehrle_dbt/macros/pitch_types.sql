{#- The FanGraphs per-pitch columns, unpivoted by the pitch type models. -#}

{#- One entry per tracking system and pitch type: the staging column that holds
    each measure, or none. -#}
{% macro pitch_type_sources(side) %}
    {% set entries = [] %}

    {#- Sports Info Solutions. The fastball columns have their own names. -#}
    {% for code in ['fb', 'sl', 'ct', 'cb', 'ch', 'sf', 'kn', 'xx', 'po'] %}
        {% set tracked = code not in ['xx', 'po'] %}
        {% do entries.append({
            'system': 'sports_info', 'pitch_type': code | upper,
            'usage_pct': 'fastball_pct' if code == 'fb' else code ~ '_pct',
            'velocity': code ~ '_v' if tracked else none,
            'run_value': 'w_' ~ code if tracked else none,
            'run_value_per_100': 'w_' ~ code ~ '_per_c' if tracked else none,
        }) %}
    {% endfor %}

    {% for code in ['fa', 'fc', 'fs', 'fo', 'si', 'sl', 'cu', 'kc', 'ep', 'ch', 'sc', 'kn', 'slo', 'st', 'cuo', 'cv', 'un'] %}
        {% set tracked = code != 'un' %}
        {% do entries.append({
            'system': 'pitchfx', 'pitch_type': code | upper,
            'usage_pct': 'pfx_' ~ code ~ '_pct',
            'velocity': 'pfxv_' ~ code if tracked else none,
            'horizontal_movement': 'pfx_' ~ code ~ '_x' if tracked else none,
            'vertical_movement': 'pfx_' ~ code ~ '_z' if tracked else none,
            'spin_rate': 'pfxsp_' ~ code if tracked else none,
            'arm_angle': 'pfxaa_' ~ code if tracked else none,
            'run_value': 'pfxw_' ~ code if tracked else none,
            'run_value_per_100': 'pfxw_' ~ code ~ '_per_c' if tracked else none,
        }) %}
    {% endfor %}

    {% for code in ['fa', 'fc', 'fs', 'si', 'sl', 'cu', 'cs', 'ch', 'sb', 'kn', 'xx'] %}
        {% do entries.append({
            'system': 'pitch_info', 'pitch_type': code | upper,
            'usage_pct': 'pi_' ~ code ~ '_pct',
            'velocity': 'piv_' ~ code,
            'horizontal_movement': 'pi_' ~ code ~ '_x',
            'vertical_movement': 'pi_' ~ code ~ '_z',
            'run_value': 'piw_' ~ code,
            'run_value_per_100': 'piw_' ~ code ~ '_per_c',
        }) %}
    {% endfor %}

    {#- Model grades, which only pitchers have. They come without usage. -#}
    {% if side == 'pitching' %}
        {% for code in ['ff', 'si', 'fc', 'sl', 'cu', 'kc', 'ch', 'fs', 'fo'] %}
            {% set bot = code != 'fo' %}
            {% do entries.append({
                'system': 'pitch_models', 'pitch_type': code | upper,
                'stuff_plus': 'sp_s_' ~ code,
                'location_plus': 'sp_l_' ~ code,
                'pitching_plus': 'sp_p_' ~ code,
                'pitchingbot_overall': 'pb_o_' ~ code if bot else none,
                'pitchingbot_stuff': 'pb_s_' ~ code if bot else none,
                'pitchingbot_command': 'pb_c_' ~ code if bot else none,
            }) %}
        {% endfor %}
    {% endif %}

    {{ return(entries) }}
{% endmacro %}

{% macro pitch_type_measures(side) %}
    {% set measures = ['usage_pct', 'velocity', 'horizontal_movement', 'vertical_movement', 'spin_rate', 'arm_angle', 'run_value', 'run_value_per_100'] %}
    {% if side == 'pitching' %}
        {% do measures.extend(pitch_type_grades()) %}
    {% endif %}
    {{ return(measures) }}
{% endmacro %}

{% macro pitch_type_grades() %}
    {{ return(['stuff_plus', 'location_plus', 'pitching_plus', 'pitchingbot_overall', 'pitchingbot_stuff', 'pitchingbot_command']) }}
{% endmacro %}

{#- Turn the wide FanGraphs columns into one row per source row, tracking system,
    and pitch type. Blank rows stay, because they count toward usage totals. -#}
{% macro unpivot_pitch_types(side) %}
with

source as (

    select *
    from {{ ref('stg_fangraphs__' ~ side) }}
    where leg = 'REG'
    {% if side == 'batting' %}
        and pa > 0
    {% else %}
        and (ip > 0 or tbf > 0)
    {% endif %}

)

{%- for entry in pitch_type_sources(side) %}
{% if not loop.first %}union all{% endif %}

select
    fangraphs_id,
    season,
    pitches,
    '{{ entry.system }}' as tracking_system,
    '{{ entry.pitch_type }}' as pitch_type
    {%- for measure in pitch_type_measures(side) %}
    , cast({{ entry.get(measure) or 'null' }} as double) as {{ measure }}
    {%- endfor %}
from source
{%- endfor %}
{% endmacro %}

{#- Total the unpivoted rows by `keys` plus tracking system and pitch type.
    With keep_single, a group of one source row keeps its values. Without it,
    the model grades are blank, because they cannot be rebuilt. -#}
{% macro pitch_type_totals(side, relation, keys, keep_single) %}
with

pitch_rows as (

    select
        *,
        pitches * coalesce(usage_pct, 0) as pitches_of_type,
        -- A system covers a source row when it reports any usage on it.
        case
            when count(usage_pct) over (partition by fangraphs_id, season, tracking_system, source_row) > 0
                then pitches
        end as covered_pitches
    from (
        select
            *,
            row_number() over (partition by fangraphs_id, season, tracking_system, pitch_type) as source_row
        from {{ relation }}
    ) as numbered

),

totals as (

    select
        {{ keys | join(', ') }},
        tracking_system,
        pitch_type,
        count(*) as row_count,
        cast(sum(covered_pitches) as bigint) as pitches,
        sum(pitches_of_type) / nullif(sum(covered_pitches), 0) as usage_total,
        {% for measure in ['velocity', 'horizontal_movement', 'vertical_movement', 'spin_rate', 'arm_angle'] %}
        {{ weighted_average(measure, 'pitches_of_type') }} as {{ measure }}_total,
        {% endfor %}
        sum(run_value) as run_value,
        100 * sum(case when pitches_of_type > 0 then run_value end)
            / nullif(sum(case when run_value is not null then pitches_of_type end), 0) as run_value_per_100_total
        {%- for measure in pitch_type_measures(side) %}
        {%- if measure != 'run_value' %}
        , max({{ measure }}) as {{ measure }}_single
        {%- endif %}
        {%- endfor %}
    from pitch_rows
    group by {{ keys | join(', ') }}, tracking_system, pitch_type

),

picked as (

    select
        {{ keys | join(', ') }},
        tracking_system,
        pitch_type,
        pitches
        {%- for measure in pitch_type_measures(side) %}
        {%- if measure == 'run_value' %}
        , run_value
        {%- else %}
        {%- if measure in pitch_type_grades() %}
            {%- set total = 'null' %}
        {%- elif measure == 'usage_pct' %}
            {%- set total = 'usage_total' %}
        {%- else %}
            {%- set total = measure ~ '_total' %}
        {%- endif %}
        {%- if keep_single %}
        , case when row_count = 1 then {{ measure }}_single else {{ total }} end as {{ measure }}
        {%- elif measure in pitch_type_grades() %}
        , cast(null as double) as {{ measure }}
        {%- else %}
        , {{ total }} as {{ measure }}
        {%- endif %}
        {%- endif %}
        {%- endfor %}
    from totals

)
{% endmacro %}

{% macro has_pitch_type_data(side, relation) -%}
    coalesce({{ relation }}.usage_pct, 0) > 0
    {%- if side == 'pitching' %}
        {%- for grade in pitch_type_grades() %}
    or {{ relation }}.{{ grade }} is not null
        {%- endfor %}
    {%- endif %}
{%- endmacro %}
