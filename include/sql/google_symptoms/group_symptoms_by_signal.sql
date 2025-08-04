INSERT INTO {{ params.source }}.{{ params.result_table_name }}_{{ ds_nodash }} (
    {% for col in params.base_column_mapping.values() %}
        {{ col }},
    {% endfor %}
    {% for signal in params.signal_mapping.keys() %}
        {{ signal }}{{ ", " if not loop.last else "" }}
    {% endfor %}
) SELECT
    {% for src_col, dest_col in params.base_column_mapping.items() %}
        {{ src_col }} as {{ dest_col }},
    {% endfor %}
    {% for signal, symptoms in params.signal_mapping.items() %}
        (
            {% for symptom in symptoms %}
                coalesce( {{ symptom }}, 0) {{ " + " if not loop.last else "" }}
            {% endfor %}
        ) / {{ symptoms|length }} as {{ signal }}
        {{ ", " if not loop.last else "" }}
    {% endfor %}
FROM {{ params.source }}.{{ params.source_table_name }}_{{ ds_nodash }} as t;