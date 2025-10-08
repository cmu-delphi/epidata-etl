CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.table_name }} (
    {% for key, value in params.key_cols.items() %}
        {{ key }} {{ value }},
    {% endfor %}
    {{ params.smoothed_col }} float
);