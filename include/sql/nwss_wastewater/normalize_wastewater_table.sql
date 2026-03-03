DROP TABLE IF EXISTS {{ params.source }}.{{ params.to_table_name }};
CREATE TABLE IF NOT EXISTS {{ params.source }}.{{ params.to_table_name }} AS
SELECT {% for key in params.columns.keys() %}
            {% if not loop.last %}{{ key }},
            {% else %}{{ key }}
            {% endif %}
       {% endfor %}
from {{ params.source }}.{{ params.from_table_name }}