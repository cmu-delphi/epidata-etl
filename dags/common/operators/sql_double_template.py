"Execute the jinja parsing twice."

import structlog
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


class SQLExecuteQueryDoubleOperator(SQLExecuteQueryOperator):
    """Literally just SQLExecuteQueryOperator, but it can render params in the sql"""

    def __init__(self, *args, **kwargs):
        if "raw_sql" in kwargs:
            raw_sql = kwargs["raw_sql"]
        else:
            raw_sql = kwargs["sql"]
        kwargs["sql"] = self.render_twice
        super().__init__(*args, **kwargs)
        self.raw_sql = raw_sql

    def render_twice(self, context, jinja_env):
        logger = structlog.get_logger("airflow.task")
        logger.info("SQLDoubleTemplate Params: ", params=context["params"])
        first_pass = context["task"].render_template(self.raw_sql, context, jinja_env)
        return context["task"].render_template(first_pass, context, jinja_env)
