"""operator for pulling census data and stashing into s3"""

from typing import Collection

import structlog
from airflow.models import BaseOperator

from dags.common.hooks.census_hook import CensusHook


class CensusOperator(BaseOperator):
    template_fields: Collection[str] = ("s3_key",)

    def __init__(
        self,
        aws_conn_id,
        s3_key,
        census_conn_id,
        dataset_ids,
        geo_level,
        year,
        s3_bucket: str,
        geo_limit="*",
        *args,
        **kwargs,
    ):
        super(CensusOperator, self).__init__(*args, **kwargs)
        self.aws_conn_id = aws_conn_id
        self.s3_key = s3_key
        self.census_conn_id = census_conn_id
        self.dataset_ids = dataset_ids
        self.geo_level = geo_level
        self.geo_limit = geo_limit
        self.year = year
        self.s3_bucket = s3_bucket
        self.logger = structlog.get_logger("census_operator")

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        from dags.common.hooks.s3_hook_delphi import S3HookDelphi

        hook = CensusHook(conn_id=self.census_conn_id)
        full_list = hook.get_acs5_data(self.dataset_ids, self.geo_level, self.year, self.geo_limit)

        s3_hook = S3HookDelphi(aws_conn_id=self.aws_conn_id)
        s3_hook.dict_iterator_to_s3_csv_gz(
            data=full_list,
            key=self.s3_key,
            bucket=self.s3_bucket,
        )
        self.logger.info("Successfully saved raw csv data to S3", s3_key=self.s3_key, s3_bucket=self.s3_bucket)
