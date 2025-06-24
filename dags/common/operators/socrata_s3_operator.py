"""operator for pulling socrata data and stashing into s3"""

from collections.abc import Sequence

from airflow.models import BaseOperator

from common.hooks.socrata_hook import SocrataHook
from common.utils.data_loading import list_of_dicts_to_s3_json


class SocrataToS3Operator(BaseOperator):
    template_fields: Sequence[str] = ("s3_key",)

    def __init__(
        self,
        dataset_id,
        s3_key,
        s3_bucket,
        aws_conn_id,
        *args,
        **kwargs,
    ):
        super(SocrataToS3Operator, self).__init__(*args, **kwargs)
        self.dataset_id = dataset_id
        self.s3_key = s3_key
        self.s3_bucket = s3_bucket
        self.aws_conn_id = aws_conn_id

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        # Pull data from Socrata API into list of dicts data, each dict is a
        # row, each key - value pair is column name - value
        socrata_hook = SocrataHook(dataset_id=self.dataset_id)
        data = socrata_hook.get_data()

        if len(data) == 0:
            self.log.info("No data to save")
            return

        list_of_dicts_to_s3_json(data, self.s3_key, self.s3_bucket, self.aws_conn_id, self.log)
