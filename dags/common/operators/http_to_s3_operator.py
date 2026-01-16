"""operator for pulling data from REST API and stashing into s3"""

import csv
import gzip
from typing import Dict, List, Optional, Union

from airflow.providers.http.hooks.http import HttpHook

from dags.common.operators.delphi_s3_transfer_operator import DelphiS3TransferOperator


class HttpToS3Operator(DelphiS3TransferOperator):
    def __init__(
        self,
        http_conn_id,
        endpoint,
        response_type,
        chunk_size=500_000,
        *args,
        **kwargs,
    ):
        """
        Parameters
        ----------
        http_conn_id: airflow connection id
        endpoint: rest api endpoint
        response_type: signals the format of the response;
            not

        Returns
        -------
        None
            Saves the data to S3.
        """
        super(HttpToS3Operator, self).__init__(*args, **kwargs)
        self.http_conn_id = http_conn_id
        self.endpoint = endpoint
        self.response_type = response_type
        self.chunk_size = chunk_size

    def get_data_or_path(self, context) -> Union[List[List], List[Dict]]:  # Airflow requires `context` # noqa: ARG002
        if self.response_type == "csv":
            return self.parse_csv_response()
        elif self.response_type == "parquet":
            return self.parse_parquet_response()
        elif self.response_type == "csv.gz":
            return self.parse_csv_gz_response()
        else:
            raise NotImplementedError()

    def parse_csv_gz_response(self) -> Optional[List[List]]:
        http_hook = HttpHook(http_conn_id=self.http_conn_id, method="GET")
        # TODO deal with chunking if big
        data_list = []
        response = http_hook.run(endpoint=self.endpoint, extra_options={"stream": True})

        with gzip.GzipFile(fileobj=response.raw) as f:
            decoded_lines = [line.decode("utf-8-sig") for line in f if line.decode("utf-8-sig") != ""]
        csv_reader = csv.reader(decoded_lines)
        for row in csv_reader:
            data_list.append(row)
        return data_list

    def parse_csv_response(self) -> Optional[List[List]]:
        http_hook = HttpHook(http_conn_id=self.http_conn_id, method="GET")
        # TODO deal with chunking if big
        data_list = []
        response = http_hook.run(endpoint=self.endpoint, extra_options={"stream": True})
        decoded_lines = [line.decode("utf-8-sig") for line in response.iter_lines() if line.decode("utf-8-sig") != ""]
        csv_reader = csv.reader(decoded_lines)
        for row in csv_reader:
            data_list.append(row)
        return data_list

    def parse_parquet_response(self) -> Optional[List[tuple]]:
        import polars as pl

        http_hook = HttpHook(http_conn_id=self.http_conn_id, method="GET")
        # TODO deal with chunking if big
        response = http_hook.run(endpoint=self.endpoint, extra_options={"stream": True})
        polars_df = pl.read_parquet(response.content)
        data_list = [polars_df.columns]
        for row in polars_df.iter_rows():
            data_list.append(row)
        return data_list
