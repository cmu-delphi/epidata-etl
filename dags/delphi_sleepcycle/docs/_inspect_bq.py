"""Ad-hoc BigQuery introspection for the sleepcycle source.

Handy for re-checking the source without a local `bq`/`gcloud` setup: table
schema/partitioning/volume, every table+column in the dataset, and the value
range of the measures (units, nulls). Connections in Airflow 3 only resolve
inside a task context, so this is a small DAG run via `dag.test()`:

    docker exec "$(just _cid dag-processor)" python \
        /usr/local/airflow/dags/delphi_sleepcycle/docs/_inspect_bq.py

It must be instantiated at module level (bottom) so the dag-processor serializes
it -- `dag.test()` requires a serialized DAG. That also means it shows up in the
UI as a manual-only (`schedule=None`) DAG. Read-only. Point it elsewhere by
editing the constants below.
"""

from datetime import datetime

from airflow.sdk import dag, task

GCP_CONN_ID = "gcp_conn_default"
PROJECT = "sleeplabels"
DATASET = "cmu_delphi"
TABLE = "county_daily"
DATE_COL = "date"
# Measures to profile value ranges for (units / nulls / outliers).
MEASURE_COLS = ["pct_cough_2_plus", "avg_cough"]


def _client():
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

    return BigQueryHook(gcp_conn_id=GCP_CONN_ID, use_legacy_sql=False).get_client()


@dag(dag_id="_inspect_bq_adhoc", start_date=datetime(2025, 1, 1), schedule=None, catchup=False, tags=["dev"])
def _inspect_bq():
    @task
    def table_schema():
        table = _client().get_table(f"{PROJECT}.{DATASET}.{TABLE}")
        print(f"=== {PROJECT}.{DATASET}.{TABLE} ===")
        print(f"num_rows: {table.num_rows:,}")
        print(f"size: {table.num_bytes / 1e9:.2f} GB")
        print(f"time_partitioning: {table.time_partitioning}")
        print(f"clustering_fields: {table.clustering_fields}")
        print("--- schema ---")
        for f in table.schema:
            print(f"  {f.name:40s} {f.field_type:12s} {f.mode}")

        # `rows` is a reserved keyword in BigQuery Standard SQL -- alias as n_rows.
        q = f"""
        SELECT MIN(`{DATE_COL}`) AS min_date, MAX(`{DATE_COL}`) AS max_date,
               COUNT(*) AS n_rows, COUNT(DISTINCT `{DATE_COL}`) AS n_days
        FROM `{PROJECT}.{DATASET}.{TABLE}`
        """
        print("--- date span / volume ---")
        for r in _client().query(q).result():
            print(f"  min_date: {r.min_date}  max_date: {r.max_date}")
            print(f"  rows: {r.n_rows:,}  days: {r.n_days:,}  rows/day: {r.n_rows / r.n_days:,.0f}")

    @task
    def dataset_columns():
        """Every table + column in the dataset (locating a measure, comparing tables)."""
        q = f"""
        SELECT table_name, column_name, data_type
        FROM `{PROJECT}.{DATASET}.INFORMATION_SCHEMA.COLUMNS`
        ORDER BY table_name, ordinal_position
        """
        print(f"=== {PROJECT}.{DATASET} columns ===")
        for r in _client().query(q).result():
            print(f"  {r.table_name:30s} {r.column_name:40s} {r.data_type}")

    @task
    def measure_ranges():
        """Value range / units / nulls for each measure (e.g. [0,1] vs [0,100])."""
        client = _client()
        print(f"=== measure ranges in {TABLE} ===")
        for col in MEASURE_COLS:
            q = f"""
            SELECT MIN(`{col}`) AS lo, MAX(`{col}`) AS hi, AVG(`{col}`) AS mean,
                   APPROX_QUANTILES(`{col}`, 4) AS quartiles,
                   COUNTIF(`{col}` IS NULL) AS n_nulls
            FROM `{PROJECT}.{DATASET}.{TABLE}`
            """
            for r in client.query(q).result():
                print(f"  {col}: min={r.lo} mean={r.mean:.4f} max={r.hi} "
                      f"quartiles={list(r.quartiles)} nulls={r.n_nulls:,}")

    table_schema()
    dataset_columns()
    measure_ranges()


# Module-level instantiation required for dag.test() (serialized-DAG dependency).
_inspect_bq()

if __name__ == "__main__":
    _inspect_bq().test()
