-- Which of params.report_ts_nominals already have committed rows for this dag + version table.
-- The caller checks that params.audit_table exists first, since EXISTS on a missing table errors.
SELECT DISTINCT pr.report_ts_nominal
FROM versioning.pipeline_runs pr
WHERE pr.dag_name = '{{ params.dag_id }}'
  AND pr.version_table_name = '{{ params.version_table_name }}'
  AND pr.report_ts_nominal IN (
      {%- for ts in params.report_ts_nominals %}TIMESTAMP '{{ ts }}'{{ ", " if not loop.last }}{% endfor -%}
  )
  AND EXISTS (
      SELECT 1 FROM {{ params.audit_table }} a
      WHERE a.pipeline_run_id = pr.pipeline_run_id
  );
