"""Compare two sleepcycle CSV.gz dumps in MinIO via DuckDB — stats only, no values."""

import duckdb

F1 = "s3://localdev/sleepcycle/20260624/sleepcycle_20260624T232915.csv.gz"
F2 = "s3://localdev/sleepcycle/20260624/sleepcycle_20260624T233056.csv.gz"

con = duckdb.connect()
con.execute("""
    INSTALL httpfs; LOAD httpfs;
    SET s3_endpoint='localhost:9000';
    SET s3_access_key_id='localdev';
    SET s3_secret_access_key='localdev4321!';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
""")


def describe(label, path):
    con.execute(f"CREATE OR REPLACE TEMP VIEW {label} AS SELECT * FROM read_csv_auto('{path}')")
    rows = con.execute(f"SELECT count(*) FROM {label}").fetchone()[0]
    cols = con.execute(f"DESCRIBE {label}").fetchdf()
    return rows, cols


print("=== File 1 ===", F1)
r1, c1 = describe("f1", F1)
print("rows:", r1, "cols:", len(c1))

print("\n=== File 2 ===", F2)
r2, c2 = describe("f2", F2)
print("rows:", r2, "cols:", len(c2))

print("\n=== Row count diff ===")
print(f"f1={r1}  f2={r2}  delta={r2 - r1}")

print("\n=== Schema comparison ===")
s1 = dict(zip(c1.column_name, c1.column_type))
s2 = dict(zip(c2.column_name, c2.column_type))
print("cols only in f1:", set(s1) - set(s2))
print("cols only in f2:", set(s2) - set(s1))
print("type mismatches:", {k: (s1[k], s2[k]) for k in set(s1) & set(s2) if s1[k] != s2[k]})

# Per-column stats (no raw values: only counts/distinct/null) for shared columns.
shared = [k for k in s1 if k in s2]
print("\n=== Per-column null & distinct counts (f1 vs f2) ===")
print(f"{'column':30} {'nulls_f1':>10} {'nulls_f2':>10} {'ndv_f1':>10} {'ndv_f2':>10}")
for col in shared:
    q = f"""
      SELECT
        (SELECT count(*) - count("{col}") FROM f1) AS nulls_f1,
        (SELECT count(*) - count("{col}") FROM f2) AS nulls_f2,
        (SELECT count(DISTINCT "{col}") FROM f1) AS ndv_f1,
        (SELECT count(DISTINCT "{col}") FROM f2) AS ndv_f2
    """
    n1, n2, d1, d2 = con.execute(q).fetchone()
    flag = "  <-- DIFF" if (n1, d1) != (n2, d2) else ""
    print(f"{col:30} {n1:>10} {n2:>10} {d1:>10} {d2:>10}{flag}")

# Set-level row overlap using a content hash of the whole row (no values printed).
print("\n=== Row-set overlap (hash of full row) ===")
overlap = con.execute("""
    WITH h1 AS (SELECT md5(f1::VARCHAR) AS h FROM f1),
         h2 AS (SELECT md5(f2::VARCHAR) AS h FROM f2)
    SELECT
      (SELECT count(*) FROM h1) AS n1,
      (SELECT count(*) FROM h2) AS n2,
      (SELECT count(*) FROM (SELECT h FROM h1 INTERSECT SELECT h FROM h2)) AS shared,
      (SELECT count(*) FROM (SELECT h FROM h1 EXCEPT SELECT h FROM h2)) AS only_f1,
      (SELECT count(*) FROM (SELECT h FROM h2 EXCEPT SELECT h FROM h1)) AS only_f2
""").fetchone()
print(f"f1 rows={overlap[0]}  f2 rows={overlap[1]}")
print(f"identical rows in both={overlap[2]}  only in f1={overlap[3]}  only in f2={overlap[4]}")

# === Pipeline-faithful comparison ===========================================
# The block above uses read_csv_auto, which type-infers each file independently
# and so papers over serialization differences ("05043" vs 05043, 0 vs 0.0,
# empty vs explicit). The real pipeline never auto-infers: S3ToPostgresOperator
# loads with schema_types=None, which COPYs every column into a TEXT table
# (postgres_hook_delphi.write_csv_text_to_postgres), and normalize_sleepcycle_table.sql
# then casts on the way out. To prove DuckDB's verdict matches the pipeline we
# replay that exact path: read all-VARCHAR (== the TEXT load) and apply the
# normalize expressions, then hash the resulting count rows. No values printed.
print("\n=== Pipeline-faithful row-set overlap (all-TEXT load + normalize casts) ===")


def normalize_view(label, path):
    # all_varchar mirrors the COPY-into-TEXT load; the SELECT mirrors
    # normalize_sleepcycle_table.sql (LPAD FIPS, pct/100*n numerator + n denominator,
    # drop rows with no positive user_count). Emits long count rows.
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW {label}_norm AS
        WITH src AS (SELECT * FROM read_csv_auto('{path}', all_varchar=true))
        SELECT "date"::date AS time_value,
               lpad("county_geoid", 5, '0') AS geo_value, measure, value
        FROM src
        CROSS JOIN LATERAL (VALUES
            ('pct_cough_2_plus', ("pct_cough_2_plus"::double / 100.0) * "user_count"::double),
            ('user_count',       "user_count"::double)
        ) AS v(measure, value)
        WHERE "user_count" IS NOT NULL AND "user_count"::int > 0
    """)


normalize_view("f1", F1)
normalize_view("f2", F2)
norm = con.execute("""
    WITH h1 AS (SELECT md5(f1_norm::VARCHAR) AS h FROM f1_norm),
         h2 AS (SELECT md5(f2_norm::VARCHAR) AS h FROM f2_norm)
    SELECT
      (SELECT count(*) FROM h1),
      (SELECT count(*) FROM h2),
      (SELECT count(*) FROM (SELECT h FROM h1 INTERSECT SELECT h FROM h2)),
      (SELECT count(*) FROM (SELECT h FROM h1 EXCEPT SELECT h FROM h2)),
      (SELECT count(*) FROM (SELECT h FROM h2 EXCEPT SELECT h FROM h1))
""").fetchone()
print(f"f1 count-rows={norm[0]}  f2 count-rows={norm[1]}")
print(f"identical={norm[2]}  only_f1={norm[3]}  only_f2={norm[4]}")
print("-> identical means the loader change is invisible to the pipeline; any "
      "noise difference is the epsilon change, not the Arrow CSV format.")
