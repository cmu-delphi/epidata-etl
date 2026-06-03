"""Verify all three geomapping approaches produce numerically identical output.

For each NSSP transform, runs all three crosswalk modes (tract, rollup, long)
and full-outer-joins the results, reporting any row missing on any path or
whose value differs beyond float tolerance.

Run: ``uv run python bench/geomap_verify.py``
"""

from __future__ import annotations

import psycopg2

from tools.bench.geomap_bench import (
    DSN,
    SOURCE,
    TRANSFORMS,
    CROSSWALK_VERSION,
    build_rollups,
    build_long_tables,
    crosswalk_table_and_suffix,
    render_transform,
)


def main() -> None:
    conn = psycopg2.connect(DSN)
    conn.autocommit = True

    build_rollups(conn, CROSSWALK_VERSION)
    build_long_tables(conn, CROSSWALK_VERSION)

    all_ok = True
    with conn.cursor() as cur:
        for t in TRANSFORMS:
            tbls: dict[str, str] = {}
            for mode in ("tract", "rollup", "long"):
                tbl = f"{SOURCE}.{t.to_table}__{mode}"
                tbls[mode] = tbl
                crosswalk_name, sql_suffix = crosswalk_table_and_suffix(t, mode, CROSSWALK_VERSION)
                sql = render_transform(t, crosswalk_name, sql_suffix)
                cur.execute(sql.replace(f"{SOURCE}.{t.to_table}", tbl))

            # Compare rollup and long both against the tract baseline.
            for challenger in ("rollup", "long"):
                cur.execute(f"""
                    SELECT
                      count(*) FILTER (WHERE a.geo_value IS NULL OR b.geo_value IS NULL) AS unmatched,
                      count(*) FILTER (WHERE abs(coalesce(a.val,0) - coalesce(b.val,0))
                                           > 1e-9 * greatest(abs(a.val), abs(b.val), 1)) AS diff,
                      count(*) AS total
                    FROM {tbls["tract"]} a
                    FULL JOIN {tbls[challenger]} b
                      USING (geo_value, time_value, signal)
                """)
                unmatched, diff, total = cur.fetchone()
                ok = unmatched == 0 and diff == 0
                if not ok:
                    all_ok = False
                status = "OK  " if ok else "FAIL"
                print(
                    f"[{status}] tract vs {challenger:<6}  "
                    f"{t.from_code}->{t.geo_res} {t.fill:<4}  "
                    f"rows={total:>7,}  unmatched={unmatched}  value_diffs={diff}"
                )

            for tbl in tbls.values():
                cur.execute(f"DROP TABLE IF EXISTS {tbl}")

    conn.close()
    print("\n" + ("ALL TRANSFORMS IDENTICAL ✔" if all_ok else "DIFFERENCES FOUND ✗"))


if __name__ == "__main__":
    main()
