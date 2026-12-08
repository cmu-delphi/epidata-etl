"""Integration tests for tools/etlkit/pg_copy.py against the local data Postgres.

Two databases on the same server stand in for the source and target profiles.
"""

import math

import psycopg
import pytest
from psycopg import sql
from tools.etlkit.pg_copy import column_mismatches, copy_slice, slice_summary
from tools.etlkit.profiles import Profile, get_conn

TARGET_DB = "etlkit_pg_copy_test"
TABLE = "etlkit_copy_test.versions"
SLICE = "time_value < '2020-03-01'"

CREATE_TABLE = """
    CREATE SCHEMA IF NOT EXISTS etlkit_copy_test;
    DROP TABLE IF EXISTS etlkit_copy_test.versions;
    CREATE TABLE etlkit_copy_test.versions (
        geo_value text NOT NULL,
        time_value date NOT NULL,
        report_ts timestamp NOT NULL,
        value double precision,
        PRIMARY KEY (geo_value, time_value, report_ts)
    );
"""

# The trigger rejects every insert, so a copy that does not disable it fails.
CREATE_REJECTING_TRIGGER = """
    CREATE FUNCTION etlkit_copy_test.reject() RETURNS trigger LANGUAGE plpgsql AS
        $$ BEGIN RAISE EXCEPTION 'trigger ran'; END $$;
    CREATE TRIGGER reject_insert AFTER INSERT ON etlkit_copy_test.versions
        FOR EACH STATEMENT EXECUTE FUNCTION etlkit_copy_test.reject();
"""

# Values whose decimal text has more than 15 significant digits, to catch a lossy copy.
SOURCE_ROWS = [
    ("ca", "2020-02-01", "2020-02-03 07:51:00", 0.1 + 0.2),
    ("ca", "2020-02-01", "2020-02-04 07:51:00", 1e-300),
    ("ny", "2020-02-15", "2020-02-16 19:10:00", math.pi),
    ("ny", "2020-02-16", "2020-02-17 19:10:00", None),
    ("ny", "2020-03-02", "2020-03-03 19:10:00", 7.0),
]


def _insert(conn, rows):
    with conn.cursor() as cur:
        cur.executemany(f"INSERT INTO {TABLE} VALUES (%s, %s, %s, %s)", rows)


def _rows(conn, where="true"):
    with conn.cursor() as cur:
        cur.execute(f"SELECT geo_value, time_value::text, report_ts::text, value FROM {TABLE} WHERE {where} ORDER BY 1, 2, 3")
        return cur.fetchall()


@pytest.fixture
def connections():
    try:
        admin = get_conn(Profile.local)
    except psycopg.OperationalError as error:
        pytest.skip(f"local data Postgres is not available: {error}")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(TARGET_DB)))
        cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(TARGET_DB)))
    source = get_conn(Profile.local)
    target = get_conn(Profile.local, dbname=TARGET_DB)
    try:
        for conn in (source, target):
            with conn.transaction(), conn.cursor() as cur:
                cur.execute(CREATE_TABLE)
        with source.transaction():
            _insert(source, SOURCE_ROWS)
        with target.transaction():
            _insert(target, [
                ("ca", "2020-02-01", "2020-02-03 07:51:00", -1.0),  # in the slice, differs from the source
                ("tx", "2020-02-10", "2020-02-11 00:00:00", 2.0),  # in the slice, absent from the source
                ("tx", "2020-06-01", "2020-06-02 00:00:00", 3.0),  # outside the slice
            ])
            with target.cursor() as cur:
                cur.execute(CREATE_REJECTING_TRIGGER)
        yield source, target
    finally:
        source.rollback()
        with source.transaction(), source.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS etlkit_copy_test CASCADE")
        source.close()
        target.close()
        with admin.cursor() as cur:
            cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(TARGET_DB)))
        admin.close()


def test_copy_replaces_only_the_slice_and_keeps_values_exact(connections):
    source, target = connections

    deleted, summary = copy_slice(source, target, TABLE, SLICE)

    assert deleted == 2
    assert summary.rows == 4
    assert _rows(target, SLICE) == _rows(source, SLICE)
    assert _rows(target, f"NOT ({SLICE})") == [("tx", "2020-06-01", "2020-06-02 00:00:00", 3.0)]
    copied = {row[2]: row[3] for row in _rows(target, SLICE)}
    assert copied["2020-02-03 07:51:00"] == 0.1 + 0.2
    assert copied["2020-02-16 19:10:00"] == math.pi


def test_copy_reenables_the_triggers(connections):
    source, target = connections

    copy_slice(source, target, TABLE, SLICE)

    with target.cursor() as cur:
        cur.execute("SELECT tgenabled FROM pg_trigger WHERE tgname = 'reject_insert'")
        assert cur.fetchone() == ("O",)
    with pytest.raises(psycopg.errors.RaiseException, match="trigger ran"):
        _insert(target, [("wa", "2020-01-01", "2020-01-02 00:00:00", 1.0)])


def test_copy_refuses_a_target_with_a_disabled_trigger(connections):
    source, target = connections
    target.rollback()
    with target.transaction(), target.cursor() as cur:
        cur.execute(f"ALTER TABLE {TABLE} DISABLE TRIGGER reject_insert")

    with pytest.raises(ValueError, match=r"reject_insert \(tgenabled D\)"):
        copy_slice(source, target, TABLE, SLICE)


def test_copy_restores_the_source_connection_settings(connections):
    source, target = connections
    source.rollback()
    before = (source.isolation_level, source.read_only)

    copy_slice(source, target, TABLE, SLICE)

    assert (source.isolation_level, source.read_only) == before


SERIAL_TABLE = "etlkit_copy_test.runs"


def _create_serial_table(conn, ids):
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(f"CREATE TABLE {SERIAL_TABLE} (id bigserial PRIMARY KEY, note text)")
        cur.executemany(f"INSERT INTO {SERIAL_TABLE} (id, note) VALUES (%s, 'explicit')", [(row_id,) for row_id in ids])


def _insert_default_id(conn):
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(f"INSERT INTO {SERIAL_TABLE} (note) VALUES ('default') RETURNING id")
        return cur.fetchone()[0]


def test_copy_moves_the_target_sequence_past_the_copied_ids(connections):
    source, target = connections
    source.rollback()
    target.rollback()
    _create_serial_table(source, [1, 2, 3])
    _create_serial_table(target, [])

    copy_slice(source, target, SERIAL_TABLE, "true")

    assert _insert_default_id(target) == 4


def test_copy_does_not_move_the_target_sequence_backward(connections):
    source, target = connections
    source.rollback()
    target.rollback()
    _create_serial_table(source, [1, 2, 3])
    _create_serial_table(target, [])
    with target.transaction(), target.cursor() as cur:
        cur.execute("SELECT setval(pg_get_serial_sequence(%s, 'id'), 10)", (SERIAL_TABLE,))

    copy_slice(source, target, SERIAL_TABLE, "true")

    assert _insert_default_id(target) == 11


def test_copy_rolls_back_on_a_column_type_mismatch(connections):
    source, target = connections
    target.rollback()
    with target.transaction(), target.cursor() as cur:
        cur.execute(f"ALTER TABLE {TABLE} ALTER COLUMN value TYPE real")
    before = _rows(target)

    with pytest.raises(ValueError, match="value: source double precision, target real"):
        copy_slice(source, target, TABLE, SLICE)

    target.rollback()
    assert _rows(target) == before


def test_summary_detects_a_changed_value(connections):
    source, target = connections
    copy_slice(source, target, TABLE, SLICE)
    columns = ["geo_value", "time_value", "report_ts", "value"]
    with target.transaction(), target.cursor() as cur:
        assert slice_summary(target, TABLE, SLICE, columns) == slice_summary(source, TABLE, SLICE, columns)
        cur.execute(f"ALTER TABLE {TABLE} DISABLE TRIGGER USER")
        cur.execute(f"UPDATE {TABLE} SET value = value + 1e-12 WHERE geo_value = 'ny' AND value IS NOT NULL")
        assert slice_summary(target, TABLE, SLICE, columns) != slice_summary(source, TABLE, SLICE, columns)
        cur.execute(f"ALTER TABLE {TABLE} ENABLE TRIGGER USER")


def test_column_mismatches_reports_missing_and_retyped_columns():
    source = {"a": "integer", "b": "text", "c": "date"}
    target = {"a": "integer", "b": "character varying(255)", "extra": "text"}

    assert column_mismatches(source, target) == [
        "b: source text, target character varying(255)",
        "c: source date, target missing",
    ]
