import re
from datetime import date

import pytest

from tests.conftest import CONSTS

MIGRATIONS_DIR = CONSTS.SQL_ROOT / "migrations"
BOOTSTRAP = MIGRATIONS_DIR / "2026-11-13_schema_migrations.sql"
NAME_PATTERN = re.compile(r"(\d{4}-\d{2}-\d{2})_[a-z0-9_]+")
MIGRATIONS = sorted(MIGRATIONS_DIR.glob("*.sql"))


def records_itself(path) -> bool:
    insert = re.compile(
        r"INSERT\s+INTO\s+public\.schema_migrations\s*\(\s*name\s*\)\s*VALUES\s*\(\s*'"
        + re.escape(path.stem)
        + r"'\s*\)",
        re.IGNORECASE,
    )
    return insert.search(path.read_text()) is not None


@pytest.mark.parametrize("path", MIGRATIONS, ids=lambda path: path.stem)
def test_name_is_dated(path):
    match = NAME_PATTERN.fullmatch(path.stem)
    assert match, f"{path.name} does not match YYYY-MM-DD_<slug>.sql"
    date.fromisoformat(match.group(1))


@pytest.mark.parametrize(
    "path",
    [path for path in MIGRATIONS if path.stem >= BOOTSTRAP.stem],
    ids=lambda path: path.stem,
)
def test_migration_records_itself(path):
    assert records_itself(path), (
        f"{path.name} must insert '{path.stem}' into public.schema_migrations"
    )


def test_bootstrap_backfills_every_earlier_migration():
    bootstrap_sql = BOOTSTRAP.read_text()
    backfilled = set(re.findall(r"\('([^']+)',\s*NULL\)", bootstrap_sql))
    earlier = {path.stem for path in MIGRATIONS if path.stem < BOOTSTRAP.stem}
    assert backfilled == earlier
