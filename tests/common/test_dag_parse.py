"""Parse every DAG the way CI's `astro dev parse` does.

Mirrors the Astro integrity test's `os.getenv` patch: a variable read with no default comes
back as a MOCKED_<KEY>_VALUE string, so a schedule or config lookup that forgets an explicit
default fails here the same way it fails in CI.
"""

import os
import warnings
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"

_missing = object()


def _astro_getenv(key, default=_missing):
    value = os.environ.get(key)
    if value:
        return value
    if default is not _missing:
        return default
    return f"MOCKED_{key.upper()}_VALUE"


def test_all_dags_import(monkeypatch):
    monkeypatch.setattr(os, "getenv", _astro_getenv)
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    from airflow.models import DagBag

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        bag = DagBag(dag_folder=str(DAGS_DIR))

    if bag.import_errors:
        report = "\n\n".join(f"{path}\n{err.strip()}" for path, err in bag.import_errors.items())
        pytest.fail(f"{len(bag.import_errors)} DAG file(s) failed to import:\n\n{report}")
    assert len(bag.dags) > 50, f"only {len(bag.dags)} DAGs parsed; is the dags folder path right?"
