"""Stdout logging for CLI and Airflow task logs."""

import logging
import sys


def setup_logging(level: int = logging.INFO) -> logging.Logger:
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s — %(message)s",
        stream=sys.stdout,
        force=True,
    )
    return logging.getLogger("fiftystate")
