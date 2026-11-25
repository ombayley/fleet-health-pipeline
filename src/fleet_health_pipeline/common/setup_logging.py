#!/usr/bin/env python3
"""Logging setup shared by every pipeline step.

Author: O. Bayley
"""

import logging
import os

from fleet_health_pipeline.common.config import Config


def setup_logging() -> None:
    """Log to stderr and ``logs/pipeline.log``; level from ``LOG_LEVEL`` (default INFO)."""
    log_dir = Config().log_dir
    log_dir.mkdir(exist_ok=True)
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(log_dir / "pipeline.log")],
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)  # the Python-JVM bridge is chatty at INFO
