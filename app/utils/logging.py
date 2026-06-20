"""
Logging setup — adapted from InboundOutboundApp reference.

- File handler  : TimedRotatingFileHandler, rotates every 30 days, keeps 12 backups
- Console handler: StreamHandler for interactive / scheduler output
- Format        : timestamp | level | logger | message
"""
from __future__ import annotations

import logging
import os
import platform
import sys
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path


_LOG_DIR = Path("logs")
_FMT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
_DATE_FMT = "%Y-%m-%d %H:%M:%S"


def setup_logging(
    app_name: str,
    log_level: str = "INFO",
    rotation_days: int = 30,
    log_dir: Path | None = None,
) -> None:
    """Configure root logger with file + console handlers."""
    log_dir = log_dir or _LOG_DIR
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{app_name}.log"

    level = getattr(logging, log_level.upper(), logging.INFO)
    formatter = logging.Formatter(_FMT, datefmt=_DATE_FMT)

    # File handler — rotates every rotation_days days, keeps 12 old files
    file_handler = TimedRotatingFileHandler(
        filename=str(log_file),
        when="D",          # daily interval
        interval=rotation_days,
        backupCount=12,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)

    root = logging.getLogger()
    root.setLevel(level)
    root.addHandler(file_handler)
    root.addHandler(console_handler)


def log_environment(app_name: str, app_version: str) -> None:
    """Logs runtime environment details on startup (mirrors reference InboundOutboundApp)."""
    logger = logging.getLogger(app_name)
    logger.info("=" * 60)
    logger.info("%-20s %s", "App name:", app_name)
    logger.info("%-20s %s", "App version:", app_version)
    logger.info("%-20s %s", "OS:", platform.platform())
    logger.info("%-20s %s", "Python:", sys.version.split()[0])
    logger.info("%-20s %s", "CWD:", os.getcwd())
    logger.info("%-20s %s", "PID:", os.getpid())
    logger.info("=" * 60)
