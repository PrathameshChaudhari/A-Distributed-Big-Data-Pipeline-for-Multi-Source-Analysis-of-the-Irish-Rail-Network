"""
logger.py - Centralised logging setup
"""

import logging
import os
from datetime import datetime
from config.config import LOG_DIR, LOG_LEVEL, LOG_FORMAT


def get_logger(name: str) -> logging.Logger:
    """
    Returns a named logger writing to both console and a dated log file.

    Args:
        name: Module/component name used as logger identifier.

    Returns:
        Configured logging.Logger instance.
    """
    os.makedirs(LOG_DIR, exist_ok=True)

    logger = logging.getLogger(name)
    if logger.handlers:          # avoid duplicate handlers on re-import
        return logger

    logger.setLevel(getattr(logging, LOG_LEVEL.upper(), logging.INFO))

    fmt = logging.Formatter(LOG_FORMAT)

    # Console handler
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    # File handler – one file per day
    log_file = os.path.join(LOG_DIR, f"{datetime.now():%Y-%m-%d}_pipeline.log")
    fh = logging.FileHandler(log_file)
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger
