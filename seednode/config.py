"""Project paths used by the first-generation engineering interface."""

from __future__ import annotations

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = PROJECT_ROOT / "var"
DEFAULT_DB_PATH = DEFAULT_DATA_DIR / "seednode.db"
DEFAULT_RUNTIME_LOCK_PATH = DEFAULT_DATA_DIR / "node-runtime.lock"
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 5.0
DEFAULT_HEARTBEAT_FAILURE_LIMIT = 3
DEFAULT_STOP_CHECK_INTERVAL_SECONDS = 0.5
DEFAULT_STOP_FAILURE_LIMIT = 3


def default_db_path() -> Path:
    """Return the default SQLite path without creating it."""
    return DEFAULT_DB_PATH


__all__ = [
    "PROJECT_ROOT",
    "DEFAULT_DATA_DIR",
    "DEFAULT_DB_PATH",
    "DEFAULT_RUNTIME_LOCK_PATH",
    "DEFAULT_HEARTBEAT_INTERVAL_SECONDS",
    "DEFAULT_HEARTBEAT_FAILURE_LIMIT",
    "DEFAULT_STOP_CHECK_INTERVAL_SECONDS",
    "DEFAULT_STOP_FAILURE_LIMIT",
    "default_db_path",
]
