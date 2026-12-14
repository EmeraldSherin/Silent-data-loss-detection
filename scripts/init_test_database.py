"""
scripts/init_test_database.py
Initializes the isolated testing SQLite database for end-to-end API testing.

Creates all tables, indexes, constraints, and migrations using SQLiteDestinationStorage.
Safeguards prevent modifying or overwriting the production database.
"""

from __future__ import annotations

import argparse
import logging
import sqlite3
import sys
from pathlib import Path

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from destination.storage import (
    SQLiteDestinationStorage,
    get_default_database_path,
    is_test_database,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("init_test_database")


def init_test_database(
    target_path: Path | str | None = None,
    clean_if_exists: bool = False,
) -> Path:
    """
    Initialize an isolated test database with the complete schema.

    Args:
        target_path: Optional custom path. If None, defaults to data/test_destination_lakehouse.db.
        clean_if_exists: If True and target is a test DB, removes existing test DB file first.
                         Will NEVER remove the production database.
    """
    prod_path = get_default_database_path()

    if target_path is None:
        target_path = PROJECT_ROOT / "data" / "test_destination_lakehouse.db"

    resolved_path = Path(target_path).resolve()

    # SAFEGUARD: Never initialize or delete the production database via this script!
    if resolved_path == prod_path:
        raise ValueError(
            f"REFUSING TO RUN: Target path '{resolved_path}' is the production database! "
            f"Test database must be an independent file (e.g. data/test_destination_lakehouse.db)."
        )

    if clean_if_exists and resolved_path.exists():
        logger.info("Cleaning existing test database file at %s", resolved_path)
        resolved_path.unlink()

    resolved_path.parent.mkdir(parents=True, exist_ok=True)

    logger.info("Initializing schema on test database: %s", resolved_path)
    storage = SQLiteDestinationStorage(db_path=resolved_path)

    # Verify tables and indexes
    with sqlite3.connect(str(resolved_path)) as conn:
        cursor = conn.cursor()
        tables = [
            r[0]
            for r in cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name;"
            ).fetchall()
        ]
        indexes = [
            r[0]
            for r in cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%' ORDER BY name;"
            ).fetchall()
        ]

    logger.info("Test database initialized successfully at: %s", resolved_path)
    logger.info("Created tables (%d): %s", len(tables), tables)
    logger.info("Created indexes (%d): %s", len(indexes), indexes)
    logger.info("Is isolated test database: %s", is_test_database(resolved_path))

    return resolved_path


def main():
    parser = argparse.ArgumentParser(
        description="Initialize isolated test SQLite database for end-to-end API testing."
    )
    parser.add_argument(
        "--path",
        "-p",
        type=str,
        default=None,
        help="Custom test database file path (default: data/test_destination_lakehouse.db)",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Reset/recreate the test database file if it already exists",
    )
    args = parser.parse_args()

    try:
        db_path = init_test_database(target_path=args.path, clean_if_exists=args.reset)
        print(f"\n[SUCCESS] Test database ready at: {db_path}")
    except Exception as exc:
        print(f"\n[ERROR] Failed to initialize test database: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
