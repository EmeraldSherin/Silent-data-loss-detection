"""
Safe Online SQLite Backup Utility.

Uses sqlite3.Connection.backup() on a read-only source connection so live
production databases can be backed up consistently without mutating the source
or copying partially flushed WAL state.

Usage:
    python scripts/backup_database.py
    python scripts/backup_database.py --source data/destination_lakehouse.db --verify-integrity
"""

from __future__ import annotations

import argparse
import hashlib
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from destination.storage import get_default_database_path


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def backup_sqlite_database(
    source_path: Path,
    output_path: Path,
    verify_integrity: bool = False,
) -> dict:
    """Create a consistent SQLite online backup and verify its integrity."""
    src = Path(source_path).expanduser().resolve()
    dst = Path(output_path).expanduser().resolve()

    if not src.is_file():
        raise FileNotFoundError(f"Source database not found: {src}")
    if src == dst:
        raise ValueError("Backup output path must differ from source database path.")

    dst.parent.mkdir(parents=True, exist_ok=True)

    src_uri = f"file:{src.as_posix()}?mode=ro"
    src_conn = sqlite3.connect(src_uri, uri=True)
    dst_conn = sqlite3.connect(str(dst))
    try:
        src_conn.execute("PRAGMA query_only = ON")
        src_conn.backup(dst_conn)
        check_cmd = "PRAGMA integrity_check" if verify_integrity else "PRAGMA quick_check"
        check_rows = dst_conn.execute(check_cmd).fetchall()
        check_result = [row[0] for row in check_rows]
    finally:
        dst_conn.close()
        src_conn.close()

    if check_result != ["ok"]:
        raise RuntimeError(f"Backup verification failed ({check_cmd}): {check_result}")

    return {
        "source": str(src),
        "backup": str(dst),
        "size_bytes": dst.stat().st_size,
        "sha256": _sha256_file(dst),
        "integrity_check": check_result[0],
        "check_mode": "integrity_check" if verify_integrity else "quick_check",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Create verified SQLite online backup.")
    parser.add_argument(
        "--source",
        default=str(get_default_database_path()),
        help="Source SQLite database path.",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Destination backup file path (defaults to data/backups/<stem>_<timestamp>.db).",
    )
    parser.add_argument(
        "--verify-integrity",
        action="store_true",
        help="Run full PRAGMA integrity_check on the backup instead of PRAGMA quick_check.",
    )
    args = parser.parse_args()

    src = Path(args.source).expanduser().resolve()
    if args.output:
        dst = Path(args.output)
    else:
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        dst = PROJECT_ROOT / "data" / "backups" / f"{src.stem}_backup_{ts}.db"

    summary = backup_sqlite_database(
        source_path=src,
        output_path=dst,
        verify_integrity=args.verify_integrity,
    )
    print(f"[BACKUP OK] {summary['backup']}")
    print(f"  Source        : {summary['source']}")
    print(f"  Size (bytes)  : {summary['size_bytes']:,}")
    print(f"  SHA-256       : {summary['sha256']}")
    print(f"  Check ({summary['check_mode']}) : {summary['integrity_check']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
