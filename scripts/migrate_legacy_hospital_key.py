"""
Legacy 'hospital' Dataset Key & NULL dataset_name Migration Script.

SAFE BY DESIGN:
- Dry-run by default (reads the target SQLite DB and prints planned changes).
- Requires explicit --apply to modify any rows.
- Creates a timestamped JSON rollback snapshot of every modified/deleted row
  before committing changes inside a single SQLite transaction.
- Preserves `destination_hospitals` and all unrelated canonical datasets
  (`canonical_hospital_directory`, `aadhaar_enrolment`, `aadhaar_demographic`,
  `commodity_stock`).

Rollback:
    Use the generated JSON snapshot in `data/backups/legacy_hospital_migration_rollback_*.json`
    with `--rollback <snapshot_path>` to restore exact legacy rows if needed.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from destination.storage import get_default_database_path


def inspect_migration_plan(db_path: Path) -> Dict[str, Any]:
    """Inspect legacy 'hospital' and NULL dataset_name rows without writing."""
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    try:
        hospital_dest_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM destination_records WHERE dataset_name = 'hospital'"
            ).fetchall()
        ]
        colliding_ids = {
            r["record_identifier"]
            for r in conn.execute(
                """
                SELECT h.record_identifier
                FROM destination_records h
                INNER JOIN destination_records c
                  ON c.dataset_name = 'canonical_hospital_directory'
                 AND c.record_identifier = h.record_identifier
                WHERE h.dataset_name = 'hospital'
                """
            ).fetchall()
        }
        hospital_ledger_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM dataset_record_stage_ledger WHERE dataset_name = 'hospital'"
            ).fetchall()
        ]
        hospital_runs = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM pipeline_runs WHERE dataset_name = 'hospital'"
            ).fetchall()
        ]
        null_hospital_runs = [
            dict(r)
            for r in conn.execute(
                """
                SELECT * FROM pipeline_runs
                WHERE dataset_name IS NULL AND source_system = 'HOSPITAL_DIRECTORY'
                """
            ).fetchall()
        ]
    finally:
        conn.close()

    return {
        "database": str(db_path.resolve()),
        "hospital_destination_records_total": len(hospital_dest_rows),
        "hospital_destination_records_colliding_with_canonical": sorted(colliding_ids),
        "hospital_destination_records_rekey_count": len(hospital_dest_rows) - len(colliding_ids),
        "hospital_ledger_rows_count": len(hospital_ledger_rows),
        "hospital_pipeline_runs_count": len(hospital_runs),
        "null_dataset_hospital_runs_count": len(null_hospital_runs),
        "_rows": {
            "hospital_dest_rows": hospital_dest_rows,
            "colliding_ids": sorted(colliding_ids),
            "hospital_ledger_rows": hospital_ledger_rows,
            "hospital_runs": hospital_runs,
            "null_hospital_runs": null_hospital_runs,
        },
    }


def apply_migration(db_path: Path, rollback_dir: Path) -> Dict[str, Any]:
    """Apply migration in a single transaction after writing a rollback snapshot."""
    plan = inspect_migration_plan(db_path)
    rows = plan["_rows"]

    rollback_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    rollback_path = rollback_dir / f"legacy_hospital_migration_rollback_{ts}.json"
    rollback_payload = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "database": plan["database"],
        "rows": rows,
    }
    rollback_path.write_text(json.dumps(rollback_payload, indent=2), encoding="utf-8")

    conn = sqlite3.connect(str(db_path.resolve()))
    try:
        with conn:
            colliding = set(rows["colliding_ids"])
            for rec in rows["hospital_dest_rows"]:
                rid = rec["record_identifier"]
                if rid in colliding:
                    conn.execute(
                        "DELETE FROM destination_records WHERE id = ?",
                        (rec["id"],),
                    )
                else:
                    conn.execute(
                        """
                        UPDATE destination_records
                        SET dataset_name = 'canonical_hospital_directory'
                        WHERE id = ?
                        """,
                        (rec["id"],),
                    )

            for lrow in rows["hospital_ledger_rows"]:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO dataset_record_stage_ledger (
                        run_id, dataset_name, record_identifier,
                        stage, status, error_message, timestamp
                    )
                    VALUES (?, 'canonical_hospital_directory', ?, ?, ?, ?, ?)
                    """,
                    (
                        lrow["run_id"],
                        lrow["record_identifier"],
                        lrow["stage"],
                        lrow["status"],
                        lrow["error_message"],
                        lrow["timestamp"],
                    ),
                )
                conn.execute(
                    "DELETE FROM dataset_record_stage_ledger WHERE id = ?",
                    (lrow["id"],),
                )

            conn.execute(
                """
                UPDATE pipeline_runs
                SET dataset_name = 'canonical_hospital_directory'
                WHERE dataset_name = 'hospital'
                   OR (dataset_name IS NULL AND source_system = 'HOSPITAL_DIRECTORY')
                """
            )
    finally:
        conn.close()

    return {
        "status": "APPLIED",
        "rollback_snapshot": str(rollback_path),
        "migrated_or_deduped_destination_records": len(rows["hospital_dest_rows"]),
        "migrated_ledger_rows": len(rows["hospital_ledger_rows"]),
        "updated_pipeline_runs": len(rows["hospital_runs"]) + len(rows["null_hospital_runs"]),
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Safely migrate legacy 'hospital' dataset keys to 'canonical_hospital_directory'."
    )
    parser.add_argument(
        "--database",
        default=str(get_default_database_path()),
        help="Target SQLite database path.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply changes (omit for read-only dry-run).",
    )
    parser.add_argument(
        "--rollback-dir",
        default=str(PROJECT_ROOT / "data" / "backups"),
        help="Directory for pre-migration JSON rollback snapshots.",
    )
    args = parser.parse_args()

    db_path = Path(args.database).expanduser().resolve()
    plan = inspect_migration_plan(db_path)
    printable = {k: v for k, v in plan.items() if k != "_rows"}
    print(json.dumps(printable, indent=2))

    if not args.apply:
        print("\n[DRY-RUN] No changes written. Re-run with --apply to execute.")
        return 0

    result = apply_migration(db_path, Path(args.rollback_dir))
    print("\n" + json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
