"""
Database Migration Script:
Safely migrate dataset identifier from 'canonical_hospital' to 'canonical_hospital_directory'
in destination SQLite database (data/destination_lakehouse.db).

Preserves:
- All tables, columns, rows, and relationships
- Zero record loss or resetting
"""

import os
import sqlite3
import sys
from pathlib import Path


def migrate_database(db_path: Path):
    if not db_path.exists():
        print(f"Database not found at {db_path}. Nothing to migrate.")
        return

    print(f"Connecting to {db_path}...")
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        cursor.execute("BEGIN TRANSACTION;")

        # 1. pipeline_runs dataset_name
        cursor.execute(
            "UPDATE pipeline_runs SET dataset_name = 'canonical_hospital_directory' WHERE dataset_name = 'canonical_hospital';"
        )
        runs_updated = cursor.rowcount

        # 2. pipeline_runs metadata_json
        cursor.execute(
            "UPDATE pipeline_runs SET metadata_json = replace(metadata_json, '\"canonical_hospital\"', '\"canonical_hospital_directory\"') WHERE metadata_json LIKE '%canonical_hospital%';"
        )
        meta_updated = cursor.rowcount

        # 3. transfer_manifests
        cursor.execute(
            "UPDATE transfer_manifests SET dataset_name = 'canonical_hospital_directory' WHERE dataset_name = 'canonical_hospital';"
        )
        manifests_updated = cursor.rowcount

        # 4. reconciliation_ledger
        cursor.execute(
            "UPDATE reconciliation_ledger SET reconciliation_json = replace(reconciliation_json, '\"canonical_hospital\"', '\"canonical_hospital_directory\"') WHERE reconciliation_json LIKE '%canonical_hospital%';"
        )
        reconcile_updated = cursor.rowcount

        # 5. destination_records
        cursor.execute(
            "UPDATE destination_records SET dataset_name = 'canonical_hospital_directory' WHERE dataset_name = 'canonical_hospital';"
        )
        records_updated = cursor.rowcount

        # 6. dataset_record_stage_ledger
        cursor.execute(
            "UPDATE dataset_record_stage_ledger SET dataset_name = 'canonical_hospital_directory' WHERE dataset_name = 'canonical_hospital';"
        )
        ledger_updated = cursor.rowcount

        conn.commit()
        print("Migration committed successfully:")
        print(f"  - pipeline_runs (dataset_name): {runs_updated} rows")
        print(f"  - pipeline_runs (metadata_json): {meta_updated} rows")
        print(f"  - transfer_manifests: {manifests_updated} rows")
        print(f"  - reconciliation_ledger: {reconcile_updated} rows")
        print(f"  - destination_records: {records_updated} rows")
        print(f"  - dataset_record_stage_ledger: {ledger_updated} rows")

    except Exception as exc:
        conn.rollback()
        print(f"Migration failed and was rolled back: {exc}", file=sys.stderr)
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    project_root = Path(__file__).resolve().parent.parent
    db_file = project_root / "data" / "destination_lakehouse.db"
    migrate_database(db_file)
