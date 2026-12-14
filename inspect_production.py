
import sqlite3
import json
from pathlib import Path
from destination.storage import get_database_path

db_path = get_database_path().resolve()
DB = f"file:{db_path.as_posix()}?mode=ro"

conn = sqlite3.connect(DB, uri=True)
conn.row_factory = sqlite3.Row
conn.execute("PRAGMA query_only = ON")

def show(title, query):
    print(f"\n{'=' * 75}")
    print(title)
    print("=" * 75)
    try:
        rows = conn.execute(query).fetchall()
        if not rows:
            print("No records found.")
            return
        for row in rows:
            print(dict(row))
    except Exception as e:
        print("QUERY ERROR:", e)

# 1. Actual destination records by dataset
show(
    "DESTINATION RECORDS BY DATASET",
    """
    SELECT dataset_name, COUNT(*) AS record_count,
           COUNT(DISTINCT record_identifier) AS unique_ids
    FROM destination_records
    GROUP BY dataset_name
    ORDER BY dataset_name
    """
)

# 2. Pipeline run distribution
show(
    "PIPELINE RUNS BY DATASET, SOURCE AND STATUS",
    """
    SELECT dataset_name, source_system, status,
           COUNT(*) AS run_count,
           MIN(start_time) AS first_run,
           MAX(start_time) AS latest_run
    FROM pipeline_runs
    GROUP BY dataset_name, source_system, status
    ORDER BY dataset_name, source_system, status
    """
)

# 3. Latest pipeline runs
show(
    "LATEST 20 PIPELINE RUNS",
    """
    SELECT run_id, dataset_name, source_system, status,
           expected_records_count, extracted_count,
           transformed_count, validated_count,
           rejected_count, sent_count, received_count,
           persisted_count, failed_count, start_time
    FROM pipeline_runs
    ORDER BY start_time DESC
    LIMIT 20
    """
)

# 4. Quality profiles by dataset
show(
    "QUALITY PROFILE SUMMARY",
    """
    SELECT dataset_name, COUNT(*) AS profile_count,
           MIN(data_quality_index) AS min_dqi,
           MAX(data_quality_index) AS max_dqi,
           AVG(data_quality_index) AS avg_dqi,
           MAX(created_at) AS latest_profile
    FROM quality_profiles
    GROUP BY dataset_name
    ORDER BY dataset_name
    """
)

# 5. Quarantine categories, associated with dataset through run_id
show(
    "QUARANTINE ERROR TYPES BY DATASET",
    """
    SELECT p.dataset_name, q.error_type,
           COUNT(*) AS error_count,
           COUNT(DISTINCT q.run_id) AS affected_runs
    FROM quarantined_records q
    LEFT JOIN pipeline_runs p ON p.run_id = q.run_id
    GROUP BY p.dataset_name, q.error_type
    ORDER BY p.dataset_name, error_count DESC
    """
)

# 6. Stage ledger distribution
show(
    "DATASET STAGE LEDGER COUNTS",
    """
    SELECT dataset_name, stage, status,
           COUNT(*) AS entry_count,
           COUNT(DISTINCT run_id) AS run_count
    FROM dataset_record_stage_ledger
    GROUP BY dataset_name, stage, status
    ORDER BY dataset_name, stage, status
    """
)

# 7. Transfer manifests
show(
    "TRANSFER MANIFESTS BY DATASET",
    """
    SELECT dataset_name, COUNT(*) AS manifest_count,
           MIN(expected_records) AS min_expected,
           MAX(expected_records) AS max_expected,
           MAX(created_at) AS latest_manifest
    FROM transfer_manifests
    GROUP BY dataset_name
    ORDER BY dataset_name
    """
)

# 8. Hospital-specific legacy table
show(
    "LEGACY HOSPITAL TABLE",
    """
    SELECT COUNT(*) AS hospital_records,
           COUNT(DISTINCT record_id) AS unique_hospital_ids
    FROM destination_hospitals
    """
)

conn.close()
print("\nREAD-ONLY DIAGNOSTIC COMPLETED.")
