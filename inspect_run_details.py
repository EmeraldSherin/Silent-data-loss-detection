
import sqlite3
from pathlib import Path
from pprint import pprint
from destination.storage import get_database_path

db_path = get_database_path().resolve()
DB = f"file:{db_path.as_posix()}?mode=ro"

conn = sqlite3.connect(DB, uri=True)
conn.row_factory = sqlite3.Row
conn.execute("PRAGMA query_only = ON")


def show(title, query):
    print("\n" + "=" * 90)
    print(title)
    print("=" * 90)

    try:
        rows = conn.execute(query).fetchall()
        if not rows:
            print("No records found.")
        for row in rows:
            pprint(dict(row))
    except Exception as e:
        print("QUERY ERROR:", e)


# 1. Recent legacy runs with missing dataset names
show(
    "RECENT RUNS WITH NULL DATASET NAME",
    """
    SELECT run_id, source_system, status, start_time,
           expected_records_count, extracted_count,
           transformed_count, validated_count,
           sent_count, received_count, persisted_count,
           rejected_count, failed_count, metadata_json
    FROM pipeline_runs
    WHERE dataset_name IS NULL
    ORDER BY start_time DESC
    LIMIT 15
    """
)

# 2. All explicitly named dataset runs
show(
    "DATASET-SPECIFIC PIPELINE RUNS",
    """
    SELECT run_id, dataset_name, source_system, status,
           start_time, expected_records_count,
           extracted_count, transformed_count,
           validated_count, sent_count, received_count,
           persisted_count, rejected_count, failed_count
    FROM pipeline_runs
    WHERE dataset_name IS NOT NULL
    ORDER BY dataset_name, start_time
    """
)

# 3. Stage counts for each individual run
show(
    "STAGE LEDGER COUNTS PER RUN",
    """
    SELECT run_id, dataset_name, stage, status,
           COUNT(*) AS entry_count,
           COUNT(DISTINCT record_identifier) AS unique_records
    FROM dataset_record_stage_ledger
    GROUP BY run_id, dataset_name, stage, status
    ORDER BY dataset_name, run_id, stage
    """
)

# 4. Manifests and their corresponding pipeline runs
show(
    "MANIFEST TO PIPELINE RUN MATCHING",
    """
    SELECT m.manifest_id, m.run_id, m.dataset_name,
           m.expected_records, m.unique_record_ids,
           m.created_at,
           p.dataset_name AS run_dataset_name,
           p.status AS run_status,
           p.start_time AS run_start_time
    FROM transfer_manifests m
    LEFT JOIN pipeline_runs p ON p.run_id = m.run_id
    ORDER BY m.created_at DESC
    LIMIT 40
    """
)

# 5. Identify the two runs responsible for quarantine records
show(
    "QUARANTINE RUN DETAILS",
    """
    SELECT q.run_id, q.error_type,
           COUNT(*) AS quarantine_count,
           p.dataset_name, p.source_system,
           p.status, p.start_time, p.metadata_json
    FROM quarantined_records q
    LEFT JOIN pipeline_runs p ON p.run_id = q.run_id
    GROUP BY q.run_id, q.error_type,
             p.dataset_name, p.source_system,
             p.status, p.start_time, p.metadata_json
    ORDER BY p.start_time
    """
)

conn.close()
print("\nREAD-ONLY RUN INSPECTION COMPLETED.")
