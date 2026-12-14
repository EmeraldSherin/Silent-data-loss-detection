"""
conftest.py
Shared test fixtures, database isolators, and synthetic data generators
for Silent Data Pipeline Failure Detection test suite.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
from typing import Any, Dict, List
import pytest

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def init_test_database_schema(db_path: Path | str) -> None:
    """Pre-initialize base SQLite schema on a temporary database before SQLiteDestinationStorage.init_db() runs.

    This prevents OperationalError: no such table: pipeline_runs on fresh databases.
    """
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    try:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS pipeline_runs (
            run_id TEXT PRIMARY KEY,
            source_system TEXT NOT NULL,
            status TEXT NOT NULL,
            start_time TEXT NOT NULL,
            end_time TEXT,
            expected_records_count INTEGER DEFAULT 0,
            extracted_count INTEGER DEFAULT 0,
            transformed_count INTEGER DEFAULT 0,
            validated_count INTEGER DEFAULT 0,
            sent_count INTEGER DEFAULT 0,
            received_count INTEGER DEFAULT 0,
            persisted_count INTEGER DEFAULT 0,
            rejected_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0,
            metadata_json TEXT,
            dataset_name TEXT
        );

        CREATE TABLE IF NOT EXISTS transfer_manifests (
            manifest_id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            source_system TEXT NOT NULL,
            dataset_name TEXT NOT NULL,
            schema_version TEXT NOT NULL,
            expected_records INTEGER NOT NULL,
            unique_record_ids INTEGER NOT NULL,
            sha256_checksum TEXT,
            columns_json TEXT,
            created_at TEXT NOT NULL,
            FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS destination_hospitals (
            record_id INTEGER PRIMARY KEY,
            source_system TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_name TEXT NOT NULL,
            state TEXT NOT NULL,
            district TEXT,
            subdistrict TEXT,
            category TEXT,
            care_type TEXT,
            coordinates TEXT,
            pincode REAL,
            beds REAL,
            doctors REAL,
            emergency_service TEXT,
            schema_version TEXT,
            last_updated_run_id TEXT NOT NULL,
            persisted_at TEXT NOT NULL,
            FOREIGN KEY (last_updated_run_id) REFERENCES pipeline_runs(run_id)
        );

        CREATE TABLE IF NOT EXISTS record_stage_ledger (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            record_id INTEGER NOT NULL,
            stage TEXT NOT NULL,
            status TEXT NOT NULL,
            error_message TEXT,
            timestamp TEXT NOT NULL,
            UNIQUE(run_id, record_id, stage),
            FOREIGN KEY(run_id) REFERENCES pipeline_runs(run_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS quarantined_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            record_identifier TEXT,
            raw_record_json TEXT NOT NULL,
            error_type TEXT NOT NULL,
            error_message TEXT NOT NULL,
            stage TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS reconciliation_ledger (
            run_id TEXT PRIMARY KEY,
            reconciled_at TEXT NOT NULL,
            expected_count INTEGER,
            sent_count INTEGER,
            received_count INTEGER,
            persisted_count INTEGER,
            missing_count INTEGER,
            unexpected_count INTEGER,
            duplicate_count INTEGER,
            missing_ids_sample TEXT,
            discrepancy_detected INTEGER,
            reconciliation_json TEXT,
            FOREIGN KEY (run_id) REFERENCES pipeline_runs(run_id) ON DELETE CASCADE
        );
        """)
        conn.commit()
    finally:
        conn.close()


@pytest.fixture
def temp_db(tmp_path: Path):
    """Provide a fresh, isolated SQLiteDestinationStorage instance."""

    from destination.storage import SQLiteDestinationStorage

    db_file = tmp_path / "test_isolated_lakehouse.db"

    # Storage must initialize the empty database itself.
    return SQLiteDestinationStorage(db_path=db_file)


@pytest.fixture
def temp_storage(temp_db):
    """Alias for temp_db for backwards compatibility with existing tests."""
    return temp_db


# ---------------------------------------------------------------------------
# Synthetic Dataset Fixtures for All 4 Supported Datasets
# ---------------------------------------------------------------------------

@pytest.fixture
def sample_hospital_records() -> List[Dict[str, Any]]:
    return [
        {
            "record_id": 101,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_type": "HOSPITAL",
            "entity_name": "District Civil Hospital",
            "state": "Karnataka",
            "district": "Bengaluru Urban",
            "subdistrict": "Bengaluru North",
            "category": "District Hospital",
            "care_type": "Secondary",
            "coordinates": "12.9716, 77.5946",
            "pincode": 560001.0,
            "beds": 250.0,
            "doctors": 15.0,
            "emergency_service": "Yes",
            "schema_version": "1.0.0",
        },
        {
            "record_id": 102,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_type": "HOSPITAL",
            "entity_name": "Community Health Center",
            "state": "Karnataka",
            "district": "Bengaluru Urban",
            "subdistrict": "Yelahanka",
            "category": "CHC",
            "care_type": "Primary",
            "coordinates": "13.1007, 77.5963",
            "pincode": 560064.0,
            "beds": 60.0,
            "doctors": 6.0,
            "emergency_service": "Yes",
            "schema_version": "1.0.0",
        },
    ]


@pytest.fixture
def sample_enrolment_records() -> List[Dict[str, Any]]:
    return [
        {
            "source_row_number": 1,
            "source_system": "UIDAI_API",
            "entity_type": "AADHAAR_ENROLMENT",
            "schema_version": "1.0.0",
            "date": "2025-01-15",
            "state": "Karnataka",
            "district": "Bengaluru Urban",
            "pincode": 560001,
            "enrolment_age_0_5": 12,
            "enrolment_age_5_17": 34,
            "enrolment_age_18_plus": 89,
            "total_enrolments": 135,
        },
        {
            "source_row_number": 2,
            "source_system": "UIDAI_API",
            "entity_type": "AADHAAR_ENROLMENT",
            "schema_version": "1.0.0",
            "date": "2025-01-15",
            "state": "Maharashtra",
            "district": "Pune",
            "pincode": 411001,
            "enrolment_age_0_5": 8,
            "enrolment_age_5_17": 22,
            "enrolment_age_18_plus": 65,
            "total_enrolments": 95,
        },
    ]


@pytest.fixture
def sample_demographic_records() -> List[Dict[str, Any]]:
    return [
        {
            "source_row_number": 1,
            "source_system": "UIDAI_API",
            "entity_type": "AADHAAR_DEMOGRAPHIC",
            "schema_version": "1.0.0",
            "date": "2025-01-15",
            "state": "Karnataka",
            "district": "Bengaluru Urban",
            "pincode": 560001,
            "demographic_age_5_17": 45,
            "demographic_age_18_plus": 110,
        },
        {
            "source_row_number": 2,
            "source_system": "UIDAI_API",
            "entity_type": "AADHAAR_DEMOGRAPHIC",
            "schema_version": "1.0.0",
            "date": "2025-01-15",
            "state": "Maharashtra",
            "district": "Pune",
            "pincode": 411001,
            "demographic_age_5_17": 28,
            "demographic_age_18_plus": 77,
        },
    ]


@pytest.fixture
def sample_commodity_records() -> List[Dict[str, Any]]:
    return [
        {
            "source_record_id": "COMM_REC_0001",
            "source_system": "commodity_stock_csv",
            "dataset_name": "commodity_stock",
            "schema_version": "1.0.0",
            "entity_type": "COMMODITY_STOCK",
            "commodity_id": "COMM_WHEAT_01",
            "commodity_name": "Wheat Grade A",
            "observation_date": "2025-03-01",
            "day_of_month": 1,
            "month": 3,
            "year": 2025,
            "region_name": "North Zone",
            "region_label": "NZ-01",
            "district_name": "Ludhiana",
            "district_code": "LDH",
            "total_stock": 5000.0,
            "commodity_stock": 4800.0,
            "stock": 5000.0,
        },
        {
            "source_record_id": "COMM_REC_0002",
            "source_system": "commodity_stock_csv",
            "dataset_name": "commodity_stock",
            "schema_version": "1.0.0",
            "entity_type": "COMMODITY_STOCK",
            "commodity_id": "COMM_RICE_02",
            "commodity_name": "Rice Parboiled",
            "observation_date": "2025-03-01",
            "day_of_month": 1,
            "month": 3,
            "year": 2025,
            "region_name": "South Zone",
            "region_label": "SZ-02",
            "district_name": "Thanjavur",
            "district_code": "TNJ",
            "total_stock": 3200.0,
            "commodity_stock": 3150.0,
            "stock": 3200.0,
        },
    ]
