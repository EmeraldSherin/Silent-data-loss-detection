
"""
Data_pipeline_failure/tests/test_destination_and_transfer.py

Unit and integration tests for:
1. Generic destination storage across all four supported datasets.
2. Fresh SQLite database initialization.
3. Existing database migration.
4. Generic record persistence and retrieval.
5. Idempotent persistence.
6. Dataset isolation.
7. Stage lifecycle tracking.
8. Quarantine persistence.
9. Destination Receiver API.
10. Transfer coordinator orchestration.
11. Destination response validation.

All tests use isolated temporary databases and synthetic data.
The production database is not modified.
"""

from __future__ import annotations

import csv
import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from destination.storage import SQLiteDestinationStorage
from destination.api import app as destination_app
import destination.api as dest_api_module

from interoperability.transfer import TransferCoordinator
from interoperability.connectors import (
    CSVSourceConnector,
    SimulatedGovernmentServiceConnector,
)
from interoperability.schemas import QuarantinedRecord


# ===========================================================================
# DESTINATION API TEST FIXTURE
# ===========================================================================

@pytest.fixture
def dest_client(temp_db):
    """Provide a TestClient connected to an isolated temporary database."""

    original_storage = dest_api_module.storage
    dest_api_module.storage = temp_db

    try:
        yield TestClient(destination_app)
    finally:
        dest_api_module.storage = original_storage


# ===========================================================================
# 1. GENERIC DESTINATION STORAGE TESTS
# ===========================================================================

class TestGenericDestinationStorage:

    def test_generic_storage_initialization(self, temp_db):
        """Verify generic destination tables are created."""

        with temp_db._get_connection() as conn:

            tables = {
                row["name"]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }

        assert "destination_records" in tables
        assert "dataset_record_stage_ledger" in tables
        assert "pipeline_runs" in tables

    def test_fresh_database_initialization(self, tmp_path):
        """A completely empty database should initialize successfully."""

        db_file = tmp_path / "brand_new_database.db"

        assert not db_file.exists()

        storage = SQLiteDestinationStorage(db_path=db_file)

        assert db_file.exists()

        with storage._get_connection() as conn:

            tables = {
                row["name"]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }

            required_tables = {
                "pipeline_runs",
                "transfer_manifests",
                "destination_hospitals",
                "record_stage_ledger",
                "quarantined_records",
                "reconciliation_ledger",
                "destination_records",
                "dataset_record_stage_ledger",
            }

            assert required_tables.issubset(tables)

            columns = {
                row["name"]
                for row in conn.execute(
                    "PRAGMA table_info(pipeline_runs)"
                ).fetchall()
            }

        assert "dataset_name" in columns

    def test_existing_database_migration_preserves_run_history(
        self,
        tmp_path,
    ):
        """Migration should add dataset_name without losing existing runs."""

        db_file = tmp_path / "legacy_database.db"

        # Create an older database without dataset_name.
        conn = sqlite3.connect(str(db_file))

        conn.execute("""
            CREATE TABLE pipeline_runs (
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
                metadata_json TEXT
            )
        """)

        conn.execute("""
            INSERT INTO pipeline_runs (
                run_id,
                source_system,
                status,
                start_time
            )
            VALUES (?, ?, ?, ?)
        """, (
            "OLD_RUN_001",
            "HOSPITAL_DIRECTORY",
            "COMPLETED",
            "2026-10-01T10:00:00",
        ))

        conn.commit()
        conn.close()

        # Initialize the updated storage engine.
        storage = SQLiteDestinationStorage(db_path=db_file)

        # Existing run must remain available.
        run = storage.get_run("OLD_RUN_001")

        assert run is not None
        assert run["source_system"] == "HOSPITAL_DIRECTORY"
        assert run["status"] == "COMPLETED"

        with storage._get_connection() as conn:

            columns = {
                row["name"]
                for row in conn.execute(
                    "PRAGMA table_info(pipeline_runs)"
                ).fetchall()
            }

        assert "dataset_name" in columns

    def test_persist_all_four_datasets(
        self,
        temp_db,
        sample_hospital_records,
        sample_enrolment_records,
        sample_demographic_records,
        sample_commodity_records,
    ):
        """Verify persistence across all four supported datasets."""

        # 1. Hospital
        temp_db.create_run(
            "RUN_HOSP",
            "HOSPITAL_DIRECTORY",
            dataset_name="canonical_hospital_directory",
        )

        hosp_ids, hosp_failed = temp_db.persist_records_batch(
            run_id="RUN_HOSP",
            records=sample_hospital_records,
            dataset_name="canonical_hospital_directory",
        )

        assert len(hosp_ids) == len(sample_hospital_records)
        assert len(hosp_failed) == 0

        # 2. Aadhaar Enrolment
        temp_db.create_run(
            "RUN_ENROL",
            "UIDAI_API",
            dataset_name="aadhaar_enrolment",
        )

        enrol_ids, enrol_failed = temp_db.persist_records_batch(
            run_id="RUN_ENROL",
            records=sample_enrolment_records,
            dataset_name="aadhaar_enrolment",
        )

        assert len(enrol_ids) == len(sample_enrolment_records)
        assert len(enrol_failed) == 0

        # 3. Aadhaar Demographic
        temp_db.create_run(
            "RUN_DEMO",
            "UIDAI_API",
            dataset_name="aadhaar_demographic",
        )

        demo_ids, demo_failed = temp_db.persist_records_batch(
            run_id="RUN_DEMO",
            records=sample_demographic_records,
            dataset_name="aadhaar_demographic",
        )

        assert len(demo_ids) == len(sample_demographic_records)
        assert len(demo_failed) == 0

        # 4. Commodity Stock
        temp_db.create_run(
            "RUN_COMM",
            "commodity_stock_csv",
            dataset_name="commodity_stock",
        )

        comm_ids, comm_failed = temp_db.persist_records_batch(
            run_id="RUN_COMM",
            records=sample_commodity_records,
            dataset_name="commodity_stock",
        )

        assert len(comm_ids) == len(sample_commodity_records)
        assert "COMM_REC_0001" in comm_ids
        assert len(comm_failed) == 0

    def test_retrieval_by_dataset_and_identifier(
        self,
        temp_db,
        sample_commodity_records,
    ):
        """Verify retrieval using a string-based commodity identifier."""

        run_id = "RUN_RETRIEVAL"

        temp_db.create_run(
            run_id,
            "commodity_stock_csv",
            dataset_name="commodity_stock",
        )

        temp_db.persist_records_batch(
            run_id=run_id,
            records=sample_commodity_records,
            dataset_name="commodity_stock",
        )

        record = temp_db.get_record(
            "commodity_stock",
            "COMM_REC_0001",
        )

        assert record is not None
        assert record["record_identifier"] == "COMM_REC_0001"
        assert record["dataset_name"] == "commodity_stock"

        parsed = json.loads(record["record_json"])

        assert parsed["commodity_name"] == "Wheat Grade A"

        missing = temp_db.get_record(
            "commodity_stock",
            "NON_EXISTENT",
        )

        assert missing is None

    def test_iter_records_keyset_pagination(self, temp_db):
        """iter_records yields decoded record dicts incrementally in batches."""
        run_id = "RUN_ITER_01"
        temp_db.create_run(
            run_id=run_id,
            source_system="HOSPITAL_DIRECTORY",
            dataset_name="canonical_hospital_directory",
        )

        records = [
            {"record_id": 1, "entity_name": "Hospital One", "state": "Delhi", "district": "Central"},
            {"record_id": 2, "entity_name": "Hospital Two", "state": "Delhi", "district": "South"},
            {"record_id": 3, "entity_name": "Hospital Three", "state": "Delhi", "district": "North"},
            {"record_id": 4, "entity_name": "Hospital Four", "state": "Delhi", "district": "East"},
            {"record_id": 5, "entity_name": "Hospital Five", "state": "Delhi", "district": "West"},
        ]

        temp_db.persist_records_batch(
            run_id=run_id,
            records=records,
            dataset_name="canonical_hospital_directory",
        )

        # Retrieve with batch_size=2 across 5 records -> 3 keyset pages (2, 2, 1)
        retrieved = list(temp_db.iter_records("canonical_hospital_directory", batch_size=2))
        assert len(retrieved) == 5
        assert [r["record_id"] for r in retrieved] == [1, 2, 3, 4, 5]
        assert [r["entity_name"] for r in retrieved] == [
            "Hospital One",
            "Hospital Two",
            "Hospital Three",
            "Hospital Four",
            "Hospital Five",
        ]

        # Empty dataset yields 0 records
        empty_retrieved = list(temp_db.iter_records("nonexistent_dataset", batch_size=10))
        assert empty_retrieved == []

        # Invalid batch_size raises ValueError
        with pytest.raises(ValueError, match="batch_size must be greater than zero"):
            list(temp_db.iter_records("canonical_hospital_directory", batch_size=0))
        with pytest.raises(ValueError, match="batch_size must be greater than zero"):
            list(temp_db.iter_records("canonical_hospital_directory", batch_size=-5))

    def test_storage_idempotent_persistence(self, temp_db):
        """Repeated persistence updates the existing record, not duplicates."""

        run_1 = "RUN_IDEMP_01"

        temp_db.create_run(
            run_id=run_1,
            source_system="commodity_stock_csv",
            dataset_name="commodity_stock",
        )

        batch_v1 = [
            {
                "source_record_id": "COMM_IDEMP_1",
                "source_system": "commodity_stock_csv",
                "dataset_name": "commodity_stock",
                "commodity_name": "Wheat",
                "total_stock": 1000.0,
            }
        ]

        ids_1, failed_1 = temp_db.persist_records_batch(
            run_1,
            batch_v1,
            dataset_name="commodity_stock",
        )

        assert ids_1 == ["COMM_IDEMP_1"]
        assert failed_1 == []

        # Persist updated version.
        run_2 = "RUN_IDEMP_02"

        temp_db.create_run(
            run_id=run_2,
            source_system="commodity_stock_csv",
            dataset_name="commodity_stock",
        )

        batch_v2 = [
            {
                "source_record_id": "COMM_IDEMP_1",
                "source_system": "commodity_stock_csv",
                "dataset_name": "commodity_stock",
                "commodity_name": "Wheat",
                "total_stock": 2500.0,
            }
        ]

        ids_2, failed_2 = temp_db.persist_records_batch(
            run_2,
            batch_v2,
            dataset_name="commodity_stock",
        )

        assert ids_2 == ["COMM_IDEMP_1"]
        assert failed_2 == []

        with temp_db._get_connection() as conn:

            count = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM destination_records
                WHERE dataset_name = ?
                  AND record_identifier = ?
                """,
                ("commodity_stock", "COMM_IDEMP_1"),
            ).fetchone()["total"]

        assert count == 1

        record = temp_db.get_record(
            "commodity_stock",
            "COMM_IDEMP_1",
        )

        parsed = json.loads(record["record_json"])

        assert parsed["total_stock"] == 2500.0
        assert record["last_updated_run_id"] == run_2

    def test_same_identifier_in_different_datasets(
        self,
        temp_db,
    ):
        """Identical identifiers in separate datasets must not overwrite."""

        hospital_record = {
            "record_id": 101,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_type": "HOSPITAL",
            "entity_name": "Test Hospital",
        }

        commodity_record = {
            "source_record_id": "101",
            "source_system": "commodity_stock_csv",
            "entity_type": "COMMODITY_STOCK",
            "commodity_name": "Test Commodity",
        }

        temp_db.create_run(
            "RUN_ISOLATION_HOSP",
            "HOSPITAL_DIRECTORY",
            dataset_name="canonical_hospital_directory",
        )

        temp_db.create_run(
            "RUN_ISOLATION_COMM",
            "commodity_stock_csv",
            dataset_name="commodity_stock",
        )

        hospital_ids, hospital_failed = temp_db.persist_records_batch(
            "RUN_ISOLATION_HOSP",
            [hospital_record],
            dataset_name="canonical_hospital_directory",
        )

        commodity_ids, commodity_failed = temp_db.persist_records_batch(
            "RUN_ISOLATION_COMM",
            [commodity_record],
            dataset_name="commodity_stock",
        )

        assert hospital_ids == ["101"]
        assert commodity_ids == ["101"]
        assert hospital_failed == []
        assert commodity_failed == []

        hospital = temp_db.get_record(
            "canonical_hospital_directory",
            "101",
        )

        commodity = temp_db.get_record(
            "commodity_stock",
            "101",
        )

        assert hospital is not None
        assert commodity is not None

        assert hospital["record"]["entity_name"] == "Test Hospital"
        assert commodity["record"]["commodity_name"] == "Test Commodity"

    def test_save_and_retrieve_quarantined_records(self, temp_db):
        """Verify quarantined records are saved and retrieved."""

        run_id = "RUN_QUAR_TEST"

        temp_db.create_run(
            run_id,
            "HOSPITAL_DIRECTORY",
            dataset_name="canonical_hospital_directory",
        )

        quarantined = [
            QuarantinedRecord(
                record_identifier="BAD_01",
                raw_record={
                    "record_id": -99,
                    "entity_name": "",
                },
                error_type="NEGATIVE_NUMERIC_VALUE",
                error_message="Invalid negative ID",
                stage="CANONICAL_VALIDATION",
            )
        ]

        temp_db.save_quarantined_records(
            run_id,
            quarantined,
        )

        records = temp_db.get_quarantined_records(run_id)

        assert len(records) == 1
        assert records[0]["record_identifier"] == "BAD_01"
        assert records[0]["error_type"] == "NEGATIVE_NUMERIC_VALUE"


# ===========================================================================
# 2. DESTINATION RECEIVER API TESTS
# ===========================================================================

class TestDestinationReceiverAPI:

    def test_destination_api_home(self, dest_client):
        """Verify destination API root endpoint."""

        response = dest_client.get("/")

        assert response.status_code == 200

        data = response.json()

        assert data["status"] == "ready"
        assert "supported_datasets" in data
        assert "commodity_stock" in data["supported_datasets"]

    def test_destination_api_health(self, dest_client):
        """Verify destination API health endpoint."""

        response = dest_client.get("/health")

        assert response.status_code == 200

        data = response.json()

        assert data["status"] == "healthy"
        assert "total_generic_records" in data

    def test_receive_batch_success(
        self,
        dest_client,
        temp_db,
        sample_commodity_records,
    ):
        """Verify successful batch receipt and persistence."""

        run_id = "RUN_RECV_COMM_01"

        temp_db.create_run(
            run_id,
            "commodity_stock_csv",
            dataset_name="commodity_stock",
        )

        payload = {
            "run_id": run_id,
            "dataset_name": "commodity_stock",
            "source_system": "commodity_stock_csv",
            "records": sample_commodity_records,
        }

        response = dest_client.post(
            "/destination/v1/receive-batch",
            json=payload,
        )

        assert response.status_code == 200

        data = response.json()

        assert data["run_id"] == run_id
        assert data["dataset_name"] == "commodity_stock"
        assert data["received_count"] == len(sample_commodity_records)
        assert data["persisted_count"] == len(sample_commodity_records)
        assert data["failed_count"] == 0
        assert "COMM_REC_0001" in data["persisted_record_ids"]

        # Verify retrieval through the API.
        get_response = dest_client.get(
            "/destination/v1/datasets/commodity_stock/records/COMM_REC_0001"
        )

        assert get_response.status_code == 200
        assert get_response.json()["record_identifier"] == "COMM_REC_0001"

    def test_receive_batch_nonexistent_run_404(
        self,
        dest_client,
        sample_commodity_records,
    ):
        """Reject requests for nonexistent pipeline runs."""

        payload = {
            "run_id": "RUN_NONEXISTENT_999",
            "dataset_name": "commodity_stock",
            "source_system": "commodity_stock_csv",
            "records": sample_commodity_records,
        }

        response = dest_client.post(
            "/destination/v1/receive-batch",
            json=payload,
        )

        assert response.status_code == 404

    def test_receive_batch_dataset_mismatch_400(
        self,
        dest_client,
        temp_db,
        sample_commodity_records,
    ):
        """Reject requests when run and batch dataset names differ."""

        run_id = "RUN_MISMATCH_01"

        temp_db.create_run(
            run_id,
            "HOSPITAL_DIRECTORY",
            dataset_name="canonical_hospital_directory",
        )

        payload = {
            "run_id": run_id,
            "dataset_name": "commodity_stock",
            "source_system": "commodity_stock_csv",
            "records": sample_commodity_records,
        }

        response = dest_client.post(
            "/destination/v1/receive-batch",
            json=payload,
        )

        assert response.status_code == 400


# ===========================================================================
# 3. TRANSFER COORDINATOR TESTS
# ===========================================================================

class TestTransferCoordinator:

    def test_execute_transfer_with_temporary_csv(
        self,
        temp_db,
        tmp_path,
        sample_hospital_records,
    ):
        """
        Test transfer orchestration using a temporary synthetic CSV.

        This test does not read the real canonical_hospital_directory.csv file.
        """

        csv_file = tmp_path / "synthetic_hospital.csv"

        fieldnames = list(sample_hospital_records[0].keys())

        with csv_file.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=fieldnames,
            )

            writer.writeheader()
            writer.writerows(sample_hospital_records)

        connector = CSVSourceConnector(
            file_path=csv_file,
            dataset_name="canonical_hospital_directory",
            source_system="HOSPITAL_DIRECTORY",
            record_id_column="record_id",
            chunk_size=2,
        )

        coordinator = TransferCoordinator(
            source_connector=connector,
            destination_storage=temp_db,
        )

        run_id = "RUN_COORD_HOSP_01"

        # Mock the destination API while persisting into the isolated DB.
        def mock_send(
            run_id,
            dataset_name,
            source_system,
            records,
        ):

            record_ids = [
                str(record.get("record_id"))
                for record in records
            ]

            temp_db.record_stage_events(
                run_id,
                record_ids,
                "RECEIVED",
                "SUCCESS",
                dataset_name,
            )

            persisted_ids, failed_records = (
                temp_db.persist_records_batch(
                    run_id,
                    records,
                    dataset_name,
                )
            )

            return {
                "run_id": run_id,
                "dataset_name": dataset_name,
                "received_count": len(records),
                "persisted_count": len(persisted_ids),
                "failed_count": len(failed_records),
                "persisted_record_ids": persisted_ids,
                "failed_records": failed_records,
            }

        with patch.object(
            coordinator,
            "_send_to_destination",
            side_effect=mock_send,
        ):

            summary = coordinator.execute_transfer(
                dataset_name="canonical_hospital_directory",
                run_id=run_id,
                batch_size=2,
                max_records=2,
            )

        assert summary["run_id"] == run_id
        assert summary["extracted_count"] == 2
        assert summary["transformed_count"] == 2
        assert summary["validated_count"] == 2
        assert summary["sent_count"] == 2
        assert summary["received_count"] == 2
        assert summary["persisted_count"] == 2
        assert summary["missing_count"] == 0

        # Verify the run status.
        run = temp_db.get_run(run_id)

        assert run is not None
        assert run["status"] == "COMPLETED"
        assert run["persisted_count"] == 2

    def test_destination_response_validation_catches_mismatch(
        self,
        temp_db,
    ):
        """Reject a destination response with an incorrect run ID."""

        connector = SimulatedGovernmentServiceConnector()

        coordinator = TransferCoordinator(
            source_connector=connector,
            destination_storage=temp_db,
        )

        bad_response = {
            "run_id": "WRONG_RUN_ID",
            "dataset_name": "simulated_healthcare_feed",
            "received_count": 1,
            "persisted_count": 1,
            "failed_count": 0,
            "persisted_record_ids": ["101"],
            "failed_records": [],
        }

        with pytest.raises(
            ValueError,
            match="run ID mismatch",
        ):

            coordinator._validate_destination_response(
                response=bad_response,
                run_id="EXPECTED_RUN_ID",
                dataset_name="simulated_healthcare_feed",
                valid_records=[
                    {"record_id": 101}
                ],
            )
