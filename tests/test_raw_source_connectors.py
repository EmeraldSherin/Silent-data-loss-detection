"""
Tests for raw CSV source connectors, lazy destination API storage resolution,
SQLite online backup utility, and legacy 'hospital' key migration script.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from destination.storage import SQLiteDestinationStorage
from interoperability.connectors import CSVHospitalConnector, CSVSourceConnector
from interoperability.mapping import SchemaMapper
from scripts.backup_database import backup_sqlite_database
from scripts.migrate_legacy_hospital_key import apply_migration, inspect_migration_plan

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
RAW_DIR = DATA_DIR / "raw"


class TestRawCSVConnectors:
    def test_raw_hospital_connector_case_insensitive_sr_no_and_cursor_safety(self):
        raw_hosp = RAW_DIR / "hospital_directory.csv"
        if not raw_hosp.is_file():
            pytest.skip("Raw hospital_directory.csv not present")

        connector = CSVHospitalConnector(file_path=raw_hosp, chunk_size=500)
        assert connector.dataset_name == "canonical_hospital_directory"
        manifest = connector.get_manifest()
        assert manifest.expected_records == 30273
        assert manifest.unique_record_ids == 30273

        first_batch = connector.extract_records(limit=3, offset=0)
        assert len(first_batch) == 3
        assert first_batch[0]["record_id"] == 1

        # get_record_by_id must not reset sequential extract_records cursor.
        lookup = connector.get_record_by_id(10)
        assert lookup is not None
        assert lookup["record_id"] == 10

        next_batch = connector.extract_records(limit=2, offset=3)
        assert len(next_batch) == 2
        assert next_batch[0]["record_id"] == 4

        mapper = SchemaMapper(dataset_name="canonical_hospital_directory")
        mapped, _ = mapper.map_record(first_batch[0])
        assert "entity_name" in mapped
        assert "address" in mapped or "state_id" in mapped


class TestBackupAndLegacyHospitalMigration:
    def test_backup_and_legacy_hospital_migration_on_isolated_db(self, tmp_path):
        db_path = tmp_path / "isolated_mig.db"
        storage = SQLiteDestinationStorage(db_path=db_path)

        # Seed a canonical hospital run + record '1' AND a legacy 'hospital' run + records '1', '999'
        storage.create_run(
            run_id="RUN_CANON_1",
            source_system="HOSPITAL_DIRECTORY",
            expected_records_count=1,
            dataset_name="canonical_hospital_directory",
        )
        storage.persist_records_batch(
            run_id="RUN_CANON_1",
            records=[{"record_id": 1, "entity_name": "Canon Hosp", "state": "Kerala"}],
            dataset_name="canonical_hospital_directory",
        )
        storage.create_run(
            run_id="RUN_LEG_HOSP",
            source_system="HOSPITAL_DIRECTORY",
            expected_records_count=2,
            dataset_name="hospital",
        )
        storage.persist_records_batch(
            run_id="RUN_LEG_HOSP",
            records=[
                {"record_id": 1, "entity_name": "Old Hosp 1", "state": "Kerala"},
                {"record_id": 999, "entity_name": "Unique Old Hosp", "state": "Goa"},
            ],
            dataset_name="hospital",
        )

        # Online backup check
        backup_path = tmp_path / "backup.db"
        backup_summary = backup_sqlite_database(db_path, backup_path, verify_integrity=True)
        assert backup_summary["integrity_check"] == "ok"
        assert backup_path.is_file()

        # Dry-run plan check
        plan = inspect_migration_plan(db_path)
        assert plan["hospital_destination_records_total"] == 2
        assert plan["hospital_destination_records_colliding_with_canonical"] == ["1"]
        assert plan["hospital_destination_records_rekey_count"] == 1
        assert plan["hospital_pipeline_runs_count"] == 1

        # Apply migration cleanly
        result = apply_migration(db_path, tmp_path / "rollback")
        assert result["status"] == "APPLIED"
        assert Path(result["rollback_snapshot"]).is_file()

        with sqlite3.connect(str(db_path)) as conn:
            hosp_left = conn.execute(
                "SELECT COUNT(*) FROM destination_records WHERE dataset_name = 'hospital'"
            ).fetchone()[0]
            canon_count = conn.execute(
                "SELECT COUNT(*) FROM destination_records WHERE dataset_name = 'canonical_hospital_directory'"
            ).fetchone()[0]
            assert hosp_left == 0
            assert canon_count == 2  # '1' preserved cleanly + '999' rekeyed cleanly
