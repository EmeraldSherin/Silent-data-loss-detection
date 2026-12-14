"""
tests/test_database_isolation.py
Tests for isolated testing database configuration and safeguards across all three services:
1. Observability API (backend.main)
2. Destination Receiver API (destination.api)
3. Source Interoperability API (interoperability.api / transfer)
"""

from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import pytest
from fastapi.testclient import TestClient

from destination.storage import (
    ENV_DB_PATH,
    ENV_TEST_MODE,
    SQLiteDestinationStorage,
    get_database_path,
    get_default_database_path,
    is_test_database,
    is_test_mode,
)
import backend.main as backend_module
import destination.api as destination_api_module
import interoperability.api as interop_api_module
from interoperability.transfer import TransferCoordinator
from interoperability.connectors import SimulatedGovernmentServiceConnector


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    """Ensure clean environment before and after each test."""
    monkeypatch.delenv(ENV_DB_PATH, raising=False)
    monkeypatch.delenv(ENV_TEST_MODE, raising=False)
    yield
    monkeypatch.delenv(ENV_DB_PATH, raising=False)
    monkeypatch.delenv(ENV_TEST_MODE, raising=False)


def test_default_database_path_unchanged_when_env_absent():
    """Verify that absent DATA_PIPELINE_DB_PATH preserves the default production lakehouse path."""
    default_path = get_default_database_path()
    active_path = get_database_path()

    assert active_path == default_path
    assert active_path.name == "destination_lakehouse.db"
    assert is_test_database() is False
    assert is_test_database(active_path) is False


def test_env_var_selects_test_database(monkeypatch, tmp_path):
    """Verify that DATA_PIPELINE_DB_PATH selects the custom test database."""
    test_db = tmp_path / "custom_test_lakehouse.db"
    monkeypatch.setenv(ENV_DB_PATH, str(test_db))

    resolved = get_database_path()
    assert resolved == test_db.resolve()
    assert is_test_database() is True
    assert is_test_database(resolved) is True


def test_production_and_test_database_paths_are_different(monkeypatch, tmp_path):
    """Verify that production and test database paths are strictly independent and distinct."""
    test_db = tmp_path / "test_destination_lakehouse.db"
    monkeypatch.setenv(ENV_DB_PATH, str(test_db))

    prod_path = get_default_database_path()
    active_test_path = get_database_path()

    assert prod_path != active_test_path
    assert prod_path.name == "destination_lakehouse.db"
    assert active_test_path.name == "test_destination_lakehouse.db"


def test_all_services_resolve_same_test_database_path(monkeypatch, tmp_path):
    """Verify that all three services resolve and use the exact same test database path."""
    test_db = tmp_path / "test_destination_lakehouse.db"
    monkeypatch.setenv(ENV_DB_PATH, str(test_db))

    # 1. Backend storage and loader
    backend_storage = backend_module.get_storage()
    backend_loader = backend_module.get_loader()
    assert backend_storage.db_path == test_db.resolve()
    assert backend_loader.storage.db_path == test_db.resolve()

    # 2. Destination Receiver API storage
    dest_storage = destination_api_module.get_storage()
    assert dest_storage.db_path == test_db.resolve()

    # 3. Interoperability Transfer Coordinator
    dummy_connector = SimulatedGovernmentServiceConnector()
    coordinator = TransferCoordinator(
        source_connector=dummy_connector,
        destination_storage=SQLiteDestinationStorage(db_path=test_db),
    )
    assert coordinator.destination_storage.db_path == test_db.resolve()

    # Default without explicit destination_storage should also pick up env var
    default_coordinator = TransferCoordinator(source_connector=dummy_connector)
    assert default_coordinator.destination_storage.db_path == test_db.resolve()


def test_health_endpoints_report_active_database_path(monkeypatch, tmp_path):
    """Verify that health endpoints for all three services report the active test database."""
    test_db = tmp_path / "test_destination_lakehouse.db"
    monkeypatch.setenv(ENV_DB_PATH, str(test_db))

    # Backend API health (port 8000)
    backend_client = TestClient(backend_module.app)
    backend_res = backend_client.get("/api/health")
    assert backend_res.status_code == 200
    b_data = backend_res.json()
    assert b_data["database_file"] == str(test_db.resolve())
    assert b_data["is_test_database"] is True

    # Destination Receiver API health (port 8001)
    dest_client = TestClient(destination_api_module.app)
    dest_res = dest_client.get("/health")
    assert dest_res.status_code == 200
    d_data = dest_res.json()
    assert d_data["database_file"] == str(test_db.resolve())
    assert d_data["is_test_database"] is True

    # Interoperability API health (port 8002)
    interop_client = TestClient(interop_api_module.app)
    interop_res = interop_client.get("/health")
    assert interop_res.status_code == 200
    i_data = interop_res.json()
    assert i_data["database_file"] == str(test_db.resolve())
    assert i_data["is_test_database"] is True


def test_safeguard_test_mode_blocks_silent_production_fallback(monkeypatch):
    """Verify safeguard: DATA_PIPELINE_TEST_MODE=1 raises RuntimeError if DB path is missing."""
    monkeypatch.setenv(ENV_TEST_MODE, "1")
    monkeypatch.delenv(ENV_DB_PATH, raising=False)

    assert is_test_mode() is True
    with pytest.raises(RuntimeError, match="Silent fallback to production database.*is blocked"):
        get_database_path()


def test_safeguard_test_mode_blocks_production_database_path(monkeypatch):
    """Verify safeguard: DATA_PIPELINE_TEST_MODE=1 raises RuntimeError if DB path points to production."""
    monkeypatch.setenv(ENV_TEST_MODE, "1")
    monkeypatch.setenv(ENV_DB_PATH, str(get_default_database_path()))

    assert is_test_mode() is True
    with pytest.raises(RuntimeError, match="Access blocked to prevent accidental modification"):
        get_database_path()


def test_database_schema_initializes_correctly_on_fresh_db(tmp_path):
    """Verify that a fresh database initializes all 9 tables and required indexes."""
    fresh_db = tmp_path / "fresh_test.db"
    storage = SQLiteDestinationStorage(db_path=fresh_db)

    with sqlite3.connect(str(fresh_db)) as conn:
        cursor = conn.cursor()
        tables = set(
            r[0]
            for r in cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';"
            ).fetchall()
        )
        indexes = set(
            r[0]
            for r in cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%';"
            ).fetchall()
        )

    expected_tables = {
        "pipeline_runs",
        "transfer_manifests",
        "destination_hospitals",
        "record_stage_ledger",
        "quarantined_records",
        "reconciliation_ledger",
        "destination_records",
        "dataset_record_stage_ledger",
        "quality_profiles",
    }
    assert expected_tables.issubset(tables)

    expected_indexes = {
        "idx_destination_dataset",
        "idx_destination_run",
        "idx_dataset_ledger_run_stage",
        "idx_quality_profiles_dataset_created",
        "idx_quality_profiles_run",
    }
    assert expected_indexes.issubset(indexes)


def test_relative_path_resolution(monkeypatch):
    """Verify relative database paths resolve consistently against project root."""
    rel_path = "data/relative_test.db"
    monkeypatch.setenv(ENV_DB_PATH, rel_path)

    resolved = get_database_path()
    assert resolved.is_absolute()
    assert str(resolved).endswith(os.path.normpath(rel_path))
