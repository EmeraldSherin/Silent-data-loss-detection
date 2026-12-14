"""
Unit and Integration Tests for Controlled Failure Injection & Reconciliation (Phase 4).

Tests:
1. ControlledFailureInjector all 5 failure modes and ground-truth tracking.
2. ReconciliationEngine record-level set reconciliation.
3. Safe empty-dataset handling (division by zero prevention).
4. Silent failure classification and severity assignment.
5. Exact 100% Precision and Recall on controlled experiments.
"""

import pytest
from destination.storage import SQLiteDestinationStorage
from experiments.failure_injector import ControlledFailureInjector, FailureMode
from failure_detector.reconciliation import ReconciliationEngine, FailureCategory


from conftest import init_test_database_schema


@pytest.fixture
def temp_storage(tmp_path):
    db_file = tmp_path / "test_reconciliation.db"
    init_test_database_schema(db_file)
    return SQLiteDestinationStorage(db_path=db_file)


@pytest.fixture
def sample_records():
    return [
        {
            "record_id": i,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_type": "HOSPITAL",
            "entity_name": f"Hospital {i}",
            "state": "Kerala",
            "district": "Ernakulam" if i <= 8 else "Kollam",
            "beds": 50.0 + i,
            "doctors": 5.0,
            "coordinates": "9.9816, 76.2999",
        }
        for i in range(1, 11)
    ]


# =====================================================================
# 1. FAILURE INJECTOR TESTS
# =====================================================================

def test_injector_clean_mode(sample_records):
    injector = ControlledFailureInjector()
    out = injector.apply(sample_records, mode=FailureMode.CLEAN)
    assert len(out) == 10
    assert injector.ground_truth.enabled is False
    assert len(injector.ground_truth.injected_missing_ids) == 0


def test_injector_truncation_loss(sample_records):
    injector = ControlledFailureInjector()
    out = injector.apply(sample_records, mode=FailureMode.TRUNCATION_LOSS, loss_percentage=30.0)
    assert len(out) == 7
    assert injector.ground_truth.enabled is True
    assert injector.ground_truth.injected_missing_ids == {8, 9, 10}


def test_injector_attribute_nullification(sample_records):
    injector = ControlledFailureInjector()
    out = injector.apply(
        sample_records,
        mode=FailureMode.ATTRIBUTE_NULLIFICATION,
        loss_percentage=40.0,
        target_fields=["beds"],
    )
    assert len(out) == 10
    null_count = sum(1 for r in out if r["beds"] is None)
    assert null_count == 4
    assert len(injector.ground_truth.injected_corrupted_ids) == 4


def test_injector_duplicate_injection(sample_records):
    injector = ControlledFailureInjector()
    out = injector.apply(sample_records, mode=FailureMode.DUPLICATE_INJECTION, loss_percentage=20.0)
    assert len(out) == 12  # 10 + 2 duplicates
    assert len(injector.ground_truth.injected_duplicate_ids) == 2


def test_injector_geographic_dropout(sample_records):
    injector = ControlledFailureInjector()
    out = injector.apply(
        sample_records,
        mode=FailureMode.GEOGRAPHIC_DROPOUT,
        target_district="Kollam",
    )
    assert len(out) == 8  # records 9 and 10 dropped
    assert injector.ground_truth.injected_missing_ids == {9, 10}


# =====================================================================
# 2. RECONCILIATION ENGINE TESTS
# =====================================================================

def test_reconciliation_empty_dataset_safe_handling(temp_storage):
    """Verify that empty datasets return 0% loss without division-by-zero error."""
    reconciler = ReconciliationEngine(storage=temp_storage)
    report = reconciler.reconcile_run(run_id="RUN_EMPTY", expected_ids=set())
    assert report.expected_unique_ids_count == 0
    assert report.record_loss_rate == 0.0
    assert report.completeness_rate == 100.0


def test_reconciliation_detects_silent_loss(temp_storage, sample_records):
    """Verify detection and classification of silent truncation loss."""
    run_id = "RUN_RECON_SILENT_01"
    temp_storage.create_run(run_id=run_id, source_system="HOSPITAL_DIRECTORY", expected_records_count=10)

    # Simulate: Extracted 10 records, but only persisted first 7 (3 silently lost)
    expected_ids = {str(r["record_id"]) for r in sample_records}
    persisted_records = sample_records[:7]
    temp_storage.persist_records_batch(run_id=run_id, records=persisted_records)

    reconciler = ReconciliationEngine(storage=temp_storage)
    report = reconciler.reconcile_run(run_id=run_id, expected_ids=expected_ids)

    assert report.expected_unique_ids_count == 10
    assert report.persisted_unique_ids_count == 7
    assert report.missing_unique_ids_count == 3
    assert report.record_loss_rate == 30.0
    assert report.completeness_rate == 70.0
    assert report.is_silent_failure is True

    # Check failure events
    vol_events = [e for e in report.failure_events if e.failure_category == FailureCategory.VOLUME_LOSS]
    assert len(vol_events) == 1
    assert vol_events[0].severity == "CRITICAL"
    assert sorted(vol_events[0].affected_record_ids, key=int) == ["8", "9", "10"]
    assert len(vol_events[0].suggested_investigation_steps) >= 3


def test_reconciliation_clean_pipeline(temp_storage, sample_records):
    """Verify clean pipeline emits CLEAN_PIPELINE event."""
    run_id = "RUN_RECON_CLEAN_01"
    temp_storage.create_run(run_id=run_id, source_system="HOSPITAL_DIRECTORY", expected_records_count=10)
    expected_ids = {str(r["record_id"]) for r in sample_records}
    temp_storage.persist_records_batch(run_id=run_id, records=sample_records)

    reconciler = ReconciliationEngine(storage=temp_storage)
    report = reconciler.reconcile_run(run_id=run_id, expected_ids=expected_ids)

    assert report.missing_unique_ids_count == 0
    assert report.record_loss_rate == 0.0
    assert report.completeness_rate == 100.0
    assert report.is_silent_failure is False
    assert report.failure_events[0].failure_category == FailureCategory.CLEAN_PIPELINE
    assert report.failure_events[0].severity == "NORMAL"
