"""
tests/test_controlled_failure_scenarios.py

Comprehensive tests for all eight controlled failure scenarios (CF-01 through CF-08),
stage-aware ControlledFailureInjector, reproducible local RNG seeding, independent
evaluation metrics, and isolated test database enforcement.
"""

from __future__ import annotations

from copy import deepcopy
import random
import sqlite3
from typing import Any, Dict, List

import pytest

from destination.storage import SQLiteDestinationStorage, get_default_database_path
from experiments.failure_injector import (
    ControlledFailureInjector,
    FailureMode,
    InjectionStage,
    SchemaViolationSubcase,
    derive_stable_seed,
)
from experiments.run_experiment import (
    CORE_EXPERIMENT_SCENARIOS,
    compute_classification_metrics,
    resolve_experiment_storage,
    run_single_experiment,
)


def _build_hospital_pool(count: int = 40) -> List[Dict[str, Any]]:
    """Build deterministic clean hospital records across multiple districts and states."""
    districts = [
        ("Karnataka", "Bengaluru Urban"),
        ("Karnataka", "Mysuru"),
        ("Kerala", "Ernakulam"),
        ("Andaman and Nicobar Islands", "South Andaman"),
    ]
    records = []
    for i in range(1, count + 1):
        state, district = districts[(i - 1) % len(districts)]
        records.append(
            {
                "record_id": 1000 + i,
                "source_record_id": 1000 + i,
                "source_system": "HOSPITAL_DIRECTORY",
                "entity_type": "HOSPITAL",
                "schema_version": "1.0.0",
                "entity_name": f"District Hospital {i}",
                "state": state,
                "district": district,
                "subdistrict": "Central",
                "category": "District Hospital",
                "care_type": "Secondary",
                "coordinates": "12.9716, 77.5946",
                "pincode": 560001.0,
                "beds": float(50 + i),
                "doctors": float(5 + (i % 10)),
                "emergency_service": "Yes",
            }
        )
    return records


def _get_stage_ids(storage: SQLiteDestinationStorage, run_id: str, stage: str) -> set[str]:
    with storage._get_connection() as conn:
        rows = conn.execute(
            """
            SELECT record_identifier
            FROM dataset_record_stage_ledger
            WHERE run_id = ? AND dataset_name = 'canonical_hospital_directory'
              AND stage = ? AND status = 'SUCCESS'
            """,
            (run_id, stage),
        ).fetchall()
    return {str(r["record_identifier"]) for r in rows}


# ===========================================================================
# 1. CLEAN BASELINE & N/A METRICS
# ===========================================================================

def test_clean_baseline_reports_na_metrics_and_no_false_alarms(temp_db):
    pool = _build_hospital_pool(20)
    res = run_single_experiment(
        experiment_id="TEST_CLEAN_01",
        records_pool=pool,
        mode=FailureMode.CLEAN,
        loss_percentage=0.0,
        storage=temp_db,
        scenario_id="CLEAN",
        manifest_expected_records=30273,
    )
    assert res["scenario_id"] == "CLEAN"
    assert res["expected_records"] == 20
    assert res["manifest_expected_records"] == 30273
    assert res["extracted_records"] == 20
    assert res["persisted_records"] == 20
    assert res["precision"] == "N/A"
    assert res["recall"] == "N/A"
    assert res["f1_score"] == "N/A"
    assert res["detection_status"] == "NOT_APPLICABLE"
    assert res["is_silent_failure"] is False
    assert res["rca_primary_cause"] == "PIPELINE_HEALTHY"
    assert res["anomaly_status"] == "NORMAL"
    assert res["is_anomaly"] is False
    assert res["anomaly_score"] == 0.0
    assert res["new_nullifications_count"] == 0
    assert res["new_duplicates_count"] == 0


# ===========================================================================
# 2. CF-01 AND CF-02: SOURCE EXTRACTION TRUNCATION & SEVERE LOSS
# ===========================================================================

@pytest.mark.parametrize(
    "scenario_id,loss_pct,expected_drop",
    [
        ("CF-01", 5.0, 2),   # 5% of 40 = 2
        ("CF-02", 30.0, 12), # 30% of 40 = 12
    ],
)
def test_cf01_and_cf02_source_truncation_and_severe_loss(
    temp_db, scenario_id, loss_pct, expected_drop
):
    pool = _build_hospital_pool(40)
    res = run_single_experiment(
        experiment_id=f"TEST_{scenario_id}",
        records_pool=pool,
        mode=FailureMode.TRUNCATION_LOSS,
        loss_percentage=loss_pct,
        storage=temp_db,
        scenario_id=scenario_id,
        manifest_expected_records=30273,
    )

    assert res["scenario_id"] == scenario_id
    assert res["injection_stage"] == InjectionStage.EXTRACTED.value
    assert res["manifest_expected_records"] == 30273
    assert res["expected_records"] == 40
    assert res["extracted_records"] == 40 - expected_drop
    assert res["persisted_records"] == 40 - expected_drop
    assert res["actual_affected_count"] == expected_drop
    assert res["actual_affected_percentage"] == pytest.approx(loss_pct, abs=0.01)
    assert res["precision"] == 1.0
    assert res["recall"] == 1.0
    assert res["f1_score"] == 1.0
    assert res["is_silent_failure"] is True
    assert res["rca_primary_cause"] == "SOURCE_EXTRACTION_TRUNCATION"


# ===========================================================================
# 3. CF-03: GEOGRAPHIC RECORD DROPOUT
# ===========================================================================

def test_cf03_geographic_dropout_district_and_state(temp_db):
    pool = _build_hospital_pool(40)  # 10 rows per district; 20 in Karnataka

    # District dropout
    res_dist = run_single_experiment(
        experiment_id="TEST_CF03_DIST",
        records_pool=pool,
        mode=FailureMode.GEOGRAPHIC_DROPOUT,
        target_district="South Andaman",
        storage=temp_db,
        scenario_id="CF-03",
    )
    assert res_dist["actual_affected_count"] == 10
    assert res_dist["extracted_records"] == 30
    assert res_dist["persisted_records"] == 30
    assert res_dist["ground_truth"]["geographic_criteria"] == {
        "district": "South Andaman",
        "state": None,
    }
    assert res_dist["detected_geography_concentration"]["geography_value"] == "South Andaman"
    assert res_dist["precision"] == 1.0
    assert res_dist["recall"] == 1.0

    # State dropout
    res_state = run_single_experiment(
        experiment_id="TEST_CF03_STATE",
        records_pool=pool,
        mode=FailureMode.GEOGRAPHIC_DROPOUT,
        target_state="Karnataka",
        storage=temp_db,
        scenario_id="CF-03",
    )
    assert res_state["actual_affected_count"] == 20
    assert res_state["extracted_records"] == 20
    assert res_state["ground_truth"]["geographic_criteria"] == {
        "district": None,
        "state": "Karnataka",
    }
    assert res_state["detected_geography_concentration"]["geography_value"] == "Karnataka"
    assert res_state["precision"] == 1.0
    assert res_state["recall"] == 1.0


def test_cf03_requires_explicit_geography():
    injector = ControlledFailureInjector(seed=42)
    with pytest.raises(ValueError, match="explicit target_district or target_state"):
        injector.inject_extraction_stage(
            records=_build_hospital_pool(10),
            mode=FailureMode.GEOGRAPHIC_DROPOUT,
        )


# ===========================================================================
# 4. CF-04: ATTRIBUTE NULLIFICATION
# ===========================================================================

def test_cf04_attribute_nullification_preserves_source_and_detects_inflation(temp_db):
    pool = _build_hospital_pool(40)
    original_snapshot = deepcopy(pool)

    res = run_single_experiment(
        experiment_id="TEST_CF04",
        records_pool=pool,
        mode=FailureMode.ATTRIBUTE_NULLIFICATION,
        loss_percentage=20.0,
        target_fields=["beds", "doctors"],
        storage=temp_db,
        scenario_id="CF-04",
    )

    # Source input not modified in-place
    assert pool == original_snapshot

    assert res["injection_stage"] == InjectionStage.TRANSFORMED.value
    assert res["actual_affected_count"] == 8  # 20% of 40
    assert set(res["ground_truth"]["corrupted_fields"]) == {"beds", "doctors"}
    assert len(res["ground_truth"]["corrupted_record_field_pairs"]) == 16
    assert set(res["detected_null_fields"]) == {"beds", "doctors"}
    assert res["precision"] == 1.0
    assert res["recall"] == 1.0
    assert res["f1_score"] == 1.0

    # Verify persisted rows actually contain NULLs in beds/doctors
    for rid in res["ground_truth"]["corrupted_record_ids"]:
        row = temp_db.get_record("canonical_hospital_directory", rid)
        assert row is not None
        assert row["record"]["beds"] is None
        assert row["record"]["doctors"] is None


# ===========================================================================
# 5. CF-05: TRANSFORMATION MAPPING LOSS
# ===========================================================================

def test_cf05_transformation_mapping_loss_stage_evidence(temp_db):
    pool = _build_hospital_pool(40)
    res = run_single_experiment(
        experiment_id="TEST_CF05",
        records_pool=pool,
        mode=FailureMode.TRANSFORMATION_MAPPING_LOSS,
        loss_percentage=10.0,
        storage=temp_db,
        scenario_id="CF-05",
    )

    assert res["injection_stage"] == InjectionStage.TRANSFORMED.value
    # All 40 extracted; 4 dropped during transformation
    assert res["extracted_records"] == 40
    assert res["transformed_records"] == 36
    assert res["persisted_records"] == 36
    assert res["actual_affected_count"] == 4
    assert len(res["ground_truth"]["transformation_dropped_ids"]) == 4

    extracted_ids = _get_stage_ids(temp_db, "TEST_CF05", "EXTRACTED")
    transformed_ids = _get_stage_ids(temp_db, "TEST_CF05", "TRANSFORMED")
    assert len(extracted_ids) == 40
    assert len(transformed_ids) == 36
    assert extracted_ids - transformed_ids == set(res["ground_truth"]["transformation_dropped_ids"])

    # Not classified as source extraction loss
    assert res["evaluation_metrics"]["record_loss_detection"]["detected_affected_count"] == 0
    assert res["rca_primary_cause"] == "SCHEMA_MAPPING_MISMATCH"
    assert res["precision"] == 1.0
    assert res["recall"] == 1.0


# ===========================================================================
# 6. CF-06: SCHEMA / VALUE VIOLATION (BOTH SUBCASES)
# ===========================================================================

def test_cf06_value_violation_vs_structural_schema_violation(temp_db):
    pool = _build_hospital_pool(40)

    # Subcase A: Value violation
    res_val = run_single_experiment(
        experiment_id="TEST_CF06_VAL",
        records_pool=pool,
        mode=FailureMode.SCHEMA_VIOLATION,
        loss_percentage=10.0,
        subcase=SchemaViolationSubcase.VALUE_VIOLATION.value,
        storage=temp_db,
        scenario_id="CF-06A",
    )
    assert res_val["subcase"] == SchemaViolationSubcase.VALUE_VIOLATION.value
    assert res_val["quarantined_records"] == 4
    assert res_val["persisted_records"] == 36
    assert "NEGATIVE_NUMERIC_VALUE" in res_val["quarantine_error_types"] or "INVALID_COORDINATES" in res_val["quarantine_error_types"]
    assert res_val["ground_truth"]["original_schema"] == res_val["ground_truth"]["modified_schema"]
    assert res_val["precision"] == 1.0
    assert res_val["recall"] == 1.0
    assert res_val["rca_primary_cause"] == "VALUE_VALIDATION_FAILURE"

    # Subcase B: Structural schema violation
    res_struct = run_single_experiment(
        experiment_id="TEST_CF06_STRUCT",
        records_pool=pool,
        mode=FailureMode.SCHEMA_VIOLATION,
        loss_percentage=10.0,
        subcase=SchemaViolationSubcase.STRUCTURAL_SCHEMA_VIOLATION.value,
        renamed_columns={"entity_name": "facility_title_breaking"},
        storage=temp_db,
        scenario_id="CF-06B",
    )
    assert res_struct["subcase"] == SchemaViolationSubcase.STRUCTURAL_SCHEMA_VIOLATION.value
    assert res_struct["quarantined_records"] == 4
    assert res_struct["persisted_records"] == 36
    assert "MISSING_REQUIRED_FIELD" in res_struct["quarantine_error_types"]
    assert "facility_title_breaking" in res_struct["mapping_unmapped_fields"]
    assert "entity_name" in res_struct["ground_truth"]["original_schema"]
    assert "entity_name" not in res_struct["ground_truth"]["modified_schema"]
    assert "facility_title_breaking" in res_struct["ground_truth"]["modified_schema"]
    assert res_struct["precision"] == 1.0
    assert res_struct["recall"] == 1.0


# ===========================================================================
# 7. CF-07: DUPLICATE DELIVERY & NETWORK TRANSPORT LOSS
# ===========================================================================

def test_cf07_duplicate_delivery_detected_before_upsert(temp_db):
    pool = _build_hospital_pool(40)
    res = run_single_experiment(
        experiment_id="TEST_CF07_DUP",
        records_pool=pool,
        mode=FailureMode.DUPLICATE_INJECTION,
        loss_percentage=10.0,
        duplicate_percentage=10.0,
        storage=temp_db,
        scenario_id="CF-07A",
    )

    # UPSERT keeps 40 unique rows in destination_records, yet 44 total deliveries were observed pre-persistence
    assert res["stage_counts"]["sent_deliveries_total"] == 44
    assert res["detected_duplicate_extra_count"] == 4
    assert res["persisted_records"] == 40
    assert len(res["ground_truth"]["duplicate_occurrence_counts"]) == 4
    assert res["is_silent_failure"] is True
    assert res["precision"] == 1.0
    assert res["recall"] == 1.0


def test_cf07_network_transport_loss_ledger_evidence(temp_db):
    pool = _build_hospital_pool(40)
    res = run_single_experiment(
        experiment_id="TEST_CF07_NET",
        records_pool=pool,
        mode=FailureMode.NETWORK_TRANSPORT_LOSS,
        loss_percentage=10.0,
        transport_loss_percentage=10.0,
        storage=temp_db,
        scenario_id="CF-07B",
    )

    assert res["sent_records"] == 40
    assert res["received_records"] == 36
    assert res["persisted_records"] == 36
    sent_ids = _get_stage_ids(temp_db, "TEST_CF07_NET", "SENT")
    recv_ids = _get_stage_ids(temp_db, "TEST_CF07_NET", "RECEIVED")
    assert sent_ids - recv_ids == set(res["ground_truth"]["sent_but_not_received_ids"])
    assert res["rca_primary_cause"] == "NETWORK_TRANSPORT_DROP"
    assert res["is_silent_failure"] is True
    assert res["precision"] == 1.0
    assert res["recall"] == 1.0


def test_cf07_combined_duplicate_and_network_transport_loss(temp_db):
    pool = _build_hospital_pool(40)
    res = run_single_experiment(
        experiment_id="TEST_CF07_COMBINED",
        records_pool=pool,
        mode=FailureMode.DUPLICATE_AND_TRANSPORT_LOSS,
        duplicate_percentage=10.0,
        transport_loss_percentage=10.0,
        storage=temp_db,
        scenario_id="CF-07",
    )

    assert res["detected_duplicate_extra_count"] == 4
    assert res["sent_records"] == 40
    assert res["received_records"] == 36
    assert res["persisted_records"] == 36
    assert res["precision"] == 1.0
    assert res["recall"] == 1.0


# ===========================================================================
# 8. CF-08: PARTIAL DESTINATION PERSISTENCE
# ===========================================================================

def test_cf08_partial_destination_persistence(temp_db):
    pool = _build_hospital_pool(40)
    res = run_single_experiment(
        experiment_id="TEST_CF08",
        records_pool=pool,
        mode=FailureMode.PARTIAL_PERSISTENCE,
        loss_percentage=10.0,
        storage=temp_db,
        scenario_id="CF-08",
    )

    assert res["injection_stage"] == InjectionStage.PERSISTED.value
    assert res["received_records"] == 40
    assert res["persisted_records"] == 36
    assert res["stage_counts"]["skipped_persistence"] == 4

    recv_ids = _get_stage_ids(temp_db, "TEST_CF08", "RECEIVED")
    persisted_ids = _get_stage_ids(temp_db, "TEST_CF08", "PERSISTED")
    skipped_ids = set(res["ground_truth"]["received_but_not_persisted_ids"])

    assert len(skipped_ids) == 4
    assert recv_ids - persisted_ids == skipped_ids

    # Confirm skipped records were NOT persisted in destination_records
    for rid in skipped_ids:
        assert temp_db.get_record("canonical_hospital_directory", rid) is None

    assert res["rca_primary_cause"] == "DESTINATION_PERSISTENCE_FAILURE"
    assert res["precision"] == 1.0
    assert res["recall"] == 1.0


# ===========================================================================
# 9. REPRODUCIBILITY, LOCAL RNG ISOLATION, & MINIMUM-ONE POLICY
# ===========================================================================

def test_reproducibility_and_global_rng_isolation():
    pool = _build_hospital_pool(50)

    # Set an explicit global random state and confirm it is untouched
    random.seed(99999)
    before_state = random.getstate()

    inj1 = ControlledFailureInjector(seed=1234)
    inj2 = ControlledFailureInjector(seed=1234)
    inj3 = ControlledFailureInjector(seed=5678)

    out1 = inj1.apply(pool, mode=FailureMode.ATTRIBUTE_NULLIFICATION, loss_percentage=10.0)
    out2 = inj2.apply(pool, mode=FailureMode.ATTRIBUTE_NULLIFICATION, loss_percentage=10.0)
    out3 = inj3.apply(pool, mode=FailureMode.ATTRIBUTE_NULLIFICATION, loss_percentage=10.0)

    after_state = random.getstate()
    assert before_state == after_state

    assert inj1.ground_truth.corrupted_record_ids == inj2.ground_truth.corrupted_record_ids
    assert inj1.ground_truth.corrupted_record_ids != inj3.ground_truth.corrupted_record_ids
    assert len(out1) == len(out2) == len(out3) == 50


def test_stable_seed_and_minimum_one_policy():
    assert derive_stable_seed("CF-01:test") == derive_stable_seed("CF-01:test")
    assert derive_stable_seed("CF-01:test") != derive_stable_seed("CF-02:test")

    small_pool = _build_hospital_pool(5)
    inj = ControlledFailureInjector(seed=42, minimum_one=True)
    inj.apply(small_pool, mode=FailureMode.ATTRIBUTE_NULLIFICATION, loss_percentage=5.0)
    assert inj.ground_truth.actual_affected_count == 1
    assert inj.ground_truth.actual_affected_percentage == 20.0


# ===========================================================================
# 10. METRICS EDGE CASES & DATABASE ISOLATION SAFEGUARDS
# ===========================================================================

def test_metrics_undefined_cases_return_na():
    m = compute_classification_metrics(set(), set())
    assert m["precision"] == "N/A"
    assert m["recall"] == "N/A"
    assert m["f1_score"] == "N/A"
    assert m["detection_status"] == "NOT_APPLICABLE"


def test_experiment_runner_refuses_production_database(monkeypatch):
    prod_path = get_default_database_path()
    # 1. Experiment runner must refuse production DB even without TEST_MODE env var
    monkeypatch.delenv("DATA_PIPELINE_TEST_MODE", raising=False)
    prod_storage = SQLiteDestinationStorage(db_path=prod_path)
    with pytest.raises(RuntimeError, match="production database"):
        resolve_experiment_storage(prod_storage)

    # 2. Storage layer itself must refuse production DB when DATA_PIPELINE_TEST_MODE is enabled
    monkeypatch.setenv("DATA_PIPELINE_TEST_MODE", "true")
    with pytest.raises(RuntimeError, match="production database"):
        SQLiteDestinationStorage(db_path=prod_path)


def test_core_scenarios_list_covers_all_eight_scenarios():
    ids = {s.scenario_id for s in CORE_EXPERIMENT_SCENARIOS}
    for required in ("CLEAN", "CF-01", "CF-02", "CF-03", "CF-04", "CF-05", "CF-07", "CF-08"):
        assert required in ids
    assert "CF-06A" in ids and "CF-06B" in ids


# ===========================================================================
# 11. GEOGRAPHIC RECORD DROPOUT VS GEOGRAPHIC ATTRIBUTE NULLIFICATION
# ===========================================================================

def test_geographic_record_dropout_vs_attribute_nullification(temp_db):
    pool = _build_hospital_pool(40)  # 10 rows per district

    # 1. Geographic Record Dropout: entire matching district records are removed
    res_drop = run_single_experiment(
        experiment_id="TEST_GEO_RECORD_DROPOUT",
        records_pool=pool,
        mode=FailureMode.GEOGRAPHIC_DROPOUT,
        target_district="South Andaman",
        storage=temp_db,
        scenario_id="CF-03",
    )
    assert res_drop["defect_mechanism"] == "GEOGRAPHIC_RECORD_DROPOUT"
    assert res_drop["ground_truth"]["defect_mechanism"] == "GEOGRAPHIC_RECORD_DROPOUT"
    assert res_drop["expected_records"] == 40
    assert res_drop["extracted_records"] == 30
    assert res_drop["persisted_records"] == 30
    assert res_drop["detected_missing_count"] == 10
    assert res_drop["new_nullifications_count"] == 0
    # Surviving records keep intact geographic attributes
    for batch in temp_db.iter_records_for_run("TEST_GEO_RECORD_DROPOUT", "canonical_hospital_directory"):
        for rec in batch:
            assert rec.get("district") is not None and str(rec.get("district")).strip() != ""
            assert str(rec.get("district")) != "South Andaman"

    # 2. Geographic Attribute Nullification: records are preserved, geo attribute values become NULL
    res_null = run_single_experiment(
        experiment_id="TEST_GEO_ATTR_NULLIFICATION",
        records_pool=pool,
        mode=FailureMode.ATTRIBUTE_NULLIFICATION,
        loss_percentage=10.0,
        target_fields=["district"],
        storage=temp_db,
        scenario_id="CF-04-GEO",
    )
    assert res_null["defect_mechanism"] == "GEOGRAPHIC_ATTRIBUTE_NULLIFICATION"
    assert res_null["ground_truth"]["defect_mechanism"] == "GEOGRAPHIC_ATTRIBUTE_NULLIFICATION"
    assert res_null["expected_records"] == 40
    assert res_null["extracted_records"] == 40
    assert res_null["persisted_records"] == 40
    assert res_null["detected_missing_count"] == 0
    assert res_null["actual_affected_count"] == 4
    assert res_null["new_nullifications_count"] == 4
    assert res_null["detected_null_fields"] == ["district"]
    assert res_null["rca_primary_cause"] == "GEOGRAPHIC_ATTRIBUTE_NULLIFICATION"


def test_clean_run_preserves_original_source_dqi_and_pipeline_dqi(temp_db):
    pool = _build_hospital_pool(40)
    res = run_single_experiment(
        experiment_id="TEST_CLEAN_DQI_PAIR",
        records_pool=pool,
        mode=FailureMode.CLEAN,
        loss_percentage=0.0,
        storage=temp_db,
        scenario_id="CLEAN",
        manifest_expected_records=30273,
    )
    assert res["original_source_dqi"] is not None
    assert res["current_pipeline_dqi"] == res["dqi_score"]
    assert res["dqi_degradation"] == 0.0
    qp = temp_db.get_quality_profile("TEST_CLEAN_DQI_PAIR", "canonical_hospital_directory")
    assert qp is not None
    assert qp["summary"]["original_source_dqi"] == res["original_source_dqi"]
    assert qp["summary"]["current_pipeline_dqi"] == res["current_pipeline_dqi"]
    assert qp["summary"]["dqi_degradation"] == 0.0
