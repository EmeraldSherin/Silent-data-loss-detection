
"""
Unit and Integration Tests for Phase 5: Failure Analysis & Root Cause.

Tests:
1. Multi-dimensional quality profiling.
2. Attribute null-rate inflation detection.
3. Dataset-specific quality validation.
4. Identifier uniqueness across all four datasets.
5. Empty dataset and missing baseline handling.
6. Multi-tier severity classification.
7. Multi-run progression tracking.
8. Deterministic evidence-based root-cause diagnosis.
"""

import pytest

from destination.storage import SQLiteDestinationStorage
from failure_detector.quality_checks import DataQualityProfiler, HOSPITAL_BASELINE

from failure_detector.severity import (
    SeverityEvaluator,
    SeverityLevel,
    ProgressionPattern,
    RunMetricSnapshot,
)

from failure_detector.root_cause import (
    DeterministicRootCauseAnalyzer,
    RootCauseConfidence,
)


# ---------------------------------------------------------------------
# FIXTURES
# ---------------------------------------------------------------------

@pytest.fixture
def temp_storage(tmp_path):
    db_file = tmp_path / "test_analysis.db"
    return SQLiteDestinationStorage(db_path=db_file)


@pytest.fixture
def clean_records():
    return [
        {
            "record_id": str(i),
            "entity_name": f"Hospital {i}",
            "state": "Karnataka",
            "district": "Bengaluru Urban" if i <= 15 else "Mysuru",
            "beds": 100.0 + i,
            "doctors": 10.0,
            "coordinates": "12.9716, 77.5946",
        }
        for i in range(1, 21)
    ]


@pytest.fixture
def aadhaar_enrolment_records():
    return [
        {
            "source_row_number": str(i),
            "date": "2026-01-01",
            "state": "Tamil Nadu",
            "district": "Coimbatore",
            "pincode": "641001",
            "enrolment_age_0_5": 10,
            "enrolment_age_5_17": 20,
            "enrolment_age_18_plus": 30,
            "total_enrolments": 60,
        }
        for i in range(1, 11)
    ]


@pytest.fixture
def aadhaar_demographic_records():
    return [
        {
            "source_row_number": str(i),
            "date": "2026-01-01",
            "state": "Tamil Nadu",
            "district": "Coimbatore",
            "pincode": "641001",
            "demographic_age_5_17": 15,
            "demographic_age_18_plus": 25,
        }
        for i in range(1, 11)
    ]


@pytest.fixture
def commodity_stock_records():
    return [
        {
            "source_record_id": f"SRC_{i:07d}",
            "commodity_id": "COM_001",
            "commodity_name": "Rice",
            "observation_date": "2026-01-01",
            "region_name": "South",
            "district_name": "Coimbatore",
            "total_stock": 1000,
            "commodity_stock": 500,
            "stock": 500,
        }
        for i in range(1, 11)
    ]


# =====================================================================
# 1. HOSPITAL DATA QUALITY TESTS
# =====================================================================

def test_quality_profiler_clean_records(clean_records):
    profiler = DataQualityProfiler()

    profile = profiler.profile_records(
        run_id="RUN_CLEAN_PROF",
        records=clean_records,
        expected_records_count=20,
        dataset_name="canonical_hospital_directory",
    )

    assert profile.data_quality_index >= 98.0
    assert profile.summary["overall_status"] == "EXCELLENT"
    assert profile.dimension_scores["Completeness"].score == 100.0
    assert profile.dimension_scores["Validity"].score == 100.0
    assert profile.dimension_scores["Uniqueness"].score == 100.0


def test_quality_profiler_null_inflation(clean_records):
    corrupted = [dict(record) for record in clean_records]

    for record in corrupted[:10]:
        record["beds"] = None

    profiler = DataQualityProfiler(baseline=HOSPITAL_BASELINE)

    profile = profiler.profile_records(
        run_id="RUN_NULL_PROF",
        records=corrupted,
        expected_records_count=20,
        dataset_name="canonical_hospital_directory",
    )

    assert "beds" in profile.null_rate_inflation
    assert profile.null_rate_inflation["beds"] >= 45.0
    assert profile.data_quality_index < 98.0

    assert any(
        "null inflation in 'beds'" in observation
        for observation in profile.dimension_scores[
            "Completeness"
        ].observations
    )


def test_quality_profiler_catches_invalid_hospital_values(clean_records):
    bad_data = [dict(record) for record in clean_records]

    bad_data[0]["beds"] = -50.0
    bad_data[1]["coordinates"] = "Error"

    profiler = DataQualityProfiler()

    profile = profiler.profile_records(
        run_id="RUN_VAL_PROF",
        records=bad_data,
        expected_records_count=20,
        dataset_name="canonical_hospital_directory",
    )

    assert profile.dimension_scores["Validity"].defects_count == 2
    assert profile.dimension_scores["Validity"].score < 100.0


# =====================================================================
# 2. AADHAAR ENROLMENT QUALITY TESTS
# =====================================================================

def test_aadhaar_enrolment_clean_records(aadhaar_enrolment_records):
    profiler = DataQualityProfiler()

    profile = profiler.profile_records(
        run_id="RUN_AADHAAR_ENROLMENT",
        records=aadhaar_enrolment_records,
        expected_records_count=10,
        dataset_name="aadhaar_enrolment",
    )

    assert profile.evaluated_records_count == 10
    assert profile.dimension_scores["Completeness"].score == 100.0
    assert profile.dimension_scores["Validity"].score == 100.0
    assert profile.dimension_scores["Uniqueness"].score == 100.0
    assert profile.summary["dataset_name"] == "aadhaar_enrolment"


def test_aadhaar_enrolment_duplicate_identifiers(
    aadhaar_enrolment_records,
):
    corrupted = [dict(record) for record in aadhaar_enrolment_records]

    corrupted[1]["source_row_number"] = corrupted[0]["source_row_number"]

    profile = DataQualityProfiler().profile_records(
        run_id="RUN_AADHAAR_DUP",
        records=corrupted,
        expected_records_count=10,
        dataset_name="aadhaar_enrolment",
    )

    assert profile.dimension_scores["Uniqueness"].defects_count == 1
    assert profile.dimension_scores["Uniqueness"].score < 100.0


def test_aadhaar_enrolment_negative_values(
    aadhaar_enrolment_records,
):
    corrupted = [dict(record) for record in aadhaar_enrolment_records]

    corrupted[0]["enrolment_age_0_5"] = -5

    profile = DataQualityProfiler().profile_records(
        run_id="RUN_AADHAAR_INVALID",
        records=corrupted,
        expected_records_count=10,
        dataset_name="aadhaar_enrolment",
    )

    assert profile.dimension_scores["Validity"].defects_count == 1


def test_aadhaar_enrolment_missing_required_field(
    aadhaar_enrolment_records,
):
    corrupted = [dict(record) for record in aadhaar_enrolment_records]

    for record in corrupted:
        record.pop("total_enrolments")

    profile = DataQualityProfiler().profile_records(
        run_id="RUN_AADHAAR_MISSING",
        records=corrupted,
        expected_records_count=10,
        dataset_name="aadhaar_enrolment",
    )

    assert "total_enrolments" in (
        profile.dimension_scores["Completeness"]
        .metrics["missing_required_fields"]
    )

    assert profile.dimension_scores["Completeness"].score < 100.0


# =====================================================================
# 3. AADHAAR DEMOGRAPHIC QUALITY TESTS
# =====================================================================

def test_aadhaar_demographic_clean_records(
    aadhaar_demographic_records,
):
    profile = DataQualityProfiler().profile_records(
        run_id="RUN_DEMOGRAPHIC",
        records=aadhaar_demographic_records,
        expected_records_count=10,
        dataset_name="aadhaar_demographic",
    )

    assert profile.dimension_scores["Completeness"].score == 100.0
    assert profile.dimension_scores["Validity"].score == 100.0
    assert profile.dimension_scores["Uniqueness"].score == 100.0


def test_aadhaar_demographic_invalid_date(
    aadhaar_demographic_records,
):
    corrupted = [dict(record) for record in aadhaar_demographic_records]

    corrupted[0]["date"] = "not-a-date"

    profile = DataQualityProfiler().profile_records(
        run_id="RUN_DEMOGRAPHIC_DATE",
        records=corrupted,
        expected_records_count=10,
        dataset_name="aadhaar_demographic",
    )

    assert profile.dimension_scores["Validity"].defects_count == 1
    assert profile.dimension_scores["Validity"].score < 100.0


def test_aadhaar_demographic_missing_identifier(
    aadhaar_demographic_records,
):
    corrupted = [dict(record) for record in aadhaar_demographic_records]

    corrupted[0]["source_row_number"] = None

    profile = DataQualityProfiler().profile_records(
        run_id="RUN_DEMOGRAPHIC_ID",
        records=corrupted,
        expected_records_count=10,
        dataset_name="aadhaar_demographic",
    )

    assert profile.dimension_scores["Uniqueness"].defects_count == 1


# =====================================================================
# 4. COMMODITY STOCK QUALITY TESTS
# =====================================================================

def test_commodity_stock_clean_records(commodity_stock_records):
    profile = DataQualityProfiler().profile_records(
        run_id="RUN_COMMODITY",
        records=commodity_stock_records,
        expected_records_count=10,
        dataset_name="commodity_stock",
    )

    assert profile.dimension_scores["Completeness"].score == 100.0
    assert profile.dimension_scores["Validity"].score == 100.0
    assert profile.dimension_scores["Uniqueness"].score == 100.0
    assert profile.summary["dataset_name"] == "commodity_stock"


def test_commodity_stock_string_identifier_duplicate(
    commodity_stock_records,
):
    corrupted = [dict(record) for record in commodity_stock_records]

    corrupted[1]["source_record_id"] = corrupted[0]["source_record_id"]

    profile = DataQualityProfiler().profile_records(
        run_id="RUN_COMMODITY_DUP",
        records=corrupted,
        expected_records_count=10,
        dataset_name="commodity_stock",
    )

    assert profile.dimension_scores["Uniqueness"].defects_count == 1
    assert (
        profile.dimension_scores["Uniqueness"]
        .metrics["identifier_field"] == "source_record_id"
    )


def test_commodity_stock_negative_values(commodity_stock_records):
    corrupted = [dict(record) for record in commodity_stock_records]

    corrupted[0]["stock"] = -100

    profile = DataQualityProfiler().profile_records(
        run_id="RUN_COMMODITY_INVALID",
        records=corrupted,
        expected_records_count=10,
        dataset_name="commodity_stock",
    )

    assert profile.dimension_scores["Validity"].defects_count == 1


# =====================================================================
# 5. GENERIC PROFILER AND BASELINE TESTS
# =====================================================================

def test_dataset_baseline_isolation(
    aadhaar_enrolment_records,
    commodity_stock_records,
):
    profiler = DataQualityProfiler()

    aadhaar_profile = profiler.profile_records(
        run_id="RUN_AADHAAR_BASELINE",
        records=aadhaar_enrolment_records,
        expected_records_count=10,
        dataset_name="aadhaar_enrolment",
    )

    commodity_profile = profiler.profile_records(
        run_id="RUN_COMMODITY_BASELINE",
        records=commodity_stock_records,
        expected_records_count=10,
        dataset_name="commodity_stock",
    )

    assert aadhaar_profile.summary["baseline_available"] is False
    assert commodity_profile.summary["baseline_available"] is False

    assert aadhaar_profile.dimension_scores["Completeness"].score == 100.0
    assert commodity_profile.dimension_scores["Completeness"].score == 100.0


def test_record_count_deficit(clean_records):
    profiler = DataQualityProfiler()

    profile = profiler.profile_records(
        run_id="RUN_COUNT_DEFICIT",
        records=clean_records[:15],
        expected_records_count=20,
        dataset_name="canonical_hospital_directory",
    )

    metrics = profile.dimension_scores["Completeness"].metrics

    assert metrics["missing_records_count"] == 5
    assert metrics["volume_completeness_pct"] == 75.0


def test_obsolete_canonical_hospital_rejected():
    profiler = DataQualityProfiler()
    with pytest.raises(ValueError, match="Obsolete dataset identifier"):
        profiler.profile_records(
            run_id="RUN_REJECT",
            records=[],
            expected_records_count=10,
            dataset_name="canonical_hospital",
        )


def test_empty_dataset_safe_handling():
    profile = DataQualityProfiler().profile_records(
        run_id="RUN_EMPTY",
        records=[],
        expected_records_count=10,
        dataset_name="aadhaar_enrolment",
    )

    assert profile.evaluated_records_count == 0
    assert profile.data_quality_index == 0.0
    assert profile.summary["overall_status"] == "EMPTY_DATASET"


# =====================================================================
# 6. SEVERITY CLASSIFICATION
# =====================================================================

def test_severity_classification():
    evaluator = SeverityEvaluator()

    assert evaluator.classify_severity(
        loss_rate_pct=0.0, dqi=100.0
    ) == SeverityLevel.NORMAL

    assert evaluator.classify_severity(
        loss_rate_pct=2.5, dqi=92.0
    ) == SeverityLevel.MEDIUM

    assert evaluator.classify_severity(
        loss_rate_pct=7.5, dqi=80.0
    ) == SeverityLevel.CRITICAL


# =====================================================================
# 7. FAILURE PROGRESSION
# =====================================================================

def test_progression_escalating_failure():
    evaluator = SeverityEvaluator()

    history = [
        RunMetricSnapshot(
            run_id="R1",
            timestamp="2026-10-20T01:00:00Z",
            loss_rate_pct=0.5,
            data_quality_index=98.0,
        ),
        RunMetricSnapshot(
            run_id="R2",
            timestamp="2026-10-20T02:00:00Z",
            loss_rate_pct=1.8,
            data_quality_index=94.0,
        ),
        RunMetricSnapshot(
            run_id="R3",
            timestamp="2026-10-20T03:00:00Z",
            loss_rate_pct=4.5,
            data_quality_index=89.0,
        ),
    ]

    progression = evaluator.analyze_progression(history)

    assert progression.pattern == ProgressionPattern.ESCALATING_FAILURE
    assert progression.is_escalating is True
    assert progression.loss_velocity > 0.0
    assert progression.loss_acceleration > 0.0


def test_progression_transient_hiccup():
    evaluator = SeverityEvaluator()

    history = [
        RunMetricSnapshot(
            run_id="R1",
            timestamp="2026-10-20T01:00:00Z",
            loss_rate_pct=0.0,
            data_quality_index=100.0,
        ),
        RunMetricSnapshot(
            run_id="R2",
            timestamp="2026-10-20T02:00:00Z",
            loss_rate_pct=3.0,
            data_quality_index=92.0,
        ),
        RunMetricSnapshot(
            run_id="R3",
            timestamp="2026-10-20T03:00:00Z",
            loss_rate_pct=0.0,
            data_quality_index=100.0,
        ),
    ]

    progression = evaluator.analyze_progression(history)

    assert progression.pattern in (
        ProgressionPattern.TRANSIENT_HICCUP,
        ProgressionPattern.RECOVERING,
    )
    assert progression.is_escalating is False


# =====================================================================
# 8. ROOT CAUSE ANALYSIS
# =====================================================================

def test_root_cause_extraction_truncation(temp_storage):
    run_id = "RUN_RC_TRUNC_01"

    temp_storage.create_run(
        run_id=run_id,
        source_system="HOSPITAL_DIRECTORY",
        expected_records_count=100,
    )

    temp_storage.update_run(
        run_id=run_id,
        status="COMPLETED",
        extracted_count=80,
        transformed_count=80,
        validated_count=80,
        sent_count=80,
        received_count=80,
        persisted_count=80,
    )

    analyzer = DeterministicRootCauseAnalyzer(storage=temp_storage)
    report = analyzer.analyze_run(run_id=run_id)

    assert report.primary_cause.cause_code == "SOURCE_EXTRACTION_TRUNCATION"
    assert report.primary_cause.confidence in (
        RootCauseConfidence.CONFIRMED,
        RootCauseConfidence.PROBABLE,
    )
    assert report.primary_cause.stage_origin == "EXTRACTION"
    assert report.is_silent_failure is True
    assert "gap is 20 records" in report.primary_cause.evidence_summary


def test_root_cause_transport_drop(temp_storage):
    run_id = "RUN_RC_NET_01"

    temp_storage.create_run(
        run_id=run_id,
        source_system="HOSPITAL_DIRECTORY",
        expected_records_count=100,
    )

    temp_storage.update_run(
        run_id=run_id,
        status="COMPLETED",
        extracted_count=100,
        transformed_count=100,
        validated_count=100,
        sent_count=100,
        received_count=90,
        persisted_count=90,
    )

    analyzer = DeterministicRootCauseAnalyzer(storage=temp_storage)
    report = analyzer.analyze_run(run_id=run_id)

    assert report.primary_cause.cause_code == "NETWORK_TRANSPORT_DROP"
    assert report.primary_cause.stage_origin == "TRANSPORT"
    assert report.is_silent_failure is True


def test_root_cause_clean_run(temp_storage):
    run_id = "RUN_RC_CLEAN_01"

    temp_storage.create_run(
        run_id=run_id,
        source_system="HOSPITAL_DIRECTORY",
        expected_records_count=100,
    )

    temp_storage.update_run(
        run_id=run_id,
        status="COMPLETED",
        extracted_count=100,
        transformed_count=100,
        validated_count=100,
        sent_count=100,
        received_count=100,
        persisted_count=100,
    )

    analyzer = DeterministicRootCauseAnalyzer(storage=temp_storage)
    report = analyzer.analyze_run(run_id=run_id)

    assert report.primary_cause.cause_code == "PIPELINE_HEALTHY"
    assert report.is_silent_failure is False
