
from failure_detector.anomaly_detector import AnomalyDetector


def make_profile(
    run_id="RUN_001",
    dqi=100.0,
    volume=100.0,
    null_inflation=None,
):
    null_inflation = null_inflation or {}

    return {
        "run_id": run_id,
        "evaluated_records_count": 100,
        "data_quality_index": dqi,
        "dimension_scores": {
            "Completeness": {
                "score": 100.0 if volume == 100 else 80.0,
                "passed": volume == 100,
                "defects_count": 0 if volume == 100 else 20,
                "metrics": {
                    "volume_completeness_pct": volume,
                },
                "observations": [],
            },
            "Validity": {
                "score": 100.0,
                "passed": True,
                "defects_count": 0,
                "metrics": {},
                "observations": [],
            },
            "Uniqueness": {
                "score": 100.0,
                "passed": True,
                "defects_count": 0,
                "metrics": {},
                "observations": [],
            },
            "Distribution": {
                "score": 100.0,
                "passed": True,
                "defects_count": 0,
                "metrics": {},
                "observations": [],
            },
        },
        "column_null_rates": {},
        "null_rate_inflation": null_inflation,
        "capacity_metrics": {},
        "summary": {
            "dataset_name": "canonical_hospital_directory",
        },
    }


def test_clean_profile_is_normal():
    detector = AnomalyDetector()

    result = detector.detect(make_profile())

    assert result.status == "NORMAL"
    assert result.is_anomaly is False


def test_volume_deficit_is_detected():
    detector = AnomalyDetector()

    result = detector.detect(
        make_profile(volume=95.0)
    )

    assert result.is_anomaly is True
    assert result.status in ("WARNING", "ALERT")
    assert any(
        "volume completeness" in item.lower()
        for item in result.evidence
    )


def test_null_inflation_is_detected():
    detector = AnomalyDetector()

    result = detector.detect(
        make_profile(null_inflation={"beds": 25.0})
    )

    assert result.is_anomaly is True
    assert "BASELINE_NULL_RATE_COMPARISON" in (
        result.detection_methods
    )


def test_empty_profile_is_critical():
    detector = AnomalyDetector()

    profile = make_profile()
    profile["evaluated_records_count"] = 0

    result = detector.detect(profile)

    assert result.status == "CRITICAL"
    assert result.is_anomaly is True


def test_insufficient_history_skips_ml():
    detector = AnomalyDetector(min_history_for_ml=30)

    history = [
        make_profile(run_id=f"HIST_{i}")
        for i in range(10)
    ]

    result = detector.detect(
        make_profile(),
        historical_profiles=history,
    )

    assert result.ml_result["available"] is False
    assert result.ml_result["history_count"] == 10


def test_result_is_json_serializable():
    import json

    result = AnomalyDetector().detect(make_profile())

    serialized = json.dumps(result.to_dict())

    assert "RUN_001" in serialized


def test_clean_partial_baseline_with_preexisting_quirks_is_normal():
    """
    Requirement 11: Clean baseline dataset must NOT be flagged as anomalous
    solely because of known baseline/pre-existing nulls, float pincode formatting,
    or partial-transfer slice distribution coverage.
    """
    from failure_detector.stage_quality_tracker import StageQualityTracker

    tracker = StageQualityTracker(run_id="RUN_CLEAN_PARTIAL", dataset_name="canonical_hospital_directory")
    clean_rows = [
        {"record_id": f"H{i}", "beds": 100.0, "doctors": 10.0, "coordinates": None, "pincode": 560001.0}
        for i in range(100)
    ]
    for st in ("SOURCE", "EXTRACTED", "TRANSFORMED", "VALIDATED", "SENT", "RECEIVED", "PERSISTED"):
        tracker.observe_stage_batch(st, clean_rows)
    stage_report = tracker.finalize()

    profile = make_profile(run_id="RUN_CLEAN_PARTIAL", dqi=55.24, volume=100.0)
    profile["summary"]["is_partial_transfer"] = True
    profile["dimension_scores"]["Validity"] = {
        "score": 0.0,
        "passed": False,
        "defects_count": 100,
        "metrics": {"negative_beds_count": 0, "negative_doctors_count": 0, "invalid_pincode_count": 100, "invalid_coordinates_count": 0},
        "observations": ["Invalid six-digit values in 'pincode': 100."],
    }
    profile["dimension_scores"]["Distribution"] = {
        "score": 5.56,
        "passed": False,
        "defects_count": 2,
        "metrics": {"beds": {"status": "SIGNIFICANT_DRIFT"}},
        "observations": ["Category coverage for 'state' is 5.56% (2 observed; 36 expected)."],
    }

    result = AnomalyDetector().detect(profile, stage_quality_report=stage_report)
    assert result.status == "NORMAL"
    assert result.is_anomaly is False
    assert result.anomaly_score == 0.0
    assert result.evidence == []
    assert len(result.pre_existing_issues) > 0


def test_stage_defects_reflected_in_evidence_and_non_saturating_scoring():
    """
    Requirement 12: New stage defects update evidence and produce proportional,
    non-saturating severity scores where larger losses score higher.
    """
    from failure_detector.stage_quality_tracker import StageQualityTracker

    def build_loss_report(run_id: str, drop_count: int):
        tracker = StageQualityTracker(run_id=run_id, dataset_name="canonical_hospital_directory")
        rows = [{"record_id": f"H{i}", "beds": 50.0, "doctors": 5.0} for i in range(100)]
        tracker.observe_stage_batch("SOURCE", rows)
        kept = rows[: 100 - drop_count]
        for st in ("EXTRACTED", "TRANSFORMED", "VALIDATED", "SENT", "RECEIVED", "PERSISTED"):
            tracker.observe_stage_batch(st, kept)
        return tracker.finalize()

    detector = AnomalyDetector()
    res_5 = detector.detect(
        make_profile(run_id="RUN_5PCT", volume=95.0),
        stage_quality_report=build_loss_report("RUN_5PCT", 5),
    )
    res_30 = detector.detect(
        make_profile(run_id="RUN_30PCT", volume=70.0),
        stage_quality_report=build_loss_report("RUN_30PCT", 30),
    )

    assert res_5.is_anomaly is True
    assert res_30.is_anomaly is True
    assert 0.0 < res_5.anomaly_score < res_30.anomaly_score < 100.0
    assert "STAGE_AWARE_TRACKING" in res_5.detection_methods
    assert res_5.stage_attribution["silent_loss_count"] == 5
    assert res_30.stage_attribution["silent_loss_count"] == 30

