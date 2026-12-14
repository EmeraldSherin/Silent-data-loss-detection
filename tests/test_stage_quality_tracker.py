"""
tests/test_stage_quality_tracker.py

Focused unit tests for StageQualityTracker covering:
1. Source NULL remains NULL -> no new nullification.
2. Source non-NULL becomes NULL at extraction -> extraction attribution.
3. Source non-NULL becomes NULL at transformation -> transformation attribution.
4. Source NULL remains NULL through all stages -> pre-existing issue only.
5. Duplicate exists in source -> pre-existing source duplicate, not newly introduced.
6. Duplicate appears during transformation -> transformation attribution.
7. Duplicate occurs during transaction delivery -> transaction attribution.
8. Duplicate appears during persistence -> persistence attribution.
9. Duplicate IDs across separate batches are detected globally.
10. Intentionally quarantined records are not counted as silent losses.
11. Raw sensitive values are not persisted in tracker state/reports.
"""

from __future__ import annotations

from failure_detector.stage_quality_tracker import StageQualityTracker


def _rec(rid: str, beds=100, doctors=10, coordinates="12.97, 77.59"):
    return {
        "record_id": rid,
        "beds": beds,
        "doctors": doctors,
        "coordinates": coordinates,
    }


# ---------------------------------------------------------------------------
# NULLIFICATION TRANSITION TESTS (1 - 4)
# ---------------------------------------------------------------------------

def test_null_transitions_preexisting_vs_extraction_vs_transformation():
    """
    Reproduces the exact specification table:
    - H001: NULL -> NULL -> NULL => pre-existing null; not a new defect
    - H002: 500  -> 500  -> NULL => new nullification at TRANSFORMED
    - H003: 300  -> NULL -> NULL => new nullification at EXTRACTED (first stage only)
    - H004: NULL -> NULL -> NULL => pre-existing null; not a new defect
    """
    tracker = StageQualityTracker(run_id="RUN_NULL_SPEC", dataset_name="canonical_hospital_directory")

    tracker.observe_stage_batch("SOURCE", [
        _rec("H001", beds=None),
        _rec("H002", beds=500),
        _rec("H003", beds=300),
        _rec("H004", beds=None),
    ])
    tracker.observe_stage_batch("EXTRACTED", [
        _rec("H001", beds=None),
        _rec("H002", beds=500),
        _rec("H003", beds=None),
        _rec("H004", beds=None),
    ])
    tracker.observe_stage_batch("TRANSFORMED", [
        _rec("H001", beds=None),
        _rec("H002", beds=None),
        _rec("H003", beds=None),
        _rec("H004", beds=None),
    ])

    report = tracker.finalize()

    assert report.pre_existing_source_nulls_by_field == {"beds": 2}
    assert report.pre_existing_source_nulls_total == 2
    assert report.newly_introduced_nullifications_total == 2
    assert report.newly_introduced_nullifications_by_stage == {
        "EXTRACTED": 1,
        "TRANSFORMED": 1,
    }
    assert report.newly_introduced_nullifications_by_field == {"beds": 2}
    assert report.new_nullified_record_ids == ["H002", "H003"]

    events_by_id = {e["record_id"]: e for e in report.new_nullification_events}
    assert events_by_id["H002"]["origin_stage"] == "TRANSFORMED"
    assert events_by_id["H003"]["origin_stage"] == "EXTRACTED"
    assert "H001" not in events_by_id
    assert "H004" not in events_by_id


def test_source_null_remains_null_through_all_stages_preexisting_only():
    tracker = StageQualityTracker(run_id="RUN_NULL_ALL_STAGES")
    stages = ("SOURCE", "EXTRACTED", "TRANSFORMED", "VALIDATED", "SENT", "RECEIVED", "PERSISTED")
    for st in stages:
        tracker.observe_stage_batch(st, [_rec("H001", beds=100, coordinates=None)])

    report = tracker.finalize()
    assert report.pre_existing_source_nulls_by_field == {"coordinates": 1}
    assert report.newly_introduced_nullifications_total == 0
    assert report.new_nullification_events == []
    assert report.new_nullified_record_ids == []


def test_tracker_does_not_store_raw_sensitive_values():
    tracker = StageQualityTracker(run_id="RUN_PRIVACY")
    secret_record = {
        "record_id": "H999",
        "beds": 42,
        "coordinates": "SENSITIVE_SECRET_VALUE",
    }
    tracker.observe_stage_batch("SOURCE", [secret_record])
    tracker.observe_stage_batch("TRANSFORMED", [{"record_id": "H999", "beds": 42, "coordinates": None}])
    report = tracker.finalize()

    # Neither internal null state nor finalized report contains raw field values
    assert tracker._stage_null_states["SOURCE"]["H999"]["coordinates"] is False
    assert tracker._stage_null_states["TRANSFORMED"]["H999"]["coordinates"] is True
    assert "SENSITIVE_SECRET_VALUE" not in str(report.to_dict())


# ---------------------------------------------------------------------------
# DUPLICATE ATTRIBUTION TESTS (5 - 9)
# ---------------------------------------------------------------------------

def test_source_duplicate_is_preexisting_not_newly_introduced():
    tracker = StageQualityTracker(run_id="RUN_DUP_SRC")
    dup_rows = [_rec("H001"), _rec("H001"), _rec("H002")]
    for st in ("SOURCE", "EXTRACTED", "TRANSFORMED", "VALIDATED", "SENT", "RECEIVED"):
        tracker.observe_stage_batch(st, dup_rows)
    # Destination uses UPSERT -> 2 unique rows persisted
    tracker.observe_stage_batch("PERSISTED", [_rec("H001"), _rec("H002")])

    report = tracker.finalize()
    assert report.source_duplicates_extra_count == 1
    assert report.source_duplicate_record_ids == ["H001"]
    assert report.newly_introduced_duplicates_total == 0
    assert report.newly_introduced_duplicates_by_stage == {}


def test_transformation_duplicate_attributed_to_transformed():
    tracker = StageQualityTracker(run_id="RUN_DUP_TRANS")
    base = [_rec("H001"), _rec("H002")]
    tracker.observe_stage_batch("SOURCE", base)
    tracker.observe_stage_batch("EXTRACTED", base)
    tracker.observe_stage_batch("TRANSFORMED", [_rec("H001"), _rec("H002"), _rec("H002")])
    tracker.observe_stage_batch("VALIDATED", [_rec("H001"), _rec("H002"), _rec("H002")])
    tracker.observe_stage_batch("SENT", [_rec("H001"), _rec("H002"), _rec("H002")])
    tracker.observe_stage_batch("RECEIVED", [_rec("H001"), _rec("H002"), _rec("H002")])
    tracker.observe_stage_batch("PERSISTED", base)

    report = tracker.finalize()
    assert report.source_duplicates_extra_count == 0
    assert report.newly_introduced_duplicates_total == 1
    assert report.newly_introduced_duplicates_by_stage == {"TRANSFORMED": 1}
    assert report.duplicate_attributions["TRANSFORMED"]["duplicate_category"] == "TRANSFORMATION_DUPLICATE"
    assert report.duplicate_attributions["TRANSFORMED"]["record_ids"] == ["H002"]


def test_transaction_duplicate_attributed_to_sent():
    tracker = StageQualityTracker(run_id="RUN_DUP_TX")
    base = [_rec("H001"), _rec("H002")]
    for st in ("SOURCE", "EXTRACTED", "TRANSFORMED", "VALIDATED"):
        tracker.observe_stage_batch(st, base)
    tracker.observe_stage_batch("SENT", [_rec("H001"), _rec("H002"), _rec("H001")])
    tracker.observe_stage_batch("RECEIVED", [_rec("H001"), _rec("H002"), _rec("H001")])
    tracker.observe_stage_batch("PERSISTED", base)

    report = tracker.finalize()
    assert report.newly_introduced_duplicates_total == 1
    assert report.newly_introduced_duplicates_by_stage == {"SENT": 1}
    assert report.duplicate_attributions["SENT"]["duplicate_category"] == "TRANSACTION_DUPLICATE"
    assert report.duplicate_attributions["SENT"]["record_ids"] == ["H001"]


def test_persistence_duplicate_attributed_to_persisted():
    tracker = StageQualityTracker(run_id="RUN_DUP_PERSIST")
    base = [_rec("H001"), _rec("H002")]
    for st in ("SOURCE", "EXTRACTED", "TRANSFORMED", "VALIDATED", "SENT", "RECEIVED"):
        tracker.observe_stage_batch(st, base)
    tracker.observe_stage_batch("PERSISTED", [_rec("H001"), _rec("H002"), _rec("H002")])

    report = tracker.finalize()
    assert report.newly_introduced_duplicates_total == 1
    assert report.newly_introduced_duplicates_by_stage == {"PERSISTED": 1}
    assert report.duplicate_attributions["PERSISTED"]["duplicate_category"] == "PERSISTENCE_DUPLICATE"
    assert report.duplicate_attributions["PERSISTED"]["record_ids"] == ["H002"]


def test_cross_batch_duplicates_detected_globally():
    tracker = StageQualityTracker(run_id="RUN_DUP_CROSS_BATCH")
    tracker.observe_stage_batch("SOURCE", [_rec("H001"), _rec("H002"), _rec("H003")])
    tracker.observe_stage_batch("EXTRACTED", [_rec("H001"), _rec("H002"), _rec("H003")])
    # Batch 1 and Batch 2 separately look unique within each batch,
    # but H002 appears in both batches at SENT!
    tracker.observe_stage_batch("SENT", [_rec("H001"), _rec("H002")])
    tracker.observe_stage_batch("SENT", [_rec("H002"), _rec("H003")])

    report = tracker.finalize()
    assert report.newly_introduced_duplicates_total == 1
    assert report.newly_introduced_duplicates_by_stage == {"SENT": 1}
    assert report.duplicate_attributions["SENT"]["record_ids"] == ["H002"]
    assert report.duplicate_attributions["SENT"]["extra_occurrences_by_id"] == {"H002": 1}


# ---------------------------------------------------------------------------
# STAGE RECONCILIATION & QUARANTINE TESTS (10)
# ---------------------------------------------------------------------------

def test_quarantined_records_are_not_classified_as_silent_loss():
    tracker = StageQualityTracker(run_id="RUN_QUARANTINE")
    source_rows = [_rec("H001"), _rec("H002"), _rec("H003"), _rec("H004")]

    tracker.observe_stage_batch("SOURCE", source_rows)
    tracker.observe_stage_batch("EXTRACTED", source_rows)
    tracker.observe_stage_batch("TRANSFORMED", source_rows)
    # H002 is intentionally quarantined; H003 is silently dropped before PERSISTED
    tracker.observe_stage_batch("VALIDATED", [_rec("H001"), _rec("H003"), _rec("H004")])
    tracker.observe_quarantined([
        {
            "record_identifier": "H002",
            "error_type": "NEGATIVE_NUMERIC_VALUE",
            "error_message": "beds < 0",
            "stage": "CANONICAL_VALIDATION",
        }
    ])
    tracker.observe_stage_batch("SENT", [_rec("H001"), _rec("H003"), _rec("H004")])
    tracker.observe_stage_batch("RECEIVED", [_rec("H001"), _rec("H004")])
    tracker.observe_stage_batch("PERSISTED", [_rec("H001"), _rec("H004")])

    report = tracker.finalize()
    assert report.rejected_at_validation_ids == ["H002"]
    assert report.quarantine_reasons[0]["error_type"] == "NEGATIVE_NUMERIC_VALUE"
    assert report.sent_but_not_acknowledged_ids == ["H003"]
    assert report.silent_loss_ids == ["H003"]
    assert "H002" not in report.silent_loss_ids
    assert report.silent_loss_count == 1



def test_pre_existing_error_sentinel_not_counted_as_new_nullification():
    """
    Pre-existing 'error' sentinel in hospital coordinates normalized to None
    during validation must not be flagged as a newly introduced nullification.
    """
    tracker = StageQualityTracker(
        run_id="TEST_CLEAN_SENTINEL",
        dataset_name="canonical_hospital_directory",
    )
    tracker.observe_stage_batch(
        "SOURCE",
        [{"record_id": 1, "coordinates": "error", "state": "Kerala"}],
    )
    tracker.observe_stage_batch(
        "TRANSFORMED",
        [{"record_id": 1, "coordinates": "error", "state": "Kerala"}],
    )
    tracker.observe_stage_batch(
        "VALIDATED",
        [{"record_id": 1, "coordinates": None, "state": "Kerala"}],
    )
    report = tracker.finalize()
    assert report.newly_introduced_nullifications_total == 0
    assert report.newly_introduced_nullifications_by_field == {}


def test_genuine_nullification_still_detected_after_sentinel_fix():
    """Genuine non-null -> None transition must still be flagged at VALIDATED."""
    tracker = StageQualityTracker(
        run_id="TEST_GENUINE_NULL",
        dataset_name="canonical_hospital_directory",
    )
    tracker.observe_stage_batch(
        "SOURCE",
        [{"record_id": 1, "coordinates": "10.0, 76.0", "state": "Kerala"}],
    )
    tracker.observe_stage_batch(
        "TRANSFORMED",
        [{"record_id": 1, "coordinates": "10.0, 76.0", "state": "Kerala"}],
    )
    tracker.observe_stage_batch(
        "VALIDATED",
        [{"record_id": 1, "coordinates": None, "state": "Kerala"}],
    )
    report = tracker.finalize()
    assert report.newly_introduced_nullifications_total == 1
    assert report.newly_introduced_nullifications_by_field == {"coordinates": 1}
