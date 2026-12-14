from __future__ import annotations

from collections import Counter
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Set, Tuple
import uuid

import pandas as pd

from destination.storage import (
    ENV_DB_PATH,
    SQLiteDestinationStorage,
    get_database_path,
    get_default_database_path,
    is_test_database,
)
from experiments.failure_injector import (
    ControlledFailureInjector,
    FailureMode,
    InjectionGroundTruth,
    InjectionStage,
    SchemaViolationSubcase,
    derive_stable_seed,
)
from failure_detector.quality_checks import DataQualityProfiler
from failure_detector.anomaly_detector import AnomalyDetector
from failure_detector.reconciliation import ReconciliationEngine
from failure_detector.root_cause import DeterministicRootCauseAnalyzer
from failure_detector.stage_quality_tracker import StageQualityTracker
from interoperability.connectors import CSVHospitalConnector
from interoperability.mapping import SchemaMapper
from interoperability.schemas import SourceManifest
from interoperability.validation import CanonicalValidator


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_TEST_DB_PATH = (PROJECT_ROOT / "data" / "test_destination_lakehouse.db").resolve()


def _extract_id_str(record: Dict[str, Any]) -> Optional[str]:
    """Extract stable record identifier as string."""
    for fld in ("record_id", "source_record_id", "source_row_number"):
        val = record.get(fld)
        if val is not None and str(val).strip():
            return str(val).strip()
    return None


def resolve_experiment_storage(
    storage: Optional[SQLiteDestinationStorage] = None,
) -> SQLiteDestinationStorage:
    """
    Resolve storage for experiments while guaranteeing production DB protection.

    - If caller provides an explicit `storage` (e.g., pytest `temp_db`), verify it is not production.
    - If `DATA_PIPELINE_DB_PATH` is set and is not production, use it.
    - Otherwise default to `data/test_destination_lakehouse.db`.
    """
    prod_path = get_default_database_path()
    if storage is not None:
        if Path(storage.db_path).resolve() == prod_path:
            raise RuntimeError(
                f"Experiment runner refuses to run against production database: {prod_path}"
            )
        return storage

    import os
    if os.environ.get(ENV_DB_PATH, "").strip():
        candidate = get_database_path()
        if not is_test_database(candidate):
            raise RuntimeError(
                f"Experiment runner refuses to run against production database: {candidate}"
            )
        return SQLiteDestinationStorage(db_path=candidate)

    return SQLiteDestinationStorage(db_path=DEFAULT_TEST_DB_PATH)


def generate_unique_experiment_run_id(scenario_id: str) -> str:
    """Generate a unique run_id preserving the scenario identifier prefix."""
    now_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    suffix = uuid.uuid4().hex[:6].upper()
    return f"EXP_{scenario_id}_{now_str}_{suffix}"


def _query_stage_identifier_sets(
    storage: SQLiteDestinationStorage,
    run_id: str,
    dataset_name: str,
) -> Dict[str, Set[str]]:
    """Read successful record identifiers per stage from dataset_record_stage_ledger."""
    stages: Dict[str, Set[str]] = {
        "EXTRACTED": set(),
        "TRANSFORMED": set(),
        "VALIDATED": set(),
        "REJECTED": set(),
        "SENT": set(),
        "RECEIVED": set(),
        "PERSISTED": set(),
    }
    with storage._get_connection() as conn:
        rows = conn.execute(
            """
            SELECT stage, record_identifier
            FROM dataset_record_stage_ledger
            WHERE run_id = ?
              AND dataset_name = ?
              AND status = 'SUCCESS'
            """,
            (run_id, dataset_name),
        ).fetchall()
    for row in rows:
        stage = str(row["stage"])
        rid = str(row["record_identifier"]).strip()
        if stage in stages and rid:
            stages[stage].add(rid)
    return stages


def get_clean_anomaly_history(
    storage: SQLiteDestinationStorage,
    dataset_name: str,
    current_run_id: str,
    limit: int = 200,
) -> List[Dict[str, Any]]:
    """Return only prior CLEAN experiment profiles for anomaly-model history."""
    if limit <= 0:
        return []
    clean_profiles: List[Dict[str, Any]] = []
    page_size = max(100, min(limit * 2, 500))
    offset = 0
    while len(clean_profiles) < limit:
        page = storage.get_quality_profiles(dataset_name=dataset_name, limit=page_size, offset=offset)
        if not page:
            break
        for profile in page:
            profile_run_id = str(profile.get("run_id") or "").strip()
            if not profile_run_id or profile_run_id == current_run_id:
                continue
            if not profile_run_id.startswith("EXP_CLEAN_"):
                continue
            clean_profiles.append(profile)
            if len(clean_profiles) >= limit:
                break
        if len(page) < page_size:
            break
        offset += len(page)
    return clean_profiles[:limit]


def _serialize_anomaly_result(anomaly_result: Any) -> Dict[str, Any]:
    """Convert the detector result into a dictionary for JSON/CSV output."""
    if hasattr(anomaly_result, "to_dict"):
        result = anomaly_result.to_dict()
    elif hasattr(anomaly_result, "model_dump"):
        result = anomaly_result.model_dump(mode="json")
    elif isinstance(anomaly_result, dict):
        result = dict(anomaly_result)
    else:
        names = ("run_id", "dataset", "status", "is_anomaly", "anomaly_score",
                 "detection_methods", "evidence", "metrics", "ml_result")
        result = {name: getattr(anomaly_result, name) for name in names if hasattr(anomaly_result, name)}
    return result if isinstance(result, dict) else {"result": str(result)}


def _serialize_rca_hypothesis(hypothesis: Any) -> Dict[str, Any]:
    """Serialize one RCA hypothesis without losing enum or evidence fields."""
    if hasattr(hypothesis, "model_dump"):
        return hypothesis.model_dump(mode="json")
    if hasattr(hypothesis, "dict"):
        data = hypothesis.dict()
    elif isinstance(hypothesis, dict):
        data = dict(hypothesis)
    else:
        fields = (
            "cause_code",
            "confidence",
            "stage_origin",
            "evidence_summary",
            "diagnostic_score",
            "quantitative_evidence",
            "evidence_components",
            "suggested_remediations",
        )
        data = {
            name: getattr(hypothesis, name)
            for name in fields
            if hasattr(hypothesis, name)
        }

    confidence = data.get("confidence")
    if hasattr(confidence, "value"):
        data["confidence"] = confidence.value
    return data


def compute_classification_metrics(
    ground_truth_items: Set[Any],
    detected_items: Set[Any],
) -> Dict[str, Any]:
    """
    Compute TP, FP, FN, Precision, Recall, and F1-score.

    For scenarios where both ground truth and detections are empty (e.g., clean runs
    or non-applicable metrics), Precision/Recall/F1 are reported as 'N/A' instead of
    fabricating 1.0.
    """
    tp = len(ground_truth_items & detected_items)
    fp = len(detected_items - ground_truth_items)
    fn = len(ground_truth_items - detected_items)

    if len(ground_truth_items) == 0 and len(detected_items) == 0:
        return {
            "true_positives": 0,
            "false_positives": 0,
            "false_negatives": 0,
            "precision": "N/A",
            "recall": "N/A",
            "f1_score": "N/A",
            "actual_affected_count": 0,
            "detected_affected_count": 0,
            "missed_affected_count": 0,
            "false_alarms": 0,
            "detection_status": "NOT_APPLICABLE",
        }

    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0.0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0.0
    f1 = (
        round(2 * (precision * recall) / (precision + recall), 4)
        if (precision + recall) > 0
        else 0.0
    )

    if tp > 0 and fn == 0 and fp == 0:
        status = "DETECTED_EXACT"
    elif tp > 0:
        status = "DETECTED_PARTIAL"
    elif fp > 0 and len(ground_truth_items) == 0:
        status = "FALSE_ALARM"
    else:
        status = "MISSED"

    return {
        "true_positives": tp,
        "false_positives": fp,
        "false_negatives": fn,
        "precision": precision,
        "recall": recall,
        "f1_score": f1,
        "actual_affected_count": len(ground_truth_items),
        "detected_affected_count": len(detected_items),
        "missed_affected_count": fn,
        "false_alarms": fp,
        "detection_status": status,
    }


@dataclass
class ExperimentScenario:
    """Configuration for a controlled failure experiment scenario."""

    scenario_id: str
    name: str
    mode: FailureMode
    loss_percentage: float = 0.0
    subcase: str = SchemaViolationSubcase.VALUE_VIOLATION.value
    target_fields: Optional[List[str]] = None
    target_district: Optional[str] = None
    target_state: Optional[str] = None
    removed_columns: Optional[List[str]] = None
    renamed_columns: Optional[Dict[str, str]] = None
    duplicate_percentage: Optional[float] = None
    transport_loss_percentage: Optional[float] = None
    dataset_name: str = "canonical_hospital_directory"
    source_system: str = "HOSPITAL_DIRECTORY"


CORE_EXPERIMENT_SCENARIOS: List[ExperimentScenario] = [
    ExperimentScenario(
        scenario_id="CLEAN",
        name="Clean Control Baseline",
        mode=FailureMode.CLEAN,
        loss_percentage=0.0,
    ),
    ExperimentScenario(
        scenario_id="CF-01",
        name="Source Extraction Truncation (5%)",
        mode=FailureMode.TRUNCATION_LOSS,
        loss_percentage=5.0,
    ),
    ExperimentScenario(
        scenario_id="CF-02",
        name="Severe Source Record Loss (30%)",
        mode=FailureMode.TRUNCATION_LOSS,
        loss_percentage=30.0,
    ),
    ExperimentScenario(
        scenario_id="CF-03",
        name="Geographic Record Dropout (District)",
        mode=FailureMode.GEOGRAPHIC_DROPOUT,
        target_district="South Andaman",
    ),
    ExperimentScenario(
        scenario_id="CF-04",
        name="Attribute Nullification (beds, doctors)",
        mode=FailureMode.ATTRIBUTE_NULLIFICATION,
        loss_percentage=10.0,
        target_fields=["beds", "doctors"],
    ),
    ExperimentScenario(
        scenario_id="CF-05",
        name="Transformation Mapping Loss (5%)",
        mode=FailureMode.TRANSFORMATION_MAPPING_LOSS,
        loss_percentage=5.0,
    ),
    ExperimentScenario(
        scenario_id="CF-06A",
        name="Schema/Value Violation (Invalid Values)",
        mode=FailureMode.SCHEMA_VIOLATION,
        loss_percentage=5.0,
        subcase=SchemaViolationSubcase.VALUE_VIOLATION.value,
    ),
    ExperimentScenario(
        scenario_id="CF-06B",
        name="Schema/Value Violation (Structural Schema Break)",
        mode=FailureMode.SCHEMA_VIOLATION,
        loss_percentage=5.0,
        subcase=SchemaViolationSubcase.STRUCTURAL_SCHEMA_VIOLATION.value,
        renamed_columns={"entity_name": "entity_name_renamed_breaking"},
    ),
    ExperimentScenario(
        scenario_id="CF-07A",
        name="Duplicate Delivery (5%)",
        mode=FailureMode.DUPLICATE_INJECTION,
        loss_percentage=5.0,
        duplicate_percentage=5.0,
    ),
    ExperimentScenario(
        scenario_id="CF-07B",
        name="Network Transport Loss (5%)",
        mode=FailureMode.NETWORK_TRANSPORT_LOSS,
        loss_percentage=5.0,
        transport_loss_percentage=5.0,
    ),
    ExperimentScenario(
        scenario_id="CF-07",
        name="Combined Duplicate Delivery & Network Transport Loss",
        mode=FailureMode.DUPLICATE_AND_TRANSPORT_LOSS,
        loss_percentage=5.0,
        duplicate_percentage=5.0,
        transport_loss_percentage=5.0,
    ),
    ExperimentScenario(
        scenario_id="CF-08",
        name="Partial Destination Persistence (5%)",
        mode=FailureMode.PARTIAL_PERSISTENCE,
        loss_percentage=5.0,
    ),
]


def _detect_geographic_concentration(
    missing_ids: Set[str],
    source_records: List[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """
    Detect whether missing record IDs are concentrated in a single district or state
    using only observed missing IDs and source geography (no ground truth access).
    """
    if not missing_ids:
        return None
    missing_districts: Counter = Counter()
    missing_states: Counter = Counter()
    total_by_district: Counter = Counter()
    total_by_state: Counter = Counter()

    for rec in source_records:
        rid = _extract_id_str(rec)
        dist = str(rec.get("district") or rec.get("district_name") or "").strip()
        st = str(rec.get("state") or rec.get("region_name") or "").strip()
        if dist:
            total_by_district[dist] += 1
        if st:
            total_by_state[st] += 1
        if rid in missing_ids:
            if dist:
                missing_districts[dist] += 1
            if st:
                missing_states[st] += 1

    if len(missing_districts) == 1:
        dist_name, cnt = next(iter(missing_districts.items()))
        return {
            "geography_level": "district",
            "geography_value": dist_name,
            "missing_count": cnt,
            "source_total_in_geography": total_by_district[dist_name],
            "complete_geography_dropout": cnt == total_by_district[dist_name],
        }
    if len(missing_states) == 1:
        st_name, cnt = next(iter(missing_states.items()))
        return {
            "geography_level": "state",
            "geography_value": st_name,
            "missing_count": cnt,
            "source_total_in_geography": total_by_state[st_name],
            "complete_geography_dropout": cnt == total_by_state[st_name],
        }
    return None


def _detect_nullified_pairs_from_profile(
    storage: SQLiteDestinationStorage,
    run_id: str,
    dataset_name: str,
    quality_profile: Any,
    baseline_null_rates: Optional[Dict[str, float]] = None,
) -> Tuple[Set[str], Set[Tuple[str, str]], List[str]]:
    """
    Identify nullified fields and (record_id, field) pairs strictly from persisted records
    and DataQualityProfiler telemetry (without inspecting ground truth).
    """
    null_inflation = dict(quality_profile.null_rate_inflation or {})
    observed_nulls = dict(quality_profile.column_null_rates or {})

    # Flag fields showing null inflation > 5% above approved baseline
    flagged_fields = [
        fld for fld, inf in null_inflation.items() if float(inf) > 5.0
    ]
    if not flagged_fields and baseline_null_rates:
        flagged_fields = [
            fld
            for fld, rate in observed_nulls.items()
            if float(rate) - float(baseline_null_rates.get(fld, 0.0)) > 5.0
        ]

    if not flagged_fields:
        return set(), set(), []

    detected_ids: Set[str] = set()
    detected_pairs: Set[Tuple[str, str]] = set()
    for batch in storage.iter_records_for_run(
        run_id=run_id, dataset_name=dataset_name, batch_size=1000
    ):
        for rec in batch:
            rid = _extract_id_str(rec)
            if not rid:
                continue
            for fld in flagged_fields:
                if rec.get(fld) is None:
                    detected_ids.add(rid)
                    detected_pairs.add((rid, fld))

    return detected_ids, detected_pairs, sorted(flagged_fields)


def run_single_experiment(
    experiment_id: Optional[str],
    records_pool: List[Dict[str, Any]],
    mode: FailureMode,
    loss_percentage: float = 0.0,
    target_district: Optional[str] = None,
    target_state: Optional[str] = None,
    target_fields: Optional[List[str]] = None,
    subcase: str = SchemaViolationSubcase.VALUE_VIOLATION.value,
    removed_columns: Optional[List[str]] = None,
    renamed_columns: Optional[Dict[str, str]] = None,
    duplicate_percentage: Optional[float] = None,
    transport_loss_percentage: Optional[float] = None,
    storage: Optional[SQLiteDestinationStorage] = None,
    scenario_id: Optional[str] = None,
    seed: Optional[int] = None,
    dataset_name: str = "canonical_hospital_directory",
    source_system: str = "HOSPITAL_DIRECTORY",
    manifest_expected_records: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Execute a reproducible, stage-aware controlled failure experiment and evaluate
    detection outputs independently against ground truth.
    """
    active_storage = resolve_experiment_storage(storage)
    resolved_scenario_id = scenario_id or (
        "CLEAN"
        if mode == FailureMode.CLEAN
        else "CF-02"
        if mode == FailureMode.TRUNCATION_LOSS and loss_percentage >= 20.0
        else "CF-01"
        if mode == FailureMode.TRUNCATION_LOSS
        else "CF-03"
        if mode == FailureMode.GEOGRAPHIC_DROPOUT
        else "CF-04"
        if mode == FailureMode.ATTRIBUTE_NULLIFICATION
        else "CF-05"
        if mode == FailureMode.TRANSFORMATION_MAPPING_LOSS
        else "CF-06"
        if mode == FailureMode.SCHEMA_VIOLATION
        else "CF-07"
        if mode in (
            FailureMode.DUPLICATE_INJECTION,
            FailureMode.NETWORK_TRANSPORT_LOSS,
            FailureMode.DUPLICATE_AND_TRANSPORT_LOSS,
        )
        else "CF-08"
    )

    run_id = (
        experiment_id.strip()
        if experiment_id and experiment_id.strip()
        else generate_unique_experiment_run_id(resolved_scenario_id)
    )
    if active_storage.get_run(run_id) is not None:
        run_id = generate_unique_experiment_run_id(resolved_scenario_id)

    resolved_seed = (
        int(seed)
        if seed is not None
        else derive_stable_seed(
            f"{resolved_scenario_id}:{mode.value}:{subcase}:{loss_percentage}:{dataset_name}"
        )
    )

    injector = ControlledFailureInjector(seed=resolved_seed)
    mapper = SchemaMapper(source_system=source_system, dataset_name=dataset_name)
    validator = CanonicalValidator(dataset_name=dataset_name)

    # 1-3. Capture original source dataset, manifest expected count, and source IDs
    original_records = [deepcopy(r) for r in records_pool]
    expected_ids: Set[str] = {
        rid for r in original_records if (rid := _extract_id_str(r)) is not None
    }
    full_manifest_expected = (
        int(manifest_expected_records)
        if manifest_expected_records is not None
        else len(original_records)
    )
    is_partial_sample = full_manifest_expected > len(expected_ids)

    active_storage.create_run(
        run_id=run_id,
        source_system=source_system,
        expected_records_count=len(expected_ids),
        dataset_name=dataset_name,
        metadata={
            "experiment_id": run_id,
            "scenario_id": resolved_scenario_id,
            "experiment_mode": mode.value,
            "subcase": subcase if mode == FailureMode.SCHEMA_VIOLATION else None,
            "loss_percentage": loss_percentage,
            "seed": resolved_seed,
            "manifest_expected_records": full_manifest_expected,
            "selected_expected_records": len(expected_ids),
        },
    )

    # Save source manifest snapshot for full provenance
    sample_columns = sorted({k for r in original_records for k in r.keys()})
    active_storage.save_manifest(
        run_id=run_id,
        manifest=SourceManifest(
            source_system=source_system,
            dataset_name=dataset_name,
            expected_records=full_manifest_expected,
            unique_record_ids=full_manifest_expected,
            columns=sample_columns,
        ),
    )

    t_start = time.time()
    stage_tracker = StageQualityTracker(run_id=run_id, dataset_name=dataset_name)
    stage_tracker.observe_stage_batch("SOURCE", original_records)

    source_expected_districts = {
        str(r.get("district") or r.get("district_name") or "").strip()
        for r in original_records
        if str(r.get("district") or r.get("district_name") or "").strip()
    }
    source_mapped_baseline, _ = mapper.map_batch(original_records)
    source_baseline_profile = DataQualityProfiler().profile_records(
        run_id=f"{run_id}_SOURCE_PRE_INJECTION",
        records=source_mapped_baseline,
        expected_records_count=len(expected_ids),
        expected_districts=source_expected_districts or None,
        dataset_name=dataset_name,
        manifest_expected_records=full_manifest_expected,
        is_partial_transfer=is_partial_sample,
    )
    original_source_dqi = round(float(source_baseline_profile.data_quality_index), 2)

    gt: InjectionGroundTruth = injector._clean_ground_truth(
        experiment_id=run_id,
        scenario_id=resolved_scenario_id,
        records=original_records,
    )

    # -------------------------------------------------------------
    # 4-5. EXTRACTION STAGE (CF-01, CF-02, CF-03)
    # -------------------------------------------------------------
    if mode in (FailureMode.TRUNCATION_LOSS, FailureMode.GEOGRAPHIC_DROPOUT):
        extracted_records, gt = injector.inject_extraction_stage(
            records=original_records,
            mode=mode,
            loss_percentage=loss_percentage,
            target_district=target_district,
            target_state=target_state,
            experiment_id=run_id,
            scenario_id=resolved_scenario_id,
        )
    else:
        extracted_records = [deepcopy(r) for r in original_records]

    stage_tracker.observe_stage_batch("EXTRACTED", extracted_records)
    extracted_ids = [
        rid for r in extracted_records if (rid := _extract_id_str(r)) is not None
    ]
    active_storage.record_stage_events(
        run_id=run_id,
        record_ids=extracted_ids,
        stage="EXTRACTED",
        status="SUCCESS",
        dataset_name=dataset_name,
    )

    # -------------------------------------------------------------
    # 6-8. TRANSFORMATION STAGE (CF-04, CF-05, & CF-06 structural)
    # -------------------------------------------------------------
    mapping_input = extracted_records
    if (
        mode == FailureMode.SCHEMA_VIOLATION
        and str(subcase).upper() == SchemaViolationSubcase.STRUCTURAL_SCHEMA_VIOLATION.value
    ):
        # Structural column removal/rename happens before mapping/validation
        mapping_input, gt = injector.inject_validation_stage(
            records=extracted_records,
            mode=mode,
            loss_percentage=loss_percentage,
            subcase=subcase,
            removed_columns=removed_columns,
            renamed_columns=renamed_columns,
            experiment_id=run_id,
            scenario_id=resolved_scenario_id,
        )

    mapped_records, mapping_audit = mapper.map_batch(mapping_input)

    if mode in (
        FailureMode.ATTRIBUTE_NULLIFICATION,
        FailureMode.TRANSFORMATION_MAPPING_LOSS,
    ):
        transformed_records, gt = injector.inject_transformation_stage(
            records=mapped_records,
            mode=mode,
            loss_percentage=loss_percentage,
            target_fields=target_fields,
            experiment_id=run_id,
            scenario_id=resolved_scenario_id,
        )
    else:
        transformed_records = mapped_records

    stage_tracker.observe_stage_batch("TRANSFORMED", transformed_records)
    transformed_ids = [
        rid for r in transformed_records if (rid := _extract_id_str(r)) is not None
    ]
    active_storage.record_stage_events(
        run_id=run_id,
        record_ids=transformed_ids,
        stage="TRANSFORMED",
        status="SUCCESS",
        dataset_name=dataset_name,
    )

    # -------------------------------------------------------------
    # 9-10. VALIDATION STAGE (CF-06 value violation & quarantine)
    # -------------------------------------------------------------
    validation_input = transformed_records
    if (
        mode == FailureMode.SCHEMA_VIOLATION
        and str(subcase).upper() != SchemaViolationSubcase.STRUCTURAL_SCHEMA_VIOLATION.value
    ):
        validation_input, gt = injector.inject_validation_stage(
            records=transformed_records,
            mode=mode,
            loss_percentage=loss_percentage,
            subcase=SchemaViolationSubcase.VALUE_VIOLATION.value,
            experiment_id=run_id,
            scenario_id=resolved_scenario_id,
        )

    val_report = validator.validate_batch(validation_input)
    valid_records = list(val_report.valid_records)
    stage_tracker.observe_stage_batch("VALIDATED", valid_records)
    if val_report.quarantined_records:
        stage_tracker.observe_quarantined(val_report.quarantined_records)
    valid_ids = [
        rid for r in valid_records if (rid := _extract_id_str(r)) is not None
    ]
    active_storage.record_stage_events(
        run_id=run_id,
        record_ids=valid_ids,
        stage="VALIDATED",
        status="SUCCESS",
        dataset_name=dataset_name,
    )

    if val_report.quarantined_records:
        rejected_ids = [
            str(q.record_identifier)
            for q in val_report.quarantined_records
            if q.record_identifier is not None
        ]
        active_storage.record_stage_events(
            run_id=run_id,
            record_ids=rejected_ids,
            stage="REJECTED",
            status="SUCCESS",
            dataset_name=dataset_name,
        )
        active_storage.save_quarantined_records(
            run_id=run_id, quarantined=val_report.quarantined_records
        )

    # -------------------------------------------------------------
    # 11-14. DELIVERY / NETWORK TRANSPORT STAGE (CF-07)
    # -------------------------------------------------------------
    if mode in (
        FailureMode.DUPLICATE_INJECTION,
        FailureMode.NETWORK_TRANSPORT_LOSS,
        FailureMode.DUPLICATE_AND_TRANSPORT_LOSS,
    ):
        delivery = injector.inject_delivery_and_transport_stage(
            records=valid_records,
            mode=mode,
            loss_percentage=loss_percentage,
            duplicate_percentage=duplicate_percentage,
            transport_loss_percentage=transport_loss_percentage,
            experiment_id=run_id,
            scenario_id=resolved_scenario_id,
        )
        sent_records = delivery.sent_records
        received_records = delivery.received_records
        gt = delivery.ground_truth
    else:
        sent_records = [deepcopy(r) for r in valid_records]
        received_records = [deepcopy(r) for r in valid_records]

    stage_tracker.observe_stage_batch("SENT", sent_records)
    stage_tracker.observe_stage_batch("RECEIVED", received_records)

    # Independent pre-persistence duplicate detection on delivery stream (before UPSERT)
    sent_id_counts = Counter(
        rid for r in sent_records if (rid := _extract_id_str(r)) is not None
    )
    observed_duplicate_ids = {
        rid for rid, cnt in sent_id_counts.items() if cnt > 1
    }
    observed_duplicate_extra_count = sum(
        cnt - 1 for cnt in sent_id_counts.values() if cnt > 1
    )

    sent_unique_ids = sorted(sent_id_counts.keys())
    received_unique_ids = sorted(
        {rid for r in received_records if (rid := _extract_id_str(r)) is not None}
    )

    active_storage.record_stage_events(
        run_id=run_id,
        record_ids=sent_unique_ids,
        stage="SENT",
        status="SUCCESS",
        dataset_name=dataset_name,
    )
    active_storage.record_stage_events(
        run_id=run_id,
        record_ids=received_unique_ids,
        stage="RECEIVED",
        status="SUCCESS",
        dataset_name=dataset_name,
    )

    # -------------------------------------------------------------
    # 15-17. PERSISTENCE STAGE (CF-08)
    # -------------------------------------------------------------
    if mode == FailureMode.PARTIAL_PERSISTENCE:
        records_to_persist, skipped_records, gt = injector.inject_persistence_stage(
            records=received_records,
            mode=mode,
            loss_percentage=loss_percentage,
            experiment_id=run_id,
            scenario_id=resolved_scenario_id,
        )
    else:
        records_to_persist = received_records
        skipped_records = []

    persisted_ids_list, persistence_failures = active_storage.persist_records_batch(
        run_id=run_id,
        records=records_to_persist,
        dataset_name=dataset_name,
    )
    persisted_unique_ids = set(persisted_ids_list)

    # Update pipeline_runs stage funnel counters with actual unique stage counts
    missing_from_expected = len(expected_ids - persisted_unique_ids)
    has_discrepancy = (
        missing_from_expected > 0
        or val_report.quarantined_count > 0
        or observed_duplicate_extra_count > 0
        or len(persistence_failures) > 0
    )
    final_run_status = "COMPLETED_WITH_DISCREPANCIES" if has_discrepancy else "COMPLETED"

    active_storage.update_run(
        run_id=run_id,
        status=final_run_status,
        end_time=datetime.now(timezone.utc).isoformat(),
        extracted_count=len(set(extracted_ids)),
        transformed_count=len(set(transformed_ids)),
        validated_count=len(set(valid_ids)),
        rejected_count=val_report.quarantined_count,
        sent_count=len(sent_unique_ids),
        received_count=len(received_unique_ids),
        persisted_count=len(persisted_unique_ids),
        failed_count=len(persistence_failures),
    )

    # -------------------------------------------------------------
    # 18-19. INDEPENDENT DETECTION: RECONCILIATION, QUALITY, RCA
    # (Strictly does NOT read ground truth!)
    # -------------------------------------------------------------
    t_det_start = time.time()

    reconciler = ReconciliationEngine(storage=active_storage)
    recon_report = reconciler.reconcile_run(
        run_id=run_id,
        expected_ids=expected_ids,
        dataset_name=dataset_name,
        duplicate_delivery_count=observed_duplicate_extra_count,
    )

    profiler = DataQualityProfiler()
    persisted_batches = list(
        active_storage.iter_records_for_run(
            run_id=run_id, dataset_name=dataset_name, batch_size=1000
        )
    )
    for persisted_batch in persisted_batches:
        stage_tracker.observe_stage_batch("PERSISTED", persisted_batch)

    stage_report = stage_tracker.finalize()
    stage_report_dict = stage_report.to_dict()

    quality_profile = profiler.profile_batches(
        run_id=run_id,
        batches=persisted_batches,
        expected_records_count=len(expected_ids),
        dataset_name=dataset_name,
        manifest_expected_records=full_manifest_expected,
        is_partial_transfer=is_partial_sample,
    )
    current_pipeline_dqi = round(float(quality_profile.data_quality_index), 2)
    dqi_degradation = round(max(0.0, original_source_dqi - current_pipeline_dqi), 2)
    dqi_delta = round(current_pipeline_dqi - original_source_dqi, 2)
    src_quality_status = (
        "LOW_PRE_EXISTING_SOURCE_DQI"
        if original_source_dqi < 85.0
        else ("MODERATE_PRE_EXISTING_SOURCE_DQI" if original_source_dqi < 98.0 else "HIGH_SOURCE_DQI")
    )
    quality_profile.summary.update(
        {
            "original_source_dqi": original_source_dqi,
            "current_pipeline_dqi": current_pipeline_dqi,
            "dqi_degradation": dqi_degradation,
            "dqi_delta": dqi_delta,
            "pre_existing_source_quality_status": src_quality_status,
        }
    )
    active_storage.save_quality_profile(quality_profile, dataset_name=dataset_name)

    # -------------------------------------------------------------
    # ANOMALY DETECTION - independent of injector ground truth.
    # Only historical CLEAN experiment profiles are used as ML history.
    # -------------------------------------------------------------
    anomaly_detector = AnomalyDetector()
    historical_profiles = get_clean_anomaly_history(
        storage=active_storage,
        dataset_name=dataset_name,
        current_run_id=run_id,
        limit=200,
    )
    anomaly_result = anomaly_detector.detect(
        profile=quality_profile,
        historical_profiles=historical_profiles,
        stage_quality_report=stage_report,
    )
    anomaly_dict = _serialize_anomaly_result(anomaly_result)
    anomaly_status = str(anomaly_dict.get("status", getattr(anomaly_result, "status", "UNKNOWN")))
    anomaly_is_anomaly = bool(anomaly_dict.get("is_anomaly", getattr(anomaly_result, "is_anomaly", False)))
    anomaly_score = anomaly_dict.get("anomaly_score", getattr(anomaly_result, "anomaly_score", None))
    anomaly_methods = anomaly_dict.get("detection_methods", getattr(anomaly_result, "detection_methods", [])) or []
    anomaly_evidence = anomaly_dict.get("evidence", getattr(anomaly_result, "evidence", [])) or []
    anomaly_pre_existing = anomaly_dict.get("pre_existing_issues", getattr(anomaly_result, "pre_existing_issues", [])) or []
    anomaly_score_breakdown = anomaly_dict.get("score_breakdown", getattr(anomaly_result, "score_breakdown", {})) or {}
    anomaly_metrics = anomaly_dict.get("metrics", getattr(anomaly_result, "metrics", {})) or {}
    anomaly_ml_result = anomaly_dict.get("ml_result", getattr(anomaly_result, "ml_result", None))

    print(
        f"[ANOMALY] {run_id} | Status={anomaly_status} | "
        f"IsAnomaly={anomaly_is_anomaly} | Score={anomaly_score} | "
        f"Methods={','.join(map(str, anomaly_methods)) or 'NONE'} | "
        f"CleanHistory={len(historical_profiles)}"
    )

    # Independent stage-ledger & stage-tracker detections (no ground truth read)
    stage_sets = _query_stage_identifier_sets(active_storage, run_id, dataset_name)
    quarantine_rows = active_storage.get_quarantined_records(run_id)
    detected_quarantined_ids = {
        str(q["record_identifier"]).strip()
        for q in quarantine_rows
        if q.get("record_identifier") is not None and str(q["record_identifier"]).strip()
    }
    detected_quarantine_types = dict(
        Counter(str(q.get("error_type") or "UNKNOWN") for q in quarantine_rows)
    )

    detected_extraction_loss = expected_ids - stage_sets["EXTRACTED"]
    detected_transformation_loss = stage_sets["EXTRACTED"] - stage_sets["TRANSFORMED"]
    detected_transport_loss = stage_sets["SENT"] - stage_sets["RECEIVED"]
    detected_persistence_loss = stage_sets["RECEIVED"] - stage_sets["PERSISTED"]
    detected_unexplained_missing = expected_ids - stage_sets["PERSISTED"] - detected_quarantined_ids
    detected_geo_summary = _detect_geographic_concentration(
        detected_extraction_loss, original_records
    )

    rca = DeterministicRootCauseAnalyzer(storage=active_storage)
    rca_report = rca.analyze_run(
        run_id=run_id,
        reconciliation_report=recon_report,
        stage_quality_report=stage_report,
        geographic_evidence=detected_geo_summary,
    )

    rca_contributing_factors = [
        _serialize_rca_hypothesis(item)
        for item in (rca_report.contributing_factors or [])
    ]
    rca_ranked_hypotheses = [
        _serialize_rca_hypothesis(item)
        for item in (rca_report.ranked_hypotheses or [])
    ]
    rca_primary_hypothesis = _serialize_rca_hypothesis(
        rca_report.primary_cause
    )

    # Use record-level stage-aware nullification transitions when available
    # (separates pre-existing source nulls from newly introduced nullifications).
    if stage_report.new_nullification_events or stage_report.newly_introduced_nullifications_total == 0:
        detected_null_ids = set(stage_report.new_nullified_record_ids)
        detected_null_pairs = {
            (e["record_id"], e["field_name"]) for e in stage_report.new_nullification_events
        }
        detected_null_fields = sorted(stage_report.newly_introduced_nullifications_by_field.keys())
    else:
        detected_null_ids, detected_null_pairs, detected_null_fields = (
            _detect_nullified_pairs_from_profile(
                storage=active_storage,
                run_id=run_id,
                dataset_name=dataset_name,
                quality_profile=quality_profile,
            )
        )

    detection_latency_ms = round((time.time() - t_det_start) * 1000, 2)
    total_latency_ms = round((time.time() - t_start) * 1000, 2)

    # -------------------------------------------------------------
    # 20. EVALUATE EACH FAILURE CLASS AGAINST ITS OWN GROUND TRUTH
    # -------------------------------------------------------------
    gt_source_loss = (
        set(gt.missing_record_ids)
        if gt.mode in (FailureMode.TRUNCATION_LOSS, FailureMode.GEOGRAPHIC_DROPOUT)
        else set()
    )
    gt_geo_loss = (
        set(gt.missing_record_ids) if gt.mode == FailureMode.GEOGRAPHIC_DROPOUT else set()
    )
    gt_null_ids = (
        set(gt.corrupted_record_ids)
        if gt.mode == FailureMode.ATTRIBUTE_NULLIFICATION
        else set()
    )
    gt_null_pairs = (
        set(gt.corrupted_record_field_pairs)
        if gt.mode == FailureMode.ATTRIBUTE_NULLIFICATION
        else set()
    )
    gt_transform_loss = set(gt.transformation_dropped_ids)
    gt_schema_violation = (
        set(gt.corrupted_record_ids)
        if gt.mode == FailureMode.SCHEMA_VIOLATION
        else set()
    )
    gt_duplicate_ids = set(gt.duplicate_record_ids)
    gt_transport_loss = set(gt.sent_but_not_received_ids)
    gt_persistence_loss = set(gt.received_but_not_persisted_ids)

    evaluation_by_class: Dict[str, Dict[str, Any]] = {
        "record_loss_detection": compute_classification_metrics(
            gt_source_loss, detected_extraction_loss
        ),
        "geographic_dropout_detection": compute_classification_metrics(
            gt_geo_loss,
            detected_extraction_loss
            if (detected_geo_summary and detected_geo_summary.get("complete_geography_dropout"))
            else set(),
        ),
        "attribute_nullification_records": compute_classification_metrics(
            gt_null_ids, detected_null_ids
        ),
        "attribute_nullification_pairs": compute_classification_metrics(
            gt_null_pairs, detected_null_pairs
        ),
        "transformation_loss_detection": compute_classification_metrics(
            gt_transform_loss, detected_transformation_loss
        ),
        "schema_value_violation_detection": compute_classification_metrics(
            gt_schema_violation, detected_quarantined_ids
        ),
        "duplicate_delivery_detection": compute_classification_metrics(
            gt_duplicate_ids, observed_duplicate_ids
        ),
        "network_transport_loss_detection": compute_classification_metrics(
            gt_transport_loss, detected_transport_loss
        ),
        "persistence_loss_detection": compute_classification_metrics(
            gt_persistence_loss, detected_persistence_loss
        ),
    }

    # Select primary evaluation metric block matching the scenario's failure class
    if mode == FailureMode.TRUNCATION_LOSS:
        primary_eval = evaluation_by_class["record_loss_detection"]
    elif mode == FailureMode.GEOGRAPHIC_DROPOUT:
        primary_eval = evaluation_by_class["geographic_dropout_detection"]
    elif mode == FailureMode.ATTRIBUTE_NULLIFICATION:
        primary_eval = evaluation_by_class["attribute_nullification_pairs"]
    elif mode == FailureMode.TRANSFORMATION_MAPPING_LOSS:
        primary_eval = evaluation_by_class["transformation_loss_detection"]
    elif mode == FailureMode.SCHEMA_VIOLATION:
        primary_eval = evaluation_by_class["schema_value_violation_detection"]
    elif mode == FailureMode.DUPLICATE_INJECTION:
        primary_eval = evaluation_by_class["duplicate_delivery_detection"]
    elif mode == FailureMode.NETWORK_TRANSPORT_LOSS:
        primary_eval = evaluation_by_class["network_transport_loss_detection"]
    elif mode == FailureMode.DUPLICATE_AND_TRANSPORT_LOSS:
        # Combined CF-07: combine duplicate IDs and sent-but-not-received IDs via prefixed keys
        gt_cf07 = {f"DUP:{x}" for x in gt_duplicate_ids} | {f"NET:{x}" for x in gt_transport_loss}
        det_cf07 = {f"DUP:{x}" for x in observed_duplicate_ids} | {f"NET:{x}" for x in detected_transport_loss}
        primary_eval = compute_classification_metrics(gt_cf07, det_cf07)
    elif mode == FailureMode.PARTIAL_PERSISTENCE:
        primary_eval = evaluation_by_class["persistence_loss_detection"]
    else:
        # Clean run: evaluate against unexplained missing + false quarantine/dup/null alarms
        clean_false_alarms = (
            detected_unexplained_missing
            | detected_quarantined_ids
            | observed_duplicate_ids
            | detected_null_ids
        )
        primary_eval = compute_classification_metrics(set(), clean_false_alarms)

    stage_counts = {
        "expected": len(expected_ids),
        "extracted": len(stage_sets["EXTRACTED"]),
        "transformed": len(stage_sets["TRANSFORMED"]),
        "validated": len(stage_sets["VALIDATED"]),
        "quarantined": len(detected_quarantined_ids),
        "sent_unique": len(stage_sets["SENT"]),
        "sent_deliveries_total": len(sent_records),
        "received_unique": len(stage_sets["RECEIVED"]),
        "persisted": len(stage_sets["PERSISTED"]),
        "skipped_persistence": len(skipped_records),
    }

    gt_dict = gt.to_dict()
    experiment_record = {
        "experiment_id": run_id,
        "run_id": run_id,
        "scenario_id": resolved_scenario_id,
        "mode": mode.value,
        "subcase": gt.subcase,
        "defect_mechanism": gt.defect_mechanism,
        "scenario_label": gt.scenario_label,
        "injection_stage": gt.injection_stage,
        "seed": resolved_seed,
        "dataset_name": dataset_name,
        "database_path": str(active_storage.db_path),
        "loss_percentage_configured": float(loss_percentage),
        "actual_affected_count": gt.actual_affected_count,
        "actual_affected_percentage": gt.actual_affected_percentage,
        "expected_records": len(expected_ids),
        "manifest_expected_records": full_manifest_expected,
        "extracted_records": stage_counts["extracted"],
        "transformed_records": stage_counts["transformed"],
        "validated_records": stage_counts["validated"],
        "quarantined_records": stage_counts["quarantined"],
        "sent_records": stage_counts["sent_unique"],
        "received_records": stage_counts["received_unique"],
        "persisted_records": stage_counts["persisted"],
        "gt_missing_count": len(gt.missing_record_ids),
        "detected_missing_count": recon_report.missing_unique_ids_count,
        "detected_duplicate_extra_count": observed_duplicate_extra_count,
        "record_loss_rate_pct": recon_report.record_loss_rate,
        "original_source_dqi": original_source_dqi,
        "current_pipeline_dqi": current_pipeline_dqi,
        "dqi_score": quality_profile.data_quality_index,
        "dqi_degradation": dqi_degradation,
        "dqi_delta": dqi_delta,
        "pre_existing_source_quality_status": src_quality_status,
        "anomaly_status": anomaly_status,
        "is_anomaly": anomaly_is_anomaly,
        "anomaly_score": anomaly_score,
        "anomaly_detection_methods": anomaly_methods,
        "anomaly_evidence": anomaly_evidence,
        "anomaly_pre_existing_issues": anomaly_pre_existing,
        "anomaly_score_breakdown": anomaly_score_breakdown,
        "anomaly_metrics": anomaly_metrics,
        "anomaly_ml_result": anomaly_ml_result,
        "anomaly_result": anomaly_dict,
        "stage_quality_report": stage_report_dict,
        "new_nullifications_count": stage_report.newly_introduced_nullifications_total,
        "pre_existing_source_nulls_count": stage_report.pre_existing_source_nulls_total,
        "new_duplicates_count": stage_report.newly_introduced_duplicates_total,
        "source_duplicates_count": stage_report.source_duplicates_extra_count,
        "silent_loss_count": stage_report.silent_loss_count,
        "is_silent_failure": recon_report.is_silent_failure,
        "rca_primary_cause": rca_report.primary_cause.cause_code,
        "rca_primary_hypothesis": rca_primary_hypothesis,
        "rca_contributing_factors": rca_contributing_factors,
        "rca_ranked_hypotheses": rca_ranked_hypotheses,
        "rca_diagnostic_narrative": rca_report.diagnostic_narrative,
        "rca_is_silent_failure": rca_report.is_silent_failure,
        "rca_total_detected_causes": rca_report.total_detected_causes,
        "rca_stage_funnel": rca_report.stage_funnel,
        "quarantine_error_types": detected_quarantine_types,
        "detected_null_fields": detected_null_fields,
        "detected_geography_concentration": detected_geo_summary,
        "precision": primary_eval["precision"],
        "recall": primary_eval["recall"],
        "f1_score": primary_eval["f1_score"],
        "detection_status": primary_eval["detection_status"],
        "detection_latency_ms": detection_latency_ms,
        "total_latency_ms": total_latency_ms,
        "stage_counts": stage_counts,
        "ground_truth": gt_dict,
        "evaluation_metrics": evaluation_by_class,
        "primary_evaluation": primary_eval,
        "mapping_unmapped_fields": mapping_audit.get("unmapped_field_frequency", {}),
    }

    # Persist linked ground truth and evaluation summary in pipeline_runs.metadata_json
    run_meta = active_storage.get_run(run_id) or {}
    merged_meta = dict(run_meta.get("metadata") or {})
    merged_meta["experiment_ground_truth"] = gt_dict
    merged_meta["experiment_evaluation"] = {
        "primary_evaluation": primary_eval,
        "evaluation_metrics": evaluation_by_class,
        "stage_counts": stage_counts,
        "stage_quality_summary": {
            "pre_existing_source_nulls_total": stage_report.pre_existing_source_nulls_total,
            "newly_introduced_nullifications_total": stage_report.newly_introduced_nullifications_total,
            "newly_introduced_nullifications_by_stage": stage_report.newly_introduced_nullifications_by_stage,
            "source_duplicates_extra_count": stage_report.source_duplicates_extra_count,
            "newly_introduced_duplicates_total": stage_report.newly_introduced_duplicates_total,
            "newly_introduced_duplicates_by_stage": stage_report.newly_introduced_duplicates_by_stage,
            "rejected_at_validation_count": len(stage_report.rejected_at_validation_ids),
            "silent_loss_count": stage_report.silent_loss_count,
        },
        "rca_primary_cause": rca_report.primary_cause.cause_code,
        "rca_primary_hypothesis": rca_primary_hypothesis,
        "rca_contributing_factors": rca_contributing_factors,
        "rca_ranked_hypotheses": rca_ranked_hypotheses,
        "rca_diagnostic_narrative": rca_report.diagnostic_narrative,
        "rca_is_silent_failure": rca_report.is_silent_failure,
        "rca_total_detected_causes": rca_report.total_detected_causes,
        "rca_stage_funnel": rca_report.stage_funnel,
        "defect_mechanism": gt.defect_mechanism,
        "scenario_label": gt.scenario_label,
        "original_source_dqi": original_source_dqi,
        "current_pipeline_dqi": current_pipeline_dqi,
        "dqi_score": quality_profile.data_quality_index,
        "dqi_degradation": dqi_degradation,
        "dqi_delta": dqi_delta,
        "pre_existing_source_quality_status": src_quality_status,
        "anomaly_detection": {
            "status": anomaly_status,
            "is_anomaly": anomaly_is_anomaly,
            "anomaly_score": anomaly_score,
            "detection_methods": anomaly_methods,
            "evidence": anomaly_evidence,
            "pre_existing_issues": anomaly_pre_existing,
            "score_breakdown": anomaly_score_breakdown,
            "metrics": anomaly_metrics,
            "ml_result": anomaly_ml_result,
        },
    }
    active_storage.update_run(run_id=run_id, metadata_json=merged_meta)

    return experiment_record


def run_full_experiment_suite(
    sample_size: int = 500,
    storage: Optional[SQLiteDestinationStorage] = None,
    scenarios: Optional[List[ExperimentScenario]] = None,
    export_results: bool = True,
) -> pd.DataFrame:
    """
    Execute the standardized suite of controlled experiments (CLEAN + CF-01..CF-08)
    on the isolated testing database.
    """
    active_storage = resolve_experiment_storage(storage)
    connector = CSVHospitalConnector()
    manifest = connector.get_manifest()
    all_records = connector.extract_records()
    clean_sample = [r for r in all_records if r.get("coordinates") != "Error"][:sample_size]

    selected_scenarios = scenarios or CORE_EXPERIMENT_SCENARIOS
    results: List[Dict[str, Any]] = []

    print("\n" + "=" * 92)
    print("EXECUTING CONTROLLED FAILURE EXPERIMENT SUITE (ISOLATED TEST DATABASE)")
    print(f"Database : {active_storage.db_path}")
    print(f"Sample   : {len(clean_sample)} clean source records (manifest={manifest.expected_records})")
    print("=" * 92 + "\n")

    for spec in selected_scenarios:
        res = run_single_experiment(
            experiment_id=None,
            records_pool=clean_sample,
            mode=spec.mode,
            loss_percentage=spec.loss_percentage,
            target_district=spec.target_district,
            target_state=spec.target_state,
            target_fields=spec.target_fields,
            subcase=spec.subcase,
            removed_columns=spec.removed_columns,
            renamed_columns=spec.renamed_columns,
            duplicate_percentage=spec.duplicate_percentage,
            transport_loss_percentage=spec.transport_loss_percentage,
            storage=active_storage,
            scenario_id=spec.scenario_id,
            dataset_name=spec.dataset_name,
            source_system=spec.source_system,
            manifest_expected_records=manifest.expected_records,
        )
        results.append(res)
        print(
            f"[{res['scenario_id']:<6}] {res['mode']:<28} | Stage: {res['injection_stage']:<15} | "
            f"Affected: {res['actual_affected_count']:>3} ({res['actual_affected_percentage']:>5.2f}%) | "
            f"P={str(res['precision']):<6} R={str(res['recall']):<6} F1={str(res['f1_score']):<6} | "
            f"RCA={res['rca_primary_cause']}"
        )

    flat_rows = [
        {
            k: v
            for k, v in r.items()
            if k not in (
                "stage_counts",
                "ground_truth",
                "evaluation_metrics",
                "primary_evaluation",
                "mapping_unmapped_fields",
                "quarantine_error_types",
                "detected_null_fields",
                "detected_geography_concentration",
                "anomaly_detection_methods",
                "anomaly_evidence",
                "anomaly_pre_existing_issues",
                "anomaly_score_breakdown",
                "anomaly_metrics",
                "anomaly_ml_result",
                "anomaly_result",
                "stage_quality_report",
            )
        }
        for r in results
    ]
    df = pd.DataFrame(flat_rows)

    if export_results:
        output_csv = PROJECT_ROOT / "data" / "controlled_failure_experiment_results.csv"
        output_json = PROJECT_ROOT / "data" / "controlled_failure_experiment_results.json"
        df.to_csv(output_csv, index=False)
        with output_json.open("w", encoding="utf-8") as fp:
            json.dump(results, fp, indent=2, default=str)
        print(f"\n[+] Summary CSV saved to  : {output_csv}")
        print(f"[+] Detailed JSON saved to: {output_json}")

    return df


if __name__ == "__main__":
    run_full_experiment_suite(sample_size=500)
