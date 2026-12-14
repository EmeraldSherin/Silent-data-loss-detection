"""

Data_pipeline-failure/experiments/forecasting_experiment.py
Phase 6 Forecasting Experiment Suite.

Generates a realistic chronological time series of pipeline runs by executing
controlled transfer experiments with progressively increasing failure rates.
Each run is persisted to the destination database with a 'FCAST_' prefix so the
TimeToThresholdForecaster can read it as historical data.

Scenarios executed (in chronological order):
  1. Clean runs (loss = 0%)            — establishes healthy baseline
  2. Slow degradation (0.5% → 3%)     — simulates emerging fault
  3. Accelerating degradation (5%→10%) — tests forecasting under stress
  4. Recovery (back to 0%)             — verifies RECOVERING pattern is NOT
                                         mistaken for breach in the forecast

After all runs are written the forecaster is called and its output is reported.
"""

from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import argparse
import os
import uuid

from interoperability.connectors import CSVHospitalConnector, CSVSourceConnector
from interoperability.mapping import DATASET_CONFIG, SchemaMapper, normalize_dataset_name
from interoperability.validation import CanonicalValidator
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
    derive_stable_seed,
)
from failure_detector.quality_checks import DataQualityProfiler
from failure_detector.forecasting import TimeToThresholdForecaster


# Ordered scenarios: (run_suffix, FailureMode, loss_pct, target_district)
FORECASTING_SCENARIOS: List[Tuple[str, FailureMode, float, str | None]] = [
    # --- Healthy baseline ---
    ("01_CLEAN_A",         FailureMode.CLEAN,           0.0,   None),
    ("02_CLEAN_B",         FailureMode.CLEAN,           0.0,   None),
    ("03_CLEAN_C",         FailureMode.CLEAN,           0.0,   None),
    # --- Slow degradation onset ---
    ("04_TRUNC_0.5PCT",    FailureMode.TRUNCATION_LOSS, 0.5,   None),
    ("05_TRUNC_1PCT",      FailureMode.TRUNCATION_LOSS, 1.0,   None),
    ("06_TRUNC_2PCT",      FailureMode.TRUNCATION_LOSS, 2.0,   None),
    # --- Escalating degradation ---
    ("07_TRUNC_3PCT",      FailureMode.TRUNCATION_LOSS, 3.0,   None),
    ("08_TRUNC_5PCT",      FailureMode.TRUNCATION_LOSS, 5.0,   None),
    ("09_GEO_DROPOUT",     FailureMode.GEOGRAPHIC_DROPOUT, 0.0, "South Andaman"),
    # --- Recovery ---
    ("10_CLEAN_RECOVERY",  FailureMode.CLEAN,           0.0,   None),
    ("11_CLEAN_STABLE",    FailureMode.CLEAN,           0.0,   None),
    # --- Renewed degradation (second wave) ---
    ("12_TRUNC_1PCT_V2",   FailureMode.TRUNCATION_LOSS, 1.0,   None),
    ("13_TRUNC_3PCT_V2",   FailureMode.TRUNCATION_LOSS, 3.0,   None),
    ("14_TRUNC_5PCT_V2",   FailureMode.TRUNCATION_LOSS, 5.0,   None),
    ("15_TRUNC_8PCT_V2",   FailureMode.TRUNCATION_LOSS, 8.0,   None),
]

SAMPLE_SIZE = 500  # records per experiment run

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TEST_DB_PATH = (
    PROJECT_ROOT / "data" / "test_destination_lakehouse.db"
).resolve()


def resolve_forecasting_experiment_db_path() -> Path:
    """Resolve an isolated test database and refuse production storage."""
    production_path = get_default_database_path().resolve()

    configured_path = os.environ.get(ENV_DB_PATH, "").strip()
    if configured_path:
        candidate = Path(get_database_path()).resolve()
    else:
        candidate = DEFAULT_TEST_DB_PATH

    if candidate == production_path or not is_test_database(candidate):
        raise RuntimeError(
            "Forecasting experiments require an isolated test database. "
            f"Refusing database path: {candidate}"
        )

    return candidate


DATASET_CSV_MAP: Dict[str, str] = {
    "canonical_hospital_directory": "canonical_hospital_directory.csv",
    "canonical_aadhar": "canonical_aadhar.csv",
    "canonical_aadhar_demographic": "canonical_aadhar_demographic.csv",
    "commodity_stock_canonical": "commodity_stock_canonical.csv",
}


def _extract_id(rec: dict) -> str:
    for key in ("record_id", "source_record_id", "source_row_number"):
        val = rec.get(key)
        if val is not None and str(val).strip() != "":
            return str(val).strip()
    return "UNKNOWN"


def _run_one(
    run_id: str,
    records_pool: list,
    mode: FailureMode,
    loss_pct: float,
    target_district: str | None,
    storage: SQLiteDestinationStorage,
    dataset_name: str = "canonical_hospital_directory",
    manifest_expected_records: Optional[int] = None,
) -> dict:
    """Execute a single experiment run for one dataset and write results to the DB."""
    canon_dataset = normalize_dataset_name(dataset_name)
    cfg = DATASET_CONFIG[canon_dataset]
    source_system = str(cfg["source_system"])

    stable_seed = derive_stable_seed(
        f"forecasting:{canon_dataset}:{mode.value}:{loss_pct:.4f}:"
        f"{target_district or ''}:{len(records_pool)}"
    )
    injector = ControlledFailureInjector(seed=stable_seed)
    mapper = SchemaMapper(dataset_name=canon_dataset, source_system=source_system)
    validator = CanonicalValidator(dataset_name=canon_dataset)
    profiler = DataQualityProfiler()

    from copy import deepcopy
    original = [deepcopy(r) for r in records_pool]
    expected_ids = [_extract_id(r) for r in original]
    expected_count = len(original)

    expected_districts = {
        str(r.get("district") or r.get("district_name") or "").strip()
        for r in original
        if str(r.get("district") or r.get("district_name") or "").strip()
    }
    source_mapped, _ = mapper.map_batch(original)
    source_profile = profiler.profile_records(
        run_id=f"{run_id}_SOURCE_PRE_INJECTION",
        records=source_mapped,
        expected_records_count=expected_count,
        expected_districts=expected_districts or None,
        dataset_name=canon_dataset,
        manifest_expected_records=manifest_expected_records or expected_count,
        is_partial_transfer=True,
    )
    original_source_dqi = round(float(source_profile.data_quality_index), 2)

    injected = injector.apply(
        records=original,
        mode=mode,
        loss_percentage=loss_pct,
        target_district=target_district,
        experiment_id=run_id,
        scenario_id=run_id,
    )
    gt = injector.ground_truth

    run_metadata = {
        "experiment_mode": mode.value,
        "defect_mechanism": gt.defect_mechanism,
        "scenario_label": gt.scenario_label,
        "loss_percentage": loss_pct,
        "target_district": target_district,
        "selected_expected_records": expected_count,
        "manifest_expected_records": manifest_expected_records or expected_count,
        "is_partial_transfer": True,
        "original_source_dqi": original_source_dqi,
        "pipeline_introduced_defects_count": gt.actual_affected_count if gt.enabled else 0,
        "dropped_record_ids_count": len(gt.missing_record_ids),
        "dropped_record_ids_sample": gt.missing_record_ids[:15],
    }

    # Register run with explicit canonical dataset_name and partial transfer metadata
    storage.create_run(
        run_id=run_id,
        source_system=source_system,
        dataset_name=canon_dataset,
        expected_records_count=expected_count,
        metadata=run_metadata,
    )

    # EXTRACTED
    ext_ids = [_extract_id(r) for r in injected if _extract_id(r) != "UNKNOWN"]
    storage.record_stage_events(run_id, ext_ids, "EXTRACTED", "SUCCESS", dataset_name=canon_dataset)

    # TRANSFORMED
    mapped, _ = mapper.map_batch(injected)
    map_ids = [_extract_id(r) for r in mapped if _extract_id(r) != "UNKNOWN"]
    storage.record_stage_events(run_id, map_ids, "TRANSFORMED", "SUCCESS", dataset_name=canon_dataset)

    # VALIDATED
    report = validator.validate_batch(mapped)
    valid_ids = [_extract_id(r) for r in report.valid_records if _extract_id(r) != "UNKNOWN"]
    storage.record_stage_events(run_id, valid_ids, "VALIDATED", "SUCCESS", dataset_name=canon_dataset)
    if report.quarantined_records:
        storage.save_quarantined_records(run_id, report.quarantined_records)

    # SENT / RECEIVED
    storage.record_stage_events(run_id, valid_ids, "SENT", "SUCCESS", dataset_name=canon_dataset)
    storage.record_stage_events(run_id, valid_ids, "RECEIVED", "SUCCESS", dataset_name=canon_dataset)

    # PERSISTED
    persisted_ids, _ = storage.persist_records_batch(
        run_id, report.valid_records, dataset_name=canon_dataset
    )

    # Update run counters and mark COMPLETED
    missing_count = max(0, expected_count - len(set(persisted_ids)))
    status = "COMPLETED" if missing_count == 0 else "COMPLETED_WITH_DISCREPANCIES"
    storage.update_run(
        run_id=run_id,
        status=status,
        end_time=datetime.now(timezone.utc).isoformat(),
        extracted_count=len(injected),
        transformed_count=len(mapped),
        validated_count=report.valid_count,
        rejected_count=report.quarantined_count,
        persisted_count=len(persisted_ids),
        failed_count=0,
    )

    # Compute and persist real DataQualityProfile so forecaster gets actual DQI
    quality_profile = profiler.profile_records(
        run_id=run_id,
        records=report.valid_records,
        expected_records_count=expected_count,
        expected_districts=expected_districts or None,
        dataset_name=canon_dataset,
        manifest_expected_records=manifest_expected_records or expected_count,
        is_partial_transfer=True,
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
    storage.save_quality_profile(quality_profile, dataset_name=canon_dataset)

    run_metadata.update(
        {
            "current_pipeline_dqi": current_pipeline_dqi,
            "dqi_degradation": dqi_degradation,
            "dqi_delta": dqi_delta,
            "pre_existing_source_quality_status": src_quality_status,
        }
    )
    storage.update_run(run_id=run_id, metadata_json=run_metadata)

    loss_rate = round((missing_count / expected_count) * 100.0, 4) if expected_count else 0.0
    return {
        "run_id": run_id,
        "dataset_name": canon_dataset,
        "mode": mode.value,
        "defect_mechanism": gt.defect_mechanism,
        "scenario_label": gt.scenario_label,
        "loss_pct_input": loss_pct,
        "expected": expected_count,
        "persisted": len(persisted_ids),
        "actual_loss_pct": loss_rate,
        "original_source_dqi": original_source_dqi,
        "dqi": current_pipeline_dqi,
        "current_pipeline_dqi": current_pipeline_dqi,
        "dqi_degradation": dqi_degradation,
        "dqi_delta": dqi_delta,
        "source_quality_status": src_quality_status,
        "dqi_source": "QUALITY_PROFILE",
        "status": status,
    }


def _load_sample_pool(dataset_name: str, sample_size: int) -> Tuple[list, Optional[int]]:
    canon_dataset = normalize_dataset_name(dataset_name)
    csv_path = PROJECT_ROOT / "data" / DATASET_CSV_MAP[canon_dataset]
    if canon_dataset == "canonical_hospital_directory":
        connector = CSVHospitalConnector(file_path=csv_path)
        all_raw = connector.extract_records()
        pool = [r for r in all_raw if r.get("coordinates") != "Error"][:sample_size]
        return pool, len(all_raw)

    cfg = DATASET_CONFIG[canon_dataset]
    connector = CSVSourceConnector(
        file_path=csv_path,
        dataset_name=canon_dataset,
        source_system=str(cfg["source_system"]),
    )
    pool = connector.extract_records(limit=sample_size, offset=0)
    return pool, None


def run_forecasting_experiment(
    sample_size: int = SAMPLE_SIZE,
    db_path: str | None = None,
    dataset_name: str = "canonical_hospital_directory",
) -> None:
    """
    Execute all forecasting scenarios in chronological order for a single dataset,
    then invoke the TimeToThresholdForecaster and print its full report.
    """
    canon_dataset = normalize_dataset_name(dataset_name)
    pool, manifest_total = _load_sample_pool(canon_dataset, sample_size)

    production_path = get_default_database_path().resolve()
    active_db_path = (
        Path(db_path).resolve()
        if db_path
        else resolve_forecasting_experiment_db_path()
    )
    if (
        active_db_path == production_path
        or not is_test_database(active_db_path)
    ):
        raise RuntimeError(
            "Forecasting experiment refused to use a non-test database: "
            f"{active_db_path}"
        )

    storage = SQLiteDestinationStorage(db_path=str(active_db_path))

    # Resolve target district dynamically from pool if dataset is non-hospital
    resolved_scenarios: List[Tuple[str, FailureMode, float, str | None]] = []
    available_districts = {
        str(record.get("district") or record.get("district_name") or "")
        .strip()
        for record in pool
        if str(record.get("district") or record.get("district_name") or "").strip()
    }
    for suffix, mode, loss_pct, district in FORECASTING_SCENARIOS:
        selected_district = district
        if mode == FailureMode.GEOGRAPHIC_DROPOUT and district:
            if district.casefold() not in {d.casefold() for d in available_districts}:
                if canon_dataset == "canonical_hospital_directory":
                    raise ValueError(
                        f"Geographic scenario {suffix} cannot run: "
                        f"district '{district}' is absent from the selected "
                        f"{len(pool)}-record sample."
                    )
                selected_district = sorted(available_districts)[0] if available_districts else None
        resolved_scenarios.append((suffix, mode, loss_pct, selected_district))

    batch_stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    batch_token = uuid.uuid4().hex[:6].upper()

    print("\n" + "=" * 75)
    print("PHASE 6 — FORECASTING EXPERIMENT: Generating Historical Run Time Series")
    print(f"Dataset : {canon_dataset}")
    print(f"Database: {active_db_path}")
    print(f"Batch   : {batch_stamp}_{batch_token}")
    print("=" * 75)

    results = []
    failed_scenarios = []
    for suffix, mode, loss_pct, district in resolved_scenarios:
        run_id = f"FCAST_{batch_stamp}_{batch_token}_{suffix}"
        try:
            res = _run_one(
                run_id,
                pool,
                mode,
                loss_pct,
                district,
                storage,
                dataset_name=canon_dataset,
                manifest_expected_records=manifest_total,
            )
            results.append(res)
            print(
                f"  [{run_id:<28}] mech={res['defect_mechanism']:<25} "
                f"loss_in={loss_pct:>5.1f}%  actual={res['actual_loss_pct']:>5.2f}%  "
                f"src_dqi={res['original_source_dqi']:>5.2f}  pipe_dqi={res['current_pipeline_dqi']:>5.2f}  "
                f"deg={res['dqi_degradation']:>5.2f}  status={res['status']}"
            )
        except Exception as exc:
            failed_scenarios.append((run_id, str(exc)))
            print(f"  [{run_id}] ERROR: {exc}")

    if failed_scenarios:
        details = "; ".join(f"{rid}: {error}" for rid, error in failed_scenarios)
        raise RuntimeError(
            "Forecasting experiment did not complete all scenarios. "
            f"No forecast was produced. Details: {details}"
        )

    if len(results) < 6:
        raise RuntimeError(
            f"Only {len(results)} successful runs were generated; "
            "at least 6 are required for forecasting."
        )

    print("\n" + "-" * 75)
    print("TIME-TO-THRESHOLD FORECAST REPORT")
    print("-" * 75)

    forecaster = TimeToThresholdForecaster(
        db_path=str(active_db_path),
        dataset_name=canon_dataset,
    )
    # Evaluate this experiment batch only; older FCAST_ batches in the same
    # test database must not silently contaminate this controlled time series.
    result = forecaster.forecast_from_series(
        run_ids=[item["run_id"] for item in results],
        loss_rates=[item["actual_loss_pct"] for item in results],
        dqi_values=[item["dqi"] for item in results],
        original_source_dqi=[item["original_source_dqi"] for item in results],
        dataset_name=canon_dataset,
        dqi_source="QUALITY_PROFILE",
    )

    print(f"Dataset           : {result.dataset_name}")
    print(f"Status            : {result.status}")
    print(f"Pipeline Severity : {result.current_severity}")
    print(f"Series length     : {result.series_length} runs")
    print(f"DQI source        : {result.dqi_source}")
    print(f"Original Src DQI  : {result.latest_original_source_dqi}")
    print(f"Current Pipe DQI  : {result.latest_pipeline_dqi} (pipeline DQI drop: {result.latest_dqi_degradation})")
    print(f"Refitted on full  : {result.refitted_on_full_series}")
    print(f"Loss rate history : {result.loss_rate_history}")
    print(f"Winning model     : {result.winning_model}")

    if result.baseline_eval:
        e = result.baseline_eval
        print(f"Baseline  (Linear): MAE={e.mae:.4f}  RMSE={e.rmse:.4f}  "
              f"(train={e.train_size} / test={e.test_size})")
    if result.primary_eval:
        e = result.primary_eval
        print(f"Primary   (Holt)  : MAE={e.mae:.4f}  RMSE={e.rmse:.4f}  "
              f"(train={e.train_size} / test={e.test_size})")

    print(f"\nProjected loss rates (next {len(result.forecasted_loss_rates)} runs):")
    print(f"  {result.forecasted_loss_rates}")

    print("\nThreshold breach estimates (5.0% = initial CRITICAL severity boundary; 10.0% = higher escalation threshold):")
    for est in result.threshold_estimates:
        breach_info = (
            "ALREADY BREACHED" if est.already_breached
            else (f"~{est.estimated_runs_to_breach} runs" if est.within_horizon else "NOT within horizon")
        )
        role = (
            " [initial CRITICAL boundary]"
            if est.threshold_name == "HIGH"
            else (" [higher escalation threshold]" if est.threshold_name == "CRITICAL" else "")
        )
        print(f"  {est.threshold_name:<10} ({est.threshold_value:>5.1f}%) : {breach_info}{role}")

    print(f"\nNarrative: {result.narrative}")

    if result.limitation_notes:
        print("\nLimitation notes:")
        for note in result.limitation_notes:
            print(f"  • {note}")

    print("=" * 75 + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run isolated Phase 6 forecasting experiment")
    parser.add_argument(
        "--dataset",
        default="canonical_hospital_directory",
        help="Canonical dataset name (default: canonical_hospital_directory)",
    )
    parser.add_argument("--sample-size", type=int, default=SAMPLE_SIZE)
    args = parser.parse_args()
    run_forecasting_experiment(sample_size=args.sample_size, dataset_name=args.dataset)
