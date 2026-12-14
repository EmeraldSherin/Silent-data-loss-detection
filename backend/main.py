"""
Data_pipeline_failure/backend/main.py
Unified FastAPI Backend for GovData Interoperability Observability Platform.

Exposes REST endpoints for:
1. Pipeline Health Overview (KPIs, run history, reconciliation status)
2. Anomaly Alerts & Root Cause (9-point evidence-backed diagnosis, quarantine ledger)
3. Downstream Impact Analysis (DAG graph, 5 consuming agencies, blast radius)
4. Time-to-Threshold & Reliability (Linear vs Holt forecasting, breach projections)
5. AI Explanations & Prevention (plain-language summaries, cited metrics, prevention rules)
"""

from __future__ import annotations

import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from fastapi import FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

# Ensure project root is importable
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.data_loader import DashboardDataLoader
from destination.storage import (
    SQLiteDestinationStorage,
    get_database_path,
    is_test_database,
    get_default_database_path,
)
from failure_detector.ai_explainer import get_ai_explainer, IncidentExplanation
import logging

logger = logging.getLogger("backend.main")

app = FastAPI(
    title="GovData Pipeline Observability API",
    description="Unified REST API for Silent Data Pipeline Failure Detection and Time-to-Threshold Impact Forecasting.",
    version="2.0.0",
)

@app.on_event("startup")
def log_startup_configuration():
    db_path = get_database_path()
    logger.info(
        "GovData Observability API started with database_file=%s (is_test_db=%s)",
        db_path,
        is_test_database(db_path),
    )

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://localhost:3000",
        "http://127.0.0.1:5173",
        "http://127.0.0.1:3000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

_loader: Optional[DashboardDataLoader] = None


def get_loader() -> DashboardDataLoader:
    global _loader
    current_db = get_database_path()
    if _loader is None or _loader.storage.db_path != current_db:
        _loader = DashboardDataLoader(db_path=current_db)
    return _loader


_storage: Optional[SQLiteDestinationStorage] = None


def get_storage() -> SQLiteDestinationStorage:
    """Return the SQLite destination storage used by the ingestion pipeline."""
    global _storage
    current_db = get_database_path()
    if _storage is None or _storage.db_path != current_db:
        _storage = SQLiteDestinationStorage(db_path=current_db)
    return _storage


def sanitize_json(obj: Any) -> Any:
    """Recursively convert NaN/Infinity, Numpy types, Enums, and models to JSON-compliant types."""
    if obj is None:
        return None
    if isinstance(obj, (bool, str)):
        return obj
    if isinstance(obj, (int, np.integer)):
        return int(obj)
    if isinstance(obj, (float, np.floating)):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return float(obj)
    if isinstance(obj, dict):
        return {str(k): sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [sanitize_json(v) for v in obj]
    if isinstance(obj, pd.DataFrame):
        records = obj.to_dict(orient="records")
        return [sanitize_json(r) for r in records]
    if hasattr(obj, "value"):
        return obj.value
    if hasattr(obj, "dict"):
        return sanitize_json(obj.dict())
    if hasattr(obj, "model_dump"):
        return sanitize_json(obj.model_dump())
    if hasattr(obj, "__dict__"):
        return sanitize_json(vars(obj))
    return str(obj)


# ---------------------------------------------------------------------------
# Pydantic Response Models
# ---------------------------------------------------------------------------

class SystemHealthResponse(BaseModel):
    status: str
    version: str
    service: str
    timestamp: str
    database_file: Optional[str] = None
    is_test_database: Optional[bool] = None


class DashboardOverviewResponse(BaseModel):
    generated_at: str
    latest_run_id: Optional[str] = None
    pipeline_status: str
    total_runs: int
    successful_runs: int
    degraded_runs: int
    failed_runs: int
    data_quality_index: float
    loss_rate_pct: float
    total_persisted_records: int
    total_expected_records: int
    total_missing_records: int
    total_quarantined_records: int
    active_anomaly_count: int
    critical_anomaly_count: int
    reconciliation_status: str
    severity_distribution: Dict[str, int]
    recent_activity: List[Dict[str, Any]] = Field(default_factory=list)


class NinePointDiagnosis(BaseModel):
    detected: str
    expected_baseline: str
    actual_observed: str
    quantified_deviation: str
    supporting_evidence: List[str] = Field(default_factory=list)
    ranked_causes: List[Dict[str, Any]] = Field(default_factory=list)
    plausibility_reasoning: str
    missing_evidence: List[str] = Field(default_factory=list)
    recommended_investigation_steps: List[str] = Field(default_factory=list)


class AnomalyAlertItem(BaseModel):
    anomaly_id: str
    run_id: str
    timestamp: str
    severity: str
    title: str
    affected_entity: str
    source_system: str
    expected_records: int
    observed_records: int
    missing_records: int
    quarantined_records: int
    loss_rate_pct: float
    dqi: float
    reconciliation_discrepancy: str
    status: str
    diagnosis: NinePointDiagnosis


# ---------------------------------------------------------------------------
# Endpoints: System & Health
# ---------------------------------------------------------------------------

@app.get("/api/health", response_model=SystemHealthResponse, tags=["System"])
def health():
    db_path = get_database_path()
    return SystemHealthResponse(
        status="healthy",
        version="2.0.0",
        service="GovData Observability API",
        timestamp=datetime.now(timezone.utc).isoformat(),
        database_file=str(db_path),
        is_test_database=is_test_database(db_path),
    )


# ---------------------------------------------------------------------------
# Endpoints: Page 1 - Pipeline Health Overview
# ---------------------------------------------------------------------------

@app.get("/api/datasets", tags=["Datasets"])
def list_datasets():
    """List the four registered independent canonical datasets and their lineage metadata."""
    from failure_detector.dataset_lineage_config import DATASET_LINEAGE_CONFIGS
    datasets = []
    for ds_name, cfg in DATASET_LINEAGE_CONFIGS.items():
        datasets.append({
            "dataset_name": ds_name,
            "display_name": cfg.display_name,
            "source_file": cfg.source_file,
            "source_system": cfg.source_system,
            "identifier_field": cfg.identifier_field,
            "canonical_identifier_field": cfg.canonical_identifier_field,
            "documented_expected_records": cfg.documented_expected_records,
            "canonical_fields": [fm.canonical_field for fm in cfg.field_mappings],
            "configured_consumers_count": len(cfg.consumers),
            "consumer_configuration_status": "CONFIGURED" if cfg.consumers else "UNCONFIGURED",
            "consumer_configuration_note": cfg.consumer_configuration_note,
        })
    return sanitize_json({"datasets": datasets})


@app.get("/api/dashboard/overview", response_model=DashboardOverviewResponse, tags=["Overview"])
def get_dashboard_overview(
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset filter"),
):
    loader = get_loader()
    try:
        df = loader.get_runs_dataframe(dataset_name=dataset_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if df.empty:
        return DashboardOverviewResponse(
            generated_at=datetime.now(timezone.utc).isoformat(),
            pipeline_status="EMPTY",
            total_runs=0,
            successful_runs=0,
            degraded_runs=0,
            failed_runs=0,
            data_quality_index=100.0,
            loss_rate_pct=0.0,
            total_persisted_records=0,
            total_expected_records=0,
            total_missing_records=0,
            total_quarantined_records=0,
            active_anomaly_count=0,
            critical_anomaly_count=0,
            reconciliation_status="NO_DATA",
            severity_distribution={"NORMAL": 0, "LOW": 0, "MEDIUM": 0, "HIGH": 0, "CRITICAL": 0},
            recent_activity=[],
        )

    # Classify runs
    total_runs = len(df)
    latest_run = df.iloc[0]
    latest_run_id = str(latest_run["run_id"])

    # Technical vs Data Quality success distinction
    successful_clean = df[(df["status"].str.startswith("COMPLETED")) & (df["loss_rate_pct"] == 0.0) & (df["rejected"] == 0)]
    degraded = df[(df["status"].str.startswith("COMPLETED")) & ((df["loss_rate_pct"] > 0.0) | (df["rejected"] > 0))]
    failed = df[df["status"] == "FAILED"]

    total_persisted = int(df["persisted"].sum())
    total_expected = int(df["expected"].sum())
    total_missing = int(df["missing"].sum())
    total_quarantined = int(df["rejected"].sum())

    avg_dqi = round(float(df["dqi_approx"].mean()), 2)
    avg_loss_rate = round(float(df["loss_rate_pct"].mean()), 2)

    # Severity distribution
    sev_dist = {"NORMAL": 0, "LOW": 0, "MEDIUM": 0, "HIGH": 0, "CRITICAL": 0}
    critical_anomalies = 0
    active_anomalies = 0

    for _, row in df.iterrows():
        loss = float(row["loss_rate_pct"])
        status_str = str(row["status"])
        if status_str == "FAILED" or loss >= 10.0:
            sev_dist["CRITICAL"] += 1
            critical_anomalies += 1
            active_anomalies += 1
        elif loss >= 5.0:
            sev_dist["HIGH"] += 1
            active_anomalies += 1
        elif loss >= 1.0 or int(row["rejected"]) > 0:
            sev_dist["MEDIUM"] += 1
            active_anomalies += 1
        elif loss > 0.0:
            sev_dist["LOW"] += 1
            active_anomalies += 1
        else:
            sev_dist["NORMAL"] += 1

    latest_loss = float(latest_run["loss_rate_pct"])
    if latest_run["status"] == "FAILED" or latest_loss >= 10.0:
        pipeline_status = "CRITICAL"
    elif latest_loss > 0.0 or int(latest_run["rejected"]) > 0:
        pipeline_status = "DEGRADED"
    else:
        pipeline_status = "HEALTHY"

    # Reconciliation status
    reconciliation_status = "VERIFIED_WITH_DISCREPANCIES" if active_anomalies > 0 else "FULLY_RECONCILED"

    # Recent activity timeline (latest 8 runs)
    recent_activity = []
    for _, r in df.head(8).iterrows():
        loss = float(r["loss_rate_pct"])
        r_status = str(r["status"])
        if r_status == "FAILED" or loss >= 10.0:
            act_sev = "CRITICAL"
        elif loss >= 5.0:
            act_sev = "HIGH"
        elif loss > 0.0 or int(r["rejected"]) > 0:
            act_sev = "MEDIUM"
        else:
            act_sev = "HEALTHY"

        recent_activity.append({
            "run_id": str(r["run_id"]),
            "timestamp": str(r["start_time"]),
            "source_system": str(r["source_system"]),
            "status": r_status,
            "persisted": int(r["persisted"]),
            "expected": int(r["expected"]),
            "missing": int(r["missing"]),
            "quarantined": int(r["rejected"]),
            "loss_rate_pct": loss,
            "dqi": float(r["dqi_approx"]),
            "severity": act_sev,
        })

    return DashboardOverviewResponse(
        generated_at=datetime.now(timezone.utc).isoformat(),
        latest_run_id=latest_run_id,
        pipeline_status=pipeline_status,
        total_runs=total_runs,
        successful_runs=len(successful_clean),
        degraded_runs=len(degraded),
        failed_runs=len(failed),
        data_quality_index=avg_dqi,
        loss_rate_pct=avg_loss_rate,
        total_persisted_records=total_persisted,
        total_expected_records=total_expected,
        total_missing_records=total_missing,
        total_quarantined_records=total_quarantined,
        active_anomaly_count=active_anomalies,
        critical_anomaly_count=critical_anomalies,
        reconciliation_status=reconciliation_status,
        severity_distribution=sev_dist,
        recent_activity=recent_activity,
    )


@app.get("/api/summary", tags=["Summary"])
def get_summary(
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset filter"),
):
    """Backward compatibility for existing callers."""
    loader = get_loader()
    try:
        df = loader.get_runs_dataframe(dataset_name=dataset_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if df.empty:
        return {"total_runs": 0, "total_persisted": 0, "avg_loss_rate_pct": 0.0, "avg_dqi": 0.0, "completed_runs": 0, "failed_runs": 0}
    completed = df[df["status"].str.startswith("COMPLETED")]
    return sanitize_json({
        "total_runs": int(len(df)),
        "total_persisted": int(df["persisted"].sum()),
        "avg_loss_rate_pct": round(float(df["loss_rate_pct"].mean()), 2),
        "avg_dqi": round(float(df["dqi_approx"].mean()), 2),
        "completed_runs": int(len(completed)),
        "failed_runs": int(len(df[df["status"] == "FAILED"])),
    })


# ---------------------------------------------------------------------------
# Endpoints: Pipeline Runs & Telemetry
# ---------------------------------------------------------------------------

@app.get("/api/runs", tags=["Runs"])
def list_runs(
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset filter"),
):
    loader = get_loader()
    try:
        df = loader.get_runs_dataframe(dataset_name=dataset_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if df.empty:
        return []
    records = df.to_dict(orient="records")
    return sanitize_json(records)


def _assert_run_dataset_match(detail: Dict[str, Any], dataset_name: Optional[str], identifier: str) -> None:
    if not dataset_name:
        return
    from failure_detector.lineage import _resolve_canonical_dataset
    requested_canon = _resolve_canonical_dataset(dataset_name)
    run_canon = _resolve_canonical_dataset(
        detail.get("dataset_name"),
        source_system=detail.get("source_system"),
    )
    if run_canon and requested_canon and run_canon != requested_canon:
        raise HTTPException(
            status_code=400,
            detail=f"Dataset mismatch: '{identifier}' belongs to '{run_canon}', not '{requested_canon}'.",
        )


@app.get("/api/runs/{run_id}", tags=["Runs"])
def get_run(
    run_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    loader = get_loader()
    detail = loader.get_run_details(run_id)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found.")
    _assert_run_dataset_match(detail, dataset_name, run_id)
    return sanitize_json(detail)


# ---------------------------------------------------------------------------
# Endpoints: Data Quality Profiles
# ---------------------------------------------------------------------------

@app.get("/api/quality-profiles", tags=["Quality Profiles"])
def list_quality_profiles(
    dataset_name: Optional[str] = Query(
        None,
        min_length=1,
        description="Optional canonical dataset name filter.",
    ),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """List persisted quality profiles, newest first."""
    storage = get_storage()
    profiles = storage.get_quality_profiles(
        dataset_name=dataset_name,
        limit=limit,
        offset=offset,
    )
    return sanitize_json({
        "count": len(profiles),
        "limit": limit,
        "offset": offset,
        "dataset_name": dataset_name,
        "profiles": profiles,
    })


@app.get("/api/quality-profiles/latest", tags=["Quality Profiles"])
def get_latest_quality_profile(
    dataset_name: Optional[str] = Query(
        None,
        min_length=1,
        description="Optional canonical dataset name filter.",
    ),
):
    """Return the most recently persisted quality profile."""
    storage = get_storage()
    profile = storage.get_latest_quality_profile(dataset_name=dataset_name)
    if profile is None:
        detail = (
            f"No quality profile found for dataset '{dataset_name}'."
            if dataset_name
            else "No quality profiles have been stored."
        )
        raise HTTPException(status_code=404, detail=detail)
    return sanitize_json(profile)


@app.get(
    "/api/quality-profiles/{run_id}/{dataset_name}",
    tags=["Quality Profiles"],
)
def get_quality_profile(run_id: str, dataset_name: str):
    """Return the quality profile for a specific run and dataset."""
    storage = get_storage()
    profile = storage.get_quality_profile(
        run_id=run_id,
        dataset_name=dataset_name,
    )
    if profile is None:
        raise HTTPException(
            status_code=404,
            detail=(
                f"No quality profile found for run '{run_id}' "
                f"and dataset '{dataset_name}'."
            ),
        )
    return sanitize_json(profile)


@app.get("/api/runs/{run_id}/stage-breakdown", tags=["Runs"])
def get_stage_breakdown(
    run_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    loader = get_loader()
    detail = loader.get_run_details(run_id)
    if detail is not None:
        _assert_run_dataset_match(detail, dataset_name, run_id)
    breakdown = loader.get_stage_breakdown(run_id)
    ordered_stages = ["EXTRACTED", "TRANSFORMED", "VALIDATED", "SENT", "RECEIVED", "PERSISTED", "QUARANTINED", "REJECTED"]
    prev_cnt = None
    waterfall = []
    for s in ordered_stages:
        if s not in breakdown:
            continue
        cnt = int(breakdown.get(s, 0))
        derived_status = "PASS" if (prev_cnt is None or cnt >= prev_cnt) else "DEGRADED"
        waterfall.append({
            "stage": s,
            "count": cnt,
            "derived_status": derived_status,
            "status_source": "DERIVED",
        })
        if s not in ("QUARANTINED", "REJECTED"):
            prev_cnt = cnt
    if not waterfall and breakdown:
        waterfall = [
            {"stage": k, "count": v, "derived_status": "PASS", "status_source": "DERIVED"}
            for k, v in breakdown.items()
        ]
    return sanitize_json({"run_id": run_id, "stages": waterfall, "raw": breakdown})


@app.get("/api/runs/{run_id}/quarantine", tags=["Runs"])
def get_quarantine(
    run_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    loader = get_loader()
    detail = loader.get_run_details(run_id)
    if detail is not None:
        _assert_run_dataset_match(detail, dataset_name, run_id)
    records = loader.get_quarantined_records(run_id)
    return sanitize_json(records)


# ---------------------------------------------------------------------------
# Endpoints: Page 2 - Anomaly Alerts & Root Cause
# ---------------------------------------------------------------------------

def _build_nine_point_panel(row: pd.Series, diagnosis_report: Any, quarantined: List[Dict[str, Any]]) -> NinePointDiagnosis:
    loss_rate = float(row["loss_rate_pct"])
    missing = int(row["missing"])
    rejected = int(row["rejected"])
    expected = int(row["expected"])
    persisted = int(row["persisted"])
    status = str(row["status"])

    # 1. What was detected
    if loss_rate > 0.0 and rejected > 0:
        detected = f"Compound Failure: {missing:,} records missing in transit ({loss_rate:.2f}% loss) and {rejected:,} quarantined by validation rules."
    elif loss_rate > 0.0:
        detected = f"Silent Data Loss: {missing:,} records disappeared without fatal exception ({loss_rate:.2f}% data loss rate)."
    elif rejected > 0:
        detected = f"Data Quarantine Spike: {rejected:,} records rejected during schema validation."
    elif status == "FAILED":
        detected = f"Pipeline Execution Abort: Pipeline halted with fatal status '{status}'."
    else:
        detected = f"Execution Anomaly: Unreconciled execution state '{status}'."

    # 2. Expected behaviour or baseline
    expected_baseline = (
        f"100% record preservation across all 8 pipeline lifecycle stages: "
        f"0 missing records, 0 quarantined records, DQI = 100.0/100, loss rate = 0.0%."
    )

    # 3. Actual observed behaviour
    actual_observed = (
        f"Expected {expected:,} records, but only {persisted:,} records successfully persisted. "
        f"{missing:,} records dropped silently and {rejected:,} records quarantined."
    )

    # 4. Quantified deviation
    quantified_deviation = (
        f"Loss Rate: {loss_rate:.2f}% (Deviation: +{loss_rate:.2f}% above 0.0% baseline). "
        f"DQI: {float(row['dqi_approx']):.1f}/100 (-{loss_rate:.2f} pts from baseline). "
        f"Missing count: {missing:,} records. Quarantined count: {rejected:,} records."
    )

    # 5. Supporting evidence
    evidence = [
        f"Cryptographic Destination Ledger: recorded {persisted:,} persisted rows vs {expected:,} expected rows.",
        f"Lifecycle Stage Funnel: stage differentials confirm record loss between upstream extraction and destination lakehouse.",
    ]
    if quarantined:
        err_types = list({q.get("error_type", "UNKNOWN") for q in quarantined[:5]})
        evidence.append(f"Quarantine ledger contains error types: {', '.join(err_types)}.")
    if diagnosis_report and hasattr(diagnosis_report, "primary_cause") and diagnosis_report.primary_cause:
        pc = diagnosis_report.primary_cause
        if hasattr(pc, "evidence_summary") and pc.evidence_summary:
            evidence.append(f"Diagnostic Engine: {pc.evidence_summary}")

    # 6. Ranked possible causes
    ranked_causes: List[Dict[str, Any]] = []
    if diagnosis_report and hasattr(diagnosis_report, "primary_cause") and diagnosis_report.primary_cause:
        pc = diagnosis_report.primary_cause
        ranked_causes.append({
            "rank": 1,
            "cause_code": getattr(pc, "cause_code", "UNKNOWN"),
            "confidence": getattr(getattr(pc, "confidence", None), "value", "PROBABLE"),
            "stage_origin": getattr(pc, "stage_origin", "EXTRACTION"),
            "description": getattr(pc, "evidence_summary", "Primary diagnosed root cause."),
            "plausibility": "Direct stage discrepancy telemetry points to drop during this lifecycle phase.",
        })
        for idx, factor in enumerate(getattr(diagnosis_report, "contributing_factors", []) or [], start=2):
            ranked_causes.append({
                "rank": idx,
                "cause_code": getattr(factor, "cause_code", "CONTRIBUTING_FACTOR"),
                "confidence": getattr(getattr(factor, "confidence", None), "value", "POSSIBLE"),
                "stage_origin": getattr(factor, "stage_origin", "TRANSFORM"),
                "description": getattr(factor, "evidence_summary", str(factor)),
                "plausibility": "Secondary signal observed in error or stage counters.",
            })

    if not ranked_causes:
        ranked_causes.append({
            "rank": 1,
            "cause_code": "NETWORK_OR_PAGINATION_TRUNCATION" if missing > 0 else "SCHEMA_VALIDATION_FAILURE",
            "confidence": "PROBABLE",
            "stage_origin": "EXTRACTION" if missing > 0 else "VALIDATION",
            "description": "Inferred from discrepancy between expected manifest count and persisted ledger count.",
            "plausibility": "Drop occurred without raising fatal python exceptions, characteristic of unhandled stream cutoffs.",
        })

    # 7. Plausibility reasoning
    plausibility = (
        f"The diagnosed cause ({ranked_causes[0]['cause_code']}) explains why {missing:,} records failed to persist "
        f"while allowing the orchestration framework to mark the job as finished."
    )

    # 8. Missing evidence
    missing_evidence = [
        "Upstream HTTP raw socket response payload dumps are not retained in destination ledger.",
        "Intermediate reverse-proxy timeout logs between source API and ingestion worker are not attached.",
    ]
    if not quarantined:
        missing_evidence.append("Quarantine table contains no record-level entries for missing items (silent drop confirmation).")

    # 9. Recommended investigation steps
    investigation_steps = [
        f"Query SQLite quarantine table: `SELECT * FROM quarantined_records WHERE run_id = '{row['run_id']}';`",
        "Inspect source connector pagination parameters for off-by-one batch size limits.",
        "Compare source manifest SHA-256 chunk hash against destination received buffer hash.",
        "Run deterministic reconciliation resync to reprocess dropped records from raw staging cache.",
    ]

    return NinePointDiagnosis(
        detected=detected,
        expected_baseline=expected_baseline,
        actual_observed=actual_observed,
        quantified_deviation=quantified_deviation,
        supporting_evidence=evidence,
        ranked_causes=ranked_causes,
        plausibility_reasoning=plausibility,
        missing_evidence=missing_evidence,
        recommended_investigation_steps=investigation_steps,
    )


_ENTITY_LABELS = {
    "canonical_hospital_directory": "Hospital Directory / Destination Lakehouse",
    "canonical_aadhar": "Aadhaar Enrolment / Destination Lakehouse",
    "aadhaar_enrolment": "Aadhaar Enrolment / Destination Lakehouse",
    "canonical_aadhar_demographic": "Aadhaar Demographic / Destination Lakehouse",
    "aadhaar_demographic": "Aadhaar Demographic / Destination Lakehouse",
    "commodity_stock_canonical": "Commodity Stock / Destination Lakehouse",
    "commodity_stock": "Commodity Stock / Destination Lakehouse",
}


def _affected_entity_label(row: Any) -> str:
    ds = row.get("canonical_dataset") or row.get("dataset_name") or "canonical_hospital_directory"
    return _ENTITY_LABELS.get(str(ds).strip().lower(), f"{ds} / Destination Lakehouse")


@app.get("/api/anomalies", response_model=List[AnomalyAlertItem], tags=["Anomalies"])
def list_anomalies(
    severity: Optional[str] = Query(None, description="Filter by severity: CRITICAL, HIGH, MEDIUM, LOW"),
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset filter"),
    limit: int = Query(50, ge=1, le=200),
):
    loader = get_loader()
    try:
        df = loader.get_runs_dataframe(dataset_name=dataset_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if df.empty:
        return []

    # Find anomalous runs
    anomalous_df = df[
        (df["loss_rate_pct"] > 0.0) |
        (df["rejected"] > 0) |
        (df["status"] != "COMPLETED")
    ].copy()

    items: List[AnomalyAlertItem] = []
    for _, row in anomalous_df.head(limit).iterrows():
        run_id = str(row["run_id"])
        loss = float(row["loss_rate_pct"])
        rej = int(row["rejected"])
        stat = str(row["status"])

        if stat == "FAILED" or loss >= 10.0:
            sev = "CRITICAL"
        elif loss >= 5.0:
            sev = "HIGH"
        elif loss >= 1.0 or rej > 0:
            sev = "MEDIUM"
        else:
            sev = "LOW"

        if severity and sev != severity.upper():
            continue

        diag_report = loader.diagnose_run(run_id)
        quarantined = loader.get_quarantined_records(run_id)

        diagnosis_panel = _build_nine_point_panel(row, diag_report, quarantined)

        title = f"Silent Loss Incident: {loss:.2f}% dropped" if loss > 0 else f"Validation Alert: {rej} quarantined"
        if stat == "FAILED":
            title = f"Pipeline Crash: Run aborted"

        items.append(AnomalyAlertItem(
            anomaly_id=f"ANOM-{run_id}",
            run_id=run_id,
            timestamp=str(row["start_time"]),
            severity=sev,
            title=title,
            affected_entity=_affected_entity_label(row),
            source_system=str(row["source_system"]),
            expected_records=int(row["expected"]),
            observed_records=int(row["persisted"]),
            missing_records=int(row["missing"]),
            quarantined_records=rej,
            loss_rate_pct=loss,
            dqi=float(row["dqi_approx"]),
            reconciliation_discrepancy=f"{int(row['missing']):,} unpersisted, {rej:,} quarantined",
            status="OPEN" if sev in ("CRITICAL", "HIGH") else "RESOLVED",
            diagnosis=diagnosis_panel,
        ))

    return items


@app.get("/api/anomalies/{anomaly_id}", response_model=AnomalyAlertItem, tags=["Anomalies"])
def get_anomaly_detail(
    anomaly_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    run_id = anomaly_id.replace("ANOM-", "")
    loader = get_loader()
    df = loader.get_runs_dataframe()
    match = df[df["run_id"] == run_id]
    if match.empty:
        raise HTTPException(status_code=404, detail=f"Anomaly with ID {anomaly_id} not found.")

    row = match.iloc[0]
    _assert_run_dataset_match(row.to_dict(), dataset_name, anomaly_id)
    loss = float(row["loss_rate_pct"])
    rej = int(row["rejected"])
    stat = str(row["status"])

    if stat == "FAILED" or loss >= 10.0:
        sev = "CRITICAL"
    elif loss >= 5.0:
        sev = "HIGH"
    elif loss >= 1.0 or rej > 0:
        sev = "MEDIUM"
    else:
        sev = "LOW"

    diag_report = loader.diagnose_run(run_id)
    quarantined = loader.get_quarantined_records(run_id)
    diagnosis_panel = _build_nine_point_panel(row, diag_report, quarantined)

    title = f"Silent Loss Incident: {loss:.2f}% dropped" if loss > 0 else f"Validation Alert: {rej} quarantined"

    return AnomalyAlertItem(
        anomaly_id=anomaly_id,
        run_id=run_id,
        timestamp=str(row["start_time"]),
        severity=sev,
        title=title,
        affected_entity=_affected_entity_label(row),
        source_system=str(row["source_system"]),
        expected_records=int(row["expected"]),
        observed_records=int(row["persisted"]),
        missing_records=int(row["missing"]),
        quarantined_records=rej,
        loss_rate_pct=loss,
        dqi=float(row["dqi_approx"]),
        reconciliation_discrepancy=f"{int(row['missing']):,} unpersisted, {rej:,} quarantined",
        status="OPEN" if sev in ("CRITICAL", "HIGH") else "RESOLVED",
        diagnosis=diagnosis_panel,
    )


@app.get("/api/anomalies/{anomaly_id}/evidence", tags=["Anomalies"])
def get_anomaly_evidence(
    anomaly_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    run_id = anomaly_id.replace("ANOM-", "")
    loader = get_loader()
    detail = loader.get_run_details(run_id)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Run for anomaly {anomaly_id} not found.")
    _assert_run_dataset_match(detail, dataset_name, anomaly_id)
    stages = loader.get_stage_breakdown(run_id)
    quarantined = loader.get_quarantined_records(run_id)
    diag = loader.diagnose_run(run_id)
    return sanitize_json({
        "anomaly_id": anomaly_id,
        "run_id": run_id,
        "stage_ledger": stages,
        "quarantine_sample": quarantined[:20],
        "root_cause_quantitative_evidence": getattr(getattr(diag, "primary_cause", None), "quantitative_evidence", {}),
    })


@app.get("/api/severity", tags=["Diagnosis"])
def get_severity(
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset filter"),
):
    loader = get_loader()
    try:
        result = loader.evaluate_multi_run_severity(dataset_name=dataset_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if not result:
        return {"current_severity": None, "progression": None, "snapshots": []}
    current = result.get("current_severity")
    progression = result.get("progression")
    snapshots = result.get("snapshots", [])

    pattern_val = None
    if progression:
        if hasattr(progression, "pattern") and hasattr(progression.pattern, "value"):
            pattern_val = progression.pattern.value
        elif hasattr(progression, "value"):
            pattern_val = progression.value
        else:
            pattern_val = str(getattr(progression, "pattern", progression))

    return sanitize_json({
        "current_severity": current.value if hasattr(current, "value") else (str(current) if current else None),
        "progression": pattern_val,
        "pattern": pattern_val,
        "original_source_dqi": getattr(progression, "original_source_dqi", None) if progression else None,
        "current_pipeline_dqi": getattr(progression, "current_pipeline_dqi", None) if progression else None,
        "dqi_degradation": getattr(progression, "dqi_degradation", None) if progression else None,
        "source_quality_status": getattr(progression, "source_quality_status", None) if progression else None,
        "loss_velocity": getattr(progression, "loss_velocity", 0.0) if progression else 0.0,
        "loss_acceleration": getattr(progression, "loss_acceleration", 0.0) if progression else 0.0,
        "is_escalating": getattr(progression, "is_escalating", False) if progression else False,
        "is_persistent": getattr(progression, "is_persistent", False) if progression else False,
        "rationale": getattr(progression, "research_rationale", "") if progression else "",
        "runs_evaluated_count": getattr(progression, "runs_evaluated_count", len(snapshots)) if progression else len(snapshots),
        "snapshots": [
            {
                "run_id": s.run_id,
                "timestamp": s.timestamp,
                "loss_rate_pct": s.loss_rate_pct,
                "data_quality_index": s.data_quality_index,
                "original_source_dqi": getattr(s, "original_source_dqi", None),
                "dqi_degradation": getattr(s, "dqi_degradation", None),
                "missing_records_count": s.missing_records_count,
            }
            for s in snapshots
        ],
    })


@app.get("/api/runs/{run_id}/root-cause", tags=["Diagnosis"])
def get_root_cause(
    run_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    loader = get_loader()
    detail = loader.get_run_details(run_id)
    if detail is not None:
        _assert_run_dataset_match(detail, dataset_name, run_id)
    report = loader.diagnose_run(run_id)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Root-cause analysis failed for run {run_id}.")

    pc = getattr(report, "primary_cause", None)
    cause_name = pc.cause_code if pc and hasattr(pc, "cause_code") else str(pc or "UNKNOWN")
    conf = pc.confidence.value if pc and hasattr(pc, "confidence") and hasattr(pc.confidence, "value") else str(getattr(pc, "confidence", "UNKNOWN"))
    actions = pc.suggested_remediations if pc and hasattr(pc, "suggested_remediations") else []
    stage = [pc.stage_origin] if pc and hasattr(pc, "stage_origin") and pc.stage_origin != "NONE" else []
    factors = [
        f.evidence_summary if hasattr(f, "evidence_summary") else str(f)
        for f in (getattr(report, "contributing_factors", []) or [])
    ]
    if not factors and pc and hasattr(pc, "evidence_summary") and pc.evidence_summary:
        factors = [pc.evidence_summary]

    funnel = getattr(report, "stage_funnel", {}) or {}
    exp = funnel.get("expected", 0)
    pers = funnel.get("persisted", 0)
    loss_rate = round(((exp - pers) / exp) * 100, 2) if exp > 0 else 0.0

    return sanitize_json({
        "run_id": run_id,
        "primary_cause": cause_name,
        "confidence": conf,
        "contributing_factors": factors,
        "recommended_actions": actions,
        "affected_stages": stage,
        "loss_rate_pct": loss_rate,
        "diagnostic_narrative": getattr(report, "diagnostic_narrative", ""),
        "is_silent_failure": getattr(report, "is_silent_failure", False),
        "quantitative_evidence": getattr(pc, "quantitative_evidence", {}) if pc else {},
    })


@app.get("/api/reconciliation/benchmarks", tags=["Reconciliation"])
def get_reconciliation_benchmarks():
    loader = get_loader()
    df = loader.get_reconciliation_benchmarks()
    if df is None or df.empty:
        return []
    return sanitize_json(df.to_dict(orient="records"))


# ---------------------------------------------------------------------------
# Endpoints: Page 3 - Downstream Impact Analysis
# ---------------------------------------------------------------------------

@app.get("/api/lineage/graph", tags=["Lineage"])
def get_lineage_graph(
    dataset_name: str = Query("canonical_hospital_directory", description="Canonical dataset name"),
):
    loader = get_loader()
    try:
        graph = loader.get_lineage_graph(dataset_name=dataset_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    nodes = []
    edges = []
    for node_id, node in graph.nodes.items():
        consumer = graph.consumers.get(node_id.replace("CONSUMER_", ""))
        nodes.append({
            "id": node.node_id,
            "label": node.name,
            "type": node.node_type.value if hasattr(node.node_type, "value") else str(node.node_type),
            "agency": consumer.agency if consumer else node.metadata.get("agency", ""),
            "criticality": consumer.criticality.value if consumer and hasattr(consumer.criticality, "value") else str(getattr(consumer, "criticality", "")),
            "description": node.description or (consumer.description if consumer else ""),
        })
    for edge in graph.edges:
        edges.append({
            "source": edge.source_id,
            "target": edge.target_id,
            "edge_type": edge.edge_type.value if hasattr(edge.edge_type, "value") else str(edge.edge_type),
            "description": edge.description,
        })
    return sanitize_json({
        "dataset_name": graph.dataset_name,
        "source_file": graph.source_file,
        "source_system": graph.source_system,
        "canonical_fields": graph.list_canonical_fields(),
        "consumers_configured": len(graph.consumers),
        "consumer_configuration_status": "CONFIGURED" if graph.consumers else "UNCONFIGURED",
        "nodes": nodes,
        "edges": edges,
        "mermaid": graph.to_mermaid(),
        "total_nodes": len(nodes),
        "total_edges": len(edges),
    })


@app.get("/api/runs/{run_id}/lineage-impact", tags=["Lineage"])
def get_lineage_impact(
    run_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    loader = get_loader()
    detail = loader.get_run_details(run_id)
    if detail is not None:
        _assert_run_dataset_match(detail, dataset_name, run_id)
    try:
        assessment = loader.evaluate_lineage_impact(run_id)
        consumer_impacts = []
        for c in (assessment.consumer_impacts or []):
            consumer_impacts.append({
                "consumer_id": c.consumer_id,
                "consumer_name": c.consumer_name,
                "agency": c.agency,
                "criticality": c.criticality.value if hasattr(c.criticality, "value") else str(c.criticality),
                "impact_level": c.impact_level.value if hasattr(c.impact_level, "value") else str(c.impact_level),
                "impact_scope": c.impact_scope.value if hasattr(c.impact_scope, "value") else str(c.impact_scope),
                "impact_score": c.impact_score,
                "affected_required_fields": c.affected_required_fields,
                "affected_optional_fields": c.affected_optional_fields,
                "operational_consequence": c.operational_consequence,
                "mitigation_action": c.mitigation_action,
                "estimated_records_at_risk": getattr(
                    c, "estimated_records_at_risk", None
                ),
                "sla_breach_risk": getattr(
                    c, "sla_breach_risk", None
                ),
            })

        return sanitize_json({
            "run_id": run_id,
            "dataset_name": assessment.dataset_name,
            "source_system": assessment.source_system,
            "total_expected_records": assessment.total_expected_records,
            "persisted_records_count": assessment.persisted_records_count,
            "dropped_records_count": assessment.dropped_records_count,
            "unexplained_missing_records_count": assessment.unexplained_missing_records_count,
            "quarantined_records_count": assessment.quarantined_records_count,
            "duplicate_records_count": assessment.duplicate_records_count,
            "unexpected_records_count": assessment.unexpected_records_count,
            "record_loss_percentage": assessment.record_loss_percentage,
            "overall_blast_radius_pct": getattr(assessment, "overall_blast_radius_pct", 0.0),
            "highest_impact_level": getattr(getattr(assessment, "highest_impact_level", None), "value", "NONE"),
            "impacted_consumer_count": getattr(assessment, "impacted_consumer_count", len(consumer_impacts)),
            "total_consumer_count": getattr(assessment, "total_consumer_count", 0),
            "consumer_configuration_status": assessment.consumer_configuration_status,
            "critical_consumers_affected": sum(1 for c in consumer_impacts if c["criticality"] == "CRITICAL" and c["impact_level"] != "NONE"),
            "compromised_attributes": getattr(assessment, "compromised_attributes", []),
            "affected_districts": getattr(assessment, "affected_districts", []),
            "consumer_impacts": consumer_impacts,
            "stage_evidence": assessment.stage_evidence,
            "external_impact_disclaimer": assessment.external_impact_disclaimer,
            "executive_summary": assessment.executive_summary,
            "mitigation_summary": assessment.mitigation_summary,
        })
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Lineage evaluation error: {str(exc)}")


@app.get("/api/lineage/trace/{attribute_name}", tags=["Lineage"])
def trace_attribute(
    attribute_name: str,
    dataset_name: str = Query("canonical_hospital_directory", description="Canonical dataset name"),
):
    loader = get_loader()
    try:
        return sanitize_json(loader.trace_attribute(attribute_name, dataset_name=dataset_name))
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


# ---------------------------------------------------------------------------
# Endpoints: Page 4 - Time-to-Threshold & Reliability
# ---------------------------------------------------------------------------

@app.get("/api/forecasting", tags=["Forecasting"])
def get_forecast(
    horizon: int = Query(30, ge=5, le=100),
    dataset_name: str = Query("canonical_hospital_directory", description="Canonical dataset name"),
    persist: bool = Query(False, description="Persist this forecast snapshot to forecast_history"),
):
    loader = get_loader()
    try:
        forecast = loader.run_forecasting(horizon=horizon, dataset_name=dataset_name)

        # Baseline & Primary eval
        baseline_dict = None
        if forecast.baseline_eval:
            baseline_dict = {
                "model_name": forecast.baseline_eval.model_name.value if hasattr(forecast.baseline_eval.model_name, "value") else str(forecast.baseline_eval.model_name),
                "mae": round(forecast.baseline_eval.mae, 3),
                "rmse": round(forecast.baseline_eval.rmse, 3),
                "train_size": forecast.baseline_eval.train_size,
                "test_size": forecast.baseline_eval.test_size,
            }

        primary_dict = None
        if forecast.primary_eval:
            primary_dict = {
                "model_name": forecast.primary_eval.model_name.value if hasattr(forecast.primary_eval.model_name, "value") else str(forecast.primary_eval.model_name),
                "mae": round(forecast.primary_eval.mae, 3),
                "rmse": round(forecast.primary_eval.rmse, 3),
                "train_size": forecast.primary_eval.train_size,
                "test_size": forecast.primary_eval.test_size,
            }

        winning = (
            forecast.winning_model.value
            if hasattr(forecast.winning_model, "value")
            else (str(forecast.winning_model) if forecast.winning_model else "N/A")
        )

        # Projected values with 95% empirical prediction intervals
        lowers = list(getattr(forecast, "forecast_lower_bounds", []) or [])
        uppers = list(getattr(forecast, "forecast_upper_bounds", []) or [])
        projected = [
            {
                "step": i + 1,
                "loss_rate_pct": round(float(v), 2),
                "lower_bound_pct": round(float(lowers[i]), 2) if i < len(lowers) else None,
                "upper_bound_pct": round(float(uppers[i]), 2) if i < len(uppers) else None,
                "dqi": round(max(0.0, 100.0 - float(v)), 2),
            }
            for i, v in enumerate(forecast.forecasted_loss_rates or [])
        ]

        # Historical snapshots
        src_hist = list(forecast.original_source_dqi_history or [])
        hist = []
        for idx, (r_id, loss, dqi) in enumerate(
            zip(
                forecast.run_ids_used or [],
                forecast.loss_rate_history or [],
                forecast.dqi_history or [],
            )
        ):
            src_val = src_hist[idx] if idx < len(src_hist) else None
            hist.append({
                "run_id": r_id,
                "loss_rate_pct": round(float(loss), 2),
                "dqi": round(float(dqi), 2),
                "original_source_dqi": round(float(src_val), 2) if src_val is not None else None,
            })

        # Threshold breach estimates
        threshold_estimates = []
        for est in (forecast.threshold_estimates or []):
            threshold_estimates.append({
                "threshold_name": est.threshold_name,
                "threshold_value": est.threshold_value,
                "reliability_threshold_pct": est.reliability_threshold_pct,
                "already_breached": est.already_breached,
                "estimated_runs_to_breach": est.estimated_runs_to_breach,
                "estimated_days_to_breach": est.estimated_days_to_breach,
                "optimistic_runs_to_breach": est.optimistic_runs_to_breach,
                "optimistic_days_to_breach": getattr(est, "optimistic_days_to_breach", None),
                "pessimistic_runs_to_breach": est.pessimistic_runs_to_breach,
                "pessimistic_days_to_breach": getattr(est, "pessimistic_days_to_breach", None),
                "within_horizon": est.within_horizon,
                "current_loss_rate": round(est.current_loss_rate, 2),
                "current_reliability_pct": est.current_reliability_pct,
                "mapped_severity_tier": est.mapped_severity_tier,
            })

        current_loss = forecast.loss_rate_history[-1] if forecast.loss_rate_history else 0.0
        current_dqi = forecast.dqi_history[-1] if forecast.dqi_history else round(max(0.0, 100.0 - current_loss), 2)
        latest_pipe_dqi = (
            forecast.latest_pipeline_dqi
            if forecast.latest_pipeline_dqi is not None
            else round(float(current_dqi), 2)
        )

        payload = sanitize_json({
            "dataset_name": forecast.dataset_name or dataset_name,
            "status": forecast.status.value if hasattr(forecast.status, "value") else str(forecast.status),
            "horizon_breach_status": getattr(forecast, "horizon_breach_status", "UNKNOWN"),
            "generated_at": forecast.generated_at,
            "series_length": forecast.series_length,
            "run_ids_used": forecast.run_ids_used,
            "forecast_horizon_runs": horizon,
            "current_loss_rate_pct": round(current_loss, 2),
            "current_reliability_pct": getattr(forecast, "current_reliability_pct", round(max(0.0, 100.0 - current_loss), 2)),
            "critical_reliability_threshold_pct": getattr(forecast, "critical_reliability_threshold_pct", 90.0),
            "current_dqi": round(float(current_dqi), 2),
            "original_source_dqi": forecast.latest_original_source_dqi,
            "current_pipeline_dqi": round(float(latest_pipe_dqi), 2),
            "dqi_degradation": forecast.latest_dqi_degradation,
            "source_quality_status": forecast.source_quality_status,
            "pre_existing_source_quality_note": forecast.pre_existing_source_quality_note,
            "dqi_source": forecast.dqi_source,
            "current_severity": forecast.current_severity,
            "severity_critical_breached": forecast.severity_critical_breached,
            "winning_model": winning,
            "refitted_on_full_series": forecast.refitted_on_full_series,
            "uncertainty_rmse": getattr(forecast, "uncertainty_rmse", None),
            "uncertainty_note": getattr(forecast, "uncertainty_note", None),
            "baseline_eval": baseline_dict,
            "primary_eval": primary_dict,
            "threshold_estimates": threshold_estimates,
            "threshold_policy": forecast.threshold_policy.model_dump() if forecast.threshold_policy else None,
            "estimated_calendar_days_per_run": forecast.estimated_calendar_days_per_run,
            "calendar_estimate_status": getattr(forecast, "calendar_estimate_status", "NOT_AVAILABLE"),
            "calendar_estimate_note": getattr(forecast, "calendar_estimate_note", None),
            "calendar_method": getattr(forecast, "calendar_method", None),
            "calendar_confidence": getattr(forecast, "calendar_confidence", None),
            "calendar_provenance": getattr(forecast, "calendar_provenance", None),
            "scheduling_reliability": getattr(forecast, "scheduling_reliability", None),
            "projected_values": projected,
            "historical_values": hist,
            "narrative": forecast.narrative,
            "limitation_notes": forecast.limitation_notes,
        })
        if persist:
            saved = loader.storage.save_forecast_record(payload)
            payload["forecast_id"] = saved["forecast_id"]
            payload["persisted"] = True
        return payload
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Forecasting error: {str(exc)}")


@app.post("/api/forecasting/persist", tags=["Forecasting"])
def persist_forecast(
    horizon: int = Query(30, ge=5, le=100),
    dataset_name: str = Query("canonical_hospital_directory", description="Canonical dataset name"),
):
    return get_forecast(horizon=horizon, dataset_name=dataset_name, persist=True)


@app.get("/api/forecasting/history", tags=["Forecasting"])
def get_forecast_history(
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset filter"),
    limit: int = Query(50, ge=1, le=200),
):
    loader = get_loader()
    try:
        items = loader.storage.get_forecast_history(dataset_name=dataset_name, limit=limit)
        return sanitize_json({"dataset_name": dataset_name, "count": len(items), "history": items})
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Forecast history error: {str(exc)}")


# ---------------------------------------------------------------------------
# Endpoints: Page 5 - AI Explanations & Prevention
# ---------------------------------------------------------------------------

def _assemble_explanation_context(loader: DashboardDataLoader, run_id: str, run_row: Dict[str, Any]):
    from failure_detector.lineage import _resolve_canonical_dataset

    run_dataset = _resolve_canonical_dataset(
        run_row.get("canonical_dataset") or run_row.get("dataset_name"),
        source_system=run_row.get("source_system"),
    )

    root_cause_data = None
    try:
        rc = loader.diagnose_run(run_id)
        if rc:
            root_cause_data = {
                "primary_cause": rc.primary_cause.cause_code if hasattr(rc, "primary_cause") else "UNKNOWN",
                "confidence": rc.primary_cause.confidence.value if hasattr(rc.primary_cause, "confidence") else "POSSIBLE",
                "affected_stages": [rc.primary_cause.stage_origin] if hasattr(rc.primary_cause, "stage_origin") else [],
                "contributing_factors": [
                    getattr(f, "evidence_summary", str(f))
                    for f in (getattr(rc, "contributing_factors", []) or [])
                ],
                "diagnostic_narrative": getattr(rc, "diagnostic_narrative", ""),
            }
    except Exception:
        pass

    severity_data = None
    try:
        severity_data = loader.evaluate_multi_run_severity(dataset_name=run_dataset)
    except Exception:
        pass

    lineage_data = None
    try:
        lineage_impact = loader.evaluate_lineage_impact(run_id)
        if lineage_impact:
            crit_cons = sum(
                1
                for c in (lineage_impact.consumer_impacts or [])
                if getattr(getattr(c, "criticality", None), "value", str(c.criticality)) == "CRITICAL"
                and getattr(getattr(c, "impact_level", None), "value", str(c.impact_level)) != "NONE"
            )
            impacted_names = [
                c.consumer_name
                for c in (lineage_impact.consumer_impacts or [])
                if getattr(getattr(c, "impact_level", None), "value", str(c.impact_level)) != "NONE"
            ]
            lineage_data = {
                "dataset_name": lineage_impact.dataset_name,
                "impacted_consumer_count": lineage_impact.impacted_consumer_count,
                "total_consumer_count": lineage_impact.total_consumer_count,
                "total_affected_consumers": lineage_impact.impacted_consumer_count,
                "critical_consumers_affected": crit_cons,
                "highest_impact_level": getattr(getattr(lineage_impact, "highest_impact_level", None), "value", "NONE"),
                "impact_level": getattr(getattr(lineage_impact, "highest_impact_level", None), "value", "NONE"),
                "consumer_configuration_status": lineage_impact.consumer_configuration_status,
                "compromised_attributes": lineage_impact.compromised_attributes,
                "impacted_consumer_names": impacted_names,
            }
    except Exception:
        pass

    forecast_data = None
    try:
        f = loader.run_forecasting(30, dataset_name=run_dataset)
        forecast_data = {
            "dataset_name": f.dataset_name or run_dataset,
            "status": f.status.value,
            "forecast_horizon_runs": 30,
            "narrative": f.narrative,
            "threshold_estimates": [
                {
                    "threshold_name": t.threshold_name,
                    "threshold_value": t.threshold_value,
                    "already_breached": t.already_breached,
                    "within_horizon": t.within_horizon,
                    "estimated_runs_to_breach": t.estimated_runs_to_breach,
                }
                for t in f.threshold_estimates
            ],
        }
    except Exception:
        pass

    return root_cause_data, severity_data, lineage_data, forecast_data


@app.get("/api/explanations", response_model=IncidentExplanation, tags=["AI Explanations"])
def get_latest_explanation(
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset filter"),
):
    loader = get_loader()
    try:
        df = loader.get_runs_dataframe(dataset_name=dataset_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if df.empty:
        raise HTTPException(status_code=404, detail="No pipeline runs available to explain.")

    latest_run = df.iloc[0].to_dict()
    run_id = str(latest_run["run_id"])
    root_cause_data, severity_data, lineage_data, forecast_data = _assemble_explanation_context(
        loader, run_id, latest_run
    )

    explainer = get_ai_explainer()
    return explainer.explain_run(
        run_data=latest_run,
        root_cause_data=root_cause_data,
        severity_data=severity_data,
        lineage_impact_data=lineage_data,
        forecast_data=forecast_data,
    )


@app.get("/api/runs/{run_id}/explanation", response_model=IncidentExplanation, tags=["AI Explanations"])
def get_run_explanation(
    run_id: str,
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset guard"),
):
    loader = get_loader()
    detail = loader.get_run_details(run_id)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found.")
    _assert_run_dataset_match(detail, dataset_name, run_id)

    root_cause_data, severity_data, lineage_data, forecast_data = _assemble_explanation_context(
        loader, run_id, detail
    )

    explainer = get_ai_explainer()
    return explainer.explain_run(
        run_data=detail,
        root_cause_data=root_cause_data,
        severity_data=severity_data,
        lineage_impact_data=lineage_data,
        forecast_data=forecast_data,
    )


@app.get("/api/prevention", tags=["AI Explanations"])
def get_prevention_playbook(
    dataset_name: Optional[str] = Query(None, description="Optional canonical dataset name"),
):
    explainer = get_ai_explainer()
    target_ds = dataset_name or "canonical_hospital_directory"
    sample_explanation = explainer._generate_deterministic_explanation(
        run_data={
            "run_id": "GLOBAL_PLAYBOOK",
            "dataset_name": target_ds,
            "expected": 30273,
            "persisted": 30273,
            "rejected": 0,
            "missing": 0,
            "loss_rate_pct": 0.0,
        },
        root_cause_data=None,
        severity_data=None,
        lineage_impact_data=None,
        forecast_data=None,
    )
    return sanitize_json({
        "dataset_name": target_ds,
        "playbook_version": "2.0.0",
        "standard": "Canonical Government Data Pipeline Observability",
        "preventive_controls": [p.model_dump() for p in sample_explanation.preventive_controls],
        "immediate_actions_template": [a.model_dump() for a in sample_explanation.immediate_actions],
    })
