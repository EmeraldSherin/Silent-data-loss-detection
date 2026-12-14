"""

Data_pipeline_failure/failure_detector/forecasting.py
Phase 6: Time-to-Threshold Impact Forecasting for Silent Data Pipeline Failures.

Reads actual historical run metrics from the destination database (strictly
isolated by canonical dataset) and uses them to forecast when a pipeline's loss
rate will breach configurable severity thresholds.

Models:
  - Baseline : Linear regression fit on (run_index, loss_rate_pct).
  - Primary  : Holt's Linear Exponential Smoothing (double smoothing for trend),
               which adapts to trend direction and magnitude better than a simple
               line when the degradation is non-linear.

Evaluation & Refit Workflow:
  - Chronological 80/20 train/test split (no lookahead bias).
  - Metrics: MAE and RMSE computed on the held-out test window.
  - Model selection: lower test RMSE determines the winning model.
  - Final refit: the winning model is refitted on the complete available
    historical series before projecting future run steps.

Configurable Threshold Policy & Severity Alignment:
  - `severity.py` defines 3 single-run severity bands:
      NORMAL   : loss == 0.0% AND DQI >= 98.0
      MEDIUM   : loss <= 5.0% AND DQI >= 85.0 (when not NORMAL)
      CRITICAL : conditions outside NORMAL and MEDIUM (i.e. loss > 5.0% or DQI < 85.0)
  - `DEFAULT_THRESHOLDS` provides 4 configurable operational forecasting milestones:
      LOW=1.0%, MEDIUM=3.0%, HIGH=5.0%, CRITICAL=10.0%
    Notice HIGH (5.0%) marks the initial `CRITICAL` severity boundary (matching
    `severity.py`'s MEDIUM -> CRITICAL ceiling at 5.0% loss), while CRITICAL
    (10.0%) is a higher escalation threshold (configurable emergency SLA cap,
    not an official government standard). Callers may also pass
    `SEVERITY_ALIGNED_THRESHOLDS` or custom dictionaries.

DQI Integrity:
  - Uses actual multi-dimensional DQI from `quality_profiles` when stored for
    the run and dataset (`dqi_source = "QUALITY_PROFILE"`).
  - When unavailable, falls back to `(validated / expected) * 100` explicitly
    labeled `DQI_PROXY` with an attached limitation note.

Honest Limitations:
  - If the time series contains fewer than MIN_SERIES_LENGTH usable points the
    module reports INSUFFICIENT_DATA and will NOT extrapolate.
  - If the current loss rate is 0.0 for all runs it reports STABLE_HEALTHY with
    no breach predicted.
  - Primary projections are run-count horizons (N more runs from now); any
    calendar-time estimate is reported only as a timestamp-interval approximation
    when real inter-run timestamps are present.
"""

from __future__ import annotations

import json
import math
import sqlite3
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from pydantic import BaseModel, Field

from destination.storage import get_database_path
from failure_detector.severity import (
    DEFAULT_SEVERITY_CONFIG,
    SeverityEvaluator,
    SeverityLevel,
)
from interoperability.mapping import normalize_dataset_name

# Minimum usable points before we'll forecast
MIN_SERIES_LENGTH = 6
# How many future steps to project forward
MAX_FORECAST_HORIZON = 30

# Default thresholds (configurable experimental/operational milestones): loss_rate_pct
DEFAULT_THRESHOLDS: Dict[str, float] = {
    "LOW":      1.0,
    "MEDIUM":   3.0,
    "HIGH":     5.0,
    "CRITICAL": 10.0,
}

# Severity-aligned threshold preset referencing failure_detector/severity.py
SEVERITY_ALIGNED_THRESHOLDS: Dict[str, float] = {
    "LOW":      1.0,   # Early degradation inside severity.MEDIUM band
    "MEDIUM":   3.0,   # Mid degradation inside severity.MEDIUM band
    "HIGH":     float(DEFAULT_SEVERITY_CONFIG[SeverityLevel.MEDIUM]["max_loss_pct"]),  # 5.0% initial CRITICAL boundary
    "CRITICAL": 10.0,  # Higher escalation threshold (2x initial CRITICAL boundary)
}

DEFAULT_THRESHOLD_SEVERITY_MAP: Dict[str, str] = {
    "LOW": SeverityLevel.MEDIUM.value,
    "MEDIUM": SeverityLevel.MEDIUM.value,
    "HIGH": SeverityLevel.CRITICAL.value,
    "CRITICAL": SeverityLevel.CRITICAL.value,
}


def _resolve_canonical_dataset(
    dataset_name: Optional[str],
    source_system: Optional[str] = None,
) -> Optional[str]:
    """Normalize canonical dataset names; map legacy hospital rows cleanly."""
    if dataset_name is not None and str(dataset_name).strip():
        raw = str(dataset_name).strip()
        try:
            return normalize_dataset_name(raw)
        except ValueError:
            # Reject obsolete canonical_hospital explicitly
            if raw.lower() == "canonical_hospital":
                raise
            return raw.lower()
    if source_system and str(source_system).strip().upper() == "HOSPITAL_DIRECTORY":
        return "canonical_hospital_directory"
    return None


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

class ForecastStatus(str, Enum):
    FORECASTED                     = "FORECASTED"
    STABLE_HEALTHY                 = "STABLE_HEALTHY"
    INSUFFICIENT_DATA              = "INSUFFICIENT_DATA"
    INSUFFICIENT_HISTORY           = "INSUFFICIENT_HISTORY"
    ALREADY_BREACHED               = "ALREADY_BREACHED"
    POSSIBLE_BREACH_WITHIN_HORIZON = "POSSIBLE_BREACH_WITHIN_HORIZON"
    NOT_EXPECTED_WITHIN_HORIZON    = "NOT_EXPECTED_WITHIN_HORIZON"
    UNCERTAIN                      = "UNCERTAIN"


class ModelType(str, Enum):
    LINEAR_BASELINE       = "LINEAR_BASELINE"
    HOLT_EXPONENTIAL      = "HOLT_EXPONENTIAL"
    WEIGHTED_MOVING_AVG   = "WEIGHTED_MOVING_AVG"   # fallback if statsmodels absent


class EvalMetrics(BaseModel):
    model_name: ModelType
    mae: float
    rmse: float
    mape: Optional[float] = None   # mean absolute percentage error (if applicable)
    train_size: int
    test_size: int


class ThresholdBreachEstimate(BaseModel):
    threshold_name: str
    threshold_value: float
    reliability_threshold_pct: Optional[float] = None
    already_breached: bool
    estimated_runs_to_breach: Optional[int] = None   # None = never within horizon
    estimated_days_to_breach: Optional[float] = None   # None unless valid timestamps exist
    optimistic_runs_to_breach: Optional[int] = None  # Lower uncertainty bound crossing
    optimistic_days_to_breach: Optional[float] = None
    pessimistic_runs_to_breach: Optional[int] = None # Upper uncertainty bound crossing
    pessimistic_days_to_breach: Optional[float] = None
    within_horizon: bool = False
    current_loss_rate: float
    current_reliability_pct: Optional[float] = None
    mapped_severity_tier: Optional[str] = None


class ForecastThresholdPolicy(BaseModel):
    """Configurable threshold policy aligned transparently with severity.py."""
    policy_name: str = "CONFIGURABLE_4TIER_SEVERITY_ALIGNED"
    thresholds: Dict[str, float] = Field(default_factory=lambda: dict(DEFAULT_THRESHOLDS))
    severity_ceiling_loss_pct: Dict[str, float] = Field(
        default_factory=lambda: {
            "NORMAL": float(DEFAULT_SEVERITY_CONFIG[SeverityLevel.NORMAL]["max_loss_pct"]),
            "MEDIUM": float(DEFAULT_SEVERITY_CONFIG[SeverityLevel.MEDIUM]["max_loss_pct"]),
        }
    )
    severity_min_dqi: Dict[str, float] = Field(
        default_factory=lambda: {
            "NORMAL": float(DEFAULT_SEVERITY_CONFIG[SeverityLevel.NORMAL]["min_dqi"]),
            "MEDIUM": float(DEFAULT_SEVERITY_CONFIG[SeverityLevel.MEDIUM]["min_dqi"]),
        }
    )
    relationship_to_severity: Dict[str, str] = Field(
        default_factory=lambda: {
            "LOW": "Early warning milestone inside severity.MEDIUM band (<= 5.0% loss)",
            "MEDIUM": "Elevated warning milestone inside severity.MEDIUM band (<= 5.0% loss)",
            "HIGH": "Initial CRITICAL severity boundary (5.0% loss = severity.MEDIUM ceiling; above this is severity.CRITICAL)",
            "CRITICAL": "Higher escalation threshold (10.0% loss emergency SLA cap; 2x the 5.0% initial CRITICAL boundary; not an official government standard)",
        }
    )
    is_official_government_standard: bool = False


class ThresholdForecast(BaseModel):
    """
    Complete Phase 6 output: forecasting result for a given pipeline.
    """
    generated_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    dataset_name: Optional[str] = None
    status: ForecastStatus
    series_length: int
    run_ids_used: List[str] = Field(default_factory=list)
    run_timestamps_used: List[str] = Field(default_factory=list)
    loss_rate_history: List[float] = Field(default_factory=list)
    dqi_history: List[float] = Field(default_factory=list)
    original_source_dqi_history: List[Optional[float]] = Field(default_factory=list)
    latest_original_source_dqi: Optional[float] = None
    latest_pipeline_dqi: Optional[float] = None
    latest_dqi_degradation: Optional[float] = None
    source_quality_status: Optional[str] = None
    pre_existing_source_quality_note: Optional[str] = None
    dqi_source: str = "DQI_PROXY"
    dqi_sources_per_run: List[str] = Field(default_factory=list)
    current_severity: Optional[str] = None
    severity_critical_breached: bool = False

    # Model evaluation
    baseline_eval: Optional[EvalMetrics] = None
    primary_eval: Optional[EvalMetrics] = None
    winning_model: Optional[ModelType] = None
    refitted_on_full_series: bool = False

    # Forecasted series (winning model's projections, next MAX_FORECAST_HORIZON steps)
    forecasted_loss_rates: List[float] = Field(default_factory=list)
    forecast_lower_bounds: List[float] = Field(default_factory=list)
    forecast_upper_bounds: List[float] = Field(default_factory=list)
    uncertainty_rmse: Optional[float] = None
    horizon_breach_status: str = "UNKNOWN"
    uncertainty_note: Optional[str] = None

    # Per-threshold breach estimates
    threshold_estimates: List[ThresholdBreachEstimate] = Field(default_factory=list)
    threshold_policy: Optional[ForecastThresholdPolicy] = None
    estimated_calendar_days_per_run: Optional[float] = None
    calendar_estimate_status: str = "NOT_AVAILABLE"
    calendar_estimate_note: Optional[str] = None
    calendar_method: Optional[str] = None
    calendar_confidence: Optional[str] = None
    calendar_provenance: Optional[str] = None
    scheduling_reliability: Optional[str] = None
    current_reliability_pct: Optional[float] = None
    critical_reliability_threshold_pct: Optional[float] = None

    # Human-readable narrative
    narrative: str = ""
    limitation_notes: List[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Helpers: pure-Python models (no external deps required)
# ---------------------------------------------------------------------------

def _linear_fit(x: List[float], y: List[float]) -> Tuple[float, float]:
    """Ordinary least-squares slope and intercept."""
    n = len(x)
    if n < 2:
        return 0.0, y[0] if y else 0.0
    sx  = sum(x)
    sy  = sum(y)
    sxy = sum(xi * yi for xi, yi in zip(x, y))
    sxx = sum(xi * xi for xi in x)
    denom = n * sxx - sx * sx
    if abs(denom) < 1e-12:
        return 0.0, sy / n
    slope     = (n * sxy - sx * sy) / denom
    intercept = (sy - slope * sx) / n
    return slope, intercept


def _linear_predict(slope: float, intercept: float, x: List[float]) -> List[float]:
    return [max(0.0, slope * xi + intercept) for xi in x]


def _wma_forecast(series: List[float], horizon: int) -> List[float]:
    """
    Weighted moving average with linear trend extension.
    Weights: most recent point = N, oldest = 1, normalised.
    """
    n = len(series)
    weights = list(range(1, n + 1))
    total_w = sum(weights)
    smoothed = sum(w * v for w, v in zip(weights, series)) / total_w

    # Trend = slope of last 3 points (or fewer)
    tail = series[-3:] if len(series) >= 3 else series
    tx = list(range(len(tail)))
    slope, _ = _linear_fit(tx, tail)

    result = []
    for i in range(horizon):
        val = max(0.0, smoothed + slope * (i + 1))
        result.append(round(val, 4))
    return result


def _mae(actual: List[float], predicted: List[float]) -> float:
    if not actual:
        return float("inf")
    return sum(abs(a - p) for a, p in zip(actual, predicted)) / len(actual)


def _rmse(actual: List[float], predicted: List[float]) -> float:
    if not actual:
        return float("inf")
    return math.sqrt(sum((a - p) ** 2 for a, p in zip(actual, predicted)) / len(actual))


# ---------------------------------------------------------------------------
# Holt's Linear Exponential Smoothing (pure Python, no statsmodels required
# once we have it installed; this fallback is always available)
# ---------------------------------------------------------------------------

def _holt_fit(series: List[float], alpha: float = 0.4, beta: float = 0.2) -> Tuple[float, float]:
    """
    Return (level, trend) after fitting Holt's double exponential smoothing.
    alpha: smoothing factor for level
    beta:  smoothing factor for trend
    """
    if len(series) < 2:
        return series[0], 0.0
    level  = series[0]
    trend  = series[1] - series[0]
    for val in series[1:]:
        prev_level = level
        level  = alpha * val + (1 - alpha) * (level + trend)
        trend  = beta * (level - prev_level) + (1 - beta) * trend
    return level, trend


def _holt_predict(level: float, trend: float, horizon: int) -> List[float]:
    return [max(0.0, round(level + (h + 1) * trend, 4)) for h in range(horizon)]


def _holt_one_step_ahead(series: List[float], alpha: float = 0.4, beta: float = 0.2) -> List[float]:
    """Return one-step-ahead predictions (same length as input minus 1)."""
    preds: List[float] = []
    if len(series) < 2:
        return []
    level = series[0]
    trend = series[1] - series[0]
    for val in series[1:]:
        preds.append(max(0.0, level + trend))
        prev_level = level
        level  = alpha * val + (1 - alpha) * (level + trend)
        trend  = beta * (level - prev_level) + (1 - beta) * trend
    return preds


# ---------------------------------------------------------------------------
# Statsmodels wrapper (optional – gives better parameter optimisation)
# ---------------------------------------------------------------------------

def _holt_statsmodels(
    train: List[float], horizon: int, test_len: int
) -> Tuple[List[float], List[float]]:
    """
    Try to use statsmodels Holt. Returns (test_predictions, future_projections).
    Raises ImportError if unavailable so caller can fall back.
    """
    from statsmodels.tsa.holtwinters import Holt  # type: ignore
    import numpy as np  # type: ignore

    arr = np.array(train, dtype=float)
    fit = Holt(arr, exponential=False, damped_trend=False).fit(optimized=True)
    test_preds  = [max(0.0, float(v)) for v in fit.forecast(test_len)]
    future_proj = [max(0.0, float(v)) for v in fit.forecast(test_len + horizon)[test_len:]]
    return test_preds, future_proj


def _holt_statsmodels_refit(
    full_series: List[float], horizon: int
) -> List[float]:
    """Refit statsmodels Holt on the complete historical series for future projection."""
    from statsmodels.tsa.holtwinters import Holt  # type: ignore
    import numpy as np  # type: ignore

    arr = np.array(full_series, dtype=float)
    fit = Holt(arr, exponential=False, damped_trend=False).fit(optimized=True)
    return [max(0.0, float(v)) for v in fit.forecast(horizon)]


def _assess_calendar_intervals(
    timestamps: List[str],
    is_experiment: bool = False,
) -> Tuple[Optional[float], str, str, str, str, str, str]:
    """
    Robustly estimate inter-run execution cadence in days from historical timestamps.

    Separates statistical cadence consistency (`calendar_confidence`) from
    operational scheduling applicability (`scheduling_reliability`).
    Returns:
        (days_per_run, status, note, method, cadence_confidence, provenance, scheduling_reliability)
    """
    provenance = "EXPERIMENT_BASED_ESTIMATE" if is_experiment else "PRODUCTION_BASED_ESTIMATE"
    sched_rel = "EXPERIMENT_CADENCE_ONLY" if is_experiment else "OPERATIONAL_SCHEDULE_ESTIMATE"
    parsed: List[datetime] = []
    for ts in timestamps:
        if not ts:
            continue
        try:
            parsed.append(datetime.fromisoformat(str(ts).replace("Z", "+00:00")))
        except ValueError:
            continue

    if len(parsed) < 2:
        return (
            None,
            "NOT_AVAILABLE",
            "Calendar-day estimates unavailable: fewer than 2 valid run timestamps.",
            "NONE",
            "UNAVAILABLE",
            provenance,
            "NOT_AVAILABLE",
        )

    deltas = [
        (b - a).total_seconds() / 86400.0
        for a, b in zip(parsed[:-1], parsed[1:])
        if (b - a).total_seconds() > 0
    ]
    if not deltas:
        return (
            None,
            "NOT_AVAILABLE",
            "Calendar-day estimates unavailable: no strictly increasing run timestamps.",
            "NONE",
            "UNAVAILABLE",
            provenance,
            "NOT_AVAILABLE",
        )

    import statistics

    exp_suffix = (
        " Experiment execution cadence only; does not represent operational pipeline scheduling."
        if is_experiment
        else " Operational cadence estimated from production run timestamps."
    )

    if len(deltas) == 1:
        est = max(1e-6, round(deltas[0], 6))
        return (
            est,
            "AVAILABLE",
            f"Single observed inter-run interval ({est:.6f} days/run; {provenance}).{exp_suffix}",
            "SINGLE_INTERVAL_FALLBACK",
            "LOW_CADENCE_LIMITED_HISTORY",
            provenance,
            sched_rel,
        )

    med = statistics.median(deltas)
    mean_d = sum(deltas) / len(deltas)
    variance = sum((d - mean_d) ** 2 for d in deltas) / len(deltas)
    cv = (math.sqrt(variance) / mean_d) if mean_d > 0 else 0.0

    if len(deltas) < 6:
        est = max(1e-6, round(med, 6))
        conf = "MEDIUM_CADENCE_IRREGULAR" if cv > 1.0 else "MEDIUM_CADENCE_LIMITED_HISTORY"
        return (
            est,
            "AVAILABLE",
            f"Median inter-run interval ({est:.6f} days/run across {len(deltas)} intervals; {provenance}).{exp_suffix}",
            "MEDIAN_INTERVAL",
            conf,
            provenance,
            sched_rel,
        )

    sorted_d = sorted(deltas)
    q1 = sorted_d[len(sorted_d) // 4]
    q3 = sorted_d[(3 * len(sorted_d)) // 4]
    iqr = q3 - q1
    upper_fence = q3 + 1.5 * iqr if iqr > 0 else med * 3.0
    has_outliers = any(d > upper_fence for d in deltas) or cv > 1.0

    if has_outliers:
        est = max(1e-6, round(med, 6))
        return (
            est,
            "AVAILABLE",
            f"Outlier-resistant median inter-run interval ({est:.6f} days/run, CV={cv:.2f}; {provenance}).{exp_suffix}",
            "OUTLIER_RESISTANT_MEDIAN",
            "MEDIUM_CADENCE_OUTLIERS" if cv > 1.0 else "HIGH_CADENCE_CONSISTENCY",
            provenance,
            sched_rel,
        )

    alpha = 0.3
    smoothed = deltas[0]
    for d in deltas[1:]:
        smoothed = alpha * d + (1.0 - alpha) * smoothed
    est = max(1e-6, round(smoothed, 6))
    return (
        est,
        "AVAILABLE",
        f"Exponentially smoothed inter-run cadence ({est:.6f} days/run across {len(deltas)} intervals; {provenance}).{exp_suffix}",
        "EXPONENTIAL_CADENCE_SMOOTHING",
        "HIGH_CADENCE_CONSISTENCY",
        provenance,
        sched_rel,
    )


def _estimate_avg_days_per_run(timestamps: List[str]) -> Optional[float]:
    avg_days, _, _, _, _, _, _ = _assess_calendar_intervals(timestamps)
    return avg_days


# ---------------------------------------------------------------------------
# Runs-data reader
# ---------------------------------------------------------------------------

class RunMetricsLoader:
    """
    Reads completed pipeline runs from the destination SQLite database and
    converts them into a chronological time series of (run_id, loss_rate_pct, dqi).

    A "usable" run must:
      - Have status COMPLETED or COMPLETED_WITH_DISCREPANCIES
      - Have expected_records_count > 0
      - Have been produced by TransferCoordinator (run_id starts with 'RUN_')
        OR be an explicitly marked forecasting-experiment run (prefix 'FCAST_').
      - Match the requested canonical dataset when `dataset_name` is supplied.
    """

    def __init__(
        self,
        db_path: Optional[str] = None,
        dataset_name: Optional[str] = None,
    ):
        if db_path is None:
            self.db_path = str(get_database_path())
        else:
            self.db_path = str(db_path)
        self.dataset_name = (
            _resolve_canonical_dataset(dataset_name)
            if dataset_name is not None
            else None
        )

    def load(self, dataset_name: Optional[str] = None) -> List[Dict[str, Any]]:
        target_dataset = (
            _resolve_canonical_dataset(dataset_name)
            if dataset_name is not None
            else self.dataset_name
        )

        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(pipeline_runs)").fetchall()
            }
            dataset_col_expr = "dataset_name" if "dataset_name" in cols else "NULL AS dataset_name"
            meta_col_expr = "metadata_json" if "metadata_json" in cols else "NULL AS metadata_json"
            rows = conn.execute(f"""
                SELECT
                    run_id,
                    source_system,
                    {dataset_col_expr},
                    start_time,
                    status,
                    expected_records_count,
                    extracted_count,
                    validated_count,
                    rejected_count,
                    persisted_count,
                    {meta_col_expr}
                FROM pipeline_runs
                WHERE status IN ('COMPLETED', 'COMPLETED_WITH_DISCREPANCIES')
                  AND expected_records_count > 0
                  AND (run_id LIKE 'RUN_%' OR run_id LIKE 'FCAST_%')
                ORDER BY start_time ASC
            """).fetchall()

            qp_by_run_dataset: Dict[Tuple[str, Optional[str]], Dict[str, Any]] = {}
            qp_by_run: Dict[str, Dict[str, Any]] = {}
            has_qp = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='quality_profiles'"
            ).fetchone()
            if has_qp:
                qp_cols = {
                    row["name"]
                    for row in conn.execute("PRAGMA table_info(quality_profiles)").fetchall()
                }
                summary_expr = "summary_json" if "summary_json" in qp_cols else "NULL AS summary_json"
                qp_rows = conn.execute(
                    f"SELECT run_id, dataset_name, data_quality_index, {summary_expr} FROM quality_profiles"
                ).fetchall()
                for qp in qp_rows:
                    canon_qp_ds = _resolve_canonical_dataset(qp["dataset_name"])
                    try:
                        summary_obj = json.loads(qp["summary_json"] or "{}") if qp["summary_json"] else {}
                    except (TypeError, ValueError):
                        summary_obj = {}
                    entry = {
                        "dqi": float(qp["data_quality_index"]),
                        "original_source_dqi": summary_obj.get("original_source_dqi"),
                        "dqi_degradation": summary_obj.get("dqi_degradation"),
                    }
                    qp_by_run_dataset[(qp["run_id"], canon_qp_ds)] = entry
                    qp_by_run.setdefault(qp["run_id"], entry)
        finally:
            conn.close()

        series: List[Dict[str, Any]] = []
        for r in rows:
            row_dataset = _resolve_canonical_dataset(
                r["dataset_name"],
                source_system=r["source_system"],
            )
            if target_dataset is not None and row_dataset != target_dataset:
                continue

            expected = int(r["expected_records_count"])
            persisted = int(r["persisted_count"])
            rejected  = int(r["rejected_count"])

            missing = max(0, expected - persisted)
            loss_rate = round((missing / expected) * 100.0, 4) if expected > 0 else 0.0

            try:
                run_meta = json.loads(r["metadata_json"] or "{}") if r["metadata_json"] else {}
            except (TypeError, ValueError):
                run_meta = {}

            validated = int(r["validated_count"])
            qp_entry = qp_by_run_dataset.get((r["run_id"], row_dataset))
            if qp_entry is None and target_dataset is None:
                qp_entry = qp_by_run.get(r["run_id"])

            if qp_entry is not None:
                dqi = round(float(qp_entry["dqi"]), 2)
                dqi_src = "QUALITY_PROFILE"
                src_dqi_raw = qp_entry.get("original_source_dqi")
                if src_dqi_raw is None:
                    src_dqi_raw = run_meta.get("original_source_dqi")
            else:
                # Proxy when no persisted quality_profile exists for this run
                dqi = round((validated / expected) * 100.0, 2) if expected > 0 else 100.0
                dqi_src = "DQI_PROXY"
                src_dqi_raw = run_meta.get("original_source_dqi")

            original_source_dqi = (
                round(float(src_dqi_raw), 2) if src_dqi_raw is not None else None
            )
            dqi_degradation = (
                round(max(0.0, original_source_dqi - dqi), 2)
                if original_source_dqi is not None
                else None
            )
            introduced_defects = run_meta.get("pipeline_introduced_defects_count")

            series.append({
                "run_id":        r["run_id"],
                "dataset_name":  row_dataset,
                "source_system": r["source_system"],
                "start_time":    r["start_time"],
                "status":        r["status"],
                "expected":      expected,
                "persisted":     persisted,
                "rejected":      rejected,
                "loss_rate_pct": loss_rate,
                "dqi":           dqi,
                "original_source_dqi": original_source_dqi,
                "dqi_degradation": dqi_degradation,
                "pipeline_introduced_defects_count": introduced_defects,
                "dqi_source":    dqi_src,
            })
        return series


# ---------------------------------------------------------------------------
# Core forecaster
# ---------------------------------------------------------------------------

class TimeToThresholdForecaster:
    """
    Main Phase 6 component.

    Usage:
        forecaster = TimeToThresholdForecaster(dataset_name="canonical_hospital_directory")
        result = forecaster.forecast()
        print(result.narrative)
    """

    def __init__(
        self,
        db_path: Optional[str] = None,
        thresholds: Optional[Dict[str, float]] = None,
        horizon: int = MAX_FORECAST_HORIZON,
        holt_alpha: float = 0.4,
        holt_beta:  float = 0.2,
        dataset_name: Optional[str] = "canonical_hospital_directory",
    ):
        self.dataset_name = (
            _resolve_canonical_dataset(dataset_name)
            if dataset_name is not None
            else None
        )
        self.loader     = RunMetricsLoader(db_path=db_path, dataset_name=self.dataset_name)
        self.thresholds = dict(thresholds or DEFAULT_THRESHOLDS)
        self.horizon    = horizon
        self.holt_alpha = holt_alpha
        self.holt_beta  = holt_beta
        self.severity_evaluator = SeverityEvaluator()
        self.threshold_policy = ForecastThresholdPolicy(thresholds=self.thresholds)

    # -----------------------------------------------------------------------
    # Public API
    # -----------------------------------------------------------------------

    def forecast(self, dataset_name: Optional[str] = None) -> ThresholdForecast:
        """Load historical data for one isolated dataset and produce a ThresholdForecast."""
        target_dataset = (
            _resolve_canonical_dataset(dataset_name)
            if dataset_name is not None
            else self.dataset_name
        )
        series = self.loader.load(dataset_name=target_dataset)
        return self._run_forecast(series, dataset_name=target_dataset)

    def forecast_from_series(
        self,
        run_ids:      List[str],
        loss_rates:   List[float],
        dqi_values:   List[float],
        dataset_name: Optional[str] = None,
        dqi_source:   str = "EXTERNAL_SERIES",
        timestamps:   Optional[List[str]] = None,
        original_source_dqi: Optional[List[Optional[float]]] = None,
        pipeline_introduced_defects_counts: Optional[List[Optional[int]]] = None,
    ) -> ThresholdForecast:
        """
        Forecast from an externally supplied series (used by experiments and tests).
        The lists must be ordered chronologically and of equal length.
        """
        if not (len(run_ids) == len(loss_rates) == len(dqi_values)):
            raise ValueError("run_ids, loss_rates, and dqi_values must have the same length.")
        if timestamps is not None and len(timestamps) != len(run_ids):
            raise ValueError("timestamps must match run_ids length when supplied.")
        if original_source_dqi is not None and len(original_source_dqi) != len(run_ids):
            raise ValueError("original_source_dqi must match run_ids length when supplied.")
        if (
            pipeline_introduced_defects_counts is not None
            and len(pipeline_introduced_defects_counts) != len(run_ids)
        ):
            raise ValueError("pipeline_introduced_defects_counts must match run_ids length when supplied.")
        resolved_ds = _resolve_canonical_dataset(dataset_name) if dataset_name else self.dataset_name
        raw = []
        for idx, (rid, lr, dqi) in enumerate(zip(run_ids, loss_rates, dqi_values)):
            src_dqi_val = (
                round(float(original_source_dqi[idx]), 2)
                if original_source_dqi is not None and original_source_dqi[idx] is not None
                else None
            )
            deg_val = (
                round(max(0.0, src_dqi_val - float(dqi)), 2)
                if src_dqi_val is not None
                else None
            )
            defects_val = (
                pipeline_introduced_defects_counts[idx]
                if pipeline_introduced_defects_counts is not None
                else None
            )
            raw.append(
                {
                    "run_id": rid,
                    "dataset_name": resolved_ds,
                    "start_time": timestamps[idx] if timestamps else "",
                    "loss_rate_pct": lr,
                    "dqi": dqi,
                    "original_source_dqi": src_dqi_val,
                    "dqi_degradation": deg_val,
                    "pipeline_introduced_defects_count": defects_val,
                    "dqi_source": dqi_source,
                }
            )
        return self._run_forecast(raw, dataset_name=resolved_ds)

    # -----------------------------------------------------------------------
    # Internal logic
    # -----------------------------------------------------------------------

    def _run_forecast(
        self,
        series: List[Dict[str, Any]],
        dataset_name: Optional[str] = None,
    ) -> ThresholdForecast:
        run_ids    = [s["run_id"]        for s in series]
        run_times  = [str(s.get("start_time") or "") for s in series if s.get("start_time")]
        loss_rates = [s["loss_rate_pct"] for s in series]
        dqi_values = [s["dqi"]           for s in series]
        src_dqi_values: List[Optional[float]] = [s.get("original_source_dqi") for s in series]
        dqi_srcs   = [str(s.get("dqi_source") or "DQI_PROXY") for s in series]
        n          = len(series)
        limitation_notes: List[str] = []

        latest_src_dqi = src_dqi_values[-1] if src_dqi_values else None
        latest_pipe_dqi = float(dqi_values[-1]) if dqi_values else None
        latest_dqi_deg = (
            round(max(0.0, float(latest_src_dqi) - latest_pipe_dqi), 2)
            if latest_src_dqi is not None and latest_pipe_dqi is not None
            else None
        )
        src_quality_status = SeverityEvaluator.classify_source_quality_status(latest_src_dqi)
        latest_defects_count = series[-1].get("pipeline_introduced_defects_count") if series else None
        pre_existing_note: Optional[str] = None
        if latest_src_dqi is not None and latest_src_dqi < 85.0 and latest_pipe_dqi is not None:
            pre_existing_note = (
                f"Pre-existing source data DQI is {latest_src_dqi:.2f}/100 (< 85.0 baseline warning) while current "
                f"pipeline execution DQI is {latest_pipe_dqi:.2f}/100 (pipeline-induced degradation: {latest_dqi_deg:.2f} pts); "
                "pipeline severity reflects pipeline-introduced loss/degradation rather than source-inherent defects."
            )
            limitation_notes.append(pre_existing_note)

        resolved_dataset = dataset_name or (
            series[0].get("dataset_name") if series else self.dataset_name
        )

        # Aggregate DQI source transparency
        unique_srcs = set(dqi_srcs)
        if not unique_srcs:
            overall_dqi_source = "DQI_PROXY"
        elif unique_srcs == {"QUALITY_PROFILE"}:
            overall_dqi_source = "QUALITY_PROFILE"
        elif unique_srcs == {"DQI_PROXY"}:
            overall_dqi_source = "DQI_PROXY"
            limitation_notes.append(
                "DQI_PROXY used (validated_count / expected_records_count) because persisted "
                "quality_profiles DQI was unavailable for these runs; not equivalent to full multi-dimensional DQI."
            )
        elif unique_srcs == {"EXTERNAL_SERIES"}:
            overall_dqi_source = "EXTERNAL_SERIES"
        else:
            overall_dqi_source = "MIXED"
            if "DQI_PROXY" in unique_srcs:
                limitation_notes.append(
                    "Mixed DQI sources: some runs used persisted quality_profiles while older runs used DQI_PROXY (validated / expected)."
                )

        db_name_lower = str(getattr(self.loader, "db_path", "") or "").lower()
        is_exp_series = (
            "experiment" in db_name_lower
            or "test" in db_name_lower
            or (bool(run_ids) and all(str(r).startswith("FCAST_") for r in run_ids))
        )
        avg_days_per_run, cal_status, cal_note, cal_method, cal_conf, cal_prov, sched_rel = _assess_calendar_intervals(
            run_times, is_experiment=is_exp_series
        )
        limitation_notes.append(cal_note)

        # ----- GUARD: insufficient history ----------------------------------
        if n < MIN_SERIES_LENGTH:
            limitation_notes.append(
                f"Only {n} usable run(s) found for dataset '{resolved_dataset or 'unspecified'}'. "
                f"Minimum required: {MIN_SERIES_LENGTH}. "
                "Run the pipeline or forecasting experiment suite for this dataset to generate more history."
            )
            return ThresholdForecast(
                dataset_name=resolved_dataset,
                status=ForecastStatus.INSUFFICIENT_DATA,
                horizon_breach_status=ForecastStatus.INSUFFICIENT_HISTORY.value,
                uncertainty_note="Insufficient historical runs to quantify prediction uncertainty.",
                series_length=n,
                run_ids_used=run_ids,
                run_timestamps_used=run_times,
                loss_rate_history=loss_rates,
                dqi_history=dqi_values,
                original_source_dqi_history=src_dqi_values,
                latest_original_source_dqi=latest_src_dqi,
                latest_pipeline_dqi=latest_pipe_dqi,
                latest_dqi_degradation=latest_dqi_deg,
                source_quality_status=src_quality_status,
                pre_existing_source_quality_note=pre_existing_note,
                dqi_source=overall_dqi_source,
                dqi_sources_per_run=dqi_srcs,
                threshold_policy=self.threshold_policy,
                estimated_calendar_days_per_run=avg_days_per_run,
                calendar_estimate_status=cal_status,
                calendar_estimate_note=cal_note,
                calendar_method=cal_method,
                calendar_confidence=cal_conf,
                calendar_provenance=cal_prov,
                scheduling_reliability=sched_rel,
                narrative=(
                    f"Forecasting skipped for {resolved_dataset or 'dataset'}: only {n} completed pipeline run(s) with "
                    f"expected_records > 0 are available. At least {MIN_SERIES_LENGTH} are needed."
                ),
                limitation_notes=limitation_notes,
            )

        current_loss = loss_rates[-1]
        current_dqi  = dqi_values[-1]
        current_sev  = self.severity_evaluator.classify_severity(
            current_loss,
            current_dqi,
            original_source_dqi=latest_src_dqi,
            pipeline_introduced_defects_count=latest_defects_count,
        )
        sev_medium_ceiling = float(DEFAULT_SEVERITY_CONFIG[SeverityLevel.MEDIUM]["max_loss_pct"])
        sev_crit_breached = (current_loss > sev_medium_ceiling) or (current_sev == SeverityLevel.CRITICAL)

        # ----- GUARD: already breached higher escalation threshold ----------
        critical_threshold = self.thresholds.get("CRITICAL", 10.0)
        if current_loss >= critical_threshold:
            limitation_notes.append(
                f"Current loss rate already exceeds the higher escalation threshold ({critical_threshold:.1f}% SLA cap, "
                f"above the {sev_medium_ceiling:.1f}% initial CRITICAL severity boundary). Remediation should be prioritised before further forecasting."
            )
            return ThresholdForecast(
                dataset_name=resolved_dataset,
                status=ForecastStatus.ALREADY_BREACHED,
                horizon_breach_status=ForecastStatus.ALREADY_BREACHED.value,
                uncertainty_note="Threshold already breached; immediate remediation advised instead of extrapolation.",
                series_length=n,
                run_ids_used=run_ids,
                run_timestamps_used=run_times,
                loss_rate_history=loss_rates,
                dqi_history=dqi_values,
                original_source_dqi_history=src_dqi_values,
                latest_original_source_dqi=latest_src_dqi,
                latest_pipeline_dqi=latest_pipe_dqi,
                latest_dqi_degradation=latest_dqi_deg,
                source_quality_status=src_quality_status,
                pre_existing_source_quality_note=pre_existing_note,
                dqi_source=overall_dqi_source,
                dqi_sources_per_run=dqi_srcs,
                current_severity=current_sev.value,
                severity_critical_breached=sev_crit_breached,
                threshold_policy=self.threshold_policy,
                estimated_calendar_days_per_run=avg_days_per_run,
                calendar_estimate_status=cal_status,
                calendar_estimate_note=cal_note,
                calendar_method=cal_method,
                calendar_confidence=cal_conf,
                calendar_provenance=cal_prov,
                scheduling_reliability=sched_rel,
                current_reliability_pct=round(max(0.0, 100.0 - current_loss), 2),
                critical_reliability_threshold_pct=round(100.0 - critical_threshold, 2),
                narrative=(
                    f"[{resolved_dataset or 'dataset'}] Current loss rate {current_loss:.2f}% already breaches "
                    f"the higher escalation CRITICAL threshold ({critical_threshold:.1f}%, above the "
                    f"{sev_medium_ceiling:.1f}% initial CRITICAL severity boundary). Immediate remediation required."
                ),
                threshold_estimates=self._all_breached_estimates(current_loss, avg_days_per_run=avg_days_per_run),
                limitation_notes=limitation_notes,
            )

        # ----- GUARD: stable healthy (all zeros) ----------------------------
        if all(lr == 0.0 for lr in loss_rates):
            limitation_notes.append("Zero-loss series: no degradation trend to extrapolate.")
            return ThresholdForecast(
                dataset_name=resolved_dataset,
                status=ForecastStatus.STABLE_HEALTHY,
                horizon_breach_status=ForecastStatus.STABLE_HEALTHY.value,
                uncertainty_note="Zero-loss stable history; no degradation variance observed.",
                series_length=n,
                run_ids_used=run_ids,
                run_timestamps_used=run_times,
                loss_rate_history=loss_rates,
                dqi_history=dqi_values,
                original_source_dqi_history=src_dqi_values,
                latest_original_source_dqi=latest_src_dqi,
                latest_pipeline_dqi=latest_pipe_dqi,
                latest_dqi_degradation=latest_dqi_deg,
                source_quality_status=src_quality_status,
                pre_existing_source_quality_note=pre_existing_note,
                dqi_source=overall_dqi_source,
                dqi_sources_per_run=dqi_srcs,
                current_severity=current_sev.value,
                severity_critical_breached=sev_crit_breached,
                forecasted_loss_rates=[0.0] * self.horizon,
                threshold_estimates=[
                    ThresholdBreachEstimate(
                        threshold_name=name,
                        threshold_value=val,
                        reliability_threshold_pct=round(100.0 - val, 2),
                        already_breached=False,
                        estimated_runs_to_breach=None,
                        estimated_days_to_breach=None,
                        within_horizon=False,
                        current_loss_rate=0.0,
                        current_reliability_pct=100.0,
                        mapped_severity_tier=DEFAULT_THRESHOLD_SEVERITY_MAP.get(name),
                    )
                    for name, val in sorted(self.thresholds.items(), key=lambda x: x[1])
                ],
                threshold_policy=self.threshold_policy,
                estimated_calendar_days_per_run=avg_days_per_run,
                calendar_estimate_status=cal_status,
                calendar_estimate_note=cal_note,
                calendar_method=cal_method,
                calendar_confidence=cal_conf,
                calendar_provenance=cal_prov,
                scheduling_reliability=sched_rel,
                current_reliability_pct=100.0,
                critical_reliability_threshold_pct=round(100.0 - critical_threshold, 2),
                narrative=(
                    f"[{resolved_dataset or 'dataset'}] Pipeline shows 0.0% record loss across all {n} evaluated runs. "
                    "No threshold breach is projected. Continue monitoring."
                ),
                limitation_notes=limitation_notes,
            )

        # ----- Train / test split (chronological 80/20) ---------------------
        split = max(int(n * 0.8), n - 3)  # at least 3 test points when possible
        split = min(split, n - 1)
        train = loss_rates[:split]
        test  = loss_rates[split:]

        train_x = list(range(len(train)))
        full_x  = list(range(n))

        # ----- Baseline: linear regression (fit on train only for eval) -----
        slope_b, intercept_b = _linear_fit(train_x, train)
        test_x_b  = list(range(len(train), n))
        test_pred_b = _linear_predict(slope_b, intercept_b, test_x_b)
        mae_b  = _mae(test, test_pred_b)
        rmse_b = _rmse(test, test_pred_b)

        baseline_eval = EvalMetrics(
            model_name=ModelType.LINEAR_BASELINE,
            mae=round(mae_b, 4),
            rmse=round(rmse_b, 4),
            train_size=len(train),
            test_size=len(test),
        )

        # ----- Primary: Holt's Exponential Smoothing (fit on train only for eval)
        _holt_used = ModelType.HOLT_EXPONENTIAL
        statsmodels_available = False
        try:
            test_pred_h, _ = _holt_statsmodels(train, self.horizon, len(test))
            statsmodels_available = True
            limitation_notes.append("Primary model: statsmodels Holt (optimised parameters).")
        except (ImportError, Exception) as exc:
            _holt_used = ModelType.HOLT_EXPONENTIAL
            limitation_notes.append(
                f"statsmodels Holt unavailable ({type(exc).__name__}); "
                "using pure-Python double exponential smoothing as equivalent."
            )
            level_h, trend_h = _holt_fit(train, self.holt_alpha, self.holt_beta)
            test_pred_h  = _holt_predict(level_h, trend_h, len(test))

        mae_h  = _mae(test, test_pred_h[:len(test)])
        rmse_h = _rmse(test, test_pred_h[:len(test)])

        primary_eval = EvalMetrics(
            model_name=_holt_used,
            mae=round(mae_h, 4),
            rmse=round(rmse_h, 4),
            train_size=len(train),
            test_size=len(test),
        )

        # ----- Pick winner on held-out test RMSE, then REFIT on full series -
        if rmse_h <= rmse_b:
            winning_model = _holt_used
            if statsmodels_available:
                try:
                    future_raw = _holt_statsmodels_refit(loss_rates, self.horizon)
                except Exception:
                    level_full, trend_full = _holt_fit(loss_rates, self.holt_alpha, self.holt_beta)
                    future_raw = _holt_predict(level_full, trend_full, self.horizon)
            else:
                level_full, trend_full = _holt_fit(loss_rates, self.holt_alpha, self.holt_beta)
                future_raw = _holt_predict(level_full, trend_full, self.horizon)
            future_projection = [round(v, 4) for v in future_raw[:self.horizon]]
        else:
            winning_model = ModelType.LINEAR_BASELINE
            slope_full, intercept_full = _linear_fit(full_x, loss_rates)
            future_x_full = list(range(n, n + self.horizon))
            future_raw = _linear_predict(slope_full, intercept_full, future_x_full)
            future_projection = [round(v, 4) for v in future_raw[:self.horizon]]

        limitation_notes.append(
            f"Winning model ({winning_model.value}) evaluated on chronological train/test ({len(train)}/{len(test)}) and refitted on all {n} observations for projection."
        )
        if sev_crit_breached:
            limitation_notes.append(
                f"Severity alignment notice: current loss ({current_loss:.2f}%) already crosses the initial CRITICAL "
                f"severity boundary ({sev_medium_ceiling:.1f}% loss), while remaining below the higher escalation "
                f"threshold ({critical_threshold:.1f}% emergency cap)."
            )

        # Clamp negative projections to 0
        future_projection = [max(0.0, v) for v in future_projection]

        # ----- Narrative ----------------------------------------------------
        winner_label = "Holt's Linear Exponential Smoothing" if winning_model != ModelType.LINEAR_BASELINE else "Linear Regression (baseline)"
        narrative = (
            f"Forecast for {resolved_dataset or 'dataset'} generated from {n} historical pipeline runs. "
            f"Current loss rate: {current_loss:.2f}% (Severity: {current_sev.value}, DQI source: {overall_dqi_source}). "
            f"Train/test split: {len(train)}/{len(test)} runs; winning model {winner_label} refitted on all {n} runs "
            f"(Test RMSE {min(rmse_h, rmse_b):.4f} vs {max(rmse_h, rmse_b):.4f}). "
        )
        winner_rmse = min(rmse_h, rmse_b)
        lower_bounds: List[float] = []
        upper_bounds: List[float] = []
        for step_idx, val in enumerate(future_projection, start=1):
            margin = 1.96 * winner_rmse * math.sqrt(step_idx)
            lower_bounds.append(round(max(0.0, float(val) - margin), 4))
            upper_bounds.append(round(min(100.0, float(val) + margin), 4))

        # ----- Threshold breach estimates -----------------------------------
        threshold_estimates = self._estimate_breaches(
            current_loss,
            future_projection,
            lower_bounds=lower_bounds,
            upper_bounds=upper_bounds,
            avg_days_per_run=avg_days_per_run,
        )

        breached_soon = [e for e in threshold_estimates if e.within_horizon and not e.already_breached]
        pessimistic_soon = [
            e
            for e in threshold_estimates
            if not e.already_breached and e.pessimistic_runs_to_breach is not None
        ]
        if winner_rmse > 5.0:
            horizon_status = ForecastStatus.UNCERTAIN.value
            uncertainty_note = (
                f"High held-out test RMSE ({winner_rmse:.2f}% loss); heuristic +/- 1.96 * RMSE * sqrt(step) residual band widens across steps (not a calibrated Gaussian 95% CI)."
            )
        elif breached_soon:
            horizon_status = "BREACH_WITHIN_HORIZON"
            uncertainty_note = (
                f"Heuristic +/- 1.96 * RMSE * sqrt(step) residual band derived from held-out test RMSE ({winner_rmse:.4f}%; not a calibrated Gaussian 95% CI)."
            )
        elif pessimistic_soon:
            horizon_status = ForecastStatus.POSSIBLE_BREACH_WITHIN_HORIZON.value
            uncertainty_note = (
                f"Point forecast stays below threshold, but pessimistic residual bound crosses within {self.horizon} runs (test RMSE {winner_rmse:.4f}%; heuristic +/- 1.96 * RMSE * sqrt(step) band)."
            )
        else:
            horizon_status = ForecastStatus.NOT_EXPECTED_WITHIN_HORIZON.value
            uncertainty_note = (
                f"No threshold breach projected within {self.horizon} runs (test RMSE {winner_rmse:.4f}%; heuristic +/- 1.96 * RMSE * sqrt(step) band)."
            )

        if breached_soon:
            nearest = min(breached_soon, key=lambda e: e.estimated_runs_to_breach or 999)
            narrative += (
                f"Earliest projected threshold breach: {nearest.threshold_name} "
                f"({nearest.threshold_value:.1f}%) in approximately "
                f"{nearest.estimated_runs_to_breach} more run(s)."
            )
        else:
            narrative += (
                f"No threshold breach projected within the next {self.horizon} runs. "
                "Continue monitoring."
            )

        return ThresholdForecast(
            dataset_name=resolved_dataset,
            status=ForecastStatus.FORECASTED,
            horizon_breach_status=horizon_status,
            series_length=n,
            run_ids_used=run_ids,
            run_timestamps_used=run_times,
            loss_rate_history=loss_rates,
            dqi_history=dqi_values,
            original_source_dqi_history=src_dqi_values,
            latest_original_source_dqi=latest_src_dqi,
            latest_pipeline_dqi=latest_pipe_dqi,
            latest_dqi_degradation=latest_dqi_deg,
            source_quality_status=src_quality_status,
            pre_existing_source_quality_note=pre_existing_note,
            dqi_source=overall_dqi_source,
            dqi_sources_per_run=dqi_srcs,
            current_severity=current_sev.value,
            severity_critical_breached=sev_crit_breached,
            baseline_eval=baseline_eval,
            primary_eval=primary_eval,
            winning_model=winning_model,
            refitted_on_full_series=True,
            forecasted_loss_rates=future_projection,
            forecast_lower_bounds=lower_bounds,
            forecast_upper_bounds=upper_bounds,
            uncertainty_rmse=round(winner_rmse, 4),
            uncertainty_note=uncertainty_note,
            threshold_estimates=threshold_estimates,
            threshold_policy=self.threshold_policy,
            estimated_calendar_days_per_run=avg_days_per_run,
            calendar_estimate_status=cal_status,
            calendar_estimate_note=cal_note,
            calendar_method=cal_method,
            calendar_confidence=cal_conf,
            calendar_provenance=cal_prov,
            scheduling_reliability=sched_rel,
            current_reliability_pct=round(max(0.0, 100.0 - current_loss), 2),
            critical_reliability_threshold_pct=round(100.0 - critical_threshold, 2),
            narrative=narrative,
            limitation_notes=limitation_notes,
        )

    def _estimate_breaches(
        self,
        current_loss: float,
        future: List[float],
        lower_bounds: Optional[List[float]] = None,
        upper_bounds: Optional[List[float]] = None,
        avg_days_per_run: Optional[float] = None,
    ) -> List[ThresholdBreachEstimate]:
        estimates = []
        current_rel = round(max(0.0, 100.0 - current_loss), 2)
        for name, value in sorted(self.thresholds.items(), key=lambda x: x[1]):
            tier = DEFAULT_THRESHOLD_SEVERITY_MAP.get(name)
            rel_thresh = round(100.0 - value, 2)
            already_breached = current_loss >= value
            if already_breached:
                estimates.append(ThresholdBreachEstimate(
                    threshold_name=name,
                    threshold_value=value,
                    reliability_threshold_pct=rel_thresh,
                    already_breached=True,
                    estimated_runs_to_breach=0,
                    estimated_days_to_breach=0.0 if (current_loss >= value and avg_days_per_run is not None) else None,
                    optimistic_runs_to_breach=0,
                    optimistic_days_to_breach=0.0 if avg_days_per_run is not None else None,
                    pessimistic_runs_to_breach=0,
                    pessimistic_days_to_breach=0.0 if avg_days_per_run is not None else None,
                    within_horizon=True,
                    current_loss_rate=current_loss,
                    current_reliability_pct=current_rel,
                    mapped_severity_tier=tier,
                ))
                continue
            breach_step = next((i + 1 for i, proj in enumerate(future) if proj >= value), None)
            opt_step = (
                next((i + 1 for i, lo in enumerate(lower_bounds) if lo >= value), None)
                if lower_bounds else None
            )
            pess_step = (
                next((i + 1 for i, hi in enumerate(upper_bounds) if hi >= value), None)
                if upper_bounds else None
            )
            days_to_breach = (
                round(breach_step * avg_days_per_run, 6)
                if (breach_step is not None and avg_days_per_run is not None)
                else None
            )
            opt_days = (
                round(opt_step * avg_days_per_run, 6)
                if (opt_step is not None and avg_days_per_run is not None)
                else None
            )
            pess_days = (
                round(pess_step * avg_days_per_run, 6)
                if (pess_step is not None and avg_days_per_run is not None)
                else None
            )
            estimates.append(ThresholdBreachEstimate(
                threshold_name=name,
                threshold_value=value,
                reliability_threshold_pct=rel_thresh,
                already_breached=False,
                estimated_runs_to_breach=breach_step,
                estimated_days_to_breach=days_to_breach,
                optimistic_runs_to_breach=opt_step,
                optimistic_days_to_breach=opt_days,
                pessimistic_runs_to_breach=pess_step,
                pessimistic_days_to_breach=pess_days,
                within_horizon=(breach_step is not None),
                current_loss_rate=current_loss,
                current_reliability_pct=current_rel,
                mapped_severity_tier=tier,
            ))
        return estimates

    def _all_breached_estimates(
        self,
        current_loss: float,
        avg_days_per_run: Optional[float] = None,
    ) -> List[ThresholdBreachEstimate]:
        current_rel = round(max(0.0, 100.0 - current_loss), 2)
        return [
            ThresholdBreachEstimate(
                threshold_name=name,
                threshold_value=value,
                reliability_threshold_pct=round(100.0 - value, 2),
                already_breached=current_loss >= value,
                estimated_runs_to_breach=0 if current_loss >= value else None,
                estimated_days_to_breach=0.0 if (current_loss >= value and avg_days_per_run is not None) else None,
                optimistic_runs_to_breach=0 if current_loss >= value else None,
                optimistic_days_to_breach=0.0 if (current_loss >= value and avg_days_per_run is not None) else None,
                pessimistic_runs_to_breach=0 if current_loss >= value else None,
                pessimistic_days_to_breach=0.0 if (current_loss >= value and avg_days_per_run is not None) else None,
                within_horizon=current_loss >= value,
                current_loss_rate=current_loss,
                current_reliability_pct=current_rel,
                mapped_severity_tier=DEFAULT_THRESHOLD_SEVERITY_MAP.get(name),
            )
            for name, value in sorted(self.thresholds.items(), key=lambda x: x[1])
        ]
