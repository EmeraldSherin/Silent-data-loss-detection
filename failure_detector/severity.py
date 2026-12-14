"""
Data pipeline severity classification and temporal progression analysis.

Severity levels:
    NORMAL   - no measurable data loss and pipeline DQI preserved (>= 98 when unbaselined,
               or zero pipeline-introduced DQI degradation relative to original_source_dqi)
    MEDIUM   - data loss <= 5% and pipeline DQI >= 85 (or pipeline-induced DQI drop <= 15
               when evaluated against original_source_dqi), but not NORMAL
    CRITICAL - data loss > 5% OR pipeline DQI < 85 (when unbaselined) / pipeline-induced
               DQI degradation >= 15 points relative to original_source_dqi

Note on pre-existing source DQI vs. pipeline-induced degradation:
    When `original_source_dqi` is supplied alongside `current_pipeline_dqi`, a clean pipeline
    execution (0% loss, 0 newly introduced pipeline defects, DQI degradation <= 0.5 pts)
    must NOT be classified as a newly introduced CRITICAL pipeline failure solely because
    the raw source dataset's own baseline DQI is below 85. Instead, source DQI health and
    pipeline execution severity are tracked distinctly.

The thresholds are configurable experimental thresholds. They are not
official regulatory or government standards.

Progression analysis distinguishes stable, transient, persistent,
escalating, and recovering conditions across chronologically ordered runs.
"""

from enum import Enum
from typing import Dict, List, Optional

from pydantic import BaseModel, Field


class SeverityLevel(str, Enum):
    """The three supported operational severity levels."""

    NORMAL = "NORMAL"
    MEDIUM = "MEDIUM"
    CRITICAL = "CRITICAL"


class ProgressionPattern(str, Enum):
    INSUFFICIENT_HISTORY = "INSUFFICIENT_HISTORY"
    STABLE_HEALTHY = "STABLE_HEALTHY"
    TRANSIENT_HICCUP = "TRANSIENT_HICCUP"
    PERSISTENT_DEGRADATION = "PERSISTENT_DEGRADATION"
    ESCALATING_FAILURE = "ESCALATING_FAILURE"
    RECOVERING = "RECOVERING"


# Experimental thresholds for the pipeline's severity matrix.
#
# Classification order:
# 1. NORMAL:   loss <= 0% AND DQI >= 98
# 2. MEDIUM:   loss <= 5% AND DQI >= 85
# 3. CRITICAL: anything outside the above conditions
#
# A run must satisfy BOTH conditions in a tier to be assigned that tier.
DEFAULT_SEVERITY_CONFIG: Dict[str, Dict[str, float]] = {
    "NORMAL": {
        "max_loss_pct": 0.0,
        "min_dqi": 98.0,
    },
    "MEDIUM": {
        "max_loss_pct": 5.0,
        "min_dqi": 85.0,
    },
    "CRITICAL": {
        "max_loss_pct": float("inf"),
        "min_dqi": 0.0,
    },
}


class RunMetricSnapshot(BaseModel):
    """Metrics recorded for one pipeline execution."""

    run_id: str
    timestamp: str
    loss_rate_pct: float
    data_quality_index: float
    original_source_dqi: Optional[float] = None
    dqi_degradation: Optional[float] = None
    pipeline_introduced_defects_count: Optional[int] = None
    missing_records_count: int = 0
    severity: SeverityLevel = SeverityLevel.NORMAL


class ProgressionAnalysis(BaseModel):
    """Temporal progression analysis across successive pipeline runs."""

    runs_evaluated_count: int
    current_severity: SeverityLevel
    pattern: ProgressionPattern
    loss_rates_history: List[float]
    dqi_history: List[float]
    original_source_dqi_history: List[Optional[float]] = Field(default_factory=list)
    run_ids_history: List[str]
    original_source_dqi: Optional[float] = None
    current_pipeline_dqi: Optional[float] = None
    dqi_degradation: Optional[float] = None
    source_quality_status: Optional[str] = None

    loss_velocity: float = Field(
        ...,
        description="Run-over-run change in loss percentage, in percentage points.",
    )
    loss_acceleration: float = Field(
        ...,
        description="Run-over-run change in loss velocity, in percentage points.",
    )

    is_escalating: bool
    is_persistent: bool
    research_rationale: str


class SeverityEvaluator:
    """
    Classify individual runs and analyze severity progression.

    `historical_runs` must be supplied in chronological order, oldest first.
    """

    REQUIRED_LEVELS = ("NORMAL", "MEDIUM", "CRITICAL")

    def __init__(
        self,
        thresholds: Optional[Dict[str, Dict[str, float]]] = None,
    ) -> None:
        self.thresholds = thresholds or {
            key: value.copy()
            for key, value in DEFAULT_SEVERITY_CONFIG.items()
        }

        missing = [
            level for level in self.REQUIRED_LEVELS
            if level not in self.thresholds
        ]
        if missing:
            raise ValueError(
                "Severity configuration is missing required level(s): "
                + ", ".join(missing)
            )

        for level in self.REQUIRED_LEVELS:
            config = self.thresholds[level]
            if "max_loss_pct" not in config or "min_dqi" not in config:
                raise ValueError(
                    f"Severity configuration for {level} must contain "
                    "'max_loss_pct' and 'min_dqi'."
                )

    @staticmethod
    def classify_source_quality_status(
        original_source_dqi: Optional[float],
    ) -> Optional[str]:
        """Summarize pre-existing source data quality separately from pipeline faults."""
        if original_source_dqi is None:
            return None
        try:
            src_dqi = float(original_source_dqi)
        except (TypeError, ValueError):
            return None
        if src_dqi < 85.0:
            return "LOW_PRE_EXISTING_SOURCE_DQI"
        if src_dqi < 98.0:
            return "MODERATE_PRE_EXISTING_SOURCE_DQI"
        return "HIGH_SOURCE_DQI"

    def classify_severity(
        self,
        loss_rate_pct: float,
        dqi: float = 100.0,
        original_source_dqi: Optional[float] = None,
        pipeline_introduced_defects_count: Optional[int] = None,
    ) -> SeverityLevel:
        """
        Classify one run using loss rate and data quality index.

        NORMAL and MEDIUM require both the loss and DQI thresholds to pass.
        Any run that does not satisfy either tier is CRITICAL.

        When `original_source_dqi` is provided, pipeline quality is evaluated on
        pipeline-induced DQI degradation (`max(0.0, original_source_dqi - dqi)`)
        rather than misclassifying a clean run on a low-DQI raw source dataset
        as a newly introduced CRITICAL pipeline failure.
        """
        try:
            loss = float(loss_rate_pct)
            quality = float(dqi)
            src_dqi = float(original_source_dqi) if original_source_dqi is not None else None
        except (TypeError, ValueError):
            return SeverityLevel.CRITICAL

        normal = self.thresholds["NORMAL"]
        medium = self.thresholds["MEDIUM"]

        if src_dqi is not None:
            dqi_degradation = max(0.0, src_dqi - quality)
            effective_quality = max(0.0, min(100.0, 100.0 - dqi_degradation))
        else:
            effective_quality = quality

        has_introduced_defects = (
            pipeline_introduced_defects_count is not None
            and int(pipeline_introduced_defects_count) > 0
        )

        if (
            not has_introduced_defects
            and loss <= normal["max_loss_pct"]
            and effective_quality >= normal["min_dqi"]
        ):
            return SeverityLevel.NORMAL

        if (
            loss <= medium["max_loss_pct"]
            and effective_quality >= medium["min_dqi"]
        ):
            return SeverityLevel.MEDIUM

        return SeverityLevel.CRITICAL

    def analyze_progression(
        self,
        historical_runs: List[RunMetricSnapshot],
    ) -> ProgressionAnalysis:
        """
        Analyze successive runs to identify transient, persistent,
        escalating, or recovering failure patterns.

        Runs must be ordered from oldest to newest.
        """
        count = len(historical_runs)

        loss_series = [float(run.loss_rate_pct) for run in historical_runs]
        dqi_series = [
            float(run.data_quality_index) for run in historical_runs
        ]
        source_dqi_series = [
            float(run.original_source_dqi) if run.original_source_dqi is not None else None
            for run in historical_runs
        ]
        run_ids = [run.run_id for run in historical_runs]

        if count == 0:
            current_severity = SeverityLevel.NORMAL
            return ProgressionAnalysis(
                runs_evaluated_count=0,
                current_severity=current_severity,
                pattern=ProgressionPattern.INSUFFICIENT_HISTORY,
                loss_rates_history=[],
                dqi_history=[],
                original_source_dqi_history=[],
                run_ids_history=[],
                loss_velocity=0.0,
                loss_acceleration=0.0,
                is_escalating=False,
                is_persistent=False,
                research_rationale=(
                    "No historical runs are available for progression analysis."
                ),
            )

        latest_run = historical_runs[-1]
        latest_src_dqi = latest_run.original_source_dqi
        latest_pipe_dqi = float(latest_run.data_quality_index)
        latest_dqi_deg = (
            round(max(0.0, float(latest_src_dqi) - latest_pipe_dqi), 2)
            if latest_src_dqi is not None
            else None
        )
        src_quality_status = self.classify_source_quality_status(latest_src_dqi)

        current_severity = self.classify_severity(
            loss_series[-1],
            dqi_series[-1],
            original_source_dqi=latest_src_dqi,
            pipeline_introduced_defects_count=latest_run.pipeline_introduced_defects_count,
        )

        if count == 1:
            return ProgressionAnalysis(
                runs_evaluated_count=1,
                current_severity=current_severity,
                pattern=ProgressionPattern.INSUFFICIENT_HISTORY,
                loss_rates_history=loss_series,
                dqi_history=dqi_series,
                original_source_dqi_history=source_dqi_series,
                run_ids_history=run_ids,
                original_source_dqi=latest_src_dqi,
                current_pipeline_dqi=latest_pipe_dqi,
                dqi_degradation=latest_dqi_deg,
                source_quality_status=src_quality_status,
                loss_velocity=0.0,
                loss_acceleration=0.0,
                is_escalating=False,
                is_persistent=False,
                research_rationale=(
                    "Only one run is available. At least two chronological "
                    "runs are required to calculate progression."
                ),
            )

        # Velocity: change in loss percentage from one run to the next.
        velocities = [
            loss_series[index] - loss_series[index - 1]
            for index in range(1, count)
        ]
        current_velocity = round(velocities[-1], 4)

        # Acceleration: change in velocity between successive intervals.
        if len(velocities) >= 2:
            current_acceleration = round(
                velocities[-1] - velocities[-2],
                4,
            )
        else:
            current_acceleration = 0.0

        current_loss = loss_series[-1]
        previous_loss = loss_series[-2]

        recent_losses = loss_series[-min(3, count):]
        recent_losses_are_positive = all(
            loss > 0.0 for loss in recent_losses
        )

        is_escalating = False
        is_persistent = False

        # A stable healthy pattern requires zero loss and a NORMAL current
        # classification, rather than relying on loss alone.
        if all(loss == 0.0 for loss in loss_series) and (
            current_severity == SeverityLevel.NORMAL
        ):
            pattern = ProgressionPattern.STABLE_HEALTHY
            rationale = (
                "Zero data loss and NORMAL severity were sustained across "
                f"all {count} evaluated runs."
            )

        elif current_loss == 0.0 and previous_loss > 0.0:
            pattern = ProgressionPattern.RECOVERING
            rationale = (
                "The latest run returned to 0% data loss after a previous "
                "run with data loss."
            )

        elif current_velocity > 0.1:
            pattern = ProgressionPattern.ESCALATING_FAILURE
            is_escalating = True
            is_persistent = current_loss > 0.0
            rationale = (
                f"Data loss increased by {current_velocity} percentage "
                f"points in the latest run; current loss is {current_loss}%."
            )

        elif current_velocity < -0.1:
            pattern = ProgressionPattern.RECOVERING
            rationale = (
                f"Data loss decreased by {abs(current_velocity)} percentage "
                "points in the latest run."
            )

        elif recent_losses_are_positive:
            pattern = ProgressionPattern.PERSISTENT_DEGRADATION
            is_persistent = True
            rationale = (
                "Non-zero data loss persisted across the latest "
                f"{len(recent_losses)} consecutive runs."
            )

        else:
            pattern = ProgressionPattern.TRANSIENT_HICCUP
            rationale = (
                "An isolated or fluctuating loss condition was observed "
                "without a sustained worsening trend."
            )

        return ProgressionAnalysis(
            runs_evaluated_count=count,
            current_severity=current_severity,
            pattern=pattern,
            loss_rates_history=loss_series,
            dqi_history=dqi_series,
            original_source_dqi_history=source_dqi_series,
            run_ids_history=run_ids,
            original_source_dqi=latest_src_dqi,
            current_pipeline_dqi=latest_pipe_dqi,
            dqi_degradation=latest_dqi_deg,
            source_quality_status=src_quality_status,
            loss_velocity=current_velocity,
            loss_acceleration=current_acceleration,
            is_escalating=is_escalating,
            is_persistent=is_persistent,
            research_rationale=rationale,
        )
