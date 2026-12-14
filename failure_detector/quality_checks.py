
"""
Dataset-aware data quality profiling for the government data
interoperability and silent pipeline failure detection project.

Quality dimensions:
1. Completeness
2. Validity
3. Uniqueness
4. Distribution
5. Composite Data Quality Index (DQI)

Important:
- Record-count expectations must come from the source manifest or caller.
- Hospital baselines are never applied to Aadhaar or commodity datasets.
- Only trusted baselines are used by the default BaselineLoader.
- Missing baseline information is reported as unavailable.
- This module profiles quality; it does not perform forecasting.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Set, Tuple
import math
import re

import pandas as pd
from pydantic import BaseModel, Field

from failure_detector.baseline_loader import (
    BaselineLoader,
    normalize_dataset_name,
)


# ---------------------------------------------------------------------
# BACKWARD-COMPATIBLE HOSPITAL BASELINE
# ---------------------------------------------------------------------

# Retained for existing tests and explicit legacy usage.
# This baseline is never automatically applied to other datasets.
HOSPITAL_BASELINE = {
    "expected_records": 30273,
    "unique_districts": 577,
    "unique_states": 36,
    "null_rates_pct": {
        "record_id": 0.0,
        "entity_name": 0.0,
        "state": 0.0,
        "district": 0.003,
        "coordinates": 63.83,
        "pincode": 0.02,
        "beds": 0.03,
        "doctors": 2.44,
        "emergency_service": 2.44,
    },
}

# Backward-compatible name for existing imports.
BASELINES = HOSPITAL_BASELINE


# ---------------------------------------------------------------------
# DATASET RULES
# ---------------------------------------------------------------------

DATASET_RULES: Dict[str, Dict[str, Any]] = {

    # Hospital directory
    "canonical_hospital_directory": {
        "aliases": {
            "hospital",
            "hospital_directory",
            "canonical_hospital_directory",
        },
        "identifier_candidates": [
            "record_id",
            "source_record_id",
        ],
        "required_fields": [
            "entity_name",
            "state",
            "district",
        ],
        "non_negative_fields": [
            "beds",
            "doctors",
        ],
        "date_fields": [],
        "pincode_fields": [
            "pincode",
        ],
        "coordinate_fields": [
            "coordinates",
        ],
        "distribution_fields": [
            "state",
            "district",
        ],
        "numeric_distribution_fields": [
            "beds",
            "doctors",
        ],
    },

    # Aadhaar enrolment
    "aadhaar_enrolment": {
        "aliases": {
            "aadhaar_enrolment",
            "canonical_aadhar",
        },
        "identifier_candidates": [
            "source_row_number",
            "record_id",
        ],
        "required_fields": [
            "date",
            "state",
            "district",
            "pincode",
            "enrolment_age_0_5",
            "enrolment_age_5_17",
            "enrolment_age_18_plus",
            "total_enrolments",
        ],
        "non_negative_fields": [
            "enrolment_age_0_5",
            "enrolment_age_5_17",
            "enrolment_age_18_plus",
            "total_enrolments",
        ],
        "date_fields": [
            "date",
        ],
        "pincode_fields": [
            "pincode",
        ],
        "coordinate_fields": [],
        "distribution_fields": [
            "state",
            "district",
        ],
        "numeric_distribution_fields": [
            "enrolment_age_0_5",
            "enrolment_age_5_17",
            "enrolment_age_18_plus",
            "total_enrolments",
        ],
    },

    # Aadhaar demographic
    "aadhaar_demographic": {
        "aliases": {
            "aadhaar_demographic",
            "canonical_aadhar_demographic",
        },
        "identifier_candidates": [
            "source_row_number",
            "record_id",
        ],
        "required_fields": [
            "date",
            "state",
            "district",
            "pincode",
            "demographic_age_5_17",
            "demographic_age_18_plus",
        ],
        "non_negative_fields": [
            "demographic_age_5_17",
            "demographic_age_18_plus",
        ],
        "date_fields": [
            "date",
        ],
        "pincode_fields": [
            "pincode",
        ],
        "coordinate_fields": [],
        "distribution_fields": [
            "state",
            "district",
        ],
        "numeric_distribution_fields": [
            "demographic_age_5_17",
            "demographic_age_18_plus",
        ],
    },

    # Commodity stock
    "commodity_stock": {
        "aliases": {
            "commodity_stock",
            "commodity_stock_canonical",
        },
        "identifier_candidates": [
            "source_record_id",
            "record_id",
        ],
        "required_fields": [
            "commodity_id",
            "commodity_name",
            "observation_date",
            "region_name",
            "district_name",
            "total_stock",
            "commodity_stock",
            "stock",
        ],
        "non_negative_fields": [
            "total_stock",
            "commodity_stock",
            "stock",
        ],
        "date_fields": [
            "observation_date",
        ],
        "pincode_fields": [],
        "coordinate_fields": [],
        "distribution_fields": [
            "commodity_id",
            "region_name",
            "district_name",
        ],
        "numeric_distribution_fields": [
            "total_stock",
            "commodity_stock",
            "stock",
        ],
    },
}


# ---------------------------------------------------------------------
# HELPER FUNCTIONS
# ---------------------------------------------------------------------


def _normalise_dataset_name(
    dataset_name: Optional[str],
) -> str:
    """
    Resolve dataset names for quality-rule lookup.

    Internal quality-rule names:
    - canonical_hospital_directory
    - aadhaar_enrolment
    - aadhaar_demographic
    - commodity_stock

    This is deliberately different from baseline_loader normalization.
    """

    if not dataset_name:
        return "generic"

    name = str(dataset_name).strip().lower()

    # Obsolete hospital identifier rejection
    if name in {"canonical_hospital", "canonical-hospital", "canonical hospital", "canonicalhospital"}:
        raise ValueError(
            f"Obsolete dataset identifier '{dataset_name}' is rejected. "
            f"Use 'canonical_hospital_directory' instead."
        )

    # Hospital aliases
    if name in {
        "hospital",
        "hospital_directory",
        "canonical_hospital_directory",
    }:
        return "canonical_hospital_directory"

    # Aadhaar enrolment aliases
    if name in {
        "aadhaar_enrolment",
        "canonical_aadhar",
    }:
        return "aadhaar_enrolment"

    # Aadhaar demographic aliases
    if name in {
        "aadhaar_demographic",
        "canonical_aadhar_demographic",
    }:
        return "aadhaar_demographic"

    # Commodity aliases
    if name in {
        "commodity_stock",
        "commodity_stock_canonical",
    }:
        return "commodity_stock"

    return name



def _is_null(value: Any) -> bool:
    """Safely identify null-like scalar values."""

    if value is None:
        return True

    try:
        result = pd.isna(value)
        return (
            bool(result)
            if not hasattr(result, "__len__")
            else False
        )
    except (TypeError, ValueError):
        return False


def _clean_identifier(value: Any) -> Optional[str]:
    """Convert identifiers to comparable strings."""

    if _is_null(value):
        return None

    text = str(value).strip()

    return text if text else None


def _safe_float(value: Any) -> Optional[float]:
    """Convert a value to a finite float safely."""

    if _is_null(value):
        return None

    try:
        number = float(value)

        return number if math.isfinite(number) else None

    except (TypeError, ValueError):
        return None



# ---------------------------------------------------------------------
# NUMERIC DISTRIBUTION COMPARISON
# ---------------------------------------------------------------------

# Initial engineering thresholds. Calibrate these with controlled
# failure simulations before treating them as final research thresholds.
NUMERIC_MEAN_WARNING_PCT = 20.0
NUMERIC_MEAN_CRITICAL_PCT = 50.0
NUMERIC_STD_WARNING_PCT = 30.0
NUMERIC_STD_CRITICAL_PCT = 60.0
# Avoid penalising small samples against full-dataset reference statistics.
# Below this count, numeric summaries are retained but drift is marked
# unavailable; categorical/schema checks continue as usual.
NUMERIC_DISTRIBUTION_MIN_SAMPLE_SIZE = 30


def _compare_numeric_distribution(
    observed: Dict[str, Any],
    expected: Dict[str, Any],
) -> Dict[str, Any]:
    """Compare observed numeric statistics with an approved baseline."""
    baseline_mean = _safe_float(expected.get("mean"))
    baseline_std = _safe_float(expected.get("std"))
    observed_mean = _safe_float(observed.get("mean"))
    observed_std = _safe_float(observed.get("std"))

    if any(
        value is None
        for value in (
            baseline_mean,
            baseline_std,
            observed_mean,
            observed_std,
        )
    ):
        return {
            "comparison_available": False,
            "reason": "Baseline and observed mean/std values are required.",
        }

    baseline_mean = float(baseline_mean)
    baseline_std = float(baseline_std)
    observed_mean = float(observed_mean)
    observed_std = float(observed_std)

    # Use both mean magnitude and spread as a stable scale.
    scale = max(abs(baseline_mean), baseline_std, 1e-12)
    mean_drift_pct = (
        abs(observed_mean - baseline_mean) / scale
    ) * 100.0

    if baseline_std > 1e-12:
        std_drift_pct = (
            abs(observed_std - baseline_std) / baseline_std
        ) * 100.0
        std_comparison_available = True
    else:
        std_drift_pct = None
        std_comparison_available = False

    critical = (
        mean_drift_pct > NUMERIC_MEAN_CRITICAL_PCT
        or (
            std_drift_pct is not None
            and std_drift_pct > NUMERIC_STD_CRITICAL_PCT
        )
    )
    warning = (
        mean_drift_pct > NUMERIC_MEAN_WARNING_PCT
        or (
            std_drift_pct is not None
            and std_drift_pct > NUMERIC_STD_WARNING_PCT
        )
    )

    status = (
        "SIGNIFICANT_DRIFT"
        if critical
        else "WARNING"
        if warning
        else "NORMAL"
    )

    return {
        "comparison_available": True,
        "baseline_count": expected.get("count"),
        "observed_count": observed.get("count"),
        "baseline_mean": baseline_mean,
        "observed_mean": observed_mean,
        "mean_drift_pct": round(mean_drift_pct, 4),
        "baseline_std": baseline_std,
        "observed_std": observed_std,
        "std_drift_pct": (
            round(std_drift_pct, 4)
            if std_drift_pct is not None
            else None
        ),
        "std_comparison_available": std_comparison_available,
        "baseline_min": expected.get("min"),
        "observed_min": observed.get("min"),
        "baseline_max": expected.get("max"),
        "observed_max": observed.get("max"),
        "status": status,
    }


# ---------------------------------------------------------------------
# RESPONSE MODELS
# ---------------------------------------------------------------------

class DimensionScore(BaseModel):
    """Score and diagnostic summary for one quality dimension."""

    dimension_name: str

    score: float = Field(
        ...,
        ge=0.0,
        le=100.0,
    )

    weight: float = Field(
        ...,
        ge=0.0,
        le=1.0,
    )

    metrics: Dict[str, Any] = Field(
        default_factory=dict
    )

    defects_count: int = 0

    passed: bool = True

    observations: List[str] = Field(
        default_factory=list
    )


class DataQualityProfile(BaseModel):
    """Quality profile for one dataset and pipeline run."""

    run_id: str

    evaluated_records_count: int

    data_quality_index: float = Field(
        ...,
        ge=0.0,
        le=100.0,
    )

    dimension_scores: Dict[str, DimensionScore] = Field(
        default_factory=dict
    )

    column_null_rates: Dict[str, float] = Field(
        default_factory=dict
    )

    null_rate_inflation: Dict[str, float] = Field(
        default_factory=dict
    )

    capacity_metrics: Dict[str, Any] = Field(
        default_factory=dict
    )

    summary: Dict[str, Any] = Field(
        default_factory=dict
    )


# ---------------------------------------------------------------------
# DATA QUALITY PROFILER
# ---------------------------------------------------------------------

class DataQualityProfiler:
    """
    Profiles records using dataset-specific rules and optional
    trusted baselines.

    Example:

        profiler = DataQualityProfiler()

        profile = profiler.profile_records(
            run_id="RUN_001",
            records=records,
            dataset_name="canonical_aadhar",
            expected_records_count=500000,
        )
    """

    DIMENSION_WEIGHTS = {
        "Completeness": 0.35,
        "Validity": 0.25,
        "Uniqueness": 0.20,
        "Distribution": 0.20,
    }

    def __init__(
        self,
        baseline: Optional[Dict[str, Any]] = None,
        dataset_baselines: Optional[
            Dict[str, Dict[str, Any]]
        ] = None,
        baseline_loader: Optional[BaselineLoader] = None,
    ):
        # Explicit baseline remains supported for backward compatibility.
        self.baseline = baseline

        # Normalise supplied dataset baseline keys.
        self.dataset_baselines = {
            normalize_dataset_name(name): value
            for name, value in (dataset_baselines or {}).items()
        }

        self.baseline_loader = (
            baseline_loader or BaselineLoader()
        )

    # -----------------------------------------------------------------
    # BASELINE LOOKUP
    # -----------------------------------------------------------------

    
    def _get_baseline(
        self,
        dataset_name: str,
        requested_dataset_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Retrieve the correct dataset-specific baseline.

        Quality-rule names are converted to baseline-loader names
        before requesting a baseline.
        """

        canonical_name = normalize_dataset_name(dataset_name)

        # Explicit dataset-specific baseline has priority.
        if canonical_name in self.dataset_baselines:
            return self.dataset_baselines[canonical_name]

        # Preserve explicitly supplied hospital baseline compatibility.
        if (
            canonical_name == "canonical_hospital_directory"
            and self.baseline is not None
        ):
            return self.baseline

        # Automatically load persisted baselines only when the caller
        # supplies the canonical dataset identity. Rule aliases such as
        # "aadhaar_enrolment" remain useful for unit tests and generic
        # profiling, but must not silently bind to a production baseline.
        canonical_ids = {
            "canonical_hospital_directory",
            "canonical_aadhar",
            "canonical_aadhar_demographic",
            "commodity_stock_canonical",
        }
        requested = (
            str(requested_dataset_name).strip().lower()
            if requested_dataset_name is not None
            else str(dataset_name).strip().lower()
        )
        if requested not in canonical_ids:
            return {}

        # BaselineLoader only trusts APPROVED baselines by default.
        return self.baseline_loader.get(canonical_name) or {}


    # -----------------------------------------------------------------
    # IDENTIFIER DETECTION
    # -----------------------------------------------------------------

    def _get_identifier_field(
        self,
        df: pd.DataFrame,
        dataset_name: str,
    ) -> Optional[str]:

        rules = DATASET_RULES.get(
            dataset_name,
            {},
        )

        candidates = rules.get(
            "identifier_candidates",
            [
                "record_id",
                "source_record_id",
                "source_row_number",
            ],
        )

        for field in candidates:
            if field in df.columns:
                return field

        return None

    def _resolve_expected_counts(
        self,
        observed_count: int,
        expected_records_count: Optional[int],
        manifest_expected_records: Optional[int] = None,
        is_partial_transfer: Optional[bool] = None,
    ) -> Tuple[int, Optional[int], bool]:
        """
        Resolve the selected expected-record denominator and partial-transfer state.

        - Explicit `expected_records_count` is authoritative when supplied.
        - When omitted on a non-partial run with `manifest_expected_records`, the full
          manifest count is used rather than inferring partial mode from `observed_count`.
        - Partial mode is never inferred solely because `observed_count` is lower than
          `manifest_expected_records`.
        """
        manifest_expected = (
            max(0, int(manifest_expected_records))
            if manifest_expected_records is not None
            else None
        )

        if expected_records_count is not None:
            selected_expected = max(0, int(expected_records_count))
        elif manifest_expected is not None and is_partial_transfer is not True:
            selected_expected = manifest_expected
        else:
            selected_expected = max(0, int(observed_count))

        if is_partial_transfer is not None:
            partial_mode = bool(is_partial_transfer)
        else:
            partial_mode = (
                expected_records_count is not None
                and manifest_expected is not None
                and selected_expected < manifest_expected
            )

        return selected_expected, manifest_expected, partial_mode

    # -----------------------------------------------------------------
    # EMPTY DATASET PROFILE
    # -----------------------------------------------------------------

    def _empty_profile(
        self,
        run_id: str,
        expected_records_count: Optional[int],
        dataset_name: Optional[str] = None,
        manifest_expected_records: Optional[int] = None,
        is_partial_transfer: Optional[bool] = None,
    ) -> DataQualityProfile:

        expected, manifest_expected, partial_mode = self._resolve_expected_counts(
            observed_count=0,
            expected_records_count=expected_records_count,
            manifest_expected_records=manifest_expected_records,
            is_partial_transfer=is_partial_transfer,
        )

        dimensions = {}

        for name, weight in self.DIMENSION_WEIGHTS.items():

            metrics = {}
            if name == "Completeness":
                metrics = {
                    "expected_records_count": expected,
                    "selected_expected_records_count": expected,
                    "actual_records_count": 0,
                    "volume_completeness_pct": 0.0 if expected > 0 else 100.0,
                    "missing_records_count": expected,
                    "is_partial_transfer": partial_mode,
                }
                if manifest_expected is not None:
                    metrics["manifest_expected_records"] = manifest_expected

            dimensions[name] = DimensionScore(
                dimension_name=name,
                score=0.0,
                weight=weight,
                metrics=metrics,
                defects_count=(
                    expected
                    if name == "Completeness"
                    else 0
                ),
                passed=False,
                observations=[
                    "No records were available for quality evaluation."
                ],
            )

        requested_dataset_name = dataset_name

        resolved_dataset = _normalise_dataset_name(
            dataset_name
        )

        baseline = self._get_baseline(
            resolved_dataset,
            requested_dataset_name=requested_dataset_name,
        )

        summary: Dict[str, Any] = {
            "overall_status": "EMPTY_DATASET",
            "dataset_status": "EMPTY",
            "dataset_name": resolved_dataset,
            "expected_records_count": expected,
            "selected_expected_records_count": expected,
            "expected_records_count_supplied": expected_records_count is not None,
            "is_partial_transfer": partial_mode,
            "missing_records_count": expected,
            "volume_completeness_pct": 0.0 if expected > 0 else 100.0,
            "total_defects_count": expected,
            "baseline_available": bool(baseline),
            "baseline_approval_status": (
                baseline.get("approval_status")
                if baseline
                else "UNAVAILABLE"
            ),
            "baseline_version": (
                baseline.get("baseline_version")
                if baseline
                else None
            ),
        }
        if manifest_expected is not None:
            summary["manifest_expected_records"] = manifest_expected

        return DataQualityProfile(
            run_id=run_id,
            evaluated_records_count=0,
            data_quality_index=0.0,
            dimension_scores=dimensions,
            summary=summary,
        )

    # -----------------------------------------------------------------
    # MAIN PROFILING METHOD
    # -----------------------------------------------------------------

    def profile_records(
        self,
        run_id: str,
        records: List[Dict[str, Any]],
        expected_records_count: Optional[int] = None,
        expected_districts: Optional[Set[str]] = None,
        dataset_name: Optional[str] = None,
        manifest_expected_records: Optional[int] = None,
        is_partial_transfer: Optional[bool] = None,
        baseline_dataset_name: Optional[str] = None,
    ) -> DataQualityProfile:
        """
        Evaluate one dataset/run.

        expected_records_count should be supplied from the source
        manifest or selected partial-transfer count.

        manifest_expected_records preserves the original full manifest count
        as separate metadata when profiling an explicitly limited transfer.

        expected_districts is retained for backward compatibility
        with the earlier hospital profiler.
        """

        records = records or []

        total = len(records)

        requested_dataset_name = (
            baseline_dataset_name
            if baseline_dataset_name is not None
            else dataset_name
        )

        resolved_dataset = _normalise_dataset_name(
            dataset_name
        )

        if total == 0:
            return self._empty_profile(
                run_id,
                expected_records_count,
                resolved_dataset,
                manifest_expected_records=manifest_expected_records,
                is_partial_transfer=is_partial_transfer,
            )

        df = pd.DataFrame(records)

        rules = DATASET_RULES.get(
            resolved_dataset,
            {},
        )

        baseline = self._get_baseline(
            resolved_dataset,
            requested_dataset_name=requested_dataset_name,
        )

        # =============================================================
        # 1. COMPLETENESS
        # =============================================================

        completeness_observations: List[str] = []

        column_null_rates: Dict[str, float] = {}

        null_rate_inflation: Dict[str, float] = {}

        # Resolve selected expected record count without inferring partial mode
        # from low observed counts.
        expected, manifest_expected, partial_transfer = self._resolve_expected_counts(
            observed_count=total,
            expected_records_count=expected_records_count,
            manifest_expected_records=manifest_expected_records,
            is_partial_transfer=is_partial_transfer,
        )

        volume_completeness = (
            min(
                100.0,
                (total / expected) * 100.0,
            )
            if expected > 0
            else 100.0
        )

        missing_records = max(
            0,
            expected - total,
        )

        if missing_records:
            completeness_observations.append(
                f"Volume deficit: {missing_records} records missing "
                f"({100.0 - volume_completeness:.2f}% deficit)."
            )

        baseline_nulls = baseline.get(
            "null_rates_pct",
            {},
        )

        configured_required = rules.get(
            "required_fields",
            [],
        )

        # Calculate null percentage for every available column.
        for column in df.columns:

            null_pct = round(
                float(df[column].isna().mean() * 100.0),
                4,
            )

            column_null_rates[column] = null_pct

            if column in baseline_nulls:

                baseline_pct = float(
                    baseline_nulls[column]
                )

                inflation = round(
                    max(0.0, null_pct - baseline_pct),
                    4,
                )

                null_rate_inflation[column] = inflation

                if inflation > 5.0:
                    completeness_observations.append(
                        f"Significant null inflation in '{column}': "
                        f"+{inflation}% above baseline "
                        f"({null_pct}% vs baseline {baseline_pct}%)."
                    )

        missing_required_fields = [
            field
            for field in configured_required
            if field not in df.columns
        ]

        required_null_defects = 0

        for field in configured_required:

            if field in df.columns:
                required_null_defects += int(
                    df[field].isna().sum()
                )

        if missing_required_fields:
            completeness_observations.append(
                "Required fields missing from dataset: "
                + ", ".join(missing_required_fields)
            )

        if required_null_defects:
            completeness_observations.append(
                f"Required-field null values found: "
                f"{required_null_defects}."
            )

        # Baseline null inflation penalty.
        max_inflation = max(
            null_rate_inflation.values(),
            default=0.0,
        )

        avg_inflation = (
            sum(null_rate_inflation.values())
            / len(null_rate_inflation)
            if null_rate_inflation
            else 0.0
        )

        attribute_penalty = (
            (max_inflation * 0.6)
            + (avg_inflation * 0.4)
        )

        required_field_penalty = (
            (
                required_null_defects
                / max(
                    1,
                    total * len(configured_required),
                )
            ) * 100.0
            if configured_required
            else 0.0
        )

        missing_field_penalty = (
            (
                len(missing_required_fields)
                / max(1, len(configured_required))
            ) * 100.0
            if configured_required
            else 0.0
        )

        completeness_score = max(
            0.0,
            min(
                100.0,
                volume_completeness
                - attribute_penalty
                - (required_field_penalty * 0.5)
                - (missing_field_penalty * 0.5),
            ),
        )

        completeness_defects = (
            missing_records
            + required_null_defects
            + len(missing_required_fields)
        )

        completeness_metrics: Dict[str, Any] = {
            "expected_records_count": expected,
            "selected_expected_records_count": expected,
            "actual_records_count": total,
            "volume_completeness_pct": round(
                volume_completeness,
                2,
            ),
            "missing_records_count": missing_records,
            "required_field_null_count": required_null_defects,
            "missing_required_fields": missing_required_fields,
            "average_null_inflation_pct": round(
                avg_inflation,
                2,
            ),
            "is_partial_transfer": partial_transfer,
        }
        if manifest_expected is not None:
            completeness_metrics["manifest_expected_records"] = manifest_expected

        dim_completeness = DimensionScore(
            dimension_name="Completeness",
            score=round(completeness_score, 2),
            weight=self.DIMENSION_WEIGHTS["Completeness"],
            metrics=completeness_metrics,
            defects_count=completeness_defects,
            passed=completeness_score >= 95.0,
            observations=completeness_observations,
        )

        # =============================================================
        # 2. VALIDITY
        # =============================================================

        validity_observations: List[str] = []

        validity_defects = 0

        validity_metrics: Dict[str, Any] = {}

        # Non-negative numeric fields.
        for field in rules.get(
            "non_negative_fields",
            [],
        ):

            if field not in df.columns:
                continue

            numeric_values = pd.to_numeric(
                df[field],
                errors="coerce",
            )

            invalid_count = int(
                (numeric_values < 0).sum()
            )

            validity_metrics[
                f"negative_{field}_count"
            ] = invalid_count

            if invalid_count:
                validity_defects += invalid_count

                validity_observations.append(
                    f"Negative values found in '{field}': "
                    f"{invalid_count} records."
                )

        # Six-digit pincode validation.
        for field in rules.get(
            "pincode_fields",
            [],
        ):

            if field not in df.columns:
                continue

            values = (
                df[field]
                .dropna()
                .astype(str)
                .str.strip()
            )

            invalid = ~values.str.fullmatch(
                r"\d{6}"
            )

            invalid_count = int(
                invalid.sum()
            )

            validity_metrics[
                f"invalid_{field}_count"
            ] = invalid_count

            if invalid_count:
                validity_defects += invalid_count

                validity_observations.append(
                    f"Invalid six-digit values in '{field}': "
                    f"{invalid_count}."
                )

        # Date validation.
        for field in rules.get(
            "date_fields",
            [],
        ):

            if field not in df.columns:
                continue

            non_null = df[field].dropna()

            parsed = pd.to_datetime(
                non_null,
                errors="coerce",
            )

            invalid_count = int(
                parsed.isna().sum()
            )

            validity_metrics[
                f"invalid_{field}_count"
            ] = invalid_count

            if invalid_count:
                validity_defects += invalid_count

                validity_observations.append(
                    f"Unparseable dates in '{field}': "
                    f"{invalid_count}."
                )

        # Hospital coordinate validation.
        for field in rules.get(
            "coordinate_fields",
            [],
        ):

            if field not in df.columns:
                continue

            invalid_count = 0

            for value in df[field].dropna():

                text_value = str(value).strip()

                if "error" in text_value.lower():
                    invalid_count += 1
                    continue

                match = re.fullmatch(
                    r"\s*(-?\d+(?:\.\d+)?)\s*,\s*"
                    r"(-?\d+(?:\.\d+)?)\s*",
                    text_value,
                )

                if not match:
                    invalid_count += 1
                    continue

                latitude = float(match.group(1))
                longitude = float(match.group(2))

                if not (
                    -90 <= latitude <= 90
                    and -180 <= longitude <= 180
                ):
                    invalid_count += 1

            validity_metrics[
                f"invalid_{field}_count"
            ] = invalid_count

            if invalid_count:
                validity_defects += invalid_count

                validity_observations.append(
                    f"Invalid coordinate values in '{field}': "
                    f"{invalid_count}."
                )

        validity_score = max(
            0.0,
            round(
                100.0 - (validity_defects / total * 100.0),
                2,
            ),
        )

        dim_validity = DimensionScore(
            dimension_name="Validity",
            score=validity_score,
            weight=self.DIMENSION_WEIGHTS["Validity"],
            metrics=validity_metrics,
            defects_count=validity_defects,
            passed=validity_score >= 98.0,
            observations=validity_observations,
        )

        # =============================================================
        # 3. UNIQUENESS
        # =============================================================

        uniqueness_observations: List[str] = []

        identifier_field = self._get_identifier_field(
            df,
            resolved_dataset,
        )

        duplicate_records = 0

        missing_identifiers = 0

        if identifier_field:

            identifiers = df[identifier_field].map(
                _clean_identifier
            )

            missing_identifiers = int(
                identifiers.isna().sum()
            )

            duplicate_records = int(
                identifiers.dropna().duplicated().sum()
            )

            if duplicate_records:
                uniqueness_observations.append(
                    f"Duplicate identifiers found in "
                    f"'{identifier_field}': {duplicate_records}."
                )

            if missing_identifiers:
                uniqueness_observations.append(
                    f"Missing identifiers in "
                    f"'{identifier_field}': {missing_identifiers}."
                )

        else:
            uniqueness_observations.append(
                "No recognised identifier field was found; "
                "identifier uniqueness could not be evaluated."
            )

        uniqueness_defects = (
            duplicate_records + missing_identifiers
        )

        uniqueness_score = (
            max(
                0.0,
                100.0 - (
                    uniqueness_defects / total * 100.0
                ),
            )
            if identifier_field
            else 100.0
        )

        dim_uniqueness = DimensionScore(
            dimension_name="Uniqueness",
            score=round(uniqueness_score, 2),
            weight=self.DIMENSION_WEIGHTS["Uniqueness"],
            metrics={
                "identifier_field": identifier_field,
                "duplicate_records_count": duplicate_records,
                "missing_identifiers_count": missing_identifiers,
                "identifier_check_available": (
                    identifier_field is not None
                ),
            },
            defects_count=uniqueness_defects,
            passed=(
                identifier_field is not None
                and uniqueness_defects == 0
            ),
            observations=uniqueness_observations,
        )

        # =============================================================
        # 4. DISTRIBUTION
        # =============================================================

        distribution_observations: List[str] = []

        distribution_metrics: Dict[str, Any] = {}

        distribution_defects = 0

        distribution_score = 100.0

        # Baseline generator format:
        # {"state": {"unique_count": 36}}
        unique_counts = (
            baseline.get("unique_counts")
            or baseline.get("expected_unique_values", {})
        )

        expected_unique_values = {}

        for field, details in unique_counts.items():

            if isinstance(details, dict):
                value = details.get("unique_count")
            else:
                value = details

            if value is not None:

                try:
                    expected_unique_values[field] = int(value)

                except (TypeError, ValueError):
                    continue

        for field in rules.get(
            "distribution_fields",
            [],
        ):

            if field not in df.columns:
                continue

            unique_count = int(
                df[field].nunique(dropna=True)
            )

            distribution_metrics[
                f"{field}_unique_count"
            ] = unique_count

            # A small profiling batch must not be compared against the
            # full-source categorical cardinality baseline. For example,
            # a clean 20-row sample can legitimately contain only one or
            # two districts even when the complete source contains hundreds.
            # Keep the observed cardinality metric, but defer scoring until
            # the sample is large enough for a meaningful comparison.
            if (
                field in expected_unique_values
                and len(df) >= NUMERIC_DISTRIBUTION_MIN_SAMPLE_SIZE
            ):

                expected_unique = int(
                    expected_unique_values[field]
                )

                if expected_unique > 0:

                    coverage = min(
                        100.0,
                        unique_count / expected_unique * 100.0,
                    )

                    distribution_metrics[
                        f"{field}_coverage_pct"
                    ] = round(coverage, 2)

                    if coverage < 90.0:

                        distribution_defects += 1

                        distribution_score = min(
                            distribution_score,
                            coverage,
                        )

                        distribution_observations.append(
                            f"Category coverage for '{field}' is "
                            f"{coverage:.2f}% "
                            f"({unique_count} observed; "
                            f"{expected_unique} expected)."
                        )

        # Numeric distribution comparison against the approved baseline.
        numeric_summary: Dict[str, Any] = {}
        numeric_comparisons: Dict[str, Any] = {}

        baseline_numeric_stats = baseline.get(
            "numeric_stats",
            {},
        )

        configured_numeric_fields = rules.get(
            "numeric_distribution_fields",
            [],
        )

        for field in configured_numeric_fields:

            if field not in df.columns:
                continue

            converted = pd.to_numeric(
                df[field],
                errors="coerce",
            )

            # Exclude null, invalid and infinite observations.
            finite_values = [
                value
                for value in converted.tolist()
                if _safe_float(value) is not None
            ]

            if not finite_values:
                numeric_summary[field] = {
                    "count": 0,
                    "comparison_available": False,
                }
                numeric_comparisons[field] = {
                    "comparison_available": False,
                    "reason": "No valid numeric observations were available.",
                }
                continue

            series = pd.Series(finite_values, dtype="float64")

            observed_stats = {
                "count": int(series.count()),
                "mean": float(series.mean()),
                "std": float(series.std(ddof=0)),
                "min": float(series.min()),
                "max": float(series.max()),
            }

            numeric_summary[field] = {
                key: (
                    round(value, 4)
                    if isinstance(value, float)
                    else value
                )
                for key, value in observed_stats.items()
            }

            expected_stats = baseline_numeric_stats.get(field)

            if len(finite_values) < NUMERIC_DISTRIBUTION_MIN_SAMPLE_SIZE:
                numeric_comparisons[field] = {
                    "comparison_available": False,
                    "reason": (
                        f"Only {len(finite_values)} valid observations; "
                        f"at least {NUMERIC_DISTRIBUTION_MIN_SAMPLE_SIZE} "
                        "are required for numeric baseline comparison."
                    ),
                    "sample_count": len(finite_values),
                    "minimum_sample_size": NUMERIC_DISTRIBUTION_MIN_SAMPLE_SIZE,
                }
                continue

            if not isinstance(expected_stats, dict):
                numeric_comparisons[field] = {
                    "comparison_available": False,
                    "reason": (
                        "No numeric statistics for this field "
                        "exist in the approved baseline."
                    ),
                }
                continue

            comparison = _compare_numeric_distribution(
                observed_stats,
                expected_stats,
            )
            numeric_comparisons[field] = comparison

            if not comparison.get("comparison_available"):
                continue

            comparison_status = comparison["status"]

            if comparison_status == "SIGNIFICANT_DRIFT":
                distribution_defects += 1
                distribution_score = min(distribution_score, 50.0)
                distribution_observations.append(
                    f"Significant numeric distribution drift "
                    f"detected in '{field}'."
                )

            elif comparison_status == "WARNING":
                distribution_defects += 1
                distribution_score = min(distribution_score, 80.0)
                distribution_observations.append(
                    f"Numeric distribution warning "
                    f"detected in '{field}'."
                )

        distribution_metrics["numeric_summary"] = numeric_summary
        distribution_metrics["numeric_comparisons"] = numeric_comparisons

        numeric_baseline_available = any(
            result.get("comparison_available", False)
            for result in numeric_comparisons.values()
        )

        distribution_metrics[
            "baseline_comparison_available"
        ] = bool(
            expected_unique_values or numeric_baseline_available
        )

        if not expected_unique_values and not numeric_baseline_available:
            distribution_observations.append(
                "No trusted distribution baseline comparison was available; "
                "distribution statistics are reported for monitoring only."
            )

        dim_distribution = DimensionScore(
            dimension_name="Distribution",
            score=round(distribution_score, 2),
            weight=self.DIMENSION_WEIGHTS["Distribution"],
            metrics=distribution_metrics,
            defects_count=distribution_defects,
            passed=distribution_score >= 90.0,
            observations=distribution_observations,
        )

        # =============================================================
        # 5. COMPOSITE DATA QUALITY INDEX
        # =============================================================

        dimensions = {
            "Completeness": dim_completeness,
            "Validity": dim_validity,
            "Uniqueness": dim_uniqueness,
            "Distribution": dim_distribution,
        }

        dqi = round(
            sum(
                dimension.score * dimension.weight
                for dimension in dimensions.values()
            ),
            2,
        )

        overall_status = (
            "EXCELLENT"
            if dqi >= 95.0
            else "GOOD"
            if dqi >= 90.0
            else "DEGRADED"
            if dqi >= 80.0
            else "CRITICAL"
        )

        total_defects = sum(
            dimension.defects_count
            for dimension in dimensions.values()
        )

        # =============================================================
        # 6. CAPACITY AND DATASET METRICS
        # =============================================================

        capacity_metrics: Dict[str, Any] = {
            "dataset_name": resolved_dataset,
            "identifier_field": identifier_field,
        }

        # Hospital capacity metrics.
        for field in [
            "beds",
            "doctors",
        ]:

            if field in df.columns:

                capacity_metrics[
                    f"total_{field}"
                ] = float(
                    pd.to_numeric(
                        df[field],
                        errors="coerce",
                    )
                    .fillna(0)
                    .sum()
                )

        if "district" in df.columns:

            capacity_metrics[
                "unique_districts_count"
            ] = int(
                df["district"].nunique(dropna=True)
            )

        if "state" in df.columns:

            capacity_metrics[
                "unique_states_count"
            ] = int(
                df["state"].nunique(dropna=True)
            )

        # =============================================================
        # 7. FINAL PROFILE
        # =============================================================

        summary: Dict[str, Any] = {
            "dqi": dqi,
            "overall_status": overall_status,
            "dataset_name": resolved_dataset,
            "total_defects_count": total_defects,
            "baseline_available": bool(baseline),
            "baseline_approval_status": (
                baseline.get("approval_status")
                if baseline
                else "UNAVAILABLE"
            ),
            "baseline_version": (
                baseline.get("baseline_version")
                if baseline
                else None
            ),
            "expected_records_count": expected,
            "selected_expected_records_count": expected,
            "expected_records_count_supplied": (
                expected_records_count is not None
            ),
            "is_partial_transfer": partial_transfer,
            "volume_completeness_pct": round(volume_completeness, 2),
            "missing_records_count": missing_records,
            "identifier_field": identifier_field,
        }
        if manifest_expected is not None:
            summary["manifest_expected_records"] = manifest_expected

        return DataQualityProfile(
            run_id=run_id,
            evaluated_records_count=total,
            data_quality_index=dqi,
            dimension_scores=dimensions,
            column_null_rates=column_null_rates,
            null_rate_inflation=null_rate_inflation,
            capacity_metrics=capacity_metrics,
            summary=summary,
        )


    # -----------------------------------------------------------------
    # MEMORY-CONSCIOUS BATCH PROFILING
    # -----------------------------------------------------------------

    def profile_batches(
        self,
        run_id: str,
        batches,
        expected_records_count: Optional[int] = None,
        dataset_name: Optional[str] = None,
        manifest_expected_records: Optional[int] = None,
        is_partial_transfer: Optional[bool] = None,
        baseline_dataset_name: Optional[str] = None,
    ) -> DataQualityProfile:
        """
        Profile an iterator of record batches without materialising the
        complete dataset in memory.

        Each batch is evaluated with the existing dataset-specific rules.
        Dimension scores and null rates are combined using batch record
        counts. The source expected count is applied once, after all
        persisted records have been evaluated.

        `batches` must yield lists (or other finite iterables) of dict-like
        canonical records.
        """
        from collections import defaultdict

        total_records = 0
        batch_count = 0
        weighted_scores = defaultdict(float)
        weighted_null_rates = defaultdict(float)
        weighted_null_inflation = defaultdict(float)
        dimension_defects = defaultdict(int)
        dimension_observations = defaultdict(list)
        dimension_metrics = defaultdict(dict)
        capacity_totals = defaultdict(float)
        capacity_values = {}
        first_summary = {}
        identifier_field = None

        for batch in batches:
            batch_records = list(batch or [])
            if not batch_records:
                continue

            batch_profile = self.profile_records(
                run_id=run_id,
                records=batch_records,
                expected_records_count=None,
                dataset_name=dataset_name,
                baseline_dataset_name=baseline_dataset_name,
            )
            count = batch_profile.evaluated_records_count
            if count <= 0:
                continue

            total_records += count
            batch_count += 1

            if not first_summary:
                first_summary = dict(batch_profile.summary or {})

            for column, rate in batch_profile.column_null_rates.items():
                weighted_null_rates[column] += float(rate) * count

            for column, rate in batch_profile.null_rate_inflation.items():
                weighted_null_inflation[column] += float(rate) * count

            for name, dimension in batch_profile.dimension_scores.items():
                weighted_scores[name] += float(dimension.score) * count
                dimension_defects[name] += int(dimension.defects_count)
                if len(dimension_observations[name]) < 100:
                    dimension_observations[name].extend(
                        dimension.observations[: max(0, 100 - len(dimension_observations[name]))]
                    )
                # Keep the most recent batch's metric shape, while adding
                # batch-level context separately rather than pretending
                # all metric fields can be summed meaningfully.
                dimension_metrics[name] = dict(dimension.metrics)

            for key, value in batch_profile.capacity_metrics.items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    if key.startswith("total_"):
                        capacity_totals[key] += float(value)
                    else:
                        capacity_values[key] = value
                else:
                    capacity_values[key] = value

            identifier_field = (
                batch_profile.summary.get("identifier_field")
                or identifier_field
            )

        if total_records == 0:
            return self._empty_profile(
                run_id,
                expected_records_count,
                dataset_name,
                manifest_expected_records=manifest_expected_records,
                is_partial_transfer=is_partial_transfer,
            )

        expected, manifest_expected, partial_transfer = self._resolve_expected_counts(
            observed_count=total_records,
            expected_records_count=expected_records_count,
            manifest_expected_records=manifest_expected_records,
            is_partial_transfer=is_partial_transfer,
        )
        missing_records = max(0, expected - total_records)
        volume_completeness = (
            min(100.0, total_records / expected * 100.0)
            if expected > 0 else 100.0
        )

        dimensions = {}
        for name, weight in self.DIMENSION_WEIGHTS.items():
            score = weighted_scores[name] / total_records
            defects = dimension_defects[name]
            metrics = dict(dimension_metrics[name])
            observations = list(dimension_observations[name])

            if name == "Completeness":
                # Batch profiles were evaluated without a volume penalty.
                # Apply the whole-run source-volume penalty exactly once.
                score = max(0.0, min(100.0, score - (100.0 - volume_completeness)))
                if missing_records:
                    observations.insert(
                        0,
                        f"Volume deficit: {missing_records} records missing "
                        f"({100.0 - volume_completeness:.2f}% deficit).",
                    )
                metrics.update({
                    "expected_records_count": expected,
                    "selected_expected_records_count": expected,
                    "actual_records_count": total_records,
                    "volume_completeness_pct": round(volume_completeness, 2),
                    "missing_records_count": missing_records,
                    "batch_count": batch_count,
                    "is_partial_transfer": partial_transfer,
                })
                if manifest_expected is not None:
                    metrics["manifest_expected_records"] = manifest_expected
                defects += missing_records
            else:
                metrics["batch_count"] = batch_count

            dimensions[name] = DimensionScore(
                dimension_name=name,
                score=round(score, 2),
                weight=weight,
                metrics=metrics,
                defects_count=defects,
                passed=(
                    score >= 95.0 if name == "Completeness"
                    else score >= 98.0 if name == "Validity"
                    else score >= 90.0 if name == "Distribution"
                    else defects == 0 and identifier_field is not None
                ),
                observations=observations[:100],
            )

        dqi = round(
            sum(item.score * item.weight for item in dimensions.values()),
            2,
        )
        overall_status = (
            "EXCELLENT" if dqi >= 95.0
            else "GOOD" if dqi >= 90.0
            else "DEGRADED" if dqi >= 80.0
            else "CRITICAL"
        )

        null_rates = {
            key: round(value / total_records, 4)
            for key, value in weighted_null_rates.items()
        }
        null_inflation = {
            key: round(value / total_records, 4)
            for key, value in weighted_null_inflation.items()
        }
        capacity_metrics = dict(capacity_values)
        capacity_metrics.update({
            key: round(value, 4) for key, value in capacity_totals.items()
        })
        capacity_metrics.update({
            "dataset_name": first_summary.get("dataset_name"),
            "identifier_field": identifier_field,
            "batch_count": batch_count,
            "evaluated_records_count": total_records,
        })

        batch_summary: Dict[str, Any] = {
            **first_summary,
            "dqi": dqi,
            "overall_status": overall_status,
            "dataset_name": first_summary.get("dataset_name") or _normalise_dataset_name(dataset_name),
            "expected_records_count": expected,
            "selected_expected_records_count": expected,
            "evaluated_records_count": total_records,
            "missing_records_count": missing_records,
            "volume_completeness_pct": round(volume_completeness, 2),
            "batch_count": batch_count,
            "profiling_mode": "BATCHED",
            "total_defects_count": sum(d.defects_count for d in dimensions.values()),
            "expected_records_count_supplied": expected_records_count is not None,
            "is_partial_transfer": partial_transfer,
            "identifier_field": identifier_field,
        }
        if manifest_expected is not None:
            batch_summary["manifest_expected_records"] = manifest_expected

        return DataQualityProfile(
            run_id=run_id,
            evaluated_records_count=total_records,
            data_quality_index=dqi,
            dimension_scores=dimensions,
            column_null_rates=null_rates,
            null_rate_inflation=null_inflation,
            capacity_metrics=capacity_metrics,
            summary=batch_summary,
        )
