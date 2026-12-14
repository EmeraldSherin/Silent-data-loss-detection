"""
Anomaly Detection for Silent Data Pipeline Failure Detection.

Consumes DataQualityProfile objects produced by quality_checks.py and optional
StageQualityReport objects produced by stage_quality_tracker.py.

Detection methods:
1. Stage-aware quality transition evidence (nullification, duplicate origin, stage losses).
2. Rule-based quality evidence & dataset-specific baseline null-rate comparisons.
3. Isolation Forest using clean historical quality profiles (when min history is met).

Scoring policy:
- Anomaly score is a heuristic severity score in [0.0, 100.0] (NOT a calibrated probability).
- Derived proportionally from defect magnitude/affected-record ratio, stage severity,
  multi-defect compounding, and optional ML confirmation so distinct severities produce
  distinct non-saturated scores while clean baseline runs score 0.0.
- Pre-existing source quirks (baseline source nulls, partial-slice geographic coverage,
  or pre-existing formatting issues with zero new stage defects) are reported separately
  in `pre_existing_issues` and do not cause false-positive anomalies on clean runs.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import math
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    from sklearn.ensemble import IsolationForest
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler
    SKLEARN_AVAILABLE = True
except ImportError:
    IsolationForest = None
    StandardScaler = None
    Pipeline = None
    SKLEARN_AVAILABLE = False


MIN_HISTORY_FOR_ML = 30


def _to_dict(value: Any) -> Dict[str, Any]:
    """Convert dataclasses, Pydantic models, or dictionaries into dictionaries."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    if hasattr(value, "to_dict"):
        return value.to_dict()
    if hasattr(value, "model_dump"):
        return value.model_dump()
    if hasattr(value, "dict"):
        return value.dict()
    return {}


def _safe_float(value: Any, default: Optional[float] = None) -> Optional[float]:
    try:
        number = float(value)
        if math.isfinite(number):
            return number
    except (TypeError, ValueError):
        pass
    return default


@dataclass
class AnomalyResult:
    run_id: str
    dataset_name: Optional[str]
    status: str
    is_anomaly: bool
    anomaly_score: float
    detection_methods: List[str]
    evidence: List[str]
    metrics: Dict[str, Any]
    ml_result: Dict[str, Any]
    pre_existing_issues: List[str] = field(default_factory=list)
    stage_attribution: Dict[str, Any] = field(default_factory=dict)
    score_breakdown: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class AnomalyDetector:
    """
    Hybrid anomaly detector operating on quality profiles and stage-aware reports.

    Usage:
        detector = AnomalyDetector()

        result = detector.detect(
            profile=current_profile,
            historical_profiles=previous_profiles,
            stage_quality_report=stage_report,
        )
    """

    def __init__(
        self,
        min_history_for_ml: int = MIN_HISTORY_FOR_ML,
        contamination: float = 0.05,
        random_state: int = 42,
    ):
        if min_history_for_ml < 2:
            raise ValueError("min_history_for_ml must be at least 2.")

        if not 0.0 < contamination <= 0.5:
            raise ValueError("contamination must be between 0 and 0.5.")

        self.min_history_for_ml = min_history_for_ml
        self.contamination = contamination
        self.random_state = random_state

    # ---------------------------------------------------------
    # PROFILE NORMALIZATION
    # ---------------------------------------------------------

    def _extract_features(
        self,
        profile: Any,
        stage_data: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, float]:
        data = _to_dict(profile)

        dimensions = data.get("dimension_scores") or {}
        completeness = _to_dict(dimensions.get("Completeness", {}))
        validity = _to_dict(dimensions.get("Validity", {}))
        uniqueness = _to_dict(dimensions.get("Uniqueness", {}))
        distribution = _to_dict(dimensions.get("Distribution", {}))

        completeness_metrics = completeness.get("metrics") or {}

        null_inflation = data.get("null_rate_inflation") or {}
        numeric_inflation = [
            value
            for value in (_safe_float(v) for v in null_inflation.values())
            if value is not None
        ]

        def score(dimension: Dict[str, Any]) -> float:
            val = _safe_float(dimension.get("score"), 100.0)
            return float(val if val is not None else 100.0)

        def defects(dimension: Dict[str, Any]) -> float:
            val = _safe_float(dimension.get("defects_count"), 0.0)
            return float(val if val is not None else 0.0)

        volume = float(
            _safe_float(completeness_metrics.get("volume_completeness_pct"), 100.0)
            or 100.0
        )

        # Stage-aware metrics default safely to 0.0 when stage report is absent
        st = stage_data or {}
        source_count = float(
            _safe_float(st.get("source_unique_count"), 0.0)
            or _safe_float(data.get("evaluated_records_count"), 0.0)
            or 0.0
        )
        new_nulls = float(_safe_float(st.get("newly_introduced_nullifications_total"), 0.0) or 0.0)
        new_dups = float(_safe_float(st.get("newly_introduced_duplicates_total"), 0.0) or 0.0)
        silent_loss = float(_safe_float(st.get("silent_loss_count"), 0.0) or 0.0)
        quarantined = float(len(st.get("rejected_at_validation_ids") or []))

        return {
            "dqi": float(_safe_float(data.get("data_quality_index"), 100.0) or 100.0),
            "record_count": float(_safe_float(data.get("evaluated_records_count"), 0.0) or 0.0),
            "completeness_score": score(completeness),
            "validity_score": score(validity),
            "uniqueness_score": score(uniqueness),
            "distribution_score": score(distribution),
            "completeness_defects": defects(completeness),
            "validity_defects": defects(validity),
            "uniqueness_defects": defects(uniqueness),
            "distribution_defects": defects(distribution),
            "volume_completeness_pct": volume,
            "max_null_inflation_pct": max(numeric_inflation, default=0.0),
            "total_null_inflation_pct": sum(numeric_inflation),
            "source_unique_count": source_count,
            "new_nullifications_count": new_nulls,
            "new_duplicates_count": new_dups,
            "silent_loss_count": silent_loss,
            "quarantined_count": quarantined,
        }

    # ---------------------------------------------------------
    # STAGE-AWARE & RULE-BASED EVIDENCE EXTRACTION
    # ---------------------------------------------------------

    def _collect_evidence(
        self,
        profile: Any,
        features: Dict[str, float],
        stage_data: Optional[Dict[str, Any]],
    ) -> Tuple[List[str], List[str], Dict[str, Any], Dict[str, float]]:
        """
        Separate actionable anomaly `evidence` from `pre_existing_issues` and
        compute normalized defect ratios for heuristic severity scoring.
        """
        evidence: List[str] = []
        pre_existing: List[str] = []

        data = _to_dict(profile)
        summary = data.get("summary") or {}
        is_partial_transfer = bool(summary.get("is_partial_transfer", False))
        dimensions = data.get("dimension_scores") or {}

        has_stage_report = bool(stage_data)

        # Ratio dictionary fed into the heuristic severity scorer
        ratios: Dict[str, float] = {
            "loss_ratio": 0.0,
            "null_ratio": 0.0,
            "dup_ratio": 0.0,
            "validation_ratio": 0.0,
            "stage_loss_weight": 0.0,
            "has_preexisting_only_rule": 0.0,
        }

        stage_attribution: Dict[str, Any] = {
            "stage_tracking_available": has_stage_report,
        }

        if has_stage_report and stage_data is not None:
            source_count = max(1, int(stage_data.get("source_unique_count") or features["record_count"] or 1))
            pre_nulls_total = int(stage_data.get("pre_existing_source_nulls_total") or 0)
            pre_nulls_by_field = stage_data.get("pre_existing_source_nulls_by_field") or {}
            src_dups = int(stage_data.get("source_duplicates_extra_count") or 0)

            new_nulls_total = int(stage_data.get("newly_introduced_nullifications_total") or 0)
            new_null_records = len(stage_data.get("new_nullified_record_ids") or [])
            new_null_by_stage = stage_data.get("newly_introduced_nullifications_by_stage") or {}
            new_null_by_field = stage_data.get("newly_introduced_nullifications_by_field") or {}

            new_dups_total = int(stage_data.get("newly_introduced_duplicates_total") or 0)
            new_dups_by_stage = stage_data.get("newly_introduced_duplicates_by_stage") or {}

            missing_extract = len(stage_data.get("missing_after_extraction_ids") or [])
            dropped_transform = len(stage_data.get("dropped_during_transformation_ids") or [])
            unexplained_val_drop = len(stage_data.get("unexplained_validation_drop_ids") or [])
            sent_not_ack = len(stage_data.get("sent_but_not_acknowledged_ids") or [])
            ack_not_persisted = len(stage_data.get("acknowledged_but_not_persisted_ids") or [])
            silent_loss_count = int(stage_data.get("silent_loss_count") or 0)

            quarantined_ids = stage_data.get("rejected_at_validation_ids") or []
            quarantined_count = len(quarantined_ids)
            unexpected_by_stage = stage_data.get("unexpected_records_by_stage") or {}
            unexpected_count = sum(len(v) for v in unexpected_by_stage.values())

            stage_attribution.update({
                "pre_existing_source_nulls_total": pre_nulls_total,
                "pre_existing_source_nulls_by_field": pre_nulls_by_field,
                "source_duplicates_extra_count": src_dups,
                "newly_introduced_nullifications_total": new_nulls_total,
                "newly_introduced_nullifications_by_stage": new_null_by_stage,
                "newly_introduced_nullifications_by_field": new_null_by_field,
                "newly_introduced_duplicates_total": new_dups_total,
                "newly_introduced_duplicates_by_stage": new_dups_by_stage,
                "missing_after_extraction_count": missing_extract,
                "dropped_during_transformation_count": dropped_transform,
                "rejected_at_validation_count": quarantined_count,
                "unexplained_validation_drop_count": unexplained_val_drop,
                "sent_but_not_acknowledged_count": sent_not_ack,
                "acknowledged_but_not_persisted_count": ack_not_persisted,
                "silent_loss_count": silent_loss_count,
                "unexpected_records_count": unexpected_count,
            })

            # Separate pre-existing source issues (never flagged as new defects)
            if pre_nulls_total > 0:
                pre_existing.append(
                    f"Pre-existing source nulls present (not newly introduced): "
                    f"{pre_nulls_total} cell(s) across {pre_nulls_by_field}."
                )
            if src_dups > 0:
                pre_existing.append(
                    f"Pre-existing source duplicate occurrences present: {src_dups}."
                )

            # Actionable stage-level losses
            if missing_extract > 0:
                evidence.append(
                    f"Extraction record loss: {missing_extract} record(s) missing after extraction."
                )
            if dropped_transform > 0:
                evidence.append(
                    f"Transformation mapping loss: {dropped_transform} record(s) dropped during transformation."
                )
            if unexplained_val_drop > 0:
                evidence.append(
                    f"Unexplained validation drop: {unexplained_val_drop} record(s) disappeared without quarantine."
                )
            if sent_not_ack > 0:
                evidence.append(
                    f"Network transport loss: {sent_not_ack} record(s) sent but not acknowledged."
                )
            if ack_not_persisted > 0:
                evidence.append(
                    f"Destination persistence failure: {ack_not_persisted} record(s) acknowledged but not persisted."
                )

            if silent_loss_count > 0:
                ratios["loss_ratio"] = min(1.0, silent_loss_count / source_count)
                if ack_not_persisted > 0:
                    ratios["stage_loss_weight"] = 15.0
                elif sent_not_ack > 0:
                    ratios["stage_loss_weight"] = 13.0
                elif dropped_transform > 0:
                    ratios["stage_loss_weight"] = 12.0
                else:
                    ratios["stage_loss_weight"] = 10.0

            # Newly introduced nullifications
            if new_nulls_total > 0:
                evidence.append(
                    f"Newly introduced attribute nullification: {new_nulls_total} null transition(s) "
                    f"affecting {new_null_records} record(s) (by stage: {new_null_by_stage}, "
                    f"by field: {new_null_by_field})."
                )
                ratios["null_ratio"] = min(1.0, new_null_records / source_count)

            # Newly introduced duplicates (post-source)
            if new_dups_total > 0:
                evidence.append(
                    f"Newly introduced duplicate deliveries/records: {new_dups_total} extra occurrence(s) "
                    f"(by stage: {new_dups_by_stage})."
                )
                ratios["dup_ratio"] = min(1.0, new_dups_total / source_count)

            # Intentionally quarantined validation rejections (separate from silent loss)
            if quarantined_count > 0:
                evidence.append(
                    f"Validation quarantine: {quarantined_count} record(s) intentionally rejected at VALIDATED."
                )
                ratios["validation_ratio"] = min(1.0, quarantined_count / source_count)

            if unexpected_count > 0:
                evidence.append(
                    f"Unexpected records introduced during pipeline stages: {unexpected_count}."
                )

        # Profile-level checks (distinguishing pre-existing baseline quirks when stage evidence is clean)
        if not has_stage_report and features["volume_completeness_pct"] < 100.0:
            missing_pct = max(0.0, 100.0 - features["volume_completeness_pct"])
            evidence.append(
                f"Record-volume completeness is {features['volume_completeness_pct']:.2f}% "
                f"({missing_pct:.2f}% below expected volume)."
            )
            ratios["loss_ratio"] = min(1.0, missing_pct / 100.0)
            ratios["stage_loss_weight"] = 10.0

        # Baseline null-rate inflation (>5%): only treated as new defect if stage tracking
        # wasn't supplied OR stage tracking confirmed new nullifications.
        if features["max_null_inflation_pct"] > 5.0:
            if not has_stage_report or ratios["null_ratio"] > 0.0:
                evidence.append(
                    "Attribute null-rate inflation exceeds 5 percentage points: "
                    f"{features['max_null_inflation_pct']:.2f}%."
                )
                if not has_stage_report:
                    ratios["null_ratio"] = min(1.0, features["max_null_inflation_pct"] / 100.0)
            else:
                pre_existing.append(
                    f"Sample null-rate variance vs baseline ({features['max_null_inflation_pct']:.2f}%) "
                    "reflects pre-existing source nulls (0 new nullifications introduced)."
                )

        # Dimension & observation triage
        for name, dimension_value in dimensions.items():
            dimension = _to_dict(dimension_value)
            dim_metrics = dimension.get("metrics") or {}
            dim_passed = dimension.get("passed")
            observations = [o for o in dimension.get("observations", []) if isinstance(o, str)]

            # Partial-transfer slice distribution context should not trigger false positives
            if name == "Distribution" and is_partial_transfer:
                if dim_passed is False or observations:
                    pre_existing.append(
                        "Partial-transfer slice distribution metrics differ from full-dataset baseline (expected for subset)."
                    )
                    for obs in observations:
                        pre_existing.append(obs)
                continue

            # Validity: separate pre-existing source float-pincode formatting from genuine runtime defects
            if name == "Validity" and dim_passed is False:
                has_genuine_validity_defect = any(
                    int(dim_metrics.get(k, 0) or 0) > 0
                    for k in dim_metrics
                    if k != "invalid_pincode_count"
                    and (k.startswith("negative_") or k.startswith("invalid_"))
                )
                only_pincode_quirk = (
                    not has_genuine_validity_defect
                    and int(dim_metrics.get("invalid_pincode_count", 0) or 0) > 0
                )
                if only_pincode_quirk and (
                    not has_stage_report or ratios["validation_ratio"] == 0.0
                ):
                    pre_existing.append(
                        "Pre-existing source formatting quirk in 'pincode' (no validation rejections or new defects)."
                    )
                    for obs in observations:
                        pre_existing.append(obs)
                    continue

            if dim_passed is False:
                # When stage tracking is available and already explained Completeness via quarantine/loss,
                # record dimension status without double-counting into false positives.
                if name == "Completeness" and has_stage_report and ratios["loss_ratio"] == 0.0 and ratios["null_ratio"] == 0.0 and ratios["validation_ratio"] > 0.0:
                    evidence.append("Completeness dimension impacted by validation quarantine rejections.")
                elif name == "Completeness" and has_stage_report and ratios["loss_ratio"] == 0.0 and ratios["null_ratio"] == 0.0 and ratios["validation_ratio"] == 0.0:
                    # Completeness passed/clean in stage terms
                    pass
                else:
                    evidence.append(f"{name} quality dimension failed.")
                    if name == "Validity" and not has_stage_report and features["record_count"] > 0:
                        val_defects = float(dimension.get("defects_count") or 0.0)
                        ratios["validation_ratio"] = max(
                            ratios["validation_ratio"],
                            min(1.0, val_defects / max(1.0, features["record_count"])),
                        )

            for obs in observations:
                if has_stage_report and ratios["null_ratio"] == 0.0 and "null inflation" in obs.lower():
                    pre_existing.append(obs)
                elif has_stage_report and ratios["loss_ratio"] == 0.0 and ratios["validation_ratio"] > 0.0 and "volume deficit" in obs.lower():
                    # Volume deficit explained entirely by validation quarantine
                    continue
                else:
                    evidence.append(obs)

        distribution = _to_dict(dimensions.get("Distribution", {}))
        distribution_metrics = distribution.get("metrics") or {}
        for key, value in distribution_metrics.items():
            if isinstance(value, dict):
                status = str(value.get("status", "")).upper()
                if status in ("WARNING", "SIGNIFICANT_DRIFT", "CRITICAL"):
                    msg = f"Distribution drift detected in '{key}': {status}."
                    if is_partial_transfer:
                        pre_existing.append(msg)
                    else:
                        evidence.append(msg)

        if evidence and all(
            v == 0.0
            for k, v in ratios.items()
            if k in ("loss_ratio", "null_ratio", "dup_ratio", "validation_ratio")
        ):
            ratios["has_preexisting_only_rule"] = 1.0

        return (
            list(dict.fromkeys(evidence)),
            list(dict.fromkeys(pre_existing)),
            stage_attribution,
            ratios,
        )

    # ---------------------------------------------------------
    # HEURISTIC SEVERITY SCORING (0 - 100, NON-SATURATING)
    # ---------------------------------------------------------

    @staticmethod
    def _compute_severity_score(
        features: Dict[str, float],
        ratios: Dict[str, float],
        ml_is_anomaly: bool,
    ) -> Tuple[float, Dict[str, Any]]:
        """
        Compute a bounded heuristic severity score in [0.0, 100.0].

        Note: This is a deterministic composite severity score (NOT a calibrated probability).
        Components:
        - loss_score (0..55): 40 * sqrt(loss_ratio) + stage_loss_weight (10..15)
        - null_score (0..35): 25 * sqrt(null_ratio) + 10.0 when new nullifications occur
        - duplicate_score (0..30): 20 * sqrt(dup_ratio) + 10.0 when new duplicates occur
        - validation_score (0..28): 20 * sqrt(validation_ratio) + 8.0 when records quarantined
        - ml_score (0 or 12): +12.0 when Isolation Forest executes and flags anomaly
        """
        if features["record_count"] == 0:
            breakdown = {
                "loss_score": 55.0,
                "null_score": 0.0,
                "duplicate_score": 0.0,
                "validation_score": 0.0,
                "ml_score": 12.0 if ml_is_anomaly else 0.0,
                "empty_dataset_override": 100.0,
                "note": "Heuristic severity score (not a calibrated probability).",
            }
            return 100.0, breakdown

        loss_ratio = max(0.0, min(1.0, ratios["loss_ratio"]))
        null_ratio = max(0.0, min(1.0, ratios["null_ratio"]))
        dup_ratio = max(0.0, min(1.0, ratios["dup_ratio"]))
        val_ratio = max(0.0, min(1.0, ratios["validation_ratio"]))

        loss_score = (
            (40.0 * math.sqrt(loss_ratio)) + ratios.get("stage_loss_weight", 10.0)
            if loss_ratio > 0.0
            else 0.0
        )
        null_score = (25.0 * math.sqrt(null_ratio)) + 10.0 if null_ratio > 0.0 else 0.0
        dup_score = (20.0 * math.sqrt(dup_ratio)) + 10.0 if dup_ratio > 0.0 else 0.0
        val_score = (20.0 * math.sqrt(val_ratio)) + 8.0 if val_ratio > 0.0 else 0.0
        other_rule_score = 10.0 if ratios.get("has_preexisting_only_rule", 0.0) > 0.0 else 0.0
        ml_score = 12.0 if ml_is_anomaly else 0.0

        raw_total = loss_score + null_score + dup_score + val_score + other_rule_score + ml_score
        bounded_score = round(min(100.0, max(0.0, raw_total)), 2)

        breakdown = {
            "loss_score": round(loss_score, 2),
            "null_score": round(null_score, 2),
            "duplicate_score": round(dup_score, 2),
            "validation_score": round(val_score, 2),
            "other_rule_score": round(other_rule_score, 2),
            "ml_score": round(ml_score, 2),
            "raw_total": round(raw_total, 2),
            "bounded_score": bounded_score,
            "note": "Heuristic severity score in [0, 100] (not a calibrated probability).",
        }
        return bounded_score, breakdown

    # ---------------------------------------------------------
    # ISOLATION FOREST
    # ---------------------------------------------------------

    def _run_isolation_forest(
        self,
        current_features: Dict[str, float],
        historical_profiles: Optional[Sequence[Any]],
    ) -> Dict[str, Any]:

        history = list(historical_profiles or [])

        if not SKLEARN_AVAILABLE:
            return {
                "available": False,
                "is_anomaly": None,
                "reason": "scikit-learn is not installed.",
            }

        if len(history) < self.min_history_for_ml:
            return {
                "available": False,
                "is_anomaly": None,
                "history_count": len(history),
                "required_history": self.min_history_for_ml,
                "reason": "Insufficient historical profiles.",
            }

        historical_features = [
            self._extract_features(item) for item in history
        ]

        feature_names = list(current_features.keys())
        training_data = [
            [row[name] for name in feature_names] for row in historical_features
        ]
        current_row = [current_features[name] for name in feature_names]

        model = Pipeline([
            ("scaler", StandardScaler()),
            (
                "isolation_forest",
                IsolationForest(
                    n_estimators=150,
                    contamination=self.contamination,
                    random_state=self.random_state,
                ),
            ),
        ])

        model.fit(training_data)

        prediction = int(model.predict([current_row])[0])
        decision_score = float(model.decision_function([current_row])[0])

        return {
            "available": True,
            "is_anomaly": prediction == -1,
            "prediction": prediction,
            "decision_score": round(decision_score, 6),
            "history_count": len(history),
            "algorithm": "IsolationForest",
        }

    # ---------------------------------------------------------
    # MAIN DETECTION
    # ---------------------------------------------------------

    def detect(
        self,
        profile: Any,
        historical_profiles: Optional[Sequence[Any]] = None,
        stage_quality_report: Optional[Any] = None,
    ) -> AnomalyResult:

        data = _to_dict(profile)
        stage_data = _to_dict(stage_quality_report) if stage_quality_report is not None else None

        run_id = str(data.get("run_id", "UNKNOWN"))
        summary = data.get("summary") or {}

        dataset_name = summary.get("dataset_name") or data.get("dataset_name")

        features = self._extract_features(profile, stage_data=stage_data)

        evidence, pre_existing_issues, stage_attribution, ratios = self._collect_evidence(
            profile=profile,
            features=features,
            stage_data=stage_data,
        )

        ml_result = self._run_isolation_forest(
            features,
            historical_profiles,
        )
        ml_is_anomaly = bool(ml_result.get("available") and ml_result.get("is_anomaly"))

        methods: List[str] = []

        if stage_data is not None and evidence:
            methods.append("STAGE_AWARE_TRACKING")

        if evidence:
            methods.append("QUALITY_RULES")

        if ratios["null_ratio"] > 0.0 and features["max_null_inflation_pct"] > 5.0:
            methods.append("BASELINE_NULL_RATE_COMPARISON")

        if ratios["loss_ratio"] > 0.0:
            methods.append("VOLUME_COMPLETENESS_CHECK")

        if ratios["dup_ratio"] > 0.0:
            methods.append("CROSS_BATCH_DUPLICATE_CHECK")

        if ratios["validation_ratio"] > 0.0:
            methods.append("VALIDATION_QUARANTINE_CHECK")

        if ml_result.get("available"):
            methods.append("ISOLATION_FOREST")
            if ml_is_anomaly:
                evidence.append(
                    "Isolation Forest identified an unusual combination "
                    "of quality metrics compared with historical runs."
                )

        # Status triage
        if features["record_count"] == 0 or ratios["loss_ratio"] >= 0.50:
            status = "CRITICAL"
        elif (
            ratios["loss_ratio"] > 0.0
            or ratios["null_ratio"] > 0.25
            or features["max_null_inflation_pct"] > 50.0
            or (ml_is_anomaly and bool(evidence))
        ):
            status = "ALERT"
        elif evidence or ml_is_anomaly:
            status = "WARNING"
        else:
            status = "NORMAL"

        score, score_breakdown = self._compute_severity_score(
            features=features,
            ratios=ratios,
            ml_is_anomaly=ml_is_anomaly,
        )

        return AnomalyResult(
            run_id=run_id,
            dataset_name=dataset_name,
            status=status,
            is_anomaly=status != "NORMAL",
            anomaly_score=score,
            detection_methods=list(dict.fromkeys(methods)),
            evidence=evidence,
            metrics=features,
            ml_result=ml_result,
            pre_existing_issues=pre_existing_issues,
            stage_attribution=stage_attribution,
            score_breakdown=score_breakdown,
        )
