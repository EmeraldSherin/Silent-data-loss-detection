
"""
Hybrid Evidence-Based Root Cause Analyzer.

Combines:
1. Deterministic stage-transition rules.
2. Weighted evidence scoring and ranking.
3. Evidence-based confidence classification.
4. Multi-cause diagnosis.

The analyzer identifies observed pipeline failure stages separately from
the probable technical causes behind those failures.

Important:
- A stage discrepancy can be confirmed by telemetry.
- A technical explanation is PROBABLE unless directly established.
- Diagnostic scores are ranking scores, NOT calibrated probabilities.
- Ground-truth experiment labels are never used for diagnosis.
"""

from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from pydantic import BaseModel, Field

from destination.storage import (
    SQLiteDestinationStorage,
    BaseDestinationStorage,
)
from failure_detector.reconciliation import ReconciliationReport


# ---------------------------------------------------------------------
# ENUMS
# ---------------------------------------------------------------------

class RootCauseConfidence(str, Enum):
    CONFIRMED = "CONFIRMED"
    PROBABLE = "PROBABLE"
    POSSIBLE = "POSSIBLE"


# ---------------------------------------------------------------------
# DATA MODELS
# ---------------------------------------------------------------------

class RootCauseHypothesis(BaseModel):
    """A ranked root-cause hypothesis with supporting evidence."""

    cause_code: str

    confidence: RootCauseConfidence

    stage_origin: str

    evidence_summary: str

    # Weighted diagnostic ranking score from 0 to 100.
    # This is not a probability.
    diagnostic_score: float = Field(default=0.0, ge=0.0, le=100.0)

    quantitative_evidence: Dict[str, Any] = Field(default_factory=dict)

    evidence_components: Dict[str, float] = Field(default_factory=dict)

    suggested_remediations: List[str] = Field(default_factory=list)


class RootCauseReport(BaseModel):
    """Comprehensive root cause diagnosis for one pipeline execution."""

    run_id: str

    primary_cause: RootCauseHypothesis

    contributing_factors: List[RootCauseHypothesis] = Field(
        default_factory=list
    )

    # All candidates in descending diagnostic-score order.
    ranked_hypotheses: List[RootCauseHypothesis] = Field(
        default_factory=list
    )

    stage_funnel: Dict[str, int] = Field(default_factory=dict)

    diagnostic_narrative: str

    is_silent_failure: bool = False

    total_detected_causes: int = 0


# ---------------------------------------------------------------------
# HYBRID ROOT CAUSE ANALYZER
# ---------------------------------------------------------------------

class DeterministicRootCauseAnalyzer:
    """
    Hybrid root cause analyzer.

    Deterministic rules identify observed stage discrepancies.

    Weighted evidence scoring ranks the possible explanations using:
    - Rule match strength.
    - Failure magnitude.
    - Stage-transition evidence.
    - Reconciliation corroboration, when available.

    The resulting score is a diagnostic ranking score, not a probability.
    """

    # Evidence weights.
    #
    # Rule match is the most important component because the candidate
    # must first satisfy its corresponding deterministic condition.
    #
    # Magnitude indicates how large the observed discrepancy is.
    #
    # Stage evidence indicates whether the relevant stage transition
    # directly supports the candidate.
    #
    # Reconciliation provides additional corroboration when available.

    EVIDENCE_WEIGHTS = {
        "rule_match": 0.40,
        "magnitude": 0.25,
        "stage_evidence": 0.25,
        "reconciliation": 0.10,
    }

    # Confidence thresholds are design choices, not calibrated statistics.
    CONFIRMED_THRESHOLD = 85.0
    PROBABLE_THRESHOLD = 55.0

    def __init__(
        self,
        storage: Optional[BaseDestinationStorage] = None,
    ):
        self.storage = storage or SQLiteDestinationStorage()

    # -----------------------------------------------------------------
    # MAIN ENTRY POINT
    # -----------------------------------------------------------------

    def analyze_run(
        self,
        run_id: str,
        reconciliation_report: Optional[ReconciliationReport] = None,
        stage_quality_report: Optional[Any] = None,
        geographic_evidence: Optional[Dict[str, Any]] = None,
    ) -> RootCauseReport:
        """
        Analyze one pipeline run and rank all detected root causes.

        Pass the StageQualityReport returned by StageQualityTracker as
        stage_quality_report to enable field-level and duplicate diagnosis.
        Pass geographic_evidence calculated from observed missing stage IDs
        and source geography. Ground-truth experiment labels are never used.
        """

        run = self.storage.get_run(run_id)

        if not run:
            return self._unknown_report(
                run_id=run_id,
                narrative=(
                    f"Run {run_id} could not be found in destination storage. "
                    "Root cause analysis cannot be completed without "
                    "pipeline telemetry."
                ),
            )

        # -------------------------------------------------------------
        # 1. LOAD STAGE TELEMETRY
        # -------------------------------------------------------------

        stage_funnel = self._get_stage_funnel(run)

        expected = stage_funnel["expected"]
        extracted = stage_funnel["extracted"]
        transformed = stage_funnel["transformed"]
        validated = stage_funnel["validated"]
        rejected = stage_funnel["rejected"]
        sent = stage_funnel["sent"]
        received = stage_funnel["received"]
        persisted = stage_funnel["persisted"]
        failed = stage_funnel["failed"]

        # -------------------------------------------------------------
        # 2. LOAD QUARANTINE EVIDENCE
        # -------------------------------------------------------------

        quarantine_breakdown = self._get_quarantine_breakdown(run_id)

        quarantined_count = sum(quarantine_breakdown.values())

        # Use the larger observed count to avoid losing evidence when
        # the run ledger and quarantine table are not perfectly aligned.
        effective_rejected = max(rejected, quarantined_count)

        # -------------------------------------------------------------
        # 3. LOAD RECONCILIATION EVIDENCE
        # -------------------------------------------------------------

        reconciliation_evidence = self._extract_reconciliation_evidence(
            reconciliation_report
        )

        # -------------------------------------------------------------
        # 4. GENERATE CANDIDATES USING DETERMINISTIC RULES
        # -------------------------------------------------------------

        candidates: List[RootCauseHypothesis] = []

        # Geographic concentration in observed extraction loss. This must
        # be computed from stage-ledger missing IDs and source geography,
        # never from experiment ground-truth labels.
        geo = self._object_to_dict(geographic_evidence)
        if geo:
            geo_level = str(geo.get("geography_level") or "").strip()
            geo_value = str(geo.get("geography_value") or "").strip()
            geo_missing = self._safe_count(geo.get("missing_count", 0))
            geo_total = self._safe_count(geo.get("source_total_in_geography", 0))
            complete_dropout = bool(geo.get("complete_geography_dropout", False))
            concentration = geo_missing / geo_total if geo_total > 0 else 0.0
            strong_geo_evidence = (
                (complete_dropout and geo_total > 0)
                or (geo_total >= 3 and concentration >= 0.80)
            )
            if strong_geo_evidence and geo_missing > 0:
                candidates.append(
                    self._build_candidate(
                        cause_code="GEOGRAPHIC_DROPOUT",
                        stage_origin="EXTRACTION",
                        observed_count=geo_missing,
                        reference_count=max(expected, geo_total, 1),
                        evidence_summary=(
                            f"Observed extraction loss is geographically concentrated: "
                            f"{geo_missing} of {geo_total} source record(s) in "
                            f"{geo_level or 'a geographic group'} "
                            f"'{geo_value or 'unknown'}' are missing "
                            f"({concentration * 100:.1f}% of that group). "
                            + (
                                "The entire geographic group is absent from extraction."
                                if complete_dropout else
                                "The concentration exceeds the configured evidence threshold."
                            )
                        ),
                        quantitative_evidence={
                            "geography_level": geo_level,
                            "geography_value": geo_value,
                            "missing_count": geo_missing,
                            "source_total_in_geography": geo_total,
                            "geographic_loss_pct": round(concentration * 100.0, 2),
                            "complete_geography_dropout": complete_dropout,
                            "evidence_source": "observed_stage_ledger_missing_ids_and_source_geography",
                        },
                        rule_match=1.0,
                        stage_evidence=1.0,
                        reconciliation=1.0,
                        confidence_ceiling=RootCauseConfidence.PROBABLE,
                        suggested_remediations=[
                            "Inspect extraction filters and geographic partition predicates.",
                            "Check pagination, batching, and source-query boundaries for the affected region.",
                            "Compare extraction counts by district/state at source and extracted stages.",
                            "Verify geographic values are normalized consistently before filtering.",
                        ],
                    )
                )

        # Extraction discrepancy.
        delta_extract = max(0, expected - extracted)

        if delta_extract > 0 and expected > 0:
            candidates.append(
                self._build_candidate(
                    cause_code="SOURCE_EXTRACTION_TRUNCATION",
                    stage_origin="EXTRACTION",
                    observed_count=delta_extract,
                    reference_count=expected,
                    evidence_summary=(
                        f"Extraction discrepancy detected: {expected} "
                        f"records were expected, but {extracted} were "
                        f"extracted. The observed extraction gap is "
                        f"{delta_extract} records."
                    ),
                    quantitative_evidence={
                        "expected_records": expected,
                        "extracted_records": extracted,
                        "dropped_records": delta_extract,
                        "extraction_loss_pct": self._percentage(
                            delta_extract, expected
                        ),
                    },
                    rule_match=1.0,
                    stage_evidence=1.0,
                    reconciliation=reconciliation_evidence.get(
                        "extraction", 0.0
                    ),
                    confidence_ceiling=RootCauseConfidence.PROBABLE,
                    suggested_remediations=[
                        "Inspect source API pagination and offset handling.",
                        "Check source connector timeout and retry configuration.",
                        "Review upstream extraction logs for incomplete batches.",
                        "Verify source query filters and extraction boundaries.",
                    ],
                )
            )

        # Transformation / mapping discrepancy.
        delta_mapping = max(0, extracted - transformed)

        if delta_mapping > 0 and extracted > 0:
            candidates.append(
                self._build_candidate(
                    cause_code="SCHEMA_MAPPING_MISMATCH",
                    stage_origin="TRANSFORMATION",
                    observed_count=delta_mapping,
                    reference_count=extracted,
                    evidence_summary=(
                        f"Transformation discrepancy detected: "
                        f"{extracted} records entered transformation, "
                        f"but only {transformed} records were transformed. "
                        f"The observed gap is {delta_mapping} records."
                    ),
                    quantitative_evidence={
                        "extracted_records": extracted,
                        "transformed_records": transformed,
                        "dropped_records": delta_mapping,
                        "mapping_loss_pct": self._percentage(
                            delta_mapping, extracted
                        ),
                    },
                    rule_match=1.0,
                    stage_evidence=1.0,
                    reconciliation=reconciliation_evidence.get(
                        "transformation", 0.0
                    ),
                    confidence_ceiling=RootCauseConfidence.PROBABLE,
                    suggested_remediations=[
                        "Inspect schema mapper field mappings.",
                        "Review source-to-canonical schema compatibility.",
                        "Check transformation exception handling.",
                        "Verify whether conversion failures are dropping records.",
                    ],
                )
            )

        # Validation quarantine: distinguish value-level and structural errors
        # only when canonical error types are present in the quarantine ledger.
        if effective_rejected > 0:
            validation_reference = max(transformed, validated + effective_rejected, 1)
            value_error_types = {
                "INVALID_COORDINATES",
                "INVALID_VALUE",
                "NEGATIVE_NUMERIC_VALUE",
                "INVALID_IDENTIFIER",
                "OUT_OF_RANGE",
                "DOMAIN_CONSTRAINT_VIOLATION",
                "INVALID_FORMAT",
                "TYPE_MISMATCH",
            }
            structural_error_types = {
                "MISSING_REQUIRED_FIELD", "MISSING_COLUMN",
                "MISSING_REQUIRED_COLUMN", "UNKNOWN_FIELD",
                "UNEXPECTED_FIELD", "SCHEMA_MISMATCH",
                "STRUCTURAL_SCHEMA_VIOLATION",
            }
            value_counts = {
                key: count for key, count in quarantine_breakdown.items()
                if str(key).strip().upper() in value_error_types
            }
            structural_counts = {
                key: count for key, count in quarantine_breakdown.items()
                if str(key).strip().upper() in structural_error_types
            }
            classified_count = sum(value_counts.values()) + sum(structural_counts.values())
            unknown_count = max(0, effective_rejected - classified_count)

            def add_quarantine_candidate(
                cause_code: str,
                counts: Dict[str, int],
                summary: str,
                remediations: List[str],
            ) -> None:
                count = sum(counts.values())
                if count <= 0:
                    return
                candidates.append(
                    self._build_candidate(
                        cause_code=cause_code,
                        stage_origin="VALIDATION",
                        observed_count=count,
                        reference_count=validation_reference,
                        evidence_summary=summary,
                        quantitative_evidence={
                            "rejected_count": rejected,
                            "quarantine_table_count": quarantined_count,
                            "classified_quarantine_count": count,
                            "error_distribution": counts,
                        },
                        rule_match=1.0,
                        stage_evidence=1.0,
                        reconciliation=reconciliation_evidence.get("validation", 0.0),
                        confidence_ceiling=RootCauseConfidence.CONFIRMED,
                        suggested_remediations=remediations,
                    )
                )

            add_quarantine_candidate(
                "VALUE_VALIDATION_FAILURE",
                value_counts,
                f"{sum(value_counts.values())} quarantined record(s) have canonical value-level validation errors.",
                [
                    "Inspect invalid values, coordinate ranges, and domain constraints.",
                    "Validate source values before transformation and delivery.",
                    "Review whether validation thresholds match the dataset specification.",
                ],
            )
            add_quarantine_candidate(
                "STRUCTURAL_SCHEMA_FAILURE",
                structural_counts,
                f"{sum(structural_counts.values())} quarantined record(s) have canonical structural/schema errors.",
                [
                    "Compare incoming columns and required fields with the target schema.",
                    "Inspect source-to-target field mappings and schema versions.",
                    "Add explicit schema-contract checks before record validation.",
                ],
            )

            if unknown_count > 0 or not (value_counts or structural_counts):
                residual = {
                    key: count for key, count in quarantine_breakdown.items()
                    if key not in value_counts and key not in structural_counts
                }
                generic_count = unknown_count if classified_count else effective_rejected
                if generic_count > 0:
                    candidates.append(
                        self._build_candidate(
                            cause_code="SCHEMA_VALIDATION_QUARANTINE",
                            stage_origin="VALIDATION",
                            observed_count=generic_count,
                            reference_count=validation_reference,
                            evidence_summary=(
                                "Records were rejected or quarantined, but available "
                                "error types do not support a more specific classification."
                            ),
                            quantitative_evidence={
                                "rejected_count": rejected,
                                "quarantine_table_count": quarantined_count,
                                "unclassified_count": generic_count,
                                "error_distribution": residual or quarantine_breakdown,
                            },
                            rule_match=1.0,
                            stage_evidence=1.0,
                            reconciliation=reconciliation_evidence.get("validation", 0.0),
                            confidence_ceiling=RootCauseConfidence.CONFIRMED,
                            suggested_remediations=[
                                "Inspect quarantine records and their error messages.",
                                "Review validation rules and schema contracts.",
                                "Compare rejected records with the accepted dataset specification.",
                            ],
                        )
                    )

        # Transport discrepancy.
        delta_transport = max(0, sent - received)

        if delta_transport > 0 and sent > 0:
            candidates.append(
                self._build_candidate(
                    cause_code="NETWORK_TRANSPORT_DROP",
                    stage_origin="TRANSPORT",
                    observed_count=delta_transport,
                    reference_count=sent,
                    evidence_summary=(
                        f"Transport-stage discrepancy detected: {sent} "
                        f"records were sent, but only {received} were "
                        f"confirmed received. The observed gap is "
                        f"{delta_transport} records."
                    ),
                    quantitative_evidence={
                        "sent_records": sent,
                        "received_records": received,
                        "transport_gap": delta_transport,
                        "transport_loss_pct": self._percentage(
                            delta_transport, sent
                        ),
                    },
                    rule_match=1.0,
                    stage_evidence=1.0,
                    reconciliation=reconciliation_evidence.get(
                        "transport", 0.0
                    ),
                    confidence_ceiling=RootCauseConfidence.PROBABLE,
                    suggested_remediations=[
                        "Inspect transport acknowledgements and delivery logs.",
                        "Review message broker retry and acknowledgement settings.",
                        "Check gateway and proxy payload limits.",
                        "Investigate connection interruptions and timeout events.",
                    ],
                )
            )

        # Persistence discrepancy.
        delta_persistence = max(0, received - persisted)

        if delta_persistence > 0 or failed > 0:
            persistence_reference = max(received, persisted + failed, 1)

            observed_persistence_failure = max(
                delta_persistence,
                failed,
            )

            candidates.append(
                self._build_candidate(
                    cause_code="DESTINATION_PERSISTENCE_FAILURE",
                    stage_origin="PERSISTENCE",
                    observed_count=observed_persistence_failure,
                    reference_count=persistence_reference,
                    evidence_summary=(
                        f"Persistence-stage discrepancy detected: "
                        f"{received} records were received and "
                        f"{persisted} were persisted. "
                        f"The observed received-to-persisted gap is "
                        f"{delta_persistence} records, with "
                        f"{failed} recorded failures."
                    ),
                    quantitative_evidence={
                        "received_records": received,
                        "persisted_records": persisted,
                        "persistence_gap": delta_persistence,
                        "recorded_failures": failed,
                    },
                    rule_match=1.0,
                    stage_evidence=1.0,
                    reconciliation=reconciliation_evidence.get(
                        "persistence", 0.0
                    ),
                    confidence_ceiling=RootCauseConfidence.PROBABLE,
                    suggested_remediations=[
                        "Inspect database write and transaction logs.",
                        "Check database locks and transaction rollback events.",
                        "Verify disk availability and write permissions.",
                        "Review primary key and unique constraint violations.",
                    ],
                )
            )

        # -------------------------------------------------------------
        # 5. ADD FIELD-LEVEL / DUPLICATE / TRANSITION TRACKER EVIDENCE
        # -------------------------------------------------------------

        candidates.extend(
            self._build_tracker_candidates(stage_quality_report)
        )

        # -------------------------------------------------------------
        # 6. IDENTIFY INCONSISTENT TELEMETRY
        # -------------------------------------------------------------

        telemetry_issues = self._find_telemetry_inconsistencies(
            stage_funnel
        )

        if telemetry_issues:
            candidates.append(
                self._build_candidate(
                    cause_code="PIPELINE_TELEMETRY_INCONSISTENCY",
                    stage_origin="MONITORING",
                    observed_count=len(telemetry_issues),
                    reference_count=max(len(stage_funnel), 1),
                    evidence_summary=(
                        "Pipeline stage counters contain inconsistent "
                        "relationships. The diagnosis may be incomplete "
                        "until telemetry is reconciled. Issues: "
                        + "; ".join(telemetry_issues)
                    ),
                    quantitative_evidence={
                        "telemetry_issues": telemetry_issues,
                    },
                    rule_match=1.0,
                    stage_evidence=1.0,
                    reconciliation=0.0,
                    confidence_ceiling=RootCauseConfidence.CONFIRMED,
                    suggested_remediations=[
                        "Audit stage counter updates and transaction boundaries.",
                        "Verify that all stage counters use the same run scope.",
                        "Check whether retries are counted consistently.",
                        "Reconcile stage ledgers with the run summary.",
                    ],
                )
            )

        # -------------------------------------------------------------
        # 6. HANDLE HEALTHY OR UNKNOWN RUNS
        # -------------------------------------------------------------

        if not candidates:
            if self._has_sufficient_telemetry(stage_funnel):
                return self._healthy_report(
                    run_id=run_id,
                    stage_funnel=stage_funnel,
                )

            return self._unknown_report(
                run_id=run_id,
                narrative=(
                    f"Run {run_id} has insufficient stage telemetry to "
                    "establish either a healthy pipeline or a failure. "
                    "No root cause is asserted."
                ),
                stage_funnel=stage_funnel,
            )

        # -------------------------------------------------------------
        # 7. RANK ALL CANDIDATES
        # -------------------------------------------------------------

        candidates.sort(
            key=lambda item: item.diagnostic_score,
            reverse=True,
        )

        primary = candidates[0]
        contributing = candidates[1:]

        # -------------------------------------------------------------
        # 8. IDENTIFY SILENT FAILURE
        # -------------------------------------------------------------

        silent_failure_codes = {
            "SOURCE_EXTRACTION_TRUNCATION",
            "SCHEMA_MAPPING_MISMATCH",
            "NETWORK_TRANSPORT_DROP",
            "DESTINATION_PERSISTENCE_FAILURE",
            "ATTRIBUTE_NULLIFICATION",
            "GEOGRAPHIC_ATTRIBUTE_NULLIFICATION",
            "GEOGRAPHIC_DROPOUT",
            "DUPLICATE_INJECTION",
            "UNEXPLAINED_STAGE_RECORD_LOSS",
        }

        is_silent_failure = any(
            candidate.cause_code in silent_failure_codes
            for candidate in candidates
        )

        # -------------------------------------------------------------
        # 9. BUILD EXPLANATORY NARRATIVE
        # -------------------------------------------------------------

        narrative = self._build_narrative(
            run_id=run_id,
            primary=primary,
            contributing=contributing,
            telemetry_issues=telemetry_issues,
        )

        return RootCauseReport(
            run_id=run_id,
            primary_cause=primary,
            contributing_factors=contributing,
            ranked_hypotheses=candidates,
            stage_funnel=stage_funnel,
            diagnostic_narrative=narrative,
            is_silent_failure=is_silent_failure,
            total_detected_causes=len(candidates),
        )

    # -----------------------------------------------------------------
    # STAGE FUNNEL
    # -----------------------------------------------------------------

    @staticmethod
    def _get_stage_funnel(run: Dict[str, Any]) -> Dict[str, int]:
        """Safely extract integer stage counters."""

        fields = {
            "expected": "expected_records_count",
            "extracted": "extracted_count",
            "transformed": "transformed_count",
            "validated": "validated_count",
            "rejected": "rejected_count",
            "sent": "sent_count",
            "received": "received_count",
            "persisted": "persisted_count",
            "failed": "failed_count",
        }

        result = {}

        for key, field_name in fields.items():
            try:
                result[key] = max(0, int(run.get(field_name, 0) or 0))
            except (TypeError, ValueError):
                result[key] = 0

        return result

    # -----------------------------------------------------------------
    # QUARANTINE EVIDENCE
    # -----------------------------------------------------------------

    def _get_quarantine_breakdown(
        self,
        run_id: str,
    ) -> Dict[str, int]:
        """
        Read quarantine counts grouped by error type.

        The existing quarantine table is used. If quarantine telemetry
        is unavailable, the run-ledger rejected_count remains available.
        """

        try:
            with self.storage._get_connection() as conn:
                rows = conn.execute(
                    """
                    SELECT error_type, COUNT(*) AS cnt
                    FROM quarantined_records
                    WHERE run_id = ?
                    GROUP BY error_type
                    """,
                    (run_id,),
                ).fetchall()

            return {
                str(row["error_type"] or "UNKNOWN"): int(row["cnt"])
                for row in rows
            }

        except Exception:
            # Do not fail the entire RCA because optional breakdown
            # telemetry is unavailable.
            return {}

    # -----------------------------------------------------------------
    # RECONCILIATION EVIDENCE
    # -----------------------------------------------------------------

    @staticmethod
    def _extract_reconciliation_evidence(
        report: Optional[ReconciliationReport],
    ) -> Dict[str, float]:
        """
        Extract optional reconciliation corroboration.

        This method deliberately avoids assuming a specific internal
        ReconciliationReport schema.

        It looks for commonly named boolean indicators or discrepancy
        counts. Missing information contributes zero evidence.
        """

        evidence = {
            "extraction": 0.0,
            "transformation": 0.0,
            "validation": 0.0,
            "transport": 0.0,
            "persistence": 0.0,
        }

        if report is None:
            return evidence

        try:
            if hasattr(report, "model_dump"):
                data = report.model_dump()
            elif hasattr(report, "dict"):
                data = report.dict()
            elif isinstance(report, dict):
                data = report
            else:
                data = vars(report)

        except Exception:
            return evidence

        if not isinstance(data, dict):
            return evidence

        normalized = {
            str(key).lower(): value
            for key, value in data.items()
        }

        aliases = {
            "extraction": (
                "extraction_mismatch",
                "extraction_discrepancy",
                "extraction_loss",
            ),
            "transformation": (
                "transformation_mismatch",
                "mapping_discrepancy",
                "transformation_loss",
            ),
            "validation": (
                "validation_mismatch",
                "validation_discrepancy",
                "quarantine_mismatch",
            ),
            "transport": (
                "transport_mismatch",
                "transport_discrepancy",
                "delivery_mismatch",
            ),
            "persistence": (
                "persistence_mismatch",
                "persistence_discrepancy",
                "storage_mismatch",
            ),
        }

        for stage, keys in aliases.items():
            for key in keys:
                value = normalized.get(key)

                if isinstance(value, bool) and value:
                    evidence[stage] = 1.0
                    break

                if isinstance(value, (int, float)) and value > 0:
                    evidence[stage] = 1.0
                    break

        return evidence

    # -----------------------------------------------------------------
    # STAGE-QUALITY TRACKER EVIDENCE

    @staticmethod
    def _object_to_dict(value: Optional[Any]) -> Dict[str, Any]:
        """Convert a report object or dictionary to a plain dictionary."""
        if value is None:
            return {}
        if isinstance(value, dict):
            return value
        try:
            if hasattr(value, "model_dump"):
                data = value.model_dump()
            elif hasattr(value, "dict"):
                data = value.dict()
            else:
                data = vars(value)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    @staticmethod
    def _safe_count(value: Any) -> int:
        """Convert count-like data to a non-negative integer."""
        try:
            if isinstance(value, (list, tuple, set)):
                return len(value)
            return max(0, int(value or 0))
        except (TypeError, ValueError):
            return 0

    def _build_tracker_candidates(
        self,
        stage_quality_report: Optional[Any],
    ) -> List[RootCauseHypothesis]:
        """
        Use StageQualityReport evidence for field nullification, duplicates,
        and unexplained record loss. The tracker stores null-state changes,
        not raw values, so this method does not infer the technical defect.
        """
        data = self._object_to_dict(stage_quality_report)
        if not data:
            return []

        candidates: List[RootCauseHypothesis] = []

        # 1. Newly introduced non-null -> null field transitions.
        null_total = self._safe_count(
            data.get("newly_introduced_nullifications_total", 0)
        )
        null_by_field = data.get("newly_introduced_nullifications_by_field", {})
        null_by_stage = data.get("newly_introduced_nullifications_by_stage", {})
        if not isinstance(null_by_field, dict):
            null_by_field = {}
        if not isinstance(null_by_stage, dict):
            null_by_stage = {}

        if null_total:
            field_counts = {
                str(k): self._safe_count(v) for k, v in null_by_field.items()
            }
            stage_counts = {
                str(k): self._safe_count(v) for k, v in null_by_stage.items()
            }
            origin = max(stage_counts, key=stage_counts.get) if stage_counts else "UNKNOWN"
            geo_tokens = (
                "latitude", "longitude", "district", "region",
                "state", "postal", "zip", "geocode",
            )
            geo_fields = []
            for field in field_counts:
                normalized_field = field.lower()
                is_geo_field = any(
                    token in normalized_field for token in geo_tokens
                ) or normalized_field in {"lat", "lon"} or (
                    normalized_field.startswith(("lat_", "lon_"))
                    or normalized_field.endswith(("_lat", "_lon"))
                )
                if is_geo_field:
                    geo_fields.append(field)
            cause = (
                "GEOGRAPHIC_ATTRIBUTE_NULLIFICATION"
                if geo_fields else "ATTRIBUTE_NULLIFICATION"
            )
            if geo_fields:
                summary = (
                    f"The tracker observed {null_total} newly introduced "
                    f"nullifications in geographic field(s): {', '.join(geo_fields)}. "
                    "This confirms the field-state change, not its technical cause."
                )
            else:
                summary = (
                    f"The tracker observed {null_total} newly introduced "
                    "non-null-to-null field transitions. Affected fields: "
                    f"{', '.join(field_counts) if field_counts else 'not reported'}."
                )

            candidates.append(
                self._build_candidate(
                    cause_code=cause,
                    stage_origin=origin,
                    observed_count=null_total,
                    reference_count=max(
                        self._safe_count(data.get("source_unique_count", 0)),
                        null_total, 1
                    ),
                    evidence_summary=summary,
                    quantitative_evidence={
                        "new_nullifications": null_total,
                        "nullifications_by_field": field_counts,
                        "nullifications_by_stage": stage_counts,
                        "geographic_fields_affected": geo_fields,
                        "new_nullification_events": data.get(
                            "new_nullification_events", []
                        ),
                    },
                    rule_match=1.0,
                    stage_evidence=1.0,
                    reconciliation=0.0,
                    confidence_ceiling=RootCauseConfidence.CONFIRMED,
                    suggested_remediations=[
                        "Inspect the first stage where each field changed from non-null to null.",
                        "Review transformation defaults, parsing, and field-mapping logic.",
                        "Validate required fields before downstream delivery.",
                        "Check source-to-target schema compatibility.",
                    ],
                )
            )

        # 2. Newly introduced duplicate occurrences.
        duplicate_total = self._safe_count(
            data.get("newly_introduced_duplicates_total", 0)
        )
        duplicate_by_stage = data.get("newly_introduced_duplicates_by_stage", {})
        duplicate_attributions = data.get("duplicate_attributions", {})
        if not isinstance(duplicate_by_stage, dict):
            duplicate_by_stage = {}
        if not isinstance(duplicate_attributions, dict):
            duplicate_attributions = {}

        if duplicate_total:
            stage_counts = {
                str(k): self._safe_count(v) for k, v in duplicate_by_stage.items()
            }
            origin = max(stage_counts, key=stage_counts.get) if stage_counts else "UNKNOWN"
            attribution = {}
            for stage, detail in duplicate_attributions.items():
                if isinstance(detail, dict):
                    attribution[str(stage)] = {
                        "duplicate_category": detail.get("duplicate_category"),
                        "total_extra_occurrences": self._safe_count(
                            detail.get("total_extra_occurrences", 0)
                        ),
                        "record_ids": detail.get("record_ids", []),
                    }

            candidates.append(
                self._build_candidate(
                    cause_code="DUPLICATE_INJECTION",
                    stage_origin=origin,
                    observed_count=duplicate_total,
                    reference_count=max(
                        self._safe_count(data.get("source_unique_count", 0)),
                        duplicate_total, 1
                    ),
                    evidence_summary=(
                        f"The tracker observed {duplicate_total} newly introduced "
                        f"extra duplicate occurrence(s), first attributed to {origin}. "
                        "This identifies where duplicates appeared, not the exact defect."
                    ),
                    quantitative_evidence={
                        "new_duplicate_extra_occurrences": duplicate_total,
                        "duplicates_by_stage": stage_counts,
                        "duplicate_attributions": attribution,
                    },
                    rule_match=1.0,
                    stage_evidence=1.0,
                    reconciliation=0.0,
                    confidence_ceiling=RootCauseConfidence.CONFIRMED,
                    suggested_remediations=[
                        "Inspect join keys and transformation cardinality.",
                        "Check retry and message-redelivery idempotency.",
                        "Review batch merge and upsert behavior.",
                        "Verify unique-key constraints at persistence.",
                    ],
                )
            )

        # 3. Unexplained missing IDs when count-based rules do not localize it.
        silent_loss_count = self._safe_count(data.get("silent_loss_count", 0))
        already_localized = {
            "SOURCE_EXTRACTION_TRUNCATION",
            "SCHEMA_MAPPING_MISMATCH",
            "SCHEMA_VALIDATION_QUARANTINE",
            "NETWORK_TRANSPORT_DROP",
            "DESTINATION_PERSISTENCE_FAILURE",
        }
        if silent_loss_count and not any(
            item.cause_code in already_localized for item in candidates
        ):
            candidates.append(
                self._build_candidate(
                    cause_code="UNEXPLAINED_STAGE_RECORD_LOSS",
                    stage_origin="STAGE_TRANSITION",
                    observed_count=silent_loss_count,
                    reference_count=max(
                        self._safe_count(data.get("source_unique_count", 0)),
                        silent_loss_count, 1
                    ),
                    evidence_summary=(
                        f"The tracker identified {silent_loss_count} record(s) "
                        "missing across observed stage transitions, but the "
                        "available counters do not localize a specific stage."
                    ),
                    quantitative_evidence={
                        "silent_loss_count": silent_loss_count,
                        "silent_loss_ids": data.get("silent_loss_ids", []),
                        "stage_transitions": data.get("stage_transitions", []),
                    },
                    rule_match=1.0,
                    stage_evidence=0.75,
                    reconciliation=0.0,
                    confidence_ceiling=RootCauseConfidence.PROBABLE,
                    suggested_remediations=[
                        "Compare record IDs across adjacent pipeline stages.",
                        "Inspect filters, exception handling, and quarantine routing.",
                        "Reconcile stage ledgers with destination records.",
                    ],
                )
            )

        return candidates

    # WEIGHTED SCORING
    # -----------------------------------------------------------------

    def _build_candidate(
        self,
        cause_code: str,
        stage_origin: str,
        observed_count: int,
        reference_count: int,
        evidence_summary: str,
        quantitative_evidence: Dict[str, Any],
        rule_match: float,
        stage_evidence: float,
        reconciliation: float,
        confidence_ceiling: RootCauseConfidence,
        suggested_remediations: List[str],
    ) -> RootCauseHypothesis:
        """
        Create one candidate and calculate its weighted ranking score.
        """

        magnitude = self._normalize_magnitude(
            observed_count,
            reference_count,
        )

        components = {
            "rule_match": self._clamp(rule_match),
            "magnitude": self._clamp(magnitude),
            "stage_evidence": self._clamp(stage_evidence),
            "reconciliation": self._clamp(reconciliation),
        }

        score = sum(
            components[key] * weight
            for key, weight in self.EVIDENCE_WEIGHTS.items()
        ) * 100.0

        score = round(self._clamp(score / 100.0) * 100.0, 2)

        confidence = self._classify_confidence(
            score=score,
            ceiling=confidence_ceiling,
        )

        quantitative_evidence["observed_count"] = observed_count
        quantitative_evidence["reference_count"] = reference_count

        return RootCauseHypothesis(
            cause_code=cause_code,
            confidence=confidence,
            stage_origin=stage_origin,
            evidence_summary=evidence_summary,
            diagnostic_score=score,
            quantitative_evidence=quantitative_evidence,
            evidence_components={
                key: round(value, 3)
                for key, value in components.items()
            },
            suggested_remediations=suggested_remediations,
        )

    @staticmethod
    def _normalize_magnitude(
        observed_count: int,
        reference_count: int,
    ) -> float:
        """
        Normalize discrepancy magnitude between 0 and 1.

        The square-root transformation prevents small but meaningful
        failures from receiving an excessively low magnitude score.
        """

        if reference_count <= 0 or observed_count <= 0:
            return 0.0

        ratio = min(observed_count / reference_count, 1.0)

        return min(ratio ** 0.5, 1.0)

    def _classify_confidence(
        self,
        score: float,
        ceiling: RootCauseConfidence,
    ) -> RootCauseConfidence:
        """
        Classify confidence while respecting evidence limitations.

        A score cannot upgrade a technical explanation beyond its
        evidence ceiling.
        """

        if (
            ceiling == RootCauseConfidence.CONFIRMED
            and score >= self.CONFIRMED_THRESHOLD
        ):
            return RootCauseConfidence.CONFIRMED

        if score >= self.PROBABLE_THRESHOLD:
            if ceiling == RootCauseConfidence.POSSIBLE:
                return RootCauseConfidence.POSSIBLE

            return RootCauseConfidence.PROBABLE

        return RootCauseConfidence.POSSIBLE

    # -----------------------------------------------------------------
    # TELEMETRY VALIDATION
    # -----------------------------------------------------------------

    @staticmethod
    def _find_telemetry_inconsistencies(
        funnel: Dict[str, int],
    ) -> List[str]:
        """Identify impossible or suspicious stage-count relationships."""

        issues = []

        expected = funnel["expected"]
        extracted = funnel["extracted"]
        transformed = funnel["transformed"]
        validated = funnel["validated"]
        rejected = funnel["rejected"]
        sent = funnel["sent"]
        received = funnel["received"]
        persisted = funnel["persisted"]

        if expected > 0 and extracted > expected:
            issues.append(
                "Extracted count exceeds expected source count"
            )

        if extracted > 0 and transformed > extracted:
            issues.append(
                "Transformed count exceeds extracted count"
            )

        if transformed > 0 and validated > transformed:
            issues.append(
                "Validated count exceeds transformed count"
            )

        if sent > 0 and received > sent:
            issues.append(
                "Received count exceeds sent count"
            )

        if received > 0 and persisted > received:
            issues.append(
                "Persisted count exceeds received count"
            )

        if validated > 0 and rejected > validated:
            issues.append(
                "Rejected count exceeds validated count"
            )

        return issues

    @staticmethod
    def _has_sufficient_telemetry(
        funnel: Dict[str, int],
    ) -> bool:
        """
        Avoid reporting a healthy pipeline when the run has no usable
        stage telemetry.
        """

        return (
            funnel["expected"] > 0
            or funnel["extracted"] > 0
            or funnel["persisted"] > 0
        )

    # -----------------------------------------------------------------
    # REPORT GENERATION
    # -----------------------------------------------------------------

    def _healthy_report(
        self,
        run_id: str,
        stage_funnel: Dict[str, int],
    ) -> RootCauseReport:

        persisted = stage_funnel["persisted"]
        expected = stage_funnel["expected"]

        healthy = RootCauseHypothesis(
            cause_code="PIPELINE_HEALTHY",
            confidence=RootCauseConfidence.CONFIRMED,
            stage_origin="NONE",
            evidence_summary=(
                "No discrepancies were identified by the currently "
                "available stage-count rules."
            ),
            diagnostic_score=0.0,
            quantitative_evidence=stage_funnel,
            evidence_components={},
            suggested_remediations=[
                "Continue normal pipeline monitoring.",
                "Maintain baseline and stage reconciliation checks.",
            ],
        )

        return RootCauseReport(
            run_id=run_id,
            primary_cause=healthy,
            contributing_factors=[],
            ranked_hypotheses=[healthy],
            stage_funnel=stage_funnel,
            diagnostic_narrative=(
                f"Run {run_id} has no detected stage-count discrepancies. "
                f"{persisted} records were persisted against "
                f"{expected} expected records. "
                "This indicates a healthy result for the checks performed; "
                "it does not rule out undetected field-level anomalies."
            ),
            is_silent_failure=False,
            total_detected_causes=0,
        )

    def _unknown_report(
        self,
        run_id: str,
        narrative: str,
        stage_funnel: Optional[Dict[str, int]] = None,
    ) -> RootCauseReport:

        unknown = RootCauseHypothesis(
            cause_code="ROOT_CAUSE_UNDETERMINED",
            confidence=RootCauseConfidence.POSSIBLE,
            stage_origin="UNKNOWN",
            evidence_summary=(
                "Available telemetry is insufficient to establish "
                "a specific root cause."
            ),
            diagnostic_score=0.0,
            quantitative_evidence={},
            suggested_remediations=[
                "Verify that stage telemetry was recorded for this run.",
                "Inspect pipeline execution logs.",
                "Reconcile run counters with stage-level records.",
            ],
        )

        return RootCauseReport(
            run_id=run_id,
            primary_cause=unknown,
            contributing_factors=[],
            ranked_hypotheses=[unknown],
            stage_funnel=stage_funnel or {},
            diagnostic_narrative=narrative,
            is_silent_failure=False,
            total_detected_causes=0,
        )

    @staticmethod
    def _build_narrative(
        run_id: str,
        primary: RootCauseHypothesis,
        contributing: List[RootCauseHypothesis],
        telemetry_issues: List[str],
    ) -> str:

        narrative = (
            f"Hybrid Root Cause Analysis for Run {run_id}. "
            f"Highest-ranked candidate: {primary.cause_code} "
            f"at the {primary.stage_origin} stage. "
            f"Diagnostic ranking score: "
            f"{primary.diagnostic_score}/100. "
            f"Evidence classification: {primary.confidence.value}. "
            f"{primary.evidence_summary}"
        )

        if contributing:
            names = ", ".join(
                item.cause_code for item in contributing
            )

            narrative += (
                f" Additional contributing candidates were identified: "
                f"{names}."
            )

        if telemetry_issues:
            narrative += (
                " Warning: telemetry inconsistencies were also detected. "
                "Interpret the diagnosis with caution."
            )

        narrative += (
            " Diagnostic scores rank the available hypotheses; "
            "they are not calibrated probabilities."
        )

        return narrative

    # -----------------------------------------------------------------
    # GENERAL HELPERS
    # -----------------------------------------------------------------

    @staticmethod
    def _percentage(
        numerator: int,
        denominator: int,
    ) -> float:

        if denominator <= 0:
            return 0.0

        return round(
            (numerator / denominator) * 100.0,
            2,
        )

    @staticmethod
    def _clamp(value: float) -> float:

        return max(0.0, min(float(value), 1.0))
