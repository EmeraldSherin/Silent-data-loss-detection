"""
Data_pipeline_failure/failure_detector/reconciliation.py
Dataset-aware reconciliation and silent failure detection.

Compares actual expected source identifiers with destination-persisted
identifiers for hospital, Aadhaar enrolment, Aadhaar demographic, and
commodity-stock datasets.

The generic stage ledger stores one row per (run, dataset, record, stage),
so it cannot prove repeated delivery attempts. Pass duplicate_delivery_count
only when a separate delivery-attempt tracker provides that evidence.
"""

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Iterable, List, Optional, Set

from pydantic import BaseModel, Field

from destination.storage import BaseDestinationStorage, SQLiteDestinationStorage
from interoperability.schemas import SourceManifest


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalise_ids(values: Optional[Iterable[Any]]) -> Set[str]:
    """Convert identifiers to non-empty strings and remove duplicates."""
    if values is None:
        return set()
    result: Set[str] = set()
    for value in values:
        if value is None:
            continue
        identifier = str(value).strip()
        if identifier:
            result.add(identifier)
    return result


class FailureCategory(str, Enum):
    CLEAN_PIPELINE = "CLEAN_PIPELINE"
    VOLUME_LOSS = "VOLUME_LOSS"
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
    DUPLICATE_DELIVERY = "DUPLICATE_DELIVERY"
    ATTRIBUTE_NULLIFICATION = "ATTRIBUTE_NULLIFICATION"
    GEOGRAPHIC_DROPOUT = "GEOGRAPHIC_DROPOUT"
    PERSISTENCE_FAILURE = "PERSISTENCE_FAILURE"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"


class FailureEvent(BaseModel):
    """Structured failure event emitted by the detection engine."""

    run_id: str
    dataset_name: str
    timestamp: str = Field(default_factory=_now)
    failure_category: FailureCategory
    severity: str = "NORMAL"
    loss_rate_pct: float = 0.0
    completeness_rate_pct: float = 100.0
    is_silent: bool = False
    total_affected_count: int = 0
    affected_record_ids: List[str] = Field(default_factory=list)
    supporting_evidence: Dict[str, Any] = Field(default_factory=dict)
    suggested_investigation_steps: List[str] = Field(default_factory=list)


class ReconciliationReport(BaseModel):
    """Record-level reconciliation outcome for one dataset and run."""

    run_id: str
    dataset_name: str
    reconciled_at: str = Field(default_factory=_now)
    expected_unique_ids_count: int
    persisted_unique_ids_count: int
    missing_unique_ids_count: int
    unexpected_unique_ids_count: int
    duplicate_deliveries_count: int
    quarantined_records_count: int
    persistence_failures_count: int
    record_loss_rate: float
    completeness_rate: float
    duplication_rate: float
    quarantine_rate: float
    is_silent_failure: bool
    reconciliation_evidence_available: bool = True
    duplicate_detection_available: bool = False
    missing_ids_sample: List[str] = Field(default_factory=list)
    unexpected_ids_sample: List[str] = Field(default_factory=list)
    failure_events: List[FailureEvent] = Field(default_factory=list)
    summary: Dict[str, Any] = Field(default_factory=dict)


class ReconciliationEngine:
    """Dataset-independent reconciliation engine."""

    def __init__(self, storage: Optional[BaseDestinationStorage] = None):
        self.storage = storage or SQLiteDestinationStorage()

    @staticmethod
    def _severity_from_rate(rate: float) -> str:
        if rate <= 1.0:
            return "LOW"
        if rate <= 3.0:
            return "MEDIUM"
        if rate <= 5.0:
            return "HIGH"
        return "CRITICAL"

    def _get_expected_ids_from_ledger(
        self, run_id: str, dataset_name: str
    ) -> Set[str]:
        """Read successful EXTRACTED identifiers for this run and dataset."""
        with self.storage._get_connection() as conn:
            rows = conn.execute(
                """
                SELECT record_identifier
                FROM dataset_record_stage_ledger
                WHERE run_id = ?
                  AND dataset_name = ?
                  AND stage = 'EXTRACTED'
                  AND status = 'SUCCESS'
                """,
                (run_id, dataset_name),
            ).fetchall()
        return {
            str(row["record_identifier"]).strip()
            for row in rows
            if row["record_identifier"] is not None
            and str(row["record_identifier"]).strip()
        }

    def _get_persistence_failures(
        self, run_id: str, dataset_name: str
    ) -> List[Dict[str, Any]]:
        """Read failed destination persistence/transfer ledger events."""
        with self.storage._get_connection() as conn:
            rows = conn.execute(
                """
                SELECT record_identifier, stage, status, error_message
                FROM dataset_record_stage_ledger
                WHERE run_id = ?
                  AND dataset_name = ?
                  AND status = 'FAILED'
                  AND stage IN ('DESTINATION_PERSISTENCE', 'DESTINATION_TRANSFER')
                """,
                (run_id, dataset_name),
            ).fetchall()
        return [dict(row) for row in rows]

    def reconcile_run(
        self,
        run_id: str,
        expected_ids: Optional[Iterable[Any]] = None,
        source_manifest: Optional[SourceManifest] = None,
        dataset_name: Optional[str] = None,
        duplicate_delivery_count: Optional[int] = None,
    ) -> ReconciliationReport:
        """Reconcile one run.

        Args:
            run_id: Pipeline execution identifier.
            expected_ids: Actual source identifiers. If omitted, identifiers
                are read from the successful EXTRACTED stage ledger.
            source_manifest: Optional count/checksum evidence. It is never
                used to fabricate record identifiers.
            dataset_name: Dataset name. Inferred from the run when possible;
                legacy runs without a dataset name default to ``hospital``.
            duplicate_delivery_count: Confirmed extra delivery attempts from
                a separate delivery-attempt tracker. Leave as None when that
                evidence is unavailable.

        A missing run is accepted only when the caller explicitly supplies
        expected_ids. This preserves the legacy empty-dataset test/use case
        without pretending that a nonexistent run has ledger evidence.
        """
        if not run_id or not str(run_id).strip():
            raise ValueError("run_id is required.")
        run_id = str(run_id).strip()

        run_meta = self.storage.get_run(run_id)
        run_dataset = run_meta.get("dataset_name") if run_meta else None

        # Compatibility: older runs did not store dataset_name.
        if dataset_name is None:
            dataset_name = run_dataset or "canonical_hospital_directory"
        dataset_name = str(dataset_name).strip()
        if not dataset_name:
            raise ValueError("dataset_name is required.")
        if run_dataset and run_dataset != dataset_name:
            raise ValueError(
                f"Dataset mismatch: run '{run_id}' belongs to "
                f"'{run_dataset}', not '{dataset_name}'."
            )
        if run_meta is None and expected_ids is None:
            raise ValueError(
                f"Pipeline run '{run_id}' was not found and expected_ids "
                "were not supplied."
            )
        if duplicate_delivery_count is not None and duplicate_delivery_count < 0:
            raise ValueError("duplicate_delivery_count cannot be negative.")

        # 1. Expected source identifiers.
        if expected_ids is not None:
            expected_set = _normalise_ids(expected_ids)
            expected_evidence_available = True
            expected_source = "caller_supplied"
        else:
            expected_set = self._get_expected_ids_from_ledger(run_id, dataset_name)
            expected_evidence_available = bool(expected_set)
            expected_source = (
                "dataset_record_stage_ledger" if expected_set else "unavailable"
            )

        expected_count = len(expected_set)
        manifest_expected_count = (
            source_manifest.expected_records if source_manifest is not None else None
        )
        manifest_unique_count = (
            source_manifest.unique_record_ids if source_manifest is not None else None
        )

        # 2. Destination-persisted identifiers.
        persisted_ids = _normalise_ids(
            self.storage.get_persisted_record_ids_for_run(
                run_id=run_id, dataset_name=dataset_name
            )
        )
        persisted_count = len(persisted_ids)

        # 3. Quarantine evidence. The existing quarantine table is scoped by
        # run_id; each run represents one dataset.
        quarantine_rows = self.storage.get_quarantined_records(run_id)
        quarantined_rows = [
            row for row in quarantine_rows if row.get("record_identifier") is not None
        ]
        quarantined_ids = _normalise_ids(
            row.get("record_identifier") for row in quarantined_rows
        )
        quarantined_count = len(quarantine_rows)

        # 4. Record-level reconciliation.
        if expected_evidence_available:
            missing_ids = expected_set - persisted_ids
            unexpected_ids = persisted_ids - expected_set
            persisted_expected_ids = expected_set.intersection(persisted_ids)
            missing_count = len(missing_ids)
            unexpected_count = len(unexpected_ids)
            unexplained_missing_ids = missing_ids - quarantined_ids
            unexplained_missing_count = len(unexplained_missing_ids)
            completeness_rate = (
                round(len(persisted_expected_ids) / expected_count * 100.0, 4)
                if expected_count
                else 100.0
            )
            record_loss_rate = (
                round(missing_count / expected_count * 100.0, 4)
                if expected_count
                else 0.0
            )
            unexplained_loss_rate = (
                round(unexplained_missing_count / expected_count * 100.0, 4)
                if expected_count
                else 0.0
            )
        else:
            # No actual expected identifiers: do not claim zero loss or 100%
            # completeness merely because no IDs were available to compare.
            missing_ids = set()
            unexpected_ids = set()
            unexplained_missing_ids = set()
            missing_count = 0
            unexpected_count = 0
            unexplained_missing_count = 0
            completeness_rate = 0.0
            record_loss_rate = 0.0
            unexplained_loss_rate = 0.0

        # 5. Duplication and quarantine metrics.
        duplicate_detection_available = duplicate_delivery_count is not None
        duplicate_count = (
            int(duplicate_delivery_count)
            if duplicate_delivery_count is not None
            else 0
        )
        received_count = int((run_meta or {}).get("received_count") or 0)
        duplication_rate = (
            round(duplicate_count / received_count * 100.0, 4)
            if received_count > 0
            else 0.0
        )
        quarantine_rate = (
            round(quarantined_count / expected_count * 100.0, 4)
            if expected_count > 0
            else 0.0
        )

        # 6. Persistence failure evidence.
        persistence_failure_rows = self._get_persistence_failures(
            run_id=run_id, dataset_name=dataset_name
        )
        persistence_failure_ids = _normalise_ids(
            row.get("record_identifier") for row in persistence_failure_rows
        )
        persistence_failures_count = len(persistence_failure_rows)
        run_status = str((run_meta or {}).get("status") or "UNKNOWN").upper()

        # 7. Silent failure classification.
        is_silent = (
            run_status not in ("FAILED", "CANCELLED", "UNKNOWN")
            and (
                unexplained_missing_count > 0
                or duplicate_count > 0
                or persistence_failures_count > 0
            )
        )

        # 8. Failure event generation.
        events: List[FailureEvent] = []

        if not expected_evidence_available:
            events.append(
                FailureEvent(
                    run_id=run_id,
                    dataset_name=dataset_name,
                    failure_category=FailureCategory.INSUFFICIENT_EVIDENCE,
                    severity="MEDIUM",
                    is_silent=False,
                    supporting_evidence={
                        "expected_identifier_source": expected_source,
                        "manifest_expected_records": manifest_expected_count,
                        "manifest_unique_record_ids": manifest_unique_count,
                        "reason": (
                            "Actual expected record identifiers were not available. "
                            "Manifest counts cannot replace record-level identifiers."
                        ),
                    },
                    suggested_investigation_steps=[
                        "Verify that source extraction records EXTRACTED events in the generic dataset ledger.",
                        "Check that the transfer coordinator uses the correct dataset_name.",
                        "Supply actual expected source identifiers when reconciling.",
                    ],
                )
            )

        if unexplained_missing_ids:
            events.append(
                FailureEvent(
                    run_id=run_id,
                    dataset_name=dataset_name,
                    failure_category=FailureCategory.VOLUME_LOSS,
                    severity=self._severity_from_rate(unexplained_loss_rate),
                    loss_rate_pct=unexplained_loss_rate,
                    completeness_rate_pct=completeness_rate,
                    is_silent=is_silent,
                    total_affected_count=unexplained_missing_count,
                    affected_record_ids=sorted(unexplained_missing_ids)[:50],
                    supporting_evidence={
                        "expected_records": expected_count,
                        "persisted_records": persisted_count,
                        "missing_records": missing_count,
                        "quarantined_records": quarantined_count,
                        "unexplained_missing_count": unexplained_missing_count,
                        "unexplained_loss_percentage": unexplained_loss_rate,
                        "run_status": run_status,
                    },
                    suggested_investigation_steps=[
                        "Inspect source connector pagination and offset handling.",
                        "Compare extracted, sent, received, and persisted record counts.",
                        "Inspect destination API responses and persistence failure events.",
                        "Compare source manifest checksum and inventory results.",
                    ],
                )
            )

        if quarantined_count > 0:
            events.append(
                FailureEvent(
                    run_id=run_id,
                    dataset_name=dataset_name,
                    failure_category=FailureCategory.SCHEMA_VIOLATION,
                    severity=(
                        self._severity_from_rate(quarantine_rate)
                        if expected_count > 0
                        else "MEDIUM"
                    ),
                    loss_rate_pct=quarantine_rate,
                    completeness_rate_pct=completeness_rate,
                    is_silent=False,
                    total_affected_count=quarantined_count,
                    affected_record_ids=sorted(quarantined_ids)[:50],
                    supporting_evidence={
                        "quarantined_records_count": quarantined_count,
                        "quarantine_rate_pct": quarantine_rate,
                        "sample_reasons": [
                            {
                                "record_identifier": row.get("record_identifier"),
                                "error_type": row.get("error_type"),
                                "error_message": row.get("error_message"),
                            }
                            for row in quarantine_rows[:5]
                        ],
                    },
                    suggested_investigation_steps=[
                        "Review quarantined records and their validation error messages.",
                        "Check whether source fields have changed.",
                        "Update canonical mapping or validation rules only after confirming a source schema change.",
                    ],
                )
            )

        if duplicate_count > 0:
            events.append(
                FailureEvent(
                    run_id=run_id,
                    dataset_name=dataset_name,
                    failure_category=FailureCategory.DUPLICATE_DELIVERY,
                    severity="MEDIUM",
                    completeness_rate_pct=completeness_rate,
                    is_silent=is_silent,
                    total_affected_count=duplicate_count,
                    supporting_evidence={
                        "duplicate_delivery_attempts": duplicate_count,
                        "received_records": received_count,
                        "duplication_rate_pct": duplication_rate,
                    },
                    suggested_investigation_steps=[
                        "Inspect the destination delivery-attempt log.",
                        "Review HTTP retry and acknowledgement handling.",
                        "Verify idempotency keys and retry behaviour.",
                    ],
                )
            )

        if persistence_failures_count > 0:
            events.append(
                FailureEvent(
                    run_id=run_id,
                    dataset_name=dataset_name,
                    failure_category=FailureCategory.PERSISTENCE_FAILURE,
                    severity="HIGH",
                    completeness_rate_pct=completeness_rate,
                    is_silent=is_silent,
                    total_affected_count=persistence_failures_count,
                    affected_record_ids=sorted(persistence_failure_ids)[:50],
                    supporting_evidence={
                        "persistence_failures_count": persistence_failures_count,
                        "sample_failures": persistence_failure_rows[:5],
                        "run_status": run_status,
                    },
                    suggested_investigation_steps=[
                        "Inspect destination database errors.",
                        "Check record serialization and required fields.",
                        "Verify destination database availability and transaction handling.",
                    ],
                )
            )

        discrepancy_detected = any(
            [
                not expected_evidence_available,
                missing_count > 0,
                unexpected_count > 0,
                quarantined_count > 0,
                duplicate_count > 0,
                persistence_failures_count > 0,
            ]
        )

        if not discrepancy_detected:
            events.append(
                FailureEvent(
                    run_id=run_id,
                    dataset_name=dataset_name,
                    failure_category=FailureCategory.CLEAN_PIPELINE,
                    severity="NORMAL",
                    loss_rate_pct=record_loss_rate,
                    completeness_rate_pct=completeness_rate,
                    is_silent=False,
                    total_affected_count=0,
                    supporting_evidence={
                        "expected_records": expected_count,
                        "persisted_records": persisted_count,
                        "audit_outcome": "No record-level discrepancy detected.",
                    },
                    suggested_investigation_steps=[
                        "No reconciliation remediation is required.",
                        "Continue monitoring subsequent pipeline runs.",
                    ],
                )
            )

        # 9. Build final report.
        report = ReconciliationReport(
            run_id=run_id,
            dataset_name=dataset_name,
            expected_unique_ids_count=(
                expected_count
                if expected_evidence_available
                else int(manifest_unique_count or 0)
            ),
            persisted_unique_ids_count=persisted_count,
            missing_unique_ids_count=missing_count,
            unexpected_unique_ids_count=unexpected_count,
            duplicate_deliveries_count=duplicate_count,
            quarantined_records_count=quarantined_count,
            persistence_failures_count=persistence_failures_count,
            record_loss_rate=record_loss_rate,
            completeness_rate=completeness_rate,
            duplication_rate=duplication_rate,
            quarantine_rate=quarantine_rate,
            is_silent_failure=is_silent,
            reconciliation_evidence_available=expected_evidence_available,
            duplicate_detection_available=duplicate_detection_available,
            missing_ids_sample=sorted(missing_ids)[:50],
            unexpected_ids_sample=sorted(unexpected_ids)[:50],
            failure_events=events,
            summary={
                "run_status": run_status,
                "dataset_name": dataset_name,
                "expected_identifier_source": expected_source,
                "expected_identifier_evidence_available": expected_evidence_available,
                "discrepancy_detected": discrepancy_detected,
                "unexplained_missing_count": unexplained_missing_count,
                "quarantined_records_count": quarantined_count,
                "persistence_failures_count": persistence_failures_count,
                "duplicate_detection_available": duplicate_detection_available,
                "duplicate_count_source": (
                    "caller_supplied_delivery_attempt_count"
                    if duplicate_detection_available
                    else "not_available"
                ),
                "manifest_expected_records": manifest_expected_count,
                "manifest_unique_record_ids": manifest_unique_count,
                "pipeline_run_found": run_meta is not None,
            },
        )

        # Reconciliation ledger has a foreign key to pipeline_runs. Do not
        # attempt to save a report for a deliberately supported missing-run
        # case (for example, the legacy empty-dataset unit test).
        if run_meta is not None:
            self.storage.save_reconciliation(
                run_id=run_id,
                reconciliation_data=report.model_dump(mode="json"),
            )

        return report
