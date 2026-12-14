"""
failure_detector/stage_quality_tracker.py

Stage-Aware Data Quality Tracking and Record-Level Defect Attribution.

Tracks record-level, field-level, and stage-level transitions across pipeline stages:
    SOURCE -> EXTRACTED -> TRANSFORMED -> VALIDATED -> SENT -> RECEIVED -> PERSISTED

Key capabilities:
1. Null Transition Attribution:
   - Distinguishes pre-existing source NULLs (SOURCE NULL -> later NULL) from
     newly introduced nullifications (non-NULL -> NULL) and attributes each defect
     to the FIRST stage where the non-NULL -> NULL transition occurred.
   - Stores only boolean null/non-null states per (stage, record_id, field) — never raw values.

2. Cross-Batch Global Duplicate Attribution:
   - Tracks global record-ID multiplicity per stage across all batches in a run.
   - Distinguishes:
     * Pre-existing source duplicates (SOURCE)
     * Transformation duplicates (TRANSFORMED)
     * Transaction / delivery duplicates (SENT / RECEIVED)
     * Persistence duplicates (PERSISTED)
   - Attributes each duplicate increase to the first stage where multiplicity grew.

3. Stage-Level Record Reconciliation:
   - Tracks missing records at every stage boundary.
   - Separates intentionally rejected/quarantined records (VALIDATED with error reason)
     from unexplained silent data loss.
   - Tracks unexpected records introduced at any stage.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
import math
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import pandas as pd


PIPELINE_STAGE_ORDER: Tuple[str, ...] = (
    "SOURCE",
    "EXTRACTED",
    "TRANSFORMED",
    "VALIDATED",
    "SENT",
    "RECEIVED",
    "PERSISTED",
)

# Canonical field aliases used when comparing raw source records with transformed canonical records.
DEFAULT_FIELD_ALIASES: Dict[str, str] = {
    "sr_no": "record_id",
    "source_record_id": "record_id",
    "facility_id": "record_id",
    "hospital_name": "entity_name",
    "facility_name": "entity_name",
    "state_name": "state",
    "district_name": "district",
    "taluk": "subdistrict",
    "hospital_category": "category",
    "hospital_care_type": "care_type",
    "location_coordinates": "coordinates",
    "geo_point": "coordinates",
    "postal_code": "pincode",
    "total_num_beds": "beds",
    "total_beds": "beds",
    "number_doctor": "doctors",
    "num_doctors": "doctors",
    "emergency_services": "emergency_service",
    "has_emergency": "emergency_service",
    "age_0_5": "enrolment_age_0_5",
    "age_5_17": "enrolment_age_5_17",
    "age_18_greater": "enrolment_age_18_plus",
    "age_18_plus": "enrolment_age_18_plus",
    "demo_age_5_17": "demographic_age_5_17",
    "demo_age_17_": "demographic_age_18_plus",
    "demo_age_18_plus": "demographic_age_18_plus",
    "total_stock": "total_stock",
    "commodity_stock": "commodity_stock",
    "stock": "stock",
}

NULL_TEXT_MARKERS = {"", "nan", "none", "null", "na", "n/a", "error"}


def _is_null_value(value: Any) -> bool:
    """Return True for None, NaN/Inf, or empty/null-like scalar strings."""
    if value is None:
        return True
    if isinstance(value, float):
        return not math.isfinite(value)
    if isinstance(value, str):
        return value.strip().lower() in NULL_TEXT_MARKERS
    try:
        res = pd.isna(value)
        return bool(res) if not hasattr(res, "__len__") else False
    except (TypeError, ValueError):
        return False


def _extract_identifier(
    record: Dict[str, Any],
    id_fields: Sequence[str] = ("record_id", "source_record_id", "source_row_number"),
) -> Optional[str]:
    """Extract normalized record identifier string from a record dictionary."""
    for fld in id_fields:
        val = record.get(fld)
        if not _is_null_value(val):
            text = str(val).strip()
            if text:
                return text
    return None


@dataclass
class NullTransitionRecord:
    """Minimal record of a newly introduced non-NULL -> NULL transition."""

    record_id: str
    field_name: str
    origin_stage: str
    previous_stage: str


@dataclass
class DuplicateAttribution:
    """Attribution summary for duplicate occurrences first appearing at a stage."""

    stage: str
    duplicate_category: str  # SOURCE_PRE_EXISTING | EXTRACTION | TRANSFORMATION | TRANSACTION | PERSISTENCE
    record_ids: List[str] = field(default_factory=list)
    extra_occurrences_by_id: Dict[str, int] = field(default_factory=dict)
    total_extra_occurrences: int = 0


@dataclass
class StageReconciliationEntry:
    """Record-set comparison between two consecutive observed pipeline stages."""

    from_stage: str
    to_stage: str
    from_unique_count: int
    to_unique_count: int
    missing_count: int
    missing_ids: List[str] = field(default_factory=list)
    quarantined_count: int = 0
    quarantined_ids: List[str] = field(default_factory=list)
    unexplained_loss_count: int = 0
    unexplained_loss_ids: List[str] = field(default_factory=list)
    unexpected_count: int = 0
    unexpected_ids: List[str] = field(default_factory=list)


@dataclass
class StageQualityReport:
    """Complete stage-aware quality tracking and attribution report for one run."""

    run_id: str
    dataset_name: Optional[str]
    observed_stages: List[str]
    source_unique_count: int
    persisted_unique_count: int

    # Null transition analysis
    pre_existing_source_nulls_total: int
    pre_existing_source_nulls_by_field: Dict[str, int]
    newly_introduced_nullifications_total: int
    newly_introduced_nullifications_by_stage: Dict[str, int]
    newly_introduced_nullifications_by_field: Dict[str, int]
    new_nullified_record_ids: List[str]
    new_nullification_events: List[Dict[str, str]]

    # Duplicate analysis
    source_duplicates_extra_count: int
    source_duplicate_record_ids: List[str]
    newly_introduced_duplicates_total: int
    newly_introduced_duplicates_by_stage: Dict[str, int]
    duplicate_attributions: Dict[str, Dict[str, Any]]

    # Stage reconciliation & loss analysis
    missing_after_extraction_ids: List[str]
    dropped_during_transformation_ids: List[str]
    rejected_at_validation_ids: List[str]
    quarantine_reasons: List[Dict[str, Any]]
    unexplained_validation_drop_ids: List[str]
    sent_but_not_acknowledged_ids: List[str]
    acknowledged_but_not_persisted_ids: List[str]
    unexpected_records_by_stage: Dict[str, List[str]]
    silent_loss_ids: List[str]
    silent_loss_count: int
    stage_transitions: List[Dict[str, Any]]
    stage_counts: Dict[str, Dict[str, int]]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class StageQualityTracker:
    """
    Incremental, batch-safe stage-aware quality tracker for one pipeline run.

    Usage:
        tracker = StageQualityTracker(run_id="RUN_001", dataset_name="canonical_hospital_directory")
        tracker.observe_stage_batch("SOURCE", source_batch)
        tracker.observe_stage_batch("EXTRACTED", extracted_batch)
        tracker.observe_stage_batch("TRANSFORMED", transformed_batch)
        tracker.observe_stage_batch("VALIDATED", valid_batch)
        tracker.observe_quarantined(val_report.quarantined_records)
        tracker.observe_stage_batch("SENT", sent_batch)
        tracker.observe_stage_batch("RECEIVED", received_batch)
        tracker.observe_stage_batch("PERSISTED", persisted_batch)
        report = tracker.finalize()
    """

    def __init__(
        self,
        run_id: str,
        dataset_name: Optional[str] = None,
        tracked_fields: Optional[Sequence[str]] = None,
        field_aliases: Optional[Dict[str, str]] = None,
        id_fields: Sequence[str] = ("record_id", "source_record_id", "source_row_number"),
    ):
        self.run_id = str(run_id)
        self.dataset_name = dataset_name
        self.tracked_fields: Optional[Set[str]] = (
            set(tracked_fields) if tracked_fields is not None else None
        )
        self.field_aliases: Dict[str, str] = dict(
            DEFAULT_FIELD_ALIASES if field_aliases is None else field_aliases
        )
        self.id_fields = tuple(id_fields)

        # Global per-stage state accumulated across batches
        self._observed_stages: List[str] = []
        self._stage_id_counts: Dict[str, Counter] = defaultdict(Counter)
        self._stage_fields: Dict[str, Set[str]] = defaultdict(set)
        # stage -> record_id -> {canonical_field: is_null_bool}
        self._stage_null_states: Dict[str, Dict[str, Dict[str, bool]]] = defaultdict(dict)
        self._records_without_id_by_stage: Counter = Counter()

        # Quarantine tracking (explicit validation rejections)
        self._quarantined_ids: Set[str] = set()
        self._quarantine_reasons: List[Dict[str, Any]] = []

    def _canonical_field_name(self, raw_key: str) -> str:
        key = str(raw_key).strip()
        if not key:
            return key
        lowered = key.lower().replace(" ", "_").replace("-", "_")
        if self.dataset_name in ("commodity_stock", "commodity_stock_canonical") and lowered == "date":
            return "observation_date"
        return self.field_aliases.get(lowered, lowered)

    def _normalize_stage_name(self, stage: str) -> str:
        name = str(stage).strip().upper()
        if name not in PIPELINE_STAGE_ORDER:
            raise ValueError(
                f"Unsupported stage '{stage}'. Expected one of: {PIPELINE_STAGE_ORDER}"
            )
        return name

    def observe_stage_batch(
        self,
        stage: str,
        records: Iterable[Any],
    ) -> None:
        """
        Observe one batch of records at a pipeline stage.

        Can be called repeatedly across multiple batches for the same stage; global
        multiplicity counters detect cross-batch duplicates automatically.
        """
        stage_name = self._normalize_stage_name(stage)
        if stage_name not in self._observed_stages:
            self._observed_stages.append(stage_name)

        counts = self._stage_id_counts[stage_name]
        stage_fields = self._stage_fields[stage_name]
        null_states = self._stage_null_states[stage_name]

        for item in records or []:
            if hasattr(item, "model_dump"):
                rec = item.model_dump()
            elif isinstance(item, dict):
                rec = item
            else:
                continue

            rid = _extract_identifier(rec, self.id_fields)
            if rid is None:
                self._records_without_id_by_stage[stage_name] += 1
                continue

            counts[rid] += 1

            # Store only boolean null/non-null flags for observed fields (no raw values).
            rec_flags: Dict[str, bool] = {}
            for raw_k, raw_v in rec.items():
                field_name = self._canonical_field_name(raw_k)
                if not field_name or field_name in ("record_id", "source_record_id", "source_row_number", "source_system", "entity_type", "schema_version"):
                    continue
                if self.tracked_fields is not None and field_name not in self.tracked_fields:
                    continue
                stage_fields.add(field_name)
                rec_flags[field_name] = _is_null_value(raw_v)

            # If a record appears more than once in the stage (duplicate), combine safely:
            # preserve existing state if already seen, or update missing keys.
            if rid not in null_states:
                null_states[rid] = rec_flags
            else:
                # If a duplicate occurrence introduced a null, mark True; otherwise keep prior
                existing = null_states[rid]
                for fld, flag in rec_flags.items():
                    if fld not in existing:
                        existing[fld] = flag
                    elif flag and not existing[fld]:
                        existing[fld] = True

    def observe_quarantined(self, quarantined_records: Iterable[Any]) -> None:
        """Register records intentionally rejected/quarantined at VALIDATED."""
        for item in quarantined_records or []:
            if hasattr(item, "model_dump"):
                q = item.model_dump()
            elif isinstance(item, dict):
                q = item
            else:
                continue

            rid = q.get("record_identifier")
            if rid is not None and str(rid).strip():
                rid_str = str(rid).strip()
                self._quarantined_ids.add(rid_str)
            else:
                rid_str = None

            self._quarantine_reasons.append(
                {
                    "record_identifier": rid_str,
                    "error_type": q.get("error_type", "VALIDATION_ERROR"),
                    "error_message": q.get("error_message", ""),
                    "stage": q.get("stage", "CANONICAL_VALIDATION"),
                }
            )

    def _ordered_observed_stages(self) -> List[str]:
        return [s for s in PIPELINE_STAGE_ORDER if s in self._stage_id_counts]

    def finalize(self) -> StageQualityReport:
        """Compute complete null transition, duplicate attribution, and stage reconciliation report."""
        ordered_stages = self._ordered_observed_stages()
        stage_counts: Dict[str, Dict[str, int]] = {}
        for st in ordered_stages:
            c = self._stage_id_counts[st]
            stage_counts[st] = {
                "total_records": sum(c.values()),
                "unique_records": len(c),
                "extra_duplicates": sum(max(0, cnt - 1) for cnt in c.values()),
                "records_without_id": int(self._records_without_id_by_stage[st]),
            }

        # -------------------------------------------------------------
        # 1. NULL TRANSITION TRACKING (Pre-existing vs Newly Introduced)
        # -------------------------------------------------------------
        pre_existing_by_field: Counter = Counter()
        new_null_events: List[NullTransitionRecord] = []
        new_null_by_stage: Counter = Counter()
        new_null_by_field: Counter = Counter()
        new_null_record_ids: Set[str] = set()

        # Collect all record IDs observed in any stage
        all_record_ids: Set[str] = set()
        for st in ordered_stages:
            all_record_ids.update(self._stage_null_states[st].keys())

        earliest_stage = ordered_stages[0] if ordered_stages else None
        source_stage = "SOURCE" if "SOURCE" in self._stage_null_states else earliest_stage

        # Compare consecutive stages where a record exists AND the field exists in both stage schemas
        for rid in sorted(all_record_ids):
            # Track pre-existing nulls at source/earliest observed stage
            if source_stage and rid in self._stage_null_states[source_stage]:
                src_flags = self._stage_null_states[source_stage][rid]
                for fld, is_null in src_flags.items():
                    if is_null:
                        pre_existing_by_field[fld] += 1

            # Determine all fields seen for this record across its observed stages
            candidate_fields: Set[str] = set()
            for st in ordered_stages:
                if rid in self._stage_null_states[st]:
                    candidate_fields.update(self._stage_null_states[st][rid].keys())

            for fld in sorted(candidate_fields):
                prev_stage: Optional[str] = None
                prev_is_null: Optional[bool] = None
                attributed = False

                for st in ordered_stages:
                    if rid not in self._stage_null_states[st]:
                        continue
                    # Only treat a field as part of stage state if that field exists in that stage's schema
                    if fld not in self._stage_fields[st]:
                        continue

                    curr_is_null = self._stage_null_states[st][rid].get(fld, True)

                    if prev_is_null is None:
                        prev_is_null = curr_is_null
                        prev_stage = st
                        continue

                    # Transition non-NULL -> NULL triggers attribution at the FIRST stage it occurs
                    if not attributed and prev_is_null is False and curr_is_null is True:
                        new_null_events.append(
                            NullTransitionRecord(
                                record_id=rid,
                                field_name=fld,
                                origin_stage=st,
                                previous_stage=prev_stage or st,
                            )
                        )
                        new_null_by_stage[st] += 1
                        new_null_by_field[fld] += 1
                        new_null_record_ids.add(rid)
                        attributed = True

                    prev_is_null = curr_is_null
                    prev_stage = st

        # -------------------------------------------------------------
        # 2. DUPLICATE ATTRIBUTION ACROSS STAGES & BATCHES
        # -------------------------------------------------------------
        duplicate_attributions: Dict[str, Dict[str, Any]] = {}
        new_dups_by_stage: Dict[str, int] = {}
        source_dup_ids: List[str] = []
        source_dup_extra = 0

        stage_category_map = {
            "SOURCE": "SOURCE_PRE_EXISTING",
            "EXTRACTED": "EXTRACTION_DUPLICATE",
            "TRANSFORMED": "TRANSFORMATION_DUPLICATE",
            "VALIDATED": "VALIDATION_DUPLICATE",
            "SENT": "TRANSACTION_DUPLICATE",
            "RECEIVED": "TRANSACTION_DUPLICATE",
            "PERSISTED": "PERSISTENCE_DUPLICATE",
        }

        prev_extra_by_id: Dict[str, int] = {}
        for idx, st in enumerate(ordered_stages):
            counts = self._stage_id_counts[st]
            curr_extra_by_id = {
                rid: max(0, cnt - 1) for rid, cnt in counts.items() if cnt > 1
            }

            if st == "SOURCE" or (idx == 0 and "SOURCE" not in ordered_stages and st == "EXTRACTED"):
                # Duplicates already present at source
                source_dup_ids = sorted(curr_extra_by_id.keys())
                source_dup_extra = sum(curr_extra_by_id.values())
                duplicate_attributions[st] = asdict(
                    DuplicateAttribution(
                        stage=st,
                        duplicate_category="SOURCE_PRE_EXISTING",
                        record_ids=source_dup_ids,
                        extra_occurrences_by_id=curr_extra_by_id,
                        total_extra_occurrences=source_dup_extra,
                    )
                )
                prev_extra_by_id = curr_extra_by_id
                continue

            # For downstream stages, attribute ONLY newly increased multiplicity
            # (ignoring quarantined drops, only measuring ids where extra copies increased)
            stage_delta_by_id: Dict[str, int] = {}
            for rid, extra in curr_extra_by_id.items():
                prior = prev_extra_by_id.get(rid, 0)
                if extra > prior:
                    stage_delta_by_id[rid] = extra - prior

            total_delta = sum(stage_delta_by_id.values())
            if total_delta > 0:
                new_dups_by_stage[st] = total_delta
            duplicate_attributions[st] = asdict(
                DuplicateAttribution(
                    stage=st,
                    duplicate_category=stage_category_map.get(st, f"{st}_DUPLICATE"),
                    record_ids=sorted(stage_delta_by_id.keys()),
                    extra_occurrences_by_id=stage_delta_by_id,
                    total_extra_occurrences=total_delta,
                )
            )
            # Carry forward running max multiplicity for subsequent stage comparisons
            merged_extra = dict(prev_extra_by_id)
            for rid, extra in curr_extra_by_id.items():
                merged_extra[rid] = max(merged_extra.get(rid, 0), extra)
            prev_extra_by_id = merged_extra

        # -------------------------------------------------------------
        # 3. STAGE-LEVEL RECORD RECONCILIATION
        # -------------------------------------------------------------
        stage_sets: Dict[str, Set[str]] = {
            st: set(self._stage_id_counts[st].keys()) for st in ordered_stages
        }
        transitions: List[Dict[str, Any]] = []
        unexpected_by_stage: Dict[str, List[str]] = {}

        def _pair_diff(from_st: str, to_st: str) -> Tuple[List[str], List[str]]:
            if from_st not in stage_sets or to_st not in stage_sets:
                return [], []
            missing = sorted(stage_sets[from_st] - stage_sets[to_st])
            unexpected = sorted(stage_sets[to_st] - stage_sets[from_st])
            return missing, unexpected

        for i in range(len(ordered_stages) - 1):
            from_st = ordered_stages[i]
            to_st = ordered_stages[i + 1]
            missing, unexpected = _pair_diff(from_st, to_st)
            if unexpected:
                unexpected_by_stage[to_st] = unexpected

            if to_st == "VALIDATED":
                quarantined_here = sorted(set(missing) & self._quarantined_ids)
                unexplained_here = sorted(set(missing) - self._quarantined_ids)
            else:
                quarantined_here = []
                unexplained_here = missing

            transitions.append(
                asdict(
                    StageReconciliationEntry(
                        from_stage=from_st,
                        to_stage=to_st,
                        from_unique_count=len(stage_sets[from_st]),
                        to_unique_count=len(stage_sets[to_st]),
                        missing_count=len(missing),
                        missing_ids=missing,
                        quarantined_count=len(quarantined_here),
                        quarantined_ids=quarantined_here,
                        unexplained_loss_count=len(unexplained_here),
                        unexplained_loss_ids=unexplained_here,
                        unexpected_count=len(unexpected),
                        unexpected_ids=unexpected,
                    )
                )
            )

        missing_after_extraction, _ = _pair_diff("SOURCE", "EXTRACTED")
        dropped_during_transformation, _ = _pair_diff("EXTRACTED", "TRANSFORMED")
        validation_drop_all, _ = _pair_diff("TRANSFORMED", "VALIDATED")
        if "TRANSFORMED" in stage_sets and "VALIDATED" in stage_sets:
            rejected_at_validation = sorted(
                (set(validation_drop_all) & self._quarantined_ids) | self._quarantined_ids
            )
            unexplained_validation_drop = sorted(
                set(validation_drop_all) - self._quarantined_ids
            )
        else:
            rejected_at_validation = sorted(self._quarantined_ids)
            unexplained_validation_drop = []

        sent_not_ack, _ = _pair_diff("SENT", "RECEIVED")
        ack_not_persisted, _ = _pair_diff("RECEIVED", "PERSISTED")

        # Silent loss excludes intentionally quarantined records
        if source_stage and "PERSISTED" in stage_sets:
            silent_loss = sorted(
                (stage_sets[source_stage] - stage_sets["PERSISTED"]) - self._quarantined_ids
            )
        else:
            silent_loss = sorted(
                set(missing_after_extraction)
                | set(dropped_during_transformation)
                | set(unexplained_validation_drop)
                | set(sent_not_ack)
                | set(ack_not_persisted)
            )

        return StageQualityReport(
            run_id=self.run_id,
            dataset_name=self.dataset_name,
            observed_stages=ordered_stages,
            source_unique_count=len(stage_sets.get(source_stage, set())) if source_stage else 0,
            persisted_unique_count=len(stage_sets.get("PERSISTED", set())),
            pre_existing_source_nulls_total=sum(pre_existing_by_field.values()),
            pre_existing_source_nulls_by_field=dict(sorted(pre_existing_by_field.items())),
            newly_introduced_nullifications_total=len(new_null_events),
            newly_introduced_nullifications_by_stage=dict(new_null_by_stage),
            newly_introduced_nullifications_by_field=dict(sorted(new_null_by_field.items())),
            new_nullified_record_ids=sorted(new_null_record_ids),
            new_nullification_events=[asdict(e) for e in new_null_events],
            source_duplicates_extra_count=source_dup_extra,
            source_duplicate_record_ids=source_dup_ids,
            newly_introduced_duplicates_total=sum(new_dups_by_stage.values()),
            newly_introduced_duplicates_by_stage=new_dups_by_stage,
            duplicate_attributions=duplicate_attributions,
            missing_after_extraction_ids=missing_after_extraction,
            dropped_during_transformation_ids=dropped_during_transformation,
            rejected_at_validation_ids=rejected_at_validation,
            quarantine_reasons=list(self._quarantine_reasons),
            unexplained_validation_drop_ids=unexplained_validation_drop,
            sent_but_not_acknowledged_ids=sent_not_ack,
            acknowledged_but_not_persisted_ids=ack_not_persisted,
            unexpected_records_by_stage=unexpected_by_stage,
            silent_loss_ids=silent_loss,
            silent_loss_count=len(silent_loss),
            stage_transitions=transitions,
            stage_counts=stage_counts,
        )
