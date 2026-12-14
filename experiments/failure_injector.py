"""
Data_pipeline_failure/experiments/failure_injector.py
Stage-Aware Controlled Failure Injector for Silent Pipeline Failure Experiments.

Used exclusively for controlled research experiments to benchmark detection algorithms.
Kept strictly separate from production/normal operation and disabled by default.

Supports reproducible, stage-aware simulation of all eight core controlled scenarios:
- CF-01: TRUNCATION_LOSS (5% source/extraction truncation)
- CF-02: TRUNCATION_LOSS (30% severe source record loss)
- CF-03: GEOGRAPHIC_DROPOUT (silent omission by district or state at extraction)
- CF-04: ATTRIBUTE_NULLIFICATION (NULL injection into key fields at transformation)
- CF-05: TRANSFORMATION_MAPPING_LOSS (silent record drops during transformation)
- CF-06: SCHEMA_VIOLATION (value violations OR structural schema violations at validation)
- CF-07: DUPLICATE_INJECTION / NETWORK_TRANSPORT_LOSS / DUPLICATE_AND_TRANSPORT_LOSS (SENT / RECEIVED)
- CF-08: PARTIAL_PERSISTENCE (received records skipped during destination persistence)

Reproducibility policy:
- Uses a local `random.Random(seed)` instance; never mutates global `random` state.
- Uses SHA-256 digest-based seed derivation instead of Python's per-process `hash()`.
- Uses a minimum-one policy for nonzero loss percentages on non-empty inputs and always
  records exact actual affected counts and percentages.
"""

from __future__ import annotations

from collections import Counter
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from enum import Enum
import hashlib
import random
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


class FailureMode(str, Enum):
    CLEAN = "CLEAN"
    TRUNCATION_LOSS = "TRUNCATION_LOSS"
    GEOGRAPHIC_DROPOUT = "GEOGRAPHIC_DROPOUT"
    ATTRIBUTE_NULLIFICATION = "ATTRIBUTE_NULLIFICATION"
    TRANSFORMATION_MAPPING_LOSS = "TRANSFORMATION_MAPPING_LOSS"
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
    DUPLICATE_INJECTION = "DUPLICATE_INJECTION"
    NETWORK_TRANSPORT_LOSS = "NETWORK_TRANSPORT_LOSS"
    DUPLICATE_AND_TRANSPORT_LOSS = "DUPLICATE_AND_TRANSPORT_LOSS"
    PARTIAL_PERSISTENCE = "PARTIAL_PERSISTENCE"


class InjectionStage(str, Enum):
    NONE = "NONE"
    EXTRACTED = "EXTRACTED"
    TRANSFORMED = "TRANSFORMED"
    VALIDATED = "VALIDATED"
    SENT_RECEIVED = "SENT / RECEIVED"
    PERSISTED = "PERSISTED"


class SchemaViolationSubcase(str, Enum):
    VALUE_VIOLATION = "VALUE_VIOLATION"
    STRUCTURAL_SCHEMA_VIOLATION = "STRUCTURAL_SCHEMA_VIOLATION"


SCENARIO_STAGE_MAP: Dict[FailureMode, InjectionStage] = {
    FailureMode.CLEAN: InjectionStage.NONE,
    FailureMode.TRUNCATION_LOSS: InjectionStage.EXTRACTED,
    FailureMode.GEOGRAPHIC_DROPOUT: InjectionStage.EXTRACTED,
    FailureMode.ATTRIBUTE_NULLIFICATION: InjectionStage.TRANSFORMED,
    FailureMode.TRANSFORMATION_MAPPING_LOSS: InjectionStage.TRANSFORMED,
    FailureMode.SCHEMA_VIOLATION: InjectionStage.VALIDATED,
    FailureMode.DUPLICATE_INJECTION: InjectionStage.SENT_RECEIVED,
    FailureMode.NETWORK_TRANSPORT_LOSS: InjectionStage.SENT_RECEIVED,
    FailureMode.DUPLICATE_AND_TRANSPORT_LOSS: InjectionStage.SENT_RECEIVED,
    FailureMode.PARTIAL_PERSISTENCE: InjectionStage.PERSISTED,
}


def derive_stable_seed(identifier: str) -> int:
    """Derive a deterministic 32-bit integer seed from an identifier using SHA-256."""
    digest = hashlib.sha256(str(identifier).encode("utf-8")).hexdigest()
    return int(digest[:8], 16)


def _extract_record_id_str(record: Dict[str, Any]) -> Optional[str]:
    """Extract canonical record identifier as a trimmed string."""
    for field_name in ("record_id", "source_record_id", "source_row_number"):
        value = record.get(field_name)
        if value is not None and str(value).strip():
            return str(value).strip()
    return None


def _coerce_legacy_id(id_str: str) -> Any:
    """Return int when purely numeric for backward-compatible ground-truth sets."""
    return int(id_str) if id_str.isdigit() else id_str


def _collect_schema(records: Sequence[Dict[str, Any]]) -> List[str]:
    """Collect sorted union of column names across records."""
    cols: Set[str] = set()
    for rec in records:
        cols.update(rec.keys())
    return sorted(cols)


def _compute_selection_count(
    total_records: int,
    percentage: float,
    minimum_one: bool = True,
) -> int:
    """
    Compute how many records to select for a configured percentage.

    Minimum-one policy: if total_records > 0, percentage > 0, and minimum_one is True,
    at least 1 record is selected so configured nonzero defects are not silently skipped.
    """
    if total_records <= 0 or percentage <= 0.0:
        return 0
    count = int(round(total_records * (float(percentage) / 100.0)))
    if count <= 0 and minimum_one:
        count = 1
    return min(count, total_records)


@dataclass
class InjectionGroundTruth:
    """Structured ground-truth metadata recorded during failure injection."""

    enabled: bool = False
    experiment_id: Optional[str] = None
    scenario_id: Optional[str] = None
    mode: FailureMode = FailureMode.CLEAN
    subcase: Optional[str] = None
    seed: int = 42
    target_loss_percentage: float = 0.0
    actual_affected_count: int = 0
    actual_affected_percentage: float = 0.0

    # Legacy fields preserved for backward compatibility with existing callers/tests
    injected_missing_ids: Set[Any] = field(default_factory=set)
    injected_duplicate_ids: List[Any] = field(default_factory=list)
    injected_corrupted_ids: Set[Any] = field(default_factory=set)
    corrupted_fields: List[str] = field(default_factory=list)
    dropped_geography: Optional[str] = None

    # Extended normalized ground-truth fields (Phase 2)
    missing_record_ids: List[str] = field(default_factory=list)
    duplicate_record_ids: List[str] = field(default_factory=list)
    duplicate_occurrence_counts: Dict[str, int] = field(default_factory=dict)
    corrupted_record_ids: List[str] = field(default_factory=list)
    corrupted_record_field_pairs: List[Tuple[str, str]] = field(default_factory=list)
    transformation_dropped_ids: List[str] = field(default_factory=list)
    sent_but_not_received_ids: List[str] = field(default_factory=list)
    received_but_not_persisted_ids: List[str] = field(default_factory=list)
    original_schema: List[str] = field(default_factory=list)
    modified_schema: List[str] = field(default_factory=list)
    geographic_criteria: Optional[Dict[str, Optional[str]]] = None
    injection_stage: str = InjectionStage.NONE.value
    defect_mechanism: str = "NONE"
    scenario_label: str = "Clean Control Baseline"
    description: str = "Clean run with no synthetic defects."

    def to_dict(self) -> Dict[str, Any]:
        """Serialize ground truth into JSON-safe structured dictionary."""
        data = asdict(self)
        data["mode"] = self.mode.value
        data["injected_missing_ids"] = sorted(
            self.injected_missing_ids, key=lambda x: str(x)
        )
        data["injected_corrupted_ids"] = sorted(
            self.injected_corrupted_ids, key=lambda x: str(x)
        )
        data["corrupted_record_field_pairs"] = [
            {"record_id": rid, "field": fld}
            for rid, fld in self.corrupted_record_field_pairs
        ]
        return data


@dataclass
class DeliveryTransportOutcome:
    """Outcome of SENT / RECEIVED stage failure injection (CF-07)."""

    sent_records: List[Dict[str, Any]]
    received_records: List[Dict[str, Any]]
    duplicate_extra_count: int
    duplicate_occurrence_counts: Dict[str, int]
    sent_but_not_received_ids: List[str]
    ground_truth: InjectionGroundTruth


class ControlledFailureInjector:
    """
    Applies stage-aware synthetic defects to pipeline records in memory
    using an isolated local RNG and records ground truth for evaluation.
    """

    def __init__(self, seed: int = 42, minimum_one: bool = True):
        self.seed = int(seed)
        self.minimum_one = minimum_one
        self.ground_truth = InjectionGroundTruth(seed=self.seed)

    def reset(self) -> None:
        """Reset injector to clean state."""
        self.ground_truth = InjectionGroundTruth(seed=self.seed)

    def _new_rng(self) -> random.Random:
        """Create an isolated local RNG instance without modifying global state."""
        return random.Random(self.seed)

    def _clean_ground_truth(
        self,
        experiment_id: Optional[str] = None,
        scenario_id: Optional[str] = None,
        records: Optional[Sequence[Dict[str, Any]]] = None,
    ) -> InjectionGroundTruth:
        schema = _collect_schema(records or [])
        return InjectionGroundTruth(
            enabled=False,
            experiment_id=experiment_id,
            scenario_id=scenario_id or "CLEAN",
            mode=FailureMode.CLEAN,
            seed=self.seed,
            original_schema=schema,
            modified_schema=list(schema),
            injection_stage=InjectionStage.NONE.value,
            defect_mechanism="NONE",
            scenario_label="Clean Baseline (No Injected Pipeline Defects)",
            description="Clean normal run (no synthetic defects).",
        )

    # -----------------------------------------------------------------
    # STAGE 1: EXTRACTION INJECTION (CF-01, CF-02, CF-03)
    # -----------------------------------------------------------------

    def inject_extraction_stage(
        self,
        records: List[Dict[str, Any]],
        mode: FailureMode,
        loss_percentage: float = 0.0,
        target_district: Optional[str] = None,
        target_state: Optional[str] = None,
        experiment_id: Optional[str] = None,
        scenario_id: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], InjectionGroundTruth]:
        """Inject CF-01 (5% truncation), CF-02 (30% loss), or CF-03 (geographic dropout) at extraction."""
        output_records = [deepcopy(r) for r in records]
        total_records = len(output_records)
        schema = _collect_schema(output_records)

        if mode == FailureMode.CLEAN or (
            mode == FailureMode.TRUNCATION_LOSS and loss_percentage <= 0.0
        ):
            gt = self._clean_ground_truth(experiment_id, scenario_id, output_records)
            self.ground_truth = gt
            return output_records, gt

        if mode == FailureMode.TRUNCATION_LOSS:
            drop_count = _compute_selection_count(
                total_records, loss_percentage, minimum_one=self.minimum_one
            )
            dropped = output_records[total_records - drop_count :]
            retained = output_records[: total_records - drop_count]

            dropped_id_strs = [
                rid for r in dropped if (rid := _extract_record_id_str(r)) is not None
            ]
            actual_pct = round((len(dropped) / total_records) * 100.0, 4) if total_records else 0.0

            gt = InjectionGroundTruth(
                enabled=True,
                experiment_id=experiment_id,
                scenario_id=scenario_id or ("CF-02" if loss_percentage >= 20.0 else "CF-01"),
                mode=FailureMode.TRUNCATION_LOSS,
                seed=self.seed,
                target_loss_percentage=float(loss_percentage),
                actual_affected_count=len(dropped),
                actual_affected_percentage=actual_pct,
                injected_missing_ids={_coerce_legacy_id(x) for x in dropped_id_strs},
                missing_record_ids=dropped_id_strs,
                original_schema=schema,
                modified_schema=list(schema),
                injection_stage=InjectionStage.EXTRACTED.value,
                defect_mechanism="RECORD_TRUNCATION",
                scenario_label="Source Extraction Truncation (Record Omission)",
                description=(
                    f"Source extraction truncated {len(dropped)} of {total_records} records "
                    f"(configured {loss_percentage}%, actual {actual_pct}%)."
                ),
            )
            self.ground_truth = gt
            return retained, gt

        if mode == FailureMode.GEOGRAPHIC_DROPOUT:
            district_clean = target_district.strip() if target_district else None
            state_clean = target_state.strip() if target_state else None
            if not district_clean and not state_clean:
                raise ValueError(
                    "GEOGRAPHIC_DROPOUT requires an explicit target_district or target_state."
                )

            dropped_id_strs: List[str] = []
            retained: List[Dict[str, Any]] = []

            for rec in output_records:
                dist_val = str(rec.get("district") or rec.get("district_name") or "").strip()
                state_val = str(rec.get("state") or rec.get("region_name") or "").strip()

                dist_match = bool(district_clean and dist_val.lower() == district_clean.lower())
                state_match = bool(state_clean and state_val.lower() == state_clean.lower())

                if (district_clean and state_clean and dist_match and state_match) or (
                    not (district_clean and state_clean) and (dist_match or state_match)
                ):
                    rid = _extract_record_id_str(rec)
                    if rid is not None:
                        dropped_id_strs.append(rid)
                else:
                    retained.append(rec)

            affected_count = total_records - len(retained)
            actual_pct = round((affected_count / total_records) * 100.0, 4) if total_records else 0.0
            criteria = {"district": district_clean, "state": state_clean}
            geo_label = ", ".join(
                f"{k}={v}" for k, v in criteria.items() if v is not None
            )

            gt = InjectionGroundTruth(
                enabled=True,
                experiment_id=experiment_id,
                scenario_id=scenario_id or "CF-03",
                mode=FailureMode.GEOGRAPHIC_DROPOUT,
                seed=self.seed,
                target_loss_percentage=actual_pct,
                actual_affected_count=affected_count,
                actual_affected_percentage=actual_pct,
                injected_missing_ids={_coerce_legacy_id(x) for x in dropped_id_strs},
                missing_record_ids=dropped_id_strs,
                dropped_geography=district_clean or state_clean,
                geographic_criteria=criteria,
                original_schema=schema,
                modified_schema=list(schema),
                injection_stage=InjectionStage.EXTRACTED.value,
                defect_mechanism="GEOGRAPHIC_RECORD_DROPOUT",
                scenario_label="Geographic Record Dropout (District/State Record Omission)",
                description=(
                    f"Silently omitted {affected_count} entire record(s) matching geography ({geo_label}); "
                    "surviving records retained intact geographic attributes."
                ),
            )
            self.ground_truth = gt
            return retained, gt

        raise ValueError(f"Mode {mode.value} is not an extraction-stage injection mode.")

    # -----------------------------------------------------------------
    # STAGE 2: TRANSFORMATION INJECTION (CF-04, CF-05)
    # -----------------------------------------------------------------

    def inject_transformation_stage(
        self,
        records: List[Dict[str, Any]],
        mode: FailureMode,
        loss_percentage: float = 0.0,
        target_fields: Optional[List[str]] = None,
        experiment_id: Optional[str] = None,
        scenario_id: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], InjectionGroundTruth]:
        """Inject CF-04 (attribute nullification) or CF-05 (transformation mapping loss) at transformation."""
        output_records = [deepcopy(r) for r in records]
        total_records = len(output_records)
        schema = _collect_schema(output_records)

        if mode == FailureMode.CLEAN or loss_percentage <= 0.0:
            gt = self._clean_ground_truth(experiment_id, scenario_id, output_records)
            self.ground_truth = gt
            return output_records, gt

        rng = self._new_rng()

        if mode == FailureMode.ATTRIBUTE_NULLIFICATION:
            available_cols = set(schema)
            if target_fields:
                fields_to_nullify = [f for f in target_fields if f in available_cols]
                if not fields_to_nullify:
                    fields_to_nullify = list(target_fields)
            else:
                candidates = [
                    "beds",
                    "doctors",
                    "coordinates",
                    "enrolment_age_0_5",
                    "enrolment_age_5_17",
                    "demographic_age_5_17",
                    "total_stock",
                    "stock",
                ]
                fields_to_nullify = [f for f in candidates if f in available_cols][:2]
                if not fields_to_nullify:
                    fields_to_nullify = ["beds", "doctors"]

            corrupt_count = _compute_selection_count(
                total_records, loss_percentage, minimum_one=self.minimum_one
            )
            corrupt_indices = sorted(rng.sample(range(total_records), corrupt_count))

            corrupted_id_strs: List[str] = []
            pairs: List[Tuple[str, str]] = []
            for idx in corrupt_indices:
                rec = output_records[idx]
                rid = _extract_record_id_str(rec)
                if rid is not None:
                    corrupted_id_strs.append(rid)
                for fld in fields_to_nullify:
                    rec[fld] = None
                    if rid is not None:
                        pairs.append((rid, fld))

            actual_pct = round((len(corrupt_indices) / total_records) * 100.0, 4) if total_records else 0.0
            geo_tokens = ("district", "state", "region", "coordinates", "pincode", "subdistrict", "lat", "lon", "geocode")
            has_geo_field = any(any(tok in fld.lower() for tok in geo_tokens) for fld in fields_to_nullify)

            gt = InjectionGroundTruth(
                enabled=True,
                experiment_id=experiment_id,
                scenario_id=scenario_id or "CF-04",
                mode=FailureMode.ATTRIBUTE_NULLIFICATION,
                seed=self.seed,
                target_loss_percentage=float(loss_percentage),
                actual_affected_count=len(corrupt_indices),
                actual_affected_percentage=actual_pct,
                injected_corrupted_ids={_coerce_legacy_id(x) for x in corrupted_id_strs},
                corrupted_record_ids=corrupted_id_strs,
                corrupted_fields=list(fields_to_nullify),
                corrupted_record_field_pairs=pairs,
                original_schema=schema,
                modified_schema=list(schema),
                injection_stage=InjectionStage.TRANSFORMED.value,
                defect_mechanism=(
                    "GEOGRAPHIC_ATTRIBUTE_NULLIFICATION"
                    if has_geo_field
                    else "ATTRIBUTE_NULLIFICATION"
                ),
                scenario_label=(
                    "Geographic Attribute Nullification (Geo Field Values Nullified, Records Retained)"
                    if has_geo_field
                    else "Attribute Nullification (Field Values Nullified, Records Retained)"
                ),
                description=(
                    f"Nullified fields {fields_to_nullify} on {len(corrupt_indices)} records "
                    f"(actual {actual_pct}%); record count preserved."
                ),
            )
            self.ground_truth = gt
            return output_records, gt

        if mode == FailureMode.TRANSFORMATION_MAPPING_LOSS:
            drop_count = _compute_selection_count(
                total_records, loss_percentage, minimum_one=self.minimum_one
            )
            drop_indices = set(rng.sample(range(total_records), drop_count))

            retained: List[Dict[str, Any]] = []
            dropped_id_strs: List[str] = []
            for idx, rec in enumerate(output_records):
                if idx in drop_indices:
                    rid = _extract_record_id_str(rec)
                    if rid is not None:
                        dropped_id_strs.append(rid)
                else:
                    retained.append(rec)

            actual_pct = round((len(drop_indices) / total_records) * 100.0, 4) if total_records else 0.0

            gt = InjectionGroundTruth(
                enabled=True,
                experiment_id=experiment_id,
                scenario_id=scenario_id or "CF-05",
                mode=FailureMode.TRANSFORMATION_MAPPING_LOSS,
                seed=self.seed,
                target_loss_percentage=float(loss_percentage),
                actual_affected_count=len(drop_indices),
                actual_affected_percentage=actual_pct,
                injected_missing_ids={_coerce_legacy_id(x) for x in dropped_id_strs},
                missing_record_ids=list(dropped_id_strs),
                transformation_dropped_ids=list(dropped_id_strs),
                original_schema=schema,
                modified_schema=list(schema),
                injection_stage=InjectionStage.TRANSFORMED.value,
                defect_mechanism="TRANSFORMATION_RECORD_DROP",
                scenario_label="Transformation Mapping Record Loss",
                description=(
                    f"Transformation mapping silently dropped {len(drop_indices)} records "
                    f"(actual {actual_pct}%) after extraction."
                ),
            )
            self.ground_truth = gt
            return retained, gt

        raise ValueError(f"Mode {mode.value} is not a transformation-stage injection mode.")

    # -----------------------------------------------------------------
    # STAGE 3: VALIDATION INJECTION (CF-06)
    # -----------------------------------------------------------------

    def inject_validation_stage(
        self,
        records: List[Dict[str, Any]],
        mode: FailureMode = FailureMode.SCHEMA_VIOLATION,
        loss_percentage: float = 0.0,
        subcase: str = SchemaViolationSubcase.VALUE_VIOLATION.value,
        removed_columns: Optional[List[str]] = None,
        renamed_columns: Optional[Dict[str, str]] = None,
        experiment_id: Optional[str] = None,
        scenario_id: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], InjectionGroundTruth]:
        """
        Inject CF-06 schema/value violation before validation.

        Subcases:
        - VALUE_VIOLATION: invalid numeric/domain values (e.g. negative beds, out-of-range coordinates)
        - STRUCTURAL_SCHEMA_VIOLATION: removes or renames required column(s) so SchemaMapper /
          CanonicalValidator detect structural schema breaking changes.
        """
        output_records = [deepcopy(r) for r in records]
        total_records = len(output_records)
        original_schema = _collect_schema(output_records)

        if mode == FailureMode.CLEAN or loss_percentage <= 0.0:
            gt = self._clean_ground_truth(experiment_id, scenario_id, output_records)
            self.ground_truth = gt
            return output_records, gt

        if mode != FailureMode.SCHEMA_VIOLATION:
            raise ValueError(f"Mode {mode.value} is not a validation-stage injection mode.")

        subcase_upper = str(subcase or SchemaViolationSubcase.VALUE_VIOLATION.value).upper()
        rng = self._new_rng()
        corrupt_count = _compute_selection_count(
            total_records, loss_percentage, minimum_one=self.minimum_one
        )
        corrupt_indices = sorted(rng.sample(range(total_records), corrupt_count))

        corrupted_id_strs: List[str] = []
        pairs: List[Tuple[str, str]] = []

        if subcase_upper == SchemaViolationSubcase.STRUCTURAL_SCHEMA_VIOLATION.value:
            cols_to_remove = list(removed_columns or [])
            cols_to_rename = dict(renamed_columns or {})
            if not cols_to_remove and not cols_to_rename:
                for req in ("entity_name", "state", "date", "commodity_name"):
                    if req in original_schema:
                        cols_to_rename = {req: f"{req}_renamed_breaking"}
                        break
                else:
                    cols_to_remove = [original_schema[0]] if original_schema else []

            affected_cols = sorted(set(cols_to_remove) | set(cols_to_rename.keys()))
            for idx in corrupt_indices:
                rec = output_records[idx]
                rid = _extract_record_id_str(rec)
                if rid is not None:
                    corrupted_id_strs.append(rid)
                for col in cols_to_remove:
                    if col in rec:
                        del rec[col]
                        if rid is not None:
                            pairs.append((rid, col))
                for old_col, new_col in cols_to_rename.items():
                    if old_col in rec:
                        rec[new_col] = rec.pop(old_col)
                        if rid is not None:
                            pairs.append((rid, old_col))

            altered_schema_set = set(original_schema) - set(cols_to_remove) - set(cols_to_rename.keys())
            altered_schema_set |= set(cols_to_rename.values())
            modified_schema = sorted(altered_schema_set)
            actual_pct = round((len(corrupt_indices) / total_records) * 100.0, 4) if total_records else 0.0

            gt = InjectionGroundTruth(
                enabled=True,
                experiment_id=experiment_id,
                scenario_id=scenario_id or "CF-06",
                mode=FailureMode.SCHEMA_VIOLATION,
                subcase=SchemaViolationSubcase.STRUCTURAL_SCHEMA_VIOLATION.value,
                seed=self.seed,
                target_loss_percentage=float(loss_percentage),
                actual_affected_count=len(corrupt_indices),
                actual_affected_percentage=actual_pct,
                injected_corrupted_ids={_coerce_legacy_id(x) for x in corrupted_id_strs},
                corrupted_record_ids=corrupted_id_strs,
                corrupted_fields=affected_cols,
                corrupted_record_field_pairs=pairs,
                original_schema=original_schema,
                modified_schema=modified_schema,
                injection_stage=InjectionStage.VALIDATED.value,
                defect_mechanism="STRUCTURAL_SCHEMA_VIOLATION",
                scenario_label="Structural Schema Violation (Column Drop/Rename)",
                description=(
                    f"Structural schema violation on {len(corrupt_indices)} records: "
                    f"removed={cols_to_remove}, renamed={cols_to_rename}."
                ),
            )
            self.ground_truth = gt
            return output_records, gt

        # Default subcase: VALUE_VIOLATION
        injected_fields: Set[str] = set()
        for idx in corrupt_indices:
            rec = output_records[idx]
            rid = _extract_record_id_str(rec)
            if rid is not None:
                corrupted_id_strs.append(rid)

            if "beds" in rec or "coordinates" in rec or "entity_name" in rec:
                rec["beds"] = -99.0
                rec["coordinates"] = "999.0, 999.0"
                injected_fields.update(["beds", "coordinates"])
                if rid is not None:
                    pairs.extend([(rid, "beds"), (rid, "coordinates")])
            elif "enrolment_age_0_5" in rec:
                rec["enrolment_age_0_5"] = -10
                injected_fields.add("enrolment_age_0_5")
                if rid is not None:
                    pairs.append((rid, "enrolment_age_0_5"))
            elif "demographic_age_5_17" in rec:
                rec["demographic_age_5_17"] = -10
                injected_fields.add("demographic_age_5_17")
                if rid is not None:
                    pairs.append((rid, "demographic_age_5_17"))
            elif "stock" in rec or "total_stock" in rec:
                fld = "stock" if "stock" in rec else "total_stock"
                rec[fld] = -50.0
                injected_fields.add(fld)
                if rid is not None:
                    pairs.append((rid, fld))

        actual_pct = round((len(corrupt_indices) / total_records) * 100.0, 4) if total_records else 0.0
        sorted_fields = sorted(injected_fields)

        gt = InjectionGroundTruth(
            enabled=True,
            experiment_id=experiment_id,
            scenario_id=scenario_id or "CF-06",
            mode=FailureMode.SCHEMA_VIOLATION,
            subcase=SchemaViolationSubcase.VALUE_VIOLATION.value,
            seed=self.seed,
            target_loss_percentage=float(loss_percentage),
            actual_affected_count=len(corrupt_indices),
            actual_affected_percentage=actual_pct,
            injected_corrupted_ids={_coerce_legacy_id(x) for x in corrupted_id_strs},
            corrupted_record_ids=corrupted_id_strs,
            corrupted_fields=sorted_fields,
            corrupted_record_field_pairs=pairs,
            original_schema=original_schema,
            modified_schema=list(original_schema),
            injection_stage=InjectionStage.VALIDATED.value,
            defect_mechanism="SCHEMA_VALUE_VIOLATION",
            scenario_label="Schema Value Violation (Validation Quarantine)",
            description=(
                f"Injected value violations ({sorted_fields}) on {len(corrupt_indices)} records "
                f"(actual {actual_pct}%)."
            ),
        )
        self.ground_truth = gt
        return output_records, gt

    # -----------------------------------------------------------------
    # STAGE 4: DELIVERY AND NETWORK TRANSPORT INJECTION (CF-07)
    # -----------------------------------------------------------------

    def inject_delivery_and_transport_stage(
        self,
        records: List[Dict[str, Any]],
        mode: FailureMode,
        loss_percentage: float = 0.0,
        duplicate_percentage: Optional[float] = None,
        transport_loss_percentage: Optional[float] = None,
        experiment_id: Optional[str] = None,
        scenario_id: Optional[str] = None,
    ) -> DeliveryTransportOutcome:
        """
        Inject CF-07 failures across SENT / RECEIVED stages:
        - DUPLICATE_INJECTION: delivers selected records >1 times before persistence UPSERT.
        - NETWORK_TRANSPORT_LOSS: marks records as SENT but drops selected records before RECEIVED.
        - DUPLICATE_AND_TRANSPORT_LOSS: applies both subcases cleanly in one experiment.
        """
        base_records = [deepcopy(r) for r in records]
        total_records = len(base_records)
        schema = _collect_schema(base_records)
        rng = self._new_rng()

        if mode == FailureMode.CLEAN:
            gt = self._clean_ground_truth(experiment_id, scenario_id, base_records)
            self.ground_truth = gt
            return DeliveryTransportOutcome(
                sent_records=base_records,
                received_records=[deepcopy(r) for r in base_records],
                duplicate_extra_count=0,
                duplicate_occurrence_counts={},
                sent_but_not_received_ids=[],
                ground_truth=gt,
            )

        if mode not in (
            FailureMode.DUPLICATE_INJECTION,
            FailureMode.NETWORK_TRANSPORT_LOSS,
            FailureMode.DUPLICATE_AND_TRANSPORT_LOSS,
        ):
            raise ValueError(f"Mode {mode.value} is not a delivery/transport-stage mode.")

        dup_pct = (
            float(duplicate_percentage)
            if duplicate_percentage is not None
            else (float(loss_percentage) if mode in (FailureMode.DUPLICATE_INJECTION, FailureMode.DUPLICATE_AND_TRANSPORT_LOSS) else 0.0)
        )
        net_pct = (
            float(transport_loss_percentage)
            if transport_loss_percentage is not None
            else (float(loss_percentage) if mode in (FailureMode.NETWORK_TRANSPORT_LOSS, FailureMode.DUPLICATE_AND_TRANSPORT_LOSS) else 0.0)
        )

        # Subcase A: Duplicate delivery
        sent_records = [deepcopy(r) for r in base_records]
        dup_id_strs: List[str] = []
        dup_occurrences: Dict[str, int] = {}

        if mode in (FailureMode.DUPLICATE_INJECTION, FailureMode.DUPLICATE_AND_TRANSPORT_LOSS):
            if dup_pct <= 0.0 and mode == FailureMode.DUPLICATE_INJECTION:
                dup_count = min(5, total_records)
            else:
                dup_count = _compute_selection_count(
                    total_records, dup_pct, minimum_one=self.minimum_one
                )
            dup_indices = sorted(rng.sample(range(total_records), dup_count)) if dup_count > 0 else []
            for idx in dup_indices:
                copy_rec = deepcopy(base_records[idx])
                sent_records.append(copy_rec)
                rid = _extract_record_id_str(copy_rec)
                if rid is not None:
                    dup_id_strs.append(rid)

            counts = Counter(
                rid for r in sent_records if (rid := _extract_record_id_str(r)) is not None
            )
            dup_occurrences = {rid: cnt for rid, cnt in counts.items() if cnt > 1}

        # Subcase B: Network transport loss (SENT -> RECEIVED)
        lost_id_strs: List[str] = []
        lost_id_set: Set[str] = set()
        if mode in (FailureMode.NETWORK_TRANSPORT_LOSS, FailureMode.DUPLICATE_AND_TRANSPORT_LOSS) and net_pct > 0.0:
            eligible_indices = [
                i for i, r in enumerate(base_records)
                if _extract_record_id_str(r) not in set(dup_id_strs)
            ]
            if not eligible_indices:
                eligible_indices = list(range(total_records))
            drop_count = _compute_selection_count(
                total_records, net_pct, minimum_one=self.minimum_one
            )
            drop_count = min(drop_count, len(eligible_indices))
            lost_indices = sorted(rng.sample(eligible_indices, drop_count)) if drop_count > 0 else []
            for idx in lost_indices:
                rid = _extract_record_id_str(base_records[idx])
                if rid is not None:
                    lost_id_strs.append(rid)
                    lost_id_set.add(rid)

        received_records = [
            deepcopy(r)
            for r in sent_records
            if _extract_record_id_str(r) not in lost_id_set
        ]

        duplicate_extra = len(dup_id_strs)
        affected_unique = len(set(dup_id_strs) | lost_id_set)
        actual_pct = round((affected_unique / total_records) * 100.0, 4) if total_records else 0.0

        subcase_label = (
            "DUPLICATE_DELIVERY"
            if mode == FailureMode.DUPLICATE_INJECTION
            else "NETWORK_TRANSPORT_LOSS"
            if mode == FailureMode.NETWORK_TRANSPORT_LOSS
            else "DUPLICATE_AND_TRANSPORT_LOSS"
        )

        gt = InjectionGroundTruth(
            enabled=(duplicate_extra > 0 or len(lost_id_strs) > 0),
            experiment_id=experiment_id,
            scenario_id=scenario_id or "CF-07",
            mode=mode,
            subcase=subcase_label,
            seed=self.seed,
            target_loss_percentage=float(loss_percentage or max(dup_pct, net_pct)),
            actual_affected_count=affected_unique,
            actual_affected_percentage=actual_pct,
            injected_missing_ids={_coerce_legacy_id(x) for x in lost_id_strs},
            injected_duplicate_ids=[_coerce_legacy_id(x) for x in dup_id_strs],
            missing_record_ids=list(lost_id_strs),
            duplicate_record_ids=list(dup_id_strs),
            duplicate_occurrence_counts=dup_occurrences,
            sent_but_not_received_ids=list(lost_id_strs),
            original_schema=schema,
            modified_schema=list(schema),
            injection_stage=InjectionStage.SENT_RECEIVED.value,
            defect_mechanism=subcase_label,
            scenario_label=f"Transport & Delivery Injection ({subcase_label})",
            description=(
                f"Transport stage injection ({subcase_label}): "
                f"{duplicate_extra} duplicate deliveries, {len(lost_id_strs)} sent-but-not-received records."
            ),
        )
        self.ground_truth = gt
        return DeliveryTransportOutcome(
            sent_records=sent_records,
            received_records=received_records,
            duplicate_extra_count=duplicate_extra,
            duplicate_occurrence_counts=dup_occurrences,
            sent_but_not_received_ids=lost_id_strs,
            ground_truth=gt,
        )

    # -----------------------------------------------------------------
    # STAGE 5: PERSISTENCE INJECTION (CF-08)
    # -----------------------------------------------------------------

    def inject_persistence_stage(
        self,
        records: List[Dict[str, Any]],
        mode: FailureMode = FailureMode.PARTIAL_PERSISTENCE,
        loss_percentage: float = 0.0,
        experiment_id: Optional[str] = None,
        scenario_id: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], InjectionGroundTruth]:
        """
        Inject CF-08 partial destination persistence failure.

        All input `records` have reached RECEIVED; selected records are deliberately
        skipped before calling destination storage persistence.
        Returns (records_to_persist, skipped_records, ground_truth).
        """
        output_records = [deepcopy(r) for r in records]
        total_records = len(output_records)
        schema = _collect_schema(output_records)

        if mode == FailureMode.CLEAN or loss_percentage <= 0.0:
            gt = self._clean_ground_truth(experiment_id, scenario_id, output_records)
            self.ground_truth = gt
            return output_records, [], gt

        if mode != FailureMode.PARTIAL_PERSISTENCE:
            raise ValueError(f"Mode {mode.value} is not a persistence-stage injection mode.")

        rng = self._new_rng()
        skip_count = _compute_selection_count(
            total_records, loss_percentage, minimum_one=self.minimum_one
        )
        skip_indices = set(rng.sample(range(total_records), skip_count))

        records_to_persist: List[Dict[str, Any]] = []
        skipped_records: List[Dict[str, Any]] = []
        skipped_id_strs: List[str] = []

        for idx, rec in enumerate(output_records):
            if idx in skip_indices:
                skipped_records.append(rec)
                rid = _extract_record_id_str(rec)
                if rid is not None:
                    skipped_id_strs.append(rid)
            else:
                records_to_persist.append(rec)

        actual_pct = round((len(skipped_records) / total_records) * 100.0, 4) if total_records else 0.0

        gt = InjectionGroundTruth(
            enabled=True,
            experiment_id=experiment_id,
            scenario_id=scenario_id or "CF-08",
            mode=FailureMode.PARTIAL_PERSISTENCE,
            seed=self.seed,
            target_loss_percentage=float(loss_percentage),
            actual_affected_count=len(skipped_records),
            actual_affected_percentage=actual_pct,
            injected_missing_ids={_coerce_legacy_id(x) for x in skipped_id_strs},
            missing_record_ids=list(skipped_id_strs),
            received_but_not_persisted_ids=list(skipped_id_strs),
            original_schema=schema,
            modified_schema=list(schema),
            injection_stage=InjectionStage.PERSISTED.value,
            defect_mechanism="PARTIAL_DESTINATION_PERSISTENCE",
            scenario_label="Partial Destination Persistence (Skipped UPSERT)",
            description=(
                f"Skipped destination persistence for {len(skipped_records)} of {total_records} "
                f"received records (actual {actual_pct}%)."
            ),
        )
        self.ground_truth = gt
        return records_to_persist, skipped_records, gt

    # -----------------------------------------------------------------
    # BACKWARD-COMPATIBLE UNIFIED ENTRYPOINT
    # -----------------------------------------------------------------

    def apply(
        self,
        records: List[Dict[str, Any]],
        mode: FailureMode = FailureMode.CLEAN,
        loss_percentage: float = 0.0,
        target_fields: Optional[List[str]] = None,
        target_district: Optional[str] = None,
        target_state: Optional[str] = None,
        subcase: str = SchemaViolationSubcase.VALUE_VIOLATION.value,
        removed_columns: Optional[List[str]] = None,
        renamed_columns: Optional[Dict[str, str]] = None,
        experiment_id: Optional[str] = None,
        scenario_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Apply controlled defect injection directly to a list of records.
        Preserves backward compatibility while delegating to stage-aware methods.
        """
        if mode == FailureMode.CLEAN or (
            loss_percentage <= 0
            and mode not in (FailureMode.GEOGRAPHIC_DROPOUT, FailureMode.DUPLICATE_INJECTION)
        ):
            self.ground_truth = self._clean_ground_truth(experiment_id, scenario_id, records)
            return [deepcopy(r) for r in records]

        if mode in (FailureMode.TRUNCATION_LOSS, FailureMode.GEOGRAPHIC_DROPOUT):
            out, _ = self.inject_extraction_stage(
                records=records,
                mode=mode,
                loss_percentage=loss_percentage,
                target_district=target_district,
                target_state=target_state,
                experiment_id=experiment_id,
                scenario_id=scenario_id,
            )
            return out

        if mode in (FailureMode.ATTRIBUTE_NULLIFICATION, FailureMode.TRANSFORMATION_MAPPING_LOSS):
            out, _ = self.inject_transformation_stage(
                records=records,
                mode=mode,
                loss_percentage=loss_percentage,
                target_fields=target_fields,
                experiment_id=experiment_id,
                scenario_id=scenario_id,
            )
            return out

        if mode == FailureMode.SCHEMA_VIOLATION:
            out, _ = self.inject_validation_stage(
                records=records,
                mode=mode,
                loss_percentage=loss_percentage,
                subcase=subcase,
                removed_columns=removed_columns,
                renamed_columns=renamed_columns,
                experiment_id=experiment_id,
                scenario_id=scenario_id,
            )
            return out

        if mode in (
            FailureMode.DUPLICATE_INJECTION,
            FailureMode.NETWORK_TRANSPORT_LOSS,
            FailureMode.DUPLICATE_AND_TRANSPORT_LOSS,
        ):
            outcome = self.inject_delivery_and_transport_stage(
                records=records,
                mode=mode,
                loss_percentage=loss_percentage,
                experiment_id=experiment_id,
                scenario_id=scenario_id,
            )
            return (
                outcome.sent_records
                if mode == FailureMode.DUPLICATE_INJECTION
                else outcome.received_records
            )

        if mode == FailureMode.PARTIAL_PERSISTENCE:
            persisted, _, _ = self.inject_persistence_stage(
                records=records,
                mode=mode,
                loss_percentage=loss_percentage,
                experiment_id=experiment_id,
                scenario_id=scenario_id,
            )
            return persisted

        return [deepcopy(r) for r in records]
