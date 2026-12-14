
"""
Loads dataset-specific quality baselines.

Only APPROVED baselines are trusted by default.
PENDING_REVIEW baselines are deliberately skipped.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


BASELINE_FILES = {
    "canonical_hospital_directory":
        "canonical_hospital_directory_baseline_v1.json",

    "canonical_aadhar":
        "canonical_aadhar_baseline_v1.json",

    "canonical_aadhar_demographic":
        "canonical_aadhar_demographic_baseline_v1.json",

    "commodity_stock_canonical":
        "commodity_stock_canonical_baseline_v1.json",
}


DATASET_ALIASES = {
    # Hospital
    "hospital": "canonical_hospital_directory",
    "hospital_directory": "canonical_hospital_directory",
    "canonical_hospital_directory": "canonical_hospital_directory",

    # Aadhaar enrolment
    "aadhaar_enrolment": "canonical_aadhar",
    "canonical_aadhar": "canonical_aadhar",

    # Aadhaar demographic
    "aadhaar_demographic": "canonical_aadhar_demographic",
    "canonical_aadhar_demographic": "canonical_aadhar_demographic",

    # Commodity
    "commodity_stock": "commodity_stock_canonical",
    "commodity_stock_canonical": "commodity_stock_canonical",
}


def normalize_dataset_name(dataset_name: str) -> str:
    """Convert dataset aliases to their canonical names."""
    name = str(dataset_name).strip().lower()
    if name in ("canonical_hospital", "canonical-hospital", "canonical hospital", "canonicalhospital"):
        raise ValueError(
            f"Obsolete dataset identifier '{dataset_name}' is rejected. "
            f"Use 'canonical_hospital_directory' instead."
        )
    return DATASET_ALIASES.get(name, name)


class BaselineLoader:
    """Loads and validates baseline JSON files."""

    def __init__(
        self,
        baseline_dir: Optional[str] = None,
        allow_pending: bool = False,
    ):
        project_root = Path(__file__).resolve().parent.parent

        self.baseline_dir = (
            Path(baseline_dir)
            if baseline_dir
            else project_root / "data" / "baselines"
        )

        self.allow_pending = allow_pending
        self.loaded_baselines: Dict[str, Dict[str, Any]] = {}
        self.unavailable_baselines: Dict[str, str] = {}

    def load_one(self, dataset_name: str) -> Optional[Dict[str, Any]]:
        """Load one dataset baseline if it is trusted."""

        canonical_name = normalize_dataset_name(dataset_name)
        filename = BASELINE_FILES.get(canonical_name)

        if not filename:
            self.unavailable_baselines[canonical_name] = (
                "No baseline file is configured for this dataset."
            )
            return None

        file_path = self.baseline_dir / filename

        if not file_path.exists():
            self.unavailable_baselines[canonical_name] = (
                f"Baseline file not found: {file_path}"
            )
            return None

        try:
            with file_path.open("r", encoding="utf-8") as file:
                baseline = json.load(file)

        except (OSError, json.JSONDecodeError) as exc:
            self.unavailable_baselines[canonical_name] = (
                f"Could not read baseline: {exc}"
            )
            logger.error(
                "Could not load baseline for %s: %s",
                canonical_name,
                exc,
            )
            return None

        if not isinstance(baseline, dict):
            self.unavailable_baselines[canonical_name] = (
                "Baseline JSON must contain an object."
            )
            return None

        approval_status = str(
            baseline.get("approval_status", "")
        ).strip().upper()

        if approval_status != "APPROVED" and not self.allow_pending:
            self.unavailable_baselines[canonical_name] = (
                f"Baseline approval status is "
                f"{approval_status or 'MISSING'}. "
                "Only APPROVED baselines are trusted."
            )
            return None

        if not isinstance(baseline.get("null_rates_pct"), dict):
            self.unavailable_baselines[canonical_name] = (
                "Baseline is missing the null_rates_pct section."
            )
            return None

        if not isinstance(baseline.get("unique_counts"), dict):
            self.unavailable_baselines[canonical_name] = (
                "Baseline is missing the unique_counts section."
            )
            return None

        baseline_dataset = normalize_dataset_name(
            baseline.get("dataset_name", canonical_name)
        )

        if baseline_dataset != canonical_name:
            self.unavailable_baselines[canonical_name] = (
                "Dataset name inside the baseline does not match its file."
            )
            return None

        self.loaded_baselines[canonical_name] = baseline
        self.unavailable_baselines.pop(canonical_name, None)

        logger.info(
            "Loaded approved baseline for dataset: %s",
            canonical_name,
        )

        return baseline

    def load_all(self) -> Dict[str, Dict[str, Any]]:
        """Load all configured dataset baselines."""

        self.loaded_baselines.clear()
        self.unavailable_baselines.clear()

        for dataset_name in BASELINE_FILES:
            self.load_one(dataset_name)

        return self.loaded_baselines

    def get(self, dataset_name: str) -> Optional[Dict[str, Any]]:
        """Return an already-loaded baseline, loading it if necessary."""

        canonical_name = normalize_dataset_name(dataset_name)

        if canonical_name in self.loaded_baselines:
            return self.loaded_baselines[canonical_name]

        return self.load_one(canonical_name)

    def get_status(self) -> Dict[str, Any]:
        """Return baseline loading status for diagnostics or dashboard use."""

        return {
            "baseline_directory": str(self.baseline_dir),
            "loaded_datasets": list(self.loaded_baselines.keys()),
            "unavailable_datasets": dict(self.unavailable_baselines),
            "allow_pending": self.allow_pending,
        }
