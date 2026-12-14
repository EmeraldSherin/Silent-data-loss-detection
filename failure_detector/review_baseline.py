
"""
Review and explicitly approve dataset quality baselines.

Approval is permitted only after structural validation.
Pending baselines remain untrusted by the normal BaselineLoader.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import tempfile

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from failure_detector.baseline_loader import (
    BASELINE_FILES,
    normalize_dataset_name,
)

logger = logging.getLogger(__name__)

BASELINE_DIR = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "baselines"
)


def read_baseline(path: Path) -> dict[str, Any] | None:
    """Read a baseline JSON file safely."""
    if not path.exists():
        print(f"\nBaseline file not found: {path}")
        return None

    try:
        with path.open("r", encoding="utf-8") as file:
            data = json.load(file)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"\nCould not read {path.name}: {exc}")
        return None

    if not isinstance(data, dict):
        print(f"\nInvalid baseline: {path.name} must contain a JSON object.")
        return None

    return data


def validate_for_approval(
    data: dict[str, Any],
    expected_dataset: str,
) -> list[str]:
    """
    Check whether a baseline is structurally eligible for approval.

    This does not independently verify the source CSV. That review
    must already have been completed before an operator approves it.
    """
    errors: list[str] = []

    try:
        actual_dataset = normalize_dataset_name(
            data.get("dataset_name", "")
        )
    except ValueError as exc:
        errors.append(str(exc))
        actual_dataset = ""

    if actual_dataset != expected_dataset:
        errors.append(
            "Dataset identity does not match the selected baseline."
        )

    for field in ("schema_version", "baseline_version"):
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            errors.append(f"Missing or invalid '{field}'.")

    for field in ("expected_records", "field_count"):
        value = data.get(field)
        if (
            isinstance(value, bool)
            or not isinstance(value, int)
            or value <= 0
        ):
            errors.append(
                f"'{field}' must be a positive integer."
            )

    required_sections = (
        "null_rates_pct",
        "unique_counts",
        "numeric_stats",
        "date_stats",
        "identifier_stats",
    )

    for section in required_sections:
        if not isinstance(data.get(section), dict):
            errors.append(
                f"Missing or invalid '{section}' section."
            )

    null_rates = data.get("null_rates_pct")
    if isinstance(null_rates, dict):
        if not null_rates:
            errors.append("'null_rates_pct' cannot be empty.")

        for field, rate in null_rates.items():
            if (
                isinstance(rate, bool)
                or not isinstance(rate, (int, float))
                or not 0 <= rate <= 100
            ):
                errors.append(
                    f"Invalid null rate for field '{field}': {rate!r}."
                )

    unique_counts = data.get("unique_counts")
    if isinstance(unique_counts, dict) and not unique_counts:
        errors.append("'unique_counts' cannot be empty.")

    numeric_stats = data.get("numeric_stats")
    if isinstance(numeric_stats, dict):
        for field, stats in numeric_stats.items():
            if not isinstance(stats, dict):
                errors.append(
                    f"Numeric statistics for '{field}' must be an object."
                )

    date_stats = data.get("date_stats")
    if isinstance(date_stats, dict):
        for field, stats in date_stats.items():
            if not isinstance(stats, dict):
                errors.append(
                    f"Date statistics for '{field}' must be an object."
                )

    identifier_stats = data.get("identifier_stats")
    if isinstance(identifier_stats, dict):
        if not identifier_stats:
            errors.append("'identifier_stats' cannot be empty.")

    approval_status = str(
        data.get("approval_status", "")
    ).strip().upper()

    if approval_status not in ("PENDING_REVIEW", "APPROVED"):
        errors.append(
            f"Unsupported approval status: "
            f"{approval_status or 'MISSING'}."
        )

    return errors


def review_baseline(filename: str) -> None:
    """Display baseline metadata and quality statistics."""
    path = BASELINE_DIR / filename
    data = read_baseline(path)

    if data is None:
        return

    print("\n" + "=" * 65)
    print("DATASET:", data.get("dataset_name"))
    print("FILE:", filename)
    print("=" * 65)

    print("Approval:", data.get("approval_status"))
    print("Version:", data.get("baseline_version"))
    print("Expected records:", data.get("expected_records"))
    print("Field count:", data.get("field_count"))

    print("\nIDENTIFIER STATISTICS")
    print(json.dumps(data.get("identifier_stats", {}), indent=2))

    print("\nNULL RATES (%)")
    for field, rate in data.get("null_rates_pct", {}).items():
        print(f"{field}: {rate}%")

    print("\nUNIQUE COUNTS")
    for field, details in data.get("unique_counts", {}).items():
        print(f"{field}: {details}")

    print("\nNUMERIC STATISTICS")
    for field, details in data.get("numeric_stats", {}).items():
        print(f"{field}: {details}")

    print("\nDATE STATISTICS")
    print(json.dumps(data.get("date_stats", {}), indent=2))

    print("\nMAPPING AUDIT")
    print(json.dumps(data.get("mapping_audit", {}), indent=2))

    print("\n" + "=" * 65)


def approve_baseline(
    dataset_name: str,
    approved_by: str,
) -> bool:
    """Validate and explicitly approve one baseline."""
    try:
        canonical_name = normalize_dataset_name(dataset_name)
    except ValueError as exc:
        print(f"Approval rejected: {exc}")
        return False

    filename = BASELINE_FILES.get(canonical_name)
    if filename is None:
        print(f"Approval rejected: unknown dataset '{dataset_name}'.")
        return False

    approved_by = approved_by.strip()
    if not approved_by:
        print("Approval rejected: approved_by cannot be empty.")
        return False

    path = BASELINE_DIR / filename
    data = read_baseline(path)

    if data is None:
        return False

    errors = validate_for_approval(data, canonical_name)

    if errors:
        print("\nBASELINE VALIDATION FAILED")
        for error in errors:
            print(f"- {error}")
        print("\nNo changes were made.")
        return False

    if str(data.get("approval_status", "")).upper() == "APPROVED":
        print(f"\n{canonical_name} is already APPROVED.")
        print("No changes were made.")
        return False

    print("\nBASELINE APPROVAL REVIEW")
    print(f"Dataset: {canonical_name}")
    print(f"File: {filename}")
    print(f"Records: {data['expected_records']}")
    print(f"Version: {data['baseline_version']}")
    print(f"Approved by: {approved_by}")
    print("\nStructural validation passed.")
    print(
        "Confirm that source CSV comparison and anomaly investigation "
        "have also been completed."
    )

    confirmation = input(
        "\nType APPROVE to approve this baseline: "
    ).strip()

    if confirmation != "APPROVE":
        print("\nApproval cancelled. No changes were made.")
        return False

    # Preserve the original file before changing its approval status.
    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )
    backup_path = path.with_name(
        f"{path.stem}.{timestamp}.pre_approval.bak"
    )

    try:
        shutil.copy2(path, backup_path)

        data["approval_status"] = "APPROVED"
        data["approved_at"] = datetime.now(
            timezone.utc
        ).isoformat()
        data["approved_by"] = approved_by

        # Write to a temporary file in the same directory, then replace.
        file_descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{path.stem}_",
            suffix=".tmp",
            dir=str(path.parent),
        )

        try:
            with os.fdopen(
                file_descriptor,
                "w",
                encoding="utf-8",
            ) as temporary_file:
                json.dump(
                    data,
                    temporary_file,
                    indent=2,
                    ensure_ascii=False,
                )
                temporary_file.write("\n")
                temporary_file.flush()
                os.fsync(temporary_file.fileno())

            os.replace(temporary_name, path)

        except Exception:
            if os.path.exists(temporary_name):
                os.remove(temporary_name)
            raise

    except Exception as exc:
        print(f"\nApproval failed: {exc}")
        print(f"Original backup, if created: {backup_path}")
        return False

    print("\nBASELINE APPROVED SUCCESSFULLY")
    print(f"Dataset: {canonical_name}")
    print(f"Backup: {backup_path.name}")
    print(f"Approved by: {approved_by}")
    print(f"Approved at: {data['approved_at']}")

    return True


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Review and approve dataset quality baselines."
    )

    parser.add_argument(
        "--approve",
        metavar="DATASET",
        help="Approve one dataset baseline after validation.",
    )

    parser.add_argument(
        "--approved-by",
        default="",
        help="Name or role of the person approving the baseline.",
    )

    args = parser.parse_args()

    if args.approve:
        approve_baseline(args.approve, args.approved_by)
        return

    for filename in BASELINE_FILES.values():
        review_baseline(filename)


if __name__ == "__main__":
    main()
