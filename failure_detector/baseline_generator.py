
"""
Static Quality Baseline Generator.

Creates independent static reference profiles from original raw CSV files.

Important:
- Reads original source datasets, not destination records.
- Does not run Pydantic validation or discard records.
- Does not inject simulated failures.
- Preserves pre-existing source nulls and invalid values.
- Generates one baseline per dataset.
- Uses chunk processing to limit memory usage.
"""

from __future__ import annotations

import json
import logging
import math
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import numpy as np
import pandas as pd

from interoperability.mapping import (
    SchemaMapper,
    normalize_dataset_name,
)
from interoperability.schemas import (
    SCHEMA_VERSION,
    get_canonical_schema,
)


logger = logging.getLogger("failure_detector.baseline_generator")


# ============================================================
# 1. PROJECT PATHS AND DATASET CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

RAW_DATA_DIRECTORY = (
    PROJECT_ROOT / "data" / "raw"
    if (PROJECT_ROOT / "data" / "raw").exists()
    else Path(r"D:\fyp_dataset")
)

BASELINE_OUTPUT_DIRECTORY = (
    PROJECT_ROOT / "data" / "baselines"
)

DATASET_FILES = {
    "canonical_hospital_directory": {
        "filename": "hospital_directory.csv",
        "source_system": "HOSPITAL_DIRECTORY",
        "identifier_field": "record_id",
    },
    "canonical_aadhar": {
        "filename": "api_data_aadhar_enrolment_0_500000.csv",
        "source_system": "UIDAI_API",
        "identifier_field": "source_row_number",
    },
    "canonical_aadhar_demographic": {
        "filename": "api_data_aadhar_demographic_0_500000.csv",
        "source_system": "UIDAI_API",
        "identifier_field": "source_row_number",
    },
    "commodity_stock_canonical": {
        "filename": "commodity.csv",
        "source_system": "commodity_stock_csv",
        "identifier_field": "source_record_id",
    },
}


CATEGORY_FIELDS = {
    "canonical_hospital_directory": [
        "state",
        "district",
        "category",
        "care_type",
    ],
    "canonical_aadhar": [
        "state",
        "district",
        "pincode",
    ],
    "canonical_aadhar_demographic": [
        "state",
        "district",
        "pincode",
    ],
    "commodity_stock_canonical": [
        "commodity_id",
        "commodity_name",
        "region_name",
        "district_name",
    ],
}


DATE_FIELDS = {
    "canonical_hospital_directory": [],
    "canonical_aadhar": ["date"],
    "canonical_aadhar_demographic": ["date"],
    "commodity_stock_canonical": ["observation_date"],
}


NUMERIC_FIELDS = {
    "canonical_hospital_directory": [
        "record_id",
        "pincode",
        "beds",
        "doctors",
    ],
    "canonical_aadhar": [
        "source_row_number",
        "pincode",
        "enrolment_age_0_5",
        "enrolment_age_5_17",
        "enrolment_age_18_plus",
        "total_enrolments",
    ],
    "canonical_aadhar_demographic": [
        "source_row_number",
        "pincode",
        "demographic_age_5_17",
        "demographic_age_18_plus",
    ],
    "commodity_stock_canonical": [
        "day_of_month",
        "month",
        "year",
        "total_stock",
        "commodity_stock",
        "stock",
    ],
}


# ============================================================
# 2. SAFE VALUE HELPERS
# ============================================================

def is_null(value: Any) -> bool:
    """Return True for scalar null values."""

    if value is None:
        return True

    try:
        result = pd.isna(value)
        return bool(result)
    except (TypeError, ValueError):
        return False


def json_safe(value: Any) -> Any:
    """Convert NumPy and Pandas values into JSON-safe values."""

    if is_null(value):
        return None

    if isinstance(value, np.integer):
        return int(value)

    if isinstance(value, np.floating):
        value = float(value)

    if isinstance(value, float):
        return value if math.isfinite(value) else None

    if isinstance(value, np.bool_):
        return bool(value)

    if isinstance(value, (pd.Timestamp, datetime)):
        return value.isoformat()

    if isinstance(value, (str, int, bool)):
        return value

    return str(value)


def clean_for_json(data: Any) -> Any:
    """Recursively clean data before JSON serialization."""

    if isinstance(data, dict):
        return {
            str(key): clean_for_json(value)
            for key, value in data.items()
        }

    if isinstance(data, list):
        return [
            clean_for_json(value)
            for value in data
        ]

    if isinstance(data, tuple):
        return [
            clean_for_json(value)
            for value in data
        ]

    return json_safe(data)


# ============================================================
# 3. BASELINE ACCUMULATOR
# ============================================================

class DatasetBaselineAccumulator:
    """Accumulate quality statistics across CSV chunks."""

    def __init__(
        self,
        dataset_name: str,
        identifier_field: str,
    ):
        self.dataset_name = normalize_dataset_name(dataset_name)
        self.identifier_field = identifier_field

        if self.dataset_name not in DATASET_FILES:
            raise ValueError(
                f"Unsupported dataset: {self.dataset_name}"
            )

        self.total_records = 0

        # Obtain every expected field from the canonical schema.
        schema_model = get_canonical_schema(
            self._schema_name()
        )

        self.expected_fields = list(
            schema_model.model_fields.keys()
        )

        self.field_null_counts = Counter()

        self.unique_values = {
            field: set()
            for field in CATEGORY_FIELDS[self.dataset_name]
        }

        # Identifier tracking.
        self.identifier_values = set()
        self.duplicate_identifier_count = 0
        self.null_identifier_count = 0

        # Numeric statistics.
        self.numeric_stats = {
            field: {
                "count": 0,
                "null_count": 0,
                "invalid_count": 0,
                "sum": 0.0,
                "sum_squares": 0.0,
                "min": None,
                "max": None,
            }
            for field in NUMERIC_FIELDS[self.dataset_name]
        }

        # Date statistics.
        self.date_stats = {
            field: {
                "valid_count": 0,
                "null_count": 0,
                "invalid_count": 0,
                "min": None,
                "max": None,
            }
            for field in DATE_FIELDS[self.dataset_name]
        }

    def _schema_name(self) -> str:
        """Return the schema registry key for this dataset."""

        schema_names = {
            "canonical_hospital_directory": "hospital",
            "canonical_aadhar": "aadhaar_enrolment",
            "canonical_aadhar_demographic": "aadhaar_demographic",
            "commodity_stock_canonical": "commodity_stock",
        }

        return schema_names[self.dataset_name]

    # --------------------------------------------------------
    # UPDATE ACCUMULATED STATISTICS
    # --------------------------------------------------------

    def update(self, records: list[Dict[str, Any]]) -> None:
        """Add mapped records to the baseline statistics."""

        for record in records:
            self.total_records += 1

            # Count nulls for EVERY expected canonical field.
            # Missing keys are treated as null.
            for field in self.expected_fields:
                if is_null(record.get(field)):
                    self.field_null_counts[field] += 1

            # Identifier uniqueness.
            identifier = record.get(self.identifier_field)

            if is_null(identifier):
                self.null_identifier_count += 1
            else:
                identifier = str(identifier).strip()

                if not identifier:
                    self.null_identifier_count += 1
                elif identifier in self.identifier_values:
                    self.duplicate_identifier_count += 1
                else:
                    self.identifier_values.add(identifier)

            # Categorical distinct counts.
            for field in self.unique_values:
                value = record.get(field)

                if not is_null(value):
                    self.unique_values[field].add(
                        str(value).strip()
                    )

            # Numeric statistics.
            for field, stats in self.numeric_stats.items():
                value = record.get(field)

                if is_null(value):
                    stats["null_count"] += 1
                    continue

                try:
                    number = float(value)
                except (TypeError, ValueError):
                    stats["invalid_count"] += 1
                    continue

                if not math.isfinite(number):
                    stats["invalid_count"] += 1
                    continue

                stats["count"] += 1
                stats["sum"] += number
                stats["sum_squares"] += number * number

                stats["min"] = (
                    number
                    if stats["min"] is None
                    else min(stats["min"], number)
                )

                stats["max"] = (
                    number
                    if stats["max"] is None
                    else max(stats["max"], number)
                )

            # Date ranges and parse failures.
            for field, stats in self.date_stats.items():
                value = record.get(field)

                if is_null(value):
                    stats["null_count"] += 1
                    continue

                parsed = pd.to_datetime(
                    value,
                    errors="coerce",
                    format="%Y-%m-%d",
                )

                if pd.isna(parsed):
                    stats["invalid_count"] += 1
                    continue

                stats["valid_count"] += 1

                # Normalize to date-only ISO format.
                date_value = parsed.strftime("%Y-%m-%d")

                if (
                    stats["min"] is None
                    or date_value < stats["min"]
                ):
                    stats["min"] = date_value

                if (
                    stats["max"] is None
                    or date_value > stats["max"]
                ):
                    stats["max"] = date_value

    # --------------------------------------------------------
    # BUILD FINAL BASELINE
    # --------------------------------------------------------

    def build(self) -> Dict[str, Any]:
        """Build the final baseline statistics dictionary."""

        null_rates_pct = {}

        for field in self.expected_fields:
            null_count = self.field_null_counts[field]

            null_rates_pct[field] = (
                round(
                    (null_count / self.total_records) * 100.0,
                    6,
                )
                if self.total_records
                else 0.0
            )

        numeric_summary = {}

        for field, stats in self.numeric_stats.items():
            count = stats["count"]

            if count == 0:
                mean = None
                standard_deviation = None
            else:
                mean = stats["sum"] / count

                variance = max(
                    0.0,
                    (stats["sum_squares"] / count)
                    - (mean * mean),
                )

                standard_deviation = math.sqrt(variance)

            numeric_summary[field] = {
                "count": count,
                "null_count": stats["null_count"],
                "invalid_count": stats["invalid_count"],
                "min": stats["min"],
                "max": stats["max"],
                "mean": (
                    round(mean, 6)
                    if mean is not None
                    else None
                ),
                "std": (
                    round(standard_deviation, 6)
                    if standard_deviation is not None
                    else None
                ),
            }

        category_summary = {
            field: {
                "unique_count": len(values),
            }
            for field, values in self.unique_values.items()
        }

        return {
            "dataset_name": self.dataset_name,
            "schema_version": SCHEMA_VERSION,
            "baseline_type": "STATIC_REFERENCE",
            "baseline_method": "VERIFIED_RAW_SOURCE_PROFILE",
            "expected_records": self.total_records,
            "field_count": len(self.expected_fields),
            "null_rates_pct": null_rates_pct,
            "unique_counts": category_summary,
            "numeric_stats": numeric_summary,
            "date_stats": self.date_stats,
            "identifier_stats": {
                "field": self.identifier_field,
                "unique_count": len(self.identifier_values),
                "duplicate_count": self.duplicate_identifier_count,
                "null_count": self.null_identifier_count,
            },
        }


# ============================================================
# 4. STATIC BASELINE GENERATOR
# ============================================================

class StaticBaselineGenerator:
    """Generate static reference baselines from original raw CSVs."""

    def __init__(
        self,
        raw_directory: Path = RAW_DATA_DIRECTORY,
        output_directory: Path = BASELINE_OUTPUT_DIRECTORY,
        chunk_size: int = 10000,
    ):
        if chunk_size <= 0:
            raise ValueError("chunk_size must be greater than zero.")

        self.raw_directory = Path(raw_directory)
        self.output_directory = Path(output_directory)
        self.chunk_size = chunk_size

        self.output_directory.mkdir(
            parents=True,
            exist_ok=True,
        )

    # --------------------------------------------------------
    # GENERATE IDENTIFIERS MISSING FROM RAW DATA
    # --------------------------------------------------------

    @staticmethod
    def _add_generated_identifiers(
        records: list[Dict[str, Any]],
        dataset_name: str,
        row_offset: int,
    ) -> None:
        """
        Add deterministic sequential IDs when the raw source
        does not contain its canonical identifier column.
        """

        for index, record in enumerate(records):
            row_number = row_offset + index + 1

            if dataset_name in {
                "canonical_aadhar",
                "canonical_aadhar_demographic",
            }:
                if is_null(record.get("source_row_number")):
                    record["source_row_number"] = row_number

            elif dataset_name == "commodity_stock_canonical":
                if is_null(record.get("source_record_id")):
                    record["source_record_id"] = (
                        f"SRC_{row_number:07d}"
                    )

    # --------------------------------------------------------
    # GENERATE ONE DATASET BASELINE
    # --------------------------------------------------------

    def generate_dataset_baseline(
        self,
        dataset_name: str,
    ) -> Dict[str, Any]:

        dataset_name = normalize_dataset_name(dataset_name)

        if dataset_name not in DATASET_FILES:
            raise ValueError(
                f"Unsupported dataset: {dataset_name}"
            )

        config = DATASET_FILES[dataset_name]

        source_path = self.raw_directory / config["filename"]
        if not source_path.exists() and self.raw_directory == RAW_DATA_DIRECTORY:
            alt_path = PROJECT_ROOT / "data" / "raw" / config["filename"]
            if alt_path.exists():
                source_path = alt_path

        if not source_path.exists():
            raise FileNotFoundError(
                f"Raw dataset not found: {source_path}"
            )

        mapper = SchemaMapper(
            dataset_name=dataset_name,
            source_system=config["source_system"],
        )

        accumulator = DatasetBaselineAccumulator(
            dataset_name=dataset_name,
            identifier_field=config["identifier_field"],
        )

        total_unmapped_fields = Counter()
        total_mapped_fields = 0
        total_input_records = 0
        row_offset = 0

        logger.info(
            "Generating baseline for %s from %s",
            dataset_name,
            source_path,
        )

        reader = pd.read_csv(
            source_path,
            chunksize=self.chunk_size,
            low_memory=False,
        )

        for chunk_number, chunk in enumerate(reader, start=1):

            # Convert Pandas missing values to Python None.
            raw_records = (
                chunk.astype(object)
                .where(pd.notna(chunk), None)
                .to_dict(orient="records")
            )

            # Generate missing IDs using a global row offset.
            self._add_generated_identifiers(
                records=raw_records,
                dataset_name=dataset_name,
                row_offset=row_offset,
            )

            # Map source records into canonical field names.
            mapped_records, audit = mapper.map_batch(
                raw_records
            )

            # Accumulate baseline statistics.
            accumulator.update(mapped_records)

            total_input_records += len(raw_records)
            row_offset += len(raw_records)

            total_mapped_fields += audit[
                "total_mapped_fields"
            ]

            for field, count in audit[
                "unmapped_field_frequency"
            ].items():
                total_unmapped_fields[field] += count

            logger.info(
                "%s: processed chunk %s (%s rows)",
                dataset_name,
                chunk_number,
                len(raw_records),
            )

        # Build baseline after all chunks have been processed.
        baseline = accumulator.build()

        baseline["source_file"] = source_path.name
        baseline["source_path"] = str(source_path)

        baseline["generated_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        baseline["mapping_audit"] = {
            "total_input_records": total_input_records,
            "total_mapped_fields": total_mapped_fields,
            "unmapped_field_frequency": dict(
                total_unmapped_fields
            ),
        }

        baseline["baseline_version"] = "1.0.0"
        baseline["approval_status"] = "PENDING_REVIEW"

        output_path = (
            self.output_directory
            / f"{dataset_name}_baseline_v1.json"
        )

        with output_path.open(
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(
                clean_for_json(baseline),
                file,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            )

        logger.info(
            "Baseline saved: %s",
            output_path,
        )

        print("\n" + "=" * 65)
        print(f"BASELINE GENERATED: {dataset_name}")
        print("=" * 65)
        print(f"Source records        : {total_input_records:,}")
        print(
            "Unique identifiers    : "
            f"{baseline['identifier_stats']['unique_count']:,}"
        )
        print(
            "Duplicate identifiers : "
            f"{baseline['identifier_stats']['duplicate_count']:,}"
        )
        print(
            "Null identifiers      : "
            f"{baseline['identifier_stats']['null_count']:,}"
        )
        print(f"Output file           : {output_path}")
        print("Approval status       : PENDING_REVIEW")
        print("=" * 65)

        return baseline

    # --------------------------------------------------------
    # GENERATE ALL DATASET BASELINES
    # --------------------------------------------------------

    def generate_all(self) -> Dict[str, Dict[str, Any]]:
        """Generate baselines for all configured datasets."""

        results = {}

        for dataset_name in DATASET_FILES:
            results[dataset_name] = (
                self.generate_dataset_baseline(dataset_name)
            )

        return results


# ============================================================
# 5. COMMAND-LINE ENTRY POINT
# ============================================================

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    generator = StaticBaselineGenerator(
        raw_directory=RAW_DATA_DIRECTORY,
        output_directory=BASELINE_OUTPUT_DIRECTORY,
        chunk_size=10000,
    )

    generator.generate_all()
