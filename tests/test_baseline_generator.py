"""
Unit and Integration Tests for Static Quality Baseline Generator.

Validates the 10 core requirements:
1. Correct source dataset selection and alias resolution.
2. Correct canonical field mapping and mapping audit metrics.
3. Generated identifiers for datasets without source identifiers.
4. Duplicate and null identifier detection.
5. Numeric statistics (count, min, max, mean, std) and null rates.
6. Date validity statistics (valid, null, invalid, min, max).
7. JSON output structure, required keys, and sanitization.
8. PENDING_REVIEW approval status and baseline versioning.
9. Chunk processing, offset tracking, and total record counts.
10. Handling of missing, null, or invalid source values.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any, Dict, List

import numpy as np
import pandas as pd
import pytest

from failure_detector.baseline_generator import (
    DATASET_FILES,
    CATEGORY_FIELDS,
    DATE_FIELDS,
    NUMERIC_FIELDS,
    is_null,
    json_safe,
    clean_for_json,
    DatasetBaselineAccumulator,
    StaticBaselineGenerator,
)
from interoperability.mapping import SchemaMapper, normalize_dataset_name
from interoperability.schemas import SCHEMA_VERSION


# ===========================================================================
# 1. SOURCE DATASET SELECTION TESTS
# ===========================================================================

class TestSourceDatasetSelection:
    """Requirement 1: Verify correct dataset configuration, selection, and alias resolution."""

    def test_all_four_datasets_configured(self):
        """All core datasets must be registered with filename, source_system, and identifier_field."""
        expected_keys = {
            "canonical_hospital_directory",
            "canonical_aadhar",
            "canonical_aadhar_demographic",
            "commodity_stock_canonical",
        }
        assert set(DATASET_FILES.keys()) == expected_keys

        for name, config in DATASET_FILES.items():
            assert "filename" in config
            assert "source_system" in config
            assert "identifier_field" in config
            assert config["filename"].endswith(".csv")

    def test_dataset_alias_normalization(self):
        """Aliases must resolve to the canonical dataset identifier."""
        assert normalize_dataset_name("hospital") == "canonical_hospital_directory"
        assert normalize_dataset_name("hospital_directory") == "canonical_hospital_directory"
        assert normalize_dataset_name("canonical_hospital_directory") == "canonical_hospital_directory"

        # Explicit use of canonical_hospital must be rejected
        with pytest.raises(ValueError, match="Obsolete dataset identifier"):
            normalize_dataset_name("canonical_hospital")

        assert normalize_dataset_name("aadhaar_enrolment") == "canonical_aadhar"
        assert normalize_dataset_name("aadhar_enrolment") == "canonical_aadhar"
        assert normalize_dataset_name("canonical_aadhar") == "canonical_aadhar"

        assert normalize_dataset_name("aadhaar_demographic") == "canonical_aadhar_demographic"
        assert normalize_dataset_name("aadhar_demographic") == "canonical_aadhar_demographic"
        assert normalize_dataset_name("canonical_aadhar_demographic") == "canonical_aadhar_demographic"

        assert normalize_dataset_name("commodity_stock") == "commodity_stock_canonical"
        assert normalize_dataset_name("commodity_stock_canonical") == "commodity_stock_canonical"

    def test_missing_source_file_raises_file_not_found(self, tmp_path: Path):
        """Missing CSV file must raise FileNotFoundError with a clear message."""
        generator = StaticBaselineGenerator(
            raw_directory=tmp_path / "nonexistent_raw",
            output_directory=tmp_path / "output",
        )
        with pytest.raises(FileNotFoundError, match="Raw dataset not found"):
            generator.generate_dataset_baseline("canonical_hospital_directory")

    def test_generate_all_iterates_all_datasets(self, tmp_path: Path, monkeypatch):
        """generate_all must call generate_dataset_baseline for all configured datasets."""
        called_datasets = []

        def mock_generate(self, dataset_name: str) -> Dict[str, Any]:
            called_datasets.append(dataset_name)
            return {"dataset_name": dataset_name}

        monkeypatch.setattr(StaticBaselineGenerator, "generate_dataset_baseline", mock_generate)

        generator = StaticBaselineGenerator(
            raw_directory=tmp_path,
            output_directory=tmp_path,
        )
        results = generator.generate_all()

        assert set(called_datasets) == set(DATASET_FILES.keys())
        assert set(results.keys()) == set(DATASET_FILES.keys())


# ===========================================================================
# 2. CANONICAL FIELD MAPPING TESTS
# ===========================================================================

class TestCanonicalFieldMapping:
    """Requirement 2: Verify raw source headers map correctly into canonical schema fields."""

    def test_raw_hospital_field_mapping(self, tmp_path: Path):
        """Raw hospital directory columns must map to canonical hospital directory fields."""
        raw_csv = tmp_path / DATASET_FILES["canonical_hospital_directory"]["filename"]
        df = pd.DataFrame([
            {
                "sr_no": 101,
                "hospital_name": "AIIMS New Delhi",
                "state": "Delhi",
                "district": "New Delhi",
                "location_coordinates": "28.5672, 77.2100",
                "total_num_beds": 2500,
                "number_doctor": 800,
                "emergency_services": "Yes",
            }
        ])
        df.to_csv(raw_csv, index=False)

        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=tmp_path)
        baseline = generator.generate_dataset_baseline("canonical_hospital_directory")

        assert baseline["dataset_name"] == "canonical_hospital_directory"
        assert baseline["expected_records"] == 1
        # Canonical fields must be populated in null rates (beds and entity_name should have 0% null)
        assert baseline["null_rates_pct"]["entity_name"] == 0.0
        assert baseline["null_rates_pct"]["beds"] == 0.0
        assert baseline["null_rates_pct"]["doctors"] == 0.0
        assert baseline["null_rates_pct"]["coordinates"] == 0.0

    def test_raw_aadhaar_enrolment_field_mapping(self, tmp_path: Path):
        """Raw Aadhaar enrolment headers must map to canonical enrolment fields."""
        raw_csv = tmp_path / DATASET_FILES["canonical_aadhar"]["filename"]
        df = pd.DataFrame([
            {
                "date": "2024-01-10",
                "state": "Maharashtra",
                "district": "Pune",
                "pincode": 411001,
                "age_0_5": 15,
                "age_5_17": 45,
                "age_18_greater": 120,
            }
        ])
        df.to_csv(raw_csv, index=False)

        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=tmp_path)
        baseline = generator.generate_dataset_baseline("canonical_aadhar")

        assert baseline["dataset_name"] == "canonical_aadhar"
        assert baseline["null_rates_pct"]["enrolment_age_0_5"] == 0.0
        assert baseline["null_rates_pct"]["enrolment_age_5_17"] == 0.0
        assert baseline["null_rates_pct"]["enrolment_age_18_plus"] == 0.0

    def test_raw_commodity_stock_field_mapping(self, tmp_path: Path):
        """Raw commodity CSV headers must map to canonical commodity fields."""
        raw_csv = tmp_path / DATASET_FILES["commodity_stock_canonical"]["filename"]
        df = pd.DataFrame([
            {
                "commodity_id": "COMM_RICE_01",
                "commodity_name": "Rice Basmati",
                "date": "2024-02-01",
                "code": "REG_NORTH",
                "district_name": "Amritsar",
                "total_stock": 5000.0,
                "commodity_stock": 4500.0,
            }
        ])
        df.to_csv(raw_csv, index=False)

        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=tmp_path)
        baseline = generator.generate_dataset_baseline("commodity_stock_canonical")

        assert baseline["dataset_name"] == "commodity_stock_canonical"
        assert baseline["null_rates_pct"]["commodity_id"] == 0.0
        assert baseline["null_rates_pct"]["commodity_name"] == 0.0
        assert baseline["null_rates_pct"]["observation_date"] == 0.0
        assert baseline["null_rates_pct"]["district_name"] == 0.0

    def test_mapping_audit_summary_included(self, tmp_path: Path):
        """Mapping audit summary must record total records, mapped fields, and unmapped frequency."""
        raw_csv = tmp_path / DATASET_FILES["canonical_hospital_directory"]["filename"]
        df = pd.DataFrame([
            {
                "sr_no": 1,
                "hospital_name": "Test Hospital",
                "state": "State",
                "district": "District",
                "extra_custom_column": "IgnoreMe",
            }
        ])
        df.to_csv(raw_csv, index=False)

        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=tmp_path)
        baseline = generator.generate_dataset_baseline("canonical_hospital_directory")

        assert "mapping_audit" in baseline
        audit = baseline["mapping_audit"]
        assert audit["total_input_records"] == 1
        assert audit["total_mapped_fields"] >= 4
        assert "extra_custom_column" in audit["unmapped_field_frequency"]


@pytest.mark.parametrize(
    "dataset_name,source_system",
    [
        ("canonical_hospital_directory", "HOSPITAL_DIRECTORY"),
        ("canonical_aadhar", "UIDAI_API"),
        ("canonical_aadhar_demographic", "UIDAI_API"),
        ("commodity_stock_canonical", "commodity_stock_csv"),
    ],
)
def test_mapping_populates_schema_version(dataset_name, source_system):
    mapper = SchemaMapper(
        dataset_name=dataset_name,
        source_system=source_system,
    )
    mapped, _ = mapper.map_record({})
    assert mapped["schema_version"] == SCHEMA_VERSION


# ===========================================================================
# 3. GENERATED IDENTIFIERS TESTS
# ===========================================================================

class TestGeneratedIdentifiers:
    """Requirement 3: Verify deterministic ID generation for datasets without native IDs."""

    def test_aadhaar_generates_source_row_number_when_missing(self):
        """Aadhaar records without source_row_number must receive sequential integers."""
        records = [{"state": "Bihar"}, {"state": "UP"}, {"state": "Delhi"}]
        StaticBaselineGenerator._add_generated_identifiers(
            records=records,
            dataset_name="canonical_aadhar",
            row_offset=0,
        )
        assert records[0]["source_row_number"] == 1
        assert records[1]["source_row_number"] == 2
        assert records[2]["source_row_number"] == 3

    def test_commodity_generates_source_record_id_when_missing(self):
        """Commodity records without source_record_id must receive SRC_000000X strings."""
        records = [{"commodity_id": "C1"}, {"commodity_id": "C2"}]
        StaticBaselineGenerator._add_generated_identifiers(
            records=records,
            dataset_name="commodity_stock_canonical",
            row_offset=0,
        )
        assert records[0]["source_record_id"] == "SRC_0000001"
        assert records[1]["source_record_id"] == "SRC_0000002"

    def test_generated_identifiers_honor_row_offset(self):
        """Generated IDs must account for row_offset across multiple chunks."""
        records = [{"commodity_id": "C10"}, {"commodity_id": "C11"}]
        StaticBaselineGenerator._add_generated_identifiers(
            records=records,
            dataset_name="commodity_stock_canonical",
            row_offset=100,
        )
        assert records[0]["source_record_id"] == "SRC_0000101"
        assert records[1]["source_record_id"] == "SRC_0000102"

    def test_preexisting_identifiers_are_not_overwritten(self):
        """If identifier is already present in raw data, it must not be replaced."""
        records = [
            {"source_record_id": "PRE_EXISTING_999", "commodity_id": "C1"},
            {"source_record_id": None, "commodity_id": "C2"},
        ]
        StaticBaselineGenerator._add_generated_identifiers(
            records=records,
            dataset_name="commodity_stock_canonical",
            row_offset=0,
        )
        assert records[0]["source_record_id"] == "PRE_EXISTING_999"
        assert records[1]["source_record_id"] == "SRC_0000002"

    def test_hospital_dataset_does_not_inject_generated_ids(self):
        """Hospital dataset has native record_id and should not inject generated IDs."""
        records = [{"hospital_name": "Clinic"}]
        StaticBaselineGenerator._add_generated_identifiers(
            records=records,
            dataset_name="canonical_hospital_directory",
            row_offset=0,
        )
        assert "source_row_number" not in records[0]
        assert "source_record_id" not in records[0]


# ===========================================================================
# 4. DUPLICATE AND NULL IDENTIFIER DETECTION TESTS
# ===========================================================================

class TestDuplicateAndNullIdentifierDetection:
    """Requirement 4: Verify duplicate and null identifier counting."""

    def test_duplicate_identifier_counting(self):
        """Duplicate identifiers must increment duplicate_identifier_count."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_hospital_directory",
            identifier_field="record_id",
        )
        records = [
            {"record_id": 1, "entity_name": "H1", "state": "Delhi", "district": "Central"},
            {"record_id": 2, "entity_name": "H2", "state": "Delhi", "district": "South"},
            {"record_id": 1, "entity_name": "H1 Duplicate", "state": "Delhi", "district": "Central"},
            {"record_id": 3, "entity_name": "H3", "state": "Delhi", "district": "North"},
            {"record_id": 2, "entity_name": "H2 Duplicate", "state": "Delhi", "district": "South"},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        id_stats = baseline["identifier_stats"]
        assert id_stats["field"] == "record_id"
        assert id_stats["unique_count"] == 3
        assert id_stats["duplicate_count"] == 2
        assert id_stats["null_count"] == 0

    def test_null_identifier_counting(self):
        """Null or None identifiers must increment null_identifier_count without failing."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_hospital_directory",
            identifier_field="record_id",
        )
        records = [
            {"record_id": 10, "entity_name": "H1", "state": "Delhi", "district": "Central"},
            {"record_id": None, "entity_name": "H2", "state": "Delhi", "district": "South"},
            {"record_id": np.nan, "entity_name": "H3", "state": "Delhi", "district": "North"},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        id_stats = baseline["identifier_stats"]
        assert id_stats["unique_count"] == 1
        assert id_stats["null_count"] == 2
        assert id_stats["duplicate_count"] == 0


# ===========================================================================
# 5. NUMERIC STATISTICS AND NULL RATES TESTS
# ===========================================================================

class TestNumericStatisticsAndNullRates:
    """Requirement 5: Verify numeric statistics (min, max, mean, std) and null rate calculations."""

    def test_numeric_statistics_calculation(self):
        """Mean, standard deviation, min, and max must match exact mathematical formulas."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_hospital_directory",
            identifier_field="record_id",
        )
        # beds: [10, 20, 30] -> mean = 20.0, variance = ((100+400+900)/3) - 400 = 66.666667, std = 8.164966
        records = [
            {"record_id": 1, "beds": 10, "doctors": 2},
            {"record_id": 2, "beds": 20, "doctors": 4},
            {"record_id": 3, "beds": 30, "doctors": 6},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        beds_stats = baseline["numeric_stats"]["beds"]
        assert beds_stats["count"] == 3
        assert beds_stats["min"] == 10.0
        assert beds_stats["max"] == 30.0
        assert beds_stats["mean"] == pytest.approx(20.0, rel=1e-4)
        assert beds_stats["std"] == pytest.approx(8.164966, rel=1e-4)
        assert beds_stats["null_count"] == 0
        assert beds_stats["invalid_count"] == 0

    def test_numeric_stats_all_null(self):
        """When all numeric values are null, count is 0, mean and std are None."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_hospital_directory",
            identifier_field="record_id",
        )
        records = [
            {"record_id": 1, "beds": None},
            {"record_id": 2, "beds": None},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        beds_stats = baseline["numeric_stats"]["beds"]
        assert beds_stats["count"] == 0
        assert beds_stats["null_count"] == 2
        assert beds_stats["mean"] is None
        assert beds_stats["std"] is None
        assert beds_stats["min"] is None
        assert beds_stats["max"] is None

    def test_null_rates_percentage_calculation(self):
        """Null rate percentages must be computed for all expected canonical fields."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_hospital_directory",
            identifier_field="record_id",
        )
        # 4 records: coordinates null in 3, beds null in 1, entity_name never null
        records = [
            {"record_id": 1, "entity_name": "H1", "beds": 10, "coordinates": "28.5, 77.2"},
            {"record_id": 2, "entity_name": "H2", "beds": 20, "coordinates": None},
            {"record_id": 3, "entity_name": "H3", "beds": None, "coordinates": None},
            {"record_id": 4, "entity_name": "H4", "beds": 40, "coordinates": None},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        null_rates = baseline["null_rates_pct"]
        assert null_rates["entity_name"] == 0.0
        assert null_rates["beds"] == 25.0
        assert null_rates["coordinates"] == 75.0
        # Canonical fields omitted from record are treated as null (100% null)
        assert null_rates["subdistrict"] == 100.0


# ===========================================================================
# 6. DATE VALIDITY STATISTICS TESTS
# ===========================================================================

class TestDateValidityStatistics:
    """Requirement 6: Verify date validity, valid/invalid/null counts, and min/max ranges."""

    def test_valid_iso_dates_min_max(self):
        """Valid YYYY-MM-DD dates must track valid_count, min, and max accurately."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_aadhar",
            identifier_field="source_row_number",
        )
        records = [
            {"source_row_number": 1, "date": "2024-03-15"},
            {"source_row_number": 2, "date": "2024-01-10"},
            {"source_row_number": 3, "date": "2024-07-22"},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        date_stats = baseline["date_stats"]["date"]
        assert date_stats["valid_count"] == 3
        assert date_stats["null_count"] == 0
        assert date_stats["invalid_count"] == 0
        assert date_stats["min"] == "2024-01-10"
        assert date_stats["max"] == "2024-07-22"

    def test_invalid_and_null_date_formats(self):
        """Invalid date strings must increment invalid_count without crashing."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_aadhar",
            identifier_field="source_row_number",
        )
        records = [
            {"source_row_number": 1, "date": "2024-05-01"},
            {"source_row_number": 2, "date": "not-a-valid-date"},
            {"source_row_number": 3, "date": "31/12/2024"},  # Non-ISO format rejected by %Y-%m-%d
            {"source_row_number": 4, "date": None},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        date_stats = baseline["date_stats"]["date"]
        assert date_stats["valid_count"] == 1
        assert date_stats["invalid_count"] == 2
        assert date_stats["null_count"] == 1
        assert date_stats["min"] == "2024-05-01"
        assert date_stats["max"] == "2024-05-01"


# ===========================================================================
# 7. JSON OUTPUT STRUCTURE TESTS
# ===========================================================================

class TestJSONOutputStructure:
    """Requirement 7: Verify generated JSON files are valid, structured, and sanitized."""

    def test_json_file_created_and_valid(self, tmp_path: Path):
        """Baseline JSON file must be created on disk and parseable by standard json."""
        raw_csv = tmp_path / DATASET_FILES["canonical_hospital_directory"]["filename"]
        df = pd.DataFrame([
            {"sr_no": 1, "hospital_name": "City Clinic", "state": "Delhi", "district": "Central"}
        ])
        df.to_csv(raw_csv, index=False)

        out_dir = tmp_path / "output_baselines"
        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=out_dir)
        generator.generate_dataset_baseline("canonical_hospital_directory")

        expected_file = out_dir / "canonical_hospital_directory_baseline_v1.json"
        assert expected_file.exists()

        with expected_file.open("r", encoding="utf-8") as f:
            data = json.load(f)

        assert data["dataset_name"] == "canonical_hospital_directory"
        assert data["expected_records"] == 1

    def test_json_required_top_level_keys(self, tmp_path: Path):
        """JSON baseline must contain all expected top-level architectural keys."""
        raw_csv = tmp_path / DATASET_FILES["commodity_stock_canonical"]["filename"]
        df = pd.DataFrame([
            {"commodity_id": "C1", "commodity_name": "Wheat", "total_stock": 100}
        ])
        df.to_csv(raw_csv, index=False)

        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=tmp_path)
        baseline = generator.generate_dataset_baseline("commodity_stock_canonical")

        required_keys = [
            "dataset_name",
            "schema_version",
            "baseline_type",
            "baseline_method",
            "expected_records",
            "field_count",
            "null_rates_pct",
            "unique_counts",
            "numeric_stats",
            "date_stats",
            "identifier_stats",
            "source_file",
            "source_path",
            "generated_at",
            "mapping_audit",
            "baseline_version",
            "approval_status",
        ]
        for key in required_keys:
            assert key in baseline, f"Missing required key: {key}"

    def test_clean_for_json_and_json_safe_sanitization(self):
        """clean_for_json must sanitize numpy integers, floats, timestamps, NaNs, and infinities."""
        raw_data = {
            "int_val": np.int64(42),
            "float_val": np.float64(3.1415),
            "bool_val": np.bool_(True),
            "nan_val": float("nan"),
            "inf_val": float("inf"),
            "timestamp": pd.Timestamp("2024-01-01 12:00:00"),
            "nested": [np.int32(10), float("-inf")],
        }
        cleaned = clean_for_json(raw_data)

        # Must serialize with allow_nan=False without raising ValueError
        serialized = json.dumps(cleaned, allow_nan=False)
        deserialized = json.loads(serialized)

        assert deserialized["int_val"] == 42
        assert deserialized["float_val"] == pytest.approx(3.1415, rel=1e-3)
        assert deserialized["bool_val"] is True
        assert deserialized["nan_val"] is None
        assert deserialized["inf_val"] is None
        assert deserialized["nested"] == [10, None]


# ===========================================================================
# 8. APPROVAL STATUS AND VERSIONING TESTS
# ===========================================================================

class TestApprovalStatusAndVersioning:
    """Requirement 8: Verify baseline versioning and PENDING_REVIEW approval status."""

    def test_approval_status_is_pending_review(self, tmp_path: Path):
        """Newly generated baselines must always be flagged PENDING_REVIEW."""
        raw_csv = tmp_path / DATASET_FILES["canonical_hospital_directory"]["filename"]
        df = pd.DataFrame([{"sr_no": 1, "hospital_name": "H1", "state": "S1", "district": "D1"}])
        df.to_csv(raw_csv, index=False)

        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=tmp_path)
        baseline = generator.generate_dataset_baseline("canonical_hospital_directory")

        assert baseline["approval_status"] == "PENDING_REVIEW"
        assert baseline["baseline_version"] == "1.0.0"
        assert baseline["schema_version"] == SCHEMA_VERSION
        assert baseline["baseline_type"] == "STATIC_REFERENCE"
        assert baseline["baseline_method"] == "VERIFIED_RAW_SOURCE_PROFILE"


# ===========================================================================
# 9. CHUNK PROCESSING TESTS
# ===========================================================================

class TestChunkProcessing:
    """Requirement 9: Verify chunked reading, sequential record counts, and offset management."""

    def test_chunk_processing_accumulates_all_records(self, tmp_path: Path):
        """Processing with chunk_size smaller than dataset size must accumulate all rows."""
        raw_csv = tmp_path / DATASET_FILES["canonical_aadhar"]["filename"]
        df = pd.DataFrame([
            {"date": "2024-01-01", "state": "S1", "district": "D1", "pincode": 100001},
            {"date": "2024-01-02", "state": "S2", "district": "D2", "pincode": 100002},
            {"date": "2024-01-03", "state": "S3", "district": "D3", "pincode": 100003},
            {"date": "2024-01-04", "state": "S4", "district": "D4", "pincode": 100004},
            {"date": "2024-01-05", "state": "S5", "district": "D5", "pincode": 100005},
        ])
        df.to_csv(raw_csv, index=False)

        # chunk_size = 2 on 5 rows -> 3 chunks (2 + 2 + 1)
        generator = StaticBaselineGenerator(
            raw_directory=tmp_path,
            output_directory=tmp_path,
            chunk_size=2,
        )
        baseline = generator.generate_dataset_baseline("canonical_aadhar")

        assert baseline["expected_records"] == 5
        assert baseline["mapping_audit"]["total_input_records"] == 5
        # Generated sequential IDs across chunks: 1, 2, 3, 4, 5 -> unique=5, duplicate=0
        assert baseline["identifier_stats"]["unique_count"] == 5
        assert baseline["identifier_stats"]["duplicate_count"] == 0

    def test_invalid_chunk_size_raises_value_error(self, tmp_path: Path):
        """Non-positive chunk_size must raise ValueError."""
        with pytest.raises(ValueError, match="chunk_size must be greater than zero"):
            StaticBaselineGenerator(
                raw_directory=tmp_path,
                output_directory=tmp_path,
                chunk_size=0,
            )
        with pytest.raises(ValueError, match="chunk_size must be greater than zero"):
            StaticBaselineGenerator(
                raw_directory=tmp_path,
                output_directory=tmp_path,
                chunk_size=-10,
            )


# ===========================================================================
# 10. HANDLING OF MISSING OR INVALID SOURCE VALUES TESTS
# ===========================================================================

class TestHandlingMissingOrInvalidSourceValues:
    """Requirement 10: Verify graceful handling of nulls, non-numeric values, and schema outliers."""

    def test_is_null_helper(self):
        """is_null must detect None, np.nan, pd.NA, and return False for valid values."""
        assert is_null(None) is True
        assert is_null(np.nan) is True
        assert is_null(float("nan")) is True
        assert is_null(pd.NA) is True

        assert is_null(0) is False
        assert is_null(0.0) is False
        assert is_null("") is False
        assert is_null("text") is False
        assert is_null(False) is False

    def test_non_numeric_strings_increment_invalid_count(self):
        """Non-numeric strings in numeric fields must increment invalid_count without crashing."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_hospital_directory",
            identifier_field="record_id",
        )
        records = [
            {"record_id": 1, "beds": 50},
            {"record_id": 2, "beds": "N/A"},
            {"record_id": 3, "beds": "unknown_beds"},
            {"record_id": 4, "beds": None},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        beds_stats = baseline["numeric_stats"]["beds"]
        assert beds_stats["count"] == 1
        assert beds_stats["invalid_count"] == 2
        assert beds_stats["null_count"] == 1
        assert beds_stats["min"] == 50.0
        assert beds_stats["max"] == 50.0
        assert beds_stats["mean"] == 50.0

    def test_infinite_floats_increment_invalid_count(self):
        """Infinite values (inf, -inf) must increment invalid_count."""
        accumulator = DatasetBaselineAccumulator(
            dataset_name="canonical_hospital_directory",
            identifier_field="record_id",
        )
        records = [
            {"record_id": 1, "beds": float("inf")},
            {"record_id": 2, "beds": float("-inf")},
            {"record_id": 3, "beds": 100.0},
        ]
        accumulator.update(records)
        baseline = accumulator.build()

        beds_stats = baseline["numeric_stats"]["beds"]
        assert beds_stats["count"] == 1
        assert beds_stats["invalid_count"] == 2
        assert beds_stats["mean"] == 100.0

    def test_records_not_discarded_or_pydantic_validated(self, tmp_path: Path):
        """Pre-existing invalid raw values must be profiled, not discarded by Pydantic validation."""
        raw_csv = tmp_path / DATASET_FILES["canonical_hospital_directory"]["filename"]
        # Raw CSV with negative beds or invalid values
        df = pd.DataFrame([
            {"sr_no": 1, "hospital_name": "Clinic A", "total_num_beds": -50},
            {"sr_no": 2, "hospital_name": "Clinic B", "total_num_beds": 150},
        ])
        df.to_csv(raw_csv, index=False)

        generator = StaticBaselineGenerator(raw_directory=tmp_path, output_directory=tmp_path)
        baseline = generator.generate_dataset_baseline("canonical_hospital_directory")

        # Baseline generator must preserve the negative bed count and include both records
        assert baseline["expected_records"] == 2
        beds_stats = baseline["numeric_stats"]["beds"]
        assert beds_stats["count"] == 2
        assert beds_stats["min"] == -50.0
        assert beds_stats["max"] == 150.0
        assert beds_stats["mean"] == 50.0
