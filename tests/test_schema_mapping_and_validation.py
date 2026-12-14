"""
Unit and Integration Tests for Schema Mapping and Validation Pipeline (All 4 Active Datasets).

Covers:
1. Schema registry lookup and resolution.
2. Canonical schema validation across all 4 datasets (Hospital, Aadhaar Enrolment, Aadhaar Demographic, Commodity Stock).
3. Constraint enforcement: missing required fields, type mismatches, out-of-range values, invalid coordinates.
4. Commodity stock string identifier validation.
5. SchemaMapper raw-field mapping, identity mapping, and audit generation.
6. CanonicalValidator quarantine generation and deterministic error classification.
7. Batch validation reporting (ValidationReport).
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from interoperability.schemas import (
    CanonicalHospitalDirectoryRecord,
    CanonicalAadhaarEnrolment,
    CanonicalAadhaarDemographic,
    CanonicalCommodityStock,
    CANONICAL_SCHEMA_REGISTRY,
    get_canonical_schema,
    QuarantinedRecord,
    ValidationReport,
)
from interoperability.mapping import SchemaMapper
from interoperability.validation import CanonicalValidator, TransformationPipeline


# ===========================================================================
# 1. SCHEMA REGISTRY TESTS
# ===========================================================================

class TestSchemaRegistry:
    def test_registry_resolves_all_four_datasets(self):
        assert get_canonical_schema("canonical_hospital_directory") == CanonicalHospitalDirectoryRecord
        assert get_canonical_schema("hospital") == CanonicalHospitalDirectoryRecord
        assert get_canonical_schema("hospital_directory") == CanonicalHospitalDirectoryRecord
        assert get_canonical_schema("aadhaar_enrolment") == CanonicalAadhaarEnrolment
        assert get_canonical_schema("aadhaar_demographic") == CanonicalAadhaarDemographic
        assert get_canonical_schema("commodity_stock") == CanonicalCommodityStock

    def test_obsolete_canonical_hospital_rejected(self):
        with pytest.raises(ValueError, match="No canonical schema registered"):
            get_canonical_schema("canonical_hospital")

    def test_unknown_dataset_raises(self):
        with pytest.raises(ValueError, match="No canonical schema registered"):
            get_canonical_schema("unknown_nonexistent_dataset")


# ===========================================================================
# 2. DATASET CANONICAL SCHEMA TESTS
# ===========================================================================

class TestHospitalSchema:
    def test_valid_hospital_record(self, sample_hospital_records):
        rec = CanonicalHospitalDirectoryRecord(**sample_hospital_records[0])
        assert rec.record_id == 101
        assert rec.entity_name == "District Civil Hospital"
        assert rec.beds == 250.0
        assert rec.doctors == 15.0
        assert rec.coordinates == "12.9716, 77.5946"

    def test_hospital_missing_required_entity_name(self):
        bad_data = {
            "record_id": 1,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_name": "",  # Empty name
            "state": "Karnataka",
        }
        with pytest.raises(ValidationError):
            CanonicalHospitalDirectoryRecord(**bad_data)

    def test_hospital_negative_beds_rejected(self):
        bad_data = {
            "record_id": 1,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_name": "Clinic",
            "state": "Karnataka",
            "beds": -5.0,
        }
        with pytest.raises(ValidationError):
            CanonicalHospitalDirectoryRecord(**bad_data)

    def test_hospital_invalid_coordinates_rejected(self):
        bad_coord = {
            "record_id": 1,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_name": "Clinic",
            "state": "Karnataka",
            "coordinates": "999.0, 999.0",  # Out of geographic bounds
        }
        with pytest.raises(ValidationError):
            CanonicalHospitalDirectoryRecord(**bad_coord)


class TestAadhaarEnrolmentSchema:
    def test_valid_enrolment_record(self, sample_enrolment_records):
        rec = CanonicalAadhaarEnrolment(**sample_enrolment_records[0])
        assert rec.source_row_number == 1
        assert rec.date == "2025-01-15"
        assert rec.total_enrolments == 135
        assert rec.pincode == 560001

    def test_enrolment_invalid_date_format_rejected(self, sample_enrolment_records):
        data = dict(sample_enrolment_records[0])
        data["date"] = "15/01/2025"  # Non-ISO format
        with pytest.raises(ValidationError):
            CanonicalAadhaarEnrolment(**data)

    def test_enrolment_negative_counts_rejected(self, sample_enrolment_records):
        data = dict(sample_enrolment_records[0])
        data["total_enrolments"] = -1
        with pytest.raises(ValidationError):
            CanonicalAadhaarEnrolment(**data)


class TestAadhaarDemographicSchema:
    def test_valid_demographic_record(self, sample_demographic_records):
        rec = CanonicalAadhaarDemographic(**sample_demographic_records[0])
        assert rec.source_row_number == 1
        assert rec.demographic_age_5_17 == 45
        assert rec.demographic_age_18_plus == 110

    def test_demographic_missing_state_rejected(self, sample_demographic_records):
        data = dict(sample_demographic_records[0])
        data["state"] = ""
        with pytest.raises(ValidationError):
            CanonicalAadhaarDemographic(**data)


class TestCommodityStockSchema:
    def test_valid_commodity_record_with_string_id(self, sample_commodity_records):
        rec = CanonicalCommodityStock(**sample_commodity_records[0])
        assert isinstance(rec.source_record_id, str)
        assert rec.source_record_id == "COMM_REC_0001"
        assert rec.commodity_name == "Wheat Grade A"
        assert rec.total_stock == 5000.0

    def test_commodity_negative_stock_rejected(self, sample_commodity_records):
        data = dict(sample_commodity_records[0])
        data["total_stock"] = -100.0
        with pytest.raises(ValidationError):
            CanonicalCommodityStock(**data)

    def test_commodity_missing_commodity_name_rejected(self, sample_commodity_records):
        data = dict(sample_commodity_records[0])
        data["commodity_name"] = None
        with pytest.raises(ValidationError):
            CanonicalCommodityStock(**data)


# ===========================================================================
# 3. SCHEMA MAPPER TESTS
# ===========================================================================

class TestSchemaMapper:
    def test_raw_hospital_mapping(self):
        mapper = SchemaMapper(source_system="HOSPITAL_DIRECTORY", dataset_name="canonical_hospital_directory")
        raw = {
            "sr_no": 42,
            "hospital_name": "  Apollo Indraprastha  ",
            "state": "Delhi",
            "total_num_beds": 350,
            "number_doctor": 40,
            "arbitrary_meta": "test_tag",
        }
        mapped, audit = mapper.map_record(raw)
        assert mapped["record_id"] == 42
        assert mapped["entity_name"] == "Apollo Indraprastha"
        assert mapped["beds"] == 350.0
        assert mapped["doctors"] == 40.0
        assert audit["mapped_fields_count"] >= 4
        assert "arbitrary_meta" in audit["unmapped_fields"]

    def test_identity_mapping_for_commodity_stock(self, sample_commodity_records):
        mapper = SchemaMapper(source_system="commodity_stock_csv", dataset_name="commodity_stock")
        mapped, audit = mapper.map_record(sample_commodity_records[0])
        assert mapped["source_record_id"] == "COMM_REC_0001"
        assert mapped["commodity_name"] == "Wheat Grade A"
        assert mapped["total_stock"] == 5000.0

    def test_value_normalization(self):
        assert SchemaMapper.normalize_value("  clean text  ") == "clean text"
        assert SchemaMapper.normalize_value("NaN") is None
        assert SchemaMapper.normalize_value("None") is None
        assert SchemaMapper.normalize_value("null") is None
        assert SchemaMapper.normalize_value("") is None
        assert SchemaMapper.normalize_value(float("nan")) is None
        assert SchemaMapper.normalize_value(42) == 42


# ===========================================================================
# 4. CANONICAL VALIDATOR & QUARANTINE TESTS
# ===========================================================================

class TestCanonicalValidator:
    def test_validator_accepts_valid_commodity(self, sample_commodity_records):
        validator = CanonicalValidator(dataset_name="commodity_stock")
        is_valid, obj, quarantined = validator.validate_record(sample_commodity_records[0])
        assert is_valid is True
        assert obj is not None
        assert quarantined is None
        assert obj.source_record_id == "COMM_REC_0001"

    def test_validator_quarantines_missing_identifier(self):
        validator = CanonicalValidator(dataset_name="canonical_hospital_directory")
        record_without_id = {
            "entity_name": "Nameless Clinic",
            "state": "Kerala",
        }
        is_valid, obj, quarantined = validator.validate_record(record_without_id)
        assert is_valid is False
        assert quarantined is not None
        assert quarantined.error_type == "INVALID_IDENTIFIER"
        assert quarantined.stage == "CANONICAL_VALIDATION"

    def test_validator_quarantines_negative_numeric(self):
        validator = CanonicalValidator(dataset_name="canonical_hospital_directory")
        bad = {
            "record_id": 55,
            "entity_name": "Clinic",
            "state": "Kerala",
            "beds": -20.0,
        }
        is_valid, obj, quarantined = validator.validate_record(bad)
        assert is_valid is False
        assert quarantined.error_type == "NEGATIVE_NUMERIC_VALUE"
        assert quarantined.record_identifier == "55"

    def test_batch_validation_report_generation(self, sample_hospital_records):
        validator = CanonicalValidator(dataset_name="canonical_hospital_directory")
        batch = [
            sample_hospital_records[0],
            {
                "record_id": 999,
                "entity_name": "",  # Invalid empty name
                "state": "Karnataka",
            },
        ]
        report: ValidationReport = validator.validate_batch(batch)
        assert report.total_evaluated == 2
        assert report.valid_count == 1
        assert report.quarantined_count == 1
        assert report.is_valid is False
        assert report.summary["quarantine_rate_pct"] == 50.0
        assert len(report.quarantined_records) == 1
        assert report.quarantined_records[0].record_identifier == "999"
