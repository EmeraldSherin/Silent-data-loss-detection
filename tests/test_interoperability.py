"""
Unit and Integration Tests for Interoperability Module (Phase 2 & Generic Multi-Dataset Architecture).

Tests:
1. CSVHospitalConnector extraction, slicing, and manifest calculation.
2. SchemaMapper external field renaming and audit logging.
3. CanonicalValidator constraint checking and quarantine (ensuring no silent drops).
4. TransformationPipeline batch transformation.
5. FastAPI endpoint contracts (/health, /datasets/{dataset}/manifest, /datasets/{dataset}/records, /interop/v1/validate).
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from interoperability.api import app
from interoperability.connectors import CSVHospitalConnector, SimulatedGovernmentServiceConnector
from interoperability.mapping import SchemaMapper
from interoperability.validation import CanonicalValidator, TransformationPipeline
from interoperability.schemas import CanonicalHospitalDirectoryRecord


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture
def csv_connector():
    return CSVHospitalConnector()


# =====================================================================
# 1. CONNECTOR TESTS
# =====================================================================

def test_csv_connector_manifest(csv_connector):
    """Verify that CSV connector reads canonical dataset and computes manifest."""
    manifest = csv_connector.get_manifest()
    assert manifest.source_system == "HOSPITAL_DIRECTORY"
    assert manifest.expected_records == 30273
    assert manifest.unique_record_ids == 30273
    assert "entity_name" in manifest.columns
    assert manifest.sha256_checksum is not None
    assert len(manifest.sha256_checksum) == 64  # Valid SHA-256 hex


def test_csv_connector_slicing(csv_connector):
    """Test pagination slicing."""
    records = csv_connector.extract_records(limit=5, offset=10)
    assert len(records) == 5
    assert records[0]["record_id"] == 11
    assert records[4]["record_id"] == 15


def test_csv_connector_get_by_id(csv_connector):
    """Test fetching single record by ID."""
    record = csv_connector.get_record_by_id(record_id=1)
    assert record is not None
    assert record["record_id"] == 1
    assert "entity_name" in record

    missing_record = csv_connector.get_record_by_id(record_id=999999)
    assert missing_record is None


def test_simulated_connector():
    """Verify simulated government service connector behaves as expected."""
    sim = SimulatedGovernmentServiceConnector()
    assert "SIMULATED" in sim.identify_source()
    manifest = sim.get_manifest()
    assert manifest.expected_records == 3
    records = sim.extract_records(limit=2)
    assert len(records) == 2


# =====================================================================
# 2. SCHEMA MAPPING TESTS
# =====================================================================

def test_schema_mapper_raw_fields():
    """Verify mapping of raw external keys into canonical fields."""
    mapper = SchemaMapper(source_system="HOSPITAL_DIRECTORY")
    raw = {
        "sr_no": 99,
        "hospital_name": "  Apollo Hospital  ",
        "state": "Delhi",
        "district": "South Delhi",
        "total_num_beds": 500,
        "number_doctor": 50,
        "location_coordinates": "28.5355, 77.2520",
        "arbitrary_unmapped_meta": "internal_code_xyz",
    }
    mapped, audit = mapper.map_record(raw)

    assert mapped["record_id"] == 99
    assert mapped["entity_name"] == "Apollo Hospital"
    assert mapped["beds"] == 500.0
    assert mapped["doctors"] == 50.0
    assert mapped["coordinates"] == "28.5355, 77.2520"
    assert audit["mapped_fields_count"] >= 7
    assert "arbitrary_unmapped_meta" in audit["unmapped_fields"]


# =====================================================================
# 3. CANONICAL VALIDATION & QUARANTINE TESTS (NO SILENT DROPS)
# =====================================================================

def test_validator_accepts_valid_record():
    validator = CanonicalValidator()
    valid_data = {
        "record_id": 10,
        "source_system": "HOSPITAL_DIRECTORY",
        "entity_type": "HOSPITAL",
        "entity_name": "City General Hospital",
        "state": "Karnataka",
        "district": "Bengaluru",
        "beds": 120.0,
        "doctors": 12.0,
        "coordinates": "12.9716, 77.5946",
    }
    is_valid, obj, quarantined = validator.validate_record(valid_data)
    assert is_valid is True
    assert obj is not None
    assert quarantined is None
    assert obj.entity_name == "City General Hospital"


def test_validator_quarantines_negative_numeric():
    """Ensure records with negative beds are quarantined, not silently discarded."""
    validator = CanonicalValidator()
    bad_data = {
        "record_id": 11,
        "source_system": "HOSPITAL_DIRECTORY",
        "entity_type": "HOSPITAL",
        "entity_name": "Negative Beds Clinic",
        "state": "Karnataka",
        "beds": -10.0,
    }
    is_valid, obj, quarantined = validator.validate_record(bad_data)
    assert is_valid is False
    assert obj is None
    assert quarantined is not None
    assert quarantined.error_type == "NEGATIVE_NUMERIC_VALUE"
    assert quarantined.record_identifier == "11"
    assert "cannot be negative" in quarantined.error_message


def test_validator_quarantines_invalid_coordinates():
    """Ensure out-of-bounds coordinates are quarantined."""
    validator = CanonicalValidator()
    bad_coord_data = {
        "record_id": 12,
        "source_system": "HOSPITAL_DIRECTORY",
        "entity_type": "HOSPITAL",
        "entity_name": "Out of Bounds Hospital",
        "state": "Goa",
        "coordinates": "999.0, 999.0",
    }
    is_valid, obj, quarantined = validator.validate_record(bad_coord_data)
    assert is_valid is False
    assert quarantined is not None
    assert quarantined.error_type == "INVALID_COORDINATES"


def test_transformation_pipeline_batch():
    """Test full pipeline processing with a mix of valid and defective records."""
    pipeline = TransformationPipeline(source_system="HOSPITAL_DIRECTORY")
    batch = [
        {
            "sr_no": 1,
            "hospital_name": "Good Hospital",
            "state": "Maharashtra",
            "total_num_beds": 100,
        },
        {
            "sr_no": 2,
            "hospital_name": "Bad Coordinates Hospital",
            "state": "Maharashtra",
            "location_coordinates": "InvalidLatLonString",
        },
    ]
    valid_objs, quarantined, audit = pipeline.process_records(batch)
    assert len(valid_objs) == 1
    assert len(quarantined) == 1
    assert valid_objs[0].record_id == 1
    assert quarantined[0].record_identifier == "2"
    assert audit["total_input_records"] == 2
    assert audit["valid_records_count"] == 1
    assert audit["quarantined_records_count"] == 1


# =====================================================================
# 4. FASTAPI ENDPOINT TESTS
# =====================================================================

def test_api_home_and_health(client):
    res_home = client.get("/")
    assert res_home.status_code == 200
    assert res_home.json()["status"] == "operational"

    res_health = client.get("/health")
    assert res_health.status_code == 200
    data = res_health.json()
    assert data["status"] == "healthy"
    assert "canonical_hospital_directory" in data["datasets"]
    assert data["datasets"]["canonical_hospital_directory"]["dataset_exists"] is True


def test_api_manifest_endpoint(client):
    res = client.get("/datasets/canonical_hospital_directory/manifest")
    assert res.status_code == 200
    data = res.json()
    assert data["source_system"] == "HOSPITAL_DIRECTORY"
    assert data["expected_records"] == 30273
    assert data["unique_record_ids"] == 30273
    assert "beds" in data["columns"]


def test_api_records_pagination(client):
    res = client.get("/datasets/canonical_hospital_directory/records?limit=3&offset=0")
    assert res.status_code == 200
    data = res.json()
    assert data["count"] == 3
    assert len(data["records"]) == 3
    assert data["records"][0]["record_id"] == 1


def test_api_validate_endpoint(client):
    payload = [
        {
            "record_id": 1,
            "entity_name": "Valid Center",
            "state": "Kerala",
            "beds": 25.0,
        },
        {
            "record_id": 2,
            "entity_name": "",  # Empty name should fail
            "state": "Kerala",
        },
    ]
    res = client.post("/interop/v1/validate", json=payload)
    assert res.status_code == 200
    report = res.json()
    assert report["total_evaluated"] == 2
    assert report["valid_count"] == 1
    assert report["quarantined_count"] == 1
    assert report["quarantined_records"][0]["error_type"] == "MISSING_REQUIRED_FIELD"


def test_api_transformation_pipeline_execution():
    """Verify transformation pipeline processing directly."""
    pipeline = TransformationPipeline(
        source_system="HOSPITAL_DIRECTORY",
        dataset_name="canonical_hospital_directory",
    )
    records = [
        {
            "sr_no": 501,
            "hospital_name": "District Hospital Panaji",
            "state": "Goa",
            "district": "North Goa",
            "total_num_beds": 180,
            "number_doctor": 20,
        }
    ]
    valid_objs, quarantined, audit = pipeline.process_records(records)
    assert len(valid_objs) == 1
    assert valid_objs[0].record_id == 501
    assert valid_objs[0].entity_name == "District Hospital Panaji"
    assert valid_objs[0].beds == 180.0
    assert len(quarantined) == 0
