"""
Unit and Integration Tests for Dataset Connectors (All 4 Active Datasets).

Covers:
1. Hospital Directory connector (30,273 records).
2. Aadhaar Enrolment connector (500,000 records).
3. Aadhaar Demographic connector (500,000 records).
4. Commodity Stock connector (15,575 records, string identifiers).
5. Manifest calculation, record count integrity, identifier extraction, uniqueness, slicing, and lookups.
6. Connector registry from interoperability API.
7. Simulated government service connector.
"""

from __future__ import annotations

from pathlib import Path
import pytest

from interoperability.connectors import (
    CSVHospitalConnector,
    CSVSourceConnector,
    SimulatedGovernmentServiceConnector,
)
from interoperability.api import connectors, get_connector

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


# ===========================================================================
# 1. HOSPITAL DIRECTORY CONNECTOR (30,273 RECORDS)
# ===========================================================================

class TestHospitalConnector:
    @pytest.fixture(scope="class")
    def connector(self):
        return CSVHospitalConnector(file_path=DATA_DIR / "canonical_hospital_directory.csv")

    def test_hospital_manifest(self, connector):
        manifest = connector.get_manifest()
        assert manifest.dataset_name == "canonical_hospital_directory"
        assert manifest.source_system == "HOSPITAL_DIRECTORY"
        assert manifest.expected_records == 30273
        assert manifest.unique_record_ids == 30273
        assert "entity_name" in manifest.columns
        assert "beds" in manifest.columns
        assert manifest.sha256_checksum is not None
        assert len(manifest.sha256_checksum) == 64

    def test_hospital_slicing_and_pagination(self, connector):
        batch = connector.extract_records(limit=5, offset=0)
        assert len(batch) == 5
        assert batch[0]["record_id"] == 1
        assert batch[4]["record_id"] == 5

        offset_batch = connector.extract_records(limit=3, offset=10)
        assert len(offset_batch) == 3
        assert offset_batch[0]["record_id"] == 11

    def test_hospital_get_by_id(self, connector):
        record = connector.get_record_by_id(record_id=1)
        assert record is not None
        assert record["record_id"] == 1
        assert "entity_name" in record
        assert record["state"] is not None

        missing = connector.get_record_by_id(record_id=9999999)
        assert missing is None


# ===========================================================================
# 2. AADHAAR ENROLMENT CONNECTOR (500,000 RECORDS)
# ===========================================================================

class TestAadhaarEnrolmentConnector:
    @pytest.fixture(scope="class")
    def connector(self):
        return CSVSourceConnector(
            file_path=DATA_DIR / "canonical_aadhar.csv",
            dataset_name="aadhaar_enrolment",
            source_system="UIDAI_API",
            record_id_column="source_row_number",
        )

    def test_aadhaar_enrolment_manifest(self, connector):
        manifest = connector.get_manifest()
        assert manifest.dataset_name == "aadhaar_enrolment"
        assert manifest.expected_records == 500000
        assert manifest.unique_record_ids == 500000
        assert "enrolment_age_0_5" in manifest.columns
        assert "total_enrolments" in manifest.columns
        assert manifest.sha256_checksum is not None

    def test_aadhaar_enrolment_slicing(self, connector):
        batch = connector.extract_records(limit=10, offset=0)
        assert len(batch) == 10
        assert batch[0]["source_row_number"] == 1
        assert "date" in batch[0]
        assert "state" in batch[0]
        assert "total_enrolments" in batch[0]

    def test_aadhaar_enrolment_get_by_id(self, connector):
        rec = connector.get_record_by_id(record_id=1)
        assert rec is not None
        assert rec["source_row_number"] == 1
        assert rec["state"] is not None


# ===========================================================================
# 3. AADHAAR DEMOGRAPHIC CONNECTOR (500,000 RECORDS)
# ===========================================================================

class TestAadhaarDemographicConnector:
    @pytest.fixture(scope="class")
    def connector(self):
        return CSVSourceConnector(
            file_path=DATA_DIR / "canonical_aadhar_demographic.csv",
            dataset_name="aadhaar_demographic",
            source_system="UIDAI_API",
            record_id_column="source_row_number",
        )

    def test_aadhaar_demographic_manifest(self, connector):
        manifest = connector.get_manifest()
        assert manifest.dataset_name == "aadhaar_demographic"
        assert manifest.expected_records == 500000
        assert manifest.unique_record_ids == 500000
        assert "demographic_age_5_17" in manifest.columns
        assert "demographic_age_18_plus" in manifest.columns
        assert manifest.sha256_checksum is not None

    def test_aadhaar_demographic_slicing(self, connector):
        batch = connector.extract_records(limit=10, offset=0)
        assert len(batch) == 10
        assert batch[0]["source_row_number"] == 1
        assert "demographic_age_18_plus" in batch[0]

    def test_aadhaar_demographic_get_by_id(self, connector):
        rec = connector.get_record_by_id(record_id=1)
        assert rec is not None
        assert rec["source_row_number"] == 1


# ===========================================================================
# 4. COMMODITY STOCK CONNECTOR (15,575 RECORDS, STRING IDS)
# ===========================================================================

class TestCommodityStockConnector:
    @pytest.fixture(scope="class")
    def connector(self):
        return CSVSourceConnector(
            file_path=DATA_DIR / "commodity_stock_canonical.csv",
            dataset_name="commodity_stock",
            source_system="commodity_stock_csv",
            record_id_column="source_record_id",
        )

    def test_commodity_stock_manifest(self, connector):
        manifest = connector.get_manifest()
        assert manifest.dataset_name == "commodity_stock"
        assert manifest.expected_records == 15575
        assert manifest.unique_record_ids == 15575
        assert "commodity_name" in manifest.columns
        assert "observation_date" in manifest.columns
        assert "total_stock" in manifest.columns
        assert manifest.sha256_checksum is not None

    def test_commodity_stock_string_identifier(self, connector):
        batch = connector.extract_records(limit=5, offset=0)
        assert len(batch) == 5
        # Verify commodity identifiers are strings (e.g. 'SRC_0000001')
        first_id = batch[0]["source_record_id"]
        assert isinstance(first_id, str)
        assert first_id == "SRC_0000001"
        assert "commodity_name" in batch[0]

    def test_commodity_stock_get_by_id(self, connector):
        rec = connector.get_record_by_id(record_id="SRC_0000001")
        assert rec is not None
        assert rec["source_record_id"] == "SRC_0000001"
        assert rec["commodity_name"] is not None

        missing = connector.get_record_by_id(record_id="NON_EXISTENT_ID_999")
        assert missing is None


# ===========================================================================
# 5. CONNECTOR REGISTRY & SIMULATOR TESTS
# ===========================================================================

class TestConnectorRegistryAndSimulator:
    def test_api_connectors_registry_keys(self):
        expected_keys = {
            "canonical_hospital_directory",
            "aadhaar_enrolment",
            "aadhaar_demographic",
            "commodity_stock",
        }
        assert expected_keys.issubset(set(connectors.keys()))

    def test_get_connector_valid_and_invalid(self):
        hosp = get_connector("canonical_hospital_directory")
        assert hosp is not None

        stock = get_connector("commodity_stock")
        assert stock is not None

        with pytest.raises(Exception):  # HTTPException 404
            get_connector("invalid_unknown_dataset")

    def test_simulated_connector_contract(self):
        sim = SimulatedGovernmentServiceConnector()
        assert "SIMULATED" in sim.identify_source()
        manifest = sim.get_manifest()
        assert manifest.expected_records == 3
        assert manifest.unique_record_ids == 3
        records = sim.extract_records(limit=2)
        assert len(records) == 2
        rec_101 = sim.get_record_by_id(101)
        assert rec_101 is not None
        assert rec_101["facility_name"] == "District Civil Hospital"
