
"""
Data_pipeline-failure/interoperability/schemas.py
Canonical schemas and request/response models for Government Data Interoperability.

Each dataset has an independent canonical schema.
Shared manifest, quarantine, validation and API models are dataset-independent.
"""

from datetime import datetime, timezone
import pandas as pd
from typing import Any, Dict, List, Optional, Type

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SCHEMA_VERSION = "1.0.0"


# ============================================================
# SHARED BASE MODEL
# ============================================================

class CanonicalBaseRecord(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    source_system: str
    entity_type: str
    schema_version: str = SCHEMA_VERSION

    @field_validator("source_system", "entity_type", mode="before")
    @classmethod
    def validate_metadata(cls, value):
        if value is None:
            raise ValueError("Required metadata cannot be null.")

        value = str(value).strip()

        if not value or value.lower() in ("nan", "none", "null"):
            raise ValueError("Required metadata cannot be empty.")

        return value

    @field_validator("schema_version", mode="before")
    @classmethod
    def normalize_schema_version(cls, value):
        if value is None:
            return SCHEMA_VERSION

        value = str(value).strip()

        if value.lower() in ("", "nan", "none", "null"):
            return SCHEMA_VERSION

        return value


# ============================================================
# 1. HOSPITAL DIRECTORY SCHEMA
# ============================================================


class CanonicalHospitalDirectoryRecord(BaseModel):

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    @model_validator(mode="before")
    @classmethod
    def normalize_hospital_input(cls, data):
        if isinstance(data, dict):
            data = data.copy()

            if "record_id" not in data and "source_record_id" in data:
                data["record_id"] = data["source_record_id"]

        return data

    record_id: int = Field(..., gt=0)

    source_system: str = "HOSPITAL_DIRECTORY"
    entity_type: str = "HOSPITAL"

    entity_name: str = Field(..., min_length=1)
    state: str = Field(..., min_length=1)
    state_id: Optional[Any] = None

    district: Optional[str] = None
    district_id: Optional[Any] = None
    subdistrict: Optional[str] = None
    town: Optional[str] = None
    village: Optional[str] = None
    address: Optional[str] = None
    category: Optional[str] = None
    care_type: Optional[str] = None
    medicine_discipline: Optional[str] = None
    specialties: Optional[str] = None
    facilities: Optional[str] = None
    coordinates: Optional[str] = None

    pincode: Optional[float] = None
    beds: Optional[float] = Field(default=None, ge=0)
    doctors: Optional[float] = Field(default=None, ge=0)
    medical_consultants: Optional[Any] = None
    private_wards: Optional[Any] = None
    beds_for_economically_weaker_sections: Optional[Any] = None

    emergency_service: Optional[str] = None
    established_year: Optional[Any] = None
    schema_version: str = SCHEMA_VERSION

    @field_validator(
        "entity_name",
        "state",
        "district",
        "subdistrict",
        "town",
        "village",
        "address",
        "category",
        "care_type",
        "medicine_discipline",
        "specialties",
        "facilities",
        "emergency_service",
        mode="before",
    )
    @classmethod
    def normalize_string_fields(cls, value, info):

        if value is None:
            if info.field_name in ("entity_name", "state"):
                raise ValueError("Required field cannot be null.")
            return None

        value = str(value).strip()

        if value.lower() in ("", "nan", "none", "null"):
            if info.field_name in ("entity_name", "state"):
                raise ValueError("Required field cannot be empty.")
            return None

        return value

    @field_validator("schema_version", mode="before")
    @classmethod
    def normalize_hospital_schema_version(cls, value):

        if value is None:
            return SCHEMA_VERSION

        value = str(value).strip()

        if value in ("1.0", "1"):
            return SCHEMA_VERSION

        return value

    @field_validator("coordinates", mode="before")
    @classmethod
    def validate_coordinates(cls, value):
        if value is None:
            return None

        value = str(value).strip()

        if value.lower() in ("", "nan", "none", "null", "error"):
            return None

        parts = [p.strip() for p in value.split(",")]

        if len(parts) != 2:
            raise ValueError("Coordinates must use latitude, longitude format.")

        try:
            lat = float(parts[0])
            lon = float(parts[1])
        except ValueError:
            raise ValueError("Coordinates must contain numeric values.")

        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError("Coordinates are outside valid geographic ranges.")

        return f"{lat}, {lon}"

    @field_validator("beds", "doctors", mode="before")
    @classmethod
    def validate_non_negative_numeric(cls, value):
        if value is None:
            return None

        try:
            number = float(value)
        except (TypeError, ValueError):
            raise ValueError("Invalid numeric value.")

        if pd.isna(number):
            return None

        if number < 0:
            raise ValueError("Value cannot be negative.")

        return number

# ============================================================
# 2. AADHAAR ENROLMENT SCHEMA
# ============================================================

class CanonicalAadhaarEnrolment(CanonicalBaseRecord):

    source_row_number: int = Field(..., gt=0)

    date: str
    state: str
    district: str

    pincode: Optional[int] = Field(
        default=None, ge=100000, le=999999
    )

    enrolment_age_0_5: int = Field(..., ge=0)
    enrolment_age_5_17: int = Field(..., ge=0)
    enrolment_age_18_plus: int = Field(..., ge=0)
    total_enrolments: int = Field(..., ge=0)

    @field_validator("date", mode="before")
    @classmethod
    def validate_date(cls, value):

        if value is None:
            raise ValueError("Date is required.")

        value = str(value).strip()

        try:
            datetime.strptime(value, "%Y-%m-%d")
        except ValueError:
            raise ValueError("Date must use YYYY-MM-DD format.")

        return value

    @field_validator("state", "district", mode="before")
    @classmethod
    def validate_location(cls, value):

        if value is None:
            raise ValueError("Location is required.")

        value = str(value).strip()

        if value.lower() in ("", "nan", "none", "null"):
            raise ValueError("Location cannot be empty.")

        return value


# ============================================================
# 3. AADHAAR DEMOGRAPHIC SCHEMA
# ============================================================

class CanonicalAadhaarDemographic(CanonicalBaseRecord):

    source_row_number: int = Field(..., gt=0)

    date: str
    state: str
    district: str

    pincode: Optional[int] = Field(
        default=None, ge=100000, le=999999
    )

    demographic_age_5_17: int = Field(..., ge=0)
    demographic_age_18_plus: int = Field(..., ge=0)

    @field_validator("date", mode="before")
    @classmethod
    def validate_date(cls, value):

        if value is None:
            raise ValueError("Date is required.")

        value = str(value).strip()

        try:
            datetime.strptime(value, "%Y-%m-%d")
        except ValueError:
            raise ValueError("Date must use YYYY-MM-DD format.")

        return value

    @field_validator("state", "district", mode="before")
    @classmethod
    def validate_location(cls, value):

        if value is None:
            raise ValueError("Location is required.")

        value = str(value).strip()

        if value.lower() in ("", "nan", "none", "null"):
            raise ValueError("Location cannot be empty.")

        return value


# ============================================================
# 4. COMMODITY STOCK SCHEMA
# ============================================================

class CanonicalCommodityStock(CanonicalBaseRecord):

    source_record_id: str = Field(..., min_length=1)

    dataset_name: str = Field(..., min_length=1)

    commodity_id: Optional[str] = None
    commodity_name: str = Field(..., min_length=1)

    observation_date: str

    day_of_month: Optional[int] = Field(
        default=None, ge=1, le=31
    )

    month: Optional[int] = Field(
        default=None, ge=1, le=12
    )

    year: Optional[int] = Field(
        default=None, ge=1900
    )

    region_name: Optional[str] = None
    region_label: Optional[str] = None

    district_name: Optional[str] = None
    district_code: Optional[str] = None

    total_stock: Optional[float] = Field(default=None, ge=0)
    commodity_stock: Optional[float] = Field(default=None, ge=0)
    stock: Optional[float] = Field(default=None, ge=0)

    @field_validator(
        "source_record_id",
        "dataset_name",
        "commodity_name",
        "observation_date",
        mode="before",
    )
    @classmethod
    def validate_required_text(cls, value):

        if value is None:
            raise ValueError("Required field cannot be null.")

        value = str(value).strip()

        if value.lower() in ("", "nan", "none", "null"):
            raise ValueError("Required field cannot be empty.")

        return value


# ============================================================
# DATASET SCHEMA REGISTRY
# ============================================================

CANONICAL_SCHEMA_REGISTRY: Dict[str, Type[BaseModel]] = {

    "canonical_hospital_directory": CanonicalHospitalDirectoryRecord,
    "hospital": CanonicalHospitalDirectoryRecord,
    "hospital_directory": CanonicalHospitalDirectoryRecord,

    "aadhaar_enrolment": CanonicalAadhaarEnrolment,
    "canonical_aadhar": CanonicalAadhaarEnrolment,

    "aadhaar_demographic": CanonicalAadhaarDemographic,
    "canonical_aadhar_demographic": CanonicalAadhaarDemographic,

    "commodity_stock": CanonicalCommodityStock,
    "commodity_stock_canonical": CanonicalCommodityStock,
}


def get_canonical_schema(dataset_name: str) -> Type[BaseModel]:
    """Return the appropriate canonical schema for a dataset."""

    key = dataset_name.strip().lower()

    if key not in CANONICAL_SCHEMA_REGISTRY:
        raise ValueError(
            f"No canonical schema registered for dataset: {dataset_name}"
        )

    return CANONICAL_SCHEMA_REGISTRY[key]


# ============================================================
# SHARED MANIFEST MODEL
# ============================================================

class SourceManifest(BaseModel):

    source_system: str
    dataset_name: str

    schema_version: str = SCHEMA_VERSION

    expected_records: int
    unique_record_ids: int

    columns: List[str]

    sha256_checksum: Optional[str] = None

    generated_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


# ============================================================
# SHARED QUARANTINE MODEL
# ============================================================

class QuarantinedRecord(BaseModel):

    record_identifier: Optional[str] = None

    raw_record: Dict[str, Any]

    error_type: str
    error_message: str

    stage: str = "CANONICAL_VALIDATION"

    timestamp: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


# ============================================================
# SHARED VALIDATION REPORT
# ============================================================

class ValidationReport(BaseModel):

    is_valid: bool

    total_evaluated: int
    valid_count: int
    quarantined_count: int

    valid_records: List[Dict[str, Any]] = Field(default_factory=list)

    quarantined_records: List[QuarantinedRecord] = Field(
        default_factory=list
    )

    summary: Dict[str, Any] = Field(default_factory=dict)


# ============================================================
# API REQUEST AND RESPONSE MODELS
# ============================================================

class TransformRequest(BaseModel):

    source_system: str = "HOSPITAL_DIRECTORY"

    dataset_name: str = "canonical_hospital_directory"

    records: List[Dict[str, Any]]


class TransformResponse(BaseModel):

    source_system: str
    dataset_name: str

    total_input_records: int

    transformed_records: List[Dict[str, Any]]

    quarantined_records: List[QuarantinedRecord]

    mapping_audit: Dict[str, Any]
