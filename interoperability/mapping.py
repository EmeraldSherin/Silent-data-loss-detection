
"""
Dataset-specific mapping into canonical schemas.

Supported datasets:
- canonical_hospital_directory
- canonical_aadhar
- canonical_aadhar_demographic
- commodity_stock_canonical

Raw field names are normalized before mapping.
Unmapped source fields are recorded in the mapping audit.
"""

from __future__ import annotations

import logging
import math
import re
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from interoperability.schemas import (
    SCHEMA_VERSION,
    get_canonical_schema,
)

logger = logging.getLogger("interoperability.mapping")


# ============================================================
# 1. RAW FIELD MAPPINGS
# ============================================================

RAW_HOSPITAL_DIRECTORY_MAPPING: Dict[str, str] = {
    "sr_no": "record_id",
    "source_record_id": "record_id",
    "record_id": "record_id",
    "hospital_name": "entity_name",
    "entity_name": "entity_name",
    "state": "state",
    "state_id": "state_id",
    "district": "district",
    "district_id": "district_id",
    "subdistrict": "subdistrict",
    "town": "town",
    "village": "village",
    "address_original_first_line": "address",
    "address": "address",
    "hospital_category": "category",
    "category": "category",
    "hospital_care_type": "care_type",
    "care_type": "care_type",
    "discipline_systems_of_medicine": "medicine_discipline",
    "medicine_discipline": "medicine_discipline",
    "specialties": "specialties",
    "facilities": "facilities",
    "location_coordinates": "coordinates",
    "coordinates": "coordinates",
    "pincode": "pincode",
    "total_num_beds": "beds",
    "beds": "beds",
    "number_doctor": "doctors",
    "doctors": "doctors",
    "num_mediconsultant_or_expert": "medical_consultants",
    "medical_consultants": "medical_consultants",
    "number_private_wards": "private_wards",
    "private_wards": "private_wards",
    "num_bed_for_eco_weaker_sec": "beds_for_economically_weaker_sections",
    "beds_for_economically_weaker_sections": "beds_for_economically_weaker_sections",
    "emergency_services": "emergency_service",
    "emergency_service": "emergency_service",
    "establised_year": "established_year",
    "established_year": "established_year",
}

STATE_HEALTH_PORTAL_MAPPING: Dict[str, str] = {
    "facility_id": "record_id",
    "facility_name": "entity_name",
    "state_name": "state",
    "district_name": "district",
    "taluk": "subdistrict",
    "facility_type": "category",
    "care_level": "care_type",
    "geo_point": "coordinates",
    "postal_code": "pincode",
    "total_beds": "beds",
    "num_doctors": "doctors",
    "has_emergency": "emergency_service",
}

RAW_AADHAAR_ENROLMENT_MAPPING: Dict[str, str] = {
    "source_row_number": "source_row_number",
    "date": "date",
    "state": "state",
    "district": "district",
    "pincode": "pincode",
    "age_0_5": "enrolment_age_0_5",
    "enrolment_age_0_5": "enrolment_age_0_5",
    "age_5_17": "enrolment_age_5_17",
    "enrolment_age_5_17": "enrolment_age_5_17",
    "age_18_greater": "enrolment_age_18_plus",
    "age_18_plus": "enrolment_age_18_plus",
    "enrolment_age_18_plus": "enrolment_age_18_plus",
    "total_enrolments": "total_enrolments",
}

RAW_AADHAAR_DEMOGRAPHIC_MAPPING: Dict[str, str] = {
    "source_row_number": "source_row_number",
    "date": "date",
    "state": "state",
    "district": "district",
    "pincode": "pincode",
    "demo_age_5_17": "demographic_age_5_17",
    "demographic_age_5_17": "demographic_age_5_17",
    "demo_age_17_": "demographic_age_18_plus",
    "demo_age_18_plus": "demographic_age_18_plus",
    "demographic_age_18_plus": "demographic_age_18_plus",
}

RAW_COMMODITY_STOCK_MAPPING: Dict[str, str] = {
    "source_record_id": "source_record_id",
    "dataset_name": "dataset_name",
    "commodity_id": "commodity_id",
    "commodity_name": "commodity_name",
    "date": "observation_date",
    "observation_date": "observation_date",
    "individual_date": "day_of_month",
    "day": "day_of_month",
    "day_of_month": "day_of_month",
    "month": "month",
    "year": "year",
    "code": "region_label",
    "region": "region_name",
    "region_name": "region_name",
    "region_label": "region_label",
    "district_name": "district_name",
    "district": "district_name",
    "district_code": "district_code",
    "total_stock": "total_stock",
    "commodity_stock": "commodity_stock",
    "stock": "stock",
}


# ============================================================
# 2. DATASET CONFIGURATION AND ALIASES
# ============================================================

DATASET_CONFIG: Dict[str, Dict[str, Any]] = {
    "canonical_hospital_directory": {
        "schema_name": "hospital",
        "source_system": "HOSPITAL_DIRECTORY",
        "entity_type": "HOSPITAL",
        "mapping": RAW_HOSPITAL_DIRECTORY_MAPPING,
    },
    "canonical_aadhar": {
        "schema_name": "aadhaar_enrolment",
        "source_system": "UIDAI_API",
        "entity_type": "AADHAAR_ENROLMENT",
        "mapping": RAW_AADHAAR_ENROLMENT_MAPPING,
    },
    "canonical_aadhar_demographic": {
        "schema_name": "aadhaar_demographic",
        "source_system": "UIDAI_API",
        "entity_type": "AADHAAR_DEMOGRAPHIC",
        "mapping": RAW_AADHAAR_DEMOGRAPHIC_MAPPING,
    },
    "commodity_stock_canonical": {
        "schema_name": "commodity_stock",
        "source_system": "commodity_stock_csv",
        "entity_type": "stock_observation",
        "mapping": RAW_COMMODITY_STOCK_MAPPING,
    },
}

DATASET_ALIASES = {
    "hospital": "canonical_hospital_directory",
    "hospital_directory": "canonical_hospital_directory",
    "canonical_hospital_directory": "canonical_hospital_directory",

    "aadhaar_enrolment": "canonical_aadhar",
    "aadhar_enrolment": "canonical_aadhar",
    "canonical_aadhar": "canonical_aadhar",

    "aadhaar_demographic": "canonical_aadhar_demographic",
    "aadhar_demographic": "canonical_aadhar_demographic",
    "canonical_aadhar_demographic": "canonical_aadhar_demographic",

    "commodity_stock": "commodity_stock_canonical",
    "commodity_stock_canonical": "commodity_stock_canonical",
}


def normalize_dataset_name(dataset_name: str) -> str:
    """Resolve a dataset alias to its canonical dataset key."""
    key = str(dataset_name).strip().lower()

    if key in ("canonical_hospital", "canonical-hospital", "canonical hospital", "canonicalhospital"):
        raise ValueError(
            f"Obsolete dataset identifier '{dataset_name}' is rejected. "
            f"Use 'canonical_hospital_directory' instead."
        )

    if key not in DATASET_ALIASES:
        raise ValueError(
            f"Unsupported dataset name: {dataset_name}. "
            f"Supported datasets: {list(DATASET_CONFIG)}"
        )

    return DATASET_ALIASES[key]


def normalize_field_name(field_name: Any) -> str:
    """Normalize source column names to lowercase snake_case."""
    value = str(field_name).strip().lower()
    value = re.sub(r"[\s\-]+", "_", value)
    return value


# ============================================================
# 3. GENERIC SCHEMA MAPPER
# ============================================================

class SchemaMapper:
    """
    Convert source records into canonical field names.

    Dataset name determines the mapping. This avoids ambiguity
    when multiple datasets share the same source system.
    """

    def __init__(
        self,
        source_system: Optional[str] = None,
        custom_mapping: Optional[Dict[str, str]] = None,
        dataset_name: Optional[str] = None,
    ):
        # Backward compatibility for existing hospital callers.
        if dataset_name is None:
            if source_system == "STATE_HEALTH_PORTAL":
                dataset_name = "canonical_hospital_directory"
            elif source_system in (None, "HOSPITAL_DIRECTORY"):
                dataset_name = "canonical_hospital_directory"
            else:
                raise ValueError(
                    "dataset_name is required for this source system. "
                    "UIDAI_API must specify whether the dataset is "
                    "Aadhaar enrolment or Aadhaar demographic."
                )

        self.dataset_name = normalize_dataset_name(dataset_name)
        self.config = DATASET_CONFIG[self.dataset_name]

        self.source_system = (
            source_system or self.config["source_system"]
        )
        self.entity_type = self.config["entity_type"]

        self.field_map = (
            {
                normalize_field_name(key): value
                for key, value in custom_mapping.items()
            }
            if custom_mapping is not None
            else self.config["mapping"]
        )

        self.schema_model = get_canonical_schema(
            self.config["schema_name"]
        )
        self.canonical_fields = set(
            self.schema_model.model_fields.keys()
        )

    # --------------------------------------------------------
    # VALUE NORMALIZATION
    # --------------------------------------------------------

    @staticmethod
    def normalize_value(value: Any) -> Any:
        """Normalize empty and null-like scalar source values."""

        if value is None:
            return None

        if isinstance(value, float):
            if not math.isfinite(value):
                return None

        if isinstance(value, str):
            cleaned = value.strip()

            if cleaned.lower() in {
                "",
                "nan",
                "none",
                "null",
                "na",
                "n/a",
            }:
                return None

            return cleaned

        return value

    @staticmethod
    def _convert_integer(value: Any) -> Any:
        if value is None:
            return None

        try:
            number = float(value)

            if not math.isfinite(number):
                return None

            if number.is_integer():
                return int(number)

            return value

        except (TypeError, ValueError):
            return value

    @staticmethod
    def _convert_float(value: Any) -> Any:
        if value is None:
            return None

        try:
            number = float(value)
            return number if math.isfinite(number) else None
        except (TypeError, ValueError):
            return value

    @staticmethod
    def _normalize_date(value: Any, accepted_formats: tuple) -> Any:
        """
        Convert recognized date formats to YYYY-MM-DD.

        Invalid non-null values are preserved so the baseline
        generator can count them as invalid instead of hiding them.
        """
        if value is None:
            return None

        text = str(value).strip()

        for date_format in accepted_formats:
            try:
                return datetime.strptime(
                    text, date_format
                ).strftime("%Y-%m-%d")
            except ValueError:
                continue

        return text

    @staticmethod
    def _extract_region_name(value: Any) -> Any:
        """Extract region name from values such as 'Region Name: Karnataka'."""
        if value is None:
            return None

        text = str(value).strip()

        match = re.match(
            r"^\s*Region\s*Name\s*:\s*(.*?)\s*$",
            text,
            flags=re.IGNORECASE,
        )

        if match:
            return match.group(1).strip() or None

        return None

    # --------------------------------------------------------
    # DATASET-SPECIFIC VALUE CONVERSION
    # --------------------------------------------------------

    def _convert_dataset_values(
        self,
        record: Dict[str, Any],
    ) -> Dict[str, Any]:

        integer_fields = {
            "source_row_number",
            "pincode",
            "enrolment_age_0_5",
            "enrolment_age_5_17",
            "enrolment_age_18_plus",
            "total_enrolments",
            "demographic_age_5_17",
            "demographic_age_18_plus",
            "day_of_month",
            "month",
            "year",
        }

        float_fields = {
            "beds",
            "doctors",
            "total_stock",
            "commodity_stock",
            "stock",
        }

        for field in integer_fields:
            if field in record:
                record[field] = self._convert_integer(record[field])

        for field in float_fields:
            if field in record:
                record[field] = self._convert_float(record[field])

        if self.dataset_name == "canonical_hospital_directory":
            if "record_id" in record:
                record["record_id"] = self._convert_integer(
                    record["record_id"]
                )

            for int_field in ("state_id", "district_id"):
                if int_field in record:
                    record[int_field] = self._convert_integer(record[int_field])

            for float_field in (
                "pincode",
                "medical_consultants",
                "private_wards",
                "beds_for_economically_weaker_sections",
            ):
                if float_field in record:
                    record[float_field] = self._convert_float(record[float_field])

        elif self.dataset_name in {
            "canonical_aadhar",
            "canonical_aadhar_demographic",
        }:
            if "date" in record:
                record["date"] = self._normalize_date(
                    record["date"],
                    ("%d-%m-%Y", "%Y-%m-%d"),
                )

        elif self.dataset_name == "commodity_stock_canonical":
            if "commodity_id" in record:
                value = record["commodity_id"]
                if value is not None:
                    record["commodity_id"] = str(value).strip()

            if "observation_date" in record:
                record["observation_date"] = self._normalize_date(
                    record["observation_date"],
                    ("%Y-%m-%d", "%d-%m-%Y"),
                )

            # The source Code column is retained as region_label.
            # Extract the region only when the expected prefix exists.
            region_label = record.get("region_label")
            extracted_region = self._extract_region_name(region_label)

            if extracted_region is not None:
                record["region_name"] = extracted_region

        # Derive total enrolments only when all three components
        # are present and numeric. Do not invent a total from
        # incomplete or invalid source values.
        if self.dataset_name == "canonical_aadhar":
            age_fields = (
                "enrolment_age_0_5",
                "enrolment_age_5_17",
                "enrolment_age_18_plus",
            )

            age_values = [record.get(field) for field in age_fields]

            if all(
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and math.isfinite(float(value))
                for value in age_values
            ):
                # Preserve a source-provided total if one exists.
                if record.get("total_enrolments") is None:
                    record["total_enrolments"] = sum(age_values)
            elif record.get("total_enrolments") is None:
                record["total_enrolments"] = None

        return record

    # --------------------------------------------------------
    # SINGLE RECORD MAPPING
    # --------------------------------------------------------

    def map_record(
        self,
        raw_record: Dict[str, Any],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:

        canonical_record: Dict[str, Any] = {
            "source_system": self.source_system,
            "entity_type": self.entity_type,
            "schema_version": SCHEMA_VERSION,
        }

        # Commodity schema requires dataset_name.
        if self.dataset_name == "commodity_stock_canonical":
            canonical_record["dataset_name"] = self.dataset_name

        mapped_fields: List[str] = []
        unmapped_fields: List[str] = []

        for raw_key, raw_value in raw_record.items():
            normalized_key = normalize_field_name(raw_key)

            target_key = self.field_map.get(normalized_key)

            # Permit already-canonical field names.
            if (
                target_key is None
                and normalized_key in self.canonical_fields
            ):
                target_key = normalized_key

            if target_key is None:
                unmapped_fields.append(str(raw_key))
                continue

            clean_value = self.normalize_value(raw_value)

            canonical_record[target_key] = clean_value

            mapped_fields.append(
                f"{raw_key}->{target_key}"
            )

        canonical_record = self._convert_dataset_values(
            canonical_record
        )

        audit = {
            "dataset_name": self.dataset_name,
            "source_system": self.source_system,
            "mapped_fields_count": len(mapped_fields),
            "unmapped_fields_count": len(unmapped_fields),
            "mapped_fields": mapped_fields,
            "unmapped_fields": unmapped_fields,
        }

        return canonical_record, audit

    # --------------------------------------------------------
    # BATCH MAPPING
    # --------------------------------------------------------

    def map_batch(
        self,
        records: List[Dict[str, Any]],
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:

        mapped_records: List[Dict[str, Any]] = []

        total_mapped_fields = 0
        total_unmapped_fields = 0
        unmapped_field_frequency: Dict[str, int] = {}

        for raw_record in records:
            mapped, audit = self.map_record(raw_record)
            mapped_records.append(mapped)

            total_mapped_fields += audit["mapped_fields_count"]
            total_unmapped_fields += audit["unmapped_fields_count"]

            for field in audit["unmapped_fields"]:
                unmapped_field_frequency[field] = (
                    unmapped_field_frequency.get(field, 0) + 1
                )

        batch_audit = {
            "dataset_name": self.dataset_name,
            "source_system": self.source_system,
            "total_input_records": len(records),
            "total_mapped_fields": total_mapped_fields,
            "total_unmapped_fields": total_unmapped_fields,
            "unmapped_field_frequency": unmapped_field_frequency,
        }

        return mapped_records, batch_audit
