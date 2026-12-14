
"""
Data_pipeline-failure/interoperability/validation.py
Generic Validation and Quality Quarantine Pipeline
for Government Data Interoperability.

Supports multiple canonical datasets through the schema registry.

Invalid records are quarantined with:
- Record identifier
- Original mapped record
- Error category
- Error explanation
- Processing stage
"""

from typing import Any, Dict, List, Optional, Tuple
from pydantic import BaseModel, ValidationError

from interoperability.schemas import (
    CanonicalHospitalDirectoryRecord,
    QuarantinedRecord,
    ValidationReport,
    get_canonical_schema,
)

from interoperability.mapping import SchemaMapper


# ---------------------------------------------------------
# 1. CANONICAL VALIDATOR
# ---------------------------------------------------------

class CanonicalValidator:
    """
    Validates records against the selected canonical schema.

    Supported datasets:
    - Hospital
    - Aadhaar enrolment
    - Aadhaar demographic
    - Commodity stock
    """

    def __init__(self, dataset_name: str = "canonical_hospital_directory"):

        self.dataset_name = dataset_name

        self.schema_model = get_canonical_schema(dataset_name)

    # -----------------------------------------------------
    # IDENTIFIER EXTRACTION
    # -----------------------------------------------------

    @staticmethod
    def get_record_identifier(record: Dict[str, Any]) -> str:

        identifier_fields = (
            "record_id",
            "source_record_id",
            "source_row_number",
        )

        for field in identifier_fields:
            value = record.get(field)

            if value is not None:
                return str(value)

        return "UNKNOWN"

    # -----------------------------------------------------
    # ERROR CLASSIFICATION
    # -----------------------------------------------------

    @staticmethod
    def classify_error(error: Dict[str, Any]) -> str:

        field_name = ".".join(
            str(loc) for loc in error.get("loc", [])
        ).lower()

        error_message = error.get("msg", "").lower()
        error_type = error.get("type", "").lower()

        if (
            "record_id" in field_name
            or "source_record_id" in field_name
            or "source_row_number" in field_name
        ):
            return "INVALID_IDENTIFIER"

        if (
            "missing" in error_type
            or "required" in error_message
            or "cannot be empty" in error_message
        ):
            return "MISSING_REQUIRED_FIELD"

        if "coordinates" in field_name:
            return "INVALID_COORDINATES"

        if (
            "greater_than_equal" in error_type
            or "less_than_equal" in error_type
            or "negative" in error_message
        ):
            return "NEGATIVE_NUMERIC_VALUE"

        return "SCHEMA_TYPE_MISMATCH"

    # -----------------------------------------------------
    # SINGLE RECORD VALIDATION
    # -----------------------------------------------------

    def validate_record(
        self,
        record: Dict[str, Any],
    ) -> Tuple[bool, Optional[BaseModel], Optional[QuarantinedRecord]]:

        record_id_str = self.get_record_identifier(record)

        try:

            validated = self.schema_model.model_validate(record)

            return True, validated, None

        except ValidationError as val_err:

            errors = val_err.errors()

            first_error = errors[0]

            field_name = ".".join(
                str(loc)
                for loc in first_error.get("loc", ["root"])
            )

            error_category = self.classify_error(first_error)

            # Preserve all validation errors in the quarantine message.
            error_details = [
                f"Field '{'.'.join(str(x) for x in err.get('loc', []))}': "
                f"{err.get('msg', 'Validation error')}"
                for err in errors
            ]

            quarantined = QuarantinedRecord(
                record_identifier=record_id_str,
                raw_record=record,
                error_type=error_category,
                error_message="; ".join(error_details),
                stage="CANONICAL_VALIDATION",
            )

            return False, None, quarantined

    # -----------------------------------------------------
    # BATCH VALIDATION
    # -----------------------------------------------------

    def validate_batch(
        self,
        records: List[Dict[str, Any]],
    ) -> ValidationReport:

        valid_records: List[BaseModel] = []

        quarantined_records: List[QuarantinedRecord] = []

        error_distribution: Dict[str, int] = {}

        for record in records:

            is_valid, valid_obj, quarantined_obj = (
                self.validate_record(record)
            )

            if is_valid and valid_obj is not None:

                valid_records.append(valid_obj)

            elif quarantined_obj is not None:

                quarantined_records.append(quarantined_obj)

                error_category = quarantined_obj.error_type

                error_distribution[error_category] = (
                    error_distribution.get(error_category, 0) + 1
                )

        total = len(records)

        valid_count = len(valid_records)

        quarantined_count = len(quarantined_records)

        return ValidationReport(
            is_valid=(quarantined_count == 0),

            total_evaluated=total,

            valid_count=valid_count,

            quarantined_count=quarantined_count,

            valid_records=[
                record.model_dump()
                for record in valid_records
            ],

            quarantined_records=quarantined_records,

            summary={
                "dataset_name": self.dataset_name,

                "acceptance_rate_pct": round(
                    valid_count / total * 100, 2
                ) if total > 0 else 100.0,

                "quarantine_rate_pct": round(
                    quarantined_count / total * 100, 2
                ) if total > 0 else 0.0,

                "error_distribution": error_distribution,
            },
        )


# ---------------------------------------------------------
# 2. TRANSFORMATION PIPELINE
# ---------------------------------------------------------

class TransformationPipeline:
    """
    Complete mapping and validation pipeline.

    Raw Source Record
        |
        v
    Schema Mapping
        |
        v
    Canonical Validation
        |
        +----> Valid Records
        |
        +----> Quarantined Records
    """

    def __init__(
        self,
        source_system: str = "HOSPITAL_DIRECTORY",
        custom_mapping: Optional[Dict[str, str]] = None,
        dataset_name: str = "canonical_hospital_directory",
    ):

        self.dataset_name = dataset_name

        self.mapper = SchemaMapper(
            source_system=source_system,
            custom_mapping=custom_mapping,
            dataset_name=dataset_name,
        )

        self.validator = CanonicalValidator(
            dataset_name=dataset_name
        )

        self.schema_model = get_canonical_schema(dataset_name)

    # -----------------------------------------------------
    # PROCESS RECORDS
    # -----------------------------------------------------

    def process_records(
        self,
        raw_records: List[Dict[str, Any]],
    ) -> Tuple[List[BaseModel], List[QuarantinedRecord], Dict[str, Any]]:

        # Step 1: Map source records.
        mapped_records, mapping_audit = (
            self.mapper.map_batch(raw_records)
        )

        # Step 2: Validate mapped records.
        validation_report = (
            self.validator.validate_batch(mapped_records)
        )

        # Step 3: Convert accepted records into selected schema objects.
        valid_objects = [
            self.schema_model.model_validate(record)
            for record in validation_report.valid_records
        ]

        # Step 4: Generate pipeline audit.
        audit = {

            "source_system": self.mapper.source_system,

            "dataset_name": self.dataset_name,

            "total_input_records": len(raw_records),

            "valid_records_count": len(valid_objects),

            "quarantined_records_count": len(
                validation_report.quarantined_records
            ),

            "mapping_audit": mapping_audit,

            "validation_summary": validation_report.summary,
        }

        return (
            valid_objects,
            validation_report.quarantined_records,
            audit,
        )
