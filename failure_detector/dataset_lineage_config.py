"""
Dataset-specific lineage and downstream consumer configurations for the four
independent canonical datasets in the Silent Data Pipeline Failure project.

Each dataset has its own source file, record identifier column, source CSV columns,
source-to-canonical field mappings, destination storage tables, and (where defined)
configured downstream consumers. Datasets are never merged into a single graph
and downstream consumers are never shared across unrelated datasets.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Tuple

from interoperability.mapping import (
    RAW_AADHAAR_DEMOGRAPHIC_MAPPING,
    RAW_AADHAAR_ENROLMENT_MAPPING,
    RAW_COMMODITY_STOCK_MAPPING,
    RAW_HOSPITAL_DIRECTORY_MAPPING,
    normalize_dataset_name,
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"


@dataclass(frozen=True)
class FieldLineageMapping:
    """Exact mapping between one actual source CSV column and its canonical field."""
    source_field: str
    canonical_field: str
    aliases: Tuple[str, ...] = ()
    description: str = ""


@dataclass(frozen=True)
class DownstreamConsumerConfig:
    """Configuration for a downstream consumer attached to a single dataset."""
    consumer_id: str
    name: str
    agency: str
    criticality: str  # CRITICAL | HIGH | MEDIUM | LOW
    description: str
    required_fields: Tuple[str, ...]
    optional_fields: Tuple[str, ...] = ()
    consequence_template: str = ""
    mitigation_playbook: str = ""


@dataclass(frozen=True)
class DatasetLineageConfig:
    """Complete lineage topology metadata for one independent dataset."""
    dataset_name: str
    display_name: str
    source_file: str
    source_node_id: str
    source_system: str
    entity_type: str
    identifier_field: str
    canonical_identifier_field: str
    documented_expected_records: int
    field_mappings: Tuple[FieldLineageMapping, ...]
    destination_primary_node_id: str
    destination_primary_table: str
    destination_quarantine_node_id: str
    destination_ledger_node_id: str
    stage_prefix: str = "STAGE"
    node_prefix: str = ""
    consumers: Tuple[DownstreamConsumerConfig, ...] = ()
    consumer_configuration_note: str = ""
    field_aliases: Dict[str, str] = field(default_factory=dict)


HOSPITAL_CONSUMERS_CONFIG: Tuple[DownstreamConsumerConfig, ...] = (
    DownstreamConsumerConfig(
        consumer_id="EMERGENCY_MEDICAL_DISPATCH",
        name="Emergency Medical Dispatch (108/102)",
        agency="National Health Mission & State Emergency Management Services",
        criticality="CRITICAL",
        description=(
            "Real-time Computer-Aided Dispatch (CAD) for ambulances routing emergency "
            "and trauma patients to operational facilities."
        ),
        required_fields=("record_id", "entity_name", "coordinates", "emergency_service", "state", "district"),
        optional_fields=("pincode", "care_type"),
        consequence_template=(
            "Ambulance dispatch CAD routing may fail to locate emergency facilities or "
            "route patients to facilities with unverified 24/7 emergency availability."
        ),
        mitigation_playbook=(
            "Lock CAD routing engine to last verified geospatial snapshot. Immediately route "
            "critical emergencies to verified tertiary regional hospitals and hold dispatch "
            "updates for unverified coordinates."
        ),
    ),
    DownstreamConsumerConfig(
        consumer_id="NATIONAL_HEALTH_REGISTRY",
        name="National Health Facility Registry (HFR / OpenHIE)",
        agency="National Health Authority (NHA) / MoHFW",
        criticality="HIGH",
        description=(
            "Unified national digital directory establishing single source of truth across "
            "federal and state health systems (OpenHIE Facility Registry standard)."
        ),
        required_fields=("record_id", "entity_name", "state", "district", "coordinates", "category", "care_type"),
        optional_fields=("beds", "doctors", "pincode"),
        consequence_template=(
            "Registry sync drift across federated state nodes; downstream applications may "
            "query outdated or missing facility identifiers."
        ),
        mitigation_playbook=(
            "Halt automated sync replication to state federated nodes. Mark dropped record IDs "
            "in provisional audit ledger and request authoritative batch reload."
        ),
    ),
    DownstreamConsumerConfig(
        consumer_id="IMMUNIZATION_COLD_CHAIN",
        name="Immunization & Cold Chain Logistics (eVIN / UIP)",
        agency="Universal Immunization Programme",
        criticality="HIGH",
        description=(
            "Vaccine supply chain and cold chain point allocation monitoring "
            "temperature-sensitive vaccine stocks across districts."
        ),
        required_fields=("record_id", "entity_name", "state", "district", "care_type", "pincode"),
        optional_fields=("coordinates", "subdistrict"),
        consequence_template=(
            "Vaccine replenishment session dispatch failure; cold chain points may be omitted "
            "from distribution scheduling."
        ),
        mitigation_playbook=(
            "Redirect vaccine batch delivery to nearest verified district medical store depot "
            "(DMSD); hold last-mile sub-center re-allocations."
        ),
    ),
    DownstreamConsumerConfig(
        consumer_id="HEALTH_INSURANCE_CLAIMS",
        name="PM-JAY Health Insurance Empanelment & Claims",
        agency="National Health Authority (AB PM-JAY)",
        criticality="HIGH",
        description=(
            "Empanelled health care provider verification engine for cashless patient claim "
            "pre-authorization and fraud detection."
        ),
        required_fields=("record_id", "entity_name", "category", "care_type", "beds", "state", "district"),
        optional_fields=("doctors", "coordinates"),
        consequence_template=(
            "Legitimate patient claims may be held at hospital admission due to unverified "
            "facility bed capacity or category status."
        ),
        mitigation_playbook=(
            "Temporarily exempt affected facility IDs from automated pre-auth blocking; queue "
            "transactions into retroactive manual audit bucket."
        ),
    ),
    DownstreamConsumerConfig(
        consumer_id="DISTRICT_HEALTH_ANALYTICS",
        name="District Public Health Analytics & Planning (HMIS)",
        agency="Directorate of Health Services (State/District)",
        criticality="MEDIUM",
        description=(
            "District epidemiological monitoring, infrastructure gap planning, and "
            "bed-to-population resource allocation dashboards."
        ),
        required_fields=("record_id", "state", "district", "beds", "doctors", "category"),
        optional_fields=("subdistrict", "care_type"),
        consequence_template=(
            "District healthcare capacity indicators may be distorted; miscalculated bed/doctor "
            "ratios can skew infrastructure planning."
        ),
        mitigation_playbook=(
            "Annotate district analytics dashboards with data completeness caveat flags; "
            "substitute missing metrics with prior verified quarterly baseline."
        ),
    ),
)


def _aliases_for(mapping_dict: Dict[str, str], canonical_field: str, source_field: str) -> Tuple[str, ...]:
    aliases = [
        raw_key
        for raw_key, target in mapping_dict.items()
        if target == canonical_field and raw_key != source_field
    ]
    return tuple(sorted(set(aliases)))


HOSPITAL_DIRECTORY_CONFIG = DatasetLineageConfig(
    dataset_name="canonical_hospital_directory",
    display_name="Hospital Directory",
    source_file="canonical_hospital_directory.csv",
    source_node_id="SRC_HOSPITAL_CSV",
    source_system="HOSPITAL_DIRECTORY",
    entity_type="HOSPITAL",
    identifier_field="source_record_id",
    canonical_identifier_field="record_id",
    documented_expected_records=30273,
    field_mappings=(
        FieldLineageMapping("source_record_id", "record_id", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "record_id", "source_record_id")),
        FieldLineageMapping("source_system", "source_system"),
        FieldLineageMapping("entity_type", "entity_type"),
        FieldLineageMapping("schema_version", "schema_version"),
        FieldLineageMapping("entity_name", "entity_name", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "entity_name", "entity_name")),
        FieldLineageMapping("state", "state", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "state", "state")),
        FieldLineageMapping("district", "district", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "district", "district")),
        FieldLineageMapping("subdistrict", "subdistrict", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "subdistrict", "subdistrict")),
        FieldLineageMapping("coordinates", "coordinates", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "coordinates", "coordinates")),
        FieldLineageMapping("pincode", "pincode", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "pincode", "pincode")),
        FieldLineageMapping("category", "category", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "category", "category")),
        FieldLineageMapping("care_type", "care_type", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "care_type", "care_type")),
        FieldLineageMapping("beds", "beds", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "beds", "beds")),
        FieldLineageMapping("doctors", "doctors", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "doctors", "doctors")),
        FieldLineageMapping("emergency_service", "emergency_service", _aliases_for(RAW_HOSPITAL_DIRECTORY_MAPPING, "emergency_service", "emergency_service")),
    ),
    destination_primary_node_id="DEST_HOSPITALS",
    destination_primary_table="destination_hospitals / destination_records",
    destination_quarantine_node_id="DEST_QUARANTINE",
    destination_ledger_node_id="DEST_LEDGER",
    stage_prefix="STAGE",
    consumers=HOSPITAL_CONSUMERS_CONFIG,
    consumer_configuration_note="Five configured hospital directory downstream consumers modeled.",
    field_aliases=dict(RAW_HOSPITAL_DIRECTORY_MAPPING),
)


AADHAAR_ENROLMENT_CONFIG = DatasetLineageConfig(
    dataset_name="canonical_aadhar",
    display_name="Aadhaar Enrolment",
    source_file="canonical_aadhar.csv",
    source_node_id="SRC_AADHAAR_ENROLMENT_CSV",
    source_system="UIDAI_API",
    entity_type="AADHAAR_ENROLMENT",
    identifier_field="source_row_number",
    canonical_identifier_field="source_row_number",
    documented_expected_records=500000,
    field_mappings=(
        FieldLineageMapping("source_row_number", "source_row_number"),
        FieldLineageMapping("source_system", "source_system"),
        FieldLineageMapping("entity_type", "entity_type"),
        FieldLineageMapping("schema_version", "schema_version"),
        FieldLineageMapping("date", "date"),
        FieldLineageMapping("state", "state"),
        FieldLineageMapping("district", "district"),
        FieldLineageMapping("pincode", "pincode"),
        FieldLineageMapping("enrolment_age_0_5", "enrolment_age_0_5", _aliases_for(RAW_AADHAAR_ENROLMENT_MAPPING, "enrolment_age_0_5", "enrolment_age_0_5")),
        FieldLineageMapping("enrolment_age_5_17", "enrolment_age_5_17", _aliases_for(RAW_AADHAAR_ENROLMENT_MAPPING, "enrolment_age_5_17", "enrolment_age_5_17")),
        FieldLineageMapping("enrolment_age_18_plus", "enrolment_age_18_plus", _aliases_for(RAW_AADHAAR_ENROLMENT_MAPPING, "enrolment_age_18_plus", "enrolment_age_18_plus")),
        FieldLineageMapping("total_enrolments", "total_enrolments"),
    ),
    destination_primary_node_id="DEST_AADHAAR_ENROLMENT_RECORDS",
    destination_primary_table="destination_records (canonical_aadhar)",
    destination_quarantine_node_id="DEST_AADHAAR_ENROLMENT_QUARANTINE",
    destination_ledger_node_id="DEST_AADHAAR_ENROLMENT_LEDGER",
    stage_prefix="STAGE_AADHAAR_ENROL",
    node_prefix="AADHAAR_ENROL_",
    consumers=(),
    consumer_configuration_note=(
        "No downstream consumers are configured for canonical_aadhar; "
        "external consumer impact is unconfigured and must not be inferred from hospital systems."
    ),
    field_aliases=dict(RAW_AADHAAR_ENROLMENT_MAPPING),
)


AADHAAR_DEMOGRAPHIC_CONFIG = DatasetLineageConfig(
    dataset_name="canonical_aadhar_demographic",
    display_name="Aadhaar Demographic",
    source_file="canonical_aadhar_demographic.csv",
    source_node_id="SRC_AADHAAR_DEMOGRAPHIC_CSV",
    source_system="UIDAI_API",
    entity_type="AADHAAR_DEMOGRAPHIC",
    identifier_field="source_row_number",
    canonical_identifier_field="source_row_number",
    documented_expected_records=500000,
    field_mappings=(
        FieldLineageMapping("source_row_number", "source_row_number"),
        FieldLineageMapping("source_system", "source_system"),
        FieldLineageMapping("entity_type", "entity_type"),
        FieldLineageMapping("schema_version", "schema_version"),
        FieldLineageMapping("date", "date"),
        FieldLineageMapping("state", "state"),
        FieldLineageMapping("district", "district"),
        FieldLineageMapping("pincode", "pincode"),
        FieldLineageMapping("demographic_age_5_17", "demographic_age_5_17", _aliases_for(RAW_AADHAAR_DEMOGRAPHIC_MAPPING, "demographic_age_5_17", "demographic_age_5_17")),
        FieldLineageMapping("demographic_age_18_plus", "demographic_age_18_plus", _aliases_for(RAW_AADHAAR_DEMOGRAPHIC_MAPPING, "demographic_age_18_plus", "demographic_age_18_plus")),
    ),
    destination_primary_node_id="DEST_AADHAAR_DEMOGRAPHIC_RECORDS",
    destination_primary_table="destination_records (canonical_aadhar_demographic)",
    destination_quarantine_node_id="DEST_AADHAAR_DEMOGRAPHIC_QUARANTINE",
    destination_ledger_node_id="DEST_AADHAAR_DEMOGRAPHIC_LEDGER",
    stage_prefix="STAGE_AADHAAR_DEMO",
    node_prefix="AADHAAR_DEMO_",
    consumers=(),
    consumer_configuration_note=(
        "No downstream consumers are configured for canonical_aadhar_demographic; "
        "external consumer impact is unconfigured."
    ),
    field_aliases=dict(RAW_AADHAAR_DEMOGRAPHIC_MAPPING),
)


COMMODITY_STOCK_CONFIG = DatasetLineageConfig(
    dataset_name="commodity_stock_canonical",
    display_name="Commodity Stock",
    source_file="commodity_stock_canonical.csv",
    source_node_id="SRC_COMMODITY_STOCK_CSV",
    source_system="commodity_stock_csv",
    entity_type="stock_observation",
    identifier_field="source_record_id",
    canonical_identifier_field="source_record_id",
    documented_expected_records=15575,
    field_mappings=(
        FieldLineageMapping("source_record_id", "source_record_id"),
        FieldLineageMapping("source_system", "source_system"),
        FieldLineageMapping("dataset_name", "dataset_name"),
        FieldLineageMapping("schema_version", "schema_version"),
        FieldLineageMapping("entity_type", "entity_type"),
        FieldLineageMapping("commodity_id", "commodity_id"),
        FieldLineageMapping("commodity_name", "commodity_name"),
        FieldLineageMapping("observation_date", "observation_date", _aliases_for(RAW_COMMODITY_STOCK_MAPPING, "observation_date", "observation_date")),
        FieldLineageMapping("day_of_month", "day_of_month", _aliases_for(RAW_COMMODITY_STOCK_MAPPING, "day_of_month", "day_of_month")),
        FieldLineageMapping("month", "month"),
        FieldLineageMapping("year", "year"),
        FieldLineageMapping("region_name", "region_name", _aliases_for(RAW_COMMODITY_STOCK_MAPPING, "region_name", "region_name")),
        FieldLineageMapping("region_label", "region_label", _aliases_for(RAW_COMMODITY_STOCK_MAPPING, "region_label", "region_label")),
        FieldLineageMapping("district_name", "district_name", _aliases_for(RAW_COMMODITY_STOCK_MAPPING, "district_name", "district_name")),
        FieldLineageMapping("district_code", "district_code"),
        FieldLineageMapping("total_stock", "total_stock"),
        FieldLineageMapping("commodity_stock", "commodity_stock"),
        FieldLineageMapping("stock", "stock"),
    ),
    destination_primary_node_id="DEST_COMMODITY_STOCK_RECORDS",
    destination_primary_table="destination_records (commodity_stock_canonical)",
    destination_quarantine_node_id="DEST_COMMODITY_STOCK_QUARANTINE",
    destination_ledger_node_id="DEST_COMMODITY_STOCK_LEDGER",
    stage_prefix="STAGE_COMMODITY",
    node_prefix="COMMODITY_",
    consumers=(),
    consumer_configuration_note=(
        "No downstream consumers are configured for commodity_stock_canonical; "
        "external consumer impact is unconfigured."
    ),
    field_aliases=dict(RAW_COMMODITY_STOCK_MAPPING),
)


DATASET_LINEAGE_CONFIGS: Dict[str, DatasetLineageConfig] = {
    "canonical_hospital_directory": HOSPITAL_DIRECTORY_CONFIG,
    "canonical_aadhar": AADHAAR_ENROLMENT_CONFIG,
    "canonical_aadhar_demographic": AADHAAR_DEMOGRAPHIC_CONFIG,
    "commodity_stock_canonical": COMMODITY_STOCK_CONFIG,
}


def get_dataset_lineage_config(dataset_name: str) -> DatasetLineageConfig:
    """Resolve and return the DatasetLineageConfig for one canonical dataset."""
    canonical = normalize_dataset_name(dataset_name)
    if canonical not in DATASET_LINEAGE_CONFIGS:
        raise ValueError(f"Unsupported lineage dataset: {dataset_name}")
    return DATASET_LINEAGE_CONFIGS[canonical]


def get_source_csv_row_count(config: DatasetLineageConfig) -> int:
    """Read actual source row count from the dataset CSV file (excluding header)."""
    csv_path = DATA_DIR / config.source_file
    if not csv_path.is_file():
        return config.documented_expected_records
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        # Subtract header row
        return max(0, sum(1 for _ in handle) - 1)
