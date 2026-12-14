
"""
Data_pipeline-failure/interoperability/api.py
Generic Government Data Interoperability Source API.

Supports:
- Hospital directory
- Aadhaar enrolment
- Aadhaar demographic
- Commodity stock

Provides:
- Dataset health checks
- Dataset manifests
- Paginated record extraction
- Canonical validation and transformation
- Transfer orchestration
- Run details and reconciliation
"""

from pathlib import Path
from typing import Any, Dict, List, Optional
import json
import logging
import os

from fastapi import FastAPI, HTTPException, Query, status
from pydantic import BaseModel, Field

from destination.storage import (
    get_database_path,
    is_test_database,
)

logger = logging.getLogger("interoperability.api")

from interoperability.schemas import (
    SCHEMA_VERSION,
    SourceManifest,
    ValidationReport,
    TransformRequest,
    TransformResponse,
)
from interoperability.connectors import (
    CSVHospitalConnector,
    CSVSourceConnector,
)
from interoperability.validation import (
    CanonicalValidator,
    TransformationPipeline,
)


# ---------------------------------------------------------
# APPLICATION
# ---------------------------------------------------------

app = FastAPI(
    title="Government Data Interoperability API",
    description=(
        "Generic source interoperability API supporting "
        "multiple government datasets."
    ),
    version="2.0.0",
)


# ---------------------------------------------------------
# DATASET CONNECTOR REGISTRY
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

_STORAGE_TO_CONNECTOR_KEY = {
    "canonical_hospital_directory": "canonical_hospital_directory",
    "hospital_directory": "canonical_hospital_directory",
    "canonical_aadhar": "aadhaar_enrolment",
    "aadhaar_enrolment": "aadhaar_enrolment",
    "canonical_aadhar_demographic": "aadhaar_demographic",
    "aadhaar_demographic": "aadhaar_demographic",
    "commodity_stock_canonical": "commodity_stock",
    "commodity_stock": "commodity_stock",
}


def _configured_source_path(
    env_var: str,
    canonical_fallback: Path,
) -> Path:
    configured = os.environ.get(env_var, "").strip()
    if configured:
        return Path(configured)
    return canonical_fallback


hospital_connector = CSVHospitalConnector(
    file_path=_configured_source_path(
        "DATASET_HOSPITAL_CSV",
        DATA_DIR / "canonical_hospital_directory.csv",
    ),
    dataset_name="canonical_hospital_directory",
)

connectors = {
    "canonical_hospital_directory": hospital_connector,

    "aadhaar_enrolment": CSVSourceConnector(
        file_path=_configured_source_path(
            "DATASET_AADHAAR_ENROLMENT_CSV",
            DATA_DIR / "canonical_aadhar.csv",
        ),
        dataset_name="aadhaar_enrolment",
        source_system="UIDAI_API",
        record_id_column="source_row_number",
    ),

    "aadhaar_demographic": CSVSourceConnector(
        file_path=_configured_source_path(
            "DATASET_AADHAAR_DEMOGRAPHIC_CSV",
            DATA_DIR / "canonical_aadhar_demographic.csv",
        ),
        dataset_name="aadhaar_demographic",
        source_system="UIDAI_API",
        record_id_column="source_row_number",
    ),

    "commodity_stock": CSVSourceConnector(
        file_path=_configured_source_path(
            "DATASET_COMMODITY_CSV",
            DATA_DIR / "commodity_stock_canonical.csv",
        ),
        dataset_name="commodity_stock",
        source_system="commodity_stock_csv",
        record_id_column="source_record_id",
    ),
}


def _resolve_connector_key(dataset_name: str) -> Optional[str]:
    key = str(dataset_name).strip().lower()
    if key in ("canonical_hospital", "canonical-hospital", "canonical hospital", "canonicalhospital"):
        return None
    if dataset_name in connectors:
        return dataset_name
    return _STORAGE_TO_CONNECTOR_KEY.get(key)


def get_connector(dataset_name: str):
    """Return the connector registered for a dataset."""

    resolved_key = _resolve_connector_key(dataset_name)
    connector = connectors.get(resolved_key) if resolved_key else None

    if connector is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "error": "DATASET_NOT_FOUND",
                "dataset_name": dataset_name,
                "supported_datasets": list(connectors.keys()),
            },
        )

    return connector


# ---------------------------------------------------------
# HOME
# ---------------------------------------------------------

@app.get("/", tags=["General"])
def home() -> Dict[str, Any]:
    return {
        "project": (
            "Silent Data Pipeline Failure Detection "
            "and Time-to-Threshold Forecasting"
        ),
        "service": "Generic Government Data Interoperability API",
        "status": "operational",
        "schema_version": SCHEMA_VERSION,
        "supported_datasets": list(connectors.keys()),
        "endpoints": {
            "health": "/health",
            "manifest": "/datasets/{dataset_name}/manifest",
            "records": "/datasets/{dataset_name}/records",
            "validate": "/interop/v1/validate",
            "transform": "/interop/v1/transform",
            "transfer": "/interop/v1/transfer",
        },
    }


@app.on_event("startup")
def log_startup_configuration():
    db_path = get_database_path()
    logger.info(
        "Government Data Interoperability API started with database_file=%s (is_test_db=%s)",
        db_path,
        is_test_database(db_path),
    )


# ---------------------------------------------------------
# HEALTH CHECK
# ---------------------------------------------------------

@app.get("/health", tags=["General"])
def health() -> Dict[str, Any]:
    """Check availability of all registered source datasets."""

    dataset_status = {}

    for dataset_name, connector in connectors.items():
        exists = connector.file_path.exists()

        dataset_status[dataset_name] = {
            "status": "healthy" if exists else "degraded",
            "dataset_exists": exists,
            "source_system": connector.identify_source(),
            "file_path": str(connector.file_path),
        }

    all_healthy = all(
        item["dataset_exists"]
        for item in dataset_status.values()
    )

    db_path = get_database_path()

    return {
        "status": "healthy" if all_healthy else "degraded",
        "total_datasets": len(connectors),
        "available_datasets": sum(
            item["dataset_exists"]
            for item in dataset_status.values()
        ),
        "database_file": str(db_path),
        "is_test_database": is_test_database(db_path),
        "datasets": dataset_status,
    }


# ---------------------------------------------------------
# GENERIC DATASET MANIFEST
# ---------------------------------------------------------

@app.get(
    "/datasets/{dataset_name}/manifest",
    response_model=SourceManifest,
    tags=["Reconciliation"],
)
def get_dataset_manifest(dataset_name: str) -> SourceManifest:
    """Return the source inventory manifest for a dataset."""

    connector = get_connector(dataset_name)

    try:
        return connector.get_manifest()

    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Manifest generation failed: {str(exc)}",
        )


# ---------------------------------------------------------
# GENERIC PAGINATED RECORD EXTRACTION
# ---------------------------------------------------------

@app.get(
    "/datasets/{dataset_name}/records",
    tags=["Source Data"],
)
def get_dataset_records(
    dataset_name: str,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> Dict[str, Any]:
    """Extract a paginated batch from a selected dataset."""

    connector = get_connector(dataset_name)

    try:
        records = connector.extract_records(
            limit=limit,
            offset=offset,
        )

        return {
            "dataset_name": dataset_name,
            "source_system": connector.identify_source(),
            "count": len(records),
            "limit": limit,
            "offset": offset,
            "records": records,
        }

    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Record extraction failed: {str(exc)}",
        )


# ---------------------------------------------------------
# CANONICAL VALIDATION
# ---------------------------------------------------------

@app.post(
    "/interop/v1/validate",
    response_model=ValidationReport,
    tags=["Interoperability"],
)
def validate_records(
    records: List[Dict[str, Any]],
    dataset_name: str = Query(default="canonical_hospital_directory"),
) -> ValidationReport:
    """Validate records against the selected canonical schema."""

    get_connector(dataset_name)

    validator = CanonicalValidator(
        dataset_name=dataset_name
    )

    return validator.validate_batch(records)


# ---------------------------------------------------------
# CANONICAL TRANSFORMATION
# ---------------------------------------------------------

@app.post(
    "/interop/v1/transform",
    response_model=TransformResponse,
    tags=["Interoperability"],
)
def transform_records(
    payload: TransformRequest,
    dataset_name: str = Query(default="canonical_hospital_directory"),
) -> TransformResponse:
    """Transform records using the selected dataset mapping."""

    get_connector(dataset_name)

    try:
        pipeline = TransformationPipeline(
            source_system=payload.source_system,
            dataset_name=dataset_name,
        )

        valid_objs, quarantined, audit = (
            pipeline.process_records(payload.records)
        )

        return TransformResponse(
            source_system=payload.source_system,
            dataset_name=dataset_name,
            total_input_records=len(payload.records),
            transformed_records=[
                rec.model_dump()
                for rec in valid_objs
            ],
            quarantined_records=quarantined,
            mapping_audit=audit,
        )

    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Transformation failed: {str(exc)}",
        )


# ---------------------------------------------------------
# TRANSFER REQUEST
# ---------------------------------------------------------

class TransferRunRequest(BaseModel):
    dataset_name: str
    run_id: Optional[str] = None
    batch_size: int = Field(default=1000, ge=1)
    max_records: Optional[int] = Field(default=None, ge=1)


# ---------------------------------------------------------
# GENERIC TRANSFER ORCHESTRATION
# ---------------------------------------------------------

@app.post(
    "/interop/v1/transfer",
    tags=["Transfer Orchestration"],
)
def trigger_transfer(
    payload: TransferRunRequest,
) -> Dict[str, Any]:
    """
    Execute transfer for the selected dataset.

    Source Extraction
        -> Mapping
        -> Canonical Validation
        -> Destination Persistence
        -> Reconciliation
    """

    connector = get_connector(payload.dataset_name)

    try:
        from interoperability.transfer import TransferCoordinator
        from destination.storage import SQLiteDestinationStorage

        resolved_key = _resolve_connector_key(payload.dataset_name) or payload.dataset_name
        coordinator = TransferCoordinator(
            source_connector=connector,
            destination_storage=SQLiteDestinationStorage(),
            destination_api_url=os.environ.get("DATA_PIPELINE_DESTINATION_API_URL") or None,
        )

        reconciliation = coordinator.execute_transfer(
            dataset_name=resolved_key,
            run_id=payload.run_id,
            batch_size=payload.batch_size,
            max_records=payload.max_records,
        )

        return reconciliation

    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Transfer failed: {str(exc)}",
        )


# ---------------------------------------------------------
# RUN DETAILS
# ---------------------------------------------------------

@app.get(
    "/interop/v1/runs/{run_id}",
    tags=["Transfer Orchestration"],
)
def get_run_details(run_id: str) -> Dict[str, Any]:
    """Retrieve transfer run details."""

    from destination.storage import SQLiteDestinationStorage

    storage = SQLiteDestinationStorage()
    run = storage.get_run(run_id)

    if not run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Run {run_id} not found.",
        )

    return run


# ---------------------------------------------------------
# RUN RECONCILIATION
# ---------------------------------------------------------

@app.get(
    "/interop/v1/runs/{run_id}/reconciliation",
    tags=["Reconciliation"],
)
def get_run_reconciliation(run_id: str) -> Dict[str, Any]:
    """Retrieve record-level reconciliation results."""

    from destination.storage import SQLiteDestinationStorage

    storage = SQLiteDestinationStorage()

    with storage._get_connection() as conn:
        row = conn.execute(
            """
            SELECT reconciliation_json
            FROM reconciliation_ledger
            WHERE run_id = ?
            """,
            (run_id,),
        ).fetchone()

        if not row:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Reconciliation for run {run_id} not found.",
            )

        return json.loads(row["reconciliation_json"])
