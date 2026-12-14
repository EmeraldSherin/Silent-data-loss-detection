
"""
Data_pipeline-failure/destination/api.py
Generic Destination Receiver API for Government Data Interoperability.

Receives canonical batches from multiple datasets and persists them
using the generic SQLite destination storage engine.
"""

import logging
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from destination.storage import (
    SQLiteDestinationStorage,
    get_database_path,
    is_test_database,
)

logger = logging.getLogger("destination.api")


app = FastAPI(
    title="Government Data Destination Receiver API",
    description=(
        "Dataset-independent destination endpoint receiving and "
        "persisting canonical records."
    ),
    version="2.0.0",
)

_default_storage: Optional[SQLiteDestinationStorage] = None
storage: Optional[SQLiteDestinationStorage] = None


def get_storage() -> SQLiteDestinationStorage:
    global storage, _default_storage
    # Respect explicit storage overrides injected by unit tests.
    if storage is not None and storage is not _default_storage:
        return storage

    current_db = get_database_path()
    if storage is None or getattr(storage, "db_path", None) != current_db:
        _default_storage = SQLiteDestinationStorage(db_path=current_db)
        storage = _default_storage
    return storage


@app.on_event("startup")
def log_startup_configuration():
    active_storage = get_storage()
    logger.info(
        "Destination Receiver API started with database_file=%s (is_test_db=%s)",
        active_storage.db_path,
        is_test_database(active_storage.db_path),
    )


# ---------------------------------------------------------
# REQUEST AND RESPONSE MODELS
# ---------------------------------------------------------

class ReceiveBatchRequest(BaseModel):
    """Batch request sent by the interoperability transfer coordinator."""

    run_id: str = Field(
        ...,
        description="Unique pipeline transfer run identifier",
    )

    dataset_name: str = Field(
        ...,
        description="Dataset being transferred",
    )

    source_system: str = Field(
        ...,
        description="Originating source system",
    )

    records: List[Dict[str, Any]] = Field(
        ...,
        description="Canonical records to receive",
    )


class ReceiveBatchResponse(BaseModel):
    """Response separating received and persisted records."""

    run_id: str
    dataset_name: str
    received_count: int
    persisted_count: int
    failed_count: int
    persisted_record_ids: List[str]
    failed_records: List[Dict[str, Any]]


# ---------------------------------------------------------
# HOME AND HEALTH
# ---------------------------------------------------------

@app.get("/", tags=["Destination"])
def home() -> Dict[str, Any]:

    return {
        "service": "Government Data Destination Receiver",
        "status": "ready",
        "storage_type": "SQLite Generic Destination Storage",
        "supported_datasets": [
            "canonical_hospital_directory",
            "aadhaar_enrolment",
            "aadhaar_demographic",
            "commodity_stock",
        ],
    }


@app.get("/health", tags=["Destination"])
def health() -> Dict[str, Any]:
    active_storage = get_storage()
    return {
        "status": "healthy",
        "total_generic_records": active_storage.get_total_records_count(),
        "canonical_hospital_directory_records": active_storage.get_total_records_count(
            "canonical_hospital_directory"
        ),
        "aadhaar_enrolment_records": active_storage.get_total_records_count(
            "aadhaar_enrolment"
        ),
        "aadhaar_demographic_records": active_storage.get_total_records_count(
            "aadhaar_demographic"
        ),
        "commodity_stock_records": active_storage.get_total_records_count(
            "commodity_stock"
        ),
        "database_file": str(active_storage.db_path),
        "is_test_database": is_test_database(active_storage.db_path),
    }


# ---------------------------------------------------------
# RECEIVE AND PERSIST BATCH
# ---------------------------------------------------------

@app.post(
    "/destination/v1/receive-batch",
    response_model=ReceiveBatchResponse,
    tags=["Destination Ingestion"],
)
def receive_batch(
    payload: ReceiveBatchRequest,
) -> ReceiveBatchResponse:
    """
    Receive a canonical batch, record RECEIVED events,
    persist records and return the actual persistence outcome.
    """

    if not payload.records:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="The received batch contains no records.",
        )

    active_storage = get_storage()
    records = payload.records
    received_count = len(records)

    # Check that the pipeline run exists.
    run = active_storage.get_run(payload.run_id)

    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline run '{payload.run_id}' was not found.",
        )

    # Check that the run and request refer to the same dataset.
    run_dataset = run.get("dataset_name")

    if run_dataset and run_dataset != payload.dataset_name:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                f"Dataset mismatch. Run belongs to '{run_dataset}', "
                f"but request specifies '{payload.dataset_name}'."
            ),
        )

    # Extract available identifiers without assuming integer IDs.
    record_ids = []

    for record in records:
        for field in (
            "record_id",
            "source_record_id",
            "source_row_number",
        ):
            identifier = record.get(field)

            if identifier is not None and str(identifier).strip():
                record_ids.append(str(identifier).strip())
                break

    # Record successful arrival at the destination.
    if record_ids:
        active_storage.record_stage_events(
            run_id=payload.run_id,
            record_ids=record_ids,
            stage="RECEIVED",
            status="SUCCESS",
            dataset_name=payload.dataset_name,
        )

    # Persist the batch.
    persisted_ids, failed_records = active_storage.persist_records_batch(
        run_id=payload.run_id,
        records=records,
        dataset_name=payload.dataset_name,
    )

    return ReceiveBatchResponse(
        run_id=payload.run_id,
        dataset_name=payload.dataset_name,
        received_count=received_count,
        persisted_count=len(persisted_ids),
        failed_count=len(failed_records),
        persisted_record_ids=persisted_ids,
        failed_records=failed_records,
    )


# ---------------------------------------------------------
# GENERIC RECORD INSPECTION
# ---------------------------------------------------------

@app.get(
    "/destination/v1/datasets/{dataset_name}/records/{record_identifier}",
    tags=["Destination Inspection"],
)
def get_dataset_record(
    dataset_name: str,
    record_identifier: str,
) -> Dict[str, Any]:

    active_storage = get_storage()
    record = active_storage.get_record(
        dataset_name=dataset_name,
        record_identifier=record_identifier,
    )

    if record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=(
                f"Record '{record_identifier}' was not found "
                f"in dataset '{dataset_name}'."
            ),
        )

    return record


# ---------------------------------------------------------
# LEGACY HOSPITAL INSPECTION
# ---------------------------------------------------------

@app.get(
    "/destination/v1/records/{record_id}",
    tags=["Destination Inspection"],
)
def get_persisted_hospital(
    record_id: int,
) -> Dict[str, Any]:

    active_storage = get_storage()
    record = active_storage.get_persisted_hospital(record_id=record_id)

    if record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Hospital record {record_id} was not found.",
        )

    return record


# ---------------------------------------------------------
# DATASET-SPECIFIC RECONCILIATION LOOKUP
# ---------------------------------------------------------

@app.get(
    "/destination/v1/runs/{run_id}/persisted-ids",
    tags=["Reconciliation"],
)
def get_persisted_ids_for_run(
    run_id: str,
    dataset_name: str,
) -> Dict[str, Any]:

    active_storage = get_storage()
    run = active_storage.get_run(run_id)

    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline run '{run_id}' was not found.",
        )

    ids = active_storage.get_persisted_record_ids_for_run(
        run_id=run_id,
        dataset_name=dataset_name,
    )

    return {
        "run_id": run_id,
        "dataset_name": dataset_name,
        "count": len(ids),
        "persisted_record_ids": sorted(ids),
    }
