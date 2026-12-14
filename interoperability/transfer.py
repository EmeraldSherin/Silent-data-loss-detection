
"""
Data_pipeline-failure/interoperability/transfer.py
Dataset-Aware Transfer Coordinator.

Coordinates:
1. Source manifest and independent inventory scan.
2. Extraction.
3. Canonical schema mapping.
4. Validation and quarantine.
5. Sending to destination API.
6. Destination receipt and persistence confirmation.
7. Record-level reconciliation.
8. Pipeline run audit.
"""

from collections import Counter
from datetime import datetime, timezone
import json
import logging
import os
import uuid
from typing import Any, Dict, List, Optional, Set
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from interoperability.connectors import BaseSourceConnector
from interoperability.mapping import SchemaMapper, normalize_dataset_name
from interoperability.validation import CanonicalValidator
from destination.storage import (
    BaseDestinationStorage,
    SQLiteDestinationStorage,
)
from failure_detector.quality_checks import DataQualityProfiler

logger = logging.getLogger("interoperability.transfer")


def _record_to_dict(record: Any) -> Dict[str, Any]:
    """Convert Pydantic models or dictionaries to ordinary dictionaries."""

    if hasattr(record, "model_dump"):
        return record.model_dump(mode="json")

    if isinstance(record, dict):
        return record

    raise TypeError(
        f"Unsupported record type: {type(record).__name__}"
    )


def _get_identifier(record: Dict[str, Any]) -> Optional[str]:
    """Extract identifiers without assuming they are integers."""

    for field in (
        "record_id",
        "source_record_id",
        "source_row_number",
    ):
        value = record.get(field)

        if value is not None and str(value).strip():
            return str(value).strip()

    return None


class TransferCoordinator:
    """
    Dataset-independent transfer coordinator.

    A source connector is supplied for the selected dataset.
    Destination batches are delivered through the receiver API.
    """

    def __init__(
        self,
        source_connector: BaseSourceConnector,
        destination_storage: Optional[BaseDestinationStorage] = None,
        destination_api_url: Optional[str] = None,
        request_timeout: int = 120,
    ):

        if source_connector is None:
            raise ValueError(
                "A source connector must be supplied for the selected dataset."
            )

        self.source_connector = source_connector

        self.destination_storage = (
            destination_storage or SQLiteDestinationStorage()
        )

        env_dest_url = os.environ.get(
            "DATA_PIPELINE_DESTINATION_API_URL",
            "http://127.0.0.1:8001/destination/v1/receive-batch",
        )
        self.destination_api_url = destination_api_url or env_dest_url
        self.request_timeout = request_timeout

    # -----------------------------------------------------
    # RUN IDENTIFIER
    # -----------------------------------------------------

    def generate_run_id(self) -> str:

        now_str = datetime.now(timezone.utc).strftime(
            "%Y%m%d_%H%M%S"
        )

        suffix = uuid.uuid4().hex[:6].upper()

        return f"RUN_{now_str}_{suffix}"

    # -----------------------------------------------------
    # INDEPENDENT SOURCE INVENTORY
    # -----------------------------------------------------

    def _scan_source_inventory(
        self,
        batch_size: int,
        max_records: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Scan the source independently before the transfer pass.

        Produces the expected identifier set used for reconciliation.
        """

        expected_ids: Set[str] = set()
        identifier_counts = Counter()

        total_rows = 0
        rows_without_identifier = 0
        offset = 0

        while True:

            current_limit = batch_size

            if max_records is not None:
                remaining = max_records - total_rows

                if remaining <= 0:
                    break

                current_limit = min(batch_size, remaining)

            batch = self.source_connector.extract_records(
                limit=current_limit,
                offset=offset,
            )

            if not batch:
                break

            for record in batch:

                total_rows += 1

                identifier = _get_identifier(record)

                if identifier is None:
                    rows_without_identifier += 1
                    continue

                expected_ids.add(identifier)
                identifier_counts[identifier] += 1

            offset += len(batch)

            if len(batch) < current_limit:
                break

        duplicate_count = sum(
            count - 1
            for count in identifier_counts.values()
            if count > 1
        )

        return {
            "expected_ids": expected_ids,
            "inventory_row_count": total_rows,
            "unique_identifier_count": len(expected_ids),
            "duplicate_count": duplicate_count,
            "rows_without_identifier": rows_without_identifier,
        }

    # -----------------------------------------------------
    # DESTINATION API COMMUNICATION
    # -----------------------------------------------------

    def _send_to_destination(
        self,
        run_id: str,
        dataset_name: str,
        source_system: str,
        records: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Send one canonical batch to the destination receiver API."""

        payload = {
            "run_id": run_id,
            "dataset_name": dataset_name,
            "source_system": source_system,
            "records": records,
        }

        request_body = json.dumps(
            payload,
            allow_nan=False,
            default=str,
        ).encode("utf-8")

        request = Request(
            self.destination_api_url,
            data=request_body,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="POST",
        )

        try:
            with urlopen(
                request,
                timeout=self.request_timeout,
            ) as response:

                response_body = response.read().decode("utf-8")
                result = json.loads(response_body)

                if not isinstance(result, dict):
                    raise ValueError(
                        "Destination API returned an invalid response format."
                    )

                return result

        except HTTPError as exc:

            error_body = exc.read().decode(
                "utf-8",
                errors="replace",
            )

            raise RuntimeError(
                f"Destination API returned HTTP {exc.code}: "
                f"{error_body}"
            ) from exc

        except URLError as exc:

            raise RuntimeError(
                f"Could not connect to destination API: {exc.reason}"
            ) from exc

    # -----------------------------------------------------
    # DESTINATION RESPONSE VALIDATION
    # -----------------------------------------------------

    def _validate_destination_response(
        self,
        response: Dict[str, Any],
        run_id: str,
        dataset_name: str,
        valid_records: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """
        Verify the destination response before accepting its counts.

        Checks:
        - Dataset and run identity.
        - Received record count.
        - Persisted identifier list.
        - Failed record count and identifiers.
        - No unexpected or duplicate identifiers.
        - Every submitted record is accounted for.
        """

        if not isinstance(response, dict):
            raise ValueError(
                "Destination response must be a dictionary."
            )

        if response.get("dataset_name") != dataset_name:
            raise ValueError(
                "Destination response dataset mismatch."
            )

        if response.get("run_id") != run_id:
            raise ValueError(
                "Destination response run ID mismatch."
            )

        try:
            received_count = int(response["received_count"])
            persisted_count = int(response["persisted_count"])
            failed_count = int(response["failed_count"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(
                "Destination response contains missing or invalid counts."
            ) from exc

        persisted_ids_raw = response.get("persisted_record_ids")
        failed_records = response.get("failed_records")

        if not isinstance(persisted_ids_raw, list):
            raise ValueError(
                "Destination response is missing persisted_record_ids."
            )

        if not isinstance(failed_records, list):
            raise ValueError(
                "Destination response contains invalid failed_records."
            )

        if any(
            count < 0
            for count in (
                received_count,
                persisted_count,
                failed_count,
            )
        ):
            raise ValueError(
                "Destination response contains negative counts."
            )

        if received_count != len(valid_records):
            raise ValueError(
                "Destination received count mismatch: "
                f"expected {len(valid_records)}, "
                f"received {received_count}."
            )

        expected_batch_ids = [
            _get_identifier(record)
            for record in valid_records
        ]

        if any(identifier is None for identifier in expected_batch_ids):
            raise ValueError(
                "A submitted record does not contain a valid identifier."
            )

        expected_batch_id_set = set(expected_batch_ids)

        if len(expected_batch_id_set) != len(valid_records):
            raise ValueError(
                "Submitted batch contains duplicate record identifiers."
            )

        persisted_ids = [
            str(identifier).strip()
            for identifier in persisted_ids_raw
        ]

        if any(not identifier for identifier in persisted_ids):
            raise ValueError(
                "Destination returned an empty persisted record identifier."
            )

        persisted_id_set = set(persisted_ids)

        if len(persisted_id_set) != len(persisted_ids):
            raise ValueError(
                "Destination returned duplicate persisted record identifiers."
            )

        if persisted_count != len(persisted_ids):
            raise ValueError(
                "Destination persisted count does not match "
                "the returned persisted identifiers."
            )

        if len(failed_records) != failed_count:
            raise ValueError(
                "Destination failed count does not match failed_records."
            )

        failed_ids = []

        for failed_item in failed_records:

            if not isinstance(failed_item, dict):
                raise ValueError(
                    "Destination returned an invalid failed record entry."
                )

            failed_record = failed_item.get("record", {})

            if not isinstance(failed_record, dict):
                raise ValueError(
                    "Destination failed record has an invalid record payload."
                )

            identifier = _get_identifier(failed_record)

            if identifier is None:
                raise ValueError(
                    "Destination failed record is missing its identifier."
                )

            failed_ids.append(identifier)

        failed_id_set = set(failed_ids)

        if len(failed_id_set) != len(failed_ids):
            raise ValueError(
                "Destination returned duplicate failed record identifiers."
            )

        if persisted_id_set - expected_batch_id_set:
            raise ValueError(
                "Destination returned unexpected persisted record IDs."
            )

        if failed_id_set - expected_batch_id_set:
            raise ValueError(
                "Destination returned unexpected failed record IDs."
            )

        if persisted_id_set & failed_id_set:
            raise ValueError(
                "A record is reported as both persisted and failed."
            )

        accounted_ids = persisted_id_set | failed_id_set

        if accounted_ids != expected_batch_id_set:
            raise ValueError(
                "Destination response does not account for every submitted record."
            )

        if persisted_count + failed_count != received_count:
            raise ValueError(
                "Destination persistence counts do not reconcile."
            )

        return {
            "received_count": received_count,
            "persisted_count": persisted_count,
            "failed_count": failed_count,
            "persisted_record_ids": persisted_ids,
            "failed_records": failed_records,
        }

    # -----------------------------------------------------
    # MAIN TRANSFER
    # -----------------------------------------------------

    def execute_transfer(
        self,
        dataset_name: str,
        run_id: Optional[str] = None,
        batch_size: int = 1000,
        max_records: Optional[int] = None,
        custom_mapping: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:

        if not dataset_name or not dataset_name.strip():
            raise ValueError("dataset_name is required.")

        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero.")

        if max_records is not None and max_records <= 0:
            raise ValueError("max_records must be greater than zero.")

        dataset_name = dataset_name.strip()

        if run_id is None:
            run_id = self.generate_run_id()

        source_system = self.source_connector.identify_source()

        mapper = SchemaMapper(
            source_system=source_system,
            custom_mapping=custom_mapping,
            dataset_name=dataset_name,
        )

        validator = CanonicalValidator(
            dataset_name=dataset_name
        )

        # -------------------------------------------------
        # 1. FETCH SOURCE MANIFEST
        # -------------------------------------------------

        manifest = self.source_connector.get_manifest()

        if manifest.dataset_name != dataset_name:
            raise ValueError(
                f"Dataset mismatch: requested '{dataset_name}', "
                f"but source manifest identifies '{manifest.dataset_name}'."
            )

        # -------------------------------------------------
        # 2. INDEPENDENT INVENTORY SCAN
        # -------------------------------------------------

        inventory = self._scan_source_inventory(
            batch_size=batch_size,
            max_records=max_records,
        )

        expected_record_ids: Set[str] = inventory["expected_ids"]

        expected_count = len(expected_record_ids)

        inventory_row_count = inventory["inventory_row_count"]

        # Determine authoritative selected expected-record count.
        # Full transfers use the full source manifest count.
        # Explicitly limited transfers (max_records supplied) use the
        # selected limit bounded by the manifest count.
        # Resolve the full source manifest count first.
        manifest_expected = max(0, int(manifest.expected_records))

        # Determine whether this is an explicitly limited transfer.
        is_partial_transfer = (
            max_records is not None
            and manifest_expected > 0
            and int(max_records) < manifest_expected
        )

        # Determine the selected expected-record count.
        if is_partial_transfer:
            selected_expected_records = (
                min(int(max_records), manifest_expected)
            )
        else:
            selected_expected_records = manifest_expected

        # Compare with the full manifest only for full transfers.
        manifest_unique_id_mismatch = (
            max_records is None
            and expected_count != manifest.unique_record_ids
        )

        # -------------------------------------------------
        # 3. REGISTER PIPELINE RUN
        # -------------------------------------------------

        self.destination_storage.create_run(
            run_id=run_id,
            source_system=source_system,
            expected_records_count=inventory_row_count,
            dataset_name=dataset_name,
            metadata={
                "dataset_name": dataset_name,
                "batch_size": batch_size,
                "max_records": max_records,
                "source_checksum": manifest.sha256_checksum,
                "destination_api_url": self.destination_api_url,
                "inventory_row_count": inventory_row_count,
                "inventory_unique_ids": expected_count,
            },
        )

        self.destination_storage.save_manifest(
            run_id=run_id,
            manifest=manifest,
        )

        # -------------------------------------------------
        # STAGE COUNTERS
        # -------------------------------------------------

        total_extracted = 0
        total_transformed = 0
        total_validated = 0
        total_rejected = 0
        total_sent = 0
        total_received = 0
        total_persisted = 0
        total_failed = 0

        all_quarantined = []

        offset = 0

        try:

            # =============================================
            # 4. EXTRACTION / TRANSFORMATION / VALIDATION
            # =============================================

            while True:

                current_limit = batch_size

                if max_records is not None:

                    remaining = max_records - total_extracted

                    if remaining <= 0:
                        break

                    current_limit = min(batch_size, remaining)

                # -----------------------------------------
                # EXTRACT
                # -----------------------------------------

                raw_batch = self.source_connector.extract_records(
                    limit=current_limit,
                    offset=offset,
                )

                if not raw_batch:
                    break

                total_extracted += len(raw_batch)
                offset += len(raw_batch)

                raw_ids = [
                    identifier
                    for record in raw_batch
                    if (
                        identifier := _get_identifier(record)
                    ) is not None
                ]

                if raw_ids:
                    self.destination_storage.record_stage_events(
                        run_id=run_id,
                        record_ids=raw_ids,
                        stage="EXTRACTED",
                        status="SUCCESS",
                        dataset_name=dataset_name,
                    )

                # -----------------------------------------
                # TRANSFORM
                # -----------------------------------------

                mapped_batch, mapping_audit = mapper.map_batch(
                    raw_batch
                )

                total_transformed += len(mapped_batch)

                mapped_ids = [
                    identifier
                    for record in mapped_batch
                    if (
                        identifier := _get_identifier(record)
                    ) is not None
                ]

                if mapped_ids:
                    self.destination_storage.record_stage_events(
                        run_id=run_id,
                        record_ids=mapped_ids,
                        stage="TRANSFORMED",
                        status="SUCCESS",
                        dataset_name=dataset_name,
                    )

                # -----------------------------------------
                # VALIDATE
                # -----------------------------------------

                validation_report = validator.validate_batch(
                    mapped_batch
                )

                valid_records = [
                    _record_to_dict(record)
                    for record in validation_report.valid_records
                ]

                quarantined = validation_report.quarantined_records

                total_validated += validation_report.valid_count
                total_rejected += validation_report.quarantined_count

                all_quarantined.extend(quarantined)

                valid_ids = [
                    identifier
                    for record in valid_records
                    if (
                        identifier := _get_identifier(record)
                    ) is not None
                ]

                if valid_ids:
                    self.destination_storage.record_stage_events(
                        run_id=run_id,
                        record_ids=valid_ids,
                        stage="VALIDATED",
                        status="SUCCESS",
                        dataset_name=dataset_name,
                    )

                rejected_ids = [
                    str(item.record_identifier)
                    for item in quarantined
                    if item.record_identifier is not None
                ]

                if rejected_ids:
                    self.destination_storage.record_stage_events(
                        run_id=run_id,
                        record_ids=rejected_ids,
                        stage="REJECTED",
                        status="SUCCESS",
                        dataset_name=dataset_name,
                    )

                # =========================================
                # 5. SEND VALIDATED BATCH TO DESTINATION API
                # =========================================

                if valid_records:

                    try:

                        response = self._send_to_destination(
                            run_id=run_id,
                            dataset_name=dataset_name,
                            source_system=source_system,
                            records=valid_records,
                        )

                        # Validate the complete response before
                        # accepting its counts.
                        verified_response = (
                            self._validate_destination_response(
                                response=response,
                                run_id=run_id,
                                dataset_name=dataset_name,
                                valid_records=valid_records,
                            )
                        )

                        received_count = verified_response[
                            "received_count"
                        ]

                        persisted_count = verified_response[
                            "persisted_count"
                        ]

                        failed_count = verified_response[
                            "failed_count"
                        ]

                        failed_records = verified_response[
                            "failed_records"
                        ]

                        # Update counters only after response validation.
                        total_sent += len(valid_records)
                        total_received += received_count
                        total_persisted += persisted_count
                        total_failed += failed_count

                        if valid_ids:
                            self.destination_storage.record_stage_events(
                                run_id=run_id,
                                record_ids=valid_ids,
                                stage="SENT",
                                status="SUCCESS",
                                dataset_name=dataset_name,
                            )

                        # Record destination persistence failures.
                        for failed_item in failed_records:

                            failed_record = failed_item.get(
                                "record", {}
                            )

                            identifier = _get_identifier(
                                failed_record
                            )

                            if identifier is not None:
                                self.destination_storage.record_stage_failure(
                                    run_id=run_id,
                                    dataset_name=dataset_name,
                                    record_identifier=identifier,
                                    stage="DESTINATION_PERSISTENCE",
                                    error_message=str(
                                        failed_item.get(
                                            "error",
                                            "Unknown error",
                                        )
                                    ),
                                )

                    except Exception as exc:

                        logger.exception(
                            "Destination transfer failed for run %s",
                            run_id,
                        )

                        total_failed += len(valid_records)

                        for record in valid_records:

                            identifier = _get_identifier(record)

                            if identifier is not None:
                                self.destination_storage.record_stage_failure(
                                    run_id=run_id,
                                    dataset_name=dataset_name,
                                    record_identifier=identifier,
                                    stage="DESTINATION_TRANSFER",
                                    error_message=str(exc),
                                )

                if len(raw_batch) < current_limit:
                    break

            # =============================================
            # 6. SAVE QUARANTINE
            # =============================================

            if all_quarantined:
                self.destination_storage.save_quarantined_records(
                    run_id=run_id,
                    quarantined=all_quarantined,
                )

            # =============================================
            # 7. RECONCILIATION
            # =============================================

            persisted_record_ids = (
                self.destination_storage.get_persisted_record_ids_for_run(
                    run_id=run_id,
                    dataset_name=dataset_name,
                )
            )

            missing_ids = (
                expected_record_ids - persisted_record_ids
            )

            unexpected_ids = (
                persisted_record_ids - expected_record_ids
            )

            ledger_persisted_count = len(persisted_record_ids)

            api_ledger_persisted_mismatch = (
                total_persisted != ledger_persisted_count
            )

            manifest_count_mismatch = (
                max_records is None
                and inventory_row_count != manifest.expected_records
            )

            extraction_count_mismatch = (
                total_extracted != inventory_row_count
            )

            duplicate_count = inventory["duplicate_count"]

            discrepancy_detected = any([
                len(missing_ids) > 0,
                len(unexpected_ids) > 0,
                duplicate_count > 0,
                total_rejected > 0,
                total_failed > 0,
                manifest_count_mismatch,
                manifest_unique_id_mismatch,
                extraction_count_mismatch,
                api_ledger_persisted_mismatch,
                inventory["rows_without_identifier"] > 0,
            ])

            reconciliation = {
                "run_id": run_id,
                "dataset_name": dataset_name,
                "source_system": source_system,

                "manifest_expected_records": manifest.expected_records,
                "manifest_unique_record_ids": manifest.unique_record_ids,
                "selected_expected_records": selected_expected_records,
                "is_partial_transfer": is_partial_transfer,

                "inventory_row_count": inventory_row_count,
                "expected_count": expected_count,
                "inventory_unique_record_ids": expected_count,

                "extracted_count": total_extracted,
                "transformed_count": total_transformed,
                "validated_count": total_validated,
                "rejected_count": total_rejected,

                "sent_count": total_sent,
                "received_count": total_received,
                "persisted_count": total_persisted,
                "ledger_persisted_count": ledger_persisted_count,
                "failed_count": total_failed,

                "missing_count": len(missing_ids),
                "unexpected_count": len(unexpected_ids),
                "duplicate_count": duplicate_count,

                "rows_without_identifier": inventory[
                    "rows_without_identifier"
                ],

                "manifest_count_mismatch": manifest_count_mismatch,
                "manifest_unique_id_mismatch": manifest_unique_id_mismatch,
                "extraction_count_mismatch": extraction_count_mismatch,
                "api_ledger_persisted_mismatch": (
                    api_ledger_persisted_mismatch
                ),

                "missing_ids_sample": sorted(missing_ids)[:50],
                "unexpected_ids_sample": sorted(unexpected_ids)[:50],

                "discrepancy_detected": discrepancy_detected,
            }

            self.destination_storage.save_reconciliation(
                run_id=run_id,
                reconciliation_data=reconciliation,
            )

            # =============================================
            # 8. POST-TRANSFER QUALITY PROFILE
            # =============================================

            # The iterator is run-scoped and batch-based. It does not
            # profile historical destination rows or load the complete
            # dataset into one in-memory DataFrame.
            try:
                record_batch_iterator = (
                    self.destination_storage.iter_records_for_run(
                        run_id=run_id,
                        dataset_name=dataset_name,
                        batch_size=max(batch_size, 1000),
                    )
                )

                profiler = DataQualityProfiler()
                quality_profile = profiler.profile_batches(
                    run_id=run_id,
                    batches=record_batch_iterator,
                    expected_records_count=selected_expected_records,
                    dataset_name=dataset_name,
                    manifest_expected_records=manifest.expected_records,
                    is_partial_transfer=is_partial_transfer,
                    baseline_dataset_name=normalize_dataset_name(dataset_name),
                )

                self.destination_storage.save_quality_profile(
                    quality_profile,
                    dataset_name=dataset_name,
                )

                reconciliation["quality_profile"] = {
                    "status": "SAVED",
                    "evaluated_records_count": (
                        quality_profile.evaluated_records_count
                    ),
                    "selected_expected_records": selected_expected_records,
                    "manifest_expected_records": manifest.expected_records,
                    "is_partial_transfer": is_partial_transfer,
                    "volume_completeness_pct": (
                        quality_profile.summary.get("volume_completeness_pct")
                    ),
                    "data_quality_index": (
                        quality_profile.data_quality_index
                    ),
                    "overall_status": (
                        quality_profile.summary.get("overall_status")
                    ),
                }

            except Exception as profile_exc:
                # A profiling failure is recorded separately; it must
                # not erase a successful transfer/reconciliation result.
                logger.exception(
                    "Quality profiling failed for run %s dataset %s",
                    run_id,
                    dataset_name,
                )
                reconciliation["quality_profile"] = {
                    "status": "FAILED",
                    "error": str(profile_exc),
                    "evaluated_records_count": 0,
                }

            # Persist the reconciliation again so the profile outcome
            # is included in its JSON audit payload.
            self.destination_storage.save_reconciliation(
                run_id=run_id,
                reconciliation_data=reconciliation,
            )

            # =============================================
            # 9. FINAL RUN STATUS
            # =============================================

            now = datetime.now(timezone.utc).isoformat()

            final_status = (
                "COMPLETED"
                if not discrepancy_detected
                else "COMPLETED_WITH_DISCREPANCIES"
            )

            self.destination_storage.update_run(
                run_id=run_id,
                status=final_status,
                end_time=now,
                extracted_count=total_extracted,
                transformed_count=total_transformed,
                validated_count=total_validated,
                rejected_count=total_rejected,
                sent_count=total_sent,
                received_count=total_received,
                persisted_count=total_persisted,
                failed_count=total_failed,
            )

            return reconciliation

        except Exception as exc:

            logger.exception(
                "Transfer run %s failed",
                run_id,
            )

            self.destination_storage.update_run(
                run_id=run_id,
                status="FAILED",
                end_time=datetime.now(timezone.utc).isoformat(),
                failed_count=total_failed + 1,
            )

            raise RuntimeError(
                f"Transfer run {run_id} failed: {exc}"
            ) from exc
