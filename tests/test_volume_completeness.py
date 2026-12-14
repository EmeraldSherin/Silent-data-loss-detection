"""
tests/test_volume_completeness.py

Acceptance tests verifying Volume Completeness expected-record denominator
handling for partial vs full transfers across:
- DataQualityProfiler.profile_records()
- DataQualityProfiler.profile_batches()
- TransferCoordinator.execute_transfer()
"""

from __future__ import annotations

import csv
from unittest.mock import patch

import pytest

from failure_detector.quality_checks import DataQualityProfiler
from interoperability.connectors import CSVSourceConnector
from interoperability.schemas import SourceManifest
from interoperability.transfer import TransferCoordinator


def _make_hospital_records(count: int):
    return [
        {
            "record_id": 1000 + i,
            "source_system": "HOSPITAL_DIRECTORY",
            "entity_type": "HOSPITAL",
            "entity_name": f"General Hospital {i}",
            "state": "Karnataka",
            "district": "Bengaluru Urban",
            "pincode": "560001",
            "coordinates": "12.9716, 77.5946",
            "beds": 100.0,
            "doctors": 10.0,
            "emergency_service": "Yes",
            "schema_version": "1.0.0",
        }
        for i in range(count)
    ]


class TestVolumeCompletenessAcceptance:
    """Acceptance tests A-D for Volume Completeness expected-record denominator."""

    def test_a_explicit_partial_transfer_full_selected_persisted(self):
        """
        Acceptance Test A:
        - Manifest count: 30,273
        - Selected expected count: 25
        - Persisted count: 25
        - Expected volume completeness: 100%
        - Missing selected records: 0
        - Full manifest count remains recorded as 30,273
        """
        profiler = DataQualityProfiler()
        records = _make_hospital_records(25)

        for mode, profile in [
            (
                "records",
                profiler.profile_records(
                    run_id="RUN_PARTIAL_OK_REC",
                    records=records,
                    expected_records_count=25,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                    is_partial_transfer=True,
                ),
            ),
            (
                "batches",
                profiler.profile_batches(
                    run_id="RUN_PARTIAL_OK_BATCH",
                    batches=[records[:10], records[10:]],
                    expected_records_count=25,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                    is_partial_transfer=True,
                ),
            ),
        ]:
            comp = profile.dimension_scores["Completeness"]
            assert comp.metrics["expected_records_count"] == 25, mode
            assert comp.metrics["actual_records_count"] == 25, mode
            assert comp.metrics["volume_completeness_pct"] == 100.0, mode
            assert comp.metrics["missing_records_count"] == 0, mode
            assert comp.metrics["manifest_expected_records"] == 30273, mode
            assert comp.metrics["is_partial_transfer"] is True, mode

            assert profile.summary["expected_records_count"] == 25, mode
            assert profile.summary["volume_completeness_pct"] == 100.0, mode
            assert profile.summary["missing_records_count"] == 0, mode
            assert profile.summary["manifest_expected_records"] == 30273, mode
            assert profile.summary["is_partial_transfer"] is True, mode

    def test_b_partial_transfer_with_missing_records(self):
        """
        Acceptance Test B:
        - Manifest count: 30,273
        - Selected expected count: 25
        - Persisted count: 20
        - Expected volume completeness: 80%
        - Missing selected records: 5
        """
        profiler = DataQualityProfiler()
        records = _make_hospital_records(20)

        for mode, profile in [
            (
                "records",
                profiler.profile_records(
                    run_id="RUN_PARTIAL_LOSS_REC",
                    records=records,
                    expected_records_count=25,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                    is_partial_transfer=True,
                ),
            ),
            (
                "batches",
                profiler.profile_batches(
                    run_id="RUN_PARTIAL_LOSS_BATCH",
                    batches=[records[:12], records[12:]],
                    expected_records_count=25,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                    is_partial_transfer=True,
                ),
            ),
        ]:
            comp = profile.dimension_scores["Completeness"]
            assert comp.metrics["expected_records_count"] == 25, mode
            assert comp.metrics["actual_records_count"] == 20, mode
            assert comp.metrics["volume_completeness_pct"] == 80.0, mode
            assert comp.metrics["missing_records_count"] == 5, mode
            assert comp.metrics["manifest_expected_records"] == 30273, mode
            assert comp.metrics["is_partial_transfer"] is True, mode
            assert profile.summary["volume_completeness_pct"] == 80.0, mode
            assert profile.summary["missing_records_count"] == 5, mode
            assert profile.summary["manifest_expected_records"] == 30273, mode

    def test_c_full_transfer_with_silent_loss_not_treated_as_partial(self):
        """
        Acceptance Test C:
        - Manifest count: 30,273
        - Full transfer selected expected count: 30,273
        - Persisted count: 25
        - Expected volume completeness: ~0.08%
        - Run must NOT be treated as partial automatically (even if expected_records_count is omitted)
        """
        profiler = DataQualityProfiler()
        records = _make_hospital_records(25)

        cases = [
            (
                "records_explicit_full",
                profiler.profile_records(
                    run_id="RUN_FULL_LOSS_REC",
                    records=records,
                    expected_records_count=30273,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                    is_partial_transfer=False,
                ),
            ),
            (
                "batches_explicit_full",
                profiler.profile_batches(
                    run_id="RUN_FULL_LOSS_BATCH",
                    batches=[records],
                    expected_records_count=30273,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                    is_partial_transfer=False,
                ),
            ),
            (
                "records_implicit_never_inferred_partial",
                profiler.profile_records(
                    run_id="RUN_FULL_LOSS_REC_IMP",
                    records=records,
                    expected_records_count=None,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                ),
            ),
            (
                "batches_implicit_never_inferred_partial",
                profiler.profile_batches(
                    run_id="RUN_FULL_LOSS_BATCH_IMP",
                    batches=[records],
                    expected_records_count=None,
                    dataset_name="canonical_hospital_directory",
                    manifest_expected_records=30273,
                ),
            ),
        ]

        for label, profile in cases:
            comp = profile.dimension_scores["Completeness"]
            assert comp.metrics["expected_records_count"] == 30273, label
            assert comp.metrics["actual_records_count"] == 25, label
            assert comp.metrics["volume_completeness_pct"] == pytest.approx(0.08, abs=0.01), label
            assert comp.metrics["missing_records_count"] == 30248, label
            assert comp.metrics["is_partial_transfer"] is False, label
            assert comp.metrics["manifest_expected_records"] == 30273, label
            assert profile.summary["is_partial_transfer"] is False, label
            assert profile.summary["manifest_expected_records"] == 30273, label

    def test_d_dqi_weights_unchanged(self):
        """
        Acceptance Test D:
        Verify that the DQI weights remain exactly:
        - Completeness: 0.35
        - Validity: 0.25
        - Uniqueness: 0.20
        - Distribution: 0.20
        """
        assert DataQualityProfiler.DIMENSION_WEIGHTS == {
            "Completeness": 0.35,
            "Validity": 0.25,
            "Uniqueness": 0.20,
            "Distribution": 0.20,
        }

    def test_transfer_coordinator_passes_selected_expected_count_for_partial_transfer(
        self,
        temp_db,
        tmp_path,
    ):
        """
        Verify end-to-end TransferCoordinator passes selected expected count (25)
        for max_records=25 while preserving manifest_expected_records=30273,
        and uses full manifest count when max_records=None.
        """
        records = _make_hospital_records(30)
        csv_file = tmp_path / "hospital_sample.csv"
        fieldnames = list(records[0].keys())
        with csv_file.open("w", newline="", encoding="utf-8") as fp:
            writer = csv.DictWriter(fp, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(records)

        connector = CSVSourceConnector(
            file_path=csv_file,
            dataset_name="canonical_hospital_directory",
            source_system="HOSPITAL_DIRECTORY",
            record_id_column="record_id",
            chunk_size=25,
        )

        # Pretend the full source manifest has 30,273 records (like production)
        full_manifest = SourceManifest(
            source_system="HOSPITAL_DIRECTORY",
            dataset_name="canonical_hospital_directory",
            schema_version="1.0.0",
            expected_records=30273,
            unique_record_ids=30273,
            columns=fieldnames,
            sha256_checksum="test_checksum",
        )

        coordinator = TransferCoordinator(
            source_connector=connector,
            destination_storage=temp_db,
        )

        def mock_send(run_id, dataset_name, source_system, records):
            ids = [str(r["record_id"]) for r in records]
            temp_db.record_stage_events(run_id, ids, "RECEIVED", "SUCCESS", dataset_name)
            persisted_ids, failed = temp_db.persist_records_batch(run_id, records, dataset_name)
            return {
                "run_id": run_id,
                "dataset_name": dataset_name,
                "received_count": len(records),
                "persisted_count": len(persisted_ids),
                "failed_count": len(failed),
                "persisted_record_ids": persisted_ids,
                "failed_records": failed,
            }

        with (
            patch.object(connector, "get_manifest", return_value=full_manifest),
            patch.object(coordinator, "_send_to_destination", side_effect=mock_send),
        ):
            # 1. Partial transfer (max_records=25)
            partial_recon = coordinator.execute_transfer(
                dataset_name="canonical_hospital_directory",
                run_id="RUN_PARTIAL_COORD",
                batch_size=25,
                max_records=25,
            )

            assert partial_recon["selected_expected_records"] == 25
            assert partial_recon["manifest_expected_records"] == 30273
            assert partial_recon["is_partial_transfer"] is True
            assert partial_recon["quality_profile"]["volume_completeness_pct"] == 100.0

            saved_partial = temp_db.get_quality_profile("RUN_PARTIAL_COORD", "canonical_hospital_directory")
            assert saved_partial["summary"]["expected_records_count"] == 25
            assert saved_partial["summary"]["manifest_expected_records"] == 30273
            assert saved_partial["summary"]["volume_completeness_pct"] == 100.0
            assert saved_partial["summary"]["missing_records_count"] == 0
            assert saved_partial["summary"]["is_partial_transfer"] is True

            # 2. Full transfer (max_records=None, only 30 extracted from CSV vs 30,273 manifest)
            full_recon = coordinator.execute_transfer(
                dataset_name="canonical_hospital_directory",
                run_id="RUN_FULL_COORD",
                batch_size=25,
                max_records=None,
            )

            assert full_recon["selected_expected_records"] == 30273
            assert full_recon["manifest_expected_records"] == 30273
            assert full_recon["is_partial_transfer"] is False

            saved_full = temp_db.get_quality_profile("RUN_FULL_COORD", "canonical_hospital_directory")
            assert saved_full["summary"]["expected_records_count"] == 30273
            assert saved_full["summary"]["manifest_expected_records"] == 30273
            assert saved_full["summary"]["volume_completeness_pct"] == pytest.approx(0.10, abs=0.01)
            assert saved_full["summary"]["missing_records_count"] == 30273 - 30
            assert saved_full["summary"]["is_partial_transfer"] is False
