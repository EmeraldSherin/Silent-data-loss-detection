"""
Unit and Integration Tests for Phase 8: Streamlit Dashboard Adapter & Data Loader.

Tests:
1. DashboardDataLoader initialization and SQLite connection.
2. Runs dataframe extraction and metric enrichment (loss_rate_pct, dqi_approx).
3. Stage lifecycle event breakdown extraction.
4. Benchmark CSV parsing and verification of 100% F1 scores.
5. Run diagnosis integration through DashboardDataLoader.
6. Multi-run severity and progression evaluation.
7. Time-to-threshold forecasting integration through data loader.
8. Downstream lineage impact evaluation for specific historical runs.
9. Interactive attribute tracing for canonical fields.
"""

import pytest
import pandas as pd

from backend.data_loader import DashboardDataLoader
from failure_detector.severity import SeverityLevel, ProgressionPattern
from failure_detector.forecasting import ForecastStatus
from failure_detector.lineage import ImpactLevel, ConsumerCriticality


@pytest.fixture
def loader(tmp_path):
    from destination.storage import SQLiteDestinationStorage

    db_path = tmp_path / "dashboard_test.db"
    storage = SQLiteDestinationStorage(db_path=db_path)

    # Seed clean and degraded canonical hospital runs with full ledger & history.
    runs = [
        ("FCAST_DASH_01", 100, 100, 100, 100, 0, 100, 100, 100, "COMPLETED", "2026-10-20T01:00:00+00:00"),
        ("FCAST_DASH_02", 100, 100, 100, 100, 0, 100, 100, 100, "COMPLETED", "2026-10-20T02:00:00+00:00"),
        ("FCAST_DASH_03", 500, 495, 495, 495, 0, 495, 495, 495, "COMPLETED_WITH_DISCREPANCIES", "2026-10-20T03:00:00+00:00"),
        ("FCAST_DASH_04", 500, 492, 492, 492, 0, 492, 492, 492, "COMPLETED_WITH_DISCREPANCIES", "2026-10-20T04:00:00+00:00"),
        ("FCAST_DASH_05", 500, 490, 490, 490, 0, 490, 490, 490, "COMPLETED_WITH_DISCREPANCIES", "2026-10-20T05:00:00+00:00"),
        ("FCAST_DASH_06", 500, 488, 488, 488, 0, 488, 488, 488, "COMPLETED_WITH_DISCREPANCIES", "2026-10-20T06:00:00+00:00"),
        ("FCAST_DASH_07", 500, 486, 486, 486, 0, 486, 486, 486, "COMPLETED_WITH_DISCREPANCIES", "2026-10-20T07:00:00+00:00"),
        ("FCAST_DASH_08", 500, 484, 484, 484, 0, 484, 484, 484, "COMPLETED_WITH_DISCREPANCIES", "2026-10-20T08:00:00+00:00"),
    ]
    for run_id, exp, ext, trn, val, rej, snt, rcv, per, status, ts in runs:
        storage.create_run(
            run_id=run_id,
            source_system="HOSPITAL_DIRECTORY",
            expected_records_count=exp,
            dataset_name="canonical_hospital_directory",
        )
        storage.update_run(
            run_id=run_id,
            status=status,
            extracted_count=ext,
            transformed_count=trn,
            validated_count=val,
            rejected_count=rej,
            sent_count=snt,
            received_count=rcv,
            persisted_count=per,
        )
        with storage._get_connection() as conn:
            conn.execute(
                "UPDATE pipeline_runs SET start_time = ? WHERE run_id = ?",
                (ts, run_id),
            )

    storage.record_stage_events(
        run_id="FCAST_DASH_03",
        record_ids=[str(i) for i in range(1, 496)],
        stage="PERSISTED",
        status="SUCCESS",
        dataset_name="canonical_hospital_directory",
    )

    return DashboardDataLoader(db_path=db_path)


class TestDashboardDataLoader:
    def test_loader_initialization(self, loader):
        assert loader.storage is not None
        assert loader.lineage_graph is not None
        assert loader.forecaster is not None
        assert loader.root_cause_analyzer is not None

    def test_get_runs_dataframe(self, loader):
        df = loader.get_runs_dataframe()
        assert isinstance(df, pd.DataFrame)
        assert not df.empty
        required_cols = [
            "run_id", "source_system", "status", "expected",
            "persisted", "rejected", "missing", "loss_rate_pct", "dqi_approx"
        ]
        for col in required_cols:
            assert col in df.columns, f"Missing column {col} in runs dataframe"

        # Check calculated fields
        sample = df.iloc[0]
        assert sample["loss_rate_pct"] >= 0.0
        assert sample["dqi_approx"] <= 100.0

    def test_get_stage_breakdown(self, loader):
        stages = loader.get_stage_breakdown("FCAST_DASH_03")
        assert isinstance(stages, dict)
        assert len(stages) > 0
        assert stages.get("PERSISTED") == 495

    def test_get_reconciliation_benchmarks(self, loader):
        benchmarks = loader.get_reconciliation_benchmarks()
        assert benchmarks is not None
        assert isinstance(benchmarks, pd.DataFrame)
        assert len(benchmarks) == 8  # 8 failure modes evaluated

        # Verify 100% F1 scores across benchmarks
        assert (benchmarks["f1_score"] == 1.0).all()

    def test_diagnose_run(self, loader):
        df = loader.get_runs_dataframe()
        completed = df[df["status"].str.startswith("COMPLETED")]
        run_id = completed.iloc[0]["run_id"]

        diagnosis = loader.diagnose_run(run_id)
        assert diagnosis is not None
        assert hasattr(diagnosis, "primary_cause")
        assert hasattr(diagnosis, "diagnostic_narrative")
        assert hasattr(diagnosis.primary_cause, "cause_code")
        assert hasattr(diagnosis.primary_cause, "confidence")
        assert hasattr(diagnosis.primary_cause, "suggested_remediations")

    def test_evaluate_multi_run_severity(self, loader):
        sev_info = loader.evaluate_multi_run_severity()
        assert "current_severity" in sev_info
        assert "progression" in sev_info
        assert "snapshots" in sev_info
        assert len(sev_info["snapshots"]) > 0

    def test_run_forecasting(self, loader):
        forecast = loader.run_forecasting(horizon=15)
        assert forecast.status in (ForecastStatus.FORECASTED, ForecastStatus.ALREADY_BREACHED, ForecastStatus.STABLE_HEALTHY)
        assert forecast.series_length > 0
        assert len(forecast.forecasted_loss_rates) == 15
        assert len(forecast.threshold_estimates) == 4

    def test_evaluate_lineage_impact(self, loader):
        assessment = loader.evaluate_lineage_impact("FCAST_DASH_03")
        assert assessment.run_id == "FCAST_DASH_03"
        assert assessment.total_consumer_count == 5
        assert len(assessment.consumer_impacts) == 5
        assert assessment.overall_blast_radius_pct > 0.0

    def test_trace_attribute(self, loader):
        trace = loader.trace_attribute("coordinates")
        assert trace["canonical_field"] == "coordinates"
        assert len(trace["upstream_source_fields"]) > 0

        # Emergency Medical Dispatch must be a dependent consumer
        cons_ids = [c["consumer_id"] for c in trace["downstream_consumers"]]
        assert "EMERGENCY_MEDICAL_DISPATCH" in cons_ids
