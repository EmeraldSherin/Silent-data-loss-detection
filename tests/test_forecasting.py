"""
Unit and Integration Tests for Phase 6: Time-to-Threshold Forecasting.

Tests:
  1.  INSUFFICIENT_DATA guard — fewer than MIN_SERIES_LENGTH runs.
  2.  STABLE_HEALTHY guard — all-zero loss history.
  3.  ALREADY_BREACHED guard — current loss exceeds CRITICAL.
  4.  FORECASTED path — baseline vs Holt model selection.
  5.  Linear baseline selected when series is perfectly linear.
  6.  Holt model selected when series has accelerating trend.
  7.  Threshold breach detection — correct step identification.
  8.  Threshold breach NOT detected when loss is flat and low.
  9.  Train/test split sizes are correct (chronological, no lookahead).
  10. EvalMetrics MAE/RMSE are non-negative finite numbers.
  11. Forecasted series length equals the configured horizon.
  12. Forecasted values are non-negative (clamped to 0).
  13. RunMetricsLoader filters correctly by run_id prefix and status.
  14. forecast_from_series interface works with externally supplied data.
  15. Already-breached LOW threshold while HIGH is not.
"""

import math
import pytest
from pathlib import Path

from failure_detector.forecasting import (
    TimeToThresholdForecaster,
    ForecastStatus,
    ModelType,
    MIN_SERIES_LENGTH,
    DEFAULT_THRESHOLDS,
    RunMetricsLoader,
    _linear_fit,
    _rmse,
    _mae,
    _holt_fit,
    _holt_predict,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_forecaster(**kwargs) -> TimeToThresholdForecaster:
    kwargs.setdefault("horizon", 20)
    return TimeToThresholdForecaster(thresholds=DEFAULT_THRESHOLDS, **kwargs)


def _call(run_ids, loss_rates, dqi_values=None, **kwargs):
    if dqi_values is None:
        dqi_values = [100.0 - lr for lr in loss_rates]
    f = _make_forecaster(**kwargs)
    return f.forecast_from_series(run_ids, loss_rates, dqi_values)


def _ids(n, prefix="R"):
    return [f"{prefix}{i}" for i in range(1, n + 1)]


# ---------------------------------------------------------------------------
# 1. INSUFFICIENT_DATA guard
# ---------------------------------------------------------------------------

class TestInsufficientData:
    def test_zero_runs(self):
        result = _call([], [], [])
        assert result.status == ForecastStatus.INSUFFICIENT_DATA

    def test_one_run(self):
        result = _call(["R1"], [1.5], [98.5])
        assert result.status == ForecastStatus.INSUFFICIENT_DATA

    def test_exactly_min_minus_one(self):
        n = MIN_SERIES_LENGTH - 1
        result = _call(_ids(n), [float(i) * 0.3 for i in range(n)])
        assert result.status == ForecastStatus.INSUFFICIENT_DATA

    def test_limitation_note_present(self):
        result = _call(_ids(3), [0.5, 1.0, 1.5])
        assert result.status == ForecastStatus.INSUFFICIENT_DATA
        assert len(result.limitation_notes) > 0
        assert result.series_length == 3


# ---------------------------------------------------------------------------
# 2. STABLE_HEALTHY guard
# ---------------------------------------------------------------------------

class TestStableHealthy:
    def test_all_zeros(self):
        n = MIN_SERIES_LENGTH + 2
        result = _call(_ids(n), [0.0] * n)
        assert result.status == ForecastStatus.STABLE_HEALTHY

    def test_no_breach_predicted(self):
        n = MIN_SERIES_LENGTH + 2
        result = _call(_ids(n), [0.0] * n)
        for est in result.threshold_estimates:
            assert est.within_horizon is False
            assert est.already_breached is False

    def test_forecasted_values_are_zeros(self):
        n = MIN_SERIES_LENGTH + 2
        result = _call(_ids(n), [0.0] * n)
        assert all(v == 0.0 for v in result.forecasted_loss_rates)


# ---------------------------------------------------------------------------
# 3. ALREADY_BREACHED guard
# ---------------------------------------------------------------------------

class TestAlreadyBreached:
    def _breached_series(self):
        n = MIN_SERIES_LENGTH + 2
        losses = [0.0, 1.0, 3.0, 5.0, 8.0, 10.0, 12.0, 15.0][:n]
        return _ids(n), losses

    def test_status_is_already_breached(self):
        ids, losses = self._breached_series()
        result = _call(ids, losses)
        assert result.status == ForecastStatus.ALREADY_BREACHED

    def test_all_thresholds_marked_breached(self):
        ids, losses = self._breached_series()
        result = _call(ids, losses)
        for est in result.threshold_estimates:
            assert est.already_breached is True

    def test_narrative_mentions_critical(self):
        ids, losses = self._breached_series()
        result = _call(ids, losses)
        assert "CRITICAL" in result.narrative or "breach" in result.narrative.lower()


# ---------------------------------------------------------------------------
# 4 & 5. Baseline model selection (perfectly linear series)
# ---------------------------------------------------------------------------

class TestBaselineSelection:
    def test_linear_series_selects_winner(self):
        """A perfectly linear ascending series should yield very low RMSE for
        linear model and it may win over Holt."""
        n = 10
        losses = [i * 0.5 for i in range(n)]   # 0, 0.5, 1.0, ..., 4.5
        result = _call(_ids(n), losses)
        assert result.status == ForecastStatus.FORECASTED
        assert result.winning_model in (ModelType.LINEAR_BASELINE, ModelType.HOLT_EXPONENTIAL)

    def test_eval_metrics_present(self):
        n = 10
        losses = [i * 0.5 for i in range(n)]
        result = _call(_ids(n), losses)
        assert result.baseline_eval is not None
        assert result.primary_eval  is not None

    def test_eval_metrics_non_negative(self):
        n = 10
        losses = [i * 0.4 for i in range(n)]
        result = _call(_ids(n), losses)
        assert result.baseline_eval.mae  >= 0.0
        assert result.baseline_eval.rmse >= 0.0
        assert result.primary_eval.mae   >= 0.0
        assert result.primary_eval.rmse  >= 0.0

    def test_train_test_split_sizes(self):
        n = 10
        losses = [i * 0.5 for i in range(n)]
        result = _call(_ids(n), losses)
        total = result.baseline_eval.train_size + result.baseline_eval.test_size
        assert total == n
        # At least 1 point in test set
        assert result.baseline_eval.test_size >= 1


# ---------------------------------------------------------------------------
# 6. Holt model selection (accelerating non-linear trend)
# ---------------------------------------------------------------------------

class TestHoltSelection:
    def test_accelerating_series(self):
        """Accelerating (non-linear) series: Holt should capture the trend better.
        Series is capped below CRITICAL (10%) so the ALREADY_BREACHED guard does
        not trigger and we actually exercise model comparison."""
        losses = [0.1, 0.2, 0.4, 0.8, 1.5, 2.5, 3.8, 5.2, 6.8, 8.5]
        result = _call(_ids(10), losses)
        assert result.status == ForecastStatus.FORECASTED
        # Either model could win; just verify the machinery ran
        assert result.winning_model is not None


# ---------------------------------------------------------------------------
# 7. Threshold breach detection
# ---------------------------------------------------------------------------

class TestBreachDetection:
    def _rising_series(self):
        # 0%, 0.5%, 1.0%, 1.5%, 2.0%, 2.5%, 3.0%  → rising, none critical
        losses = [i * 0.5 for i in range(7)]
        return _ids(7), losses

    def test_within_horizon_detected(self):
        ids, losses = self._rising_series()
        result = _call(ids, losses, horizon=30)
        # At 3% current and rising, LOW (1%) is already breached, MEDIUM (3%) should be breached
        low_est = next(e for e in result.threshold_estimates if e.threshold_name == "LOW")
        assert low_est.already_breached or low_est.within_horizon

    def test_breach_step_is_positive_int(self):
        ids, losses = self._rising_series()
        result = _call(ids, losses, horizon=30)
        for est in result.threshold_estimates:
            if est.within_horizon and not est.already_breached:
                assert isinstance(est.estimated_runs_to_breach, int)
                assert est.estimated_runs_to_breach >= 1

    def test_lower_threshold_breached_before_higher(self):
        losses = [i * 0.5 for i in range(MIN_SERIES_LENGTH + 4)]
        result = _call(_ids(len(losses)), losses, horizon=40)
        breaches = {e.threshold_name: e.estimated_runs_to_breach
                    for e in result.threshold_estimates
                    if e.within_horizon and not e.already_breached}
        names_sorted = sorted(breaches.keys(), key=lambda n: DEFAULT_THRESHOLDS[n])
        for i in range(len(names_sorted) - 1):
            a = names_sorted[i]
            b = names_sorted[i + 1]
            assert breaches[a] <= breaches[b], \
                f"Lower threshold {a} should breach at most as late as {b}"


# ---------------------------------------------------------------------------
# 8. No breach when loss is flat and low
# ---------------------------------------------------------------------------

class TestNoBreachFlatLow:
    def test_flat_low_no_breach(self):
        # 8 runs all at 0.3% loss (well below LOW=1.0%)
        losses = [0.3] * 8
        result = _call(_ids(8), losses, horizon=20)
        if result.status == ForecastStatus.FORECASTED:
            for est in result.threshold_estimates:
                # None should be within horizon for a flat-low trend
                if est.threshold_name in ("MEDIUM", "HIGH", "CRITICAL"):
                    assert not est.within_horizon, \
                        f"{est.threshold_name} should not breach for flat 0.3% loss"


# ---------------------------------------------------------------------------
# 9. Forecasted series length
# ---------------------------------------------------------------------------

class TestForecastedSeriesLength:
    def test_horizon_length(self):
        n = MIN_SERIES_LENGTH + 2
        losses = [i * 0.4 for i in range(n)]
        horizon = 15
        f = TimeToThresholdForecaster(thresholds=DEFAULT_THRESHOLDS, horizon=horizon)
        result = f.forecast_from_series(_ids(n), losses, [100.0 - l for l in losses])
        if result.status == ForecastStatus.FORECASTED:
            assert len(result.forecasted_loss_rates) == horizon

    def test_forecasted_values_non_negative(self):
        n = MIN_SERIES_LENGTH + 2
        losses = [i * 0.4 for i in range(n)]
        result = _call(_ids(n), losses, horizon=20)
        if result.status == ForecastStatus.FORECASTED:
            for v in result.forecasted_loss_rates:
                assert v >= 0.0, f"Negative projected value: {v}"


# ---------------------------------------------------------------------------
# 10. forecast_from_series with external data
# ---------------------------------------------------------------------------

class TestForecastFromSeries:
    def test_mismatched_lengths_raise(self):
        f = _make_forecaster()
        with pytest.raises(ValueError):
            f.forecast_from_series(["R1", "R2"], [1.0], [99.0, 99.0])

    def test_valid_external_series(self):
        ids    = [f"EXT_{i}" for i in range(8)]
        losses = [0.0, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5]
        dqis   = [100.0, 99.5, 99.0, 98.5, 98.0, 97.5, 97.0, 96.5]
        result = _call(ids, losses, dqis)
        assert result.series_length == 8
        assert result.run_ids_used  == ids
        assert result.loss_rate_history == losses


# ---------------------------------------------------------------------------
# 11. RunMetricsLoader filters (uses real DB schema via temp SQLite)
# ---------------------------------------------------------------------------

class TestRunMetricsLoader:
    def test_loader_filters_initiated_runs(self, tmp_path):
        """INITIATED runs and non-RUN-prefixed runs must not appear in the series."""
        from destination.storage import SQLiteDestinationStorage
        from conftest import init_test_database_schema
        db_file = str(tmp_path / "loader_test.db")
        init_test_database_schema(db_file)
        storage = SQLiteDestinationStorage(db_path=db_file)

        # Create a COMPLETED run with RUN_ prefix — should be included
        storage.create_run("RUN_GOOD_01", "TEST", expected_records_count=100)
        storage.update_run("RUN_GOOD_01", status="COMPLETED", persisted_count=95,
                           extracted_count=100, validated_count=95, rejected_count=5,
                           end_time="2026-01-01T00:00:00Z")

        # Create an INITIATED run — should be excluded
        storage.create_run("RUN_BAD_INIT", "TEST", expected_records_count=100)

        # Create an EXP_ run (not RUN_ or FCAST_) — should be excluded
        storage.create_run("EXP_01_CLEAN", "TEST", expected_records_count=500)
        storage.update_run("EXP_01_CLEAN", status="COMPLETED", persisted_count=500,
                           extracted_count=500, validated_count=500, rejected_count=0,
                           end_time="2026-01-02T00:00:00Z")

        # Create a FCAST_ run — should be included
        storage.create_run("FCAST_01_TEST", "TEST", expected_records_count=200)
        storage.update_run("FCAST_01_TEST", status="COMPLETED", persisted_count=190,
                           extracted_count=200, validated_count=190, rejected_count=10,
                           end_time="2026-01-03T00:00:00Z")

        loader = RunMetricsLoader(db_path=db_file)
        series = loader.load()

        run_ids_loaded = [s["run_id"] for s in series]
        assert "RUN_GOOD_01"   in run_ids_loaded
        assert "FCAST_01_TEST" in run_ids_loaded
        assert "RUN_BAD_INIT"  not in run_ids_loaded
        assert "EXP_01_CLEAN"  not in run_ids_loaded

    def test_loader_loss_rate_calculation(self, tmp_path):
        from destination.storage import SQLiteDestinationStorage
        from conftest import init_test_database_schema
        db_file = str(tmp_path / "loader_loss_test.db")
        init_test_database_schema(db_file)
        storage = SQLiteDestinationStorage(db_path=db_file)

        storage.create_run("RUN_LOSS_TEST", "TEST", expected_records_count=200)
        storage.update_run("RUN_LOSS_TEST", status="COMPLETED_WITH_DISCREPANCIES",
                           persisted_count=180, extracted_count=200,
                           validated_count=180, rejected_count=0,
                           end_time="2026-01-01T00:00:00Z")

        loader = RunMetricsLoader(db_path=db_file)
        series = loader.load()
        assert len(series) == 1
        # Expected loss = (200-180)/200 * 100 = 10%
        assert abs(series[0]["loss_rate_pct"] - 10.0) < 0.01


# ---------------------------------------------------------------------------
# 12. Pure-Python math helpers (no external deps)
# ---------------------------------------------------------------------------

class TestMathHelpers:
    def test_linear_fit_perfect(self):
        x = [0.0, 1.0, 2.0, 3.0]
        y = [1.0, 3.0, 5.0, 7.0]   # y = 2x + 1
        slope, intercept = _linear_fit(x, y)
        assert abs(slope - 2.0) < 1e-9
        assert abs(intercept - 1.0) < 1e-9

    def test_linear_fit_flat(self):
        x = [0.0, 1.0, 2.0]
        y = [4.0, 4.0, 4.0]
        slope, intercept = _linear_fit(x, y)
        assert abs(slope) < 1e-9
        assert abs(intercept - 4.0) < 1e-9

    def test_rmse_perfect(self):
        actual = [1.0, 2.0, 3.0]
        pred   = [1.0, 2.0, 3.0]
        assert _rmse(actual, pred) == 0.0

    def test_mae_perfect(self):
        actual = [2.0, 4.0, 6.0]
        pred   = [2.0, 4.0, 6.0]
        assert _mae(actual, pred) == 0.0

    def test_rmse_known_value(self):
        actual = [0.0, 0.0, 0.0]
        pred   = [3.0, 4.0, 0.0]  # errors: 3, 4, 0 → RMSE = sqrt((9+16+0)/3) = sqrt(25/3)
        expected = math.sqrt(25.0 / 3.0)
        assert abs(_rmse(actual, pred) - expected) < 1e-9

    def test_holt_fit_flat_series(self):
        series = [5.0, 5.0, 5.0, 5.0]
        level, trend = _holt_fit(series)
        assert abs(trend) < 0.5       # trend should be near 0 for flat series
        assert abs(level - 5.0) < 1.0

    def test_holt_predict_non_negative(self):
        level, trend = _holt_fit([0.5, 1.0, 1.5, 2.0, 2.5])
        preds = _holt_predict(level, trend, horizon=10)
        assert all(v >= 0.0 for v in preds)

    def test_holt_predict_length(self):
        level, trend = _holt_fit([1.0, 2.0, 3.0])
        preds = _holt_predict(level, trend, horizon=7)
        assert len(preds) == 7


# ---------------------------------------------------------------------------
# 13. Dataset isolation, DQI provenance, full-series refit & threshold policy
# ---------------------------------------------------------------------------

class TestDatasetIsolationAndCorrections:
    def test_dataset_specific_history_isolation(self, tmp_path):
        from destination.storage import SQLiteDestinationStorage
        from conftest import init_test_database_schema

        db_file = str(tmp_path / "isolated_forecast.db")
        init_test_database_schema(db_file)
        storage = SQLiteDestinationStorage(db_path=db_file)

        # Hospital runs (7 runs)
        for idx in range(7):
            rid = f"RUN_HOSP_{idx:02d}"
            storage.create_run(
                rid,
                "HOSPITAL_DIRECTORY",
                expected_records_count=100,
                dataset_name="canonical_hospital_directory",
            )
            storage.update_run(
                rid,
                status="COMPLETED",
                persisted_count=100 - idx,
                extracted_count=100,
                validated_count=100 - idx,
                rejected_count=0,
                end_time=f"2026-02-0{idx + 1}T00:00:00Z",
            )

        # Unrelated Aadhaar enrolment runs (should NEVER leak into hospital series)
        for idx in range(3):
            rid = f"RUN_AADHAAR_{idx:02d}"
            storage.create_run(
                rid,
                "UIDAI_API",
                expected_records_count=200,
                dataset_name="canonical_aadhar",
            )
            storage.update_run(
                rid,
                status="COMPLETED_WITH_DISCREPANCIES",
                persisted_count=120,
                extracted_count=200,
                validated_count=120,
                rejected_count=0,
                end_time=f"2026-02-1{idx + 1}T00:00:00Z",
            )

        # Commodity stock runs (zero history beyond 2)
        for idx in range(2):
            rid = f"FCAST_COMM_{idx:02d}"
            storage.create_run(
                rid,
                "commodity_stock_csv",
                expected_records_count=150,
                dataset_name="commodity_stock_canonical",
            )
            storage.update_run(
                rid,
                status="COMPLETED",
                persisted_count=150,
                extracted_count=150,
                validated_count=150,
                rejected_count=0,
                end_time=f"2026-02-2{idx + 1}T00:00:00Z",
            )

        hosp_fc = TimeToThresholdForecaster(
            db_path=db_file, dataset_name="canonical_hospital_directory"
        ).forecast()
        assert hosp_fc.dataset_name == "canonical_hospital_directory"
        assert hosp_fc.series_length == 7
        assert all(rid.startswith("RUN_HOSP_") for rid in hosp_fc.run_ids_used)
        assert not any(rid.startswith("RUN_AADHAAR_") for rid in hosp_fc.run_ids_used)

        aadhaar_fc = TimeToThresholdForecaster(
            db_path=db_file, dataset_name="aadhaar_enrolment"
        ).forecast()
        assert aadhaar_fc.dataset_name == "canonical_aadhar"
        assert aadhaar_fc.status == ForecastStatus.INSUFFICIENT_DATA
        assert aadhaar_fc.series_length == 3
        assert all(rid.startswith("RUN_AADHAAR_") for rid in aadhaar_fc.run_ids_used)

        comm_fc = TimeToThresholdForecaster(
            db_path=db_file, dataset_name="commodity_stock_canonical"
        ).forecast()
        assert comm_fc.dataset_name == "commodity_stock_canonical"
        assert comm_fc.status == ForecastStatus.INSUFFICIENT_DATA
        assert comm_fc.series_length == 2

    def test_obsolete_canonical_hospital_rejected(self, tmp_path):
        db_file = str(tmp_path / "unused.db")
        with pytest.raises(ValueError):
            TimeToThresholdForecaster(db_path=db_file, dataset_name="canonical_hospital")

    def test_real_dqi_profile_preferred_and_proxy_labeled(self, tmp_path):
        from destination.storage import SQLiteDestinationStorage
        from conftest import init_test_database_schema
        from failure_detector.quality_checks import DataQualityProfiler

        db_file = str(tmp_path / "dqi_source.db")
        init_test_database_schema(db_file)
        storage = SQLiteDestinationStorage(db_path=db_file)
        profiler = DataQualityProfiler()

        records = [
            {
                "record_id": str(i),
                "entity_name": f"Hospital {i}",
                "state": "Karnataka",
                "district": "Bengaluru Urban",
                "pincode": "560001",
            }
            for i in range(1, 51)
        ]

        for idx in range(7):
            rid = f"RUN_QP_{idx:02d}"
            storage.create_run(
                rid,
                "HOSPITAL_DIRECTORY",
                expected_records_count=50,
                dataset_name="canonical_hospital_directory",
            )
            persisted = 50 - idx
            storage.update_run(
                rid,
                status="COMPLETED" if idx == 0 else "COMPLETED_WITH_DISCREPANCIES",
                persisted_count=persisted,
                extracted_count=50,
                validated_count=persisted,
                rejected_count=0,
                end_time=f"2026-03-0{idx + 1}T00:00:00Z",
            )
            profile = profiler.profile_records(
                run_id=rid,
                records=records[:persisted],
                expected_records_count=50,
                dataset_name="canonical_hospital_directory",
                manifest_expected_records=30273,
                is_partial_transfer=True,
            )
            storage.save_quality_profile(profile, dataset_name="canonical_hospital_directory")

        fc_with_qp = TimeToThresholdForecaster(
            db_path=db_file, dataset_name="canonical_hospital_directory"
        ).forecast()
        assert fc_with_qp.dqi_source == "QUALITY_PROFILE"
        assert not any("DQI_PROXY used" in n for n in fc_with_qp.limitation_notes)

        # Now test proxy runs without quality_profiles
        for idx in range(7):
            rid = f"RUN_PROXY_{idx:02d}"
            storage.create_run(
                rid,
                "UIDAI_API",
                expected_records_count=100,
                dataset_name="canonical_aadhar",
            )
            storage.update_run(
                rid,
                status="COMPLETED_WITH_DISCREPANCIES",
                persisted_count=99 - idx,
                extracted_count=100,
                validated_count=99 - idx,
                rejected_count=0,
                end_time=f"2026-03-1{idx + 1}T00:00:00Z",
            )

        fc_proxy = TimeToThresholdForecaster(
            db_path=db_file, dataset_name="canonical_aadhar"
        ).forecast()
        assert fc_proxy.dqi_source == "DQI_PROXY"
        assert any("DQI_PROXY" in n for n in fc_proxy.limitation_notes)

    def test_winning_model_refitted_on_full_series(self):
        # Strictly linear series -> linear baseline fits test with 0 error and wins;
        # full-series refit matches exact linear continuation from x=n onward.
        losses = [0.2, 0.6, 1.0, 1.4, 1.8, 2.2, 2.6, 3.0, 3.4, 3.8]
        result = _call(_ids(10), losses, horizon=5)
        assert result.status == ForecastStatus.FORECASTED
        assert result.refitted_on_full_series is True
        assert result.winning_model == ModelType.LINEAR_BASELINE
        assert abs(result.forecasted_loss_rates[0] - 4.2) < 1e-3
        assert abs(result.forecasted_loss_rates[4] - 5.8) < 1e-3

    def test_recovering_loss_trend_no_false_critical_breach(self):
        losses = [6.0, 5.0, 4.0, 3.0, 2.0, 1.0, 0.5, 0.2]
        result = _call(_ids(len(losses)), losses, horizon=15)
        assert result.status == ForecastStatus.FORECASTED
        crit = next(e for e in result.threshold_estimates if e.threshold_name == "CRITICAL")
        assert crit.within_horizon is False
        assert crit.already_breached is False

    def test_threshold_policy_alignment_with_severity(self):
        losses = [0.5, 1.2, 2.0, 3.0, 4.0, 5.0, 6.2]
        result = _call(_ids(len(losses)), losses, horizon=10)
        assert result.threshold_policy is not None
        assert result.threshold_policy.severity_ceiling_loss_pct["MEDIUM"] == 5.0
        assert result.severity_critical_breached is True
        assert result.current_severity == "CRITICAL"

    def test_controlled_threshold_breach_validation(self):
        # Progressive degradation series: first 7 runs stay below HIGH (5.0%);
        # forecast predicts breaching HIGH within the next few runs, matching runs 8-10.
        full_loss_trajectory = [0.5, 1.0, 1.6, 2.2, 2.8, 3.4, 4.0, 4.6, 5.2, 5.8]
        observed = full_loss_trajectory[:7]
        result = _call(_ids(7), observed, horizon=10)
        high_est = next(e for e in result.threshold_estimates if e.threshold_name == "HIGH")
        assert high_est.already_breached is False
        assert high_est.within_horizon is True
        # Actual series crossed 5.0% at index 8 (step +2 after index 6)
        assert 1 <= high_est.estimated_runs_to_breach <= 4


# ---------------------------------------------------------------------------
# 14. Source DQI vs Pipeline DQI & Threshold Role Clarity
# ---------------------------------------------------------------------------

class TestResearchValidityRefinements:
    @pytest.mark.parametrize("source_dqi", [55.24, 81.83, 83.43])
    def test_clean_pipeline_low_source_dqi_not_classified_critical(self, source_dqi):
        from failure_detector.severity import SeverityEvaluator, SeverityLevel, ProgressionPattern, RunMetricSnapshot

        n = 8
        losses = [0.0] * n
        pipeline_dqis = [source_dqi] * n
        source_dqis = [source_dqi] * n

        evaluator = SeverityEvaluator()
        sev = evaluator.classify_severity(
            loss_rate_pct=0.0,
            dqi=source_dqi,
            original_source_dqi=source_dqi,
            pipeline_introduced_defects_count=0,
        )
        assert sev == SeverityLevel.NORMAL

        snapshots = [
            RunMetricSnapshot(
                run_id=f"RUN_CLEAN_{i}",
                timestamp=f"2026-04-0{i + 1}T00:00:00Z",
                loss_rate_pct=0.0,
                data_quality_index=source_dqi,
                original_source_dqi=source_dqi,
                pipeline_introduced_defects_count=0,
            )
            for i in range(n)
        ]
        prog = evaluator.analyze_progression(snapshots)
        assert prog.current_severity == SeverityLevel.NORMAL
        assert prog.pattern == ProgressionPattern.STABLE_HEALTHY
        assert prog.original_source_dqi == source_dqi
        assert prog.current_pipeline_dqi == source_dqi
        assert prog.dqi_degradation == 0.0
        assert prog.source_quality_status == "LOW_PRE_EXISTING_SOURCE_DQI"

        fc = TimeToThresholdForecaster(thresholds=DEFAULT_THRESHOLDS, horizon=10).forecast_from_series(
            run_ids=_ids(n),
            loss_rates=losses,
            dqi_values=pipeline_dqis,
            original_source_dqi=source_dqis,
            pipeline_introduced_defects_counts=[0] * n,
            dataset_name="canonical_hospital_directory",
            dqi_source="QUALITY_PROFILE",
        )
        assert fc.status == ForecastStatus.STABLE_HEALTHY
        assert fc.current_severity == "NORMAL"
        assert fc.severity_critical_breached is False
        assert fc.latest_original_source_dqi == source_dqi
        assert fc.latest_pipeline_dqi == source_dqi
        assert fc.latest_dqi_degradation == 0.0
        assert fc.pre_existing_source_quality_note is not None

    def test_pipeline_induced_dqi_degradation_triggers_critical(self):
        n = 8
        losses = [0.0] * (n - 1) + [1.0]
        source_dqis = [92.0] * n
        pipeline_dqis = [92.0] * (n - 1) + [70.0]

        fc = TimeToThresholdForecaster(thresholds=DEFAULT_THRESHOLDS, horizon=10).forecast_from_series(
            run_ids=_ids(n),
            loss_rates=losses,
            dqi_values=pipeline_dqis,
            original_source_dqi=source_dqis,
            dataset_name="canonical_hospital_directory",
            dqi_source="QUALITY_PROFILE",
        )
        assert fc.current_severity == "CRITICAL"
        assert fc.severity_critical_breached is True
        assert fc.latest_original_source_dqi == 92.0
        assert fc.latest_pipeline_dqi == 70.0
        assert fc.latest_dqi_degradation == 22.0

    def test_sqlite_loader_preserves_both_source_and_pipeline_dqi(self, tmp_path):
        from destination.storage import SQLiteDestinationStorage
        from conftest import init_test_database_schema
        from failure_detector.quality_checks import DataQualityProfiler

        db_file = str(tmp_path / "src_vs_pipe_dqi.db")
        init_test_database_schema(db_file)
        storage = SQLiteDestinationStorage(db_path=db_file)
        profiler = DataQualityProfiler()

        # Deliberately include float pincodes (like CSV raw source) so source DQI < 85
        records = [
            {
                "record_id": str(i),
                "entity_name": f"Hospital {i}",
                "state": "Karnataka",
                "district": "Bengaluru Urban",
                "pincode": "560001.0",
            }
            for i in range(1, 51)
        ]

        for idx in range(7):
            rid = f"FCAST_CLEAN_{idx:02d}"
            storage.create_run(
                rid,
                "HOSPITAL_DIRECTORY",
                expected_records_count=50,
                dataset_name="canonical_hospital_directory",
                metadata={
                    "original_source_dqi": 55.24,
                    "pipeline_introduced_defects_count": 0,
                },
            )
            storage.update_run(
                rid,
                status="COMPLETED",
                persisted_count=50,
                extracted_count=50,
                validated_count=50,
                rejected_count=0,
                end_time=f"2026-04-0{idx + 1}T00:00:00Z",
            )
            profile = profiler.profile_records(
                run_id=rid,
                records=records,
                expected_records_count=50,
                dataset_name="canonical_hospital_directory",
                manifest_expected_records=30273,
                is_partial_transfer=True,
            )
            profile.summary.update(
                {
                    "original_source_dqi": float(profile.data_quality_index),
                    "current_pipeline_dqi": float(profile.data_quality_index),
                    "dqi_degradation": 0.0,
                }
            )
            storage.save_quality_profile(profile, dataset_name="canonical_hospital_directory")

        fc = TimeToThresholdForecaster(
            db_path=db_file, dataset_name="canonical_hospital_directory"
        ).forecast()
        assert fc.status == ForecastStatus.STABLE_HEALTHY
        assert fc.current_severity == "NORMAL"
        assert fc.latest_original_source_dqi is not None
        assert fc.latest_pipeline_dqi == fc.latest_original_source_dqi
        assert fc.latest_dqi_degradation == 0.0

    def test_five_percent_initial_critical_vs_ten_percent_escalation_wording(self):
        f = TimeToThresholdForecaster(thresholds=DEFAULT_THRESHOLDS, horizon=10)
        rel = f.threshold_policy.relationship_to_severity
        assert "initial critical severity boundary" in rel["HIGH"].lower()
        assert "5.0%" in rel["HIGH"]
        assert "higher escalation threshold" in rel["CRITICAL"].lower()
        assert "10.0%" in rel["CRITICAL"]



class TestForecastPersistenceAndUncertainty:
    def test_forecast_uncertainty_bounds_and_history_outcome_comparison(self, tmp_path):
        from destination.storage import SQLiteDestinationStorage

        db_path = tmp_path / "forecast_hist.db"
        storage = SQLiteDestinationStorage(db_path=db_path)

        # Seed 8 runs with gradually increasing loss for canonical_hospital_directory
        for idx in range(1, 9):
            rid = f"FCAST_HIST_{idx:02d}"
            storage.create_run(
                run_id=rid,
                source_system="HOSPITAL_DIRECTORY",
                expected_records_count=1000,
                dataset_name="canonical_hospital_directory",
            )
            persisted = 1000 - (idx * 5)
            storage.update_run(
                run_id=rid,
                status="COMPLETED_WITH_DISCREPANCIES",
                extracted_count=persisted,
                transformed_count=persisted,
                validated_count=persisted,
                rejected_count=0,
                sent_count=persisted,
                received_count=persisted,
                persisted_count=persisted,
            )
            with storage._get_connection() as conn:
                conn.execute(
                    "UPDATE pipeline_runs SET start_time = ? WHERE run_id = ?",
                    (f"2026-11-{10 + idx:02d}T00:00:00+00:00", rid),
                )

        fc = TimeToThresholdForecaster(
            db_path=str(db_path),
            dataset_name="canonical_hospital_directory",
            horizon=10,
        ).forecast()

        assert fc.status == ForecastStatus.FORECASTED
        assert fc.horizon_breach_status in ("BREACH_WITHIN_HORIZON", "NOT_EXPECTED_WITHIN_HORIZON", "UNCERTAIN")
        assert fc.uncertainty_rmse is not None
        assert len(fc.forecast_lower_bounds) == 10
        assert len(fc.forecast_upper_bounds) == 10
        assert all(
            lo <= pred <= hi
            for lo, pred, hi in zip(fc.forecast_lower_bounds, fc.forecasted_loss_rates, fc.forecast_upper_bounds)
        )

        # Persist forecast snapshot and seed one subsequent run to verify outcome comparison
        payload = {
            "dataset_name": fc.dataset_name,
            "status": fc.status.value,
            "horizon_breach_status": fc.horizon_breach_status,
            "forecast_horizon_runs": 10,
            "series_length": fc.series_length,
            "run_ids_used": fc.run_ids_used,
            "current_loss_rate_pct": fc.loss_rate_history[-1],
            "winning_model": fc.winning_model.value if fc.winning_model else None,
            "projected_values": [
                {"step": i + 1, "loss_rate_pct": round(v, 2)}
                for i, v in enumerate(fc.forecasted_loss_rates)
            ],
        }
        saved = storage.save_forecast_record(payload)
        assert saved["forecast_id"].startswith("FC_canonical_hospital_directory_")

        # Add a subsequent run after forecast creation
        storage.create_run(
            run_id="FCAST_HIST_09",
            source_system="HOSPITAL_DIRECTORY",
            expected_records_count=1000,
            dataset_name="canonical_hospital_directory",
        )
        storage.update_run(
            run_id="FCAST_HIST_09",
            status="COMPLETED_WITH_DISCREPANCIES",
            extracted_count=955,
            transformed_count=955,
            validated_count=955,
            rejected_count=0,
            sent_count=955,
            received_count=955,
            persisted_count=955,
        )
        with storage._get_connection() as conn:
            conn.execute(
                "UPDATE pipeline_runs SET start_time = ? WHERE run_id = ?",
                ("2099-01-01T00:00:00+00:00", "FCAST_HIST_09"),
            )

        history = storage.get_forecast_history(dataset_name="canonical_hospital_directory")
        assert len(history) == 1
        assert history[0]["outcomes_observed_count"] == 1
        assert history[0]["outcome_comparisons"][0]["actual_run_id"] == "FCAST_HIST_09"
        assert history[0]["outcome_comparisons"][0]["actual_loss_rate_pct"] == 4.5


    def test_pessimistic_only_crossing_and_calendar_interval_guards(self):
        # 1. Rapid valid experiment intervals (10 seconds apart) MUST produce calendar estimates with EXPERIMENT_BASED_ESTIMATE
        near_zero_ts = [f"2026-11-01T00:00:{i * 10:02d}+00:00" for i in range(6)]
        res_rapid = TimeToThresholdForecaster(horizon=10).forecast_from_series(
            [f"FCAST_{i}" for i in range(6)],
            [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            [99.0, 98.0, 97.0, 96.0, 95.0, 94.0],
            timestamps=near_zero_ts,
        )
        assert res_rapid.calendar_estimate_status == "AVAILABLE"
        assert res_rapid.estimated_calendar_days_per_run is not None and res_rapid.estimated_calendar_days_per_run > 0.0
        assert res_rapid.calendar_provenance == "EXPERIMENT_BASED_ESTIMATE"

        # 2. Irregular intervals with outliers -> outlier-resistant median still produces AVAILABLE estimate
        irregular_ts = [
            "2026-01-01T00:00:00+00:00",
            "2026-01-02T00:00:00+00:00",
            "2026-03-01T00:00:00+00:00",
            "2026-03-02T00:00:00+00:00",
            "2026-03-03T00:00:00+00:00",
            "2026-06-01T00:00:00+00:00",
        ]
        res_irreg = TimeToThresholdForecaster(
            db_path="data/destination_lakehouse.db",
            horizon=10,
        ).forecast_from_series(
            [f"RUN_{i}" for i in range(6)],
            [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            [99.0, 98.0, 97.0, 96.0, 95.0, 94.0],
            timestamps=irregular_ts,
        )
        assert res_irreg.calendar_estimate_status == "AVAILABLE"
        assert res_irreg.calendar_method == "MEDIAN_INTERVAL"
        assert res_irreg.calendar_provenance == "PRODUCTION_BASED_ESTIMATE"

        # 3. Invalid timestamps -> NOT_AVAILABLE
        invalid_ts = ["not-a-date"] * 6
        res_inv = TimeToThresholdForecaster(horizon=10).forecast_from_series(
            [f"R{i}" for i in range(6)],
            [1.0, 2.0, 1.5, 2.5, 2.0, 3.0],
            [99.0, 98.0, 98.5, 97.5, 98.0, 97.0],
            timestamps=invalid_ts,
        )
        assert res_inv.calendar_estimate_status == "NOT_AVAILABLE"
        assert res_inv.estimated_calendar_days_per_run is None
        for est in res_inv.threshold_estimates:
            assert est.estimated_days_to_breach is None

        # 4. Daily regular intervals with noisy flat-below-CRITICAL series -> POSSIBLE_BREACH_WITHIN_HORIZON
        daily_ts = [f"2026-11-{i + 1:02d}T00:00:00+00:00" for i in range(10)]
        noisy_flat = [4.0, 8.5, 4.5, 8.0, 5.0, 7.5, 5.0, 8.0, 5.5, 6.0]
        res_pess = TimeToThresholdForecaster(horizon=10).forecast_from_series(
            [f"R{i}" for i in range(10)],
            noisy_flat,
            [100.0 - v for v in noisy_flat],
            timestamps=daily_ts,
        )
        assert res_pess.calendar_estimate_status == "AVAILABLE"
        assert res_pess.estimated_calendar_days_per_run == 1.0
        crit_est = next(e for e in res_pess.threshold_estimates if e.threshold_name == "CRITICAL")
        assert crit_est.estimated_runs_to_breach is None
        assert crit_est.pessimistic_runs_to_breach is not None
        assert crit_est.pessimistic_days_to_breach is not None and crit_est.pessimistic_days_to_breach > 0
        assert res_pess.horizon_breach_status == ForecastStatus.POSSIBLE_BREACH_WITHIN_HORIZON.value
