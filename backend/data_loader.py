"""
Data_pipeline_failure/backend/data_loader.py
Data loader and analytical adapter layer for the Observability Dashboard and FastAPI backend.
Connects the API to SQLite storage, quality profiling, severity tracking,
root cause analysis, time-to-threshold forecasting, and data lineage engines.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import pandas as pd

from destination.storage import SQLiteDestinationStorage
from failure_detector.quality_checks import DataQualityProfiler, DataQualityProfile
from failure_detector.severity import (
    SeverityEvaluator,
    SeverityLevel,
    ProgressionPattern,
    RunMetricSnapshot,
)
from failure_detector.root_cause import DeterministicRootCauseAnalyzer, RootCauseReport, RootCauseConfidence
from failure_detector.forecasting import TimeToThresholdForecaster, ThresholdForecast
from failure_detector.lineage import (
    GovernmentDataLineageGraph,
    DownstreamImpactAssessor,
    DownstreamImpactAssessment,
    _resolve_canonical_dataset,
    build_default_lineage_graph,
)
from failure_detector.lineage_registry import get_lineage_graph as registry_get_lineage_graph
from interoperability.mapping import normalize_dataset_name


class DashboardDataLoader:
    """Centralized data access adapter for all dashboard and backend views."""

    def __init__(self, db_path: Optional[Path] = None):
        self.storage = SQLiteDestinationStorage(db_path=db_path)
        self.lineage_graph = build_default_lineage_graph()
        self.impact_assessor = DownstreamImpactAssessor()
        self.forecaster = TimeToThresholdForecaster(db_path=str(self.storage.db_path))
        self.root_cause_analyzer = DeterministicRootCauseAnalyzer(storage=self.storage)
        self.severity_evaluator = SeverityEvaluator()

    # -----------------------------------------------------------------------
    # Run Management & Summary
    # -----------------------------------------------------------------------

    def get_runs_dataframe(self, dataset_name: Optional[str] = None) -> pd.DataFrame:
        """Fetch execution runs from SQLite destination storage, optionally isolated by dataset."""
        target_dataset = normalize_dataset_name(dataset_name) if dataset_name else None
        with self.storage._get_connection() as conn:
            cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(pipeline_runs)").fetchall()
            }
            dataset_col = "dataset_name" if "dataset_name" in cols else "NULL AS dataset_name"
            query = f"""
            SELECT
                run_id,
                source_system,
                {dataset_col},
                status,
                start_time,
                end_time,
                expected_records_count AS expected,
                extracted_count AS extracted,
                transformed_count AS transformed,
                validated_count AS validated,
                rejected_count AS rejected,
                persisted_count AS persisted,
                failed_count AS failed,
                metadata_json
            FROM pipeline_runs
            ORDER BY start_time DESC;
            """
            df = pd.read_sql_query(query, conn)

            qp_map: Dict[str, Dict[str, Any]] = {}
            has_qp = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='quality_profiles'"
            ).fetchone()
            if has_qp:
                qp_cols = {
                    row["name"]
                    for row in conn.execute("PRAGMA table_info(quality_profiles)").fetchall()
                }
                summary_expr = "summary_json" if "summary_json" in qp_cols else "NULL AS summary_json"
                for row in conn.execute(
                    f"SELECT run_id, data_quality_index, {summary_expr} FROM quality_profiles"
                ).fetchall():
                    try:
                        summary_obj = json.loads(row["summary_json"] or "{}") if row["summary_json"] else {}
                    except (TypeError, ValueError):
                        summary_obj = {}
                    qp_map[row["run_id"]] = {
                        "dqi": float(row["data_quality_index"]),
                        "original_source_dqi": summary_obj.get("original_source_dqi"),
                        "dqi_degradation": summary_obj.get("dqi_degradation"),
                    }

        if df.empty:
            return df

        df["canonical_dataset"] = [
            _resolve_canonical_dataset(ds, source_system=ss)
            for ds, ss in zip(df["dataset_name"], df["source_system"])
        ]
        if target_dataset is not None:
            df = df[df["canonical_dataset"] == target_dataset].copy()
            if df.empty:
                return df

        # Calculate loss metrics
        df["missing"] = (df["expected"] - df["persisted"]).clip(lower=0)
        df["loss_rate_pct"] = (
            (df["missing"] / df["expected"].replace(0, 1)) * 100.0
        ).round(2)
        proxy_dqi = (100.0 - df["loss_rate_pct"]).clip(lower=0.0).round(2)
        df["dqi_approx"] = [
            round(qp_map[rid]["dqi"], 2) if rid in qp_map else float(px)
            for rid, px in zip(df["run_id"], proxy_dqi)
        ]
        df["dqi_source"] = [
            "QUALITY_PROFILE" if rid in qp_map else "DQI_PROXY"
            for rid in df["run_id"]
        ]

        orig_src_dqis: List[Optional[float]] = []
        dqi_degradations: List[Optional[float]] = []
        introduced_defects_list: List[Optional[int]] = []
        for rid, pipe_dqi, meta_raw in zip(df["run_id"], df["dqi_approx"], df["metadata_json"]):
            try:
                meta_obj = json.loads(meta_raw or "{}") if meta_raw else {}
            except (TypeError, ValueError):
                meta_obj = {}
            qp_entry = qp_map.get(rid, {})
            src_raw = qp_entry.get("original_source_dqi")
            if src_raw is None:
                src_raw = meta_obj.get("original_source_dqi")
            if src_raw is not None:
                src_val = round(float(src_raw), 2)
                deg_val = round(max(0.0, src_val - float(pipe_dqi)), 2)
            else:
                src_val = None
                deg_val = None
            orig_src_dqis.append(src_val)
            dqi_degradations.append(deg_val)
            introduced_defects_list.append(meta_obj.get("pipeline_introduced_defects_count"))

        df["original_source_dqi"] = orig_src_dqis
        df["dqi_degradation"] = dqi_degradations
        df["pipeline_introduced_defects_count"] = introduced_defects_list

        return df

    def get_run_details(self, run_id: str) -> Optional[Dict[str, Any]]:
        """Fetch detailed dictionary for a specific pipeline run."""
        return self.storage.get_run(run_id)

    def get_stage_breakdown(self, run_id: str) -> Dict[str, int]:
        """Fetch counts of records at each lifecycle stage for waterfall visualization."""
        with self.storage._get_connection() as conn:
            rows = conn.execute(
                """
                SELECT stage, COUNT(DISTINCT record_identifier) AS cnt
                FROM dataset_record_stage_ledger
                WHERE run_id = ?
                GROUP BY stage;
                """,
                (run_id,),
            ).fetchall()
            if not rows:
                rows = conn.execute(
                    """
                    SELECT stage, COUNT(DISTINCT record_id) AS cnt
                    FROM record_stage_ledger
                    WHERE run_id = ?
                    GROUP BY stage;
                    """,
                    (run_id,),
                ).fetchall()
        return {r["stage"]: r["cnt"] for r in rows}

    def get_quarantined_records(self, run_id: str) -> List[Dict[str, Any]]:
        """Fetch quarantined records for a run."""
        return self.storage.get_quarantined_records(run_id)

    # -----------------------------------------------------------------------
    # Controlled Experiments Benchmarking
    # -----------------------------------------------------------------------

    def get_reconciliation_benchmarks(self) -> Optional[pd.DataFrame]:
        """Load benchmark experiment results from data/reconciliation_experiment_results.csv."""
        csv_path = Path(__file__).resolve().parent.parent / "data" / "reconciliation_experiment_results.csv"
        if not csv_path.exists():
            return None
        try:
            return pd.read_csv(csv_path)
        except Exception:
            return None

    # -----------------------------------------------------------------------
    # Root Cause & Severity
    # -----------------------------------------------------------------------

    def diagnose_run(self, run_id: str) -> Optional[RootCauseReport]:
        """Execute deterministic root cause analysis on a specific run."""
        try:
            return self.root_cause_analyzer.analyze_run(run_id)
        except Exception:
            return None

    def evaluate_multi_run_severity(self, dataset_name: Optional[str] = None) -> Dict[str, Any]:
        """Compute severity classification and multi-run progression pattern across historical runs."""
        df = self.get_runs_dataframe(dataset_name=dataset_name)
        if df.empty:
            return {}

        # Filter completed runs and sort chronologically
        completed = df[df["status"].str.startswith("COMPLETED")].sort_values("start_time")
        if completed.empty:
            return {}

        snapshots: List[RunMetricSnapshot] = []
        for _, row in completed.iterrows():
            src_val = row.get("original_source_dqi")
            if pd.isna(src_val):
                src_val = None
            deg_val = row.get("dqi_degradation")
            if pd.isna(deg_val):
                deg_val = None
            def_val = row.get("pipeline_introduced_defects_count")
            if pd.isna(def_val):
                def_val = None
            else:
                def_val = int(def_val)
            snapshots.append(RunMetricSnapshot(
                run_id=row["run_id"],
                timestamp=row["start_time"],
                loss_rate_pct=float(row["loss_rate_pct"]),
                data_quality_index=float(row["dqi_approx"]),
                original_source_dqi=float(src_val) if src_val is not None else None,
                dqi_degradation=float(deg_val) if deg_val is not None else None,
                pipeline_introduced_defects_count=def_val,
                missing_records_count=int(row["missing"]),
            ))

        progression = self.severity_evaluator.analyze_progression(snapshots)
        current_severity = (
            self.severity_evaluator.classify_severity(
                snapshots[-1].loss_rate_pct,
                snapshots[-1].data_quality_index,
                original_source_dqi=snapshots[-1].original_source_dqi,
                pipeline_introduced_defects_count=snapshots[-1].pipeline_introduced_defects_count,
            )
            if snapshots else None
        )

        return {
            "current_severity": current_severity,
            "progression": progression,
            "snapshots": snapshots,
        }

    # -----------------------------------------------------------------------
    # Time-to-Threshold Forecasting
    # -----------------------------------------------------------------------

    def run_forecasting(
        self,
        horizon: int = 30,
        dataset_name: str = "canonical_hospital_directory",
    ) -> ThresholdForecast:
        """Execute Time-to-Threshold forecasting on historical pipeline runs for one dataset."""
        forecaster = TimeToThresholdForecaster(
            db_path=str(self.storage.db_path),
            horizon=horizon,
            dataset_name=dataset_name,
        )
        return forecaster.forecast(dataset_name=dataset_name)

    # -----------------------------------------------------------------------
    # Data Lineage & Downstream Impact
    # -----------------------------------------------------------------------

    def evaluate_lineage_impact(self, run_id: str) -> DownstreamImpactAssessment:
        """Evaluate downstream impact blast radius for a specific pipeline execution."""
        return self.impact_assessor.evaluate_from_storage_run(run_id, self.storage)

    def get_lineage_graph(self, dataset_name: str = "canonical_hospital_directory") -> GovernmentDataLineageGraph:
        """Retrieve the isolated lineage DAG for a specific canonical dataset."""
        return registry_get_lineage_graph(dataset_name)

    def get_lineage_mermaid(self, dataset_name: str = "canonical_hospital_directory") -> str:
        """Get GitHub / UI compatible Mermaid diagram of the dataset's lineage DAG."""
        return self.get_lineage_graph(dataset_name).to_mermaid()

    def trace_attribute(
        self,
        attribute_name: str,
        dataset_name: str = "canonical_hospital_directory",
    ) -> Dict[str, Any]:
        """Trace lineage and blast radius for a specific canonical attribute in one dataset."""
        return self.get_lineage_graph(dataset_name).trace_attribute_lineage(attribute_name)
