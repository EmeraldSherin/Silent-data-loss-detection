"""
Unified Command-Line Interface (CLI) for Silent Data Pipeline Failure Detection
and Time-to-Threshold Impact Forecasting for Government Data Interoperability.

Commands:
  status        Display generic lakehouse records grouped by dataset.
  run           Execute a controlled experiment on any registered dataset.
  transfer      Transfer one registered dataset to the destination database.
  diagnose      Run deterministic root-cause diagnosis on a pipeline run.
  forecast      Forecast time-to-threshold for a selected dataset.
  lineage       Evaluate downstream impact or trace attribute lineage.
  demo          Run the same controlled experiment on one or all four datasets.

IMPORTANT:
  - `run` and `demo` are research simulations and use the isolated experiment
    database by default. They must not be pointed at the production database.
  - `transfer` is the production write command. Matching dataset/record IDs are
    upserted; committed writes have no automatic rollback.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
from typing import Any, Dict, Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import urlopen

# Ensure project root is in path.
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))



SUPPORTED_TRANSFER_DATASETS = (
    "canonical_hospital_directory",
    "aadhaar_enrolment",
    "aadhaar_demographic",
    "commodity_stock",
)


def _destination_health_url(destination_api_url: str) -> str:
    """Build the receiver health URL using the configured receiver host/port."""
    parsed = urlsplit(destination_api_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            "DATA_PIPELINE_DESTINATION_API_URL must be an absolute HTTP(S) URL."
        )
    return urlunsplit((parsed.scheme, parsed.netloc, "/health", "", ""))


def _read_destination_health(destination_api_url: str) -> Dict[str, Any]:
    """Read receiver health and active database configuration without writing."""
    health_url = _destination_health_url(destination_api_url)
    try:
        with urlopen(health_url, timeout=10) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Could not verify destination receiver at {health_url}: {exc}"
        ) from exc

    if not isinstance(payload, dict):
        raise RuntimeError("Destination receiver returned an invalid health response.")
    return payload


def _print_transfer_result(result: Dict[str, Any]) -> None:
    """Print the coordinator reconciliation result using its actual field names."""
    print("\nTRANSFER AND RECONCILIATION RESULT")
    print("=" * 72)

    fields = (
        ("Run ID", "run_id"),
        ("Dataset", "dataset_name"),
        ("Source system", "source_system"),
        ("Manifest records", "manifest_expected_records"),
        ("Selected expected", "selected_expected_records"),
        ("Inventory rows", "inventory_row_count"),
        ("Unique expected IDs", "expected_count"),
        ("Extracted", "extracted_count"),
        ("Transformed", "transformed_count"),
        ("Validated", "validated_count"),
        ("Rejected", "rejected_count"),
        ("Sent", "sent_count"),
        ("Received", "received_count"),
        ("Persisted (API)", "persisted_count"),
        ("Persisted (ledger)", "ledger_persisted_count"),
        ("Failed", "failed_count"),
        ("Missing", "missing_count"),
        ("Unexpected", "unexpected_count"),
        ("Duplicate source IDs", "duplicate_count"),
        ("Partial transfer", "is_partial_transfer"),
        ("Discrepancy detected", "discrepancy_detected"),
    )

    for label, key in fields:
        print(f"{label:<25}: {result.get(key, 'N/A')}")

    quality = result.get("quality_profile") or {}
    print("\nPOST-TRANSFER DATA QUALITY")
    print("-" * 72)
    print(f"{'Profile status':<25}: {quality.get('status', 'NOT AVAILABLE')}")
    print(
        f"{'Records evaluated':<25}: "
        f"{quality.get('evaluated_records_count', 'N/A')}"
    )
    print(
        f"{'Volume completeness %':<25}: "
        f"{quality.get('volume_completeness_pct', 'N/A')}"
    )
    print(
        f"{'Data quality index':<25}: "
        f"{quality.get('data_quality_index', 'N/A')}"
    )
    print(
        f"{'Overall quality status':<25}: "
        f"{quality.get('overall_status', 'N/A')}"
    )
    if quality.get("error"):
        print(f"{'Profile error':<25}: {quality['error']}")

    print("=" * 72)



def cmd_status(args: argparse.Namespace) -> int:
    """Display generic destination records, dataset counts, runs and quarantine."""
    from destination.storage import SQLiteDestinationStorage

    db_arg = getattr(args, "database", None)
    storage = SQLiteDestinationStorage(db_path=db_arg) if db_arg else SQLiteDestinationStorage()
    with storage._get_connection() as conn:
        run_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM pipeline_runs GROUP BY status"
        ).fetchall()
        dataset_rows = conn.execute(
            "SELECT dataset_name, COUNT(*) AS cnt FROM destination_records "
            "GROUP BY dataset_name ORDER BY dataset_name"
        ).fetchall()
        quarantine_count = conn.execute(
            "SELECT COUNT(*) AS cnt FROM quarantined_records"
        ).fetchone()["cnt"]
        legacy_count = conn.execute(
            "SELECT COUNT(*) AS cnt FROM destination_hospitals"
        ).fetchone()["cnt"]

    print("\n" + "=" * 72)
    print("GOVERNMENT DATA INTEROPERABILITY PIPELINE — SYSTEM STATUS")
    print("=" * 72)
    print(f"Destination Database : {storage.db_path}")
    print(f"Total Execution Runs : {sum(int(r['cnt']) for r in run_rows):,}")
    for row in run_rows:
        print(f"  {row['status']:<30}: {row['cnt']:>10,}")
    print(f"Generic Persisted Records : {sum(int(r['cnt']) for r in dataset_rows):,}")
    print("Records by Dataset:")
    for row in dataset_rows:
        print(f"  {row['dataset_name']:<34}: {row['cnt']:>12,}")
    print(f"Quarantined Records       : {quarantine_count:,}")
    print(f"Legacy Hospital Rows      : {legacy_count:,} (separate legacy table)")
    print("=" * 72)
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    """Run a stage-aware controlled failure experiment for any registered dataset."""
    from destination.storage import SQLiteDestinationStorage, get_default_database_path
    from experiments.failure_injector import FailureMode
    from experiments.run_experiment import run_single_experiment
    from interoperability.api import connectors
    from interoperability.mapping import normalize_dataset_name

    dataset_arg = getattr(args, "dataset", None) or "canonical_hospital_directory"
    db_arg = getattr(args, "database", None)
    loss_pct = float(getattr(args, "loss_pct", 0.0) or 0.0)
    sample_size = int(getattr(args, "sample_size", 500) or 0)

    if sample_size <= 0 or not 0 <= loss_pct <= 100:
        print("Error: sample size must be positive and loss percentage must be 0-100.")
        return 1
    try:
        mode = FailureMode[str(args.mode).upper()]
    except KeyError:
        print(f"Error: unknown failure mode '{args.mode}'.")
        return 1

    connector = connectors.get(dataset_arg)
    if connector is None:
        print(f"Error: no source connector registered for '{dataset_arg}'.")
        return 1

    try:
        storage = None
        if db_arg:
            requested = Path(db_arg).expanduser().resolve()
            production = get_default_database_path().resolve()
            if requested == production:
                raise RuntimeError("Controlled experiments cannot use the production database.")
            storage = SQLiteDestinationStorage(db_path=requested)

        manifest = connector.get_manifest()
        records = connector.extract_records(limit=sample_size, offset=0)
        if not records:
            raise RuntimeError(f"No source records available for {dataset_arg}.")

        canonical_dataset = normalize_dataset_name(dataset_arg)
        result = run_single_experiment(
            experiment_id=getattr(args, "run_id", None),
            records_pool=records,
            mode=mode,
            loss_percentage=loss_pct,
            target_district=getattr(args, "district", None),
            target_state=getattr(args, "state", None),
            target_fields=getattr(args, "target_fields", None),
            storage=storage,
            scenario_id=getattr(args, "scenario_id", None) or mode.name,
            seed=getattr(args, "seed", None),
            dataset_name=canonical_dataset,
            source_system=connector.identify_source(),
            manifest_expected_records=manifest.expected_records,
        )

        print("\nCONTROLLED EXPERIMENT RESULT")
        print("=" * 72)
        for label, key in (
            ("Run ID", "run_id"), ("Dataset", "dataset_name"), ("Mode", "mode"),
            ("Expected", "expected_records"), ("Extracted", "extracted_records"),
            ("Transformed", "transformed_records"), ("Validated", "validated_records"),
            ("Quarantined", "quarantined_records"), ("Persisted", "persisted_records"),
            ("Detected missing", "detected_missing_count"),
            ("Silent loss rate %", "record_loss_rate_pct"),
            ("Source DQI", "original_source_dqi"), ("Pipeline DQI", "current_pipeline_dqi"),
            ("Anomaly status", "anomaly_status"), ("Anomaly score", "anomaly_score"),
            ("Root cause", "rca_primary_cause"), ("Detection F1", "f1_score"),
            ("Database", "database_path"),
        ):
            print(f"{label:<23}: {result.get(key, 'N/A')}")
        print("=" * 72)
        return 0
    except Exception as exc:
        print(f"[EXPERIMENT ERROR] {exc}")
        return 1

def cmd_transfer(args: argparse.Namespace) -> int:
    """
    Execute the generic dataset transfer through the existing TransferCoordinator.

    The CLI and destination receiver must resolve to the same production DB.
    This command deliberately requires both a command-line confirmation flag
    and a typed dataset confirmation before it performs a production write.
    """
    from destination.storage import (
        SQLiteDestinationStorage, get_database_path,
        get_default_database_path, is_test_mode,
    )

    if args.dataset not in SUPPORTED_TRANSFER_DATASETS:
        print(f"Error: Unsupported dataset '{args.dataset}'.")
        return 1

    if args.batch_size <= 0:
        print("Error: --batch-size must be greater than zero.")
        return 1

    if args.max_records is not None and args.max_records <= 0:
        print("Error: --max-records must be greater than zero.")
        return 1

    if not args.confirm_production_write:
        print(
            "\nProduction transfer not started.\n"
            "This command writes to the production database and may update "
            "existing records with matching dataset/record identifiers. "
            "There is no automatic rollback after a committed write.\n"
            "Rerun with --confirm-production-write only after reviewing the pre-flight."
        )
        return 1

    try:
        # Validate the CLI process's database configuration before creating
        # a storage instance or starting a transfer.
        if is_test_mode():
            raise RuntimeError(
                "DATA_PIPELINE_TEST_MODE is enabled. Production transfer blocked."
            )

        active_db = get_database_path().resolve()
        production_db = get_default_database_path().resolve()

        if active_db != production_db:
            raise RuntimeError(
                "The CLI is not configured for the production database.\n"
                f"Active database: {active_db}\n"
                f"Expected database: {production_db}"
            )

        # Read the source connector registry used by the existing source API.
        from interoperability.api import connectors
        from interoperability.transfer import TransferCoordinator

        connector = connectors.get(args.dataset)
        if connector is None:
            raise RuntimeError(
                f"No source connector is registered for '{args.dataset}'. "
                f"Available: {', '.join(connectors.keys())}"
            )

        # Verify the destination receiver is online and points to the exact
        # same production database before the coordinator creates a run.
        destination_api_url = os.environ.get(
            "DATA_PIPELINE_DESTINATION_API_URL",
            "http://127.0.0.1:8001/destination/v1/receive-batch",
        )
        receiver_health = _read_destination_health(destination_api_url)

        if receiver_health.get("status") != "healthy":
            raise RuntimeError(
                f"Destination receiver is not healthy: "
                f"{receiver_health.get('status', 'unknown')}"
            )

        receiver_db_value = receiver_health.get("database_file")
        if not receiver_db_value:
            raise RuntimeError(
                "Destination health response does not include database_file. "
                "Cannot verify that the receiver uses the production database."
            )

        receiver_db = Path(receiver_db_value).resolve()
        if receiver_db != active_db:
            raise RuntimeError(
                "Database mismatch. Transfer blocked before any records are sent.\n"
                f"CLI database: {active_db}\n"
                f"Receiver database: {receiver_db}"
            )

        if receiver_health.get("is_test_database") is not False:
            raise RuntimeError(
                "Destination receiver did not confirm production database mode."
            )

        # Read manifest before asking for the final typed confirmation.
        manifest = connector.get_manifest()

        print("\n" + "=" * 72)
        print("PRODUCTION TRANSFER PRE-FLIGHT")
        print("=" * 72)
        print(f"Dataset             : {args.dataset}")
        print(f"Source system       : {connector.identify_source()}")
        print(f"Source file         : {connector.file_path}")
        print(f"Manifest row count  : {manifest.expected_records:,}")
        print(f"Unique source IDs   : {manifest.unique_record_ids:,}")
        print(f"CLI database        : {active_db}")
        print(f"Receiver database   : {receiver_db}")
        print(f"Batch size          : {args.batch_size:,}")
        print(
            f"Transfer scope      : "
            f"{args.max_records:,} records"
            if args.max_records is not None
            else "Transfer scope      : FULL DATASET"
        )
        print(f"Run ID              : {args.run_id or 'Auto-generated'}")
        print("=" * 72)
        print(
            "WARNING: This is a real production write. Existing records with "
            "matching dataset/record identifiers may be updated."
        )
        confirmation = input(
            f"Type the exact dataset name '{args.dataset}' to continue: "
        ).strip()

        if confirmation != args.dataset:
            print("Confirmation did not match. No transfer was started.")
            return 1

        # Instantiate storage only after all read-only pre-flight checks and
        # explicit confirmation have succeeded.
        storage = SQLiteDestinationStorage(db_path=active_db)

        coordinator = TransferCoordinator(
            source_connector=connector,
            destination_storage=storage,
            destination_api_url=destination_api_url,
        )

        print("\n[*] Starting generic source-to-destination transfer...")
        result = coordinator.execute_transfer(
            dataset_name=args.dataset,
            run_id=args.run_id,
            batch_size=args.batch_size,
            max_records=args.max_records,
        )

        _print_transfer_result(result)

        if result.get("discrepancy_detected"):
            print(
                "\n[WARNING] Transfer finished with discrepancies. "
                "Inspect the run and reconciliation details before retrying."
            )
            return 2

        print("\n[SUCCESS] Transfer and reconciliation completed without discrepancies.")
        return 0

    except Exception as exc:
        print(f"\n[TRANSFER ERROR] {exc}")
        return 1


def cmd_diagnose(args: argparse.Namespace) -> int:
    """Run deterministic root cause analysis on a pipeline run."""
    run_id = args.run_id
    from destination.storage import SQLiteDestinationStorage
    from failure_detector.root_cause import DeterministicRootCauseAnalyzer
    db_arg = getattr(args, "database", None)
    storage = SQLiteDestinationStorage(db_path=db_arg) if db_arg else SQLiteDestinationStorage()
    analyzer = DeterministicRootCauseAnalyzer(storage=storage)

    try:
        report = analyzer.analyze_run(run_id)
    except Exception as exc:
        print(f"Error diagnosing run '{run_id}': {exc}")
        return 1

    primary = report.primary_cause
    print("\n" + "=" * 70)
    print(f"ROOT CAUSE DIAGNOSIS — RUN: {run_id}")
    print("=" * 70)
    print(f"Primary Cause Code : {primary.cause_code}")
    print(f"Stage Origin       : {primary.stage_origin}")
    print(f"Confidence Level   : {primary.confidence.value}")
    print(
        "Silent Failure     : "
        f"{'YES (Undetected by standard error logs)' if report.is_silent_failure else 'NO'}"
    )
    print(f"Diagnostic Summary : {primary.evidence_summary}")
    print("Remediations       :")
    for remediation in primary.suggested_remediations:
        print(f"  • {remediation}")
    print("=" * 70 + "\n")
    return 0


def cmd_forecast(args: argparse.Namespace) -> int:
    """Execute time-to-threshold forecasting on historical runs."""
    from destination.storage import get_database_path
    from failure_detector.forecasting import TimeToThresholdForecaster
    db_arg = getattr(args, "database", None)
    db_path = db_arg or str(get_database_path())
    dataset_arg = getattr(args, "dataset", None) or "canonical_hospital_directory"
    horizon_arg = int(getattr(args, "horizon", 30) or 30)
    result = TimeToThresholdForecaster(db_path=db_path, dataset_name=dataset_arg, horizon=horizon_arg).forecast()

    print("\n" + "=" * 70)
    print("TIME-TO-THRESHOLD FORECAST REPORT (Phase 6 Engine)")
    print("=" * 70)
    print(f"Forecaster Status    : {result.status.value}")
    print(f"Historical Runs Used : {result.series_length}")
    print(
        "Winning Model        : "
        f"{result.winning_model.value if result.winning_model else 'N/A'}"
    )

    if result.baseline_eval and result.primary_eval:
        print(
            f"Linear Baseline RMSE : {result.baseline_eval.rmse:.4f} "
            f"(MAE: {result.baseline_eval.mae:.4f})"
        )
        print(
            f"Holt Smoothing RMSE  : {result.primary_eval.rmse:.4f} "
            f"(MAE: {result.primary_eval.mae:.4f})"
        )

    print("\nThreshold Breach Countdown:")
    for estimate in result.threshold_estimates:
        if estimate.already_breached:
            status_text = "ALREADY BREACHED"
        elif estimate.within_horizon:
            status_text = f"~{estimate.estimated_runs_to_breach} runs from now"
        else:
            status_text = f"SAFE (Not breached within {horizon_arg} runs)"
        print(
            f"  • {estimate.threshold_name:<10} "
            f"({estimate.threshold_value:>4.1f}%) : {status_text}"
        )

    print(f"\nExecutive Narrative:\n  {result.narrative}")
    print("=" * 70 + "\n")
    return 0


def cmd_lineage(args: argparse.Namespace) -> int:
    """Evaluate lineage blast radius or trace attribute dependencies."""
    from failure_detector.lineage import DownstreamImpactAssessor, build_default_lineage_graph
    from failure_detector.lineage_registry import get_lineage_graph
    from destination.storage import SQLiteDestinationStorage
    dataset_arg = getattr(args, "dataset", None)
    graph = get_lineage_graph(dataset_arg) if dataset_arg else build_default_lineage_graph()
    assessor = DownstreamImpactAssessor(graph=graph)

    attr_arg = getattr(args, "attr", None)
    if attr_arg:
        attribute = attr_arg.lower()
        try:
            trace = graph.trace_attribute_lineage(attribute)
            print("\n" + "=" * 70)
            print(f"ATTRIBUTE LINEAGE TRACE: {attribute.upper()}")
            print("=" * 70)
            print(f"Canonical Field  : {trace['canonical_field']}")
            print(f"Source Origin    : {', '.join(trace['upstream_source_fields'])}")
            print(
                "Stages Traversed : "
                f"{' -> '.join(trace['upstream_pipeline_stages'])}"
            )
            print("\nDependent Downstream Agencies:")
            for consumer in trace["downstream_consumers"]:
                requirement = "REQUIRED" if consumer["is_required"] else "OPTIONAL"
                print(
                    f"  • [{consumer['criticality']:<8}] "
                    f"{consumer['name']} ({requirement})"
                )
            print("=" * 70 + "\n")
        except KeyError as exc:
            print(f"Error: {exc}")
            return 1
        return 0

    run_id_arg = getattr(args, "run_id", None)
    if run_id_arg:
        db_arg = getattr(args, "database", None)
        storage = SQLiteDestinationStorage(db_path=db_arg) if db_arg else SQLiteDestinationStorage()
        try:
            assessment = assessor.evaluate_from_storage_run(run_id_arg, storage)
            print("\n" + "=" * 70)
            print(f"DOWNSTREAM BLAST RADIUS ASSESSMENT — RUN: {run_id_arg}")
            print("=" * 70)
            print(
                f"Overall Blast Radius : "
                f"{assessment.overall_blast_radius_pct:.1f}% "
                "of government consumers affected"
            )
            print(f"Highest Severity     : {assessment.highest_impact_level.value}")
            print(
                f"Records Dropped      : {assessment.dropped_records_count:,} "
                f"({assessment.record_loss_percentage:.2f}%)"
            )
            print(f"Quarantined Records  : {assessment.quarantined_records_count:,}")
            print("\nAgency Operational Impacts:")
            for consumer in assessment.consumer_impacts:
                print(f"  [{consumer.impact_level.value:<8}] {consumer.consumer_name}")
                print(f"             Consequence: {consumer.operational_consequence}")
                print(f"             Mitigation : {consumer.mitigation_action}")
            print("=" * 70 + "\n")
        except Exception as exc:
            print(f"Error evaluating blast radius: {exc}")
            return 1
        return 0

    print("Please specify either --attr <canonical_field> or --run-id <run_id>.")
    return 1



def cmd_demo(args: argparse.Namespace) -> int:
    """Run one controlled scenario against one or all registered datasets."""
    datasets = [args.dataset] if args.dataset else list(SUPPORTED_TRANSFER_DATASETS)
    failures = []
    for dataset in datasets:
        print(f"\n===== DEMO: {dataset} =====")
        run_args = argparse.Namespace(
            dataset=dataset, sample_size=args.sample_size, mode=args.mode,
            loss_pct=args.loss_pct, district=args.district, state=args.state,
            target_fields=args.target_fields, scenario_id=args.scenario_id,
            seed=args.seed, run_id=None, database=args.database,
        )
        if cmd_run(run_args) != 0:
            failures.append(dataset)
    if failures:
        print("Demo failed for: " + ", ".join(failures))
        return 1
    print("\nDemo completed for all selected datasets.")
    print("Forecasting still requires sufficient historical runs per dataset.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cli.py",
        description="Unified four-dataset interoperability and failure-analysis CLI.",
    )
    subs = parser.add_subparsers(dest="command", required=True)

    def add_db(p):
        p.add_argument("--database", default=None, help="Optional SQLite database path.")

    def add_run_options(p, dataset_required=True):
        if dataset_required:
            p.add_argument("--dataset", required=True, choices=SUPPORTED_TRANSFER_DATASETS)
        p.add_argument("--sample-size", type=int, default=500)
        p.add_argument(
            "--mode",
            choices=("CLEAN", "TRUNCATION_LOSS", "GEOGRAPHIC_DROPOUT",
                     "ATTRIBUTE_NULLIFICATION", "TRANSFORMATION_MAPPING_LOSS",
                     "SCHEMA_VIOLATION", "DUPLICATE_INJECTION",
                     "NETWORK_TRANSPORT_LOSS", "DUPLICATE_AND_TRANSPORT_LOSS",
                     "PARTIAL_PERSISTENCE"),
            default="CLEAN",
        )
        p.add_argument("--loss-pct", type=float, default=0.0)
        p.add_argument("--district", default=None)
        p.add_argument("--state", default=None)
        p.add_argument("--target-fields", nargs="+", default=None)
        p.add_argument("--scenario-id", default=None)
        p.add_argument("--seed", type=int, default=None)
        p.add_argument("--run-id", default=None)
        add_db(p)

    p = subs.add_parser("status", help="Show generic record counts by dataset.")
    add_db(p)

    p = subs.add_parser("run", help="Run controlled failure experiment on one dataset.")
    add_run_options(p, True)

    p = subs.add_parser("transfer", help="Transfer one registered dataset to destination.")
    p.add_argument("--dataset", required=True, choices=SUPPORTED_TRANSFER_DATASETS)
    p.add_argument("--batch-size", type=int, default=1000)
    p.add_argument("--max-records", type=int, default=None)
    p.add_argument("--run-id", default=None)
    p.add_argument("--confirm-production-write", action="store_true")

    p = subs.add_parser("diagnose", help="Diagnose a pipeline run.")
    p.add_argument("--run-id", required=True)
    add_db(p)

    p = subs.add_parser("forecast", help="Forecast threshold breach for a dataset.")
    p.add_argument("--horizon", type=int, default=30)
    p.add_argument("--dataset", choices=SUPPORTED_TRANSFER_DATASETS, default=None)
    add_db(p)

    p = subs.add_parser("lineage", help="Trace an attribute or assess a run's downstream impact.")
    p.add_argument("--run-id", default=None)
    p.add_argument("--attr", default=None)
    p.add_argument("--dataset", choices=SUPPORTED_TRANSFER_DATASETS, default=None)
    add_db(p)

    p = subs.add_parser("demo", help="Run the same experiment on one or all four datasets.")
    add_run_options(p, False)
    p.set_defaults(mode="TRUNCATION_LOSS", loss_pct=5.0)
    p.add_argument("--dataset", choices=SUPPORTED_TRANSFER_DATASETS, default=None)

    return parser

def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    handlers = {
        "status": cmd_status,
        "run": cmd_run,
        "transfer": cmd_transfer,
        "diagnose": cmd_diagnose,
        "forecast": cmd_forecast,
        "lineage": cmd_lineage,
        "demo": cmd_demo,
    }

    handler = handlers.get(args.command)
    if handler is None:
        parser.print_help()
        raise SystemExit(1)

    raise SystemExit(handler(args))


if __name__ == "__main__":
    main()
