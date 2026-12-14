
"""
Data_pipeline-failure/destination/storage.py
Generic Destination Storage Engine for Government Data Interoperability.

Supports:
- Hospital directory
- Aadhaar enrolment
- Aadhaar demographic
- Commodity stock

Uses a generic JSON-based destination table so new datasets can
be integrated without creating a new destination table each time.

Existing hospital tables and historical records are preserved.
"""

from abc import ABC, abstractmethod
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Dict, List, Optional, Set, Tuple, Union
import logging

from interoperability.schemas import SourceManifest, QuarantinedRecord

logger = logging.getLogger("destination.storage")

ENV_DB_PATH = "DATA_PIPELINE_DB_PATH"
ENV_TEST_MODE = "DATA_PIPELINE_TEST_MODE"


def get_default_database_path() -> Path:
    """Return the absolute path to the default production destination lakehouse database."""
    project_dir = Path(__file__).resolve().parent.parent
    return (project_dir / "data" / "destination_lakehouse.db").resolve()


def is_test_mode() -> bool:
    """Check if test mode is explicitly enabled via environment variable."""
    val = os.environ.get(ENV_TEST_MODE, "").strip().lower()
    return val in ("1", "true", "yes", "test", "testing")


def is_test_database(db_path: Optional[Union[Path, str]] = None) -> bool:
    """Check if the given or active database path is an isolated test database (not production)."""
    if db_path is None:
        target = get_database_path().resolve()
    else:
        target = Path(db_path).resolve()
    return target != get_default_database_path()


def get_database_path() -> Path:
    """
    Centralized database path configuration mechanism.

    Requirements:
    - If DATA_PIPELINE_DB_PATH is set in os.environ:
      - Resolves relative paths consistently against project root.
      - Resolves to an absolute Path.
      - Ensures parent directory is created.
      - If test mode is enabled (DATA_PIPELINE_TEST_MODE=1) and the path resolves to production,
        raises RuntimeError to prevent accidental production database modification.
      - Returns the resolved Path.
    - If DATA_PIPELINE_DB_PATH is NOT set:
      - If test mode is enabled (DATA_PIPELINE_TEST_MODE=1), raises RuntimeError to prevent
        silent fallback to production database.
      - Otherwise, returns the default production database path (destination_lakehouse.db).
    """
    custom_path_raw = os.environ.get(ENV_DB_PATH, "").strip()

    if custom_path_raw:
        candidate = Path(custom_path_raw)
        if not candidate.is_absolute():
            project_dir = Path(__file__).resolve().parent.parent
            resolved = (project_dir / candidate).resolve()
        else:
            resolved = candidate.resolve()

        if is_test_mode() and resolved == get_default_database_path():
            raise RuntimeError(
                f"Test mode is active ({ENV_TEST_MODE}=1) but resolved database path points to "
                f"production database: {resolved}. Access blocked to prevent accidental modification."
            )

        resolved.parent.mkdir(parents=True, exist_ok=True)
        return resolved

    # Fallback when env var is absent:
    if is_test_mode():
        raise RuntimeError(
            f"Test mode is active ({ENV_TEST_MODE}=1) but {ENV_DB_PATH} is not set. "
            f"Silent fallback to production database ({get_default_database_path()}) is blocked."
        )

    default_path = get_default_database_path()
    default_path.parent.mkdir(parents=True, exist_ok=True)
    return default_path


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json_safe(value: Any) -> Any:
    """Convert values into JSON-safe Python values."""
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")

    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass

    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}

    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]

    if isinstance(value, float):
        import math
        if not math.isfinite(value):
            return None

    return value


def _record_identifier(record: Dict[str, Any]) -> str:
    """Extract a stable identifier from a canonical record."""
    for field in ("record_id", "source_record_id", "source_row_number"):
        value = record.get(field)

        if value is not None and str(value).strip():
            return str(value).strip()

    raise ValueError(
        "Record has no identifier. Expected record_id, "
        "source_record_id or source_row_number."
    )


class BaseDestinationStorage(ABC):

    @abstractmethod
    def init_db(self) -> None:
        pass

    @abstractmethod
    def create_run(
        self,
        run_id: str,
        source_system: str,
        expected_records_count: int = 0,
        metadata: Optional[Dict[str, Any]] = None,
        dataset_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        pass

    @abstractmethod
    def update_run(self, run_id: str, **kwargs: Any) -> None:
        pass

    @abstractmethod
    def save_manifest(self, run_id: str, manifest: SourceManifest) -> None:
        pass

    @abstractmethod
    def persist_records_batch(
        self,
        run_id: str,
        records: List[Dict[str, Any]],
        dataset_name: str = "canonical_hospital_directory",
    ) -> Tuple[List[str], List[Dict[str, Any]]]:
        pass

    @abstractmethod
    def record_stage_events(
        self,
        run_id: str,
        record_ids: List[Any],
        stage: str,
        status: str,
        dataset_name: str = "canonical_hospital_directory",
    ) -> None:
        pass

    @abstractmethod
    def save_quarantined_records(
        self,
        run_id: str,
        quarantined: List[QuarantinedRecord],
    ) -> None:
        pass

    @abstractmethod
    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        pass

    @abstractmethod
    def get_persisted_record_ids_for_run(
        self,
        run_id: str,
        dataset_name: str = "canonical_hospital_directory",
    ) -> Set[str]:
        pass

    @abstractmethod
    def get_quarantined_records(self, run_id: str) -> List[Dict[str, Any]]:
        pass


class SQLiteDestinationStorage(BaseDestinationStorage):

    def __init__(self, db_path: Optional[Union[Path, str]] = None):

        if db_path is None:
            self.db_path = get_database_path()
        else:
            p = Path(db_path)
            if not p.is_absolute():
                project_dir = Path(__file__).resolve().parent.parent
                p = (project_dir / p).resolve()
            else:
                p = p.resolve()

            if is_test_mode() and p == get_default_database_path():
                raise RuntimeError(
                    f"Test mode is active ({ENV_TEST_MODE}=1) but supplied database path matches "
                    f"production database: {p}. Silent fallback to production is forbidden."
                )
            self.db_path = p

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_db()
        logger.info(
            "SQLiteDestinationStorage active at: %s (test_db=%s)",
            self.db_path,
            is_test_database(self.db_path),
        )

    def _get_connection(self) -> sqlite3.Connection:

        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA journal_mode = WAL;")

        return conn

    
    def init_db(self) -> None:
        """Create the base database schema, migrate existing databases,
        and initialize generic destination storage.
        """

        with self._get_connection() as conn:

            # 1. Create base tables first.
            # This ensures a completely fresh database can initialize.

            conn.executescript("""
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    source_system TEXT NOT NULL,
                    status TEXT NOT NULL,
                    start_time TEXT NOT NULL,
                end_time TEXT,
                expected_records_count INTEGER DEFAULT 0,
                extracted_count INTEGER DEFAULT 0,
                transformed_count INTEGER DEFAULT 0,
                validated_count INTEGER DEFAULT 0,
                sent_count INTEGER DEFAULT 0,
                received_count INTEGER DEFAULT 0,
                persisted_count INTEGER DEFAULT 0,
                rejected_count INTEGER DEFAULT 0,
                failed_count INTEGER DEFAULT 0,
                metadata_json TEXT,
                dataset_name TEXT
            );

            CREATE TABLE IF NOT EXISTS transfer_manifests (
                manifest_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                source_system TEXT NOT NULL,
                dataset_name TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                expected_records INTEGER NOT NULL,
                unique_record_ids INTEGER NOT NULL,
                sha256_checksum TEXT,
                columns_json TEXT,
                created_at TEXT NOT NULL,
                FOREIGN KEY (run_id)
                    REFERENCES pipeline_runs(run_id)
                    ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS destination_hospitals (
                record_id INTEGER PRIMARY KEY,
                source_system TEXT NOT NULL,
                entity_type TEXT NOT NULL,
                entity_name TEXT NOT NULL,
                state TEXT NOT NULL,
                district TEXT,
                subdistrict TEXT,
                category TEXT,
                care_type TEXT,
                coordinates TEXT,
                pincode REAL,
                beds REAL,
                doctors REAL,
                emergency_service TEXT,
                schema_version TEXT,
                last_updated_run_id TEXT NOT NULL,
                persisted_at TEXT NOT NULL,
                FOREIGN KEY (last_updated_run_id)
                    REFERENCES pipeline_runs(run_id)
            );

            CREATE TABLE IF NOT EXISTS record_stage_ledger (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                record_id INTEGER NOT NULL,
                stage TEXT NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT,
                timestamp TEXT NOT NULL,
                UNIQUE(run_id, record_id, stage),
                FOREIGN KEY (run_id)
                    REFERENCES pipeline_runs(run_id)
                    ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS quarantined_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                record_identifier TEXT,
                raw_record_json TEXT NOT NULL,
                error_type TEXT NOT NULL,
                error_message TEXT NOT NULL,
                stage TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                FOREIGN KEY (run_id)
                    REFERENCES pipeline_runs(run_id)
                    ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS reconciliation_ledger (
                run_id TEXT PRIMARY KEY,
                reconciled_at TEXT NOT NULL,
                expected_count INTEGER,
                sent_count INTEGER,
                received_count INTEGER,
                persisted_count INTEGER,
                missing_count INTEGER,
                unexpected_count INTEGER,
                duplicate_count INTEGER,
                missing_ids_sample TEXT,
                discrepancy_detected INTEGER,
                reconciliation_json TEXT,
                FOREIGN KEY (run_id)
                    REFERENCES pipeline_runs(run_id)
                    ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_ledger_run_stage
                ON record_stage_ledger(run_id, stage);

            CREATE INDEX IF NOT EXISTS idx_hosp_last_run
                ON destination_hospitals(last_updated_run_id);
        """)

        # 2. Migrate older databases safely.
        columns = {
            row["name"]
            for row in conn.execute(
                "PRAGMA table_info(pipeline_runs)"
            ).fetchall()
        }

        if "dataset_name" not in columns:
            conn.execute(
                "ALTER TABLE pipeline_runs ADD COLUMN dataset_name TEXT"
            )

        # 3. Create generic destination storage.
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS destination_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dataset_name TEXT NOT NULL,
                record_identifier TEXT NOT NULL,
                source_system TEXT,
                entity_type TEXT,
                record_json TEXT NOT NULL,
                last_updated_run_id TEXT NOT NULL,
                persisted_at TEXT NOT NULL,
                UNIQUE(dataset_name, record_identifier),
                FOREIGN KEY (last_updated_run_id)
                    REFERENCES pipeline_runs(run_id)
            );

            CREATE TABLE IF NOT EXISTS dataset_record_stage_ledger (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                dataset_name TEXT NOT NULL,
                record_identifier TEXT NOT NULL,
                stage TEXT NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT,
                timestamp TEXT NOT NULL,
                UNIQUE(
                    run_id,
                    dataset_name,
                    record_identifier,
                    stage
                ),
                FOREIGN KEY (run_id)
                    REFERENCES pipeline_runs(run_id)
                    ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_destination_dataset
                ON destination_records(dataset_name);

            CREATE INDEX IF NOT EXISTS idx_destination_run
                ON destination_records(last_updated_run_id);

            CREATE INDEX IF NOT EXISTS idx_dataset_ledger_run_stage
                ON dataset_record_stage_ledger(
                    run_id,
                    dataset_name,
                    stage
                );
        """)

        """Create generic tables and safely migrate existing run metadata."""

        with self._get_connection() as conn:

            # Preserve existing pipeline_runs and add dataset_name if needed.
            columns = {
                row["name"]
                for row in conn.execute(
                    "PRAGMA table_info(pipeline_runs)"
                ).fetchall()
            }

            if "dataset_name" not in columns:
                conn.execute(
                    "ALTER TABLE pipeline_runs ADD COLUMN dataset_name TEXT"
                )

            conn.executescript("""
                CREATE TABLE IF NOT EXISTS destination_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dataset_name TEXT NOT NULL,
                    record_identifier TEXT NOT NULL,
                    source_system TEXT,
                    entity_type TEXT,
                    record_json TEXT NOT NULL,
                    last_updated_run_id TEXT NOT NULL,
                    persisted_at TEXT NOT NULL,

                    UNIQUE(dataset_name, record_identifier),

                    FOREIGN KEY(last_updated_run_id)
                    REFERENCES pipeline_runs(run_id)
                );

                CREATE TABLE IF NOT EXISTS dataset_record_stage_ledger (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    record_identifier TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    status TEXT NOT NULL,
                    error_message TEXT,
                    timestamp TEXT NOT NULL,

                    UNIQUE(
                        run_id,
                        dataset_name,
                        record_identifier,
                        stage
                    ),

                    FOREIGN KEY(run_id)
                    REFERENCES pipeline_runs(run_id)
                    ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_destination_dataset
                ON destination_records(dataset_name);

                CREATE INDEX IF NOT EXISTS idx_destination_run
                ON destination_records(last_updated_run_id);

                CREATE INDEX IF NOT EXISTS idx_dataset_ledger_run_stage
                ON dataset_record_stage_ledger(
                    run_id, dataset_name, stage
                );
            """)


            # 4. Quality-profile history (additive; existing data is preserved).
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS quality_profiles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    evaluated_records_count INTEGER NOT NULL DEFAULT 0,
                    data_quality_index REAL NOT NULL,
                    dimension_scores_json TEXT NOT NULL,
                    column_null_rates_json TEXT NOT NULL DEFAULT '{}',
                    null_rate_inflation_json TEXT NOT NULL DEFAULT '{}',
                    capacity_metrics_json TEXT NOT NULL DEFAULT '{}',
                    summary_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    UNIQUE(run_id, dataset_name),
                    FOREIGN KEY (run_id)
                        REFERENCES pipeline_runs(run_id)
                        ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_quality_profiles_dataset_created
                    ON quality_profiles(dataset_name, created_at DESC);

                CREATE INDEX IF NOT EXISTS idx_quality_profiles_run
                    ON quality_profiles(run_id);

                CREATE TABLE IF NOT EXISTS forecast_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    forecast_id TEXT UNIQUE NOT NULL,
                    dataset_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    horizon_breach_status TEXT,
                    horizon_runs INTEGER NOT NULL,
                    series_length INTEGER NOT NULL,
                    last_run_id TEXT,
                    current_loss_rate_pct REAL NOT NULL DEFAULT 0.0,
                    winning_model TEXT,
                    mae REAL,
                    rmse REAL,
                    earliest_breach_threshold TEXT,
                    earliest_runs_to_breach INTEGER,
                    forecast_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_forecast_history_dataset_created
                    ON forecast_history(dataset_name, created_at DESC);
            """)

    # ---------------------------------------------------------
    # PIPELINE RUN MANAGEMENT
    # ---------------------------------------------------------

    def create_run(
        self,
        run_id: str,
        source_system: str,
        expected_records_count: int = 0,
        metadata: Optional[Dict[str, Any]] = None,
        dataset_name: Optional[str] = None,
    ) -> Dict[str, Any]:

        now = _now()
        metadata_str = json.dumps(_json_safe(metadata or {}))

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO pipeline_runs (
                    run_id,
                    source_system,
                    status,
                    start_time,
                    expected_records_count,
                    metadata_json,
                    dataset_name
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    source_system,
                    "INITIATED",
                    now,
                    expected_records_count,
                    metadata_str,
                    dataset_name,
                ),
            )

        return {
            "run_id": run_id,
            "source_system": source_system,
            "dataset_name": dataset_name,
            "status": "INITIATED",
            "start_time": now,
            "expected_records_count": expected_records_count,
        }

    def update_run(self, run_id: str, **kwargs: Any) -> None:

        allowed_fields = {
            "status",
            "end_time",
            "expected_records_count",
            "extracted_count",
            "transformed_count",
            "validated_count",
            "sent_count",
            "received_count",
            "persisted_count",
            "rejected_count",
            "failed_count",
            "metadata_json",
            "dataset_name",
        }

        updates = []
        params = []

        for key, value in kwargs.items():

            if key not in allowed_fields:
                continue

            updates.append(f"{key} = ?")

            if key == "metadata_json" and isinstance(value, (dict, list)):
                params.append(json.dumps(_json_safe(value)))
            else:
                params.append(value)

        if not updates:
            return

        params.append(run_id)

        sql = (
            f"UPDATE pipeline_runs SET {', '.join(updates)} "
            "WHERE run_id = ?"
        )

        with self._get_connection() as conn:
            conn.execute(sql, tuple(params))

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:

        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM pipeline_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()

        if row is None:
            return None

        result = dict(row)

        try:
            result["metadata"] = json.loads(
                result.get("metadata_json") or "{}"
            )
        except (TypeError, ValueError):
            result["metadata"] = {}

        return result

    # ---------------------------------------------------------
    # MANIFEST MANAGEMENT
    # ---------------------------------------------------------

    def save_manifest(
        self,
        run_id: str,
        manifest: SourceManifest,
    ) -> None:

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO transfer_manifests (
                    run_id,
                    source_system,
                    dataset_name,
                    schema_version,
                    expected_records,
                    unique_record_ids,
                    sha256_checksum,
                    columns_json,
                    created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    manifest.source_system,
                    manifest.dataset_name,
                    str(manifest.schema_version),
                    manifest.expected_records,
                    manifest.unique_record_ids,
                    manifest.sha256_checksum,
                    json.dumps(_json_safe(manifest.columns)),
                    _now(),
                ),
            )

    # ---------------------------------------------------------
    # GENERIC DESTINATION PERSISTENCE
    # ---------------------------------------------------------

    def persist_records_batch(
        self,
        run_id: str,
        records: List[Dict[str, Any]],
        dataset_name: str = "canonical_hospital_directory",
    ) -> Tuple[List[str], List[Dict[str, Any]]]:
        """
        Persist records for any registered dataset.

        Returns:
            (persisted_record_identifiers, failed_records)

        Identifiers are returned as strings to support both numeric
        and alphanumeric identifiers.
        """

        now = _now()
        persisted_ids: List[str] = []
        failed_records: List[Dict[str, Any]] = []

        sql = """
            INSERT INTO destination_records (
                dataset_name,
                record_identifier,
                source_system,
                entity_type,
                record_json,
                last_updated_run_id,
                persisted_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)

            ON CONFLICT(dataset_name, record_identifier)
            DO UPDATE SET
                source_system = excluded.source_system,
                entity_type = excluded.entity_type,
                record_json = excluded.record_json,
                last_updated_run_id = excluded.last_updated_run_id,
                persisted_at = excluded.persisted_at
        """

        with self._get_connection() as conn:

            for original_record in records:

                try:
                    if hasattr(original_record, "model_dump"):
                        record = original_record.model_dump(mode="json")
                    else:
                        record = dict(original_record)

                    record = _json_safe(record)
                    identifier = _record_identifier(record)

                    record_json = json.dumps(
                        record,
                        allow_nan=False,
                    )

                    conn.execute(
                        sql,
                        (
                            dataset_name,
                            identifier,
                            record.get("source_system"),
                            record.get("entity_type"),
                            record_json,
                            run_id,
                            now,
                        ),
                    )

                    persisted_ids.append(identifier)

                except Exception as exc:

                    failed_records.append({
                        "record": original_record,
                        "error": str(exc),
                    })

                    logger.exception(
                        "Failed to persist record in dataset %s",
                        dataset_name,
                    )

            # Record successful persistence events.
            if persisted_ids:
                ledger_sql = """
                    INSERT INTO dataset_record_stage_ledger (
                        run_id,
                        dataset_name,
                        record_identifier,
                        stage,
                        status,
                        error_message,
                        timestamp
                    )
                    VALUES (?, ?, ?, 'PERSISTED', 'SUCCESS', NULL, ?)

                    ON CONFLICT(
                        run_id,
                        dataset_name,
                        record_identifier,
                        stage
                    )
                    DO UPDATE SET
                        status = 'SUCCESS',
                        error_message = NULL,
                        timestamp = excluded.timestamp
                """

                conn.executemany(
                    ledger_sql,
                    [
                        (run_id, dataset_name, identifier, now)
                        for identifier in persisted_ids
                    ],
                )

        return persisted_ids, failed_records

    def get_record(
        self,
        dataset_name: str,
        record_identifier: Any,
    ) -> Optional[Dict[str, Any]]:
        """Retrieve one generic destination record."""

        with self._get_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM destination_records
                WHERE dataset_name = ? AND record_identifier = ?
                """,
                (dataset_name, str(record_identifier)),
            ).fetchone()

        if row is None:
            return None

        result = dict(row)
        result["record"] = json.loads(result["record_json"])

        return result

    def get_total_records_count(
        self,
        dataset_name: Optional[str] = None,
    ) -> int:

        with self._get_connection() as conn:

            if dataset_name:
                row = conn.execute(
                    """
                    SELECT COUNT(*) AS total
                    FROM destination_records
                    WHERE dataset_name = ?
                    """,
                    (dataset_name,),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT COUNT(*) AS total FROM destination_records"
                ).fetchone()

        return int(row["total"]) if row else 0

    def iter_records(
        self,
        dataset_name: str,
        batch_size: int = 5000,
    ):
        """
        Retrieve destination records incrementally.
        Uses keyset pagination rather than OFFSET pagination.
        Returns the decoded record dictionaries.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero.")

        last_id = 0
        while True:
            with self._get_connection() as conn:
                rows = conn.execute(
                    """
                    SELECT id, record_json
                    FROM destination_records
                    WHERE dataset_name = ?
                      AND id > ?
                    ORDER BY id
                    LIMIT ?
                    """,
                    (dataset_name, last_id, batch_size),
                ).fetchall()

            if not rows:
                break

            for row in rows:
                last_id = row["id"]
                yield json.loads(row["record_json"])

    def iter_records_for_run(
        self,
        run_id: str,
        dataset_name: str,
        batch_size: int = 5000,
    ):
        """
        Yield only records successfully persisted by the specified run.

        The ledger establishes run membership. The destination row's
        last_updated_run_id ensures that an older ledger event cannot
        cause a record overwritten by a later run to be profiled as if
        its old payload were still present.
        """
        if not run_id or not str(run_id).strip():
            raise ValueError("run_id is required.")
        if not dataset_name or not str(dataset_name).strip():
            raise ValueError("dataset_name is required.")
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero.")

        last_id = 0
        while True:
            with self._get_connection() as conn:
                rows = conn.execute(
                    """
                    SELECT d.id, d.record_json
                    FROM destination_records AS d
                    INNER JOIN dataset_record_stage_ledger AS l
                        ON l.dataset_name = d.dataset_name
                       AND l.record_identifier = d.record_identifier
                    WHERE l.run_id = ?
                      AND l.dataset_name = ?
                      AND l.stage = 'PERSISTED'
                      AND l.status = 'SUCCESS'
                      AND d.last_updated_run_id = ?
                      AND d.id > ?
                    ORDER BY d.id
                    LIMIT ?
                    """,
                    (
                        run_id,
                        dataset_name,
                        run_id,
                        last_id,
                        batch_size,
                    ),
                ).fetchall()

            if not rows:
                break

            batch = []
            for row in rows:
                last_id = int(row["id"])
                batch.append(json.loads(row["record_json"]))

            if batch:
                yield batch

    # ---------------------------------------------------------
    # RECORD LIFECYCLE LEDGER
    # ---------------------------------------------------------

    def record_stage_events(
        self,
        run_id: str,
        record_ids: List[Any],
        stage: str,
        status: str,
        dataset_name: str = "canonical_hospital_directory",
    ) -> None:
        """Track lifecycle events using string-safe identifiers."""

        if not record_ids:
            return

        now = _now()

        sql = """
            INSERT INTO dataset_record_stage_ledger (
                run_id,
                dataset_name,
                record_identifier,
                stage,
                status,
                error_message,
                timestamp
            )
            VALUES (?, ?, ?, ?, ?, NULL, ?)

            ON CONFLICT(
                run_id,
                dataset_name,
                record_identifier,
                stage
            )
            DO UPDATE SET
                status = excluded.status,
                timestamp = excluded.timestamp
        """

        params = [
            (run_id, dataset_name, str(identifier), stage, status, now)
            for identifier in record_ids
        ]

        with self._get_connection() as conn:
            conn.executemany(sql, params)

    def record_stage_failure(
        self,
        run_id: str,
        dataset_name: str,
        record_identifier: Any,
        stage: str,
        error_message: str,
    ) -> None:

        now = _now()

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO dataset_record_stage_ledger (
                    run_id,
                    dataset_name,
                    record_identifier,
                    stage,
                    status,
                    error_message,
                    timestamp
                )
                VALUES (?, ?, ?, ?, 'FAILED', ?, ?)

                ON CONFLICT(
                    run_id,
                    dataset_name,
                    record_identifier,
                    stage
                )
                DO UPDATE SET
                    status = 'FAILED',
                    error_message = excluded.error_message,
                    timestamp = excluded.timestamp
                """,
                (
                    run_id,
                    dataset_name,
                    str(record_identifier),
                    stage,
                    error_message,
                    now,
                ),
            )

    def get_persisted_record_ids_for_run(
        self,
        run_id: str,
        dataset_name: str = "canonical_hospital_directory",
    ) -> Set[str]:
        """Return persisted identifiers for a specific dataset and run."""

        with self._get_connection() as conn:
            rows = conn.execute(
                """
                SELECT record_identifier
                FROM dataset_record_stage_ledger
                WHERE run_id = ?
                  AND dataset_name = ?
                  AND stage = 'PERSISTED'
                  AND status = 'SUCCESS'
                """,
                (run_id, dataset_name),
            ).fetchall()

        return {str(row["record_identifier"]) for row in rows}

    # ---------------------------------------------------------
    # QUARANTINE
    # ---------------------------------------------------------

    def save_quarantined_records(
        self,
        run_id: str,
        quarantined: List[QuarantinedRecord],
    ) -> None:

        if not quarantined:
            return

        sql = """
            INSERT INTO quarantined_records (
                run_id,
                record_identifier,
                raw_record_json,
                error_type,
                error_message,
                stage,
                timestamp
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """

        params = []

        for item in quarantined:

            raw_record = _json_safe(item.raw_record)

            params.append((
                run_id,
                str(item.record_identifier)
                if item.record_identifier is not None else None,
                json.dumps(raw_record),
                item.error_type,
                item.error_message,
                item.stage,
                item.timestamp or _now(),
            ))

        with self._get_connection() as conn:
            conn.executemany(sql, params)

    def get_quarantined_records(
        self,
        run_id: str,
    ) -> List[Dict[str, Any]]:

        with self._get_connection() as conn:
            rows = conn.execute(
                """
                SELECT *
                FROM quarantined_records
                WHERE run_id = ?
                """,
                (run_id,),
            ).fetchall()

        results = []

        for row in rows:
            item = dict(row)

            try:
                item["raw_record"] = json.loads(
                    item.get("raw_record_json") or "{}"
                )
            except (TypeError, ValueError):
                item["raw_record"] = {}

            results.append(item)

        return results


    # ---------------------------------------------------------
    # DATA QUALITY PROFILE PERSISTENCE
    # ---------------------------------------------------------

    @staticmethod
    def _decode_quality_profile_row(row: sqlite3.Row) -> Dict[str, Any]:
        """Decode a stored quality-profile row into an API-friendly dict."""
        result = dict(row)
        json_columns = {
            "dimension_scores_json": "dimension_scores",
            "column_null_rates_json": "column_null_rates",
            "null_rate_inflation_json": "null_rate_inflation",
            "capacity_metrics_json": "capacity_metrics",
            "summary_json": "summary",
        }

        for stored_column, output_key in json_columns.items():
            try:
                result[output_key] = json.loads(
                    result.get(stored_column) or "{}"
                )
            except (TypeError, ValueError):
                result[output_key] = {}

        return result

    def save_quality_profile(
        self,
        profile: Any,
        dataset_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Insert or update one quality profile for a pipeline run and dataset.

        `profile` may be a DataQualityProfile/Pydantic model or a dictionary.
        Dataset identity is taken from the explicit argument first, then
        from profile.summary.dataset_name. The run must already exist.
        """
        if hasattr(profile, "model_dump"):
            data = profile.model_dump(mode="json")
        elif isinstance(profile, dict):
            data = _json_safe(profile)
        else:
            raise TypeError(
                "profile must be a Pydantic model or a dictionary."
            )

        run_id = str(data.get("run_id") or "").strip()
        summary = data.get("summary") or {}
        resolved_dataset = str(
            dataset_name or summary.get("dataset_name") or ""
        ).strip()

        if not run_id:
            raise ValueError("Quality profile must contain a run_id.")
        if not resolved_dataset:
            raise ValueError(
                "dataset_name is required either as an argument or in profile.summary."
            )

        dimensions = data.get("dimension_scores") or {}
        null_rates = data.get("column_null_rates") or {}
        null_inflation = data.get("null_rate_inflation") or {}
        capacity = data.get("capacity_metrics") or {}

        try:
            evaluated_count = int(data.get("evaluated_records_count", 0))
            dqi = float(data["data_quality_index"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(
                "Quality profile requires numeric evaluated_records_count "
                "and data_quality_index."
            ) from exc

        if evaluated_count < 0:
            raise ValueError("evaluated_records_count cannot be negative.")
        if not 0.0 <= dqi <= 100.0:
            raise ValueError("data_quality_index must be between 0 and 100.")

        now = _now()
        values = (
            run_id,
            resolved_dataset,
            evaluated_count,
            dqi,
            json.dumps(_json_safe(dimensions), allow_nan=False),
            json.dumps(_json_safe(null_rates), allow_nan=False),
            json.dumps(_json_safe(null_inflation), allow_nan=False),
            json.dumps(_json_safe(capacity), allow_nan=False),
            json.dumps(_json_safe(summary), allow_nan=False),
            now,
            now,
        )

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO quality_profiles (
                    run_id,
                    dataset_name,
                    evaluated_records_count,
                    data_quality_index,
                    dimension_scores_json,
                    column_null_rates_json,
                    null_rate_inflation_json,
                    capacity_metrics_json,
                    summary_json,
                    created_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, dataset_name)
                DO UPDATE SET
                    evaluated_records_count = excluded.evaluated_records_count,
                    data_quality_index = excluded.data_quality_index,
                    dimension_scores_json = excluded.dimension_scores_json,
                    column_null_rates_json = excluded.column_null_rates_json,
                    null_rate_inflation_json = excluded.null_rate_inflation_json,
                    capacity_metrics_json = excluded.capacity_metrics_json,
                    summary_json = excluded.summary_json,
                    updated_at = excluded.updated_at
                """,
                values,
            )

            row = conn.execute(
                """
                SELECT *
                FROM quality_profiles
                WHERE run_id = ? AND dataset_name = ?
                """,
                (run_id, resolved_dataset),
            ).fetchone()

        return self._decode_quality_profile_row(row)

    @staticmethod
    def _dataset_lookup_variants(dataset_name: str) -> List[str]:
        """Return matching canonical/ingestion alias keys for profile queries."""
        raw = str(dataset_name or "").strip()
        if not raw:
            return []
        alias_groups = {
            "canonical_hospital_directory": ["canonical_hospital_directory", "hospital_directory"],
            "hospital_directory": ["canonical_hospital_directory", "hospital_directory"],
            "aadhaar_enrolment": ["aadhaar_enrolment", "canonical_aadhar"],
            "canonical_aadhar": ["canonical_aadhar", "aadhaar_enrolment"],
            "aadhaar_demographic": ["aadhaar_demographic", "canonical_aadhar_demographic"],
            "canonical_aadhar_demographic": ["canonical_aadhar_demographic", "aadhaar_demographic"],
            "commodity_stock": ["commodity_stock", "commodity_stock_canonical"],
            "commodity_stock_canonical": ["commodity_stock_canonical", "commodity_stock"],
        }
        variants = alias_groups.get(raw.lower(), [raw])
        if raw not in variants:
            variants = [raw] + list(variants)
        return variants

    def get_quality_profile(
        self,
        run_id: str,
        dataset_name: str,
    ) -> Optional[Dict[str, Any]]:
        """Retrieve the quality profile for one run and dataset (alias-aware)."""
        variants = self._dataset_lookup_variants(dataset_name)
        if not variants:
            return None
        placeholders = ", ".join("?" for _ in variants)
        with self._get_connection() as conn:
            row = conn.execute(
                f"""
                SELECT *
                FROM quality_profiles
                WHERE run_id = ? AND dataset_name IN ({placeholders})
                ORDER BY CASE WHEN dataset_name = ? THEN 0 ELSE 1 END, id DESC
                LIMIT 1
                """,
                (run_id, *variants, dataset_name),
            ).fetchone()

        return self._decode_quality_profile_row(row) if row else None

    def get_quality_profiles(
        self,
        dataset_name: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Retrieve quality-profile history, newest first."""
        if limit <= 0:
            raise ValueError("limit must be greater than zero.")
        if offset < 0:
            raise ValueError("offset cannot be negative.")

        with self._get_connection() as conn:
            if dataset_name:
                variants = self._dataset_lookup_variants(dataset_name)
                placeholders = ", ".join("?" for _ in variants)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM quality_profiles
                    WHERE dataset_name IN ({placeholders})
                    ORDER BY created_at DESC, id DESC
                    LIMIT ? OFFSET ?
                    """,
                    (*variants, limit, offset),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM quality_profiles
                    ORDER BY created_at DESC, id DESC
                    LIMIT ? OFFSET ?
                    """,
                    (limit, offset),
                ).fetchall()

        return [self._decode_quality_profile_row(row) for row in rows]

    def get_latest_quality_profile(
        self,
        dataset_name: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return the newest quality profile, optionally for one dataset."""
        profiles = self.get_quality_profiles(
            dataset_name=dataset_name,
            limit=1,
            offset=0,
        )
        return profiles[0] if profiles else None

    # ---------------------------------------------------------
    # FORECAST HISTORY & OUTCOME COMPARISON
    # ---------------------------------------------------------

    def save_forecast_record(self, forecast_payload: Dict[str, Any]) -> Dict[str, Any]:
        """Persist one generated forecast snapshot to forecast_history."""
        data = _json_safe(forecast_payload)
        dataset_name = str(data.get("dataset_name") or "").strip()
        if not dataset_name:
            raise ValueError("dataset_name is required to persist forecast history.")

        now = _now()
        forecast_id = str(
            data.get("forecast_id")
            or f"FC_{dataset_name}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S_%f')}"
        )
        run_ids_used = data.get("run_ids_used") or []
        last_run_id = str(run_ids_used[-1]) if run_ids_used else None

        winning_eval = data.get("primary_eval") or data.get("baseline_eval") or {}
        if data.get("winning_model") == "LINEAR_BASELINE" and data.get("baseline_eval"):
            winning_eval = data["baseline_eval"]

        breach_soon = [
            e
            for e in (data.get("threshold_estimates") or [])
            if e.get("within_horizon") and not e.get("already_breached")
        ]
        earliest = (
            min(breach_soon, key=lambda e: e.get("estimated_runs_to_breach") or 999)
            if breach_soon
            else None
        )

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO forecast_history (
                    forecast_id, dataset_name, status, horizon_breach_status,
                    horizon_runs, series_length, last_run_id, current_loss_rate_pct,
                    winning_model, mae, rmse, earliest_breach_threshold,
                    earliest_runs_to_breach, forecast_json, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    forecast_id,
                    dataset_name,
                    str(data.get("status") or "UNKNOWN"),
                    data.get("horizon_breach_status"),
                    int(data.get("forecast_horizon_runs") or 30),
                    int(data.get("series_length") or 0),
                    last_run_id,
                    float(data.get("current_loss_rate_pct") or 0.0),
                    data.get("winning_model"),
                    winning_eval.get("mae"),
                    winning_eval.get("rmse"),
                    earliest.get("threshold_name") if earliest else None,
                    earliest.get("estimated_runs_to_breach") if earliest else None,
                    json.dumps(data),
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM forecast_history WHERE forecast_id = ?",
                (forecast_id,),
            ).fetchone()

        item = dict(row)
        item["forecast"] = json.loads(item.get("forecast_json") or "{}")
        return item

    def get_forecast_history(
        self,
        dataset_name: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """Retrieve persisted forecast snapshots and compare against actual subsequent runs."""
        with self._get_connection() as conn:
            if dataset_name:
                variants = self._dataset_lookup_variants(dataset_name)
                placeholders = ", ".join("?" for _ in variants)
                rows = conn.execute(
                    f"""
                    SELECT * FROM forecast_history
                    WHERE dataset_name IN ({placeholders})
                    ORDER BY created_at DESC, id DESC
                    LIMIT ?
                    """,
                    (*variants, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM forecast_history
                    ORDER BY created_at DESC, id DESC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()

            results: List[Dict[str, Any]] = []
            for row in rows:
                item = dict(row)
                fc_obj = json.loads(item.get("forecast_json") or "{}")
                item["forecast"] = fc_obj
                projected = fc_obj.get("projected_values") or []
                ds_variants = self._dataset_lookup_variants(item["dataset_name"])
                ds_placeholders = ", ".join("?" for _ in ds_variants)
                subsequent = conn.execute(
                    f"""
                    SELECT run_id, expected_records_count, persisted_count, start_time
                    FROM pipeline_runs
                    WHERE dataset_name IN ({ds_placeholders})
                      AND status LIKE 'COMPLETED%'
                      AND expected_records_count > 0
                      AND start_time > ?
                    ORDER BY start_time ASC
                    LIMIT ?
                    """,
                    (*ds_variants, item["created_at"], max(1, len(projected))),
                ).fetchall()
                comparisons = []
                for idx, srow in enumerate(subsequent):
                    if idx >= len(projected):
                        break
                    exp = int(srow["expected_records_count"] or 0)
                    pers = int(srow["persisted_count"] or 0)
                    actual_loss = round(max(0.0, exp - pers) / exp * 100.0, 2) if exp > 0 else 0.0
                    pred_loss = projected[idx].get("loss_rate_pct")
                    comparisons.append({
                        "step": idx + 1,
                        "actual_run_id": srow["run_id"],
                        "predicted_loss_rate_pct": pred_loss,
                        "actual_loss_rate_pct": actual_loss,
                        "absolute_error_pct": round(abs(float(pred_loss) - actual_loss), 2) if pred_loss is not None else None,
                    })
                item["outcome_comparisons"] = comparisons
                item["outcomes_observed_count"] = len(comparisons)
                results.append(item)
        return results

    # ---------------------------------------------------------
    # RECONCILIATION
    # ---------------------------------------------------------

    def save_reconciliation(
        self,
        run_id: str,
        reconciliation_data: Dict[str, Any],
    ) -> None:

        now = _now()

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO reconciliation_ledger (
                    run_id,
                    reconciled_at,
                    expected_count,
                    sent_count,
                    received_count,
                    persisted_count,
                    missing_count,
                    unexpected_count,
                    duplicate_count,
                    missing_ids_sample,
                    discrepancy_detected,
                    reconciliation_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    now,
                    reconciliation_data.get("expected_count", 0),
                    reconciliation_data.get("sent_count", 0),
                    reconciliation_data.get("received_count", 0),
                    reconciliation_data.get("persisted_count", 0),
                    reconciliation_data.get("missing_count", 0),
                    reconciliation_data.get("unexpected_count", 0),
                    reconciliation_data.get("duplicate_count", 0),
                    json.dumps(
                        _json_safe(
                            reconciliation_data.get(
                                "missing_ids_sample", []
                            )
                        )
                    ),
                    1 if reconciliation_data.get(
                        "discrepancy_detected"
                    ) else 0,
                    json.dumps(_json_safe(reconciliation_data)),
                ),
            )

    # ---------------------------------------------------------
    # LEGACY HOSPITAL COMPATIBILITY METHODS
    # ---------------------------------------------------------

    def get_persisted_hospital(
        self,
        record_id: int,
    ) -> Optional[Dict[str, Any]]:
        """Retrieve a hospital from the original hospital table."""

        with self._get_connection() as conn:
            row = conn.execute(
                """
                SELECT *
                FROM destination_hospitals
                WHERE record_id = ?
                """,
                (record_id,),
            ).fetchone()

        if row:
            return dict(row)

        # Also check the new generic destination table.
        generic = self.get_record("hospital", record_id)

        if generic:
            return generic["record"]

        return None

    def get_total_hospitals_count(self) -> int:
        """Count hospital records in both legacy and generic storage."""

        with self._get_connection() as conn:

            legacy = conn.execute(
                "SELECT COUNT(*) AS total FROM destination_hospitals"
            ).fetchone()["total"]

            generic = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM destination_records
                WHERE dataset_name IN (
                    'hospital',
                    'canonical_hospital_directory',
                    'hospital_directory'
                )
                """
            ).fetchone()["total"]

        # This is a combined count, not necessarily a unique count
        # if the same hospital exists in both storage tables.
        return int(legacy) + int(generic)
