"""
Data_pipeline-failure/interoperability/connectors.py    
Dataset-independent source connectors for the interoperability layer.

Supports chunked CSV ingestion, source manifests, record lookup and extraction
error reporting. The hospital connector remains as a compatibility wrapper.
"""

from abc import ABC, abstractmethod
import hashlib
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
import pandas as pd

from interoperability.schemas import SCHEMA_VERSION, SourceManifest

logger = logging.getLogger("interoperability.connectors")


class BaseSourceConnector(ABC):
    """Common contract implemented by file, REST and simulated connectors."""

    @abstractmethod
    def identify_source(self) -> str:
        pass

    @abstractmethod
    def get_manifest(self) -> SourceManifest:
        pass

    @abstractmethod
    def extract_records(
        self, limit: Optional[int] = None, offset: int = 0
    ) -> List[Dict[str, Any]]:
        pass

    @abstractmethod
    def get_record_by_id(self, record_id: Any) -> Optional[Dict[str, Any]]:
        pass

    @abstractmethod
    def report_extraction_errors(self) -> List[Dict[str, Any]]:
        pass


class CSVSourceConnector(BaseSourceConnector):
    """Generic, chunk-based connector for any canonical CSV dataset.

    Args:
        file_path: CSV file to ingest.
        dataset_name: Logical dataset name. Defaults to the file stem.
        source_system: Source identifier. If omitted, it is read from the first
            row's ``source_system`` column when available, otherwise generated
            from the filename.
        record_id_column: Unique source-row identifier. If omitted, the
            connector checks source_record_id, record_id, then source_row_number.
        chunk_size: Number of rows pandas reads at a time.
        read_csv_kwargs: Optional pandas read_csv settings, e.g. dtype overrides.

    Extraction is stateful for sequential offsets (the transfer coordinator's
    normal use), avoiding a full-file reread for every batch. A non-sequential
    offset resets the reader and seeks forward safely.
    """

    ID_CANDIDATES = (
        "source_record_id",
        "record_id",
        "source_row_number",
        "sr_no",
        "Sr_No",
    )

    def __init__(
        self,
        file_path: Path | str,
        dataset_name: Optional[str] = None,
        source_system: Optional[str] = None,
        record_id_column: Optional[str] = None,
        chunk_size: int = 10_000,
        read_csv_kwargs: Optional[Dict[str, Any]] = None,
    ):
        self.file_path = Path(file_path)
        self.dataset_name = dataset_name or self.file_path.stem
        self._configured_source_system = source_system
        self._source_system: Optional[str] = source_system
        self.record_id_column = record_id_column
        self.chunk_size = max(1, int(chunk_size))
        self.read_csv_kwargs = dict(read_csv_kwargs or {})
        self._extraction_errors: List[Dict[str, Any]] = []
        self._manifest: Optional[SourceManifest] = None

        self._reader = None
        self._reader_position = 0
        self._current_chunk: Optional[pd.DataFrame] = None
        self._current_chunk_position = 0

    def identify_source(self) -> str:
        if self._source_system:
            return self._source_system
        if not self.file_path.exists():
            return f"CSV:{self.dataset_name}"
        try:
            first = pd.read_csv(self.file_path, nrows=1, **self.read_csv_kwargs)
            if "source_system" in first.columns and not first.empty:
                value = first.iloc[0]["source_system"]
                if pd.notna(value) and str(value).strip():
                    self._source_system = str(value).strip()
                    return self._source_system
        except Exception:
            # Manifest/extraction will report the actual read error.
            pass
        self._source_system = f"CSV:{self.dataset_name}"
        return self._source_system

    def _record_error(self, message: str, stage: str) -> None:
        self._extraction_errors.append({
            "source": self.identify_source(),
            "dataset": self.dataset_name,
            "error": message,
            "stage": stage,
        })

    def _ensure_file(self) -> None:
        if not self.file_path.is_file():
            message = f"Dataset file not found: {self.file_path}"
            self._record_error(message, "EXTRACTION")
            raise FileNotFoundError(message)

    def _detect_id_column(self, columns: List[str]) -> str:
        col_lookup = {str(col).strip().lower(): col for col in columns}
        if self.record_id_column:
            if self.record_id_column in columns:
                return self.record_id_column
            lower_match = col_lookup.get(self.record_id_column.strip().lower())
            if lower_match is not None:
                self.record_id_column = lower_match
                return lower_match
            raise ValueError(
                f"Configured record ID column '{self.record_id_column}' "
                f"not found in {self.file_path.name}. Available columns: {columns}"
            )
        for candidate in self.ID_CANDIDATES:
            if candidate in columns:
                self.record_id_column = candidate
                return candidate
            lower_match = col_lookup.get(candidate.lower())
            if lower_match is not None:
                self.record_id_column = lower_match
                return lower_match
        raise ValueError(
            "No source identifier column found. Expected one of: "
            + ", ".join(self.ID_CANDIDATES)
            + ". Pass record_id_column explicitly if this dataset uses another key."
        )

    def _clean_frame(self, frame: pd.DataFrame) -> pd.DataFrame:
        # Convert pandas NaN/NaT values to Python None for JSON/Pydantic handling.
        return frame.astype(object).where(pd.notna(frame), None)

    def get_manifest(self) -> SourceManifest:
        """Scan the file in chunks and create an inventory plus SHA-256 checksum."""
        self._ensure_file()
        if self._manifest is not None:
            return self._manifest

        try:
            digest = hashlib.sha256()
            with self.file_path.open("rb") as source_file:
                for byte_chunk in iter(lambda: source_file.read(1024 * 1024), b""):
                    digest.update(byte_chunk)

            expected_records = 0
            unique_ids = set()
            columns: List[str] = []
            id_column: Optional[str] = None

            for frame in pd.read_csv(
                self.file_path,
                chunksize=self.chunk_size,
                low_memory=False,
                **self.read_csv_kwargs,
            ):
                if not columns:
                    columns = frame.columns.tolist()
                    id_column = self._detect_id_column(columns)
                expected_records += len(frame)
                # Exact unique count across chunk boundaries.
                for value in frame[id_column].dropna().tolist():
                    unique_ids.add(str(value).strip())

            if id_column is None:
                # Empty CSV with headers: still validate that an ID column exists.
                header = pd.read_csv(self.file_path, nrows=0, **self.read_csv_kwargs)
                columns = header.columns.tolist()
                id_column = self._detect_id_column(columns)

            self._manifest = SourceManifest(
                source_system=self.identify_source(),
                dataset_name=self.dataset_name,
                schema_version=SCHEMA_VERSION,
                expected_records=expected_records,
                unique_record_ids=len(unique_ids),
                columns=columns,
                sha256_checksum=digest.hexdigest(),
            )
            return self._manifest
        except Exception as exc:
            self._record_error(f"Failed to generate source manifest: {exc}", "MANIFEST")
            raise

    def _reset_reader(self) -> None:
        self._reader = pd.read_csv(
            self.file_path,
            chunksize=self.chunk_size,
            low_memory=False,
            **self.read_csv_kwargs,
        )
        self._reader_position = 0
        self._current_chunk = None
        self._current_chunk_position = 0

    def _take_rows(self, count: Optional[int], emit: bool = True) -> List[Dict[str, Any]]:
        records: List[Dict[str, Any]] = []
        remaining = count

        while remaining is None or remaining > 0:
            if self._current_chunk is None or self._current_chunk_position >= len(self._current_chunk):
                try:
                    self._current_chunk = next(self._reader)
                    self._current_chunk_position = 0
                except StopIteration:
                    break

            available = len(self._current_chunk) - self._current_chunk_position
            take = available if remaining is None else min(available, remaining)
            start = self._current_chunk_position
            end = start + take
            if emit:
                frame = self._clean_frame(self._current_chunk.iloc[start:end])
                records.extend(frame.to_dict(orient="records"))
            self._current_chunk_position = end
            self._reader_position += take
            if remaining is not None:
                remaining -= take

        return records

    def extract_records(
        self, limit: Optional[int] = None, offset: int = 0
    ) -> List[Dict[str, Any]]:
        self._ensure_file()
        if offset < 0:
            raise ValueError("offset must be zero or greater")
        if limit is not None and limit < 0:
            raise ValueError("limit must be zero or greater")
        if limit == 0:
            return []

        try:
            if self._reader is None or offset != self._reader_position:
                self._reset_reader()
                if offset:
                    self._take_rows(offset, emit=False)  # Advance without retaining/converting skipped records.
            return self._take_rows(limit, emit=True)
        except Exception as exc:
            self._record_error(f"Failed extracting records at offset {offset}: {exc}", "EXTRACTION")
            raise

    def get_record_by_id(self, record_id: Any) -> Optional[Dict[str, Any]]:
        self._ensure_file()
        if self.record_id_column is None:
            header = pd.read_csv(self.file_path, nrows=0, **self.read_csv_kwargs)
            self._detect_id_column(header.columns.tolist())
        id_column = self.record_id_column
        target = str(record_id).strip()
        try:
            for frame in pd.read_csv(
                self.file_path,
                chunksize=self.chunk_size,
                low_memory=False,
                **self.read_csv_kwargs,
            ):
                matches = frame[frame[id_column].astype(str).str.strip() == target]
                if not matches.empty:
                    cleaned = self._clean_frame(matches.iloc[[0]])
                    return cleaned.to_dict(orient="records")[0]
            return None
        except Exception as exc:
            self._record_error(f"Failed looking up record {record_id}: {exc}", "LOOKUP")
            raise

    def report_extraction_errors(self) -> List[Dict[str, Any]]:
        return list(self._extraction_errors)


class CSVHospitalConnector(CSVSourceConnector):
    """Hospital connector supporting both canonical and raw hospital directory CSVs."""

    def __init__(
        self,
        file_path: Optional[Path] = None,
        chunk_size: int = 10_000,
        dataset_name: Optional[str] = None,
    ):
        if file_path is None:
            project_dir = Path(__file__).resolve().parent.parent
            file_path = project_dir / "data" / "canonical_hospital_directory.csv"
        resolved_name = dataset_name
        if resolved_name is None:
            stem = Path(file_path).stem
            resolved_name = (
                "canonical_hospital_directory"
                if stem in ("canonical_hospital_directory", "hospital_directory")
                else stem
            )
        super().__init__(
            file_path=file_path,
            dataset_name=resolved_name,
            source_system="HOSPITAL_DIRECTORY",
            record_id_column=None,  # Auto-detect record_id, source_record_id, or Sr_No.
            chunk_size=chunk_size,
        )

    @staticmethod
    def _ensure_hospital_record_id(record: Dict[str, Any]) -> Dict[str, Any]:
        if "record_id" not in record:
            for candidate in ("source_record_id", "Sr_No", "sr_no"):
                if candidate in record and record[candidate] is not None:
                    record["record_id"] = record[candidate]
                    break
        return record

    def extract_records(self, limit: Optional[int] = None, offset: int = 0) -> List[Dict[str, Any]]:
        records = super().extract_records(limit=limit, offset=offset)
        for r in records:
            self._ensure_hospital_record_id(r)
        return records

    def get_record_by_id(self, record_id: Any) -> Optional[Dict[str, Any]]:
        record = super().get_record_by_id(record_id)
        if record:
            self._ensure_hospital_record_id(record)
        return record


class RESTHospitalConnector(BaseSourceConnector):
    """Connector for a remote HTTP/REST hospital source API."""

    def __init__(self, base_url: str = "http://127.0.0.1:8000", timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._extraction_errors: List[Dict[str, Any]] = []

    def identify_source(self) -> str:
        return f"REST_API:{self.base_url}"

    def get_manifest(self) -> SourceManifest:
        url = f"{self.base_url}/manifest"
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.get(url)
                response.raise_for_status()
                data = response.json()
            return SourceManifest(
                source_system=data.get("source_system", self.identify_source()),
                dataset_name=data.get("dataset_name", "hospital_directory"),
                schema_version=data.get("schema_version", SCHEMA_VERSION),
                expected_records=data["expected_records"],
                unique_record_ids=data["unique_record_ids"],
                columns=data.get("columns", []),
                sha256_checksum=data.get("sha256_checksum"),
            )
        except Exception as exc:
            self._extraction_errors.append({
                "source": self.identify_source(),
                "error": f"Failed fetching manifest from {url}: {exc}",
                "stage": "MANIFEST_FETCH",
            })
            raise RuntimeError(f"REST connector failed fetching manifest: {exc}") from exc

    def extract_records(self, limit: Optional[int] = None, offset: int = 0) -> List[Dict[str, Any]]:
        url = f"{self.base_url}/hospitals"
        params: Dict[str, Any] = {"offset": offset}
        if limit is not None:
            params["limit"] = limit
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.get(url, params=params)
                response.raise_for_status()
                return response.json().get("records", [])
        except Exception as exc:
            self._extraction_errors.append({
                "source": self.identify_source(),
                "error": f"Failed fetching records from {url}: {exc}",
                "stage": "EXTRACTION",
            })
            raise RuntimeError(f"REST connector extraction failed: {exc}") from exc

    def get_record_by_id(self, record_id: Any) -> Optional[Dict[str, Any]]:
        url = f"{self.base_url}/hospitals/{record_id}"
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.get(url)
                if response.status_code == 404:
                    return None
                response.raise_for_status()
                return response.json()
        except Exception as exc:
            self._extraction_errors.append({
                "source": self.identify_source(),
                "error": f"Failed fetching record {record_id}: {exc}",
                "stage": "EXTRACTION",
            })
            raise RuntimeError(f"REST connector lookup failed: {exc}") from exc

    def report_extraction_errors(self) -> List[Dict[str, Any]]:
        return list(self._extraction_errors)


class SimulatedGovernmentServiceConnector(BaseSourceConnector):
    """Small simulated feed for controlled connector/failure-injection tests."""

    def __init__(self, service_name: str = "STATE_HEALTH_REGISTRY_SIMULATOR"):
        self.service_name = service_name
        self._extraction_errors: List[Dict[str, Any]] = []
        self._records = [
            {"facility_id": 101, "facility_name": "District Civil Hospital", "state_name": "Karnataka", "district_name": "Bengaluru Urban", "total_beds": 250, "num_doctors": 15, "geo_point": "12.9716, 77.5946"},
            {"facility_id": 102, "facility_name": "Community Health Center Yelahanka", "state_name": "Karnataka", "district_name": "Bengaluru Urban", "total_beds": 60, "num_doctors": 6, "geo_point": "13.1007, 77.5963"},
            {"facility_id": 103, "facility_name": "Primary Health Centre Aland", "state_name": "Karnataka", "district_name": "Kalaburagi", "total_beds": 10, "num_doctors": 2, "geo_point": "17.5647, 76.5684"},
        ]

    def identify_source(self) -> str:
        return f"SIMULATED:{self.service_name}"

    def get_manifest(self) -> SourceManifest:
        return SourceManifest(
            source_system=self.identify_source(),
            dataset_name="simulated_healthcare_feed",
            schema_version=SCHEMA_VERSION,
            expected_records=len(self._records),
            unique_record_ids=len({r["facility_id"] for r in self._records}),
            columns=list(self._records[0].keys()) if self._records else [],
            sha256_checksum=None,
        )

    def extract_records(self, limit: Optional[int] = None, offset: int = 0) -> List[Dict[str, Any]]:
        if offset < 0:
            raise ValueError("offset must be zero or greater")
        records = self._records[offset:]
        return records if limit is None else records[:limit]

    def get_record_by_id(self, record_id: Any) -> Optional[Dict[str, Any]]:
        for record in self._records:
            if str(record.get("facility_id")) == str(record_id):
                return dict(record)
        return None

    def report_extraction_errors(self) -> List[Dict[str, Any]]:
        return list(self._extraction_errors)
