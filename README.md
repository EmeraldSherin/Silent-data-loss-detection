# Silent Data Pipeline Failure Detection and Time-to-Threshold Impact Forecasting

[![Python Version](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![Architecture](https://img.shields.io/badge/architecture-FastAPI%20%2B%20SQLite%20%2B%20React-orange.svg)](file:///D:/Data_pipeline_failure)
[![Datasets](https://img.shields.io/badge/datasets-4%20Canonical%20Pipelines-success.svg)](file:///D:/Data_pipeline_failure/data)

An observability, reconciliation, failure-diagnosis, and time-to-threshold forecasting platform for detecting **silent data pipeline failures** across four independent government data pipelines.

---

## 1. Supported Canonical Datasets

| Dataset Key | Canonical Source File | Expected Records | Downstream Consumers |
|---|---|---:|---|
| `canonical_hospital_directory` | `data/canonical_hospital_directory.csv` | 30,273 | 5 configured health agencies (`CONFIGURED`) |
| `canonical_aadhar` (`aadhaar_enrolment`) | `data/canonical_aadhar.csv` | 500,000 | `UNCONFIGURED` |
| `canonical_aadhar_demographic` (`aadhaar_demographic`) | `data/canonical_aadhar_demographic.csv` | 500,000 | `UNCONFIGURED` |
| `commodity_stock_canonical` (`commodity_stock`) | `data/commodity_stock_canonical.csv` | 15,575 | `UNCONFIGURED` |

All four datasets maintain independent schemas, approved quality baselines (`data/baselines/`), lineage graphs, quality profiles, and forecasting time series.

---

## 2. End-to-End Architecture

```mermaid
flowchart TD
    SRC["Canonical CSV Sources (data/)"] --> EXT["EXTRACTED (CSV Connectors)"]
    EXT --> TRN["TRANSFORMED (SchemaMapper)"]
    TRN --> VAL["VALIDATED (CanonicalValidator + Quarantine)"]
    VAL --> SNT["SENT / RECEIVED (TransferCoordinator -> Port 8001)"]
    SNT --> PER["PERSISTED (SQLite Lakehouse)"]

    PER --> REC["Reconciliation & StageQualityTracker"]
    PER --> PRO["DataQualityProfiler (DQI: 0.35/0.25/0.20/0.20)"]
    REC --> ANOM["HybridAnomalyDetector & DeterministicRootCauseAnalyzer"]
    PRO --> SEV["SeverityEvaluator (NORMAL / MEDIUM / CRITICAL)"]
    PER --> FCAST["TimeToThresholdForecaster + forecast_history"]
    REC --> LIN["4 Independent Lineage Graphs & Impact Assessor"]
    ANOM --> AI["AIExplainerService (Deterministic / LLM)"]
    FCAST --> API["Observability API (Port 8000)"]
    LIN --> API
    AI --> API
```

---

## 3. Core Services & Databases

### FastAPI Services
1. **Observability API (`backend.main:app`, port `8000`)** — Serves Pipeline Health, Failure Investigation, Reliability Forecasting & `forecast_history`, Lineage & Downstream Impact, and AI Insights with dataset-scoped isolation checks.
2. **Destination Receiver API (`destination.api:app`, port `8001`)** — Receives canonical batches (`/destination/v1/receive-batch`), records `RECEIVED` stage events, and performs idempotent SQLite persistence (`ON CONFLICT DO UPDATE`).
3. **Source Interoperability API (`interoperability.api:app`, port `8002`)** — Exposes dataset manifests, paginated extraction, validation, transformation, and transfer orchestration (`/interop/v1/transfer`).

### SQLite Databases (`DATA_PIPELINE_DB_PATH`)
- **Production DB:** `data/destination_lakehouse.db` (default when `DATA_PIPELINE_DB_PATH` is unset and `DATA_PIPELINE_TEST_MODE` is off).
- **Isolated Experiment DB:** `data/experiment_lakehouse.db` (used for controlled failure & forecasting experiments).
- **Isolated Test DB:** `data/test_destination_lakehouse.db` (used for automated `pytest` suites; `DATA_PIPELINE_TEST_MODE=true` blocks writes to production).

---

## 4. Quickstart & Running Services (PowerShell)

```powershell
cd D:\Data_pipeline_failure

# 1. Start Destination Receiver API (port 8001)
$env:DATA_PIPELINE_DB_PATH = "D:\Data_pipeline_failure\data\experiment_lakehouse.db"
& "D:\Data_pipeline_failure\.venv\Scripts\uvicorn.exe" destination.api:app --host 127.0.0.1 --port 8001

# 2. Start Source Interoperability API (port 8002)
& "D:\Data_pipeline_failure\.venv\Scripts\uvicorn.exe" interoperability.api:app --host 127.0.0.1 --port 8002

# 3. Start Observability API (port 8000)
& "D:\Data_pipeline_failure\.venv\Scripts\uvicorn.exe" backend.main:app --host 127.0.0.1 --port 8000
```

---

## 5. Unified CLI (`cli.py`) & Utility Scripts

```powershell
# System status & dataset record counts
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" cli.py status

# Run controlled failure experiment (isolated DB only)
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" cli.py run --dataset canonical_hospital_directory --sample-size 500 --mode TRUNCATION_LOSS --loss-pct 5.0 --database "D:\Data_pipeline_failure\data\test_destination_lakehouse.db"

# Root-cause diagnosis, forecasting, and lineage tracing
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" cli.py diagnose --run-id <RUN_ID>
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" cli.py forecast --dataset canonical_aadhar --horizon 30
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" cli.py lineage --attr coordinates --dataset canonical_hospital_directory
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" cli.py lineage --run-id <RUN_ID> --dataset canonical_hospital_directory

# Safe SQLite online backup & integrity check
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" scripts/backup_database.py --source "D:\Data_pipeline_failure\data\destination_lakehouse.db" --verify-integrity
```

---

## 6. Running Backend Tests

```powershell
$env:DATA_PIPELINE_DB_PATH = "D:\Data_pipeline_failure\data\test_destination_lakehouse.db"
$env:DATA_PIPELINE_TEST_MODE = "true"
& "D:\Data_pipeline_failure\.venv\Scripts\python.exe" -m pytest tests/ --ignore=tests/test_frontend_and_dashboard.py -q
```

---

## 7. Repository Layout

```text
D:\Data_pipeline_failure\
├── cli.py                          # Unified CLI orchestrator
├── backend/                        # Observability FastAPI app & data loader
├── destination/                    # Destination Receiver API & SQLite storage engine
├── interoperability/               # Source connectors, mapping, validation & transfer coordinator
├── failure_detector/               # Quality, baselines, stage tracking, RCA, forecasting, lineage & AI explainer
├── experiments/                    # Stage-aware failure injector & forecasting experiment suite
├── scripts/                        # Test DB init, online backup & legacy migration utilities
├── data/                           # Canonical CSVs, approved baselines & SQLite databases
├── reports/                        # Backend integration verification reports
└── tests/                          # Automated pytest suites
```
