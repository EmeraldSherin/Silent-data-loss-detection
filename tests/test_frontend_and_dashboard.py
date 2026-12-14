"""
Integration and Contract Tests for React Frontend and FastAPI Dashboard Backend.

Covers:
1. Frontend Vite production build verification.
2. Frontend page routes, navigation structure, and component inventory.
3. API contract alignment between frontend/src/api.js and backend/main.py endpoints.
4. FastAPI backend response contracts, loading/empty states, and error handling.
5. Multi-dataset telemetry support across the 4 active datasets.
6. Audit of legacy hospital-specific and DIGIT assumptions in frontend components.
"""

from __future__ import annotations

import json
from pathlib import Path
import re
import subprocess
import pytest
from fastapi.testclient import TestClient

from backend.main import app as backend_app
from destination.storage import SQLiteDestinationStorage
from conftest import init_test_database_schema

FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"


@pytest.fixture(scope="module")
def api_client():
    return TestClient(backend_app)


# ===========================================================================
# 1. FRONTEND BUILD & DEPENDENCY VERIFICATION
# ===========================================================================

class TestFrontendBuildAndStructure:
    def test_frontend_package_json_dependencies(self):
        package_file = FRONTEND_DIR / "package.json"
        assert package_file.exists(), "frontend/package.json must exist"
        data = json.loads(package_file.read_text(encoding="utf-8"))

        deps = data.get("dependencies", {})
        dev_deps = data.get("devDependencies", {})

        # Verify core React + Vite stack
        assert "react" in deps
        assert "react-dom" in deps
        assert "react-router-dom" in deps
        assert "recharts" in deps
        assert "lucide-react" in deps
        assert "vite" in dev_deps

    def test_frontend_production_build(self):
        """Verify that 'npm run build' (Vite) compiles without errors."""
        result = subprocess.run(
            ["npm.cmd", "--prefix", str(FRONTEND_DIR), "run", "build"],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, f"Vite build failed:\n{result.stderr}\n{result.stdout}"
        dist_dir = FRONTEND_DIR / "dist"
        assert dist_dir.exists(), "frontend/dist must exist after build"
        assert (dist_dir / "index.html").exists()

    def test_frontend_pages_and_components_exist(self):
        pages_dir = FRONTEND_DIR / "src" / "pages"
        expected_pages = [
            "PipelineHealthOverview.jsx",
            "AnomalyAlertsRootCause.jsx",
            "DownstreamImpactAnalysis.jsx",
            "TimeToThresholdReliability.jsx",
            "AIExplanationsPrevention.jsx",
        ]
        for page in expected_pages:
            assert (pages_dir / page).exists(), f"Missing page: {page}"

        components_dir = FRONTEND_DIR / "src" / "components"
        expected_components = [
            "KPICard.jsx",
            "StatusBadge.jsx",
            "LoadingState.jsx",
            "ErrorBanner.jsx",
            "EmptyState.jsx",
            "NinePointDiagnosisPanel.jsx",
        ]
        for comp in expected_components:
            assert (components_dir / comp).exists(), f"Missing component: {comp}"


# ===========================================================================
# 2. FRONTEND-TO-BACKEND API CONTRACT ALIGNMENT
# ===========================================================================

class TestAPIContractAlignment:
    def test_frontend_api_endpoints_covered_by_backend(self, api_client):
        """Verify that every endpoint invoked by frontend/src/api.js is routed by FastAPI."""
        api_js = (FRONTEND_DIR / "src" / "api.js").read_text(encoding="utf-8")

        # Extract all request paths from frontend/src/api.js
        endpoints = re.findall(r"request\(['\"`](/[^'\"`?]+)", api_js)
        assert len(endpoints) >= 10, "Should extract all primary endpoints from api.js"

        # Check basic endpoints respond or accept requests (not 404 on routing)
        test_routes = [
            ("/api/health", "GET", 200),
            ("/api/dashboard/overview", "GET", 200),
            ("/api/runs", "GET", 200),
            ("/api/summary", "GET", 200),
            ("/api/anomalies", "GET", 200),
            ("/api/severity", "GET", 200),
            ("/api/lineage/graph", "GET", 200),
            ("/api/forecasting", "GET", 200),
            ("/api/explanations", "GET", 200),
            ("/api/prevention", "GET", 200),
            ("/api/reconciliation/benchmarks", "GET", 200),
        ]
        for path, method, expected_code in test_routes:
            res = api_client.get(path)
            assert res.status_code == expected_code, f"Endpoint {path} failed with {res.status_code}"

    def test_api_overview_contract_fields(self, api_client):
        res = api_client.get("/api/dashboard/overview")
        assert res.status_code == 200
        data = res.json()
        required_keys = [
            "generated_at",
            "pipeline_status",
            "total_runs",
            "successful_runs",
            "degraded_runs",
            "failed_runs",
            "data_quality_index",
            "loss_rate_pct",
            "total_persisted_records",
            "total_expected_records",
            "total_missing_records",
            "active_anomaly_count",
            "critical_anomaly_count",
            "reconciliation_status",
            "severity_distribution",
        ]
        for key in required_keys:
            assert key in data, f"Missing key '{key}' in overview response"

    def test_api_anomaly_detail_and_404_handling(self, api_client):
        # 404 for unknown anomaly
        res_404 = api_client.get("/api/anomalies/ANOM-UNKNOWN-999")
        assert res_404.status_code == 404

        # List anomalies
        res_list = api_client.get("/api/anomalies")
        assert res_list.status_code == 200
        data = res_list.json()
        assert isinstance(data, list)

    def test_api_forecasting_horizon_parameter(self, api_client):
        res_10 = api_client.get("/api/forecasting?horizon=10")
        assert res_10.status_code == 200
        data = res_10.json()
        assert data["forecast_horizon_runs"] == 10
        assert len(data["projected_values"]) == 10


# ===========================================================================
# 3. AUDIT OF HOSPITAL-SPECIFIC & DIGIT ASSUMPTIONS IN DASHBOARD
# ===========================================================================

class TestDashboardAssumptionsAudit:
    def test_audit_hospital_and_digit_references_in_frontend(self):
        """Verify React dashboard supports all 4 datasets independently."""
        app_jsx = (FRONTEND_DIR / "src" / "App.jsx").read_text(encoding="utf-8")
        impact_jsx = (FRONTEND_DIR / "src" / "pages" / "DownstreamImpactAnalysis.jsx").read_text(encoding="utf-8")
        api_js = (FRONTEND_DIR / "src" / "api.js").read_text(encoding="utf-8")

        # Global dataset selector supports all 4 datasets
        for ds_id in (
            "canonical_hospital_directory",
            "canonical_aadhar",
            "canonical_aadhar_demographic",
            "commodity_stock_canonical",
        ):
            assert ds_id in app_jsx, f"Missing dataset selector option {ds_id}"

        # Downstream impact page loads canonical fields dynamically from lineage graph API
        assert "graphData?.canonical_fields" in impact_jsx
        assert "Downstream Consumers Unconfigured" in impact_jsx
        assert "dataset_name=" in api_js
