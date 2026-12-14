"""
Test suite for Unified FastAPI Observability Backend (backend/main.py).
Tests all 5 primary dashboard API contracts, response schemas, and error cases.
"""

import pytest
from fastapi.testclient import TestClient
from backend.main import app


@pytest.fixture(scope="module")
def client():
    return TestClient(app)


def test_api_health(client):
    res = client.get("/api/health")
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "healthy"
    assert "GovData" in data["service"]


def test_dashboard_overview(client):
    res = client.get("/api/dashboard/overview")
    assert res.status_code == 200
    data = res.json()
    assert "total_runs" in data
    assert "data_quality_index" in data
    assert "loss_rate_pct" in data
    assert "pipeline_status" in data
    assert "severity_distribution" in data
    assert "recent_activity" in data
    assert isinstance(data["recent_activity"], list)


def test_list_runs(client):
    res = client.get("/api/runs")
    assert res.status_code == 200
    runs = res.json()
    assert isinstance(runs, list)
    if runs:
        assert "run_id" in runs[0]
        assert "status" in runs[0]


def test_anomalies_list_and_detail(client):
    res = client.get("/api/anomalies")
    assert res.status_code == 200
    anomalies = res.json()
    assert isinstance(anomalies, list)
    if anomalies:
        first = anomalies[0]
        assert "anomaly_id" in first
        assert "severity" in first
        assert "diagnosis" in first
        # Verify 9-point diagnosis panel structure
        diag = first["diagnosis"]
        assert "detected" in diag
        assert "expected_baseline" in diag
        assert "actual_observed" in diag
        assert "quantified_deviation" in diag
        assert "supporting_evidence" in diag
        assert "ranked_causes" in diag
        assert "plausibility_reasoning" in diag
        assert "missing_evidence" in diag
        assert "recommended_investigation_steps" in diag

        # Test single anomaly detail
        detail_res = client.get(f"/api/anomalies/{first['anomaly_id']}")
        assert detail_res.status_code == 200
        assert detail_res.json()["anomaly_id"] == first["anomaly_id"]


def test_anomaly_not_found(client):
    res = client.get("/api/anomalies/ANOM-NONEXISTENT_999")
    assert res.status_code == 404


def test_severity_endpoint(client):
    res = client.get("/api/severity")
    assert res.status_code == 200
    data = res.json()
    assert "snapshots" in data


def test_forecasting_endpoint(client):
    res = client.get("/api/forecasting?horizon=25")
    assert res.status_code == 200
    data = res.json()
    assert "winning_model" in data
    assert "forecast_horizon_runs" in data
    assert data["forecast_horizon_runs"] == 25
    assert "threshold_estimates" in data
    assert "projected_values" in data
    assert len(data["projected_values"]) == 25


def test_lineage_graph(client):
    res = client.get("/api/lineage/graph")
    assert res.status_code == 200
    data = res.json()
    assert "nodes" in data
    assert "edges" in data
    assert "mermaid" in data
    assert len(data["nodes"]) >= 5


def test_lineage_impact(client):
    runs_res = client.get("/api/runs")
    assert runs_res.status_code == 200
    runs = runs_res.json()
    if runs:
        hosp_runs = [
            r for r in runs
            if str(r.get("dataset_name") or "").lower() in ("canonical_hospital_directory", "hospital", "hospital_directory", "")
        ]
        target = hosp_runs[0] if hosp_runs else runs[0]
        run_id = target["run_id"]
        res = client.get(f"/api/runs/{run_id}/lineage-impact")
        assert res.status_code == 200
        data = res.json()
        assert "consumer_impacts" in data
        assert "overall_blast_radius_pct" in data
        if target in hosp_runs:
            assert len(data["consumer_impacts"]) >= 1
        else:
            assert isinstance(data["consumer_impacts"], list)


def test_ai_explanations(client):
    res = client.get("/api/explanations")
    assert res.status_code == 200
    data = res.json()
    assert "provider_mode" in data
    assert "executive_summary" in data
    assert "pipeline_condition" in data
    assert "cited_metrics" in data
    assert "immediate_actions" in data
    assert "preventive_controls" in data


def test_prevention_playbook(client):
    res = client.get("/api/prevention")
    assert res.status_code == 200
    data = res.json()
    assert "preventive_controls" in data
    assert len(data["preventive_controls"]) >= 1


def test_list_datasets_and_independent_lineage_endpoints(client):
    ds_res = client.get("/api/datasets")
    assert ds_res.status_code == 200
    datasets = ds_res.json()["datasets"]
    names = [d["dataset_name"] for d in datasets]
    assert names == [
        "canonical_hospital_directory",
        "canonical_aadhar",
        "canonical_aadhar_demographic",
        "commodity_stock_canonical",
    ]

    # Each dataset returns its own isolated lineage graph
    enrol_res = client.get("/api/lineage/graph?dataset_name=canonical_aadhar")
    assert enrol_res.status_code == 200
    enrol_data = enrol_res.json()
    assert enrol_data["dataset_name"] == "canonical_aadhar"
    assert enrol_data["consumers_configured"] == 0
    assert "enrolment_age_0_5" in enrol_data["canonical_fields"]
    assert "beds" not in enrol_data["canonical_fields"]

    comm_trace = client.get("/api/lineage/trace/total_stock?dataset_name=commodity_stock_canonical")
    assert comm_trace.status_code == 200
    t_data = comm_trace.json()
    assert t_data["dataset_name"] == "commodity_stock_canonical"
    assert t_data["upstream_source_fields"] == ["Raw: total_stock"]
    assert t_data["downstream_consumers"] == []

    # Obsolete canonical_hospital identifier rejected cleanly with 400
    bad_res = client.get("/api/lineage/graph?dataset_name=canonical_hospital")
    assert bad_res.status_code == 400


def test_dataset_isolated_forecasting_endpoint(client):
    res = client.get("/api/forecasting?horizon=10&dataset_name=canonical_hospital_directory")
    assert res.status_code == 200
    data = res.json()
    assert data["dataset_name"] == "canonical_hospital_directory"
    assert "run_ids_used" in data
    assert "dqi_source" in data
    assert "threshold_policy" in data

    bad = client.get("/api/forecasting?dataset_name=canonical_hospital")
    assert bad.status_code == 400
