"""
Unit and Integration Tests for Phase 7: Data Lineage & Downstream Impact.

Tests:
1. Lineage Graph DAG integrity, node types, edge types, and acyclicity.
2. Cycle detection rejection in DAG.
3. Upstream and downstream traversal accuracy.
4. Attribute lineage tracing (e.g., coordinates, beds, emergency_service).
5. Mermaid graph export syntax and completeness.
6. Downstream impact assessment on clean pipelines (ImpactLevel.NONE).
7. Downstream impact on coordinate corruption (Emergency Dispatch CRITICAL impact).
8. Downstream impact on bed capacity corruption (PM-JAY & HMIS impact).
9. Distinction between POTENTIAL and CONFIRMED impact scopes.
10. Blast radius calculations across all 5 government consumers.
11. Integration test: evaluate_from_storage_run against real destination database runs.
"""

import pytest

from destination.storage import SQLiteDestinationStorage
from failure_detector.lineage import (
    GovernmentDataLineageGraph,
    LineageNode,
    LineageEdge,
    LineageNodeType,
    EdgeType,
    ConsumerCriticality,
    ImpactLevel,
    ImpactScope,
    DownstreamConsumer,
    DownstreamImpactAssessor,
    build_default_lineage_graph,
)


# ---------------------------------------------------------------------------
# 1. Lineage Graph Structural Tests
# ---------------------------------------------------------------------------

class TestLineageGraphStructure:
    def test_default_graph_initialization(self):
        graph = build_default_lineage_graph()
        assert len(graph.nodes) > 20
        assert len(graph.edges) > 25
        assert len(graph.consumers) == 5

    def test_all_node_types_represented(self):
        graph = build_default_lineage_graph()
        node_types = {n.node_type for n in graph.nodes.values()}
        for expected_type in LineageNodeType:
            assert expected_type in node_types, f"Missing node type {expected_type}"

    def test_graph_is_acyclic(self):
        graph = build_default_lineage_graph()
        assert graph.is_acyclic() is True

    def test_cycle_detection(self):
        graph = build_default_lineage_graph()
        # Introduce an intentional cycle: DEST_HOSPITALS -> STAGE_EXTRACT
        graph.add_edge(LineageEdge(
            source_id="DEST_HOSPITALS",
            target_id="STAGE_EXTRACT",
            edge_type=EdgeType.FEEDS_INTO,
        ))
        assert graph.is_acyclic() is False

    def test_add_edge_unknown_source_raises(self):
        graph = build_default_lineage_graph()
        with pytest.raises(KeyError, match="Source node 'UNKNOWN_SRC'"):
            graph.add_edge(LineageEdge(
                source_id="UNKNOWN_SRC",
                target_id="DEST_HOSPITALS",
                edge_type=EdgeType.FEEDS_INTO,
            ))

    def test_add_edge_unknown_target_raises(self):
        graph = build_default_lineage_graph()
        with pytest.raises(KeyError, match="Target node 'UNKNOWN_TGT'"):
            graph.add_edge(LineageEdge(
                source_id="DEST_HOSPITALS",
                target_id="UNKNOWN_TGT",
                edge_type=EdgeType.FEEDS_INTO,
            ))


# ---------------------------------------------------------------------------
# 2. Graph Traversal & Attribute Tracing Tests
# ---------------------------------------------------------------------------

class TestLineageTraversals:
    def test_upstream_traversal_from_destination(self):
        graph = build_default_lineage_graph()
        upstream = graph.get_upstream("DEST_HOSPITALS")
        assert "STAGE_PERSIST" in upstream
        assert "STAGE_TRANSPORT" in upstream
        assert "STAGE_VALIDATE" in upstream
        assert "STAGE_TRANSFORM" in upstream
        assert "STAGE_EXTRACT" in upstream
        assert "SRC_HOSPITAL_CSV" in upstream

    def test_downstream_traversal_from_source(self):
        graph = build_default_lineage_graph()
        downstream = graph.get_downstream("SRC_HOSPITAL_CSV")
        assert "DEST_HOSPITALS" in downstream
        assert "DEST_QUARANTINE" in downstream
        assert "CONSUMER_EMERGENCY_MEDICAL_DISPATCH" in downstream
        assert "CONSUMER_NATIONAL_HEALTH_REGISTRY" in downstream

    def test_downstream_from_coordinates(self):
        graph = build_default_lineage_graph()
        downstream = graph.get_downstream("CANON_COORDINATES")
        # Emergency dispatch and National Health Registry both depend on coordinates
        assert "CONSUMER_EMERGENCY_MEDICAL_DISPATCH" in downstream
        assert "CONSUMER_NATIONAL_HEALTH_REGISTRY" in downstream

    def test_trace_attribute_lineage_valid(self):
        graph = build_default_lineage_graph()
        trace = graph.trace_attribute_lineage("coordinates")
        assert trace["canonical_field"] == "coordinates"
        assert "Raw: coordinates" in trace["upstream_source_fields"]
        # Critical fix: unrelated hospital fields must NOT pollute coordinates lineage
        assert "Raw: beds" not in trace["upstream_source_fields"]
        assert "Raw: doctors" not in trace["upstream_source_fields"]
        assert "Raw: entity_name" not in trace["upstream_source_fields"]
        assert "Raw: pincode" not in trace["upstream_source_fields"]
        assert any(s.startswith("Transform") for s in trace["upstream_pipeline_stages"])

        consumers = trace["downstream_consumers"]
        dispatch = next(c for c in consumers if c["consumer_id"] == "EMERGENCY_MEDICAL_DISPATCH")
        assert dispatch["is_required"] is True
        assert dispatch["criticality"] == ConsumerCriticality.CRITICAL.value
        # HMIS does not depend on coordinates
        assert not any(c["consumer_id"] == "DISTRICT_HEALTH_ANALYTICS" for c in consumers)

    def test_trace_attribute_lineage_unknown_raises(self):
        graph = build_default_lineage_graph()
        with pytest.raises(KeyError, match="Canonical attribute 'nonexistent_attr'"):
            graph.trace_attribute_lineage("nonexistent_attr")

    def test_find_all_paths(self):
        graph = build_default_lineage_graph()
        paths = graph.find_all_paths("SRC_HOSPITAL_CSV", "DEST_HOSPITALS")
        assert len(paths) >= 1
        for p in paths:
            assert p[0] == "SRC_HOSPITAL_CSV"
            assert p[-1] == "DEST_HOSPITALS"

    def test_to_mermaid_export(self):
        graph = build_default_lineage_graph()
        mermaid = graph.to_mermaid()
        assert mermaid.startswith("flowchart TD")
        assert "subgraph Downstream_Consumers" in mermaid
        assert "EMERGENCY_MEDICAL_DISPATCH" in mermaid
        assert "-->" in mermaid


# ---------------------------------------------------------------------------
# 3. Downstream Impact Assessor Tests
# ---------------------------------------------------------------------------

class TestDownstreamImpactAssessment:
    def test_clean_pipeline_has_no_impact(self):
        assessor = DownstreamImpactAssessor()
        assessment = assessor.evaluate_impact(
            run_id="TEST_RUN_CLEAN",
            total_expected_records=500,
            dropped_records_count=0,
            quarantined_records_count=0,
            compromised_attributes=[],
        )
        assert assessment.highest_impact_level == ImpactLevel.NONE
        assert assessment.impacted_consumer_count == 0
        assert assessment.overall_blast_radius_pct == 0.0
        assert assessment.dropped_records_count == 0

    def test_coordinate_corruption_impacts_emergency_dispatch(self):
        assessor = DownstreamImpactAssessor()
        assessment = assessor.evaluate_impact(
            run_id="TEST_RUN_COORD_DROP",
            total_expected_records=500,
            dropped_records_count=25,
            quarantined_records_count=25,
            compromised_attributes=["coordinates"],
        )
        # Emergency dispatch requires coordinates and has CRITICAL criticality
        dispatch_impact = next(
            c for c in assessment.consumer_impacts
            if c.consumer_id == "EMERGENCY_MEDICAL_DISPATCH"
        )
        assert dispatch_impact.criticality == ConsumerCriticality.CRITICAL
        assert dispatch_impact.impact_level in (ImpactLevel.CRITICAL, ImpactLevel.HIGH)
        assert "coordinates" in dispatch_impact.affected_required_fields
        assert "Ambulance" in dispatch_impact.operational_consequence

    def test_bed_capacity_corruption_impacts_insurance_and_hmis(self):
        assessor = DownstreamImpactAssessor()
        assessment = assessor.evaluate_impact(
            run_id="TEST_RUN_BEDS_NULL",
            total_expected_records=500,
            dropped_records_count=10,
            compromised_attributes=["beds"],
        )
        insurance_impact = next(
            c for c in assessment.consumer_impacts
            if c.consumer_id == "HEALTH_INSURANCE_CLAIMS"
        )
        hmis_impact = next(
            c for c in assessment.consumer_impacts
            if c.consumer_id == "DISTRICT_HEALTH_ANALYTICS"
        )
        assert "beds" in insurance_impact.affected_required_fields
        assert "beds" in hmis_impact.affected_required_fields

        # Emergency dispatch does NOT require bed capacity
        dispatch_impact = next(
            c for c in assessment.consumer_impacts
            if c.consumer_id == "EMERGENCY_MEDICAL_DISPATCH"
        )
        assert "beds" not in dispatch_impact.affected_required_fields

    def test_potential_vs_confirmed_scope(self):
        assessor = DownstreamImpactAssessor()
        # Potential: no actual dropped records, but theoretical blast radius evaluated
        potential_assess = assessor.evaluate_impact(
            total_expected_records=1000,
            dropped_records_count=0,
            compromised_attributes=["coordinates"],
            scope_override=ImpactScope.POTENTIAL,
        )
        assert potential_assess.consumer_impacts[0].impact_scope == ImpactScope.POTENTIAL

        # Confirmed: actual records dropped
        confirmed_assess = assessor.evaluate_impact(
            total_expected_records=1000,
            dropped_records_count=150,
            compromised_attributes=["coordinates"],
        )
        assert confirmed_assess.consumer_impacts[0].impact_scope == ImpactScope.CONFIRMED

    def test_catastrophic_loss_blast_radius(self):
        assessor = DownstreamImpactAssessor()
        # Loss of critical identity fields affects 100% of consumers
        assessment = assessor.evaluate_impact(
            total_expected_records=1000,
            dropped_records_count=300,
            compromised_attributes=["record_id", "entity_name", "state", "district"],
        )
        assert assessment.impacted_consumer_count == 5
        assert assessment.overall_blast_radius_pct == 100.0
        assert assessment.highest_impact_level == ImpactLevel.CRITICAL

    def test_affected_districts_formatting(self):
        assessor = DownstreamImpactAssessor()
        assessment = assessor.evaluate_impact(
            total_expected_records=500,
            dropped_records_count=20,
            compromised_attributes=["coordinates"],
            affected_districts=["South Andaman", "North and Middle Andaman"],
        )
        assert "South Andaman" in assessment.affected_districts
        dispatch = next(c for c in assessment.consumer_impacts if c.consumer_id == "EMERGENCY_MEDICAL_DISPATCH")
        assert "South Andaman" in dispatch.operational_consequence


# ---------------------------------------------------------------------------
# 4. Storage Integration Tests
# ---------------------------------------------------------------------------

class TestStorageIntegration:
    def test_evaluate_from_real_storage_run(self, tmp_path):
        storage = SQLiteDestinationStorage(db_path=tmp_path / "lineage_trunc.db")
        storage.create_run(
            run_id="LIN_TRUNC_5PCT",
            source_system="HOSPITAL_DIRECTORY",
            expected_records_count=500,
            dataset_name="canonical_hospital_directory",
        )
        storage.update_run(
            run_id="LIN_TRUNC_5PCT",
            status="COMPLETED_WITH_DISCREPANCIES",
            extracted_count=475,
            transformed_count=475,
            validated_count=475,
            rejected_count=0,
            sent_count=475,
            received_count=475,
            persisted_count=475,
        )
        assessor = DownstreamImpactAssessor()

        assessment = assessor.evaluate_from_storage_run("LIN_TRUNC_5PCT", storage)
        assert assessment.run_id == "LIN_TRUNC_5PCT"
        assert assessment.total_expected_records == 500
        assert assessment.dropped_records_count == 25  # 5% truncation
        assert assessment.record_loss_percentage == 5.0
        assert assessment.consumer_impacts[0].impact_scope == ImpactScope.CONFIRMED

    def test_evaluate_from_clean_storage_run(self, tmp_path):
        storage = SQLiteDestinationStorage(db_path=tmp_path / "lineage_clean.db")
        storage.create_run(
            run_id="LIN_CLEAN_01",
            source_system="HOSPITAL_DIRECTORY",
            expected_records_count=500,
            dataset_name="canonical_hospital_directory",
        )
        storage.update_run(
            run_id="LIN_CLEAN_01",
            status="COMPLETED",
            extracted_count=500,
            transformed_count=500,
            validated_count=500,
            rejected_count=0,
            sent_count=500,
            received_count=500,
            persisted_count=500,
        )
        assessor = DownstreamImpactAssessor()

        assessment = assessor.evaluate_from_storage_run("LIN_CLEAN_01", storage)
        assert assessment.run_id == "LIN_CLEAN_01"
        assert assessment.dropped_records_count == 0
        assert assessment.record_loss_percentage == 0.0
        assert assessment.highest_impact_level == ImpactLevel.NONE
        assert assessment.consumer_impacts[0].impact_scope == ImpactScope.POTENTIAL

    def test_evaluate_from_unknown_run_raises(self, tmp_path):
        storage = SQLiteDestinationStorage(db_path=tmp_path / "lineage_unknown.db")
        assessor = DownstreamImpactAssessor()

        with pytest.raises(KeyError, match="Run ID 'NONEXISTENT_RUN_999' not found"):
            assessor.evaluate_from_storage_run("NONEXISTENT_RUN_999", storage)


# ---------------------------------------------------------------------------
# 5. Four Independent Lineage Graphs, Exact Field Tracing & Non-Double-Counting
# ---------------------------------------------------------------------------

class TestFourIndependentLineageGraphs:
    def test_four_independent_disjoint_graphs(self):
        from failure_detector.lineage_registry import (
            LineageRegistry,
            list_registered_lineage_datasets,
        )

        registry = LineageRegistry()
        datasets = list_registered_lineage_datasets()
        assert datasets == [
            "canonical_hospital_directory",
            "canonical_aadhar",
            "canonical_aadhar_demographic",
            "commodity_stock_canonical",
        ]

        graphs = registry.get_all_graphs()
        assert len(graphs) == 4

        # Graphs must be separate objects with disjoint node IDs (no cross-dataset merge)
        for name, g in graphs.items():
            assert g.dataset_name == name
            assert g.is_acyclic() is True
            topo = g.topological_sort()
            assert len(topo) == len(g.nodes)

        names = list(graphs.keys())
        for i in range(len(names)):
            for j in range(i + 1, len(names)):
                overlap = set(graphs[names[i]].nodes.keys()) & set(graphs[names[j]].nodes.keys())
                assert overlap == set(), f"Graphs {names[i]} and {names[j]} must not share nodes: {overlap}"

    def test_consumers_configured_only_for_hospital_directory(self):
        from failure_detector.lineage_registry import get_lineage_graph

        hosp = get_lineage_graph("canonical_hospital_directory")
        assert len(hosp.consumers) == 5

        for ds in ("canonical_aadhar", "canonical_aadhar_demographic", "commodity_stock_canonical"):
            g = get_lineage_graph(ds)
            assert len(g.consumers) == 0, f"{ds} must not inherit hospital or fabricated consumers"

    def test_aadhaar_schemas_differ_and_rejects_obsolete_hospital_name(self):
        from failure_detector.lineage_registry import get_lineage_graph

        enrol = get_lineage_graph("aadhaar_enrolment")
        demo = get_lineage_graph("aadhaar_demographic")
        comm = get_lineage_graph("commodity_stock")

        assert "enrolment_age_0_5" in enrol.list_canonical_fields()
        assert "total_enrolments" in enrol.list_canonical_fields()
        assert "demographic_age_5_17" not in enrol.list_canonical_fields()

        assert "demographic_age_5_17" in demo.list_canonical_fields()
        assert "enrolment_age_0_5" not in demo.list_canonical_fields()
        assert "total_enrolments" not in demo.list_canonical_fields()

        assert "total_stock" in comm.list_canonical_fields()
        assert "coordinates" not in comm.list_canonical_fields()

        with pytest.raises(ValueError):
            get_lineage_graph("canonical_hospital")

    def test_all_canonical_fields_trace_cleanly_without_cross_contamination(self):
        from failure_detector.lineage_registry import get_lineage_graph, list_registered_lineage_datasets

        for ds in list_registered_lineage_datasets():
            g = get_lineage_graph(ds)
            for field in g.list_canonical_fields():
                trace = g.trace_attribute_lineage(field)
                assert trace["dataset_name"] == ds
                assert trace["canonical_field"] == field
                assert len(trace["upstream_source_fields"]) == 1, (
                    f"{ds}.{field} should map to 1 source field, got {trace['upstream_source_fields']}"
                )
                assert len(trace["upstream_pipeline_stages"]) == 5

    def test_topological_sort_rejects_cycle(self):
        from failure_detector.lineage_registry import LineageRegistry

        registry = LineageRegistry()
        g = registry.get_graph("canonical_aadhar")
        assert g.is_acyclic() is True
        g.add_edge(LineageEdge(
            source_id="DEST_AADHAAR_ENROLMENT_RECORDS",
            target_id="STAGE_AADHAAR_ENROL_EXTRACT",
            edge_type=EdgeType.FEEDS_INTO,
        ))
        assert g.is_acyclic() is False
        with pytest.raises(ValueError, match="Cycle detected"):
            g.topological_sort()


class TestCorrectedDownstreamImpactAndExplainer:
    def test_no_double_counting_of_quarantined_and_missing_records(self, tmp_path):
        from conftest import init_test_database_schema

        db_file = tmp_path / "impact_no_double_count.db"
        init_test_database_schema(db_file)
        storage = SQLiteDestinationStorage(db_path=db_file)

        # 100 expected: 85 persisted, 10 quarantined, 5 unexplained missing -> total unpersisted 15
        storage.create_run("RUN_NODBL_01", "HOSPITAL_DIRECTORY", expected_records_count=100, dataset_name="canonical_hospital_directory")
        storage.update_run(
            "RUN_NODBL_01",
            status="COMPLETED_WITH_DISCREPANCIES",
            persisted_count=85,
            extracted_count=95,
            transformed_count=95,
            validated_count=85,
            rejected_count=10,
            end_time="2026-04-01T00:00:00Z",
        )

        assessor = DownstreamImpactAssessor()
        assessment = assessor.evaluate_from_storage_run("RUN_NODBL_01", storage)
        assert assessment.persisted_records_count == 85
        assert assessment.quarantined_records_count == 10
        assert assessment.unexplained_missing_records_count == 5
        assert assessment.dropped_records_count == 15
        assert "external consumer impact" in assessment.external_impact_disclaimer.lower()

    def test_unrelated_consumers_not_impacted_by_field_only_defect(self):
        assessor = DownstreamImpactAssessor()
        assessment = assessor.evaluate_impact(
            run_id="RUN_BEDS_ONLY",
            total_expected_records=500,
            dropped_records_count=0,
            quarantined_records_count=0,
            compromised_attributes=["beds"],
            scope_override=ImpactScope.CONFIRMED,
            persisted_records_count=500,
            unexplained_missing_records_count=0,
        )
        dispatch = next(c for c in assessment.consumer_impacts if c.consumer_id == "EMERGENCY_MEDICAL_DISPATCH")
        insurance = next(c for c in assessment.consumer_impacts if c.consumer_id == "HEALTH_INSURANCE_CLAIMS")
        assert dispatch.impact_level == ImpactLevel.NONE
        assert dispatch.impact_score == 0.0
        assert insurance.impact_level in (ImpactLevel.HIGH, ImpactLevel.MEDIUM)

    def test_non_hospital_run_impact_has_zero_consumers(self, tmp_path):
        from conftest import init_test_database_schema

        db_file = tmp_path / "aadhaar_impact.db"
        init_test_database_schema(db_file)
        storage = SQLiteDestinationStorage(db_path=db_file)

        storage.create_run("RUN_AAD_01", "UIDAI_API", expected_records_count=200, dataset_name="canonical_aadhar")
        storage.update_run(
            "RUN_AAD_01",
            status="COMPLETED_WITH_DISCREPANCIES",
            persisted_count=180,
            extracted_count=200,
            validated_count=180,
            rejected_count=5,
            end_time="2026-04-01T00:00:00Z",
        )
        assessor = DownstreamImpactAssessor()
        assessment = assessor.evaluate_from_storage_run("RUN_AAD_01", storage)
        assert assessment.dataset_name == "canonical_aadhar"
        assert assessment.consumer_configuration_status == "UNCONFIGURED"
        assert assessment.total_consumer_count == 0
        assert assessment.impacted_consumer_count == 0
        assert assessment.unexplained_missing_records_count == 15
        assert assessment.quarantined_records_count == 5

    def test_ai_explainer_honest_missing_telemetry_and_dataset_scoping(self):
        from failure_detector.ai_explainer import AIExplainerService

        explainer = AIExplainerService()
        # Missing forecast and impact data should NOT fabricate hospital names
        exp_missing = explainer.explain_run(
            run_data={
                "run_id": "RUN_COMM_01",
                "dataset_name": "commodity_stock_canonical",
                "expected": 100,
                "persisted": 95,
                "rejected": 0,
                "missing": 5,
                "loss_rate_pct": 5.0,
                "status": "COMPLETED_WITH_DISCREPANCIES",
            },
            root_cause_data=None,
            lineage_impact_data=None,
            forecast_data=None,
        )
        assert exp_missing.dataset_name == "commodity_stock_canonical"
        assert "unavailable" in exp_missing.downstream_impact_summary.lower()
        assert "unavailable" in exp_missing.time_to_threshold_summary.lower()
        assert "Emergency Medical Dispatch" not in exp_missing.downstream_impact_summary
        assert len(exp_missing.missing_telemetry) >= 2

        # Non-hospital unconfigured consumer impact should report honestly
        exp_aadhaar = explainer.explain_run(
            run_data={
                "run_id": "RUN_AAD_02",
                "dataset_name": "canonical_aadhar",
                "expected": 100,
                "persisted": 96,
                "rejected": 4,
                "missing": 4,
                "loss_rate_pct": 4.0,
                "status": "COMPLETED_WITH_DISCREPANCIES",
            },
            lineage_impact_data={
                "dataset_name": "canonical_aadhar",
                "impacted_consumer_count": 0,
                "total_consumer_count": 0,
                "consumer_configuration_status": "UNCONFIGURED",
                "compromised_attributes": ["pincode"],
            },
            forecast_data={"status": "INSUFFICIENT_DATA", "narrative": "Insufficient runs for canonical_aadhar."},
        )
        assert "Aadhaar Enrolment" in exp_aadhaar.executive_summary
        assert "not configured" in exp_aadhaar.downstream_impact_summary.lower()
        assert "Emergency Medical Dispatch" not in exp_aadhaar.downstream_impact_summary
