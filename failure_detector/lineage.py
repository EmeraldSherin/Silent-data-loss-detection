"""

Data_pipeline_failure/failure_detector/lineage.py
Phase 7: Reusable Data Lineage Graph and Downstream Impact Analysis Engine.

Builds independent, dataset-specific Directed Acyclic Graphs (DAGs):
  Source Dataset
    -> Actual Source Fields -> Canonical Schema Fields (1-to-1 / explicit aliases)
    -> Pipeline Stages (Extract -> Transform -> Validate -> Transport -> Persist)
    -> Destination Lakehouse Stores (Primary, Quarantine, Stage Ledger)
    -> Configured Downstream Consumers (strictly dataset-scoped)

Features:
  - Reusable lineage graph engine powering four independent dataset DAGs.
  - Cycle detection and Kahn's topological sorting.
  - Exact field-level lineage tracing (zero cross-field contamination).
  - Distinction between POTENTIAL impact (modeled blast radius) and
    CONFIRMED impact (observed pipeline data degradation; external consumer
    delivery is not independently verified).
  - Non-double-counting record reconciliation combining stage ledger,
    quarantine, quality profile, and root-cause evidence.
  - Mermaid diagram generation per independent dataset graph.
"""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
from enum import Enum
import json
from typing import Any, Dict, List, Optional, Set, Tuple

from pydantic import BaseModel, Field

from failure_detector.dataset_lineage_config import (
    DatasetLineageConfig,
    DownstreamConsumerConfig,
    HOSPITAL_DIRECTORY_CONFIG,
    get_dataset_lineage_config,
    get_source_csv_row_count,
)
from interoperability.mapping import normalize_dataset_name


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class LineageNodeType(str, Enum):
    SOURCE_DATASET = "SOURCE_DATASET"
    SOURCE_FIELD = "SOURCE_FIELD"
    PIPELINE_STAGE = "PIPELINE_STAGE"
    CANONICAL_FIELD = "CANONICAL_FIELD"
    DESTINATION_STORE = "DESTINATION_STORE"
    DOWNSTREAM_CONSUMER = "DOWNSTREAM_CONSUMER"


class EdgeType(str, Enum):
    EXTRACTS_FROM = "EXTRACTS_FROM"
    MAPS_TO = "MAPS_TO"
    VALIDATES = "VALIDATES"
    PERSISTS_IN = "PERSISTS_IN"
    FEEDS_INTO = "FEEDS_INTO"
    DEPENDS_ON = "DEPENDS_ON"


class ConsumerCriticality(str, Enum):
    CRITICAL = "CRITICAL"   # Life-safety impact (e.g. emergency dispatch)
    HIGH = "HIGH"           # Major regulatory / operational disruption (e.g. registry, vaccine logistics)
    MEDIUM = "MEDIUM"       # Analytical / planning distortion (e.g. quarterly HMIS)
    LOW = "LOW"             # Non-urgent reporting


class ImpactLevel(str, Enum):
    NONE = "NONE"
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class ImpactScope(str, Enum):
    POTENTIAL = "POTENTIAL"  # Architectural dependency / potential blast radius
    CONFIRMED = "CONFIRMED"  # Realized loss / quarantined records observed in actual run


# ---------------------------------------------------------------------------
# Pydantic Models
# ---------------------------------------------------------------------------

class LineageNode(BaseModel):
    node_id: str
    name: str
    node_type: LineageNodeType
    description: str = ""
    metadata: Dict[str, Any] = Field(default_factory=dict)


class LineageEdge(BaseModel):
    source_id: str
    target_id: str
    edge_type: EdgeType
    description: str = ""


class DownstreamConsumer(BaseModel):
    consumer_id: str
    name: str
    agency: str
    criticality: ConsumerCriticality
    description: str
    required_fields: List[str]
    optional_fields: List[str] = Field(default_factory=list)
    consequence_template: str
    mitigation_playbook: str


class ConsumerImpactDetail(BaseModel):
    consumer_id: str
    consumer_name: str
    agency: str
    criticality: ConsumerCriticality
    impact_level: ImpactLevel
    impact_scope: ImpactScope
    impact_score: float = Field(..., description="Calculated impact score from 0.0 to 100.0")
    affected_required_fields: List[str]
    affected_optional_fields: List[str]
    required_fields_lost_ratio: float
    operational_consequence: str
    mitigation_action: str


class DownstreamImpactAssessment(BaseModel):
    run_id: Optional[str] = None
    dataset_name: str = "canonical_hospital_directory"
    source_system: str = "HOSPITAL_DIRECTORY"
    evaluated_at: str
    total_expected_records: int
    persisted_records_count: int = 0
    dropped_records_count: int
    unexplained_missing_records_count: int = 0
    quarantined_records_count: int
    duplicate_records_count: int = 0
    unexpected_records_count: int = 0
    record_loss_percentage: float
    compromised_attributes: List[str]
    affected_districts: List[str] = Field(default_factory=list)
    highest_impact_level: ImpactLevel
    impacted_consumer_count: int
    total_consumer_count: int
    overall_blast_radius_pct: float
    consumer_configuration_status: str = "CONFIGURED"
    consumer_impacts: List[ConsumerImpactDetail]
    stage_evidence: Dict[str, Any] = Field(default_factory=dict)
    external_impact_disclaimer: str = (
        "Modeled downstream impact only; external consumer impact is not independently verified."
    )
    executive_summary: str
    mitigation_summary: List[str]


# ---------------------------------------------------------------------------
# Default Government Consumer Catalog
# ---------------------------------------------------------------------------

DEFAULT_GOVERNMENT_CONSUMERS: List[DownstreamConsumer] = [
    DownstreamConsumer(
        consumer_id="EMERGENCY_MEDICAL_DISPATCH",
        name="Emergency Medical Dispatch (108/102)",
        agency="National Health Mission & State Emergency Management Services",
        criticality=ConsumerCriticality.CRITICAL,
        description="Real-time Computer-Aided Dispatch (CAD) for ambulances routing emergency and trauma patients to operational facilities.",
        required_fields=["record_id", "entity_name", "coordinates", "emergency_service", "state", "district"],
        optional_fields=["pincode", "care_type"],
        consequence_template="Ambulance dispatch CAD engine fails to locate emergency facilities or routes critical trauma patients to facilities lacking active 24/7 emergency service.",
        mitigation_playbook="Lock CAD routing engine to last verified geospatial snapshot. Immediately route critical emergencies to verified tertiary regional hospitals and block dispatch updates for unverified coordinates.",
    ),
    DownstreamConsumer(
        consumer_id="NATIONAL_HEALTH_REGISTRY",
        name="National Health Facility Registry (HFR / OpenHIE)",
        agency="National Health Authority (NHA) / MoHFW",
        criticality=ConsumerCriticality.HIGH,
        description="Unified national digital directory establishing single source of truth across federal and state health systems (OpenHIE Facility Registry standard).",
        required_fields=["record_id", "entity_name", "state", "district", "coordinates", "category", "care_type"],
        optional_fields=["beds", "doctors", "pincode"],
        consequence_template="Registry sync drift across federated state nodes; downstream applications query outdated or missing facility identifiers.",
        mitigation_playbook="Halt automated sync replication to state federated nodes. Mark dropped record IDs in provisional audit ledger and request authoritative batch reload.",
    ),
    DownstreamConsumer(
        consumer_id="IMMUNIZATION_COLD_CHAIN",
        name="Immunization & Cold Chain Logistics (eVIN / UIP)",
        agency="Universal Immunization Programme",
        criticality=ConsumerCriticality.HIGH,
        description="Vaccine supply chain and cold chain point allocation monitoring temperature-sensitive vaccine stocks across districts.",
        required_fields=["record_id", "entity_name", "state", "district", "care_type", "pincode"],
        optional_fields=["coordinates", "subdistrict"],
        consequence_template="Vaccine replenishment session dispatch failure; cold chain points dropped from distribution scheduling.",
        mitigation_playbook="Redirect vaccine batch delivery to nearest verified district medical store depot (DMSD); hold last-mile sub-center re-allocations.",
    ),
    DownstreamConsumer(
        consumer_id="HEALTH_INSURANCE_CLAIMS",
        name="PM-JAY Health Insurance Empanelment & Claims",
        agency="National Health Authority (AB PM-JAY)",
        criticality=ConsumerCriticality.HIGH,
        description="Empanelled health care provider verification engine for cashless patient claim pre-authorization and fraud detection.",
        required_fields=["record_id", "entity_name", "category", "care_type", "beds", "state", "district"],
        optional_fields=["doctors", "coordinates"],
        consequence_template="Legitimate patient claims blocked at hospital admission; false positive fraud alarms triggered due to unverified facility bed capacity.",
        mitigation_playbook="Temporarily exempt affected facility IDs from automated pre-auth blocking; queue transactions into retroactive manual audit bucket.",
    ),
    DownstreamConsumer(
        consumer_id="DISTRICT_HEALTH_ANALYTICS",
        name="District Public Health Analytics & Planning (HMIS)",
        agency="Directorate of Health Services (State/District)",
        criticality=ConsumerCriticality.MEDIUM,
        description="District epidemiological monitoring, infrastructure gap planning, and bed-to-population resource allocation dashboards.",
        required_fields=["record_id", "state", "district", "beds", "doctors", "category"],
        optional_fields=["subdistrict", "care_type"],
        consequence_template="District healthcare capacity indicators distorted; miscalculated bed/doctor ratios misguide state infrastructure capital allocation.",
        mitigation_playbook="Annotate district analytics dashboards with data completeness caveat flags; substitute missing metrics with prior verified quarterly baseline.",
    ),
]


# ---------------------------------------------------------------------------
# Data Lineage Graph Engine
# ---------------------------------------------------------------------------

class GovernmentDataLineageGraph:
    """
    Directed Acyclic Graph (DAG) representing the complete lineage from
    source CSV records through transformation/validation stages to canonical
    schema and downstream government consuming applications.
    """

    def __init__(
        self,
        dataset_name: str = "canonical_hospital_directory",
        source_file: str = "canonical_hospital_directory.csv",
        source_system: str = "HOSPITAL_DIRECTORY",
        field_aliases: Optional[Dict[str, str]] = None,
        node_prefix: str = "",
    ) -> None:
        self.dataset_name = dataset_name
        self.source_file = source_file
        self.source_system = source_system
        self.node_prefix = node_prefix
        self.field_aliases: Dict[str, str] = {
            k.lower(): v.lower() for k, v in (field_aliases or {}).items()
        }
        self.nodes: Dict[str, LineageNode] = {}
        self.edges: List[LineageEdge] = []
        # Adjacency structures
        self._adj: Dict[str, Set[str]] = {}          # node_id -> set of target_ids
        self._rev_adj: Dict[str, Set[str]] = {}      # node_id -> set of source_ids
        self.consumers: Dict[str, DownstreamConsumer] = {}
        self._ordered_stage_ids: List[str] = []

    def add_node(self, node: LineageNode) -> None:
        self.nodes[node.node_id] = node
        if node.node_id not in self._adj:
            self._adj[node.node_id] = set()
        if node.node_id not in self._rev_adj:
            self._rev_adj[node.node_id] = set()

    def add_edge(self, edge: LineageEdge) -> None:
        if edge.source_id not in self.nodes:
            raise KeyError(f"Source node '{edge.source_id}' does not exist in graph.")
        if edge.target_id not in self.nodes:
            raise KeyError(f"Target node '{edge.target_id}' does not exist in graph.")

        self.edges.append(edge)
        self._adj[edge.source_id].add(edge.target_id)
        self._rev_adj[edge.target_id].add(edge.source_id)

    def register_consumer(self, consumer: DownstreamConsumer) -> None:
        self.consumers[consumer.consumer_id] = consumer

    def get_node(self, node_id: str) -> Optional[LineageNode]:
        return self.nodes.get(node_id)

    def get_downstream(self, node_id: str) -> List[str]:
        """Return all reachable descendant node IDs using BFS traversal."""
        if node_id not in self.nodes:
            return []
        visited: Set[str] = set()
        queue = deque([node_id])
        while queue:
            curr = queue.popleft()
            for neighbor in self._adj.get(curr, set()):
                if neighbor not in visited:
                    visited.add(neighbor)
                    queue.append(neighbor)
        return list(visited)

    def get_upstream(self, node_id: str) -> List[str]:
        """Return all reachable ancestor node IDs using BFS traversal."""
        if node_id not in self.nodes:
            return []
        visited: Set[str] = set()
        queue = deque([node_id])
        while queue:
            curr = queue.popleft()
            for neighbor in self._rev_adj.get(curr, set()):
                if neighbor not in visited:
                    visited.add(neighbor)
                    queue.append(neighbor)
        return list(visited)

    def find_all_paths(self, start_id: str, end_id: str) -> List[List[str]]:
        """Find all directed simple paths between two nodes."""
        if start_id not in self.nodes or end_id not in self.nodes:
            return []
        paths: List[List[str]] = []

        def dfs(current: str, target: str, current_path: List[str]) -> None:
            if current == target:
                paths.append(list(current_path))
                return
            for neighbor in self._adj.get(current, set()):
                if neighbor not in current_path:  # Prevent cycles
                    current_path.append(neighbor)
                    dfs(neighbor, target, current_path)
                    current_path.pop()

        dfs(start_id, end_id, [start_id])
        return paths

    def topological_sort(self) -> List[str]:
        """Return topological ordering via Kahn's algorithm; raises ValueError on cycles."""
        in_degree: Dict[str, int] = {n: len(self._rev_adj.get(n, set())) for n in self.nodes}
        queue = deque(sorted([n for n, deg in in_degree.items() if deg == 0]))
        order: List[str] = []

        while queue:
            node = queue.popleft()
            order.append(node)
            for neighbor in sorted(self._adj.get(node, set())):
                in_degree[neighbor] -= 1
                if in_degree[neighbor] == 0:
                    queue.append(neighbor)

        if len(order) != len(self.nodes):
            raise ValueError(f"Cycle detected in lineage graph for dataset '{self.dataset_name}'.")
        return order

    def is_acyclic(self) -> bool:
        """Kahn's algorithm to verify that the graph is a valid DAG."""
        try:
            self.topological_sort()
            return True
        except ValueError:
            return False

    def list_canonical_fields(self) -> List[str]:
        """Return canonical attribute names represented in this graph."""
        return [
            node.metadata["canonical_field"]
            if "canonical_field" in node.metadata
            else node.name.replace("Canonical: ", "").strip()
            for node in self.nodes.values()
            if node.node_type == LineageNodeType.CANONICAL_FIELD
        ]

    def _canon_node_id(self, field_name: str) -> str:
        return f"{self.node_prefix}CANON_{field_name.upper()}"

    def resolve_canonical_field(self, field_name: str) -> Optional[str]:
        """Normalize a canonical or known raw alias to its canonical field name in this graph."""
        if not field_name:
            return None
        cleaned = field_name.strip().lower()
        if self._canon_node_id(cleaned) in self.nodes:
            return cleaned
        mapped = self.field_aliases.get(cleaned)
        if mapped and self._canon_node_id(mapped) in self.nodes:
            return mapped
        return None

    def trace_attribute_lineage(self, canonical_field: str) -> Dict[str, Any]:
        """
        Trace the exact upstream source field(s), pipeline stages, and downstream
        consumers for a specific canonical attribute without unrelated cross-field edges.
        """
        resolved_field = self.resolve_canonical_field(canonical_field) or canonical_field.strip().lower()
        canon_node_id = self._canon_node_id(resolved_field)
        if canon_node_id not in self.nodes:
            raise KeyError(f"Canonical attribute '{canonical_field}' not found in lineage graph.")

        upstream_ids = self.get_upstream(canon_node_id)
        downstream_ids = self.get_downstream(canon_node_id)

        source_fields = sorted([
            self.nodes[nid].name for nid in upstream_ids
            if self.nodes[nid].node_type == LineageNodeType.SOURCE_FIELD
        ])
        source_field_aliases: List[str] = []
        for nid in upstream_ids:
            if self.nodes[nid].node_type == LineageNodeType.SOURCE_FIELD:
                source_field_aliases.extend(self.nodes[nid].metadata.get("aliases", []))

        if self._ordered_stage_ids:
            stages = [
                self.nodes[sid].name
                for sid in self._ordered_stage_ids
                if sid in self.nodes
            ]
        else:
            stages = [
                self.nodes[nid].name for nid in upstream_ids
                if self.nodes[nid].node_type == LineageNodeType.PIPELINE_STAGE
            ]

        consumers = sorted(
            [
                self.consumers[nid.replace("CONSUMER_", "")]
                for nid in downstream_ids
                if nid.replace("CONSUMER_", "") in self.consumers
            ],
            key=lambda c: c.consumer_id,
        )

        return {
            "dataset_name": self.dataset_name,
            "canonical_field": resolved_field,
            "canonical_node_id": canon_node_id,
            "upstream_source_fields": source_fields,
            "known_source_aliases": sorted(set(source_field_aliases)),
            "upstream_pipeline_stages": stages,
            "downstream_consumers": [
                {
                    "consumer_id": c.consumer_id,
                    "name": c.name,
                    "criticality": c.criticality.value,
                    "is_required": resolved_field in c.required_fields,
                }
                for c in consumers
            ],
        }

    def to_mermaid(self) -> str:
        """Generate GitHub-compatible Mermaid flowchart definition."""
        lines = ["flowchart TD"]
        # Group nodes by type
        nodes_by_type: Dict[LineageNodeType, List[LineageNode]] = {}
        for node in self.nodes.values():
            nodes_by_type.setdefault(node.node_type, []).append(node)

        # Emit subgraphs for aesthetic rendering
        subgraph_names = {
            LineageNodeType.SOURCE_DATASET: "Sources",
            LineageNodeType.SOURCE_FIELD: "Raw_Source_Fields",
            LineageNodeType.PIPELINE_STAGE: "Pipeline_Stages",
            LineageNodeType.CANONICAL_FIELD: "Canonical_Schema",
            LineageNodeType.DESTINATION_STORE: "Destination_Storage",
            LineageNodeType.DOWNSTREAM_CONSUMER: "Downstream_Consumers",
        }

        for ntype, title in subgraph_names.items():
            if ntype in nodes_by_type:
                lines.append(f'    subgraph {title}["{title.replace("_", " ")}"]')
                for node in sorted(nodes_by_type[ntype], key=lambda x: x.node_id):
                    clean_name = node.name.replace('"', "'")
                    lines.append(f'        {node.node_id}["{clean_name}"]')
                lines.append("    end")

        lines.append("")
        # Emit edges
        for edge in self.edges:
            lines.append(f"    {edge.source_id} --> {edge.target_id}")

        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Default Graph Factory
# ---------------------------------------------------------------------------

def _to_downstream_consumer(cfg: DownstreamConsumerConfig) -> DownstreamConsumer:
    return DownstreamConsumer(
        consumer_id=cfg.consumer_id,
        name=cfg.name,
        agency=cfg.agency,
        criticality=ConsumerCriticality(cfg.criticality),
        description=cfg.description,
        required_fields=list(cfg.required_fields),
        optional_fields=list(cfg.optional_fields),
        consequence_template=cfg.consequence_template,
        mitigation_playbook=cfg.mitigation_playbook,
    )


def build_lineage_graph_for_config(config: DatasetLineageConfig) -> GovernmentDataLineageGraph:
    """
    Reusable lineage graph builder for any single independent canonical dataset.

    Constructs:
      - Stage spine: Source -> Extract -> Transform -> Validate -> Transport -> Persist -> Destination Stores
      - Exact field-level edges: Source -> Raw Field -> Canonical Field -> Dependent Consumers (if configured)
    Without connecting unrelated raw fields to every canonical field or connecting
    consumers via a fan-in shortcut that falsely attributes unrelated fields.
    """
    actual_rows = get_source_csv_row_count(config)
    g = GovernmentDataLineageGraph(
        dataset_name=config.dataset_name,
        source_file=config.source_file,
        source_system=config.source_system,
        field_aliases=config.field_aliases,
        node_prefix=config.node_prefix,
    )

    # 1. Source Dataset node
    g.add_node(LineageNode(
        node_id=config.source_node_id,
        name=f"Source: {config.source_file}",
        node_type=LineageNodeType.SOURCE_DATASET,
        description=f"{config.display_name} canonical source dataset ({actual_rows:,} records).",
        metadata={
            "dataset_name": config.dataset_name,
            "source_system": config.source_system,
            "identifier_field": config.identifier_field,
            "actual_row_count": actual_rows,
        },
    ))

    # 2. Pipeline Processing Stages (dataset spine)
    pfx = config.stage_prefix
    stage_specs = [
        (f"{pfx}_EXTRACT", "Extract (CSV Connector)"),
        (f"{pfx}_TRANSFORM", "Transform (SchemaMapper)"),
        (f"{pfx}_VALIDATE", "Validate (CanonicalValidator)"),
        (f"{pfx}_TRANSPORT", "Transport (HTTP/Sync Transport)"),
        (f"{pfx}_PERSIST", "Persist (Destination Storage)"),
    ]
    g._ordered_stage_ids = [sid for sid, _ in stage_specs]
    for sid, sname in stage_specs:
        g.add_node(LineageNode(
            node_id=sid,
            name=sname,
            node_type=LineageNodeType.PIPELINE_STAGE,
            metadata={"dataset_name": config.dataset_name},
        ))

    g.add_edge(LineageEdge(
        source_id=config.source_node_id,
        target_id=f"{pfx}_EXTRACT",
        edge_type=EdgeType.EXTRACTS_FROM,
        description=f"Extracts {config.identifier_field} rows from {config.source_file}",
    ))
    for prev_sid, next_sid in zip(g._ordered_stage_ids[:-1], g._ordered_stage_ids[1:]):
        g.add_edge(LineageEdge(
            source_id=prev_sid,
            target_id=next_sid,
            edge_type=EdgeType.FEEDS_INTO,
        ))

    # 3. Exact Field-Level Lineage (Source Field -> Canonical Field)
    canonical_pairs: List[Tuple[str, str]] = []
    for fm in config.field_mappings:
        raw_node_id = f"{config.node_prefix}RAW_{fm.source_field.upper()}"
        canon_node_id = f"{config.node_prefix}CANON_{fm.canonical_field.upper()}"

        if raw_node_id not in g.nodes:
            g.add_node(LineageNode(
                node_id=raw_node_id,
                name=f"Raw: {fm.source_field}",
                node_type=LineageNodeType.SOURCE_FIELD,
                metadata={
                    "dataset_name": config.dataset_name,
                    "source_field": fm.source_field,
                    "aliases": list(fm.aliases),
                },
            ))
            g.add_edge(LineageEdge(
                source_id=config.source_node_id,
                target_id=raw_node_id,
                edge_type=EdgeType.EXTRACTS_FROM,
            ))

        if canon_node_id not in g.nodes:
            g.add_node(LineageNode(
                node_id=canon_node_id,
                name=f"Canonical: {fm.canonical_field}",
                node_type=LineageNodeType.CANONICAL_FIELD,
                metadata={
                    "dataset_name": config.dataset_name,
                    "canonical_field": fm.canonical_field,
                    "destination_store": config.destination_primary_node_id,
                },
            ))

        g.add_edge(LineageEdge(
            source_id=raw_node_id,
            target_id=canon_node_id,
            edge_type=EdgeType.MAPS_TO,
            description=f"SchemaMapper ({config.dataset_name}): {fm.source_field} -> {fm.canonical_field}",
        ))
        canonical_pairs.append((canon_node_id, fm.canonical_field))

    # 4. Destination Storage Tables
    dest_specs = [
        (config.destination_primary_node_id, f"Table: {config.destination_primary_table}"),
        (config.destination_quarantine_node_id, "Table: quarantined_records"),
        (config.destination_ledger_node_id, "Table: record_stage_ledger / dataset_record_stage_ledger"),
    ]
    for did, dname in dest_specs:
        g.add_node(LineageNode(
            node_id=did,
            name=dname,
            node_type=LineageNodeType.DESTINATION_STORE,
            metadata={"dataset_name": config.dataset_name},
        ))

    g.add_edge(LineageEdge(
        source_id=f"{pfx}_PERSIST",
        target_id=config.destination_primary_node_id,
        edge_type=EdgeType.PERSISTS_IN,
    ))
    g.add_edge(LineageEdge(
        source_id=f"{pfx}_VALIDATE",
        target_id=config.destination_quarantine_node_id,
        edge_type=EdgeType.PERSISTS_IN,
    ))
    g.add_edge(LineageEdge(
        source_id=f"{pfx}_PERSIST",
        target_id=config.destination_ledger_node_id,
        edge_type=EdgeType.PERSISTS_IN,
    ))

    # 5. Configured Downstream Consumers (strictly scoped to this dataset)
    for consumer_cfg in config.consumers:
        consumer = _to_downstream_consumer(consumer_cfg)
        g.register_consumer(consumer)
        cnode_id = f"CONSUMER_{consumer.consumer_id}"
        g.add_node(LineageNode(
            node_id=cnode_id,
            name=f"Consumer: {consumer.name}",
            node_type=LineageNodeType.DOWNSTREAM_CONSUMER,
            description=consumer.description,
            metadata={"criticality": consumer.criticality.value, "dataset_name": config.dataset_name},
        ))
        g.add_edge(LineageEdge(
            source_id=config.destination_primary_node_id,
            target_id=cnode_id,
            edge_type=EdgeType.DEPENDS_ON,
        ))
        all_consumer_fields = set(consumer.required_fields + consumer.optional_fields)
        for cid, cname in canonical_pairs:
            if cname in all_consumer_fields:
                g.add_edge(LineageEdge(
                    source_id=cid,
                    target_id=cnode_id,
                    edge_type=EdgeType.FEEDS_INTO,
                    description="required" if cname in consumer.required_fields else "optional",
                ))

    return g


def build_default_lineage_graph(dataset_name: str = "canonical_hospital_directory") -> GovernmentDataLineageGraph:
    """
    Construct the independent lineage DAG for the requested canonical dataset.
    Defaults to canonical_hospital_directory for backward compatibility.
    """
    cfg = get_dataset_lineage_config(dataset_name)
    return build_lineage_graph_for_config(cfg)


# ---------------------------------------------------------------------------
# Downstream Impact Assessor
# ---------------------------------------------------------------------------

def _resolve_canonical_dataset(
    dataset_name: Any,
    source_system: Optional[str] = None,
) -> str:
    """Resolve dataset_name/source_system into one of the four canonical dataset IDs."""
    if dataset_name is not None:
        # Handle pandas NaN / None cleanly
        if not (isinstance(dataset_name, float) and dataset_name != dataset_name):
            raw_str = str(dataset_name).strip()
            if raw_str and raw_str.lower() not in ("nan", "none", "null"):
                return normalize_dataset_name(raw_str)
    if source_system:
        src = str(source_system).strip().upper()
        if src == "HOSPITAL_DIRECTORY":
            return "canonical_hospital_directory"
        if src == "COMMODITY_STOCK_CSV":
            return "commodity_stock_canonical"
    return "canonical_hospital_directory"


class DownstreamImpactAssessor:
    """
    Evaluates potential and confirmed downstream blast radius across configured
    consumers for one canonical dataset without double-counting quarantined and
    missing records or fabricating unconfigured downstream consumers.
    """

    # Criticality weights used in impact scoring
    CRITICALITY_WEIGHTS: Dict[ConsumerCriticality, float] = {
        ConsumerCriticality.CRITICAL: 1.0,
        ConsumerCriticality.HIGH:     0.8,
        ConsumerCriticality.MEDIUM:   0.5,
        ConsumerCriticality.LOW:      0.25,
    }

    def __init__(
        self,
        graph: Optional[GovernmentDataLineageGraph] = None,
        dataset_name: Optional[str] = None,
    ) -> None:
        self._explicit_graph = graph is not None
        if graph is not None:
            self.graph = graph
        elif dataset_name is not None:
            self.graph = build_default_lineage_graph(dataset_name=dataset_name)
        else:
            self.graph = build_default_lineage_graph()

    def _select_graph(self, dataset_name: Optional[str] = None) -> GovernmentDataLineageGraph:
        if self._explicit_graph and dataset_name is None:
            return self.graph
        if self._explicit_graph and dataset_name is not None and dataset_name == self.graph.dataset_name:
            return self.graph
        if dataset_name is not None:
            return build_default_lineage_graph(dataset_name=dataset_name)
        return self.graph

    def evaluate_impact(
        self,
        run_id: Optional[str] = None,
        total_expected_records: int = 1,
        dropped_records_count: int = 0,
        quarantined_records_count: int = 0,
        compromised_attributes: Optional[List[str]] = None,
        affected_districts: Optional[List[str]] = None,
        scope_override: Optional[ImpactScope] = None,
        persisted_records_count: Optional[int] = None,
        unexplained_missing_records_count: Optional[int] = None,
        duplicate_records_count: int = 0,
        unexpected_records_count: int = 0,
        dataset_name: Optional[str] = None,
        stage_evidence: Optional[Dict[str, Any]] = None,
    ) -> DownstreamImpactAssessment:
        """
        Evaluate modeled downstream operational impact across configured consumers.

        Distinguishes:
          - POTENTIAL: Architectural dependency / modeled blast radius without run loss.
          - CONFIRMED: Observed pipeline data degradation (unexplained missing,
            quarantined, duplicates, or compromised fields). External consumer
            delivery impact remains modeled unless externally verified.
        """
        active_graph = self._select_graph(dataset_name)
        raw_attrs = [a.lower().strip() for a in (compromised_attributes or []) if str(a).strip()]
        compromised = sorted(
            set(active_graph.resolve_canonical_field(a) or a for a in raw_attrs)
        )
        districts = affected_districts or []
        expected = max(1, total_expected_records)

        if unexplained_missing_records_count is not None:
            unexplained_missing = max(0, int(unexplained_missing_records_count))
        elif persisted_records_count is not None:
            unexplained_missing = max(0, expected - int(persisted_records_count) - quarantined_records_count)
        else:
            unexplained_missing = max(0, dropped_records_count - quarantined_records_count) if dropped_records_count >= quarantined_records_count else max(0, dropped_records_count)

        # Total degraded records without double-counting quarantined rows inside missing rows
        total_degraded_records = min(
            expected,
            max(dropped_records_count, unexplained_missing + quarantined_records_count),
        )
        persisted_count = (
            int(persisted_records_count)
            if persisted_records_count is not None
            else max(0, expected - total_degraded_records)
        )
        loss_pct = round((dropped_records_count / expected) * 100.0, 4)

        has_confirmed_degradation = (
            dropped_records_count > 0
            or unexplained_missing > 0
            or quarantined_records_count > 0
            or duplicate_records_count > 0
            or unexpected_records_count > 0
        )

        if scope_override is not None:
            scope = scope_override
        else:
            scope = (
                ImpactScope.CONFIRMED
                if (has_confirmed_degradation or (compromised and stage_evidence and stage_evidence.get("has_stage_defects")))
                else ImpactScope.POTENTIAL
            )

        consumer_impacts: List[ConsumerImpactDetail] = []
        highest_impact = ImpactLevel.NONE
        impacted_count = 0
        comp_set = set(compromised)
        volume_factor = min(1.0, total_degraded_records / expected)
        row_loss_factor = min(1.0, unexplained_missing / expected)

        for consumer in active_graph.consumers.values():
            req_set = {f.lower() for f in consumer.required_fields}
            opt_set = {f.lower() for f in consumer.optional_fields}

            affected_req = sorted(list(req_set.intersection(comp_set)))
            affected_opt = sorted(list(opt_set.intersection(comp_set)))
            req_loss_ratio = len(affected_req) / len(req_set) if req_set else 0.0
            opt_loss_ratio = len(affected_opt) / len(opt_set) if opt_set else 0.0
            depends_on_compromised = bool(affected_req or affected_opt)

            crit_weight = self.CRITICALITY_WEIGHTS.get(consumer.criticality, 0.5)

            if scope == ImpactScope.CONFIRMED:
                if compromised and not depends_on_compromised and unexplained_missing == 0 and dropped_records_count == 0:
                    # Pure attribute defect on fields this consumer does not depend on
                    raw_score = 0.0
                elif compromised and not depends_on_compromised and unexplained_missing == 0 and total_degraded_records == quarantined_records_count:
                    # Records quarantined specifically for unrelated attribute; only count actual lost/unpersisted exposure at reduced weight if persisted dropped
                    raw_score = crit_weight * (volume_factor * 20.0) if dropped_records_count > 0 else 0.0
                else:
                    field_factor = req_loss_ratio
                    if not compromised and volume_factor > 0:
                        field_factor = 0.5
                    elif not affected_req and affected_opt:
                        field_factor = 0.2 * opt_loss_ratio
                    raw_score = crit_weight * ((field_factor * 60.0) + (volume_factor * 40.0))
            else:
                if req_loss_ratio > 0:
                    raw_score = crit_weight * (req_loss_ratio * 100.0)
                elif opt_loss_ratio > 0:
                    raw_score = crit_weight * (opt_loss_ratio * 25.0)
                else:
                    raw_score = 0.0

            impact_score = round(min(100.0, max(0.0, raw_score)), 2)

            if impact_score >= 65.0 or (req_loss_ratio >= 0.5 and consumer.criticality == ConsumerCriticality.CRITICAL):
                level = ImpactLevel.CRITICAL
            elif impact_score >= 40.0 or (req_loss_ratio > 0 and consumer.criticality in (ConsumerCriticality.CRITICAL, ConsumerCriticality.HIGH)):
                level = ImpactLevel.HIGH
            elif impact_score >= 15.0 or affected_req or (scope == ImpactScope.CONFIRMED and (unexplained_missing > 0 or (loss_pct > 0 and not compromised))):
                level = ImpactLevel.MEDIUM
            elif impact_score > 0.0 or affected_opt:
                level = ImpactLevel.LOW
            else:
                level = ImpactLevel.NONE

            if level != ImpactLevel.NONE:
                impacted_count += 1

            level_rank = {
                ImpactLevel.NONE: 0,
                ImpactLevel.LOW: 1,
                ImpactLevel.MEDIUM: 2,
                ImpactLevel.HIGH: 3,
                ImpactLevel.CRITICAL: 4,
            }
            if level_rank[level] > level_rank[highest_impact]:
                highest_impact = level

            consequence = consumer.consequence_template
            if affected_req:
                consequence += f" [Missing/Compromised Required Fields: {', '.join(affected_req)}]"
            elif affected_opt:
                consequence += f" [Compromised Optional Fields: {', '.join(affected_opt)}]"
            if districts:
                consequence += f" [Affected Districts: {', '.join(districts[:3])}]"
            if scope == ImpactScope.CONFIRMED and level != ImpactLevel.NONE:
                consequence += " (Modeled downstream impact; external consumer delivery not independently verified.)"

            consumer_impacts.append(ConsumerImpactDetail(
                consumer_id=consumer.consumer_id,
                consumer_name=consumer.name,
                agency=consumer.agency,
                criticality=consumer.criticality,
                impact_level=level,
                impact_scope=scope,
                impact_score=impact_score,
                affected_required_fields=affected_req,
                affected_optional_fields=affected_opt,
                required_fields_lost_ratio=round(req_loss_ratio, 4),
                operational_consequence=consequence,
                mitigation_action=consumer.mitigation_playbook,
            ))

        total_consumers = len(active_graph.consumers)
        blast_radius_pct = round((impacted_count / total_consumers) * 100.0, 2) if total_consumers else 0.0
        consumer_status = "CONFIGURED" if total_consumers > 0 else "UNCONFIGURED"

        consumer_impacts.sort(key=lambda x: x.impact_score, reverse=True)

        now_str = datetime.now(timezone.utc).isoformat()
        if total_consumers == 0:
            exec_summary = (
                f"Confirmed pipeline data degradation assessment for '{active_graph.dataset_name}' ({scope.value}): "
                f"{unexplained_missing:,} unexplained missing record(s), {quarantined_records_count:,} quarantined, "
                f"{duplicate_records_count:,} duplicate(s) across {expected:,} expected record(s). "
                f"Downstream consumers are not configured for '{active_graph.dataset_name}'; "
                "external consumer impact is not modeled or independently verified."
            )
            mitigations = [
                f"No downstream consumers configured for '{active_graph.dataset_name}'. "
                "Resolve pipeline stage discrepancies before onboarding external consumer dependencies."
            ]
        else:
            exec_summary = (
                f"Modeled downstream impact ({scope.value}) for '{active_graph.dataset_name}': "
                f"{impacted_count} of {total_consumers} configured consumer(s) potentially affected "
                f"(Modeled blast radius: {blast_radius_pct}%, highest severity: {highest_impact.value}). "
                f"Confirmed pipeline degradation: {unexplained_missing:,} unexplained missing, "
                f"{quarantined_records_count:,} quarantined, {duplicate_records_count:,} duplicate(s) "
                f"(net unpersisted: {dropped_records_count:,} / {loss_pct:.2f}%). "
                "External consumer impact is not independently verified."
            )
            mitigations = [
                f"[{c.consumer_id}] {c.mitigation_action}"
                for c in consumer_impacts
                if c.impact_level in (ImpactLevel.CRITICAL, ImpactLevel.HIGH)
            ]
            if not mitigations:
                mitigations = ["Continue normal pipeline operations. No critical downstream remediation required."]

        return DownstreamImpactAssessment(
            run_id=run_id,
            dataset_name=active_graph.dataset_name,
            source_system=active_graph.source_system,
            evaluated_at=now_str,
            total_expected_records=expected,
            persisted_records_count=persisted_count,
            dropped_records_count=dropped_records_count,
            unexplained_missing_records_count=unexplained_missing,
            quarantined_records_count=quarantined_records_count,
            duplicate_records_count=duplicate_records_count,
            unexpected_records_count=unexpected_records_count,
            record_loss_percentage=loss_pct,
            compromised_attributes=compromised,
            affected_districts=districts,
            highest_impact_level=highest_impact,
            impacted_consumer_count=impacted_count,
            total_consumer_count=total_consumers,
            overall_blast_radius_pct=blast_radius_pct,
            consumer_configuration_status=consumer_status,
            consumer_impacts=consumer_impacts,
            stage_evidence=stage_evidence or {},
            executive_summary=exec_summary,
            mitigation_summary=mitigations,
        )

    def evaluate_from_storage_run(
        self,
        run_id: str,
        storage_engine: Any,
    ) -> DownstreamImpactAssessment:
        """
        Evaluate downstream impact from SQLite run metadata, quarantine diagnostics,
        quality profiles, reconciliation ledger, stage counts, and root-cause evidence
        without double-counting quarantined records as unexplained missing loss.
        """
        run = storage_engine.get_run(run_id)
        if not run:
            raise KeyError(f"Run ID '{run_id}' not found in destination storage.")

        canon_dataset = _resolve_canonical_dataset(
            run.get("dataset_name"),
            source_system=run.get("source_system"),
        )
        active_graph = self._select_graph(canon_dataset)

        expected = int(run.get("expected_records_count", 0) or 0)
        persisted = int(run.get("persisted_count", 0) or 0)
        rejected = int(run.get("rejected_count", 0) or 0)
        extracted = int(run.get("extracted_count", 0) or 0)
        transformed = int(run.get("transformed_count", 0) or 0)
        validated = int(run.get("validated_count", 0) or 0)

        net_unpersisted = max(0, expected - persisted)
        unexplained_missing = max(0, expected - persisted - rejected)
        duplicate_count = 0
        unexpected_count = 0

        compromised_attrs: Set[str] = set()
        affected_districts: Set[str] = set()
        stage_evidence: Dict[str, Any] = {
            "expected": expected,
            "extracted": extracted,
            "transformed": transformed,
            "validated": validated,
            "rejected": rejected,
            "persisted": persisted,
            "unexplained_missing": unexplained_missing,
            "evidence_sources": ["pipeline_runs"],
        }

        # 1. Quarantine ledger field diagnostics
        quarantined = storage_engine.get_quarantined_records(run_id)
        if quarantined:
            stage_evidence["evidence_sources"].append("quarantined_records")
        for q in quarantined:
            for diag in q.get("diagnostics", []):
                field = diag.get("field")
                if field:
                    resolved = active_graph.resolve_canonical_field(str(field)) or str(field).lower()
                    compromised_attrs.add(resolved)
            err_type = str(q.get("error_type", "")).upper()
            err_msg = str(q.get("error_message", "")).lower()
            for cname in active_graph.list_canonical_fields():
                if cname.lower() in err_msg or cname.upper() in err_type:
                    compromised_attrs.add(cname.lower())
            if "COORDINATE" in err_type or "coordinate" in err_msg:
                resolved = active_graph.resolve_canonical_field("coordinates")
                if resolved:
                    compromised_attrs.add(resolved)
            if "IDENTIFIER" in err_type or "record_id" in err_msg:
                id_field = active_graph.resolve_canonical_field("record_id") or active_graph.resolve_canonical_field("source_row_number") or active_graph.resolve_canonical_field("source_record_id")
                if id_field:
                    compromised_attrs.add(id_field)

            rec = q.get("raw_record", {})
            if isinstance(rec, dict):
                dist = rec.get("district") or rec.get("District") or rec.get("district_name")
                if dist:
                    affected_districts.add(str(dist))

        # 2. Quality profile evidence (null-rate inflation / attribute anomalies)
        qp = None
        try:
            lookup_name = run.get("dataset_name") or canon_dataset
            qp = storage_engine.get_quality_profile(run_id, lookup_name)
            if qp is None and lookup_name != canon_dataset:
                qp = storage_engine.get_quality_profile(run_id, canon_dataset)
        except Exception:
            qp = None
        if qp:
            stage_evidence["evidence_sources"].append("quality_profiles")
            stage_evidence["data_quality_index"] = qp.get("data_quality_index")
            null_inflation = qp.get("null_rate_inflation") or {}
            for col_name, info in null_inflation.items():
                if isinstance(info, dict):
                    delta = info.get("delta", 0)
                    is_inflated = bool(info.get("inflated")) or (
                        isinstance(delta, (int, float)) and delta > 0.05
                    )
                elif isinstance(info, (int, float)) and not isinstance(info, bool):
                    is_inflated = float(info) > 5.0
                else:
                    is_inflated = False
                if is_inflated:
                    resolved = active_graph.resolve_canonical_field(col_name) or col_name.lower()
                    compromised_attrs.add(resolved)
                    stage_evidence["has_stage_defects"] = True
            summary_qp = qp.get("summary") or {}
            for f in summary_qp.get("newly_nullified_fields", []) or []:
                resolved = active_graph.resolve_canonical_field(str(f)) or str(f).lower()
                compromised_attrs.add(resolved)
                stage_evidence["has_stage_defects"] = True

        # 3. Reconciliation ledger & metadata stage-quality summary if stored
        try:
            with storage_engine._get_connection() as conn:
                rec_row = conn.execute(
                    """
                    SELECT missing_count, unexpected_count, duplicate_count
                    FROM reconciliation_ledger
                    WHERE run_id = ?
                    LIMIT 1
                    """,
                    (run_id,),
                ).fetchone()
                if rec_row:
                    stage_evidence["evidence_sources"].append("reconciliation_ledger")
                    duplicate_count = int(rec_row["duplicate_count"] or 0)
                    unexpected_count = int(rec_row["unexpected_count"] or 0)
                    ledger_missing = int(rec_row["missing_count"] or 0)
                    # Subtract quarantined records if ledger missing included rejected rows
                    if rejected > 0 and ledger_missing >= rejected and expected - persisted == ledger_missing:
                        unexplained_missing = max(0, ledger_missing - rejected)
                    else:
                        unexplained_missing = max(0, ledger_missing)
        except Exception:
            pass

        meta_raw = run.get("metadata_json")
        if meta_raw:
            try:
                meta = json.loads(meta_raw) if isinstance(meta_raw, str) else meta_raw
                sq = None
                if isinstance(meta, dict):
                    sq = meta.get("stage_quality_summary")
                    if not isinstance(sq, dict):
                        eval_block = meta.get("experiment_evaluation") or {}
                        if isinstance(eval_block, dict):
                            sq = eval_block.get("stage_quality_summary")
                if isinstance(sq, dict):
                    stage_evidence["evidence_sources"].append("stage_quality_tracker")
                    stage_evidence["stage_quality_summary"] = sq
                    null_fields = list(sq.get("newly_nullified_fields", []) or [])
                    by_field = sq.get("newly_introduced_nullifications_by_field") or {}
                    if isinstance(by_field, dict):
                        for fname, count_val in by_field.items():
                            if (count_val or 0) > 0:
                                null_fields.append(fname)
                    for field_name in null_fields:
                        resolved = active_graph.resolve_canonical_field(str(field_name)) or str(field_name).lower()
                        compromised_attrs.add(resolved)
                        stage_evidence["has_stage_defects"] = True
                    new_dups = int(
                        sq.get("newly_introduced_duplicates_count")
                        or sq.get("newly_introduced_duplicates_total")
                        or 0
                    )
                    duplicate_count = max(duplicate_count, new_dups)
            except Exception:
                pass

        has_confirmed_defects = bool(
            net_unpersisted > 0
            or unexplained_missing > 0
            or rejected > 0
            or duplicate_count > 0
            or unexpected_count > 0
            or compromised_attrs
            or stage_evidence.get("has_stage_defects")
        )
        scope = ImpactScope.CONFIRMED if has_confirmed_defects else ImpactScope.POTENTIAL

        return self.evaluate_impact(
            run_id=run_id,
            total_expected_records=expected,
            dropped_records_count=net_unpersisted,
            quarantined_records_count=rejected,
            compromised_attributes=sorted(list(compromised_attrs)),
            affected_districts=sorted(list(affected_districts)),
            scope_override=scope,
            persisted_records_count=persisted,
            unexplained_missing_records_count=unexplained_missing,
            duplicate_records_count=duplicate_count,
            unexpected_records_count=unexpected_count,
            dataset_name=canon_dataset,
            stage_evidence=stage_evidence,
        )
