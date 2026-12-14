"""
Registry constructing and retrieving the four strictly independent data lineage
graphs for:
  - canonical_hospital_directory
  - canonical_aadhar
  - canonical_aadhar_demographic
  - commodity_stock_canonical

Each dataset receives its own isolated GovernmentDataLineageGraph instance built
by the shared lineage engine in failure_detector/lineage.py.
"""

from __future__ import annotations

from typing import Dict, List

from failure_detector.dataset_lineage_config import (
    DATASET_LINEAGE_CONFIGS,
    DatasetLineageConfig,
    get_dataset_lineage_config,
)
from failure_detector.lineage import (
    GovernmentDataLineageGraph,
    build_lineage_graph_for_config,
)
from interoperability.mapping import normalize_dataset_name


class LineageRegistry:
    """Builds and caches four isolated dataset-specific lineage DAG instances."""

    def __init__(self) -> None:
        self._graphs: Dict[str, GovernmentDataLineageGraph] = {}

    def get_graph(self, dataset_name: str = "canonical_hospital_directory") -> GovernmentDataLineageGraph:
        canonical = normalize_dataset_name(dataset_name)
        if canonical not in self._graphs:
            cfg = get_dataset_lineage_config(canonical)
            self._graphs[canonical] = build_lineage_graph_for_config(cfg)
        return self._graphs[canonical]

    def get_all_graphs(self) -> Dict[str, GovernmentDataLineageGraph]:
        for name in DATASET_LINEAGE_CONFIGS:
            self.get_graph(name)
        return dict(self._graphs)

    @staticmethod
    def list_datasets() -> List[DatasetLineageConfig]:
        return list(DATASET_LINEAGE_CONFIGS.values())


_default_registry: LineageRegistry | None = None


def get_lineage_registry() -> LineageRegistry:
    global _default_registry
    if _default_registry is None:
        _default_registry = LineageRegistry()
    return _default_registry


def get_lineage_graph(dataset_name: str = "canonical_hospital_directory") -> GovernmentDataLineageGraph:
    return get_lineage_registry().get_graph(dataset_name)


def list_registered_lineage_datasets() -> List[str]:
    return list(DATASET_LINEAGE_CONFIGS.keys())
