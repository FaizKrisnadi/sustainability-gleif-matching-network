from __future__ import annotations

from typing import Dict

import pandas as pd

from .config import SETTINGS
from .io_utils import parse_year
from .lei_utils import is_valid_lei


_DIRECT_TYPES = {"IS_DIRECTLY_CONSOLIDATED_BY"}
_ULTIMATE_TYPES = {"IS_ULTIMATELY_CONSOLIDATED_BY"}


def _edge_scope(relation_type: str) -> str:
    text = str(relation_type).strip().upper()
    if text in _DIRECT_TYPES:
        return "direct"
    if text in _ULTIMATE_TYPES:
        return "ultimate"
    return "other"


def _read_entities() -> pd.DataFrame:
    if SETTINGS.level1_parquet_path.exists():
        return pd.read_parquet(SETTINGS.level1_parquet_path)
    return pd.read_csv(SETTINGS.level1_csv_path, dtype=str)


def _read_relationships() -> pd.DataFrame:
    if SETTINGS.level2_parquet_path.exists():
        return pd.read_parquet(SETTINGS.level2_parquet_path)
    return pd.read_csv(SETTINGS.level2_csv_path, dtype=str)


def build_network_outputs() -> Dict[str, object]:
    entities = _read_entities()
    relationships = _read_relationships()

    for col in ["lei", "legal_name", "legal_name_clean", "country"]:
        if col in entities.columns:
            entities[col] = entities[col].fillna("").astype(str)

    for col in ["parent_lei", "child_lei", "relationship_type", "start_date"]:
        if col in relationships.columns:
            relationships[col] = relationships[col].fillna("").astype(str)

    relationship_rows_total = int(len(relationships))

    # Keep only ACTIVE relationships when status information is available.
    # Retired/duplicate registrations must not become ownership edges.
    dropped_inactive_status = 0
    if SETTINGS.edges_require_active_status and "relationship_status" in relationships.columns:
        active_mask = relationships["relationship_status"].str.strip().str.upper() == "ACTIVE"
        dropped_inactive_status = int((~active_mask).sum())
        relationships = relationships[active_mask]

    edges = pd.DataFrame(
        {
            "firm_i": relationships.get("child_lei", ""),
            "firm_j": relationships.get("parent_lei", ""),
            "relation_type": relationships.get("relationship_type", ""),
            "relation_direction": "child_to_parent",
            "edge_scope": relationships.get("relationship_type", "").map(_edge_scope),
            "year": relationships.get("start_date", "").map(parse_year),
            "weight": 1,
        }
    )

    # Edge hygiene. Each dropped class is counted and reported so nothing is
    # removed silently; see docs/data_dictionary.md for the edge contract.
    dropped_invalid_lei = 0
    if SETTINGS.edges_drop_invalid_lei:
        valid_mask = edges["firm_i"].map(is_valid_lei) & edges["firm_j"].map(is_valid_lei)
        dropped_invalid_lei = int((~valid_mask).sum())
        edges = edges[valid_mask]

    dropped_self_loops = 0
    if SETTINGS.edges_drop_self_loops:
        self_mask = edges["firm_i"] == edges["firm_j"]
        dropped_self_loops = int(self_mask.sum())
        edges = edges[~self_mask]

    dropped_duplicate_edges = 0
    if SETTINGS.edges_drop_duplicate_edges:
        rows_before_dedupe = int(len(edges))
        edges = edges.drop_duplicates()
        dropped_duplicate_edges = rows_before_dedupe - int(len(edges))

    edges = edges.reset_index(drop=True)

    in_rel = set(edges["firm_i"].dropna().tolist()) | set(edges["firm_j"].dropna().tolist())

    nodes = entities[["lei", "legal_name", "legal_name_clean", "country"]].copy()
    nodes["in_relationships"] = nodes["lei"].isin(in_rel)

    SETTINGS.edges_csv_path.parent.mkdir(parents=True, exist_ok=True)
    edges.to_csv(SETTINGS.edges_csv_path, index=False)
    nodes.to_csv(SETTINGS.nodes_csv_path, index=False)

    return {
        "entities_rows": int(len(entities)),
        "relationships_rows_total": relationship_rows_total,
        "relationships_rows_after_filters": int(len(relationships)),
        "nodes_rows": int(len(nodes)),
        "edges_rows": int(len(edges)),
        "edges_dropped": {
            "inactive_status": dropped_inactive_status,
            "invalid_lei": dropped_invalid_lei,
            "self_loops": dropped_self_loops,
            "duplicates": dropped_duplicate_edges,
        },
        "outputs": {
            "nodes_csv": str(SETTINGS.nodes_csv_path),
            "edges_csv": str(SETTINGS.edges_csv_path),
        },
    }
