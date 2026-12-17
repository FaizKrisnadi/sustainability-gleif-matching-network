from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.config import Settings, load_settings
from src.diagnostics import _redact_string


def _top_rows(df: pd.DataFrame, value_col: str, key_col: str, n: int = 20) -> list[dict[str, object]]:
    if df.empty:
        return []
    top = df.sort_values(value_col, ascending=False).head(n)
    return [
        {key_col: row[key_col], value_col: int(row[value_col])}
        for _, row in top.iterrows()
    ]


def _display_path(path: Path, project_root: Path) -> str:
    try:
        return path.resolve().relative_to(project_root.resolve()).as_posix()
    except ValueError:
        return _redact_string(path.as_posix())


def run_network_sanity(
    settings: Optional[Settings] = None,
    report_path: Optional[Path] = None,
) -> Dict[str, object]:
    cfg = settings or load_settings()
    edges_path = cfg.edges_csv_path
    nodes_path = cfg.nodes_csv_path
    nodes_in_network_path = cfg.processed_dir / "nodes_in_network.csv"
    nodes_in_network_sample_path = cfg.samples_dir / "nodes_in_network_sample.csv"
    stats_path = cfg.samples_dir / "network_stats.json"
    out_report_path = report_path or (cfg.project_root / "docs" / "network_sanity.md")

    if not edges_path.exists():
        raise FileNotFoundError(f"Missing required input: {edges_path}")
    if not nodes_path.exists():
        raise FileNotFoundError(f"Missing required input: {nodes_path}")

    edges = pd.read_csv(edges_path, dtype=str)
    nodes = pd.read_csv(nodes_path, dtype=str)

    required_edge_cols = {"firm_i", "firm_j"}
    missing_edge_cols = sorted(required_edge_cols - set(edges.columns))
    if missing_edge_cols:
        raise ValueError(f"edges.csv missing required columns: {missing_edge_cols}")
    if "lei" not in nodes.columns:
        raise ValueError("nodes.csv missing required column: lei")

    edges = edges.fillna("")
    nodes = nodes.fillna("")

    edges_rows_total = int(len(edges))
    edges_dedup = edges.drop_duplicates()
    n_exact_duplicate_rows = edges_rows_total - int(len(edges_dedup))
    pair_df = edges_dedup[["firm_i", "firm_j"]].copy()
    pair_df = pair_df[(pair_df["firm_i"] != "") & (pair_df["firm_j"] != "")]

    # Edge orientation follows src/build_network.py and docs/data_dictionary.md:
    # firm_i = child (GLEIF StartNode), firm_j = parent (GLEIF EndNode).
    edge_leis = set(pair_df["firm_i"]).union(set(pair_df["firm_j"]))
    nodes_lei_set = set(nodes["lei"])
    missing_node_info = sorted(edge_leis - nodes_lei_set)

    # Regenerate unconditionally: a file left over from an earlier run must
    # never be reported as current.
    nodes_in_network = nodes[nodes["lei"].isin(edge_leis)].copy()
    nodes_in_network_path.parent.mkdir(parents=True, exist_ok=True)
    nodes_in_network.to_csv(nodes_in_network_path, index=False)
    nodes_in_network_regenerated = True

    nodes_in_network_sample_path.parent.mkdir(parents=True, exist_ok=True)
    nodes_in_network.head(200).to_csv(nodes_in_network_sample_path, index=False)

    directed_pairs = pair_df.drop_duplicates(subset=["firm_i", "firm_j"])
    # Parents: firm_j; count distinct children (firm_i) below each parent.
    parents_df = (
        directed_pairs.groupby("firm_j", as_index=False)["firm_i"]
        .nunique()
        .rename(columns={"firm_j": "parent_lei", "firm_i": "children_count"})
    )
    # Children: firm_i; count distinct parents (firm_j) above each child.
    children_df = (
        directed_pairs.groupby("firm_i", as_index=False)["firm_j"]
        .nunique()
        .rename(columns={"firm_i": "child_lei", "firm_j": "parents_count"})
    )

    edge_scope_counts: dict[str, int] = {}
    if "edge_scope" in edges_dedup.columns:
        scope_series = edges_dedup["edge_scope"].replace("", "unspecified")
        edge_scope_counts = {str(k): int(v) for k, v in scope_series.value_counts().items()}

    self_loops = int((pair_df["firm_i"] == pair_df["firm_j"]).sum())

    nonself = directed_pairs[directed_pairs["firm_i"] != directed_pairs["firm_j"]].copy()
    if len(nonself) > 0:
        undirected_u = nonself[["firm_i", "firm_j"]].copy()
        undirected_u["u"] = undirected_u[["firm_i", "firm_j"]].min(axis=1)
        undirected_u["v"] = undirected_u[["firm_i", "firm_j"]].max(axis=1)
        undirected_u = undirected_u[["u", "v"]].drop_duplicates()

        neighbors = pd.concat(
            [
                undirected_u.rename(columns={"u": "node", "v": "neighbor"}),
                undirected_u.rename(columns={"v": "node", "u": "neighbor"}),
            ],
            ignore_index=True,
        )
        degree_series = neighbors.groupby("node")["neighbor"].nunique()
    else:
        degree_series = pd.Series(dtype="int64")

    degree_full = pd.Series(0, index=sorted(edge_leis), dtype="int64")
    if len(degree_series) > 0:
        degree_full.loc[degree_series.index] = degree_series.astype("int64")

    degree_summary = {
        "min": int(degree_full.min()) if len(degree_full) > 0 else 0,
        "median": float(degree_full.median()) if len(degree_full) > 0 else 0.0,
        "max": int(degree_full.max()) if len(degree_full) > 0 else 0,
    }

    timestamp = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    stats = {
        "generated_at_utc": timestamp,
        "n_edges": int(len(edges_dedup)),
        "n_edges_rows_read": edges_rows_total,
        "n_exact_duplicate_rows": n_exact_duplicate_rows,
        "n_nodes_total": int(len(nodes)),
        "n_nodes_in_network": int(len(edge_leis)),
        "n_self_loops_in_edges": self_loops,
        "edge_scope_counts": edge_scope_counts,
        "missing_node_info_count": int(len(missing_node_info)),
        "missing_node_info_example_leis": missing_node_info[:20],
        "top_20_parents_by_children": _top_rows(parents_df, "children_count", "parent_lei", n=20),
        "top_20_children_by_parents": _top_rows(children_df, "parents_count", "child_lei", n=20),
        "undirected_degree_summary": degree_summary,
        "nodes_in_network_regenerated": nodes_in_network_regenerated,
    }

    stats_path.parent.mkdir(parents=True, exist_ok=True)
    out_report_path.parent.mkdir(parents=True, exist_ok=True)
    stats_path.write_text(json.dumps(stats, indent=2), encoding="utf-8")

    edges_display = _display_path(edges_path, cfg.project_root)
    nodes_display = _display_path(nodes_path, cfg.project_root)

    lines: list[str] = []
    lines.append("# Network Sanity Checks")
    lines.append("")
    lines.append("## Metadata")
    lines.append(f"- Generated at (UTC): `{timestamp}`")
    lines.append(f"- Inputs: `{edges_display}`, `{nodes_display}`")
    lines.append(
        "- Edge orientation (per `src/build_network.py` / `docs/data_dictionary.md`): "
        "`firm_i` = child (GLEIF StartNode), `firm_j` = parent (GLEIF EndNode)."
    )
    lines.append("")
    lines.append("## Summary Metrics")
    lines.append(f"- n_edges (exact duplicate rows dropped): `{stats['n_edges']}`")
    lines.append(f"- n_edges_rows_read: `{stats['n_edges_rows_read']}`")
    lines.append(f"- n_exact_duplicate_rows: `{stats['n_exact_duplicate_rows']}`")
    lines.append(f"- n_nodes_total (`nodes.csv`): `{stats['n_nodes_total']}`")
    lines.append(f"- n_nodes_in_network (unique LEIs in edges): `{stats['n_nodes_in_network']}`")
    lines.append(f"- n_self_loops_in_edges (firm_i == firm_j): `{stats['n_self_loops_in_edges']}`")
    lines.append(f"- missing_node_info_count (edge LEIs absent from `nodes.csv`): `{stats['missing_node_info_count']}`")
    lines.append("- nodes_in_network_regenerated (this run): `true`")
    if edge_scope_counts:
        scope_text = ", ".join(f"`{k}: {v}`" for k, v in sorted(edge_scope_counts.items()))
        lines.append(f"- edge_scope counts: {scope_text}")
    lines.append("")
    lines.append("## Undirected Degree Summary")
    lines.append(f"- min: `{degree_summary['min']}`")
    lines.append(f"- median: `{degree_summary['median']}`")
    lines.append(f"- max: `{degree_summary['max']}`")
    lines.append("")
    lines.append("## Top 20 Parents (firm_j, by distinct children firm_i)")
    lines.append("| parent_lei | children_count |")
    lines.append("|---|---:|")
    for row in stats["top_20_parents_by_children"]:
        lines.append(f"| {row['parent_lei']} | {row['children_count']} |")
    lines.append("")
    lines.append("## Top 20 Children (firm_i, by distinct parents firm_j)")
    lines.append("| child_lei | parents_count |")
    lines.append("|---|---:|")
    for row in stats["top_20_children_by_parents"]:
        lines.append(f"| {row['child_lei']} | {row['parents_count']} |")
    lines.append("")

    out_report_path.write_text("\n".join(lines), encoding="utf-8")

    print(f"report={out_report_path}")
    print(f"stats={stats_path}")
    print(f"nodes_in_network_sample={nodes_in_network_sample_path}")
    return stats


def main() -> None:
    run_network_sanity()


if __name__ == "__main__":
    main()
