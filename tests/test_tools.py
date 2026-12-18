from __future__ import annotations

import dataclasses
import json
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
import yaml

from src.config import SETTINGS
from tools.generate_matching_eval_report import run_generate_matching_eval_report
from tools.network_sanity import run_network_sanity
from tools.sample_matching_eval import run_sample_matching_eval


REPO_ROOT = Path(__file__).resolve().parents[1]


def test_sample_matching_eval_honors_config_cwd_and_preserves_string_ids(tmp_path: Path) -> None:
    processed = tmp_path / "processed"
    samples = tmp_path / "samples"
    processed.mkdir()
    crosswalk = processed / "match_crosswalk.csv"

    pd.DataFrame(
        [
            {
                "source_id": "000123",
                "source_name_raw": "Acme Corp",
                "source_name_clean": "acme",
                "matched_lei": "549300VXGLZPTY90JB37",
                "matched_legal_name": "ACME CORP",
                "match_score": "100.0",
                "score_type": "exact",
                "match_status": "auto",
                "blocking_keys": "country=US|block_used=exact_index",
                "demotion_reason": "",
            },
            {
                "source_id": "000456",
                "source_name_raw": "Beta Co",
                "source_name_clean": "beta",
                "matched_lei": "213800QV4EBMZW6Y2M48",
                "matched_legal_name": "BETA LTD",
                "match_score": "90.0",
                "score_type": "combined_max_token_sort_token_set",
                "match_status": "review",
                "blocking_keys": "country=GB|block_used=country+first_token",
                "demotion_reason": "below_auto_threshold",
            },
            {
                "source_id": "000789",
                "source_name_raw": "Gamma",
                "source_name_clean": "gamma",
                "matched_lei": "",
                "matched_legal_name": "",
                "match_score": "50.0",
                "score_type": "combined_max_token_sort_token_set",
                "match_status": "unmatched",
                "blocking_keys": "country=NA|block_used=all",
                "demotion_reason": "",
            },
        ]
    ).to_csv(crosswalk, index=False)

    cfg_path = tmp_path / "test_config.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "paths": {
                    "processed_dir": str(processed),
                    "samples_dir": str(samples),
                    "match_crosswalk": str(crosswalk),
                }
            }
        ),
        encoding="utf-8",
    )

    # Run from a completely different CWD (tmp_path) to verify CWD independence.
    env = dict(os.environ)
    env["SGMN_CONFIG_PATH"] = str(cfg_path)
    subprocess.run(
        [sys.executable, str(REPO_ROOT / "tools" / "sample_matching_eval.py")],
        cwd=tmp_path,
        env=env,
        check=True,
    )

    auto_df = pd.read_csv(samples / "matching_eval_sample_auto.csv", dtype=str).fillna("")
    assert list(auto_df["source_id"]) == ["000123"]
    assert "demotion_reason" in auto_df.columns

    template_df = pd.read_csv(samples / "matching_eval_labels_template.csv", dtype=str).fillna("")
    assert list(template_df["source_id"]) == ["000123", "000456", "000789"]


def test_generate_matching_eval_report_pending_and_ready(tmp_path: Path) -> None:
    samples = tmp_path / "samples"
    samples.mkdir()
    report_path = tmp_path / "docs" / "matching_eval.md"
    crosswalk = tmp_path / "crosswalk.csv"
    pd.DataFrame(
        [
            {
                "source_id": "001",
                "source_name_raw": "Alpha",
                "source_name_clean": "alpha",
                "matched_lei": "LEI1",
                "matched_legal_name": "ALPHA",
                "match_score": "100.0",
                "score_type": "exact",
                "match_status": "auto",
            },
            {
                "source_id": "002",
                "source_name_raw": "Beta",
                "source_name_clean": "beta",
                "matched_lei": "LEI2",
                "matched_legal_name": "BETA",
                "match_score": "98.0",
                "score_type": "combined_max_token_sort_token_set",
                "match_status": "auto",
            },
        ]
    ).to_csv(crosswalk, index=False)

    settings = dataclasses.replace(
        SETTINGS,
        samples_dir=samples,
        match_crosswalk_path=crosswalk,
    )
    run_sample_matching_eval(settings=settings)

    pending = run_generate_matching_eval_report(settings=settings, report_path=report_path)
    assert pending["pending_manual_labels"] is True
    assert pending["auto_precision"] is None
    assert "PENDING MANUAL LABELS" in report_path.read_text(encoding="utf-8")
    assert str(Path.home()) not in report_path.read_text(encoding="utf-8")

    # Now add manual labels and recompute.
    labels = pd.read_csv(samples / "matching_eval_labels_template.csv", dtype=str).fillna("")
    labels.loc[0, "label"] = "correct"
    labels.loc[1, "label"] = "incorrect"
    labels.loc[1, "notes"] = "wrong subsidiary"
    labels.to_csv(samples / "matching_eval_labels.csv", index=False)

    ready = run_generate_matching_eval_report(settings=settings, report_path=report_path)
    assert ready["pending_manual_labels"] is False
    assert ready["auto_precision"] == 0.5
    assert ready["failure_notes_top"] == [{"note": "wrong subsidiary", "count": 1}]
    assert "READY" in report_path.read_text(encoding="utf-8")


def test_network_sanity_uses_settings_and_correct_parent_child_orientation(tmp_path: Path) -> None:
    processed = tmp_path / "processed"
    samples = tmp_path / "samples"
    processed.mkdir()
    edges_csv = processed / "edges.csv"
    nodes_csv = processed / "nodes.csv"
    report_path = tmp_path / "docs" / "network_sanity.md"

    pd.DataFrame(
        [
            {"lei": "PARENT_1", "legal_name": "Parent", "legal_name_clean": "parent", "country": "US"},
            {"lei": "CHILD_1", "legal_name": "Child 1", "legal_name_clean": "child 1", "country": "US"},
            {"lei": "CHILD_2", "legal_name": "Child 2", "legal_name_clean": "child 2", "country": "GB"},
            {"lei": "ISOLATED", "legal_name": "Isolated", "legal_name_clean": "isolated", "country": "DE"},
        ]
    ).to_csv(nodes_csv, index=False)

    pd.DataFrame(
        [
            {"firm_i": "CHILD_1", "firm_j": "PARENT_1", "edge_scope": "direct"},
            {"firm_i": "CHILD_2", "firm_j": "PARENT_1", "edge_scope": "direct"},
            {"firm_i": "CHILD_2", "firm_j": "PARENT_1", "edge_scope": "ultimate"},
        ]
    ).to_csv(edges_csv, index=False)

    settings = dataclasses.replace(
        SETTINGS,
        processed_dir=processed,
        samples_dir=samples,
        edges_csv_path=edges_csv,
        nodes_csv_path=nodes_csv,
    )

    stats = run_network_sanity(settings=settings, report_path=report_path)
    assert stats["n_edges"] == 3
    assert stats["n_nodes_total"] == 4
    assert stats["n_nodes_in_network"] == 3
    assert stats["edge_scope_counts"] == {"direct": 2, "ultimate": 1}
    assert stats["top_20_parents_by_children"] == [{"parent_lei": "PARENT_1", "children_count": 2}]
    assert stats["nodes_in_network_regenerated"] is True

    saved = json.loads((samples / "network_stats.json").read_text(encoding="utf-8"))
    assert saved["n_edges"] == 3
    assert (processed / "nodes_in_network.csv").exists()
    assert str(Path.home()) not in report_path.read_text(encoding="utf-8")
