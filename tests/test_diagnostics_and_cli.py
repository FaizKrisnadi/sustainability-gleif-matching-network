from __future__ import annotations

import argparse
import dataclasses
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import src.build_network as bn
import src.cli as cli
import src.diagnostics as diag_mod
from src.config import SETTINGS, load_settings
from src.lei_utils import _char_value


def _mk_lei(letter: str) -> str:
    base = "029200" + letter + "0" * 11
    digits = "".join(str(_char_value(c)) for c in base) + "00"
    return base + f"{98 - int(digits) % 97:02d}"


def test_redact_string_handles_embedded_paths_and_preserves_sibling_prefixes() -> None:
    home = str(Path.home())
    # Exact and embedded occurrences
    assert diag_mod._redact_string(f"{home}/repo/data.csv") == "~/repo/data.csv"
    assert (
        diag_mod._redact_string(f'python -m src.cli --input {home}/Downloads/a.xml --out={home}/out.csv')
        == "python -m src.cli --input ~/Downloads/a.xml --out=~/out.csv"
    )
    assert diag_mod._redact_string(f'File "{home}/repo/src/cli.py", line 10') == 'File "~/repo/src/cli.py", line 10'
    # Sibling prefix must NOT be corrupted to ~2/...
    sibling = f"{home}2/other/file.csv"
    assert diag_mod._redact_string(sibling) == sibling


def test_log_writers_redact_home_directory(tmp_path: Path, monkeypatch) -> None:
    home = str(Path.home())
    settings = dataclasses.replace(SETTINGS, logs_dir=tmp_path / "logs")
    monkeypatch.setattr(diag_mod, "SETTINGS", settings)

    diag_mod.log_command(f"python -m src.cli match-sustainability --input {home}/secret/file.csv")
    diag_mod.append_run_summary(
        "match-sustainability",
        {
            "source_path": f"{home}/secret/file.csv",
            "nested": {"manifest": f"{home}/secret/run_manifest.json"},
        },
    )
    diag_mod.log_decision(f"Skipped {home}/secret/file.csv")
    try:
        raise RuntimeError(f"Failed reading {home}/secret/file.csv")
    except RuntimeError as exc:
        diag_mod.log_error(f"python -m src.cli --input {home}/secret/file.csv", exc)

    for name in ("COMMAND_LOG.md", "RUN_SUMMARY.md", "DECISION_LOG.md", "ERROR_LOG.md"):
        content = (settings.logs_dir / name).read_text(encoding="utf-8")
        assert home not in content, f"Raw home path leaked into {name}"
        assert "~/secret/file.csv" in content


def test_build_run_manifest_deduplicates_output_keys(tmp_path: Path, monkeypatch) -> None:
    processed = tmp_path / "processed"
    processed.mkdir()
    nodes_csv = processed / "nodes.csv"
    edges_csv = processed / "edges.csv"
    nodes_csv.write_text("lei\n", encoding="utf-8")
    edges_csv.write_text("firm_i,firm_j\n", encoding="utf-8")

    settings = dataclasses.replace(
        SETTINGS,
        processed_dir=processed,
        nodes_csv_path=nodes_csv,
        edges_csv_path=edges_csv,
        level1_csv_path=processed / "missing_l1.csv",
        level2_csv_path=processed / "missing_l2.csv",
        sustainability_output_path=processed / "missing_sus.csv",
        match_crosswalk_path=processed / "missing_cw.csv",
        match_diagnostics_path=processed / "missing_diag.json",
        preprocess_stats_path=processed / "preprocess_stats.json",
        run_manifest_path=processed / "run_manifest.json",
    )
    monkeypatch.setattr(diag_mod, "SETTINGS", settings)

    manifest = diag_mod.build_run_manifest(
        outputs={"nodes_csv": str(nodes_csv), "edges_csv": str(edges_csv)}
    )
    outputs = manifest["outputs"]
    assert "nodes.csv" in outputs
    assert "edges.csv" in outputs
    assert "nodes_csv" not in outputs
    assert "edges_csv" not in outputs


def test_build_data_quality_report_reads_parquet_and_streams_csv(tmp_path: Path, monkeypatch) -> None:
    processed = tmp_path / "processed"
    processed.mkdir()
    l1_pq = processed / "l1.parquet"
    l2_pq = processed / "l2.parquet"
    nodes_csv = processed / "nodes.csv"
    edges_csv = processed / "edges.csv"

    pq.write_table(
        pa.Table.from_pydict(
            {"row_id": [1, 2, 3, 4], "lei": ["LEI1", "LEI1", None, ""]},
            schema=pa.schema([pa.field("row_id", pa.int64()), pa.field("lei", pa.string())]),
        ),
        l1_pq,
    )
    pq.write_table(
        pa.Table.from_pydict(
            {"row_id": [1, 2, 3], "parent_lei": ["A", "B", "C"]},
            schema=pa.schema([pa.field("row_id", pa.int64()), pa.field("parent_lei", pa.string())]),
        ),
        l2_pq,
    )
    pd.DataFrame({"lei": ["LEI1", "LEI2"]}).to_csv(nodes_csv, index=False)
    pd.DataFrame(
        [
            {"firm_i": "A", "firm_j": "B", "relation_type": "DIRECT", "year": "2022"},
            {"firm_i": "A", "firm_j": "B", "relation_type": "DIRECT", "year": "2022"},
            {"firm_i": "C", "firm_j": "B", "relation_type": "DIRECT", "year": "2023"},
        ]
    ).to_csv(edges_csv, index=False)

    settings = dataclasses.replace(
        SETTINGS,
        processed_dir=processed,
        level1_parquet_path=l1_pq,
        level1_csv_path=processed / "absent_l1.csv",
        level2_parquet_path=l2_pq,
        level2_csv_path=processed / "absent_l2.csv",
        nodes_csv_path=nodes_csv,
        edges_csv_path=edges_csv,
        preprocess_stats_path=processed / "preprocess_stats.json",
    )
    monkeypatch.setattr(diag_mod, "SETTINGS", settings)

    report = diag_mod.build_data_quality_report()
    assert report["row_counts"]["entities"] == 4
    assert report["row_counts"]["relationships"] == 3
    assert report["row_counts"]["nodes"] == 2
    assert report["row_counts"]["edges"] == 3
    assert report["checks"]["missing_lei_in_entities"] == 2
    # LEI1 duplicated once, blank/None duplicated once
    assert report["checks"]["duplicate_leis_in_entities"] == 2
    assert report["checks"]["duplicate_edges"] == 1


def test_cli_build_network_includes_edges_dropped_in_summary(tmp_path: Path, monkeypatch) -> None:
    va, vb = _mk_lei("A"), _mk_lei("B")
    processed = tmp_path / "processed"
    processed.mkdir()
    logs_dir = tmp_path / "logs"

    l1_csv = processed / "l1.csv"
    l2_csv = processed / "l2.csv"
    pd.DataFrame(
        {"lei": [va, vb], "legal_name": ["A", "B"], "legal_name_clean": ["a", "b"], "country": ["GB", "GB"]}
    ).to_csv(l1_csv, index=False)
    pd.DataFrame(
        [
            dict(
                parent_lei=va,
                child_lei=vb,
                relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                relationship_status="ACTIVE",
                start_date="2020-01-01",
            ),
            dict(
                parent_lei=vb,
                child_lei=vb,
                relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                relationship_status="ACTIVE",
                start_date="2020-01-01",
            ),
        ]
    ).to_csv(l2_csv, index=False)

    settings = dataclasses.replace(
        SETTINGS,
        processed_dir=processed,
        logs_dir=logs_dir,
        level1_csv_path=l1_csv,
        level1_parquet_path=processed / "none1.parquet",
        level2_csv_path=l2_csv,
        level2_parquet_path=processed / "none2.parquet",
        edges_csv_path=processed / "edges.csv",
        nodes_csv_path=processed / "nodes.csv",
        preprocess_stats_path=processed / "preprocess_stats.json",
        run_manifest_path=processed / "run_manifest.json",
    )
    monkeypatch.setattr(bn, "SETTINGS", settings)
    monkeypatch.setattr(diag_mod, "SETTINGS", settings)
    monkeypatch.setattr(cli, "SETTINGS", settings)

    metrics = cli.cmd_build_network(argparse.Namespace())
    assert metrics["edges_dropped"] == {
        "inactive_status": 0,
        "invalid_lei": 0,
        "self_loops": 1,
        "duplicates": 0,
    }
    diag_mod.append_run_summary("build-network", metrics)
    summary_text = (logs_dir / "RUN_SUMMARY.md").read_text(encoding="utf-8")
    assert "- edges_dropped.self_loops: 1" in summary_text
    assert "- edges_dropped.inactive_status: 0" in summary_text


def test_cli_run_all_includes_edges_dropped(tmp_path: Path, monkeypatch) -> None:
    settings = dataclasses.replace(
        SETTINGS,
        processed_dir=tmp_path / "processed",
        samples_dir=tmp_path / "samples",
        run_manifest_path=tmp_path / "processed" / "run_manifest.json",
        sustainability_output_path=tmp_path / "processed" / "sus.csv",
    )
    monkeypatch.setattr(cli, "SETTINGS", settings)
    monkeypatch.setattr(cli, "preprocess_level1", lambda: {"rows_seen": 2, "rows_written": 2})
    monkeypatch.setattr(cli, "preprocess_level2", lambda: {"rows_seen": 1, "rows_written": 1})
    monkeypatch.setattr(cli, "parse_repex", lambda: {"status": "skipped"})
    monkeypatch.setattr(cli, "write_preprocess_stats", lambda **kw: kw)
    monkeypatch.setattr(cli, "build_sustainability_source", lambda: {"row_counts": {"final_rows": 1}})
    monkeypatch.setattr(
        cli,
        "build_network_outputs",
        lambda: {
            "nodes_rows": 2,
            "edges_rows": 1,
            "edges_dropped": {"inactive_status": 2, "invalid_lei": 1, "self_loops": 3, "duplicates": 0},
            "outputs": {},
        },
    )
    monkeypatch.setattr(
        cli,
        "run_matching",
        lambda *_: {"n_source": 1, "n_auto": 1, "n_review": 0, "n_unmatched": 0},
    )
    monkeypatch.setattr(cli, "build_data_quality_report", lambda **_: {"checks": {"duplicate_edges": 0}})
    monkeypatch.setattr(cli, "build_run_manifest", lambda **_: {"timestamp_utc": "2026-01-01T00:00:00Z"})
    monkeypatch.setattr(cli, "create_output_samples", lambda **_: {})

    metrics = cli.cmd_run_all(argparse.Namespace(sample_rows=5))
    assert metrics["edges_dropped"] == {
        "inactive_status": 2,
        "invalid_lei": 1,
        "self_loops": 3,
        "duplicates": 0,
    }


def test_load_settings_missing_explicit_config_raises(tmp_path: Path, monkeypatch) -> None:
    missing = tmp_path / "does_not_exist.yaml"
    with pytest.raises(FileNotFoundError):
        load_settings(missing)

    monkeypatch.setenv("SGMN_CONFIG_PATH", str(missing))
    with pytest.raises(FileNotFoundError):
        load_settings()

    valid_cfg = tmp_path / "custom.yaml"
    valid_cfg.write_text("matching:\n  auto_threshold: 92.5\n", encoding="utf-8")
    monkeypatch.setenv("SGMN_CONFIG_PATH", str(valid_cfg))
    loaded = load_settings()
    assert loaded.auto_match_threshold == 92.5
    assert loaded.config_path == valid_cfg


def test_build_data_quality_report_csv_fallback_and_empty_inputs(tmp_path: Path, monkeypatch) -> None:
    processed = tmp_path / "processed"
    processed.mkdir()
    l1_csv = processed / "l1.csv"
    l2_csv = processed / "l2.csv"
    pd.DataFrame({"lei": ["LEI1", "LEI1", ""]}).to_csv(l1_csv, index=False)
    pd.DataFrame({"parent_lei": ["A", "B"]}).to_csv(l2_csv, index=False)

    settings = dataclasses.replace(
        SETTINGS,
        processed_dir=processed,
        level1_parquet_path=processed / "missing1.parquet",
        level1_csv_path=l1_csv,
        level2_parquet_path=processed / "missing2.parquet",
        level2_csv_path=l2_csv,
        nodes_csv_path=processed / "missing_nodes.csv",
        edges_csv_path=processed / "missing_edges.csv",
        preprocess_stats_path=processed / "preprocess_stats.json",
    )
    monkeypatch.setattr(diag_mod, "SETTINGS", settings)

    report = diag_mod.build_data_quality_report()
    assert report["row_counts"]["entities"] == 3
    assert report["row_counts"]["relationships"] == 2
    assert report["row_counts"]["nodes"] == 0
    assert report["row_counts"]["edges"] == 0
    assert report["checks"]["duplicate_leis_in_entities"] == 1
    assert report["checks"]["missing_lei_in_entities"] == 1


def test_run_tool_script_passes_repo_root_cwd(monkeypatch) -> None:
    captured = {}

    def _fake_run(cmd, cwd=None, check=False):
        captured["cmd"] = cmd
        captured["cwd"] = cwd
        captured["check"] = check

    monkeypatch.setattr(cli.subprocess, "run", _fake_run)
    cli._run_tool_script("network_sanity.py")
    expected_root = Path(cli.__file__).resolve().parents[1]
    assert captured["cwd"] == expected_root
    assert captured["check"] is True
    assert captured["cmd"][1].endswith("tools/network_sanity.py")
