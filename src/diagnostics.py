from __future__ import annotations

import json
import re
import traceback
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd

try:
    import pyarrow.parquet as pq
except Exception:  # pragma: no cover
    pq = None

from .config import SETTINGS
from .io_utils import (
    append_markdown_lines,
    detect_file_type,
    ensure_dirs,
    format_kv_lines,
    utc_now_iso,
    write_json,
)


def _command_log_path() -> Path:
    return SETTINGS.logs_dir / "COMMAND_LOG.md"


def _run_summary_path() -> Path:
    return SETTINGS.logs_dir / "RUN_SUMMARY.md"


def _decision_log_path() -> Path:
    return SETTINGS.logs_dir / "DECISION_LOG.md"


def _error_log_path() -> Path:
    return SETTINGS.logs_dir / "ERROR_LOG.md"


def ensure_log_files() -> None:
    ensure_dirs([SETTINGS.logs_dir])
    defaults = {
        _command_log_path(): "# Command Log",
        _run_summary_path(): "# Run Summary",
        _decision_log_path(): "# Decision Log",
        _error_log_path(): "# Error Log",
    }
    for path, header in defaults.items():
        if not path.exists():
            path.write_text(f"{header}\n", encoding="utf-8")


def log_command(command_text: str) -> None:
    ensure_log_files()
    append_markdown_lines(_command_log_path(), [f"- [{utc_now_iso()}] {_redact_string(command_text)}"])


def log_error(command_text: str, exc: Exception) -> None:
    ensure_log_files()
    lines = [
        "",
        f"## [{utc_now_iso()}] {_redact_string(command_text)}",
        f"- error: {_redact_string(str(exc))}",
        "```",
        _redact_string(traceback.format_exc().rstrip()),
        "```",
    ]
    append_markdown_lines(_error_log_path(), lines)


def log_decision(note: str) -> None:
    ensure_log_files()
    append_markdown_lines(
        _decision_log_path(),
        [
            "",
            f"## [{utc_now_iso()}] Decision",
            f"- {_redact_string(note)}",
        ],
    )


def _flatten_metrics(prefix: str, payload: Dict[str, object], out: Dict[str, object]) -> None:
    for key, value in payload.items():
        joined = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            _flatten_metrics(joined, value, out)
        else:
            out[joined] = value


def append_run_summary(command_name: str, metrics: Dict[str, object]) -> None:
    ensure_log_files()
    redacted_metrics = _redact_payload(metrics)
    flat: Dict[str, object] = {}
    if isinstance(redacted_metrics, dict):
        _flatten_metrics("", redacted_metrics, flat)
    lines = ["", f"## [{utc_now_iso()}] {_redact_string(command_name)}"]
    lines.extend(format_kv_lines(flat))
    append_markdown_lines(_run_summary_path(), lines)


def _read_json(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _redact_string(value: str) -> str:
    # Keep local absolute paths out of shared artifacts: the repo is public
    # and path leakage contradicts the "public-safe" redaction pass.
    home_candidates: List[str] = []
    for candidate in (Path.home(), Path.home().resolve()):
        text = str(candidate).rstrip("/\\")
        if text and text not in home_candidates:
            home_candidates.append(text)
        posix_text = candidate.as_posix().rstrip("/")
        if posix_text and posix_text not in home_candidates:
            home_candidates.append(posix_text)

    redacted = value
    for home in sorted(home_candidates, key=len, reverse=True):
        pattern = re.compile(
            r"(?<![A-Za-z0-9_.-])" + re.escape(home) + r"(?=$|[/\\]|[\s'\"`,;:\)\]\}\>])"
        )
        redacted = pattern.sub("~", redacted)
    return redacted


def _redact_payload(payload: object) -> object:
    if isinstance(payload, dict):
        return {key: _redact_payload(value) for key, value in payload.items()}
    if isinstance(payload, list):
        return [_redact_payload(value) for value in payload]
    if isinstance(payload, tuple):
        return [_redact_payload(value) for value in payload]
    if isinstance(payload, Path):
        return _redact_string(str(payload))
    if isinstance(payload, str):
        return _redact_string(payload)
    return payload


def inspect_inputs() -> Dict[str, object]:
    from .gleif_level1 import resolve_level1_input
    from .gleif_level2 import resolve_level2_input, resolve_repex_input

    level1 = resolve_level1_input()
    level2 = resolve_level2_input()
    repex = resolve_repex_input()

    files = {
        "gleif_level1": level1,
        "gleif_level2": level2,
        "gleif_repex": repex,
        "sbti_excel": SETTINGS.sbti_excel_input,
        "re100_csv": SETTINGS.re100_csv_input,
        "ev100_csv": SETTINGS.ev100_csv_input,
        "ep100_csv": SETTINGS.ep100_csv_input,
        "sustainability_source_csv": SETTINGS.sustainability_source_input or SETTINGS.sustainability_output_path,
    }

    info: Dict[str, object] = {}
    for key, path in files.items():
        if path is None:
            info[key] = {
                "path": None,
                "exists": False,
                "detected_type": "missing",
                "size_bytes": 0,
            }
            continue
        info[key] = detect_file_type(path)

    return _redact_payload({
        "timestamp_utc": utc_now_iso(),
        "config_path": str(SETTINGS.config_path) if SETTINGS.config_path else None,
        "inputs": info,
    })


def _csv_columns(path: Path) -> List[str]:
    try:
        return list(pd.read_csv(path, nrows=0).columns)
    except pd.errors.EmptyDataError:
        return []


def _count_table_rows(parquet_path: Optional[Path], csv_path: Path, chunk_size: int = 100_000) -> int:
    if parquet_path is not None and parquet_path.exists() and pq is not None:
        return int(pq.ParquetFile(parquet_path).metadata.num_rows)
    if not csv_path.exists():
        return 0
    cols = _csv_columns(csv_path)
    if not cols:
        return 0
    total = 0
    for chunk in pd.read_csv(csv_path, usecols=[0], dtype=str, chunksize=chunk_size):
        total += len(chunk)
    return int(total)


def _check_entities_quality(
    parquet_path: Path,
    csv_path: Path,
    chunk_size: int = 100_000,
) -> Tuple[int, int, int]:
    row_count = 0
    duplicate_lei_count = 0
    missing_lei_count = 0
    seen_leis: Set[str] = set()

    if parquet_path.exists() and pq is not None:
        pf = pq.ParquetFile(parquet_path)
        if "lei" not in pf.schema_arrow.names:
            return int(pf.metadata.num_rows), 0, 0
        for batch in pf.iter_batches(batch_size=chunk_size, columns=["lei"]):
            for raw in batch.column(0).to_pylist():
                row_count += 1
                val = "" if raw is None else str(raw)
                if val.strip() == "":
                    missing_lei_count += 1
                if val in seen_leis:
                    duplicate_lei_count += 1
                else:
                    seen_leis.add(val)
        return row_count, duplicate_lei_count, missing_lei_count

    if not csv_path.exists():
        return 0, 0, 0

    cols = _csv_columns(csv_path)
    if not cols:
        return 0, 0, 0
    if "lei" not in cols:
        return _count_table_rows(None, csv_path, chunk_size), 0, 0

    for chunk in pd.read_csv(csv_path, usecols=["lei"], dtype=str, chunksize=chunk_size):
        for val in chunk["lei"].fillna("").astype(str).tolist():
            row_count += 1
            if val.strip() == "":
                missing_lei_count += 1
            if val in seen_leis:
                duplicate_lei_count += 1
            else:
                seen_leis.add(val)
    return row_count, duplicate_lei_count, missing_lei_count


def _check_edges_quality(csv_path: Path, chunk_size: int = 100_000) -> Tuple[int, int]:
    if not csv_path.exists():
        return 0, 0
    cols = _csv_columns(csv_path)
    if not cols:
        return 0, 0
    subset = ["firm_i", "firm_j", "relation_type", "year"]
    if not set(subset).issubset(set(cols)):
        return _count_table_rows(None, csv_path, chunk_size), 0

    row_count = 0
    duplicate_edges = 0
    seen_edges: Set[Tuple[str, str, str, str]] = set()
    for chunk in pd.read_csv(csv_path, usecols=subset, dtype=str, chunksize=chunk_size):
        cleaned = chunk[subset].fillna("").astype(str)
        for key in cleaned.itertuples(index=False, name=None):
            row_count += 1
            if key in seen_edges:
                duplicate_edges += 1
            else:
                seen_edges.add(key)
    return row_count, duplicate_edges


def build_data_quality_report(preprocess_stats: Optional[Dict[str, object]] = None) -> Dict[str, object]:
    if preprocess_stats is None:
        preprocess_stats = _read_json(SETTINGS.preprocess_stats_path)

    entities_count, duplicate_lei_count, missing_lei_count = _check_entities_quality(
        SETTINGS.level1_parquet_path,
        SETTINGS.level1_csv_path,
    )
    relationships_count = _count_table_rows(SETTINGS.level2_parquet_path, SETTINGS.level2_csv_path)
    nodes_count = _count_table_rows(None, SETTINGS.nodes_csv_path)
    edges_count, duplicate_edges = _check_edges_quality(SETTINGS.edges_csv_path)

    report = {
        "checks": {
            "duplicate_leis_in_entities": duplicate_lei_count,
            "missing_lei_in_entities": missing_lei_count,
            "duplicate_edges": duplicate_edges,
        },
        "row_counts": {
            "entities": entities_count,
            "relationships": relationships_count,
            "nodes": nodes_count,
            "edges": edges_count,
            "level1_rows_seen": int(preprocess_stats.get("level1", {}).get("rows_seen", 0)) if preprocess_stats else 0,
            "level1_rows_written": int(preprocess_stats.get("level1", {}).get("rows_written", 0)) if preprocess_stats else 0,
            "level2_rows_seen": int(preprocess_stats.get("level2", {}).get("rows_seen", 0)) if preprocess_stats else 0,
            "level2_rows_written": int(preprocess_stats.get("level2", {}).get("rows_written", 0)) if preprocess_stats else 0,
        },
    }

    write_json(SETTINGS.processed_dir / "data_quality.json", report)
    return report


def write_preprocess_stats(
    level1_stats: Optional[Dict[str, object]] = None,
    level2_stats: Optional[Dict[str, object]] = None,
    repex_stats: Optional[Dict[str, object]] = None,
) -> Dict[str, object]:
    current = _read_json(SETTINGS.preprocess_stats_path)

    if level1_stats is not None:
        current["level1"] = level1_stats
    if level2_stats is not None:
        current["level2"] = level2_stats
    if repex_stats is not None:
        current["repex"] = repex_stats

    write_json(SETTINGS.preprocess_stats_path, current)
    return current


def build_run_manifest(
    level1_stats: Optional[Dict[str, object]] = None,
    level2_stats: Optional[Dict[str, object]] = None,
    outputs: Optional[Dict[str, str]] = None,
) -> Dict[str, object]:
    preprocess_stats = _read_json(SETTINGS.preprocess_stats_path)

    level1 = level1_stats or preprocess_stats.get("level1", {})
    level2 = level2_stats or preprocess_stats.get("level2", {})

    # Rebuild the outputs map from what exists on disk now instead of merging
    # the previous manifest: merged entries can outlive the files they name
    # and make the manifest claim outputs the latest run never produced.
    outputs_fresh: Dict[str, str] = {}
    seen_output_paths: Set[Path] = set()
    for candidate in [
        SETTINGS.level1_csv_path,
        SETTINGS.level2_csv_path,
        SETTINGS.nodes_csv_path,
        SETTINGS.edges_csv_path,
        SETTINGS.sustainability_output_path,
        SETTINGS.match_crosswalk_path,
        SETTINGS.match_diagnostics_path,
    ]:
        if candidate.exists():
            outputs_fresh[candidate.name] = str(candidate)
            seen_output_paths.add(candidate.resolve())
    if outputs:
        for key, value in outputs.items():
            if not value:
                continue
            out_path = Path(str(value))
            resolved_out = out_path.resolve()
            if resolved_out in seen_output_paths:
                continue
            canonical_key = out_path.name or key
            if canonical_key in outputs_fresh:
                canonical_key = key
            outputs_fresh[canonical_key] = str(value)
            seen_output_paths.add(resolved_out)

    inputs: Dict[str, object] = {}
    for label, stats in [("level1", level1), ("level2", level2)]:
        input_path = stats.get("input_path")
        if input_path:
            inputs[label] = detect_file_type(Path(str(input_path)))

    manifest = {
        "timestamp_utc": utc_now_iso(),
        "inputs": inputs,
        "level1": {
            "rows_read": int(level1.get("rows_seen", 0)),
            "rows_written": int(level1.get("rows_written", 0)),
            "skipped_rows": int(level1.get("skipped_rows", 0)),
        },
        "level2": {
            "rows_read": int(level2.get("rows_seen", 0)),
            "rows_written": int(level2.get("rows_written", 0)),
            "skipped_rows": int(level2.get("skipped_rows", 0)),
        },
        "outputs": outputs_fresh,
    }

    write_json(SETTINGS.run_manifest_path, _redact_payload(manifest))
    return _redact_payload(manifest)


def create_output_samples(sample_rows: int = 50) -> Dict[str, object]:
    ensure_dirs([SETTINGS.samples_dir])

    outputs = {
        "match_crosswalk": (SETTINGS.match_crosswalk_path, SETTINGS.samples_dir / "match_crosswalk_sample.csv"),
        "edges": (SETTINGS.edges_csv_path, SETTINGS.samples_dir / "edges_sample.csv"),
        "nodes": (SETTINGS.nodes_csv_path, SETTINGS.samples_dir / "nodes_sample.csv"),
    }

    summary: Dict[str, object] = {}

    for label, (src, dst) in outputs.items():
        if src.exists():
            df = pd.read_csv(src, nrows=sample_rows, dtype=str)
            df.to_csv(dst, index=False)
            summary[label] = {
                "source": str(src),
                "sample": str(dst),
                "sample_rows": int(len(df)),
            }
        else:
            pd.DataFrame().to_csv(dst, index=False)
            summary[label] = {
                "source": str(src),
                "sample": str(dst),
                "sample_rows": 0,
            }

    manifest_sample_path = SETTINGS.samples_dir / "run_manifest_sample.json"
    if SETTINGS.run_manifest_path.exists():
        manifest = _read_json(SETTINGS.run_manifest_path)
        write_json(manifest_sample_path, _redact_payload(manifest))
        summary["run_manifest"] = {
            "sample": str(manifest_sample_path),
        }

    return summary
