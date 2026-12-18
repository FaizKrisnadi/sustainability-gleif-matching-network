from __future__ import annotations

import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.config import Settings, load_settings
from src.diagnostics import _redact_string

SEED = 42
TARGET_N = 100

GROUPS = ["auto", "review", "unmatched"]
ALLOWED_LABELS = {"correct", "incorrect", "uncertain"}


def _clean_text(value: object) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _display_path(path: Path, project_root: Path) -> str:
    try:
        return path.resolve().relative_to(project_root.resolve()).as_posix()
    except ValueError:
        return _redact_string(path.as_posix())


def run_generate_matching_eval_report(
    settings: Optional[Settings] = None,
    report_path: Optional[Path] = None,
) -> Dict[str, object]:
    cfg = settings or load_settings()
    labels_path = cfg.samples_dir / "matching_eval_labels.csv"
    template_path = cfg.samples_dir / "matching_eval_labels_template.csv"
    metrics_path = cfg.samples_dir / "matching_eval_metrics.json"
    out_report_path = report_path or (cfg.project_root / "docs" / "matching_eval.md")

    timestamp = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    if labels_path.exists():
        labels_source = labels_path
    else:
        labels_source = template_path

    if not labels_source.exists():
        raise FileNotFoundError(
            "Missing labels input. Run tools/sample_matching_eval.py first to create matching_eval_labels_template.csv."
        )

    labels = pd.read_csv(labels_source, dtype=str).fillna("")
    required_cols = [
        "sample_group",
        "source_id",
        "source_name_raw",
        "matched_lei",
        "matched_legal_name",
        "match_score",
        "label",
        "notes",
    ]
    missing = [col for col in required_cols if col not in labels.columns]
    if missing:
        raise ValueError(f"Labels file missing required columns: {missing}")

    labels["sample_group"] = labels["sample_group"].map(_clean_text).str.lower()
    labels["label"] = labels["label"].map(_clean_text).str.lower()
    labels["notes"] = labels["notes"].map(_clean_text)

    non_blank = labels["label"] != ""
    valid_labeled = labels[labels["label"].isin(ALLOWED_LABELS)]
    has_manual_labels = bool(non_blank.any() and len(valid_labeled) > 0 and labels_path.exists())

    pending_manual_labels = not has_manual_labels

    counts_by_group: dict[str, dict[str, int]] = {}
    for group in GROUPS:
        group_df = labels[labels["sample_group"] == group]
        label_counts = group_df["label"].value_counts().to_dict()
        counts_by_group[group] = {
            "rows_total": int(len(group_df)),
            "correct": int(label_counts.get("correct", 0)),
            "incorrect": int(label_counts.get("incorrect", 0)),
            "uncertain": int(label_counts.get("uncertain", 0)),
            "blank": int(label_counts.get("", 0)),
        }

    auto_df = labels[labels["sample_group"] == "auto"]
    auto_scored = auto_df[auto_df["label"].isin(["correct", "incorrect"])]
    auto_correct = int((auto_scored["label"] == "correct").sum())
    auto_incorrect = int((auto_scored["label"] == "incorrect").sum())
    auto_denom = auto_correct + auto_incorrect

    auto_precision: float | None
    if pending_manual_labels or auto_denom == 0:
        auto_precision = None
    else:
        auto_precision = auto_correct / auto_denom

    note_rows = labels[(labels["notes"] != "") & labels["label"].isin(["incorrect", "uncertain"])]
    note_counter = Counter(note_rows["notes"].tolist())
    top_failure_notes = [
        {"note": note, "count": int(count)}
        for note, count in note_counter.most_common(10)
    ]

    labels_source_display = _display_path(labels_source, cfg.project_root)

    metrics = {
        "generated_at_utc": timestamp,
        "seed": SEED,
        "target_sample_size_per_group": TARGET_N,
        "labels_source": labels_source_display,
        "pending_manual_labels": pending_manual_labels,
        "counts_by_group": counts_by_group,
        "auto_precision": auto_precision,
        "auto_precision_numerator": auto_correct,
        "auto_precision_denominator": auto_denom,
        "failure_notes_top": top_failure_notes,
    }

    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    out_report_path.parent.mkdir(parents=True, exist_ok=True)
    metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    status_line = "PENDING MANUAL LABELS" if pending_manual_labels else "READY"
    precision_text = (
        "PENDING (no valid manual labels for auto group)"
        if auto_precision is None
        else f"{auto_precision:.4f} ({auto_correct}/{auto_denom})"
    )

    lines: list[str] = []
    lines.append("# Matching Evaluation")
    lines.append("")
    lines.append(f"**Status:** {status_line}")
    lines.append("")
    lines.append("## Metadata")
    lines.append(f"- Generated at (UTC): `{timestamp}`")
    lines.append(f"- Labels source: `{labels_source_display}`")
    lines.append(f"- Sampling design: seed=`{SEED}`, target size per group=`{TARGET_N}`")
    lines.append("")
    lines.append("## Label Counts By Group")
    lines.append("| Group | Total | Correct | Incorrect | Uncertain | Blank |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for group in GROUPS:
        row = counts_by_group[group]
        lines.append(
            f"| {group} | {row['rows_total']} | {row['correct']} | {row['incorrect']} | {row['uncertain']} | {row['blank']} |"
        )
    lines.append("")
    lines.append("## Precision Estimate (Auto Group)")
    lines.append(
        "- Definition: `correct / (correct + incorrect)` using only manually labeled auto samples; `uncertain` is ignored."
    )
    lines.append(f"- Estimate: {precision_text}")
    lines.append("")
    lines.append("## Common Failure Patterns")
    if top_failure_notes:
        lines.append("Patterns summarized from `notes` on `incorrect` and `uncertain` labels:")
        for item in top_failure_notes:
            lines.append(f"- {item['note']}: {item['count']}")
    else:
        lines.append("PENDING: no failure-pattern notes captured yet.")
    lines.append("")

    out_report_path.write_text("\n".join(lines), encoding="utf-8")

    print(f"report={out_report_path}")
    print(f"metrics={metrics_path}")
    print(f"status={status_line}")
    return metrics


def main() -> None:
    run_generate_matching_eval_report()


if __name__ == "__main__":
    main()
