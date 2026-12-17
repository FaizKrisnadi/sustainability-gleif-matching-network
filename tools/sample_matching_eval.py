from __future__ import annotations

import sys
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.config import Settings, load_settings

SEED = 42
TARGET_N = 100

GROUP_TO_FILE = {
    "auto": "matching_eval_sample_auto.csv",
    "review": "matching_eval_sample_review.csv",
    "unmatched": "matching_eval_sample_unmatched.csv",
}


def _build_group_sample(df: pd.DataFrame, status: str) -> pd.DataFrame:
    subset = df[df["match_status"].astype(str).str.lower() == status].copy()
    if len(subset) <= TARGET_N:
        return subset
    return subset.sample(n=TARGET_N, random_state=SEED)


def run_sample_matching_eval(settings: Optional[Settings] = None) -> Dict[str, object]:
    cfg = settings or load_settings()
    input_path = cfg.match_crosswalk_path
    samples_dir = cfg.samples_dir

    if not input_path.exists():
        raise FileNotFoundError(f"Missing required input: {input_path}")

    samples_dir.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(input_path, dtype=str).fillna("")
    required = {
        "source_id",
        "source_name_raw",
        "source_name_clean",
        "matched_lei",
        "matched_legal_name",
        "match_score",
        "score_type",
        "match_status",
    }
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"match_crosswalk.csv is missing required columns: {missing}")

    sample_columns = [
        "source_id",
        "source_name_raw",
        "source_name_clean",
        "matched_lei",
        "matched_legal_name",
        "match_score",
        "score_type",
        "match_status",
    ]
    for optional_col in ("blocking_keys", "demotion_reason"):
        if optional_col in df.columns:
            sample_columns.append(optional_col)

    sampled_by_group: dict[str, pd.DataFrame] = {}
    for group, filename in GROUP_TO_FILE.items():
        sample_df = _build_group_sample(df, group)
        sampled_by_group[group] = sample_df
        out_df = sample_df.reindex(columns=sample_columns)
        out_df.to_csv(samples_dir / filename, index=False)

    label_frames: list[pd.DataFrame] = []
    for group, sample_df in sampled_by_group.items():
        frame = sample_df.reindex(
            columns=[
                "source_id",
                "source_name_raw",
                "matched_lei",
                "matched_legal_name",
                "match_score",
            ]
        ).copy()
        frame.insert(0, "sample_group", group)
        frame["label"] = ""
        frame["notes"] = ""
        label_frames.append(frame)

    labels_template_path = samples_dir / "matching_eval_labels_template.csv"
    labels_template = pd.concat(label_frames, ignore_index=True)
    labels_template.to_csv(labels_template_path, index=False)

    summary = {
        "seed": SEED,
        "target_n": TARGET_N,
        "labels_template": str(labels_template_path),
        "groups": {
            group: {
                "sampled": len(sampled_by_group[group]),
                "available": int((df["match_status"].astype(str).str.lower() == group).sum()),
            }
            for group in GROUP_TO_FILE
        },
    }

    print("matching evaluation samples created")
    print(f"seed={SEED} target_n={TARGET_N}")
    for group, counts in summary["groups"].items():
        print(f"{group}: sampled={counts['sampled']} available={counts['available']}")
    print(f"labels_template={labels_template_path}")
    return summary


def main() -> None:
    run_sample_matching_eval()


if __name__ == "__main__":
    main()
