from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Set, Tuple

import pandas as pd

try:
    from rapidfuzz import fuzz, process
except Exception:  # pragma: no cover
    fuzz = None
    process = None

from .clean_names import clean_legal_name
from .config import SETTINGS
from .countries import normalize_country
from .io_utils import write_json


@dataclass(frozen=True)
class MatchThresholds:
    auto: float = SETTINGS.auto_match_threshold
    review: float = SETTINGS.review_match_threshold
    unmatched: float = SETTINGS.unmatched_threshold


@dataclass(frozen=True)
class MatchPolicy:
    auto: float = SETTINGS.auto_match_threshold
    review: float = SETTINGS.review_match_threshold
    unmatched: float = SETTINGS.unmatched_threshold
    require_both_scorers_for_auto: bool = SETTINGS.require_both_scorers_for_auto
    require_country_agreement: bool = SETTINGS.require_country_agreement


def classify_match_status(score: Optional[float], thresholds: MatchThresholds = MatchThresholds()) -> str:
    if score is None:
        return "unmatched"
    if score >= thresholds.auto:
        return "auto"
    if score >= thresholds.review:
        return "review"
    return "unmatched"


def classify_match(
    s_sort: float,
    s_set: float,
    combined: float,
    source_country_iso: str,
    candidate_country_iso: str,
    policy: MatchPolicy = MatchPolicy(),
    tied_candidates: bool = False,
) -> Tuple[str, str]:
    """Classify one source/candidate pair, returning (status, demotion_reason).

    Auto acceptance is strict:
    - combined score must reach the auto threshold, AND
    - when ``require_both_scorers_for_auto`` is set, both token_sort_ratio and
      token_set_ratio must reach it (token_set_ratio returns 100 whenever one
      cleaned name is a token-subset of the other, which otherwise produces
      score-100 false merges), AND
    - when ``require_country_agreement`` is set, the two ISO country codes must
      agree whenever both are known; unknown countries on either side do not
      demote.
    Demoted pairs stay in ``review`` with the reason recorded.
    """
    if combined < policy.review:
        return "unmatched", ""
    if combined >= policy.auto:
        reasons: List[str] = []
        if policy.require_both_scorers_for_auto and (s_sort < policy.auto or s_set < policy.auto):
            reasons.append("subset_only" if s_set >= policy.auto else "sort_only")
        if (
            policy.require_country_agreement
            and source_country_iso
            and candidate_country_iso
            and source_country_iso != candidate_country_iso
        ):
            reasons.append("country_mismatch")
        if tied_candidates:
            reasons.append("tied_candidates")
        if not reasons:
            return "auto", ""
        return "review", ";".join(reasons)
    return "review", "below_auto_threshold"


def ensure_sustainability_template(template_path: Path) -> None:
    if template_path.exists():
        return
    template_path.parent.mkdir(parents=True, exist_ok=True)
    template = pd.DataFrame(
        columns=[
            "source_id",
            "source_name",
            "source_country",
            "source_sector",
            "source_notes",
            "has_sbti",
            "has_re100",
            "has_ev100",
            "has_ep100",
            "source_url",
            "source_accessed_date",
        ]
    )
    template.to_csv(template_path, index=False)


def _read_entities_for_matching() -> pd.DataFrame:
    cols = ["lei", "legal_name", "legal_name_clean", "country"]

    if SETTINGS.level1_parquet_path.exists():
        df = pd.read_parquet(SETTINGS.level1_parquet_path, columns=cols)
    else:
        df = pd.read_csv(SETTINGS.level1_csv_path, usecols=cols, dtype=str)

    for c in cols:
        df[c] = df[c].fillna("").astype(str)

    df = df[df["lei"].str.strip() != ""].copy().reset_index(drop=True)
    df["country_norm"] = df["country"].map(normalize_country)
    df["first_char"] = df["legal_name_clean"].str[:1]
    df["first_token"] = df["legal_name_clean"].str.split().str[0].fillna("")
    return df


def _compute_scores(source_name_clean: str, candidate_name_clean: str) -> Tuple[float, float, float]:
    if fuzz is None:
        raise ImportError("rapidfuzz is required for fuzzy matching. Install project dependencies.")
    s_sort = float(fuzz.token_sort_ratio(source_name_clean, candidate_name_clean))
    s_set = float(fuzz.token_set_ratio(source_name_clean, candidate_name_clean))
    combined = max(s_sort, s_set)
    return s_sort, s_set, combined


def _build_index_map(df: pd.DataFrame, key_cols: Sequence[str]) -> Dict[Tuple[str, ...], List[int]]:
    index_map: Dict[Tuple[str, ...], List[int]] = {}
    for idx, row in enumerate(df[list(key_cols)].itertuples(index=False, name=None)):
        key = tuple(str(v) for v in row)
        index_map.setdefault(key, []).append(idx)
    return index_map


def _top_candidates_from_indices(
    source_clean: str,
    idx_candidates: List[int],
    clean_names: List[str],
    top_k: int,
) -> List[Tuple[float, float, float, int]]:
    if process is None or fuzz is None or not idx_candidates:
        return []

    unique_ids = list(dict.fromkeys(idx_candidates))
    choices = {idx: clean_names[idx] for idx in unique_ids if clean_names[idx]}
    if not choices:
        return []

    shortlist_limit = max(top_k * 2, 6)
    sort_hits = process.extract(source_clean, choices, scorer=fuzz.token_sort_ratio, limit=shortlist_limit)
    set_hits = process.extract(source_clean, choices, scorer=fuzz.token_set_ratio, limit=shortlist_limit)

    shortlisted_ids: Set[int] = set(int(hit[2]) for hit in sort_hits)
    shortlisted_ids.update(int(hit[2]) for hit in set_hits)

    scored: List[Tuple[float, float, float, int]] = []
    for idx in shortlisted_ids:
        s_sort, s_set, combined = _compute_scores(source_clean, clean_names[idx])
        scored.append((combined, s_sort, s_set, idx))

    scored.sort(key=lambda x: x[0], reverse=True)
    return scored[:top_k]


def run_matching(source_input: Optional[Path] = None) -> Dict[str, object]:
    template_path = SETTINGS.sustainability_template_path
    ensure_sustainability_template(template_path)

    crosswalk_out = SETTINGS.match_crosswalk_path
    review_out = SETTINGS.review_candidates_path
    diagnostics_out = SETTINGS.match_diagnostics_path

    source_path = source_input or SETTINGS.sustainability_source_input or SETTINGS.sustainability_output_path

    if not source_path.exists():
        diagnostics = {
            "n_source": 0,
            "n_auto": 0,
            "n_review": 0,
            "n_unmatched": 0,
            "status": "source_input_missing",
            "expected_input": str(source_path),
            "template_created": str(template_path),
        }
        pd.DataFrame(
            columns=[
                "source_id",
                "source_name_raw",
                "source_name_clean",
                "matched_lei",
                "matched_legal_name",
                "matched_legal_name_clean",
                "match_score",
                "score_type",
                "match_method",
                "match_status",
                "blocking_keys",
                "demotion_reason",
                "notes",
            ]
        ).to_csv(crosswalk_out, index=False)
        pd.DataFrame(
            columns=[
                "source_id",
                "source_name_raw",
                "candidate_lei",
                "candidate_legal_name",
                "candidate_legal_name_clean",
                "token_sort_ratio",
                "token_set_ratio",
                "combined_score",
                "blocking_keys",
                "demotion_reason",
            ]
        ).to_csv(review_out, index=False)
        write_json(diagnostics_out, diagnostics)
        return diagnostics

    src = pd.read_csv(source_path, dtype=str).fillna("")
    required_cols = {"source_id", "source_name", "source_country", "source_sector", "source_notes"}
    missing = sorted(required_cols - set(src.columns))
    if missing:
        raise ValueError(f"Source file missing required columns: {missing}")

    src["source_name_clean"] = src["source_name"].map(clean_legal_name)
    src["source_country_norm"] = src["source_country"].map(normalize_country)
    src["first_char"] = src["source_name_clean"].str[:1]
    src["first_token"] = src["source_name_clean"].str.split().str[0].fillna("")

    entities = _read_entities_for_matching()

    leis = entities["lei"].tolist()
    legal_names = entities["legal_name"].tolist()
    clean_names = entities["legal_name_clean"].tolist()
    entity_countries = entities["country_norm"].tolist()

    # Full-table exact index: exact cleaned-name hits must not depend on which
    # slice of a blocked candidate list survives the max_block_candidates cut.
    exact_index: Dict[str, List[int]] = {}
    for idx, clean_name in enumerate(clean_names):
        if clean_name:
            exact_index.setdefault(clean_name, []).append(idx)

    idx_country_token = _build_index_map(entities, ["country_norm", "first_token"])
    idx_country_char = _build_index_map(entities, ["country_norm", "first_char"])
    idx_token = _build_index_map(entities, ["first_token"])
    idx_char = _build_index_map(entities, ["first_char"])
    idx_country = _build_index_map(entities, ["country_norm"])
    all_indices = list(range(len(entities)))

    max_candidates = SETTINGS.max_block_candidates
    top_k = SETTINGS.top_k_candidates
    policy = MatchPolicy()

    crosswalk_rows: List[Dict[str, object]] = []
    review_rows: List[Dict[str, object]] = []

    for row in src.itertuples(index=False):
        source_clean = str(row.source_name_clean).strip()
        source_country = str(row.source_country_norm).strip()
        first_token = str(row.first_token).strip()
        first_char = str(row.first_char).strip()

        blocking_keys = f"country={source_country or 'NA'}|first_char={first_char}|first_token={first_token}"

        if not source_clean:
            crosswalk_rows.append(
                {
                    "source_id": row.source_id,
                    "source_name_raw": row.source_name,
                    "source_name_clean": source_clean,
                    "matched_lei": "",
                    "matched_legal_name": "",
                    "matched_legal_name_clean": "",
                    "match_score": "",
                    "score_type": "",
                    "match_method": "none",
                    "match_status": "unmatched",
                    "blocking_keys": blocking_keys,
                    "demotion_reason": "",
                    "notes": "Empty cleaned source name",
                }
            )
            continue

        idx_candidates: List[int] = []
        block_used = "none"

        if SETTINGS.block_on_country and SETTINGS.block_on_first_token and source_country and first_token:
            idx_candidates = idx_country_token.get((source_country, first_token), [])
            if idx_candidates:
                block_used = "country+first_token"
        if not idx_candidates and SETTINGS.block_on_country and SETTINGS.block_on_first_char and source_country and first_char:
            idx_candidates = idx_country_char.get((source_country, first_char), [])
            if idx_candidates:
                block_used = "country+first_char"
        if not idx_candidates and SETTINGS.block_on_first_token and first_token:
            idx_candidates = idx_token.get((first_token,), [])
            if idx_candidates:
                block_used = "first_token"
        if not idx_candidates and SETTINGS.block_on_first_char and first_char:
            idx_candidates = idx_char.get((first_char,), [])
            if idx_candidates:
                block_used = "first_char"
        if not idx_candidates and SETTINGS.block_on_country and source_country:
            idx_candidates = idx_country.get((source_country,), [])
            if idx_candidates:
                block_used = "country"
        if not idx_candidates:
            idx_candidates = all_indices
            block_used = "all"

        blocking_keys = f"{blocking_keys}|block_used={block_used}"

        # Exact cleaned-name hits are resolved against the full entity table
        # so the blocked/truncated candidate slice cannot hide the true match.
        source_country_iso = source_country
        exact_hits = exact_index.get(source_clean, [])
        if exact_hits:
            agreeing = [
                idx
                for idx in exact_hits
                if not source_country_iso or entity_countries[idx] == source_country_iso
            ]
            distinct_agreeing_leis = {leis[idx] for idx in agreeing}
            if len(agreeing) == 1 or len(distinct_agreeing_leis) == 1:
                exact_idx = agreeing[0]
                status, demotion_reason = "auto", ""
            elif agreeing:
                # Several distinct entities share the cleaned name in-country;
                # cleaned names alone cannot disambiguate them.
                exact_idx = agreeing[0]
                status, demotion_reason = "review", "ambiguous_exact"
            else:
                # Exact cleaned-name hits exist, but every candidate is in a
                # different known country than the source row.
                exact_idx = exact_hits[0]
                status, demotion_reason = "review", "country_mismatch"

            crosswalk_rows.append(
                {
                    "source_id": row.source_id,
                    "source_name_raw": row.source_name,
                    "source_name_clean": source_clean,
                    "matched_lei": leis[exact_idx],
                    "matched_legal_name": legal_names[exact_idx],
                    "matched_legal_name_clean": clean_names[exact_idx],
                    "match_score": 100.0,
                    "score_type": "exact",
                    "match_method": "exact",
                    "match_status": status,
                    "blocking_keys": blocking_keys,
                    "demotion_reason": demotion_reason,
                    "notes": "Exact match on cleaned names",
                }
            )
            if status == "review":
                for idx in (agreeing or exact_hits)[:top_k]:
                    review_rows.append(
                        {
                            "source_id": row.source_id,
                            "source_name_raw": row.source_name,
                            "candidate_lei": leis[idx],
                            "candidate_legal_name": legal_names[idx],
                            "candidate_legal_name_clean": clean_names[idx],
                            "token_sort_ratio": "",
                            "token_set_ratio": "",
                            "combined_score": 100.0,
                            "blocking_keys": blocking_keys,
                            "demotion_reason": demotion_reason,
                        }
                    )
            continue

        # Truncation applies only to the fuzzy scan; exact matching above
        # already covered the full entity table.
        if len(idx_candidates) > max_candidates:
            idx_candidates = idx_candidates[:max_candidates]

        top = _top_candidates_from_indices(
            source_clean=source_clean,
            idx_candidates=idx_candidates,
            clean_names=clean_names,
            top_k=top_k,
        )

        if top:
            best_combined, best_sort, best_set, best_idx = top[0]
            tied_candidates = any(
                combined == best_combined and leis[idx] != leis[best_idx]
                for combined, _, _, idx in top[1:]
            )
            status, demotion_reason = classify_match(
                best_sort,
                best_set,
                best_combined,
                source_country_iso,
                entity_countries[best_idx],
                policy=policy,
                tied_candidates=tied_candidates,
            )
            crosswalk_rows.append(
                {
                    "source_id": row.source_id,
                    "source_name_raw": row.source_name,
                    "source_name_clean": source_clean,
                    "matched_lei": leis[best_idx] if status != "unmatched" else "",
                    "matched_legal_name": legal_names[best_idx] if status != "unmatched" else "",
                    "matched_legal_name_clean": clean_names[best_idx] if status != "unmatched" else "",
                    "match_score": best_combined,
                    "score_type": "combined_max_token_sort_token_set",
                    "match_method": "fuzzy",
                    "match_status": status,
                    "blocking_keys": blocking_keys,
                    "demotion_reason": demotion_reason,
                    "notes": "Top candidate by max(token_sort_ratio, token_set_ratio)",
                }
            )

            if status == "review":
                for combined, s_sort, s_set, idx in top:
                    review_rows.append(
                        {
                            "source_id": row.source_id,
                            "source_name_raw": row.source_name,
                            "candidate_lei": leis[idx],
                            "candidate_legal_name": legal_names[idx],
                            "candidate_legal_name_clean": clean_names[idx],
                            "token_sort_ratio": s_sort,
                            "token_set_ratio": s_set,
                            "combined_score": combined,
                            "blocking_keys": blocking_keys,
                            "demotion_reason": demotion_reason,
                        }
                    )
        else:
            crosswalk_rows.append(
                {
                    "source_id": row.source_id,
                    "source_name_raw": row.source_name,
                    "source_name_clean": source_clean,
                    "matched_lei": "",
                    "matched_legal_name": "",
                    "matched_legal_name_clean": "",
                    "match_score": "",
                    "score_type": "",
                    "match_method": "none",
                    "match_status": "unmatched",
                    "blocking_keys": blocking_keys,
                    "demotion_reason": "",
                    "notes": "No candidates after blocking",
                }
            )

    crosswalk = pd.DataFrame(crosswalk_rows)
    review = pd.DataFrame(review_rows)

    crosswalk_out.parent.mkdir(parents=True, exist_ok=True)
    crosswalk.to_csv(crosswalk_out, index=False)
    review.to_csv(review_out, index=False)

    n_source = int(len(crosswalk))
    n_auto = int((crosswalk["match_status"] == "auto").sum()) if n_source else 0
    n_review = int((crosswalk["match_status"] == "review").sum()) if n_source else 0
    n_unmatched = int((crosswalk["match_status"] == "unmatched").sum()) if n_source else 0

    demotion_reason_counter: Dict[str, int] = {}
    if n_source and "demotion_reason" in crosswalk.columns:
        for reason in crosswalk["demotion_reason"].fillna(""):
            text = str(reason).strip()
            if text:
                demotion_reason_counter[text] = demotion_reason_counter.get(text, 0) + 1

    score_series = pd.to_numeric(crosswalk["match_score"], errors="coerce")

    diagnostics = {
        "n_source": n_source,
        "n_auto": n_auto,
        "n_review": n_review,
        "n_unmatched": n_unmatched,
        "overall_auto_rate": float(n_auto / n_source) if n_source else 0.0,
        "score_distribution": {
            "min": float(score_series.min()) if not score_series.dropna().empty else None,
            "p25": float(score_series.quantile(0.25)) if not score_series.dropna().empty else None,
            "median": float(score_series.median()) if not score_series.dropna().empty else None,
            "p75": float(score_series.quantile(0.75)) if not score_series.dropna().empty else None,
            "max": float(score_series.max()) if not score_series.dropna().empty else None,
        },
        "blocking": {
            "use_country": SETTINGS.block_on_country,
            "use_first_token": SETTINGS.block_on_first_token,
            "use_first_char": SETTINGS.block_on_first_char,
            "max_block_candidates": SETTINGS.max_block_candidates,
            "top_k_candidates": SETTINGS.top_k_candidates,
        },
        "thresholds": {
            "auto": SETTINGS.auto_match_threshold,
            "review": SETTINGS.review_match_threshold,
            "unmatched": SETTINGS.unmatched_threshold,
        },
        "demotion_reasons": demotion_reason_counter,
        "outputs": {
            "crosswalk_csv": str(crosswalk_out),
            "review_csv": str(review_out),
        },
    }

    write_json(diagnostics_out, diagnostics)
    return diagnostics
