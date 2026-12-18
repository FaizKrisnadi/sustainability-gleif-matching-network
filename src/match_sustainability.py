from __future__ import annotations

from dataclasses import dataclass
import heapq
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


CROSSWALK_COLUMNS: List[str] = [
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

REVIEW_COLUMNS: List[str] = [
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

_DIRECT_FUZZY_SCAN_LIMIT = 10_000
_LARGE_BLOCK_PREFILTER_LIMIT = 50_000


@dataclass(frozen=True)
class MatchPolicy:
    auto: float = SETTINGS.auto_match_threshold
    review: float = SETTINGS.review_match_threshold
    unmatched: float = SETTINGS.unmatched_threshold
    require_both_scorers_for_auto: bool = SETTINGS.require_both_scorers_for_auto
    require_country_agreement: bool = SETTINGS.require_country_agreement


def _country_agrees(
    source_country_iso: str,
    candidate_country_iso: str,
    require_country_agreement: bool,
) -> bool:
    if not require_country_agreement:
        return True
    if not source_country_iso or not candidate_country_iso:
        return True
    return source_country_iso == candidate_country_iso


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
    return df


def _compute_scores(source_name_clean: str, candidate_name_clean: str) -> Tuple[float, float, float]:
    if fuzz is None:
        raise ImportError("rapidfuzz is required for fuzzy matching. Install project dependencies.")
    s_sort = float(fuzz.token_sort_ratio(source_name_clean, candidate_name_clean))
    s_set = float(fuzz.token_set_ratio(source_name_clean, candidate_name_clean))
    combined = max(s_sort, s_set)
    return s_sort, s_set, combined


def _candidate_score_key(
    s_sort: float,
    s_set: float,
    combined: float,
    source_country_iso: str,
    candidate_country_iso: str,
    policy: MatchPolicy,
) -> Tuple[int, int, int, int, float, float, float]:
    if policy.require_both_scorers_for_auto:
        scorers_ge_auto = int(s_sort >= policy.auto and s_set >= policy.auto)
    else:
        scorers_ge_auto = int(combined >= policy.auto)
    country_ok = int(_country_agrees(source_country_iso, candidate_country_iso, policy.require_country_agreement))
    auto_eligible = int(bool(scorers_ge_auto and country_ok))
    review_eligible = int(combined >= policy.review)
    return (
        auto_eligible,
        scorers_ge_auto,
        review_eligible,
        country_ok,
        min(s_sort, s_set),
        s_sort,
        combined,
    )


def _char_trigrams(text: str) -> Set[str]:
    if len(text) < 3:
        return {text} if text else set()
    return {text[i : i + 3] for i in range(len(text) - 2)}


class _LazyBlockIndexes:
    """Build fallback blocking indexes lazily to avoid holding 6 full dicts in RAM."""

    def __init__(self, clean_names: Sequence[str], entity_countries: Sequence[str]) -> None:
        self._clean_names = clean_names
        self._entity_countries = entity_countries
        self._country_token: Optional[Dict[Tuple[str, str], List[int]]] = None
        self._country_char: Optional[Dict[Tuple[str, str], List[int]]] = None
        self._token: Optional[Dict[str, List[int]]] = None
        self._char: Optional[Dict[str, List[int]]] = None
        self._country: Optional[Dict[str, List[int]]] = None
        self._all_indices: Optional[List[int]] = None

    @property
    def country_token(self) -> Dict[Tuple[str, str], List[int]]:
        if self._country_token is None:
            mapping: Dict[Tuple[str, str], List[int]] = {}
            for idx, (country, name) in enumerate(zip(self._entity_countries, self._clean_names)):
                if country and name:
                    token = name.split(None, 1)[0]
                    mapping.setdefault((country, token), []).append(idx)
            self._country_token = mapping
        return self._country_token

    @property
    def country_char(self) -> Dict[Tuple[str, str], List[int]]:
        if self._country_char is None:
            mapping: Dict[Tuple[str, str], List[int]] = {}
            for idx, (country, name) in enumerate(zip(self._entity_countries, self._clean_names)):
                if country and name:
                    mapping.setdefault((country, name[0]), []).append(idx)
            self._country_char = mapping
        return self._country_char

    @property
    def token(self) -> Dict[str, List[int]]:
        if self._token is None:
            mapping: Dict[str, List[int]] = {}
            for idx, name in enumerate(self._clean_names):
                if name:
                    first = name.split(None, 1)[0]
                    mapping.setdefault(first, []).append(idx)
            self._token = mapping
        return self._token

    @property
    def char(self) -> Dict[str, List[int]]:
        if self._char is None:
            mapping: Dict[str, List[int]] = {}
            for idx, name in enumerate(self._clean_names):
                if name:
                    mapping.setdefault(name[0], []).append(idx)
            self._char = mapping
        return self._char

    @property
    def country(self) -> Dict[str, List[int]]:
        if self._country is None:
            mapping: Dict[str, List[int]] = {}
            for idx, country in enumerate(self._entity_countries):
                if country:
                    mapping.setdefault(country, []).append(idx)
            self._country = mapping
        return self._country

    @property
    def all_indices(self) -> List[int]:
        if self._all_indices is None:
            self._all_indices = list(range(len(self._clean_names)))
        return self._all_indices


def _prefilter_large_block(
    source_clean: str,
    idx_candidates: Sequence[int],
    clean_names: Sequence[str],
    max_candidates: int,
) -> Sequence[int]:
    if len(idx_candidates) <= _DIRECT_FUZZY_SCAN_LIMIT:
        return idx_candidates

    source_tokens = [tok for tok in source_clean.split() if len(tok) >= 2] or source_clean.split()
    source_token_set = set(source_tokens)
    source_trigrams = _char_trigrams(source_clean)
    prefix = source_clean[:3] if len(source_clean) >= 3 else source_clean
    src_len = len(source_clean)

    pool: Sequence[int] = idx_candidates
    if len(idx_candidates) > _LARGE_BLOCK_PREFILTER_LIMIT:
        anchor_tokens = sorted(source_token_set, key=len, reverse=True)
        matched = [
            idx
            for idx in idx_candidates
            if (name := clean_names[idx])
            and ((prefix and prefix in name) or any(tok in name for tok in anchor_tokens))
        ]
        if matched:
            pool = matched

    if len(pool) <= _DIRECT_FUZZY_SCAN_LIMIT:
        return pool

    keep_limit = max(max_candidates * 20, 1000)

    def _overlap_score(idx: int) -> Tuple[int, int, int]:
        name = clean_names[idx]
        if not name:
            return (0, -src_len, -idx)
        cand_tokens = set(name.split())
        shared_tokens = len(source_token_set & cand_tokens)
        shared_trigrams = len(source_trigrams & _char_trigrams(name))
        return (shared_tokens * 3 + shared_trigrams, -abs(len(name) - src_len), -idx)

    return heapq.nlargest(keep_limit, pool, key=_overlap_score)


def _top_candidates_from_indices(
    source_clean: str,
    idx_candidates: Sequence[int],
    clean_names: Sequence[str],
    top_k: int,
    *,
    policy: Optional[MatchPolicy] = None,
    source_country_iso: str = "",
    entity_countries: Optional[Sequence[str]] = None,
    max_candidates: int = 50,
    leis: Optional[Sequence[str]] = None,
) -> Tuple[List[Tuple[float, float, float, int]], bool]:
    if process is None or fuzz is None or not idx_candidates:
        return [], False

    active_policy = policy if policy is not None else MatchPolicy()
    filtered = _prefilter_large_block(source_clean, idx_candidates, clean_names, max_candidates)

    seen: Set[int] = set()
    candidate_ids: List[int] = []
    candidate_names: List[str] = []
    for idx in filtered:
        if idx not in seen:
            name = clean_names[idx]
            if name:
                seen.add(idx)
                candidate_ids.append(idx)
                candidate_names.append(name)

    if not candidate_names:
        return [], False

    shortlist_limit = min(len(candidate_names), max(max_candidates, top_k * 4, 10))
    sort_hits = process.extract(source_clean, candidate_names, scorer=fuzz.token_sort_ratio, limit=shortlist_limit)
    set_hits = process.extract(source_clean, candidate_names, scorer=fuzz.token_set_ratio, limit=shortlist_limit)

    shortlisted_positions: Set[int] = {int(hit[2]) for hit in sort_hits}
    shortlisted_positions.update(int(hit[2]) for hit in set_hits)

    scored: List[Tuple[Tuple[int, int, int, int, float, float, float], float, float, float, int]] = []
    for pos in sorted(shortlisted_positions):
        idx = candidate_ids[pos]
        s_sort, s_set, combined = _compute_scores(source_clean, clean_names[idx])
        cand_country = entity_countries[idx] if entity_countries is not None else ""
        score_key = _candidate_score_key(
            s_sort,
            s_set,
            combined,
            source_country_iso,
            cand_country,
            active_policy,
        )
        scored.append((score_key, combined, s_sort, s_set, idx))

    scored.sort(key=lambda item: (item[0], -item[4]), reverse=True)

    best_score_key, _, _, _, best_idx = scored[0]
    tied_candidates = any(
        score_key == best_score_key
        and (leis is None or leis[idx] != leis[best_idx])
        for score_key, _, _, _, idx in scored[1:]
    )
    top = [(combined, s_sort, s_set, idx) for _, combined, s_sort, s_set, idx in scored[:top_k]]
    return top, tied_candidates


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
        crosswalk_out.parent.mkdir(parents=True, exist_ok=True)
        review_out.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(columns=CROSSWALK_COLUMNS).to_csv(crosswalk_out, index=False)
        pd.DataFrame(columns=REVIEW_COLUMNS).to_csv(review_out, index=False)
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
    del entities

    # Full-table exact index: exact cleaned-name hits must not depend on which
    # slice of a blocked candidate list is scanned for fuzzy matching.
    exact_index: Dict[str, List[int]] = {}
    for idx, clean_name in enumerate(clean_names):
        if clean_name:
            exact_index.setdefault(clean_name, []).append(idx)

    block_indexes = _LazyBlockIndexes(clean_names, entity_countries)

    max_candidates = SETTINGS.max_block_candidates
    top_k = SETTINGS.top_k_candidates
    policy = MatchPolicy(
        auto=SETTINGS.auto_match_threshold,
        review=SETTINGS.review_match_threshold,
        unmatched=SETTINGS.unmatched_threshold,
        require_both_scorers_for_auto=SETTINGS.require_both_scorers_for_auto,
        require_country_agreement=SETTINGS.require_country_agreement,
    )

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

        # Exact cleaned-name hits are resolved against the full entity table
        # before building/querying any fuzzy blocking indexes.
        source_country_iso = source_country
        exact_hits = exact_index.get(source_clean, [])
        if exact_hits:
            exact_blocking_keys = f"{blocking_keys}|block_used=exact_index"
            agreeing = [
                idx
                for idx in exact_hits
                if _country_agrees(source_country_iso, entity_countries[idx], policy.require_country_agreement)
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
                    "blocking_keys": exact_blocking_keys,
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
                            "blocking_keys": exact_blocking_keys,
                            "demotion_reason": demotion_reason,
                        }
                    )
            continue

        idx_candidates: List[int] = []
        block_used = "none"

        if SETTINGS.block_on_country and SETTINGS.block_on_first_token and source_country and first_token:
            idx_candidates = block_indexes.country_token.get((source_country, first_token), [])
            if idx_candidates:
                block_used = "country+first_token"
        if not idx_candidates and SETTINGS.block_on_country and SETTINGS.block_on_first_char and source_country and first_char:
            idx_candidates = block_indexes.country_char.get((source_country, first_char), [])
            if idx_candidates:
                block_used = "country+first_char"
        if not idx_candidates and SETTINGS.block_on_first_token and first_token:
            idx_candidates = block_indexes.token.get(first_token, [])
            if idx_candidates:
                block_used = "first_token"
        if not idx_candidates and SETTINGS.block_on_first_char and first_char:
            idx_candidates = block_indexes.char.get(first_char, [])
            if idx_candidates:
                block_used = "first_char"
        if not idx_candidates and SETTINGS.block_on_country and source_country:
            idx_candidates = block_indexes.country.get(source_country, [])
            if idx_candidates:
                block_used = "country"
        if not idx_candidates:
            idx_candidates = block_indexes.all_indices
            block_used = "all"

        blocking_keys = f"{blocking_keys}|block_used={block_used}"

        top, tied_candidates = _top_candidates_from_indices(
            source_clean=source_clean,
            idx_candidates=idx_candidates,
            clean_names=clean_names,
            top_k=top_k,
            policy=policy,
            source_country_iso=source_country_iso,
            entity_countries=entity_countries,
            max_candidates=max_candidates,
            leis=leis,
        )

        if top:
            best_combined, best_sort, best_set, best_idx = top[0]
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
                    "notes": "Top candidate by deterministic eligibility and similarity rank",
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

    crosswalk = pd.DataFrame(crosswalk_rows, columns=CROSSWALK_COLUMNS)
    review = pd.DataFrame(review_rows, columns=REVIEW_COLUMNS)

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

    score_series = (
        pd.to_numeric(crosswalk["match_score"], errors="coerce")
        if n_source
        else pd.Series(dtype="float64")
    )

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
