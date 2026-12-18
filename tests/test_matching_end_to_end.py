from __future__ import annotations

import dataclasses
from pathlib import Path

import pandas as pd
import pytest

import src.match_sustainability as ms
from src.config import SETTINGS


def _setup_matching_env(
    tmp_path: Path,
    monkeypatch,
    entities: pd.DataFrame,
    source: pd.DataFrame,
    **setting_overrides,
):
    level1_csv = tmp_path / "entities.csv"
    level1_pq = tmp_path / "missing.parquet"
    source_csv = tmp_path / "source.csv"
    crosswalk_csv = tmp_path / "crosswalk.csv"
    review_csv = tmp_path / "review.csv"
    diag_json = tmp_path / "diag.json"
    template_csv = tmp_path / "template.csv"

    entities.to_csv(level1_csv, index=False)
    source.to_csv(source_csv, index=False)

    settings = dataclasses.replace(
        SETTINGS,
        level1_csv_path=level1_csv,
        level1_parquet_path=level1_pq,
        sustainability_source_input=source_csv,
        sustainability_output_path=source_csv,
        sustainability_template_path=template_csv,
        match_crosswalk_path=crosswalk_csv,
        review_candidates_path=review_csv,
        match_diagnostics_path=diag_json,
        **setting_overrides,
    )
    monkeypatch.setattr(ms, "SETTINGS", settings)
    return settings


def test_fuzzy_ranking_prefers_auto_match_over_subset_only_hit(tmp_path: Path, monkeypatch) -> None:
    entities = pd.DataFrame(
        [
            {"lei": "LEI_SUBSET", "legal_name": "Alpha Inc", "legal_name_clean": "alpha", "country": "US"},
            {
                "lei": "LEI_TRUE",
                "legal_name": "Alpha Beta Gammas Inc",
                "legal_name_clean": "alpha beta gammas",
                "country": "US",
            },
        ]
    )
    source = pd.DataFrame(
        [
            {
                "source_id": "SUS0001",
                "source_name": "Alpha Beta Gamma Inc",
                "source_country": "United States of America",
                "source_sector": "Energy",
                "source_notes": "",
            }
        ]
    )
    settings = _setup_matching_env(tmp_path, monkeypatch, entities, source)

    diag = ms.run_matching()
    assert diag["n_auto"] == 1
    assert diag["n_review"] == 0

    cw = pd.read_csv(settings.match_crosswalk_path, dtype=str).fillna("")
    assert cw.loc[0, "matched_lei"] == "LEI_TRUE"
    assert cw.loc[0, "match_status"] == "auto"
    assert cw.loc[0, "demotion_reason"] == ""
    # Empty review file still has column headers.
    rev = pd.read_csv(settings.review_candidates_path, dtype=str)
    assert list(rev.columns) == ms.REVIEW_COLUMNS
    assert len(rev) == 0


def test_tied_candidates_ignores_ineligible_hits_but_flags_true_ties(tmp_path: Path, monkeypatch) -> None:
    entities = pd.DataFrame(
        [
            # Two genuine auto-eligible candidates with identical scores for "nordic solar power"
            {
                "lei": "LEI_TIE_1",
                "legal_name": "Nordic Solar Powers",
                "legal_name_clean": "nordic solar powers",
                "country": "SE",
            },
            {
                "lei": "LEI_TIE_2",
                "legal_name": "Nordic Solar Powerz",
                "legal_name_clean": "nordic solar powerz",
                "country": "SE",
            },
            # Subset-only hit with combined=100 must NOT cause a tie against a unique auto match
            {"lei": "LEI_SUBSET", "legal_name": "Helios", "legal_name_clean": "helios", "country": "DE"},
            {
                "lei": "LEI_HELIOS_OK",
                "legal_name": "Helios Clean Energys",
                "legal_name_clean": "helios clean energys",
                "country": "DE",
            },
        ]
    )
    source = pd.DataFrame(
        [
            {
                "source_id": "SUS0001",
                "source_name": "Nordic Solar Power",
                "source_country": "Sweden",
                "source_sector": "",
                "source_notes": "",
            },
            {
                "source_id": "SUS0002",
                "source_name": "Helios Clean Energy",
                "source_country": "Germany",
                "source_sector": "",
                "source_notes": "",
            },
        ]
    )
    settings = _setup_matching_env(tmp_path, monkeypatch, entities, source)

    ms.run_matching()
    cw = pd.read_csv(settings.match_crosswalk_path, dtype=str).fillna("")
    row_tie = cw[cw["source_id"] == "SUS0001"].iloc[0]
    assert row_tie["match_status"] == "review"
    assert row_tie["demotion_reason"] == "tied_candidates"

    row_helios = cw[cw["source_id"] == "SUS0002"].iloc[0]
    assert row_helios["matched_lei"] == "LEI_HELIOS_OK"
    assert row_helios["match_status"] == "auto"
    assert row_helios["demotion_reason"] == ""


def test_fuzzy_candidate_past_max_block_candidates_is_not_arbitrarily_dropped(tmp_path: Path, monkeypatch) -> None:
    rows = [
        {
            "lei": f"LEI_DIST_{i:03d}",
            "legal_name": f"Nordic Distractor {i:03d} AB",
            "legal_name_clean": f"nordic distractor {i:03d}",
            "country": "SE",
        }
        for i in range(80)
    ]
    rows.append(
        {
            "lei": "LEI_TARGET_80",
            "legal_name": "Nordic Renewable Solar Solutions AB",
            "legal_name_clean": "nordic renewable solar solutions",
            "country": "SE",
        }
    )
    entities = pd.DataFrame(rows)
    source = pd.DataFrame(
        [
            {
                "source_id": "SUS0001",
                "source_name": "Nordic Renewable Solar Solution AB",
                "source_country": "Sweden",
                "source_sector": "",
                "source_notes": "",
            }
        ]
    )
    settings = _setup_matching_env(
        tmp_path,
        monkeypatch,
        entities,
        source,
        max_block_candidates=10,
    )

    diag = ms.run_matching()
    assert diag["n_auto"] == 1
    cw = pd.read_csv(settings.match_crosswalk_path, dtype=str).fillna("")
    assert cw.loc[0, "matched_lei"] == "LEI_TARGET_80"
    assert cw.loc[0, "match_status"] == "auto"


def test_exact_match_respects_country_agreement_and_blank_entity_country(tmp_path: Path, monkeypatch) -> None:
    entities = pd.DataFrame(
        [
            {"lei": "LEI_BLANK_COUNTRY", "legal_name": "Acme Solar Ltd", "legal_name_clean": "acme solar", "country": ""},
            {"lei": "LEI_DIFF_COUNTRY", "legal_name": "Beta Wind Inc", "legal_name_clean": "beta wind", "country": "US"},
            {"lei": "LEI_AMB_1", "legal_name": "Gamma Hydro Ltd", "legal_name_clean": "gamma hydro", "country": "GB"},
            {"lei": "LEI_AMB_2", "legal_name": "Gamma Hydro PLC", "legal_name_clean": "gamma hydro", "country": "GB"},
        ]
    )
    source = pd.DataFrame(
        [
            {
                "source_id": "SUS1",
                "source_name": "Acme Solar",
                "source_country": "United Kingdom",
                "source_sector": "",
                "source_notes": "",
            },
            {
                "source_id": "SUS2",
                "source_name": "Beta Wind",
                "source_country": "United Kingdom",
                "source_sector": "",
                "source_notes": "",
            },
            {
                "source_id": "SUS3",
                "source_name": "Gamma Hydro",
                "source_country": "United Kingdom",
                "source_sector": "",
                "source_notes": "",
            },
        ]
    )
    settings = _setup_matching_env(tmp_path, monkeypatch, entities, source, require_country_agreement=True)
    ms.run_matching()
    cw = pd.read_csv(settings.match_crosswalk_path, dtype=str).fillna("").set_index("source_id")

    # Blank GLEIF country must not demote an exact hit.
    assert cw.loc["SUS1", "match_status"] == "auto"
    assert cw.loc["SUS1", "matched_lei"] == "LEI_BLANK_COUNTRY"
    assert cw.loc["SUS1", "demotion_reason"] == ""
    # Known conflicting country demotes when require_country_agreement=True.
    assert cw.loc["SUS2", "match_status"] == "review"
    assert cw.loc["SUS2", "demotion_reason"] == "country_mismatch"
    # Multiple distinct LEIs in-country demote as ambiguous_exact.
    assert cw.loc["SUS3", "match_status"] == "review"
    assert cw.loc["SUS3", "demotion_reason"] == "ambiguous_exact"

    # With require_country_agreement=False, SUS2 becomes auto.
    settings_relaxed = dataclasses.replace(settings, require_country_agreement=False)
    monkeypatch.setattr(ms, "SETTINGS", settings_relaxed)
    ms.run_matching()
    cw2 = pd.read_csv(settings.match_crosswalk_path, dtype=str).fillna("").set_index("source_id")
    assert cw2.loc["SUS2", "match_status"] == "auto"
    assert cw2.loc["SUS2", "demotion_reason"] == ""


def test_zero_row_source_does_not_crash_and_writes_headers(tmp_path: Path, monkeypatch) -> None:
    entities = pd.DataFrame(
        [{"lei": "LEI1", "legal_name": "Alpha Inc", "legal_name_clean": "alpha", "country": "US"}]
    )
    source = pd.DataFrame(columns=["source_id", "source_name", "source_country", "source_sector", "source_notes"])
    settings = _setup_matching_env(tmp_path, monkeypatch, entities, source)

    diag = ms.run_matching()
    assert diag["n_source"] == 0
    assert diag["overall_auto_rate"] == 0.0
    assert all(v is None for v in diag["score_distribution"].values())

    cw = pd.read_csv(settings.match_crosswalk_path, dtype=str)
    rev = pd.read_csv(settings.review_candidates_path, dtype=str)
    assert list(cw.columns) == ms.CROSSWALK_COLUMNS
    assert list(rev.columns) == ms.REVIEW_COLUMNS
    assert len(cw) == 0
    assert len(rev) == 0


def test_prefilter_large_block_surfaces_target_beyond_limit(monkeypatch) -> None:
    # Lower thresholds to keep test fast while exercising the large-block prefilter path.
    monkeypatch.setattr(ms, "_DIRECT_FUZZY_SCAN_LIMIT", 20)
    monkeypatch.setattr(ms, "_LARGE_BLOCK_PREFILTER_LIMIT", 50)

    clean_names = [f"acme distractor {i}" for i in range(120)]
    clean_names[119] = "acme geothermal power solutions"
    indices = list(range(len(clean_names)))

    shortlisted = ms._prefilter_large_block(
        "acme geothermal power solution",
        indices,
        clean_names,
        max_candidates=5,
    )
    assert 119 in shortlisted


def test_lazy_block_indexes_only_builds_accessed_maps() -> None:
    cache = ms._LazyBlockIndexes(["alpha energy", "beta solar"], ["US", "GB"])
    assert cache._country_token is None
    assert cache._country_char is None
    assert cache._token is None
    assert cache._char is None
    assert cache._country is None
    assert cache._all_indices is None

    assert cache.country_token[("US", "alpha")] == [0]
    assert cache._country_token is not None
    assert cache._country_char is None
    assert cache._token is None
    assert cache._char is None
    assert cache._country is None
    assert cache._all_indices is None
