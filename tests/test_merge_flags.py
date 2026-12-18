import pandas as pd

from src.build_sustainability_source import (
    _build_source_frame,
    _dedupe,
    _merge_flags,
    build_sustainability_source,
)


def _unified() -> pd.DataFrame:
    return pd.DataFrame(
        [
            dict(
                source_name_clean="acme", source_country_norm="US",
                source_name_raw="Acme US Inc", source_name="Acme US Inc", source_country="USA",
                source_sector="", source_notes="", source_url="",
                source_accessed_date="", has_sbti=1, has_re100=0,
                has_ev100=0, has_ep100=0,
            ),
            dict(
                source_name_clean="acme", source_country_norm="BR",
                source_name_raw="Acme Brasil Ltda", source_name="Acme Brasil Ltda", source_country="Brazil",
                source_sector="", source_notes="", source_url="",
                source_accessed_date="", has_sbti=1, has_re100=0,
                has_ev100=0, has_ep100=0,
            ),
        ]
    )


def _incoming(country_norm: str, country_raw: str = "") -> pd.DataFrame:
    return pd.DataFrame(
        [
            dict(
                source_name_clean="acme", source_country_norm=country_norm,
                source_name_raw="Acme", source_country=country_raw,
                source_sector="", source_notes="Manual RE100 row",
                source_url="", source_accessed_date="",
            )
        ]
    )


def test_incoming_country_match_flags_only_that_row() -> None:
    result = _merge_flags(_unified(), _incoming("BR", "Brazil"), "has_re100", "RE100 manual list")
    out = result["dataframe"]
    assert list(out["has_re100"]) == [0, 1]
    assert result["rows_flagged"] == 1


def test_incoming_without_country_flags_only_first_row() -> None:
    # Pre-fix behavior flagged every same-clean-name row (fan-out over-claim).
    result = _merge_flags(_unified(), _incoming(""), "has_re100", "RE100 manual list")
    out = result["dataframe"]
    assert list(out["has_re100"]) == [1, 0]
    assert result["rows_flagged"] == 1
    assert result["matched_to_existing_rows"] == 1


def test_different_known_country_appends_distinct_entity() -> None:
    result = _merge_flags(_unified(), _incoming("JP", "Japan"), "has_re100", "RE100 manual list")
    out = result["dataframe"]
    assert len(out) == 3
    assert list(out["has_re100"]) == [0, 0, 1]
    assert out.iloc[2]["source_country_norm"] == "JP"
    assert result["matched_to_existing_rows"] == 0
    assert result["added_outside_sbti"] == 1


def test_known_country_falls_back_only_when_existing_country_is_blank() -> None:
    base = pd.DataFrame(
        [
            dict(
                source_name_clean="acme", source_country_norm="",
                source_name_raw="Acme", source_name="Acme", source_country="",
                source_sector="", source_notes="", source_url="",
                source_accessed_date="", has_sbti=1, has_re100=0,
                has_ev100=0, has_ep100=0,
            ),
        ]
    )
    result = _merge_flags(base, _incoming("JP", "Japan"), "has_re100", "RE100 manual list")
    out = result["dataframe"]
    assert len(out) == 1
    assert list(out["has_re100"]) == [1]
    assert result["matched_to_existing_rows"] == 1
    assert result["added_outside_sbti"] == 0


def test_no_match_adds_new_row() -> None:
    incoming = pd.DataFrame(
        [
            dict(
                source_name_clean="zenith", source_country_norm="",
                source_name_raw="Zenith", source_name="Zenith", source_country="",
                source_sector="", source_notes="", source_url="",
                source_accessed_date="",
            )
        ]
    )
    result = _merge_flags(_unified(), incoming, "has_re100", "RE100 manual list")
    out = result["dataframe"]
    assert len(out) == 3
    assert int(out["has_re100"].sum()) == 1
    assert out.iloc[-1]["source_name_clean"] == "zenith"
    assert result["added_outside_sbti"] == 1


def test_build_source_frame_normalizes_country_variants_to_iso2() -> None:
    raw = pd.DataFrame(
        [
            {"Company Name": "Acme Corp", "Country": "United States of America"},
            {"Company Name": "Acme Inc.", "Country": "USA"},
            {"Company Name": "Beta Co", "Country": "Atlantis"},
        ]
    )
    sf = _build_source_frame(raw, "SBTi", "has_sbti", "SBTi")
    assert list(sf.frame["source_country_norm"]) == ["US", "US", "atlantis"]
    deduped, removed = _dedupe(sf.frame)
    assert removed == 1
    assert len(deduped) == 2


def test_build_sustainability_source_end_to_end(tmp_path) -> None:
    sbti_xlsx = tmp_path / "sbti.xlsx"
    re100_csv = tmp_path / "re100.csv"
    ev100_csv = tmp_path / "ev100.csv"
    ep100_csv = tmp_path / "ep100.csv"
    out_csv = tmp_path / "sustainability_source.csv"
    diag_json = tmp_path / "build_diag.json"

    pd.DataFrame(
        [
            {"Company Name": "Acme Inc.", "Country": "United States of America", "Sector": "Energy"},
            {"Company Name": "Acme Ltd", "Country": "Brazil", "Sector": "Energy"},
        ]
    ).to_excel(sbti_xlsx, index=False)

    pd.DataFrame(
        [
            {"Member Name": "Acme Corp", "Country": "USA"},
            {"Member Name": "Acme", "Country": "Japan"},
        ]
    ).to_csv(re100_csv, index=False)

    pd.DataFrame([{"Member Name": "SolarDrive", "Country": "United Kingdom"}]).to_csv(ev100_csv, index=False)
    pd.DataFrame([{"Member Name": "Acme", "Country": "BR"}]).to_csv(ep100_csv, index=False)

    diag = build_sustainability_source(
        sbti_excel_path=sbti_xlsx,
        re100_csv_path=re100_csv,
        ev100_csv_path=ev100_csv,
        ep100_csv_path=ep100_csv,
        output_csv_path=out_csv,
        diagnostics_json_path=diag_json,
    )

    assert diag["row_counts"]["final_rows"] == 4
    out = pd.read_csv(out_csv, dtype=str).fillna("")
    assert len(out) == 4
    # US row merged RE100 ("USA" == "United States of America" -> US)
    us_row = out[out["source_country"] == "United States of America"].iloc[0]
    assert us_row["has_sbti"] == "1"
    assert us_row["has_re100"] == "1"
    assert us_row["has_ep100"] == "0"
    # Brazil row merged EP100 ("BR" == "Brazil" -> BR) and did not get Japan's RE100
    br_row = out[out["source_country"] == "Brazil"].iloc[0]
    assert br_row["has_sbti"] == "1"
    assert br_row["has_re100"] == "0"
    assert br_row["has_ep100"] == "1"
    # Japan row appended cleanly as distinct entity
    jp_row = out[out["source_country"] == "Japan"].iloc[0]
    assert jp_row["has_sbti"] == "0"
    assert jp_row["has_re100"] == "1"
