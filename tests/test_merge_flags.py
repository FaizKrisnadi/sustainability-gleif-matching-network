import pandas as pd

from src.build_sustainability_source import _merge_flags


def _unified() -> pd.DataFrame:
    return pd.DataFrame(
        [
            dict(
                source_name_clean="acme", source_country_norm="US",
                source_name_raw="Acme US Inc", source_country="USA",
                source_sector="", source_notes="", source_url="",
                source_accessed_date="", has_sbti=1, has_re100=0,
                has_ev100=0, has_ep100=0,
            ),
            dict(
                source_name_clean="acme", source_country_norm="BR",
                source_name_raw="Acme Brasil Ltda", source_country="Brazil",
                source_sector="", source_notes="", source_url="",
                source_accessed_date="", has_sbti=1, has_re100=0,
                has_ev100=0, has_ep100=0,
            ),
        ]
    )


def _incoming(country_norm: str) -> pd.DataFrame:
    return pd.DataFrame(
        [
            dict(
                source_name_clean="acme", source_country_norm=country_norm,
                source_name_raw="Acme", source_country="",
                source_sector="", source_notes="Manual RE100 row",
                source_url="", source_accessed_date="",
            )
        ]
    )


def test_incoming_country_match_flags_only_that_row() -> None:
    result = _merge_flags(_unified(), _incoming("BR"), "has_re100", "RE100 manual list")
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
