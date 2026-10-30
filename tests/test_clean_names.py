from src.clean_names import clean_legal_name, normalize_name, strip_legal_suffixes


def test_normalize_name_unicode_and_ampersand() -> None:
    assert normalize_name("Müller & Söhne GmbH") == "muller and sohne gmbh"


def test_strip_legal_suffixes_terminal_only() -> None:
    assert strip_legal_suffixes("acme inc") == "acme"
    assert strip_legal_suffixes("acme technology") == "acme technology"


def test_clean_legal_name_examples() -> None:
    assert clean_legal_name("ACME, Inc.") == "acme"
    assert clean_legal_name("PT Nusantara Energi Tbk") == "nusantara energi"
    assert clean_legal_name("Example S.p.A.") == "example"


def test_non_decomposable_capitals_are_kept_not_deleted() -> None:
    # "Ł" has no NFKD decomposition; the old ASCII-only filter deleted it
    # ("wroc aw spo ka"). It is now kept as a letter.
    assert clean_legal_name("LG ELECTRONICS WROCŁAW SPÓŁKA") == "lg electronics wrocław społka"


def test_non_latin_names_keep_a_usable_clean_key() -> None:
    # Pre-fix behavior reduced non-Latin names to "".
    assert clean_legal_name("三菱商事株式会社") == "三菱商事株式会社"
    assert clean_legal_name("ПРОМЫШЛЕННОСТЬ ООО") == "промышленность ооо"


def test_swedish_suffixes_stripped() -> None:
    assert clean_legal_name("Vattenfall AB") == "vattenfall"
    assert clean_legal_name("Fasadgruppen Group AB (publ)") == "fasadgruppen group"

