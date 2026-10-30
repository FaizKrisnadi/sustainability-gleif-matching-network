from src.countries import normalize_country


def test_iso2_passthrough() -> None:
    assert normalize_country("BR") == "BR"
    assert normalize_country("ng") == "NG"
    assert normalize_country(" US ") == "US"


def test_sbti_style_country_names() -> None:
    # Variants observed in committed sample blocking_keys values.
    assert normalize_country("TAIWAN, PROVINCE OF CHINA") == "TW"
    assert normalize_country("Korea, Republic of") == "KR"
    assert normalize_country("HONG KONG, CHINA") == "HK"
    assert normalize_country("United States of America") == "US"
    assert normalize_country("Türkiye") == "TR"
    assert normalize_country("Viet Nam") == "VN"


def test_common_aliases() -> None:
    assert normalize_country("Russia") == "RU"
    assert normalize_country("Czech Republic") == "CZ"
    assert normalize_country("South Korea") == "KR"
    assert normalize_country("Netherlands") == "NL"
    # Unmapped variants stay unknown rather than guessing.
    assert normalize_country("The Netherlands") == ""


def test_unknown_and_blank_return_empty() -> None:
    assert normalize_country("Atlantis") == ""
    assert normalize_country("") == ""
    assert normalize_country(None) == ""
