from src.lei_utils import is_valid_lei


def test_real_world_lei_checksums() -> None:
    # LEIs taken from committed sample artifacts (real registrations).
    assert is_valid_lei("549300VXGLZPTY90JB37")
    assert is_valid_lei("213800QV4EBMZW6Y2M48")
    assert is_valid_lei("029200396H3K1YG7D555")


def test_invalid_leis_rejected() -> None:
    assert not is_valid_lei("00000000000000000000")
    assert not is_valid_lei("549300VXGLZPTY90JB38")  # single-character typo
    assert not is_valid_lei("short")
    assert not is_valid_lei("")
    assert not is_valid_lei(None)
    assert not is_valid_lei("549300VXGLZPTY90JB3!")  # charset violation
