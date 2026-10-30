from __future__ import annotations

from typing import Final

# ISO 17442: LEI = 20 characters, charset per ISO 17442; check characters are
# the last two digits validated with ISO 7064 MOD 97-10 over the string where
# letters are converted A=10..Z=35.
_LEI_CHARSET: Final = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")


def _char_value(ch: str) -> int:
    if ch.isdigit():
        return ord(ch) - ord("0")
    return ord(ch) - ord("A") + 10


def is_valid_lei(lei: str | None) -> bool:
    """Validate an LEI's format and ISO 7064 MOD 97-10 check characters."""
    if lei is None:
        return False
    text = str(lei).strip().upper()
    if len(text) != 20:
        return False
    if any(ch not in _LEI_CHARSET for ch in text):
        return False
    # ISO 7064 MOD 97-10 validation: convert all 20 characters (A=10..Z=35)
    # and require the resulting number to be congruent to 1 mod 97. (The
    # "append 00, check = 98 - remainder" formulation is for computing the
    # check digits; validation of a complete LEI uses the congruence test.)
    digits = "".join(str(_char_value(ch)) for ch in text)
    return int(digits) % 97 == 1
