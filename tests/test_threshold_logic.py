from src.match_sustainability import MatchPolicy, classify_match


def test_thresholds_auto_review_unmatched() -> None:
    policy = MatchPolicy(auto=95.0, review=85.0)
    assert classify_match(97.0, 97.0, 97.0, "GB", "GB", policy=policy) == ("auto", "")
    assert classify_match(90.0, 90.0, 90.0, "GB", "GB", policy=policy) == ("review", "below_auto_threshold")
    assert classify_match(70.0, 70.0, 70.0, "GB", "GB", policy=policy) == ("unmatched", "")


def test_policy_flags_can_relax_both_scorers_and_country() -> None:
    relaxed = MatchPolicy(
        auto=95.0,
        review=85.0,
        require_both_scorers_for_auto=False,
        require_country_agreement=False,
    )
    assert classify_match(60.0, 98.0, 98.0, "GB", "US", policy=relaxed) == ("auto", "")


def test_sort_only_demotion_reason() -> None:
    policy = MatchPolicy(auto=95.0, review=85.0, require_both_scorers_for_auto=True)
    assert classify_match(96.0, 90.0, 96.0, "GB", "GB", policy=policy) == ("review", "sort_only")
