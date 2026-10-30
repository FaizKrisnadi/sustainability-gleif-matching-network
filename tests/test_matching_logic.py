from src.match_sustainability import MatchPolicy, classify_match


POLICY = MatchPolicy(auto=95.0, review=85.0)


def test_strong_pair_is_auto() -> None:
    # Both scorers high, countries agree.
    status, reason = classify_match(97.0, 98.0, 98.0, "GB", "GB", policy=POLICY)
    assert (status, reason) == ("auto", "")


def test_subset_only_pair_is_demoted_to_review() -> None:
    # The pre-fix false-merge signature: token_set_ratio = 100 via subset,
    # token_sort_ratio far below auto.
    status, reason = classify_match(48.0, 100.0, 100.0, "HK", "DE", policy=POLICY)
    assert status == "review"
    assert "subset_only" in reason
    assert "country_mismatch" in reason


def test_country_mismatch_demotes_even_perfect_scores() -> None:
    status, reason = classify_match(100.0, 100.0, 100.0, "GB", "US", policy=POLICY)
    assert status == "review"
    assert reason == "country_mismatch"


def test_unknown_country_does_not_demote() -> None:
    status, _ = classify_match(100.0, 100.0, 100.0, "GB", "", policy=POLICY)
    assert status == "auto"
    status, _ = classify_match(100.0, 100.0, 100.0, "", "US", policy=POLICY)
    assert status == "auto"


def test_tied_candidates_demote() -> None:
    status, reason = classify_match(100.0, 100.0, 100.0, "GB", "GB", policy=POLICY, tied_candidates=True)
    assert status == "review"
    assert reason == "tied_candidates"


def test_below_review_threshold_is_unmatched() -> None:
    status, reason = classify_match(70.0, 70.0, 70.0, "GB", "GB", policy=POLICY)
    assert (status, reason) == ("unmatched", "")


def test_review_band_without_auto_eligibility() -> None:
    # combined reaches the review band but not the auto threshold.
    status, reason = classify_match(90.0, 90.0, 90.0, "GB", "GB", policy=POLICY)
    assert status == "review"
    assert reason == "below_auto_threshold"
