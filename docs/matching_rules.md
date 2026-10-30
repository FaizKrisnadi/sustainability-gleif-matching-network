# Matching Rules

## Cleaning
- Lowercase and Unicode normalization (NFKD with accent stripping).
- Replace `&` with `and`.
- Remove punctuation/symbols; letters and digits from **any** script are kept, so non-Latin legal names keep a usable clean key.
- Strip legal suffixes cautiously (e.g., Inc, Ltd, LLC, PT, Tbk, AG, AB, AB publ).

## Country normalization
- Source countries arrive as full names (SBTi-style); GLEIF publishes ISO-2 codes.
- `src/countries.py` maps known name variants to ISO-2 for both sides (`normalize_country`).
- Unknown values normalize to empty and are treated as "unknown" — never guessed.

## Blocking
Controlled by `config.yaml`:
- `use_country`
- `use_first_token`
- `use_first_char`
- `max_block_candidates`

The crosswalk records which block actually produced candidates in `blocking_keys` (`block_used=`). `max_block_candidates` truncation applies **only to the fuzzy scan**.

## Exact-name resolution
- Cleaned source names are resolved against a full-table index of all GLEIF cleaned names, independent of blocking and truncation.
- If exactly one distinct LEI agrees with the source country (or the source country is unknown), the pair is auto.
- If several distinct LEIs share the cleaned name in-country, the pair goes to review (`ambiguous_exact`).
- If all exact-name hits are in different known countries, the pair goes to review (`country_mismatch`).

## Scoring
- RapidFuzz `token_sort_ratio` and `token_set_ratio`.
- Combined score = `max(token_sort_ratio, token_set_ratio)`.

## Auto acceptance (strict)
Controlled by `config.yaml` (`matching.require_both_scorers_for_auto`, `matching.require_country_agreement`, both default true):
- Combined score >= `auto_threshold` (default 95), **and**
- both `token_sort_ratio` and `token_set_ratio` >= auto threshold, **and**
- source and candidate ISO countries agree whenever both are known.

`token_set_ratio` returns 100 whenever one cleaned name is a token-subset of the other, so requiring both scorers prevents score-100 subset false merges (e.g. `"Li & Fung Trading"` vs `"LI & CO AG"`).

## Review band
- Scores below auto but >= review (default 85) go to `review`.
- Demoted pairs (subset-only score, country mismatch, tied candidates at the top score) stay in `review` with a machine-readable `demotion_reason` (`subset_only`, `sort_only`, `country_mismatch`, `tied_candidates`, `ambiguous_exact`), recorded in both the crosswalk and `review_candidates.csv`.
- Manual adjudication is required before downstream use.
- Scores below review threshold are `unmatched`.
