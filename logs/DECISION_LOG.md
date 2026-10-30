# Decision Log

## [2026-02-27] Matching evaluation design
- Sampling seed fixed at `42` with target `100` rows for each group: `auto`, `review`, `unmatched`.
- If a group has fewer than 100 rows, all rows are included; no synthetic rows are created.
- Labeling schema in `data/samples/matching_eval_labels_template.csv`:
  - `label` allowed values: `correct`, `incorrect`, `uncertain` (blank allowed until manual annotation).
  - `notes` free text for failure reasons and reviewer comments.
- Fail-closed rule: if manual labels are missing/blank, precision is not computed and report status is `PENDING MANUAL LABELS`.

## [2026-02-27] Network sanity definitions
- Directed sanity interpretation is fixed for reporting: treat `firm_i` as parent and `firm_j` as child.
- `out_degree`: number of unique children (`firm_j`) per parent (`firm_i`) using deduplicated directed pairs.
- `in_degree`: number of unique parents (`firm_i`) per child (`firm_j`) using deduplicated directed pairs.
- Undirected degree summary uses unique neighbor counts from deduplicated unordered node pairs.
- `missing_node_info_count` is the count of unique LEIs present in edges but absent from `nodes.csv`.

## [2026-10-31] Integrity fixes after code/data review
- **Strict auto matching** (`src/match_sustainability.py`): auto acceptance now requires both `token_sort_ratio` and `token_set_ratio` to reach the auto threshold, plus country agreement when both sides normalize to known ISO-2 codes. Rationale: `token_set_ratio` returns 100 for any token-subset name pair; the committed samples contained score-100 false merges (e.g. `Li & Fung Trading Limited` -> `LI & CO AG`, `EDF Group` -> a pension scheme, `Aon plc` -> a retirement benefits scheme).
- **Full-table exact index** (`src/match_sustainability.py`): exact cleaned-name resolution no longer depends on the `max_block_candidates` slice; truncation now applies only to the fuzzy scan. Rationale: exact matches could be missed purely due to candidate ordering.
- **Country normalization** (`src/countries.py`): source countries (SBTi-style names) and GLEIF ISO-2 codes now normalize to the same keys, so country blocking actually fires and country agreement is checked. Unknown countries are treated as unknown, never guessed.
- **Tie and ambiguity handling**: tied top candidates and multiple distinct in-country exact-name hits go to review (`tied_candidates`, `ambiguous_exact`); demoted pairs record `demotion_reason` in the crosswalk and review files.
- **Name cleaning** (`src/clean_names.py`): letters/digits from any script are kept (non-Latin names no longer collapse to empty keys); characters without NFKD decompositions (e.g. Polish `L-with-stroke`) are preserved; Swedish `AB`/`AB publ` suffixes added. `co`/`ag` stripping intentionally retained — strict matching covers the residual risk, and removal would reduce recall without a confirmed benefit. Note: after cleaner changes, Level 1 must be re-preprocessed so stored `legal_name_clean` keys stay consistent.
- **Edge semantics** (`src/build_network.py`): `edges.csv` gains `edge_scope` (`direct`/`ultimate`); both relationship types are kept so consumers can filter instead of double-counting ownership.
- **Edge hygiene**: only ACTIVE relationships kept; self-loops, exact duplicate rows, and endpoints failing the ISO 17442 LEI checksum are dropped, each with a counted log entry (configurable under `edges:` in `config.yaml`).
- **Sanity direction fix** (`tools/network_sanity.py`): the earlier "treat firm_i as parent" convention contradicted `build_network.py` and the data dictionary (firm_i is the child). Tables are now `Top 20 Parents (firm_j)` / `Top 20 Children (firm_i)`, and `nodes_in_network.csv` is regenerated on every run instead of reused when present.
- **Initiative flag fan-out** (`src/build_sustainability_source.py`): `_merge_flags` flags exactly one unified row per incoming initiative entry (country-matched row when known, else keep-first), instead of every same-clean-name row.
- **Manifest integrity** (`src/diagnostics.py`): `run_manifest.json` rebuilds its outputs map each run (no stale accumulation) and redacts local home-directory paths; the committed `data/samples/run_manifest_sample.json` was redacted accordingly.
- **README corrections**: the deployed explainer HTML is not tracked in this repo (removed from Key Files); `nodes_in_network.csv` documented as produced by `make network-sanity`; run evidence annotated as pre-fix counts.
