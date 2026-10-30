# Data Dictionary

## `gleif_entities_clean.csv`
- `row_id`: parser row counter.
- `lei`: legal entity identifier.
- `legal_name`: original legal name.
- `legal_name_clean`: normalized name used for matching.
- `country`: fallback country field.
- `entity_status`: GLEIF entity status.
- `registration_authority`: registration authority code.
- `legal_address_country`: legal address country.
- `headquarters_country`: HQ country.
- `source_snapshot_date`: source content date.
- `source_file`: source file name.

## `gleif_relationships_clean.csv`
- `row_id`: parser row counter.
- `parent_lei`: consolidating parent LEI.
- `child_lei`: reporting child LEI.
- `relationship_type`: relationship type.
- `relationship_status`: relationship status.
- `start_date`: relationship period start.
- `end_date`: relationship period end.
- `period_type`: period type.
- `source_snapshot_date`: source content date.
- `source_file`: source file name.

## `sustainability_source.csv`
- `source_id`: generated source identifier.
- `source_name`: source company name.
- `source_country`: source country.
- `source_sector`: source sector.
- `source_notes`: provenance notes.
- `has_sbti`, `has_re100`, `has_ev100`, `has_ep100`: initiative membership flags.
- `source_url`: optional source URL.
- `source_accessed_date`: build date.

## `match_crosswalk.csv`
- `source_id`, `source_name_raw`, `source_name_clean`
- `matched_lei`, `matched_legal_name`, `matched_legal_name_clean`
- `match_score`, `score_type`, `match_method`, `match_status`
- `blocking_keys`: source block-key values plus `block_used=` naming the block that produced candidates.
- `demotion_reason`: why a candidate auto match was demoted to review (`subset_only`, `sort_only`, `country_mismatch`, `tied_candidates`, `ambiguous_exact`); empty when not demoted.
- `notes`

## `review_candidates.csv`
- `source_id`, `source_name_raw`
- `candidate_lei`, `candidate_legal_name`, `candidate_legal_name_clean`
- `token_sort_ratio`, `token_set_ratio`, `combined_score`
- `blocking_keys`
- `demotion_reason`

## `edges.csv`
- `firm_i`: child LEI (GLEIF `StartNode`).
- `firm_j`: parent LEI (GLEIF `EndNode`).
- `relation_type`: GLEIF relationship type.
- `relation_direction`: fixed `child_to_parent`.
- `edge_scope`: `direct` for `IS_DIRECTLY_CONSOLIDATED_BY` (immediate accounting parent), `ultimate` for `IS_ULTIMATELY_CONSOLIDATED_BY` (topmost accounting ancestor), `other` otherwise. Level 2 typically emits **both** rows per consolidating child; filter on `edge_scope` to avoid double-counting ownership.
- `year`: parsed year from relationship start date.
- `weight`: edge weight (default 1).

Edge hygiene (each drop is counted in the build stats and run summary):
- Only `relationship_status == ACTIVE` records are kept (`edges.require_active_status`).
- Edges where `firm_i == firm_j` are dropped (`edges.drop_self_loops`).
- Edges whose endpoint LEIs fail the ISO 17442 checksum are dropped (`edges.drop_invalid_lei`).
- Exact duplicate edge rows are dropped (`edges.drop_duplicate_edges`).

## `nodes.csv`
- `lei`: entity LEI.
- `legal_name`: entity legal name.
- `legal_name_clean`: cleaned name.
- `country`: country.
- `in_relationships`: whether node appears in any edge endpoint.

## `nodes_in_network.csv`
- Subset of `nodes.csv` where `lei` appears in `edges.csv` (`firm_i` or `firm_j`).
- Uses the same columns as `nodes.csv`.
- Regenerated on every `make network-sanity` run (never reused from a previous run).
