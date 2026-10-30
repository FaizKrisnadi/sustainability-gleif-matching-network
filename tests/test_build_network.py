import dataclasses

import pytest

import src.build_network as bn
from src.config import SETTINGS
from src.lei_utils import _char_value, is_valid_lei


def _mk_lei(letter: str) -> str:
    base = "029200" + letter + "0" * 11
    digits = "".join(str(_char_value(c)) for c in base) + "00"
    lei = base + f"{98 - int(digits) % 97:02d}"
    assert is_valid_lei(lei)
    return lei


@pytest.fixture()
def network_env(tmp_path, monkeypatch):
    import pandas as pd

    va, vb, vc = _mk_lei("A"), _mk_lei("B"), _mk_lei("C")

    entities = pd.DataFrame(
        {
            "lei": [va, vb, vc],
            "legal_name": ["Alpha Holding B.V.", "Beta Trading Ltd.", "Gamma Industrial Ltd."],
            "legal_name_clean": ["alpha holding", "beta trading", "gamma industrial"],
            "country": ["GB", "GB", "GB"],
        }
    )
    relationships = pd.DataFrame(
        [
            dict(parent_lei=va, child_lei=vb, relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                 relationship_status="ACTIVE", start_date="2019-05-01"),
            dict(parent_lei=va, child_lei=vb, relationship_type="IS_ULTIMATELY_CONSOLIDATED_BY",
                 relationship_status="ACTIVE", start_date="2019-05-01"),
            dict(parent_lei=vb, child_lei=vb, relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                 relationship_status="ACTIVE", start_date="2018-01-01"),  # self loop
            dict(parent_lei=va, child_lei=vc, relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                 relationship_status="ACTIVE", start_date="2020-01-01"),
            dict(parent_lei=va, child_lei=vc, relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                 relationship_status="ACTIVE", start_date="2020-01-01"),  # duplicate
            dict(parent_lei="00000000000000000000", child_lei=vc, relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                 relationship_status="ACTIVE", start_date="2021-01-01"),  # invalid LEI
            dict(parent_lei=va, child_lei=vb, relationship_type="IS_DIRECTLY_CONSOLIDATED_BY",
                 relationship_status="RETIRED", start_date="2015-01-01"),  # inactive
        ]
    )

    settings = dataclasses.replace(
        SETTINGS,
        level1_csv_path=tmp_path / "entities.csv",
        level1_parquet_path=tmp_path / "missing.parquet",
        level2_csv_path=tmp_path / "relationships.csv",
        level2_parquet_path=tmp_path / "missing2.parquet",
        edges_csv_path=tmp_path / "edges.csv",
        nodes_csv_path=tmp_path / "nodes.csv",
    )
    entities.to_csv(settings.level1_csv_path, index=False)
    relationships.to_csv(settings.level2_csv_path, index=False)
    monkeypatch.setattr(bn, "SETTINGS", settings)
    return settings, va, vb, vc


def test_edge_hygiene_and_scope(network_env) -> None:
    import pandas as pd

    settings, va, vb, vc = network_env
    stats = bn.build_network_outputs()

    dropped = stats["edges_dropped"]
    assert dropped == {"inactive_status": 1, "invalid_lei": 1, "self_loops": 1, "duplicates": 1}
    assert stats["edges_rows"] == 3
    assert stats["relationships_rows_total"] == 7
    assert stats["relationships_rows_after_filters"] == 6

    edges = pd.read_csv(settings.edges_csv_path, dtype=str)
    assert set(edges.columns) >= {"firm_i", "firm_j", "relation_type", "edge_scope", "year"}
    assert (edges["relation_direction"] == "child_to_parent").all()
    # firm_i is the child, firm_j is the parent.
    assert set(edges["firm_j"]) == {va}
    assert set(edges["edge_scope"]) == {"direct", "ultimate"}
    # No self loops, no duplicates, no placeholder LEIs survive.
    assert not (edges["firm_i"] == edges["firm_j"]).any()
    assert not edges.duplicated().any()
    assert edges["firm_i"].map(is_valid_lei).all() and edges["firm_j"].map(is_valid_lei).all()


def test_in_relationships_flag(network_env) -> None:
    import pandas as pd

    settings, va, vb, vc = network_env
    bn.build_network_outputs()
    nodes = pd.read_csv(settings.nodes_csv_path, dtype=str)
    assert set(nodes["in_relationships"].astype(str).str.lower()) == {"true"}
