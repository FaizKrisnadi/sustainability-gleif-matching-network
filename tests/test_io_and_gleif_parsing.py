from __future__ import annotations

import dataclasses
import gzip
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import src.gleif_level1 as gl1
import src.gleif_level2 as gl2
import src.io_utils as io_utils
from src.config import SETTINGS


LEVEL1_XML = """<?xml version="1.0" encoding="UTF-8"?>
<lei:LEIData xmlns:lei="http://www.gleif.org/data/schema/leidata/2016">
  <lei:LEIHeader>
    <lei:ContentDate>2026-02-19T00:00:00Z</lei:ContentDate>
    <lei:Originator>GLEIF</lei:Originator>
  </lei:LEIHeader>
  <lei:LEIRecords>
    <lei:LEIRecord>
      <lei:LEI>549300VXGLZPTY90JB37</lei:LEI>
      <lei:Entity>
        <lei:LegalName>Alpha Energy Inc.</lei:LegalName>
        <lei:LegalAddress><lei:Country>US</lei:Country></lei:LegalAddress>
        <lei:EntityStatus>ACTIVE</lei:EntityStatus>
      </lei:Entity>
    </lei:LEIRecord>
    <lei:LEIRecord>
      <lei:LEI>213800QV4EBMZW6Y2M48</lei:LEI>
      <lei:Entity>
        <lei:LegalName>Beta Solar Ltd.</lei:LegalName>
        <lei:LegalAddress><lei:Country>GB</lei:Country></lei:LegalAddress>
        <lei:EntityStatus>ACTIVE</lei:EntityStatus>
      </lei:Entity>
    </lei:LEIRecord>
    <lei:LEIRecord>
      <lei:LEI>029200396H3K1YG7D555</lei:LEI>
      <lei:Entity>
        <lei:LegalName>Gamma Wind GmbH</lei:LegalName>
        <lei:LegalAddress><lei:Country>DE</lei:Country></lei:LegalAddress>
        <lei:HeadquartersAddress><lei:Country>NL</lei:Country></lei:HeadquartersAddress>
        <lei:RegistrationAuthority>
          <lei:RegistrationAuthorityID>RA000123</lei:RegistrationAuthorityID>
        </lei:RegistrationAuthority>
        <lei:EntityStatus>ACTIVE</lei:EntityStatus>
      </lei:Entity>
    </lei:LEIRecord>
  </lei:LEIRecords>
</lei:LEIData>
"""

LEVEL2_XML = """<?xml version="1.0" encoding="UTF-8"?>
<rr:RelationshipData xmlns:rr="http://www.gleif.org/data/schema/rr/2016">
  <rr:Header>
    <rr:ContentDate>2026-02-19T00:00:00Z</rr:ContentDate>
  </rr:Header>
  <rr:RelationshipRecords>
    <rr:RelationshipRecord>
      <rr:Relationship>
        <rr:StartNode><rr:NodeID>213800QV4EBMZW6Y2M48</rr:NodeID></rr:StartNode>
        <rr:EndNode><rr:NodeID>549300VXGLZPTY90JB37</rr:NodeID></rr:EndNode>
        <rr:RelationshipType>IS_DIRECTLY_CONSOLIDATED_BY</rr:RelationshipType>
        <rr:RelationshipStatus>ACTIVE</rr:RelationshipStatus>
      </rr:Relationship>
    </rr:RelationshipRecord>
    <rr:RelationshipRecord>
      <rr:Relationship>
        <rr:StartNode><rr:NodeID>029200396H3K1YG7D555</rr:NodeID></rr:StartNode>
        <rr:EndNode><rr:NodeID>549300VXGLZPTY90JB37</rr:NodeID></rr:EndNode>
        <rr:RelationshipType>IS_ULTIMATELY_CONSOLIDATED_BY</rr:RelationshipType>
        <rr:RelationshipStatus>ACTIVE</rr:RelationshipStatus>
      </rr:Relationship>
    </rr:RelationshipRecord>
    <rr:RelationshipRecord>
      <rr:Relationship>
        <rr:StartNode><rr:NodeID>029200396H3K1YG7D555</rr:NodeID></rr:StartNode>
        <rr:EndNode><rr:NodeID>213800QV4EBMZW6Y2M48</rr:NodeID></rr:EndNode>
        <rr:RelationshipType>IS_DIRECTLY_CONSOLIDATED_BY</rr:RelationshipType>
        <rr:RelationshipStatus>ACTIVE</rr:RelationshipStatus>
        <rr:RelationshipPeriods>
          <rr:RelationshipPeriod>
            <rr:StartDate>2020-01-01T00:00:00Z</rr:StartDate>
            <rr:EndDate>2025-12-31T00:00:00Z</rr:EndDate>
            <rr:PeriodType>RELATIONSHIP_PERIOD</rr:PeriodType>
          </rr:RelationshipPeriod>
        </rr:RelationshipPeriods>
      </rr:Relationship>
    </rr:RelationshipRecord>
  </rr:RelationshipRecords>
</rr:RelationshipData>
"""

REPEX_XML = """<?xml version="1.0" encoding="UTF-8"?>
<repex:ReportingExceptionData xmlns:repex="http://www.gleif.org/data/schema/repex/2016">
  <repex:Header>
    <repex:ContentDate>2026-02-19T00:00:00Z</repex:ContentDate>
  </repex:Header>
  <repex:ReportingExceptions>
    <repex:Exception>
      <repex:LEI>549300VXGLZPTY90JB37</repex:LEI>
      <repex:ExceptionCategory>DIRECT_ACCOUNTING_CONSOLIDATION_PARENT</repex:ExceptionCategory>
      <repex:ExceptionReason>NO_KNOWN_PERSON</repex:ExceptionReason>
    </repex:Exception>
    <repex:Exception>
      <repex:LEI>213800QV4EBMZW6Y2M48</repex:LEI>
      <repex:ExceptionCategory>ULTIMATE_ACCOUNTING_CONSOLIDATION_PARENT</repex:ExceptionCategory>
      <repex:ExceptionReason>NON_CONSOLIDATING</repex:ExceptionReason>
    </repex:Exception>
  </repex:ReportingExceptions>
</repex:ReportingExceptionData>
"""


def test_chunked_writer_handles_optional_none_to_string_schema_across_chunks(tmp_path: Path) -> None:
    csv_path = tmp_path / "out.csv"
    pq_path = tmp_path / "out.parquet"
    cols = ["row_id", "lei", "optional_field"]
    schema = io_utils.build_parquet_schema(cols, int_columns=("row_id",))

    writer = io_utils.ChunkedWriter(csv_path, pq_path, cols, parquet_schema=schema)
    try:
        # Chunk 1: optional_field is all None (previously inferred as pa.null()).
        writer.write_rows([{"row_id": 1, "lei": "LEI1", "optional_field": None}])
        # Chunk 2: optional_field contains strings (previously raised ValueError).
        writer.write_rows([{"row_id": 2, "lei": "LEI2", "optional_field": "RA0001"}])
        # Chunk 3: optional_field returns to all None.
        writer.write_rows([{"row_id": 3, "lei": "LEI3", "optional_field": None}])
    finally:
        writer.close()

    table = pq.read_table(pq_path)
    assert table.schema.field("row_id").type == pa.int64()
    assert table.schema.field("optional_field").type == pa.string()
    assert table.num_rows == 3
    assert table.column("optional_field").to_pylist() == [None, "RA0001", None]

    csv_df = pd.read_csv(csv_path, dtype=str).fillna("")
    assert list(csv_df["lei"]) == ["LEI1", "LEI2", "LEI3"]
    assert list(csv_df["optional_field"]) == ["", "RA0001", ""]


def test_preprocess_level1_multi_chunk_and_empty_overwrites_stale_parquet(tmp_path: Path, monkeypatch) -> None:
    xml_path = tmp_path / "lei2.xml"
    xml_path.write_text(LEVEL1_XML, encoding="utf-8")

    settings = dataclasses.replace(
        SETTINGS,
        raw_gleif_dir=tmp_path / "raw_gleif",
        processed_dir=tmp_path / "processed",
        level1_csv_path=tmp_path / "processed" / "level1.csv",
        level1_parquet_path=tmp_path / "processed" / "level1.parquet",
        write_chunk_size=2,
    )
    monkeypatch.setattr(gl1, "SETTINGS", settings)

    # First run with 3 rows and chunk_size=2: chunk 1 has all-None HQ/RegAuth, chunk 2 has values.
    stats = gl1.preprocess_level1(xml_path)
    assert stats["rows_seen"] == 3
    assert stats["rows_written"] == 3
    assert stats["skipped_rows"] == 0
    assert stats["header"]["ContentDate"] == "2026-02-19T00:00:00Z"

    pq_df = pd.read_parquet(settings.level1_parquet_path)
    assert len(pq_df) == 3
    assert pq_df.loc[2, "headquarters_country"] == "NL"
    assert pq_df.loc[2, "registration_authority"] == "RA000123"

    # Second run with 0 records must overwrite the stale 3-row parquet file.
    empty_xml = tmp_path / "empty_lei2.xml"
    empty_xml.write_text("<LEIData><LEIHeader/><LEIRecords/></LEIData>", encoding="utf-8")
    empty_stats = gl1.preprocess_level1(empty_xml)
    assert empty_stats["rows_seen"] == 0
    assert empty_stats["rows_written"] == 0
    assert len(pd.read_csv(settings.level1_csv_path)) == 0
    assert len(pd.read_parquet(settings.level1_parquet_path)) == 0


def test_preprocess_level1_flush_error_fails_fast_without_csv_duplication(tmp_path: Path, monkeypatch) -> None:
    xml_path = tmp_path / "lei2.xml"
    xml_path.write_text(LEVEL1_XML, encoding="utf-8")

    settings = dataclasses.replace(
        SETTINGS,
        raw_gleif_dir=tmp_path / "raw_gleif",
        processed_dir=tmp_path / "processed",
        level1_csv_path=tmp_path / "processed" / "level1.csv",
        level1_parquet_path=tmp_path / "processed" / "level1.parquet",
        write_chunk_size=1,
    )
    monkeypatch.setattr(gl1, "SETTINGS", settings)

    calls = 0

    def _boom(self, rows):
        nonlocal calls
        calls += 1
        raise IOError("simulated flush error")

    monkeypatch.setattr(io_utils.ChunkedWriter, "write_rows", _boom)

    with pytest.raises(IOError, match="simulated flush error"):
        gl1.preprocess_level1(xml_path)
    assert calls == 1


def test_preprocess_level2_and_repex_multi_chunk_and_compressed_inputs(tmp_path: Path, monkeypatch) -> None:
    # Write Level 2 as zip and REPEX as gzip to exercise open_xml_binary paths too.
    rr_zip = tmp_path / "rr.zip"
    with zipfile.ZipFile(rr_zip, "w") as zf:
        zf.writestr("rr.xml", LEVEL2_XML)

    repex_gz = tmp_path / "repex.xml.gz"
    with gzip.open(repex_gz, "wb") as gz:
        gz.write(REPEX_XML.encode("utf-8"))

    settings = dataclasses.replace(
        SETTINGS,
        raw_gleif_dir=tmp_path / "raw_gleif",
        processed_dir=tmp_path / "processed",
        level2_csv_path=tmp_path / "processed" / "level2.csv",
        level2_parquet_path=tmp_path / "processed" / "level2.parquet",
        write_chunk_size=2,
    )
    monkeypatch.setattr(gl2, "SETTINGS", settings)

    l2_stats = gl2.preprocess_level2(rr_zip)
    assert l2_stats["rows_seen"] == 3
    assert l2_stats["rows_written"] == 3
    assert l2_stats["skipped_rows"] == 0
    l2_pq = pd.read_parquet(settings.level2_parquet_path)
    assert len(l2_pq) == 3
    assert l2_pq.loc[2, "period_type"] == "RELATIONSHIP_PERIOD"

    repex_stats = gl2.parse_repex(repex_gz)
    assert repex_stats["rows_seen"] == 2
    assert repex_stats["rows_written"] == 2
    repex_df = pd.read_csv(settings.processed_dir / "gleif_reporting_exceptions_clean.csv", dtype=str)
    assert len(repex_df) == 2


def test_iter_xml_records_detaches_records_from_parent_container(tmp_path: Path, monkeypatch) -> None:
    # Span multiple 16KB ET.iterparse read buffers so retained stubs would grow linearly.
    pad = "X" * 300
    records_xml = "\n".join(
        f"<LEIRecord><LEI>LEI{i:06d}</LEI><Pad>{pad}</Pad></LEIRecord>" for i in range(400)
    )
    xml_path = tmp_path / "stream.xml"
    xml_path.write_text(f"<LEIData><LEIHeader/><LEIRecords>{records_xml}</LEIRecords></LEIData>", encoding="utf-8")

    real_iterparse = ET.iterparse
    container_ref = {}
    max_container_children = 0

    def _spying_iterparse(source, events=()):
        for event, elem in real_iterparse(source, events=events):
            if event == "start" and io_utils.local_name(elem.tag) == "LEIRecords":
                container_ref["elem"] = elem
            yield event, elem

    monkeypatch.setattr(io_utils.ET, "iterparse", _spying_iterparse)

    count = 0
    for rec in io_utils.iter_xml_records(xml_path, "LEIRecord"):
        count += 1
        assert io_utils.get_text(rec, ["LEI"]) is not None
        if "elem" in container_ref:
            max_container_children = max(max_container_children, len(container_ref["elem"]))

    assert count == 400
    # Container stays bounded to a single parser read buffer and is empty after iteration.
    assert max_container_children < 100
    assert len(container_ref["elem"]) == 0


def test_extract_header_fields_stops_early_when_header_missing(tmp_path: Path, monkeypatch) -> None:
    records_xml = "\n".join(
        f"<LEIRecord><LEI>LEI{i:04d}</LEI></LEIRecord>" for i in range(100)
    )
    xml_path = tmp_path / "no_header.xml"
    xml_path.write_text(f"<LEIData><LEIRecords>{records_xml}</LEIRecords></LEIData>", encoding="utf-8")

    real_iterparse = ET.iterparse
    events_seen = 0

    def _counting_iterparse(source, events=()):
        nonlocal events_seen
        for item in real_iterparse(source, events=events):
            events_seen += 1
            yield item

    monkeypatch.setattr(io_utils.ET, "iterparse", _counting_iterparse)

    header = io_utils.extract_header_fields(xml_path, "LEIHeader", stop_at_tags=("LEIRecord",))
    assert header == {}
    # Stopped on the first <LEIRecord> start event instead of scanning all 100 records.
    assert events_seen <= 5
