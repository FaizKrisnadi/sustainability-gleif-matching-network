from __future__ import annotations

import gzip
import json
import math
import zipfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Sequence, Tuple
import xml.etree.ElementTree as ET

import pandas as pd

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except Exception:  # pragma: no cover
    pa = None
    pq = None


DEFAULT_HEADER_STOP_TAGS: Tuple[str, ...] = ("LEIRecord", "RelationshipRecord", "Exception")


def build_parquet_schema(
    columns: Sequence[str],
    int_columns: Iterable[str] = ("row_id",),
):
    if pa is None:
        return None
    int_set = set(int_columns)
    fields = [
        pa.field(col, pa.int64() if col in int_set else pa.string())
        for col in columns
    ]
    return pa.schema(fields)


def _is_missing_scalar(value: object) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return False


@dataclass
class ChunkedWriter:
    csv_path: Path
    parquet_path: Optional[Path]
    columns: List[str]
    parquet_schema: Optional[object] = None
    int_columns: Tuple[str, ...] = ("row_id",)

    def __post_init__(self) -> None:
        self.csv_written = False
        self.parquet_writer = None
        self.parquet_enabled = self.parquet_path is not None and pa is not None and pq is not None
        if self.parquet_enabled and self.parquet_schema is None:
            self.parquet_schema = build_parquet_schema(self.columns, int_columns=self.int_columns)

    def _build_parquet_table(self, rows: List[Dict[str, object]]):
        assert pa is not None and self.parquet_schema is not None
        data: Dict[str, List[object]] = {}
        for field in self.parquet_schema:
            col = field.name
            if pa.types.is_integer(field.type):
                vals: List[object] = []
                for row in rows:
                    val = row.get(col)
                    vals.append(None if (_is_missing_scalar(val) or val == "") else int(val))
                data[col] = vals
            elif pa.types.is_floating(field.type):
                vals = []
                for row in rows:
                    val = row.get(col)
                    vals.append(None if (_is_missing_scalar(val) or val == "") else float(val))
                data[col] = vals
            elif pa.types.is_boolean(field.type):
                vals = []
                for row in rows:
                    val = row.get(col)
                    vals.append(None if _is_missing_scalar(val) else bool(val))
                data[col] = vals
            else:
                vals = []
                for row in rows:
                    val = row.get(col)
                    vals.append(None if _is_missing_scalar(val) else str(val))
                data[col] = vals
        return pa.Table.from_pydict(data, schema=self.parquet_schema)

    def write_rows(self, rows: List[Dict[str, object]]) -> None:
        if not rows:
            return

        table = self._build_parquet_table(rows) if self.parquet_enabled else None

        if self.parquet_enabled and table is not None:
            assert pq is not None and self.parquet_path is not None
            self.parquet_path.parent.mkdir(parents=True, exist_ok=True)
            if self.parquet_writer is None:
                self.parquet_writer = pq.ParquetWriter(
                    self.parquet_path, self.parquet_schema, compression="snappy"
                )
            self.parquet_writer.write_table(table)

        df = pd.DataFrame(rows).reindex(columns=self.columns)
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)
        mode = "w" if not self.csv_written else "a"
        df.to_csv(self.csv_path, mode=mode, header=not self.csv_written, index=False)
        self.csv_written = True

    def finalize_empty(self) -> None:
        if self.csv_written:
            return
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(columns=self.columns).to_csv(self.csv_path, index=False)
        self.csv_written = True
        if self.parquet_path is not None:
            if self.parquet_enabled and self.parquet_schema is not None:
                assert pq is not None
                self.parquet_path.parent.mkdir(parents=True, exist_ok=True)
                pq.write_table(self.parquet_schema.empty_table(), self.parquet_path, compression="snappy")
            elif self.parquet_path.exists():
                self.parquet_path.unlink()

    def close(self) -> None:
        if self.parquet_writer is not None:
            self.parquet_writer.close()
            self.parquet_writer = None


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def local_name(tag: str) -> str:
    return tag.split("}", 1)[1] if "}" in tag else tag


def ensure_dirs(paths: Iterable[Path]) -> None:
    for path in paths:
        path.mkdir(parents=True, exist_ok=True)


def find_latest_by_patterns(base_dir: Path, patterns: Iterable[str]) -> Optional[Path]:
    candidates: List[Path] = []
    for pattern in patterns:
        candidates.extend(base_dir.glob(pattern))
    if not candidates:
        return None
    return sorted(candidates, key=lambda p: p.stat().st_mtime, reverse=True)[0]


def detect_file_type(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {
            "path": str(path),
            "exists": False,
            "size_bytes": 0,
            "detected_type": "missing",
        }

    with path.open("rb") as fh:
        magic = fh.read(16)

    if magic.startswith(b"PK\x03\x04"):
        ftype = "zip"
    elif magic.startswith(b"\x1f\x8b"):
        ftype = "gzip"
    elif magic.startswith(b"<?xml") or b"<" in magic:
        ftype = "xml"
    else:
        ftype = "unknown"

    return {
        "path": str(path),
        "exists": True,
        "size_bytes": int(path.stat().st_size),
        "detected_type": ftype,
    }


def _choose_zip_member(zf: zipfile.ZipFile) -> str:
    members = [i for i in zf.infolist() if not i.is_dir()]
    if not members:
        raise ValueError("Zip file has no file entries")

    xml_members = [m for m in members if m.filename.lower().endswith(".xml")]
    ranked = xml_members if xml_members else members
    ranked = sorted(ranked, key=lambda m: m.file_size, reverse=True)
    return ranked[0].filename


@contextmanager
def open_xml_binary(path: Path):
    info = detect_file_type(path)
    detected = info["detected_type"]

    if detected == "zip":
        zf = zipfile.ZipFile(path)
        inner = _choose_zip_member(zf)
        fh = zf.open(inner)
        try:
            yield fh, inner
        finally:
            fh.close()
            zf.close()
        return

    if detected == "gzip":
        fh = gzip.open(path, "rb")
        try:
            yield fh, path.name
        finally:
            fh.close()
        return

    fh = path.open("rb")
    try:
        yield fh, path.name
    finally:
        fh.close()


def extract_header_fields(
    path: Path,
    header_tag_local: str,
    stop_at_tags: Iterable[str] = DEFAULT_HEADER_STOP_TAGS,
) -> Dict[str, Optional[str]]:
    stop_set = set(stop_at_tags)
    with open_xml_binary(path) as (fh, _):
        stack: List[ET.Element] = []
        header_depth = 0
        for event, elem in ET.iterparse(fh, events=("start", "end")):
            name = local_name(elem.tag)
            if event == "start":
                if header_depth == 0 and name in stop_set:
                    return {}
                if name == header_tag_local:
                    header_depth += 1
                stack.append(elem)
                continue

            if stack:
                stack.pop()

            if name == header_tag_local:
                out: Dict[str, Optional[str]] = {}
                for child in list(elem):
                    if len(child) == 0:
                        text = (child.text or "").strip()
                        out[local_name(child.tag)] = text or None
                return out

            if header_depth == 0:
                elem.clear()
                if stack:
                    parent = stack[-1]
                    try:
                        parent.remove(elem)
                    except ValueError:
                        pass
    return {}


def iter_xml_records(path: Path, record_tag_local: str) -> Iterator[ET.Element]:
    with open_xml_binary(path) as (fh, _):
        stack: List[ET.Element] = []
        record_depth = 0
        for event, elem in ET.iterparse(fh, events=("start", "end")):
            name = local_name(elem.tag)
            if event == "start":
                if name == record_tag_local:
                    record_depth += 1
                stack.append(elem)
                continue

            if stack:
                stack.pop()

            if name == record_tag_local:
                record_depth = max(0, record_depth - 1)
                yield elem
                elem.clear()
                if stack:
                    parent = stack[-1]
                    try:
                        parent.remove(elem)
                    except ValueError:
                        pass
            elif record_depth == 0:
                elem.clear()
                if stack:
                    parent = stack[-1]
                    try:
                        parent.remove(elem)
                    except ValueError:
                        pass


def get_child(elem: Optional[ET.Element], child_local_name: str) -> Optional[ET.Element]:
    if elem is None:
        return None
    for child in elem:
        if local_name(child.tag) == child_local_name:
            return child
    return None


def get_text(elem: Optional[ET.Element], path: Iterable[str]) -> Optional[str]:
    cur = elem
    for key in path:
        cur = get_child(cur, key)
        if cur is None:
            return None
    text = (cur.text or "").strip() if cur is not None else ""
    return text or None


def parse_year(date_like: Optional[str]) -> Optional[int]:
    if date_like is None:
        return None
    text = str(date_like).strip()
    if text in {"", "None", "nan", "<NA>"}:
        return None
    if len(text) >= 4 and text[:4].isdigit():
        return int(text[:4])
    return None


def write_json(path: Path, payload: Dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)


def append_markdown_lines(path: Path, lines: List[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        for line in lines:
            fh.write(f"{line}\n")


def format_kv_lines(payload: Dict[str, object]) -> List[str]:
    lines: List[str] = []
    for key in sorted(payload.keys()):
        value = payload[key]
        if isinstance(value, float):
            lines.append(f"- {key}: {value:.6f}" if value < 1 else f"- {key}: {value}")
        else:
            lines.append(f"- {key}: {value}")
    return lines
