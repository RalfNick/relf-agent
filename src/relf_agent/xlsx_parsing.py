"""Bounded XLSX value extraction and per-worksheet row provenance."""

import json
import math
import posixpath
import stat
from contextlib import closing
from datetime import date, time, timedelta
from io import BytesIO
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

from .errors import ValidationError
from .ingestion_types import MAX_CHUNKS, MAX_PARSED_CHARS, ChunkSpan, ParsedDocument, SourceDocument
from .retrieval import Document
from .types import canonical

XLSX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
_MAX_MEMBERS = 256
_MAX_EXPANDED_BYTES = 8 * 1024 * 1024
_MAX_XML_ELEMENTS = 131072
_MAX_XML_DEPTH = 64
_MAX_SHEETS = 32
_MAX_ROW_INDEX = 8192
_MAX_COLUMNS = 128
_MAX_ROW_CHARS = 4096
_SHEET_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_PACKAGE_RELS_NS = "{http://schemas.openxmlformats.org/package/2006/relationships}"
_OFFICE_RELS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_CONTENT_TYPES = "[Content_Types].xml"
_WORKBOOK = "xl/workbook.xml"
_WORKBOOK_RELS = "xl/_rels/workbook.xml.rels"


def _reader():
    try:
        import openpyxl
        from defusedxml.ElementTree import iterparse
        from openpyxl.xml import DEFUSEDXML
    except ImportError:
        raise ValidationError("XLSX parsing requires optional relf-agent[xlsx]") from None
    if not DEFUSEDXML:
        raise ValidationError("XLSX parsing requires openpyxl defusedxml support")
    return openpyxl, iterparse


def _members(archive):
    entries = archive.infolist()
    if (
        len(entries) > _MAX_MEMBERS
        or sum(entry.file_size for entry in entries) > _MAX_EXPANDED_BYTES
    ):
        raise ValidationError("XLSX archive exceeds its member or expanded byte limit")
    names = set()
    for entry in entries:
        name = entry.filename
        if (
            not name
            or entry.orig_filename != name
            or name.casefold() in names
            or len(name) > 256
            or "\\" in name
            or any(part in {"", ".", ".."} for part in name.rstrip("/").split("/"))
            or entry.flag_bits & 1
            or entry.compress_type not in {ZIP_STORED, ZIP_DEFLATED}
            or stat.S_ISLNK(entry.external_attr >> 16)
        ):
            raise ValidationError("XLSX archive contains an ambiguous or unsupported part")
        names.add(name.casefold())
    return {entry.filename for entry in entries}


def _xml(stream, iterparse):
    depth, count = 0, 0
    try:
        events = iterparse(stream, events=("start", "end"), forbid_dtd=True)
        for event, _ in events:
            if event == "start":
                depth += 1
                count += 1
                if depth > _MAX_XML_DEPTH or count > _MAX_XML_ELEMENTS:
                    raise ValidationError("XLSX XML exceeds its element or nesting limit")
            else:
                depth -= 1
    except ValidationError:
        raise
    except Exception:
        raise ValidationError("XLSX XML contains invalid or unsupported content") from None
    return events.root


def _preflight(archive, iterparse):
    names = _members(archive)
    controls = {_CONTENT_TYPES, _WORKBOOK, _WORKBOOK_RELS}
    if not controls <= names:
        raise ValidationError("XLSX workbook and relationship parts are required")
    trees = {}
    for name in sorted(names):
        if name.lower().endswith((".xml", ".rels")):
            with archive.open(name) as stream:
                tree = _xml(stream, iterparse)
            if name in controls:
                trees[name] = tree
    kinds = [
        item.get("ContentType")
        for item in trees[_CONTENT_TYPES]
        if item.get("PartName") == "/" + _WORKBOOK
    ]
    if kinds != [XLSX_MEDIA_TYPE + ".main+xml"]:
        raise ValidationError("XLSX requires a macro-free workbook part")
    sheets = trees[_WORKBOOK].findall(f"{_SHEET_NS}sheets/{_SHEET_NS}sheet")
    if not 1 <= len(sheets) <= _MAX_SHEETS:
        raise ValidationError("XLSX exceeds its worksheet count limit or has no worksheets")
    relationships = trees[_WORKBOOK_RELS].findall(f"{_PACKAGE_RELS_NS}Relationship")
    bindings = {item.get("Id"): item for item in relationships}
    if len(bindings) != len(relationships):
        raise ValidationError("XLSX workbook relationship identities must be unique")
    titles, targets = [], set()
    for sheet in sheets:
        binding = bindings.get(sheet.get(f"{{{_OFFICE_RELS}}}id"))
        if (
            binding is None
            or binding.get("Type") != _OFFICE_RELS + "/worksheet"
            or binding.get("TargetMode", "Internal") != "Internal"
        ):
            raise ValidationError("XLSX requires distinct internal worksheet relationships")
        pointer = binding.get("Target", "")
        target = posixpath.normpath(pointer[1:] if pointer.startswith("/") else "xl/" + pointer)
        if (
            target not in names
            or target in targets
            or not target.startswith("xl/worksheets/")
            or not target.endswith(".xml")
        ):
            raise ValidationError("XLSX worksheet part is missing, repeated or unsupported")
        targets.add(target)
        titles.append(sheet.get("name"))
    return titles


def _cell(value):
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return str(value)
    if value is None or type(value) in {str, int, bool}:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise ValidationError("XLSX cell must contain a supported finite scalar")


def _rows(sheet):
    sheet.reset_dimensions()
    headers = []
    for index, cells in enumerate(sheet.iter_rows(values_only=True), start=1):
        if index > _MAX_ROW_INDEX or len(cells) > _MAX_COLUMNS:
            raise ValidationError("XLSX worksheet exceeds its row or column bounds")
        cells = list(cells)
        while cells and cells[-1] is None:
            cells.pop()
        if not cells:
            continue
        if index == 1:
            headers = [value.strip() if isinstance(value, str) else "" for value in cells]
            if not all(headers) or len(set(headers)) != len(headers):
                raise ValidationError("XLSX row 1 requires unique, non-empty text headers")
            continue
        if not headers or len(cells) > len(headers):
            raise ValidationError("XLSX data row requires declared headers")
        values = dict.fromkeys(headers)
        values.update((header, _cell(value)) for header, value in zip(headers, cells, strict=False))
        yield canonical({"sheet": sheet.title, "row": index, "values": values})


class XlsxDocumentParser:
    @property
    def identity(self):
        openpyxl, _ = _reader()
        return {
            "kind": "xlsx-document-parser",
            "version": "1",
            "reader_version": openpyxl.__version__,
            "media_types": [XLSX_MEDIA_TYPE],
            "policy": "visible-sheets-cached-scalars-row-1-headers",
        }

    def parse(self, source: SourceDocument) -> ParsedDocument:
        if not isinstance(source, SourceDocument) or source.media_type != XLSX_MEDIA_TYPE:
            raise ValidationError("XLSX parser requires an XLSX SourceDocument")
        reader, iterparse = _reader()
        rows, chars = [], 0
        try:
            with ZipFile(BytesIO(source.data)) as archive:
                titles = _preflight(archive, iterparse)
            with (
                BytesIO(source.data) as stream,
                closing(
                    reader.load_workbook(stream, read_only=True, data_only=True, keep_links=False)
                ) as workbook,
            ):
                if workbook.sheetnames != titles:
                    raise ValidationError("XLSX reader did not preserve declared worksheets")
                for sheet in workbook.worksheets:
                    if sheet.sheet_state != "visible":
                        continue
                    for row in _rows(sheet):
                        chars += len(row) + bool(rows)
                        if (
                            len(rows) == MAX_CHUNKS
                            or len(row) > _MAX_ROW_CHARS
                            or chars > MAX_PARSED_CHARS
                        ):
                            raise ValidationError("XLSX rendered rows exceed their limits")
                        rows.append(row)
        except ValidationError:
            raise
        except Exception:
            raise ValidationError("Invalid or unsupported XLSX package") from None
        return ParsedDocument(
            Document(source.document_id, "\n".join(rows), source.source_uri, source.metadata),
            source.sha256,
        )


class XlsxRowChunker:
    identity = {"kind": "xlsx-row-chunker", "version": "1"}

    def split(self, parsed: ParsedDocument) -> tuple[ChunkSpan, ...]:
        if not isinstance(parsed, ParsedDocument):
            raise ValidationError("XLSX row chunker requires ParsedDocument")
        if not parsed.document.text:
            return ()
        rows = parsed.document.text.split("\n", MAX_CHUNKS)
        if len(rows) > MAX_CHUNKS:
            raise ValidationError("XLSX data row count exceeds the limit")
        spans, last_rows, offset = [], {}, 0
        for row in rows:
            try:
                record = json.loads(row)
            except (ValueError, RecursionError):
                raise ValidationError("XLSX row chunker requires parsed row records") from None
            if (
                len(row) > _MAX_ROW_CHARS
                or not isinstance(record, dict)
                or record.keys() != {"sheet", "row", "values"}
                or not isinstance(record["sheet"], str)
                or not record["sheet"]
                or type(record["row"]) is not int
                or not last_rows.get(record["sheet"], 1) < record["row"] <= _MAX_ROW_INDEX
                or not isinstance(record["values"], dict)
                or not 1 <= len(record["values"]) <= _MAX_COLUMNS
            ):
                raise ValidationError("XLSX row chunker requires parsed row records")
            sheet, index = record["sheet"], record["row"]
            last_rows[sheet] = index
            end = offset + len(row)
            spans.append(ChunkSpan(offset, end, {"xlsx_sheet": sheet, "xlsx_row": index}))
            offset = end + 1
        return tuple(spans)
