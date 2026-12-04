"""Bounded, row-preserving evidence for caller-provided UTF-8 CSV."""

import csv
import io
import json

from .errors import ValidationError
from .ingestion_types import MAX_CHUNKS, MAX_PARSED_CHARS, ChunkSpan, ParsedDocument, SourceDocument
from .retrieval import Document
from .types import canonical

_MAX_COLUMNS = 128
_MAX_ROW_CHARS = 4096


class CsvDocumentParser:
    identity = {"kind": "csv-document-parser", "version": "1", "media_types": ["text/csv"]}

    def parse(self, source: SourceDocument) -> ParsedDocument:
        if not isinstance(source, SourceDocument) or source.media_type != "text/csv":
            raise ValidationError("CSV parser requires a text/csv source")
        try:
            text = source.data.decode("utf-8-sig")
        except UnicodeDecodeError:
            raise ValidationError("CSV source must be UTF-8") from None
        if "\x00" in text:
            raise ValidationError("CSV source contains a NUL character")
        reader = csv.reader(io.StringIO(text, newline=""), strict=True)
        rows, count = [], 0
        try:
            headers = [header.strip() for header in next(reader, [])]
            if (
                not 1 <= len(headers) <= _MAX_COLUMNS
                or not all(headers)
                or len(set(headers)) != len(headers)
            ):
                raise ValidationError("CSV requires 1 to 128 unique, non-empty column names")
            for cells in reader:
                if not cells:
                    continue
                if len(cells) != len(headers):
                    raise ValidationError("CSV row width differs from its header")
                if len(rows) == MAX_CHUNKS:
                    raise ValidationError("CSV data row count exceeds the limit")
                row = canonical(
                    {"row": len(rows) + 1, "values": dict(zip(headers, cells, strict=True))}
                )
                if len(row) > _MAX_ROW_CHARS:
                    raise ValidationError("CSV rendered row exceeds the character limit")
                count += len(row) + bool(rows)
                if count > MAX_PARSED_CHARS:
                    raise ValidationError("CSV rendered document exceeds the character limit")
                rows.append(row)
        except csv.Error:
            raise ValidationError("CSV contains a malformed or oversized field") from None
        return ParsedDocument(
            Document(source.document_id, "\n".join(rows), source.source_uri, source.metadata),
            source.sha256,
        )


class CsvRowChunker:
    identity = {"kind": "csv-row-chunker", "version": "1"}

    def split(self, parsed: ParsedDocument) -> tuple[ChunkSpan, ...]:
        if not isinstance(parsed, ParsedDocument):
            raise ValidationError("CSV row chunker requires ParsedDocument")
        if not parsed.document.text:
            return ()
        rows = parsed.document.text.split("\n", MAX_CHUNKS)
        if len(rows) > MAX_CHUNKS:
            raise ValidationError("CSV data row count exceeds the limit")
        spans, offset = [], 0
        for ordinal, row in enumerate(rows, start=1):
            if len(row) > _MAX_ROW_CHARS:
                raise ValidationError("CSV rendered row exceeds the character limit")
            try:
                record = json.loads(row)
            except (ValueError, RecursionError):
                raise ValidationError("CSV row chunker requires parsed CSV records") from None
            if (
                not isinstance(record, dict)
                or set(record) != {"row", "values"}
                or type(record["row"]) is not int
                or record["row"] != ordinal
                or not isinstance(record["values"], dict)
                or not 1 <= len(record["values"]) <= _MAX_COLUMNS
                or not all(isinstance(cell, str) for cell in record["values"].values())
            ):
                raise ValidationError("CSV row chunker requires parsed CSV records")
            end = offset + len(row)
            spans.append(ChunkSpan(offset, end, {"csv_row": ordinal}))
            offset = end + 1
        return tuple(spans)
