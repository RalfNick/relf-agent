import asyncio
import json
import os
import re
import sys
import uuid
from contextlib import asynccontextmanager
from datetime import date
from io import BytesIO
from zipfile import ZipFile

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.starter import create_starter

from .test_ingestion_starter import subprocess_result

MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def workbook(*, topic="quasar"):
    openpyxl = pytest.importorskip("openpyxl")
    pytest.importorskip("defusedxml")
    book = openpyxl.Workbook()
    rows = book.active
    rows.title = "广州工单"
    rows.append(["id", "note", "count", "active", "day", "formula"])
    rows.append(["X1", f"{topic} outage\nfollow-up", 17, True, date(2026, 12, 4), "=1+1"])
    rows["A5"] = "X2"
    second = book.create_sheet("Tokyo")
    second.append(["status"])
    second.append(["resolved"])
    hidden = book.create_sheet("Hidden")
    hidden.sheet_state = "hidden"
    hidden.append(["note"])
    hidden.append(["excluded-sheet-marker"])
    buffer = BytesIO()
    book.save(buffer)
    book.close()
    return buffer.getvalue()


def source(data):
    return r.SourceDocument("workbook", data, MIME, "user://workbook")


def replace_part(data, part, change):
    output = BytesIO()
    with ZipFile(BytesIO(data)) as original, ZipFile(output, "w") as updated:
        for item in original.infolist():
            value = original.read(item)
            updated.writestr(item, change(value) if item.filename == part else value)
    return output.getvalue()


def test_xlsx_preserves_sheet_and_physical_row_coordinates_from_actual_data():
    data = replace_part(
        workbook(),
        "xl/worksheets/sheet1.xml",
        lambda xml: xml.replace(b'<dimension ref="A1:F5"/>', b'<dimension ref="A1"/>'),
    )
    original = source(data)
    parsed = r.XlsxDocumentParser().parse(original)
    assert parsed.source_sha256 == original.sha256
    assert parsed.document.source_uri == original.source_uri
    spans = r.XlsxRowChunker().split(parsed)
    assert [span.metadata for span in spans] == [
        {"xlsx_sheet": "广州工单", "xlsx_row": 2},
        {"xlsx_sheet": "广州工单", "xlsx_row": 5},
        {"xlsx_sheet": "Tokyo", "xlsx_row": 2},
    ]
    documents = [json.loads(parsed.document.text[span.start : span.end]) for span in spans]
    assert documents[0]["values"] == {
        "id": "X1",
        "note": "quasar outage\nfollow-up",
        "count": 17,
        "active": True,
        "day": "2026-12-04T00:00:00",
        "formula": None,
    }
    assert documents[1]["values"]["id"] == "X2"
    assert "excluded-sheet-marker" not in parsed.document.text


@pytest.mark.parametrize("defect", ["missing", "duplicate", "wide", "sparse", "large"])
def test_xlsx_rejects_ambiguous_or_unbounded_tables(defect):
    openpyxl = pytest.importorskip("openpyxl")
    pytest.importorskip("defusedxml")
    book = openpyxl.Workbook()
    sheet = book.active
    if defect != "missing":
        sheet.append(["key", "key" if defect == "duplicate" else "description"])
    if defect == "sparse":
        sheet["A1000000"] = "far"
    elif defect == "wide":
        sheet["EA2"] = "extra"
    else:
        sheet["A2"] = "x" * (8192 if defect == "large" else 1)
    buffer = BytesIO()
    book.save(buffer)
    book.close()
    with pytest.raises(ValidationError):
        r.XlsxDocumentParser().parse(source(buffer.getvalue()))


def test_xlsx_package_rejects_dtd_before_workbook_loading():
    data = replace_part(workbook(), "xl/workbook.xml", lambda xml: b"<!DOCTYPE workbook>" + xml)
    with pytest.raises(ValidationError, match="XML"):
        r.XlsxDocumentParser().parse(source(data))


def test_xlsx_uses_cached_formula_value_without_evaluation():
    data = replace_part(
        workbook(),
        "xl/worksheets/sheet1.xml",
        lambda xml: re.sub(rb"<f>1\+1</f><v(?:\s*/>|></v>)", b"<f>1+1</f><v>9</v>", xml),
    )
    parsed = r.XlsxDocumentParser().parse(source(data))
    first = json.loads(parsed.document.text.splitlines()[0])
    assert first["values"]["formula"] == 9


def test_dependency_error_is_local_to_selecting_xlsx(monkeypatch):
    monkeypatch.setitem(sys.modules, "openpyxl", None)
    assert r.TextDocumentParser().parse(r.SourceDocument("plain", b"text")).document.text == "text"
    with pytest.raises(ValidationError, match=r"relf-agent\[xlsx\]"):
        r.XlsxDocumentParser().parse(source(b"not loaded"))


@pytest.mark.parametrize("backend", ["sqlite", "postgres"])
def test_xlsx_versions_and_lexical_provenance_survive_reopen(tmp_path, backend):
    scope = r.Scope("xlsx", uuid.uuid4().hex)
    original = source(workbook())
    changed = source(workbook(topic="nebula"))

    @asynccontextmanager
    async def adapter():
        if backend == "sqlite":
            with r.SQLiteKnowledgeStore(tmp_path / "knowledge.sqlite") as store:
                yield store
        else:
            dsn = os.getenv("RALF_TEST_POSTGRES_DSN")
            if not dsn:
                pytest.skip("requires actual PostgreSQL")
            from relf_agent.postgres import PostgresKnowledgeStore

            store = await PostgresKnowledgeStore.connect(dsn, backend_id="xlsx-ingestion")
            try:
                await store.initialize()
                yield store
            finally:
                await store.aclose()

    def coordinator(store):
        return r.IngestionCoordinator(
            store, parser=r.XlsxDocumentParser(), chunker=r.XlsxRowChunker()
        )

    async def run():
        async with adapter() as store:
            first = await coordinator(store).ingest(
                scope, "documents", original, command_id="first", expected_version=0
            )
        async with adapter() as store:
            pipeline = coordinator(store)
            with pytest.raises(IdempotencyConflict):
                await pipeline.ingest(
                    scope, "documents", changed, command_id="first", expected_version=0
                )
            second = await pipeline.ingest(
                scope, "documents", changed, command_id="second", expected_version=1
            )
            recovered = await r.IngestionCoordinator(store).ingest(
                scope, "documents", original, command_id="first", expected_version=0
            )
            assert recovered == first and second.document_version == 2
            page = store.lexical(scope, "documents", r.RetrievalQuery("nebula"))
            if backend == "postgres":
                page = await page
            (hit,) = page.items
            assert hit.version == 2 and hit.source_uri == original.source_uri
            assert hit.metadata["_chunk"]["xlsx_sheet"] == "广州工单"
            assert hit.metadata["_chunk"]["xlsx_row"] == 2
            assert json.loads(hit.text)["values"]["id"] == "X1"

    asyncio.run(run())


def test_installed_ingestion_starter_returns_workbook_citation(tmp_path):
    from pathlib import Path

    project = tmp_path / "ingest-app"
    create_starter(project, template="ingest")
    filename = tmp_path / "records.XLSX"
    filename.write_bytes(workbook())
    cmd = [sys.executable, "-m", "agent_app"]
    ingest = [
        *cmd,
        "ingest",
        filename,
        "--document-id",
        "records",
        "--command-id",
        "import",
        "--expected-version",
        "0",
    ]
    first = json.loads(subprocess_result(ingest, cwd=project))
    assert json.loads(subprocess_result(ingest, cwd=project)) == first
    result = json.loads(
        subprocess_result([*cmd, "query", "--query", "quasar", "--command-id", "find"], cwd=project)
    )["result"]
    (citation,) = result["citations"]
    assert result["grounded"] is True
    assert citation["source_uri"] == Path(filename).as_uri() and citation["version"] == 1
    excerpt = json.loads(citation["excerpt"])
    assert (excerpt["sheet"], excerpt["row"]) == ("广州工单", 2)
