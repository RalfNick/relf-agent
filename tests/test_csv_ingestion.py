import asyncio
import json
import sys

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.ingestion_types import MAX_CHUNKS
from relf_agent.starter import create_starter

from .test_ingestion_starter import subprocess_result


def source(data, *, media_type="text/csv"):
    return r.SourceDocument("tickets", data, media_type, "user://tickets", {"team": "ops"})


def test_csv_parser_and_chunker_keep_multiline_cells_and_row_order():
    original = source(
        '\ufeff ticket ,summary,empty\r\nA1,"重试, later\r\nnext ""line""",\r\n'
        '\r\nA2,"=test()",\r\n'.encode("utf-8")
    )
    parsed = r.CsvDocumentParser().parse(original)
    spans = r.CsvRowChunker().split(parsed)
    body = parsed.document.text
    assert parsed.source_sha256 == original.sha256
    assert parsed.document.source_uri == original.source_uri
    assert parsed.document.metadata == original.metadata
    assert [span.metadata for span in spans] == [{"csv_row": 1}, {"csv_row": 2}]
    assert [json.loads(body[span.start : span.end]) for span in spans] == [
        {
            "row": 1,
            "values": {"ticket": "A1", "summary": '重试, later\r\nnext "line"', "empty": ""},
        },
        {"row": 2, "values": {"ticket": "A2", "summary": "=test()", "empty": ""}},
    ]
    assert body[spans[0].end : spans[1].start] == "\n"


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"one, one\na,b",
        b"one, \na,b",
        b"one,two\na",
        b'one,two\n"unclosed,b',
        b"one\n\xff",
        b"one\n\x00",
        b"name\n" + b"cell\n" * (MAX_CHUNKS + 1),
        b",".join(str(x).encode() for x in range(129)) + b"\n",
        b"name\n" + b"x" * 8192,
        b"label," + b"key" * 100 + b"\n" + b"ab,cd\n" * MAX_CHUNKS,
    ],
    ids=[
        "missing-header",
        "duplicate-columns",
        "unnamed-column",
        "ragged-row",
        "open-quote",
        "invalid-utf8",
        "nul",
        "too-many-rows",
        "too-many-columns",
        "oversized-row",
        "expanded-limit",
    ],
)
def test_csv_rejects_malformed_or_oversized_input(data):
    with pytest.raises(ValidationError):
        r.CsvDocumentParser().parse(source(data))


def test_header_only_is_empty_and_chunker_checks_its_input_format():
    parsed = r.CsvDocumentParser().parse(source(b"ticket,summary\n"))
    assert parsed.document.text == ""
    assert r.CsvRowChunker().split(parsed) == ()
    wrong_format = r.TextDocumentParser().parse(source(b"unstructured", media_type="text/plain"))
    with pytest.raises(ValidationError):
        r.CsvRowChunker().split(wrong_format)
    with pytest.raises(ValidationError):
        r.CsvDocumentParser().parse(source(b"ticket", media_type="text/plain"))


def test_csv_sqlite_replay_and_latest_lexical_citations(tmp_path):
    async def run():
        db = tmp_path / "knowledge.sqlite"
        original = source(b"ticket,summary\nA1,quasar outage\nA2,routine checks")
        latest = source(b"ticket,summary\nA1,nebula outage\nA2,routine checks")
        options = {"parser": r.CsvDocumentParser(), "chunker": r.CsvRowChunker()}
        scope = r.Scope()
        with r.SQLiteKnowledgeStore(db) as store:
            first = await r.IngestionCoordinator(store, **options).ingest(
                scope, "docs", original, command_id="first", expected_version=0
            )
        with r.SQLiteKnowledgeStore(db) as store:
            coordinator = r.IngestionCoordinator(store, **options)
            with pytest.raises(ValidationError):
                await coordinator.ingest(
                    scope,
                    "docs",
                    source(b"ticket,summary\nonly-one-cell"),
                    command_id="invalid",
                    expected_version=1,
                )
            assert store.ingestion_receipt(scope, "docs", "invalid") is None
            assert store.get(scope, "docs", "tickets").version == 1
            second = await coordinator.ingest(
                scope, "docs", latest, command_id="update", expected_version=1
            )
            assert second.document_version == 2
            replay = await r.IngestionCoordinator(store).ingest(
                scope, "docs", original, command_id="first", expected_version=0
            )
            assert replay == first and replay.source_sha256 == original.sha256
            with pytest.raises(IdempotencyConflict):
                await coordinator.ingest(
                    scope, "docs", latest, command_id="first", expected_version=0
                )
            old = store.lexical(scope, "docs", r.RetrievalQuery("quasar"))
            assert not old.items
            current = store.lexical(scope, "docs", r.RetrievalQuery("nebula"))
            (hit,) = current.items
            assert hit.metadata["_chunk"]["csv_row"] == 1
            assert hit.version == 2 and hit.source_uri == "user://tickets"
            assert json.loads(hit.text)["values"]["ticket"] == "A1"

    asyncio.run(run())


def test_csv_starter_reopens_and_cites_exact_row(tmp_path):
    project = tmp_path / "app"
    create_starter(project, template="ingest")
    path = tmp_path / "tickets.CSV"
    path.write_text("id,summary\nA9,routine\nB2,quasar incident", encoding="utf-8")
    main = [sys.executable, "-m", "agent_app"]
    ingest = [
        *main,
        "ingest",
        path,
        "--document-id",
        "tickets",
        "--command-id",
        "import",
        "--expected-version",
        "0",
    ]
    first = json.loads(subprocess_result(ingest, cwd=project))
    assert json.loads(subprocess_result(ingest, cwd=project)) == first
    result = json.loads(
        subprocess_result(
            [*main, "query", "--query", "quasar", "--command-id", "find"], cwd=project
        )
    )["result"]
    assert result["grounded"] is True
    (citation,) = result["citations"]
    assert citation["source_uri"] == path.as_uri() and citation["version"] == 1
    assert json.loads(citation["excerpt"]) == {
        "row": 2,
        "values": {"id": "B2", "summary": "quasar incident"},
    }
