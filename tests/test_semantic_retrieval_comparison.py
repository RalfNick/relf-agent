import gzip
import json

import pytest

from evals.nomiracl_retrieval import load_cases
from evals.semantic_retrieval_comparison import score_ranking, select_cases


def test_selection_excludes_private_documents_and_cases_that_require_abstention():
    docs = [
        {"document_id": "current", "text": "public manual", "namespace": "manuals"},
        {"document_id": "hidden", "text": "private manual", "namespace": "private"},
    ]
    cases = [
        {
            "id": "support",
            "question": "what does the manual say?",
            "documents": docs,
            "expected": {"support": {"current": "public manual"}},
        },
        {
            "id": "abstain",
            "question": "where is the evidence?",
            "documents": docs,
            "expected": {"support": {}},
        },
    ]
    (selected,) = select_cases(cases)
    assert selected["id"] == "support"
    assert selected["documents"] == [docs[0]]
    assert selected["required"] == ["current"]


def test_recall_distinguishes_top_result_from_full_support():
    candidates = ["other", "first", "second"]
    assert score_ranking(candidates, {"first", "second"}, ["first", "other", "second"]) == {
        1: 0.5,
        3: 1.0,
        8: 1.0,
    }
    with pytest.raises(ValueError, match="invalid"):
        score_ranking(candidates, {"second"}, ["other", "second", "other"])
    with pytest.raises(ValueError, match="invalid"):
        score_ranking(candidates, {"second"}, ["other", "first", "hidden"])


def test_nomiracl_duplicate_rows_must_agree(tmp_path):
    for part in ("topics", "qrels"):
        (tmp_path / part).mkdir()
    (tmp_path / "topics/dev.relevant.tsv").write_text(
        "q\tWhat is the limit?\nmissing\tThis query lacks its judged positive.\n", encoding="utf-8"
    )
    (tmp_path / "qrels/dev.relevant.tsv").write_text(
        "q Q0 source 1\nq Q0 other 0\nmissing Q0 absent 1\nmissing Q0 other 0\n", encoding="utf-8"
    )
    source = {"docid": "source", "title": "Runbook", "text": "The limit is 5."}
    other = {"docid": "other", "title": "Archive", "text": "The old limit was 8."}
    with gzip.open(tmp_path / "corpus.jsonl.gz", "wt", encoding="utf-8") as stream:
        for row in (source, other, source):
            print(json.dumps(row), file=stream)
    (case,), audit = load_cases(tmp_path, "english", 1)
    assert case["id"] == "english:q"
    assert case["required"] == ["source"]
    assert [doc["id"] for doc in case["documents"]] == ["other", "source"]
    assert len(audit["inputs"]) == 3
    assert audit["eligible"] == 2 and audit["excluded_incomplete"] == 1
    with gzip.open(tmp_path / "corpus.jsonl.gz", "at", encoding="utf-8") as stream:
        print(json.dumps({**source, "text": "Conflicting text."}), file=stream)
    with pytest.raises(ValueError, match="Conflicting"):
        load_cases(tmp_path, "english", 1)
