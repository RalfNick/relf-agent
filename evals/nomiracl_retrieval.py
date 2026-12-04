"""Compare RELF retrieval on a deterministic sample of judged NoMIRACL passages."""

import argparse
import asyncio
import gzip
import hashlib
import json
from collections import defaultdict
from importlib.metadata import version
from pathlib import Path
from statistics import fmean

from .semantic_retrieval_comparison import LIMITS

LANGUAGES = ("chinese", "english", "japanese", "spanish")
PARTITION = "manuals"


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load_cases(directory, language, count):
    """Sample mixed positive/negative dev queries before reading passage text."""
    topics = directory / "topics/dev.relevant.tsv"
    qrels = directory / "qrels/dev.relevant.tsv"
    corpus = directory / "corpus.jsonl.gz"
    questions = dict(row.split("\t", 1) for row in topics.read_text(encoding="utf-8").splitlines())
    labels = defaultdict(dict)
    for line in qrels.read_text(encoding="utf-8").splitlines():
        query, _, document, relevance = line.split()
        if relevance not in {"0", "1"} or document in labels[query]:
            raise ValueError("Expected one binary judgment per query and passage")
        labels[query][document] = int(relevance)
    eligible = [key for key, values in labels.items() if set(values.values()) == {0, 1}]
    candidates = {document for key in eligible for document in labels[key]}
    passages = {}
    with gzip.open(corpus, "rt", encoding="utf-8") as stream:
        for line in stream:
            document = json.loads(line)
            key = document["docid"]
            if key in candidates:
                text = f"{document['title']}\n{document['text']}"
                if passages.setdefault(key, text) != text:
                    raise ValueError("Conflicting text for a passage ID in the source corpus")
    complete = [key for key in eligible if labels[key].keys() <= passages.keys()]
    selected = sorted(
        complete, key=lambda key: hashlib.sha256(f"{language}:{key}".encode()).hexdigest()
    )[:count]
    if len(selected) != count:
        raise ValueError(f"Insufficient complete mixed-judgment queries in {language}")
    cases = [
        {
            "id": f"{language}:{key}",
            "language": language,
            "question": questions[key],
            "required": sorted(doc for doc, relevant in labels[key].items() if relevant),
            "documents": [{"id": doc, "text": passages[doc]} for doc in sorted(labels[key])],
        }
        for key in selected
    ]
    inputs = {str(path.relative_to(directory)): sha256(path) for path in (topics, qrels, corpus)}
    return cases, {
        "inputs": inputs,
        "eligible": len(eligible),
        "excluded_incomplete": len(eligible) - len(complete),
    }


class FrozenEmbedding:
    def __init__(self, identity, texts, vectors):
        self.identity = identity
        self.dimensions = identity["dimensions"]
        self.vectors = dict(zip(texts, vectors, strict=True))

    async def embed(self, texts):
        return [self.vectors[text] for text in texts]


async def run_case(case, provider):
    from relf_agent import (
        Document,
        HybridRetriever,
        InMemoryKnowledgeStore,
        InMemoryVectorIndex,
        LexicalRetriever,
        RetrievalQuery,
        RRFFusion,
        Scope,
        VectorRetriever,
    )

    question = case["question"]
    documents = case["documents"]
    texts = [question, *(document["text"] for document in documents)]
    vectors = []
    for start in range(0, len(texts), 16):
        vectors.extend(await provider.embed(texts[start : start + 16]))
    embedding = FrozenEmbedding(provider.identity, texts, vectors)
    longest_passage = max(len(document["text"]) for document in documents)
    store = InMemoryKnowledgeStore(chunk_size=longest_passage, overlap=0)
    scope = Scope("nomiracl", case["id"])
    query = RetrievalQuery(question, limit=LIMITS[-1])
    candidates = {document["id"] for document in documents}
    required = set(case["required"])
    rankings = {}
    with InMemoryVectorIndex(dimensions=embedding.dimensions) as index:
        for document in documents:
            key = document["id"]
            store.put(scope, PARTITION, Document(key, document["text"]), expected_version=0)
        vector = VectorRetriever(store, index, embedding)
        for document in documents:
            await vector.index_document(scope, PARTITION, document["id"])
        lexical = LexicalRetriever(store)
        branches = {"lexical": lexical, "vector": vector}
        for name, retriever in {
            **branches,
            "rrf_default": HybridRetriever(store, branches),
            "rrf_rank1": HybridRetriever(store, branches, fusion=RRFFusion(rank_constant=1)),
        }.items():
            result = await retriever.retrieve(scope, PARTITION, query)
            await retriever.validate(scope, PARTITION, result.items)
            hits = [item.document_id for item in result.items]
            if len(set(hits)) != len(hits) or not set(hits) <= candidates:
                raise ValueError("Invalid candidate identity in retrieval results")
            rankings[name] = {
                "hits": hits,
                "recall": {
                    limit: len(required.intersection(hits[:limit])) / len(required)
                    for limit in LIMITS
                },
            }
    row = {
        "id": case["id"],
        "language": case["language"],
        "required": case["required"],
        "candidate_count": len(candidates),
        "rankings": rankings,
    }
    comparable = {
        "id": case["id"],
        "required": case["required"],
        "query": vectors[0],
        "documents": [
            {**doc, "vector": vector} for doc, vector in zip(documents, vectors[1:], strict=True)
        ],
    }
    return row, comparable


def summarize(rows):
    return {
        mode: {
            limit: fmean(row["rankings"][mode]["recall"][limit] for row in rows) for limit in LIMITS
        }
        for mode in rows[0]["rankings"]
    }


async def evaluate(source, model_directory, count, output):
    from relf_agent.semantic_rag_reference import LocalSentenceEmbeddingProvider

    inputs, cohort = {}, []
    for language in LANGUAGES:
        cases, inputs[language] = load_cases(source / language, language, count)
        cohort.extend(cases)
    output.mkdir(mode=0o700)
    identity = [
        {"id": case["id"], "documents": [doc["id"] for doc in case["documents"]]} for case in cohort
    ]
    with (output / "selection.json").open("x", encoding="utf-8") as stream:
        json.dump({"inputs": inputs, "selected": identity}, stream, indent=2)
    provider = LocalSentenceEmbeddingProvider(model_directory)
    rows, comparable = [], []
    try:
        for case in cohort:
            row, vectors = await run_case(case, provider)
            rows.append(row)
            comparable.append(vectors)
        sdk = version("relf-agent")
        report = {
            "sdk_version": sdk,
            "embedding": provider.identity,
            "count": len(rows),
            "selection_sha256": sha256(output / "selection.json"),
            "recall": summarize(rows),
            "by_language": {
                lang: summarize([row for row in rows if row["language"] == lang])
                for lang in LANGUAGES
            },
            "cases": rows,
        }
        with (output / "vectors.json").open("x", encoding="utf-8") as stream:
            json.dump(
                {"sdk_version": sdk, "embedding": provider.identity, "cases": comparable},
                stream,
                ensure_ascii=False,
                allow_nan=False,
            )
        with (output / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, allow_nan=False)
    finally:
        await provider.aclose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--model-directory", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--per-language", type=int, default=20)
    args = parser.parse_args()
    if not 1 <= args.per_language <= 100:
        parser.error("Select 1–100 queries per language")
    asyncio.run(evaluate(args.source, args.model_directory, args.per_language, args.output))


if __name__ == "__main__":
    main()
