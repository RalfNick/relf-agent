"""Compare local vector ranking over one shared batch of pinned embeddings."""

import argparse
import asyncio
import hashlib
import json
from importlib.metadata import version
from pathlib import Path
from statistics import fmean

LIMITS = (1, 3, 8)


def select_cases(cases):
    """Build the common corpus from cases with required sources in manuals."""
    selected = []
    ids = set()
    for case in cases:
        required = set(case["expected"]["support"])
        if not required:
            continue
        documents = [doc for doc in case["documents"] if doc["namespace"] == "manuals"]
        visible = {doc["document_id"] for doc in documents}
        if not required <= visible or len(visible) != len(documents) or case["id"] in ids:
            raise ValueError("Case requires distinct, visible evidence and a unique identity")
        ids.add(case["id"])
        selected.append(
            {
                "id": case["id"],
                "question": case["question"],
                "documents": documents,
                "required": sorted(required),
            }
        )
    return selected


def score_ranking(candidates, required, hits):
    """Calculate recall with the same candidate universe and limits for each backend."""
    eligible = set(candidates)
    if not required or not required <= eligible:
        raise ValueError("Ranking must have visible reference evidence")
    if (
        len(hits) != min(LIMITS[-1], len(eligible))
        or len(set(hits)) != len(hits)
        or not set(hits) <= eligible
    ):
        raise ValueError("Backend returned an invalid ranking")
    return {limit: len(required.intersection(hits[:limit])) / len(required) for limit in LIMITS}


async def prepare(cases_files, model_directory):
    from relf_agent.rag_evaluation_cases import load_rag_cases
    from relf_agent.semantic_rag_reference import LocalSentenceEmbeddingProvider

    cases = select_cases(case for path in cases_files for case in load_rag_cases(path))
    if not cases:
        raise ValueError("Comparison needs at least one case with reference evidence")
    provider = LocalSentenceEmbeddingProvider(model_directory)
    try:
        encoded = []
        for case in cases:
            texts = [case["question"], *(doc["text"] for doc in case["documents"])]
            vectors = []
            for start in range(0, len(texts), 16):
                vectors.extend(await provider.embed(texts[start : start + 16]))
            query, *document_vectors = vectors
            documents = [
                {"id": doc["document_id"], "text": doc["text"], "vector": vector}
                for doc, vector in zip(case["documents"], document_vectors, strict=True)
            ]
            encoded.append(
                {
                    "id": case["id"],
                    "required": case["required"],
                    "query": query,
                    "documents": documents,
                }
            )
        return {
            "embedding": provider.identity,
            "data": [
                {"name": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
                for path in cases_files
            ],
            "sdk_version": version("relf-agent"),
            "cases": encoded,
        }
    finally:
        await provider.aclose()


async def relf_rank(case):
    from relf_agent import InMemoryVectorIndex, Scope, VectorEntry

    scope = Scope("retrieval-comparison", "reader")
    with InMemoryVectorIndex(dimensions=len(case["query"])) as index:
        index.upsert(
            scope,
            "manuals",
            [
                VectorEntry(
                    doc["id"],
                    doc["id"],
                    1,
                    hashlib.sha256(doc["text"].encode()).hexdigest(),
                    tuple(doc["vector"]),
                )
                for doc in case["documents"]
            ],
        )
        return [
            hit.document_id
            for hit in index.search(scope, "manuals", case["query"], limit=LIMITS[-1])
        ]


async def langchain_rank(case):
    from langchain_core.documents import Document
    from langchain_core.embeddings import Embeddings
    from langchain_core.vectorstores import InMemoryVectorStore

    known_vectors = {doc["text"]: doc["vector"] for doc in case["documents"]}

    class SharedEmbeddings(Embeddings):
        def embed_documents(self, texts):
            return [known_vectors[text] for text in texts]

        def embed_query(self, text):
            raise ValueError("Use the same frozen query vector for every backend")

    index = InMemoryVectorStore(SharedEmbeddings())
    index.add_documents(
        [Document(id=doc["id"], page_content=doc["text"]) for doc in case["documents"]]
    )
    return [doc.id for doc in index.similarity_search_by_vector(case["query"], k=LIMITS[-1])]


async def agentscope_rank(case):
    from agentscope.message import TextBlock
    from agentscope.rag import Chunk, QdrantStore, VectorRecord

    async with QdrantStore(location=":memory:", distance="Cosine") as index:
        await index.create_collection("manuals", dimensions=len(case["query"]))
        await index.insert(
            "manuals",
            [
                VectorRecord(
                    document_id=doc["id"],
                    vector=doc["vector"],
                    chunk=Chunk(
                        content=TextBlock(text=doc["text"]),
                        source=doc["id"],
                        chunk_index=0,
                        total_chunks=1,
                    ),
                )
                for doc in case["documents"]
            ],
        )
        return [
            hit.document_id
            for hit in await index.search("manuals", case["query"], top_k=LIMITS[-1])
        ]


BACKENDS = {
    "relf": (relf_rank, ("relf-agent",)),
    "langchain": (langchain_rank, ("langchain-core",)),
    "agentscope": (agentscope_rank, ("agentscope", "qdrant-client")),
}


async def rank(backend, vectors):
    snapshot = vectors.read_bytes()
    prepared = json.loads(snapshot)
    search, packages = BACKENDS[backend]
    rows = []
    for case in prepared["cases"]:
        hits = await search(case)
        scores = score_ranking(
            [doc["id"] for doc in case["documents"]], set(case["required"]), hits
        )
        rows.append({"id": case["id"], "ranked": hits, "recall": scores})
    report = {
        "backend": backend,
        "versions": {package: version(package) for package in packages},
        "vectors_sha256": hashlib.sha256(snapshot).hexdigest(),
        "recall": {limit: fmean(row["recall"][limit] for row in rows) for limit in LIMITS},
        "cases": rows,
    }
    if backend == "agentscope":
        import agentscope

        report["agentscope_code_version"] = agentscope.__version__
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    phases = parser.add_subparsers(dest="phase", required=True)
    embed = phases.add_parser("embed", help="Compute and save local document and query embeddings")
    embed.add_argument("--cases", type=Path, action="append", required=True)
    embed.add_argument("--model-directory", type=Path, required=True)
    search = phases.add_parser("rank", help="Rank exactly the same embeddings with one backend")
    search.add_argument("--backend", choices=BACKENDS, required=True)
    search.add_argument("--vectors", type=Path, required=True)
    for phase in (embed, search):
        phase.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Choose a new output file")
    report = asyncio.run(
        prepare(args.cases, args.model_directory)
        if args.phase == "embed"
        else rank(args.backend, args.vectors)
    )
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(report, output, indent=2, ensure_ascii=False, allow_nan=False)
        output.write("\n")


if __name__ == "__main__":
    main()
