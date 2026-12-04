"""Installed offline hybrid application with optional continuous indexing."""


def hybrid_files(ingest_files):
    runtime = ingest_files["agent_app/runtime.py"]
    runtime = runtime.replace(
        "from relf_agent import AgentSpec, LocalEngine, ModelResponse, Scope, SQLiteStore, ToolRegistry",
        "from relf_agent import AgentSpec, LocalEngine, ModelResponse, Scope, SQLiteStore, ToolRegistry, HybridRetriever, HashEmbeddingProvider, KnowledgeIndexWorker, SQLiteVectorIndex, VectorRetriever",
    )
    runtime = runtime.replace(
        "        self.knowledge_store = knowledge_store",
        '        self.vector_index = options.pop("vector_index")\n        self.knowledge_store = knowledge_store',
    )
    runtime = runtime.replace(
        "        self.knowledge_store.close()",
        "        self.vector_index.close()\n        self.knowledge_store.close()",
    )
    runtime = runtime.replace(
        "    knowledge_store = None", "    knowledge_store = None\n    vector_index = None"
    )
    runtime = runtime.replace(
        "        scope = Scope()",
        '        vector_index = SQLiteVectorIndex(store.path + ".vectors.sqlite", dimensions=128)\n        scope = Scope()',
    )
    runtime = runtime.replace(
        "            knowledge_store,\n",
        "            knowledge_store,\n            vector_index=vector_index,\n",
    )
    runtime = runtime.replace(
        'KnowledgeContext(LexicalRetriever(knowledge_store), namespace="runbooks")',
        'KnowledgeContext(HybridRetriever(knowledge_store, {"lexical":LexicalRetriever(knowledge_store), "vector":VectorRetriever(knowledge_store, vector_index, HashEmbeddingProvider())}), namespace="runbooks")',
    )
    runtime = runtime.replace(
        "        if knowledge_store is not None:\n            knowledge_store.close()",
        "        if vector_index is not None:\n            vector_index.close()\n        if knowledge_store is not None:\n            knowledge_store.close()",
    )
    runtime = runtime.replace(
        "def main(argv=None):",
        """async def _watch_index(worker):
    import signal

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    installed = []
    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(signum, stop.set)
            except NotImplementedError:
                break
            installed.append(signum)
        return await worker.run(stop_event=stop)
    finally:
        for signum in installed:
            loop.remove_signal_handler(signum)


def main(argv=None):""",
    )
    runtime = runtime.replace(
        '    query = sub.add_parser("query")',
        """    index = sub.add_parser("index")
    selector = index.add_mutually_exclusive_group(required=True)
    selector.add_argument("--document-id")
    selector.add_argument("--ingestion-command-id")
    reconcile = sub.add_parser("reconcile-index")
    position = reconcile.add_mutually_exclusive_group()
    position.add_argument("--after", type=int)
    position.add_argument("--consumer")
    reconcile.add_argument("--limit", type=int, default=32)
    reconcile.add_argument("--lease-seconds", type=float)
    watch = sub.add_parser("watch-index", help="Continuously reconcile a named vector index")
    watch.add_argument("--consumer", required=True)
    watch.add_argument("--limit", type=int, default=32)
    watch.add_argument("--poll-seconds", type=float, default=1)
    watch.add_argument("--operation-seconds", type=float, default=60)
    watch.add_argument("--lease-seconds", type=float, default=30)
    watch.add_argument("--max-retries", type=int, default=3)
    query = sub.add_parser("query")""",
    )
    runtime = runtime.replace(
        "        else:\n            with create_engine(args.db) as engine:",
        """        elif args.command == "index":
            with create_engine(args.db) as engine:
                vector = engine.knowledge.retriever.retrievers["vector"]
                if args.ingestion_command_id is not None:
                    result = asyncio.run(vector.index_ingested_document(Scope(), "runbooks", args.ingestion_command_id))
                    output = asdict(result)
                else:
                    asyncio.run(vector.index_document(Scope(), "runbooks", args.document_id))
                    output = {"status": "index_call_completed", "document_id": args.document_id}
                print(json.dumps({**output, "embedding": "offline-token-hash"}))
        elif args.command == "reconcile-index":
            with create_engine(args.db) as engine:
                vector = engine.knowledge.retriever.retrievers["vector"]
                if args.consumer is not None:
                    result = asyncio.run(vector.advance_knowledge_index(
                        Scope(), "runbooks", consumer=args.consumer, limit=args.limit,
                        lease_seconds=args.lease_seconds,
                    ))
                else:
                    if args.lease_seconds is not None:
                        raise ValidationError("--lease-seconds requires --consumer")
                    result = asyncio.run(vector.reconcile_knowledge_changes(
                        Scope(), "runbooks", after=0 if args.after is None else args.after, limit=args.limit,
                    ))
                print(json.dumps(asdict(result)))
        elif args.command == "watch-index":
            database = str(Path(args.db).expanduser().resolve())
            with (
                SQLiteKnowledgeStore(database + ".knowledge.sqlite") as knowledge,
                SQLiteVectorIndex(database + ".vectors.sqlite", dimensions=128) as index,
            ):
                worker = KnowledgeIndexWorker(
                    VectorRetriever(knowledge, index, HashEmbeddingProvider()),
                    Scope(), "runbooks", consumer=args.consumer, limit=args.limit,
                    poll_seconds=args.poll_seconds, operation_seconds=args.operation_seconds,
                    lease_seconds=args.lease_seconds, max_retries=args.max_retries,
                )
                try:
                    report = asyncio.run(_watch_index(worker))
                except KeyboardInterrupt:
                    return 130
                except Exception:
                    if worker.status.state != "failed":
                        raise
                    print(json.dumps(asdict(worker.status)), file=sys.stderr)
                    return 2
                print(json.dumps(asdict(report)))
        else:
            with create_engine(args.db) as engine:""",
    )
    return {
        **ingest_files,
        "agent_app/runtime.py": runtime,
        "README.md": """# My hybrid document Agent

Install the preview SDK and run from this directory. No model credentials or
external service are needed. The corpus starts empty; provide your own UTF-8
text/Markdown source (<=1MiB). To index a single document explicitly:

```shell
python -m agent_app ingest /absolute/path/runbook.md --document-id runbook --command-id ingest-first --expected-version 0
python -m agent_app index --ingestion-command-id ingest-first
python -m agent_app query --query 'pool timeout' --command-id answer-first
```

SQLite owns source documents and immutable knowledge_committed receipts;
.vectors.sqlite holds derived vectors from the offline HashEmbeddingProvider.
Parallel lexical/vector candidates are deduplicated and source-validated before
RRF ranking. The default ranker preserves order; copy the runtime to choose
TokenOverlapReranker or your structural sync/async ranker. Rerankers return only
existing candidate IDs. The offline Provider copies evidence and cites source
URI/document/version; grounded means evidence was present, not verified semantic
relevance or real AI answer quality. Hash vectors are a lexical baseline.

Repeat identical ingestion with the original command ID to recover its receipt;
updates require a new command ID and expected version. Then explicitly index
again using the updated ingestion command. Retry checks existing vector metadata
and reuses verified publication without another embedding call. A partial write
may need a new embedding call. Use `--document-id` for an explicit rebuild of
the current revision. Ingestion confirms the knowledge write. The index command
checks vector readiness separately. Run `python -m agent_app reconcile-index --consumer main`
to process a page of committed commands and save its position. Use the same name
on later calls. The manual `--after` option still accepts your own cursor.
To index continuously, keep `python -m agent_app watch-index --consumer main`
running alongside ingestion and queries. On POSIX, Ctrl-C and SIGTERM allow
the current page to finish and print the final status. Restart with the same
consumer to continue from its saved position.
Deletion, expiry and old versions are filtered by
authority reads even if stale vectors remain. No cross-service transaction.

```shell
python -m agent_app query --query 'pool timeout' --command-id queued --submit-only
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine resume RUN_ID
```

Keep original configuration/code/databases for Run recovery. The SDK provides
OpenAIEmbeddingProvider for explicit compatible float HTTP endpoints; select
model/URL/dimensions/credentials yourself, without implicit paid calls. It uses
an async owned lifetime, so use abuild and the documented sqlite-hybrid-http or
postgres-qdrant-hybrid profiles when switching to HTTP. Do not reuse an existing
index for a different model/profile; create a new index and explicitly reindex.
The SDK hybrid-retrieval guide describes defaults, extension ports, budgets,
strict/degrade behavior and independently tracked embedding usage.
""",
    }
