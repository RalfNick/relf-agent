# 可替换的文档解析、分块与原子摄取

当前可执行示例使用 a8 的 `relf_agent`／`relf` 入口和独立环境；下文 dev 版本号标记能力最初引入批次，不把原批次验收授予 a8。原包入口见[名称边界](project-naming.md)。
`0.1.0.dev18` 提供独立 DocumentParser、Chunker、IngestionCoordinator 和同步／异步原子存储端口。默认 UTF-8 文本／Markdown、字符分块、SQLite 词法检索无需模型或外部服务。内存、SQLite 和 PostgreSQL 实现相同的原子摄取回执契约。

## 安装后直接使用

```sh
pip install /path/to/relf_agent-0.1.0a8-py3-none-any.whl
relf init my-doc-agent --template ingest
cd my-doc-agent
python -m agent_app ingest /absolute/path/runbook.md --document-id runbook --command-id ingest-first --expected-version 0
python -m agent_app query --query 'pool timeout' --command-id answer-first
```

以上使用本地构建的预览 wheel，不要求已有 PyPI 发布；源码开发安装另见 README。以上命令需要显式提供你自己的 `.txt`／`.md`／`.markdown` 文件。初始知识库为空；查询默认复制词法证据，并返回文档 ID、版本和来源 URI；无证据时返回 `grounded=false`。离线 Provider 证明接入与恢复，不代表真实模型回答质量。

默认执行库为 `.ralf/runs.sqlite`，知识库为 `.ralf/runs.sqlite.knowledge.sqlite`。选择其他路径时，将 `--db PATH` 放在 `ingest`／`query` 子命令之前。查询可加 `--submit-only`，再通过原工厂恢复：

```sh
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine resume RUN_ID
```

## 摄取并引用 CSV 数据行

在支持 CSV 的开发版本中，`ingest` starter 会根据 `.csv` 后缀选择解析器和行分块器。
将下面的文件替换为你自己的 UTF-8 CSV，然后按表中的词项检索。

```sh
python -m agent_app ingest /absolute/path/incidents.csv --document-id incidents --command-id import-incidents --expected-version 0
python -m agent_app query --query 'connection timeout' --command-id answer-incidents
```

第一行是表头，列名去掉首尾空白后必须非空且唯一。数据行沿原顺序生成，每行
一个块。引号内的逗号、换行和双引号保留为单元格内容，公式和数字按原字符串
保存。行号从第一个数据行起按 1 计数，跳过全空物理行，多行单元格仍属于一条
数据行。引用包含来源 URI、文档版本和形如
`{"row":2,"values":{"id":"B4","summary":"connection timeout"}}` 的摘录。

SDK 可独立选择两个组件。沿用原知识存储和 `ingest` 调用，将来源的
`media_type` 设置为 `text/csv`。

```python
from relf_agent import CsvDocumentParser, CsvRowChunker, IngestionCoordinator

coordinator = IngestionCoordinator(
    store,
    parser=CsvDocumentParser(),
    chunker=CsvRowChunker(),
)
```

块元数据的 `_chunk.csv_row` 是逻辑数据行号。摄取回执沿用
`parsed_character`，记录解析后文本中的块位置及原文件摘要。同一命令在重启后
可找回首次回执，更新继续使用新命令和当前文档版本。输入上限为 1 MiB、128 列、
4096 个数据行。每行解析后最多 4096 字符，全文解析后最多 1 MiB 字符。列数不符、
无效 UTF-8 或超出限制时，整份文件在写入前拒绝。

## 摄取并引用 Excel 工作表行

从包含 XLSX 支持的候选 wheel 安装可选依赖，并用相同的 `ingest` starter
摄取你选择的工作簿。

```sh
pip install '/path/to/relf_agent-version-py3-none-any.whl[xlsx]'
relf init my-sheet-agent --template ingest
cd my-sheet-agent
python -m agent_app ingest /absolute/path/incidents.xlsx --document-id incidents --command-id import-incidents --expected-version 0
python -m agent_app query --query 'connection timeout' --command-id answer-incidents
```

每个可见工作表的物理第 1 行提供唯一的文本列名。每个非空数据行生成一个块，
保留 Excel 原始行号。摘录包含 `sheet`、`row` 和 `values`，块元数据记录
`_chunk.xlsx_sheet` 和 `_chunk.xlsx_row`。跨进程重提可找回原摄取回执，
更新工作簿使用新命令和当前文档版本。

公式单元格读取 Excel 保存的缓存值，缺少缓存时按空单元格处理。日期和时间转成
文本，数字和布尔值保留类型。摄取会跳过隐藏工作表，提取可见表中的底层单元格值。
行列隐藏、筛选、合并和显示格式属于 Excel 展示规则。支持普通无宏表格工作簿，
上限为 1 MiB 源文件、8 MiB 展开大小、32 张表、每张表 128 列及物理行号 8192。
整份文件最多生成 4096 个数据块。此入口适合表格知识摄取。
[openpyxl 只读模式与缓存值](https://openpyxl.readthedocs.io/en/stable/tutorial.html#loading-from-a-file)

SDK 可向 `IngestionCoordinator` 提供 `XlsxDocumentParser()` 与
`XlsxRowChunker()`。来源的媒体类型使用
`application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`。
原来源 URI、文件摘要、文档版本和提交原子性沿用既有知识库契约。

## SDK 默认链路

```python
import asyncio
from relf_agent import IngestionCoordinator, Scope, SourceDocument, SQLiteKnowledgeStore


async def main():
    with SQLiteKnowledgeStore("knowledge.sqlite") as store:
        receipt = await IngestionCoordinator(store).ingest(
            Scope(),
            "runbooks",
            SourceDocument(
                "pool",
                b"Pool timeout: inspect the connection pool.",
                source_uri="user://runbooks/pool",
            ),
            command_id="ingest-pool-v1",
            expected_version=0,
        )
        print(receipt.to_dict())


asyncio.run(main())
```

来源由宿主显式读取并提供 `bytes`。`source_uri` 仅为定位标识，框架不会抓取 URL、启动连接器或自动下载模型。TextDocumentParser 接受 `text/plain`／`text/markdown`，保留解码后的内容（包括 Markdown 标记与 CRLF），拒绝非法 UTF-8。默认 CharacterChunker 沿用 Store 的 `chunk_size`／`overlap`（未声明时为 1000／100），旧 `put` 的分块、标识和元数据保持兼容。

回执 `status=knowledge_committed` 表示同一知识权威已原子提交文档版本、完整块集、词项和不可变摄取回执。字段包括可信 Scope／namespace、command ID、后端身份、原始字节 SHA256、解析后内容摘要、首次解析／分块配置及实现摘要、块 ID 和来源定位。`locations.unit=parsed_character` 为解析后文本字符偏移；它不是原文件字节偏移。空文本允许成功提交零个块。

## 替换一个组件

无需继承框架基类。实现同步纯方法和明确 identity 即可；框架在数据库写入前冻结并校验完整返回值：

```python
from relf_agent import ChunkSpan, IngestionCoordinator, ParagraphChunker


class WholeDocumentChunker:
    identity = {"kind": "whole-document", "version": "1"}

    def split(self, parsed):
        text = parsed.document.text
        return (ChunkSpan(0, len(text), {"section": "whole"}),) if text else ()


# 选择现成段落分块器，或只替换这一层：
coordinator = IngestionCoordinator(store, chunker=ParagraphChunker(size=1000))
custom = IngestionCoordinator(store, chunker=WholeDocumentChunker())
```

自定义 Parser 实现 `parse(SourceDocument) -> ParsedDocument`，其中 Document 必须保留来源 document_id／URI，ParsedDocument 的 source_sha256 必须对应原字节。Parser 可转换正文；分块位置必须在转换后文本范围内，顺序递增，覆盖全部非空白正文，允许明确的块重叠。自定义 ChunkSpan.metadata 保存在块元数据 `_chunk` 下；文档已有 `_chunk` 时拒绝冲突。

Parser／Chunker 不做 I/O，不能返回 coroutine、generator、contextmanager 或其他惰性包装。实例、方法或 identity 在处理过程中变化会拒绝确认。新的数据库适配器实现 `IngestionKnowledgeStore` 或 `AsyncIngestionKnowledgeStore`：`ingest(scope, namespace, prepared, *, command_id)` 与 `ingestion_receipt(scope, namespace, command_id)`。`PreparedIngestion` 为完成且有界的数据；内置存储拒绝可执行的 DTO 子类，并在事务之前重新校验。仅提供旧 `KnowledgeStore.put` 的适配器不能自动获得原子摄取支持。

## 重放、更新与失败

同一 Scope／namespace／command ID 的请求身份包含源字节摘要、document_id、media_type、URI、元数据、expected_version 和 expires_at，独立于首次解析／分块配置。相同请求重提返回原回执，即使后续配置别名移动、文档更新、过期或删除；回执证明历史提交，不能证明当前文档仍存在。变更请求使用旧 command ID 会返回 `IdempotencyConflict`。重开存储须保持原后端身份；SQLite 默认身份包含路径及 chunk_size／overlap。建议通过 Coordinator 的显式 Chunker 改变新摄取策略，保留原 Store 设置；若需要自定义稳定 backend_id，应从首次摄取起固定。

更新必须提供新的 command ID 和当前 expected_version。文档写入、块、词项或回执任一阶段失败均回滚；CAS 失败不保存成功回执。SQLite 摄取必须拥有事务边界，拒绝在已有未提交事务中使用，避免把尚未提交的数据确认成成功。PostgreSQL 共享事务与文档／namespace advisory 锁，独立连接也会原子去重和限制容量。

取消或网络回复丢失时，事务可能已经提交。使用完全相同的 command ID 和请求查询／重提，恢复原回执；不要自动生成新 ID 盲目重试。Coordinator 借用 Store；宿主负责连接初始化与关闭，不拥有 Run 执行权。内存后端回执仅在进程存活期间存在，SQLite／PostgreSQL 才提供跨进程保存。

## 删除文档并找回原回执

内存、SQLite 和 PostgreSQL 知识库接受显式删除命令。指定当前文档版本和宿主
生成的 `command_id`。例如 SQLite 先从版本 1 删除，再只读查找原回执：

```python
deleted_version = store.delete(
    scope, "runbooks", "pool", expected_version=1, command_id="delete-pool-001"
)
receipt = store.deletion_receipt(scope, "runbooks", "delete-pool-001")
assert receipt.document_id == "pool" and receipt.document_version == deleted_version
```

PostgreSQL 对应方法使用 `await`，初始化时会添加回执表。删除标记、知识块和
词项的移除，以及原回执在一次事务中生效。SQLite 与 PostgreSQL 回执可跨进程
读取。内存实现的回执跟随实例。删除响应丢失时，重提同一命令及原始版本会返回
原删除版本。已存在更新版本时，重提旧命令仍返回历史版本，同时保留当前内容。
同一 Scope 和 namespace 下，同一个删除命令更换文档或预期版本会报
`IdempotencyConflict`。每个 Scope 和 namespace 可保留 4096 份删除回执，
与摄取回执独立计数。

词法检索在提交后读取最新删除状态。向量检索回读原知识权威，会过滤已经删除或
版本过时的向量命中。可[按原回执物理清理向量](hybrid-retrieval.md#重建和清理向量索引)。历史 Run 已经保存
的模型输入、产物和摄取回执仍按各自的保留契约管理。

每次成功的摄取或带命令 ID 的删除也会按原事务顺序记录一条变更。
应用可通过[知识变更游标](hybrid-retrieval.md#从知识变更续接索引)驱动独立索引进程。

## 有界输入与向量索引

默认来源最大 1MiB，解析后正文最大 1MiB 字符，单文档最多 4096 块，源／块元数据各最多 64KiB JSON 字符，展开块文本和元数据分别最多 4MiB。每 Scope／namespace 最多保留 4096 摄取回执；满容量拒绝新写入但仍允许原请求重放。没有自动 TTL、回执清理或迁移；保留去重证据的管理策略另行设计。

向量索引是独立派生数据，可显式[按摄取回执发布](hybrid-retrieval.md#按摄取回执发布向量)，也可调用 `VectorRetriever.index_document` 重建当前版本。摄取回执不表示向量已经就绪，也不宣称知识库与 Qdrant 之间存在分布式事务：

```python
# 已初始化的 index 与显式提供的 embedding；宿主拥有它们的生命周期。
from relf_agent import VectorRetriever

retriever = VectorRetriever(store, index, embedding)
await retriever.index_document(scope, "runbooks", "pool")
```

默认 HashEmbedding 是词项散列基线。查询向量命中仍回读知识权威，拒绝删除、过期、跨 Scope 和旧版本块。[远程接入](remote-data.md)说明 PostgreSQL/Qdrant 与资源所有权；HTTP 语义 Embedding、融合／重排、受管理摘要及显式记忆提炼已有实现；后台索引、PDF／其他 Office／网页连接器、源 ACL 仍待交付，见[智能数据链路设计](../architecture/viewpoints/intelligent-data-pipeline.md)。


dev51 增加显式 [HtmlDocumentParser 与 HTML 摄取模板](html-ingestion.md)，默认 TextDocumentParser／原回执格式仍保持。HTML 位置对应解析文本，pre 内保留代码换行和缩进，不自动联网或渲染 CSS。

dev52 增加显式 [DocxDocumentParser 与 DOCX 摄取模板](docx-ingestion.md)，支持正文段落、表格文本和原回执恢复，不改变文本／HTML 默认策略。

dev53 增加 [PdfDocumentParser 与可选 PDF 摄取](pdf-ingestion.md)，复用原同步解析端口和原子回执；核心无需 pypdf，显式启用 pdf extra。原默认解析仍保持。


dev54 增加[可替换 tokenizer 与 token 分块](tokenization.md)，保留原字符默认和 parsed_character 来源位置；SDK 显式选择词表和预算，重复摄取仍先返回原回执。
