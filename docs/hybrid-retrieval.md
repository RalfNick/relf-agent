# 可组合的 Embedding、混合召回与重排

当前可执行示例使用a6的`relf_agent`／`relf`入口和独立环境；下文dev版本号标记能力最初引入批次，不把原批次验收授予a6。原包入口见[名称边界](project-naming.md)。
`0.1.0.dev19` 增加显式 HTTP Embedding、可替换排名融合／重排，以及一个来源权威下的并行混合检索。默认仍可完全离线运行。D1 的原子摄取和向量索引分开；D2 不启动后台索引、付费模型、自动摘要或记忆提炼。

## 安装后使用自己的文档

静态 Workflow 可以把同一 Knowledge 组件注册为显式的[受管理检索节点](managed-async-nodes.md#直接使用-knowledge-检索节点)，将原引用作为结果绑定给后继节点。

将 `RELF_WHEEL` 指向支持查询切流、索引退役和读取进程就绪保护的候选 wheel，例如 `0.1.0a8+alignment.20261204.55`。

```sh
python -m pip install "$RELF_WHEEL"
relf init my-hybrid-agent --template hybrid
cd my-hybrid-agent
python -m agent_app ingest /absolute/path/runbook.md --document-id runbook --command-id ingest-first --expected-version 0
python -m agent_app index --ingestion-command-id ingest-first
python -m agent_app query --query 'pool timeout' --command-id answer-first
```

第十六种包内模板使用 SQLite 知识权威、SQLite 向量索引、词项散列 HashEmbedding、词法召回、RRF 和保序重排。初始语料为空，没有内置业务文档或模型密钥。离线 Provider 复制证据并引用文档 ID／版本／URI；`grounded` 表示存在引用证据，不代表语义相关性或业务回答已经被验证。HashEmbedding 和 TokenOverlapReranker 都是词法基线。

默认执行库 `.ralf/runs.sqlite`、知识库 `.knowledge.sqlite` 后缀、向量库 `.vectors.sqlite` 后缀。摄取回执只确认知识提交；按摄取回执执行 `index` 返回 `published` 或 `already_indexed`。按文档 ID 重建仍返回 `index_call_completed`。部分失败可重试，源修改后用新的摄取回执发布。向量命中始终回读现存来源，旧版本、删除、过期和跨 Scope 数据无法作为有效证据。

2026-11-09 后续维护补齐异步跨 TTL 的返回边界：向量检索读取较晚来源时，较早选中片段可能已经过期；此时最终返回及公共结果校验会明确拒绝，不能将过期片段交为有效引用。校验只检查已有结果中的 TTL，不增加来源调用或自动刷新，`expires_at <= 当前时间` 即失效。尚未过期／永久项保持，未被返回预算选中的项不额外触发向量返回拒绝；来源有效后由调用方显式发起新查询。正常 Engine 后续来源 validate 继续保留，原复现不证明模型实际采用了过期内容。

准确私有候选 `0.1.0a8+guards.34d5fe53e3fe66ef` 的源码／目录外安装同603项通过，包含上述跨期及自定义Retriever采纳边界；独立运行依赖10条、sdist464产品一致检查也通过。同一冻结输入完整离线15718通过／913条件跳过、零失败／错误，共16631项，JUnit2347.255秒，不以旧包或定向成绩代签。原制品及推荐组合不变，范围、安装夹具原失败和精确制品见[本轮维护](../architecture/reviews/2026-11-09-framework-maintenance.md)与[当前交付](current-delivery.md)。返回后的撤回、版本变化和过期仍需原 validate 协议复核，不是长期有效或跨库原子快照保证，也不新增真实语义质量资格。

查询可加 `--submit-only`，再通过原工厂恢复：

```sh
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine resume RUN_ID
```

保留原代码、Profile、模型配置和数据库用于恢复；更换 Embedding 模型／配置应选择新索引与新 Profile 版本，再显式重建。

## SDK：逐层组合

```python
from relf_agent import (
    HashEmbeddingProvider,
    HybridRetriever,
    LexicalRetriever,
    RRFFusion,
    TokenOverlapReranker,
    VectorRetriever,
)

vector = VectorRetriever(store, index, HashEmbeddingProvider(dimensions=index.dimensions))
retriever = HybridRetriever(
    store,
    {"lexical": LexicalRetriever(store), "vector": vector},
    fusion=RRFFusion(rank_constant=60),
    reranker=TokenOverlapReranker(),
    branch_limit=10,
    candidate_limit=32,
    max_candidate_chars=64000,
)
# 索引为明确、独立的调用：
await vector.index_document(scope, "docs", "runbook")
result = await retriever.retrieve(scope, "docs", query)
print(result.mode, result.items)
```

每层都可独立替换，不要求继承框架类：

| 端口 | 契约 | 默认与替换 |
| --- | --- | --- |
| EmbeddingProvider | async embed(list[str]) → 按输入顺序的有限向量 | 离线 HashEmbedding；显式 OpenAIEmbeddingProvider；其他协议可自定义 |
| EmbeddingCacheStore | get(key)／put(key, vector)，支持同步或异步 | 默认关闭，显式选择内存或 SQLite，可注入自定义实现 |
| KnowledgeRetriever | retrieve／validate | 词法、权威回读的向量、Hybrid；来源 Store 独立替换 |
| RankFusion | 同步 fuse(分支→有序候选 ID, limit) → FusionRank 序列 | RRFFusion；自定义评分与次序，不改写候选正文 |
| Reranker／AsyncReranker | rerank(query, 候选快照, limit) → 已有候选 ID 子集／次序 | 保序、词项重排、分散文档来源；显式异步／模型实现 |

RRF 采用一基排名的倒数融合，避免直接相加不同后端未经标定的原始分数；同分按块 ID 稳定排序，可配置正权重。[RRF 原理参考](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/reciprocal-rank-fusion)

候选源经同一 Store 校验，融合和重排只能提出 ID／排名；框架采用原候选正文与来源。返回 coroutine／generator／contextmanager 等与声明模式不符的惰性对象、重复／未知 ID、错误 Scope 或超限结果会明确拒绝。分支、方法、配置与组件身份在操作期间固定。重排结果立即冻结；融合计算后、外部重排前及重排后的等待完成后复核当前来源，避免已过期证据继续派发。

### 让不同文档优先进入结果

同一文档切成多个片段后，相似的前几条可能占满结果。SDK 给
`HybridRetriever` 传入 `reranker=DocumentDiversityReranker()`，或在现有
Hybrid Knowledge 的 Profile 配置中显式设置以下字段。

```toml
[profiles.components.knowledge.config]
reranker = "document-diversity"
```

该策略先保留各文档排名最高的片段，再按原顺序补充剩余片段。模型继续接收
原文本、来源版本和摘要，字数预算继续适用。默认沿用 `preserve-order`。
已有 Run 恢复时使用原 Profile；试验其他切块尺寸时使用新知识库和索引。
如果常见问题需要同一文档的多段证据，请用这类任务一并验证排序。

## 按摄取回执发布向量

已有摄取命令可通过 SDK 或 `hybrid` starter 发布对应的文档版本：

```python
publication = await retriever.index_ingested_document(scope, "runbooks", "ingest-first")
print(publication.status, publication.document_version)
```

发布前从原知识库读取回执，校验 Scope、namespace、文档版本和原块列表。索引
已有全部相符的点时，返回 `already_indexed`，无需再调用 Embedding。缺失或
内容摘要不符时重新发布，并在确认全部点的元数据后返回 `published`。
旧摄取版本已被替换、删除或过期时，使用该命令会报错。要发布新的版本，请传入
该版本自己的摄取命令。手动重建当前文档仍可用 `index --document-id runbook`。

内存、SQLite、Qdrant 和 pgvector 提供验证端口。自定义向量索引可实现
`VerifiableVectorIndex.contains_sources`，每次核对最多 128 个
`VectorSource`，只比较原块 ID、文档 ID、版本和文本摘要。Qdrant 只读取点的
载荷。已有完整索引时可恢复发布回执；仅写入部分点时，显式重试可能重新执行
Embedding。发布与清理分步进行，凭据和底层向量值仍由原索引管理。
[Qdrant 点读取](https://api.qdrant.tech/api-reference/points/get-points)

## 从知识变更续接索引

内存、SQLite 和 PostgreSQL 会在摄取或带 `command_id` 的删除事务中一起保存
变更顺序和原命令引用。只有提交成功的变更才会出现在 `knowledge_changes`
中。重复提交原命令时会返回原回执，变更顺序保持原样。

使用同一知识库、Scope、namespace 和索引组合分页处理：

```python
page = await retriever.reconcile_knowledge_changes(
    scope, "runbooks", after=last_saved_sequence, limit=32,
)
save_checkpoint(page.next_sequence)
```

`next_sequence` 是已处理页的最后位置。应用应在整页成功后保存位置，并为每种
索引组合维护自己的游标。索引应用包括发布有效摄取版本、确认已完整发布的向量、
跳过已失效的摄取版本以及按原删除回执清理。页中途失败时，从旧游标重跑即可；
已确认完整的向量会复用。应用可以用自己的调度器定时拉取，单页最多 128 条。

`hybrid` starter 可直接执行 `python -m agent_app reconcile-index --after 0`。
升级旧数据库时，变更记录从新事务开始。此前的摄取回执仍可用
`index --ingestion-command-id` 处理。旧式直接 `put` 和无命令 ID 的删除
继续走原接口。变更读取只包含命令和文档引用；Run、访问审批和历史知识证据
继续由各自的原权威管理。

### 让知识库保存索引位置

内存、SQLite 与 PostgreSQL 都能保存具名消费位置。为每个索引组合指定名称，
应用可定时调用同一入口：

```python
page = await retriever.advance_knowledge_index(
    scope, "runbooks", consumer="primary", limit=32,
)
```

`hybrid` starter 的对应命令是
`python -m agent_app reconcile-index --consumer primary`。用
`knowledge_index_position` 读取当前的位置，首次调用时会绑定配置并从 0 开始。
SQLite 和 PostgreSQL 的位置可跨进程恢复，内存位置跟随实例。

内置知识库使用可续租的 30 秒所有权，整页应用后由当前持有者原子提交位置。
其他 Worker 收到 `coordinator_busy` 后可稍后再试。进程退出后，接替者在
租约到期时从已保存位置继续。失去所有权的 Worker 无法移动游标；接替者会
复用已经完成的向量。用 `lease_seconds` 或 CLI 的 `--lease-seconds` 可配置
租期。两端运行支持租约的版本时，共同遵守这一提交协议。

租约期间发生进程挂起、请求丢失或供应商调用超出可控生命周期，历史请求仍可能
在外部完成。这些窗口可能产生额外 Embedding 调用。更换 Embedding 或索引
目的地时使用新的消费名称。原手动 `--after` 路径仍可独立使用。

自定义知识库可实现 `knowledge_index_checkpoint(scope, namespace, consumer,
binding, *, advance=None)`。首次绑定返回 0；收到 `advance=(旧位置, 新位置)`
时原子校验并前进。提供了 `knowledge_index_lease` 的知识库还可参与领取、
续租、提交和释放。自定义索引可通过公开身份提供稳定的 JSON 目标描述。

### 持续更新索引

应用可以在独立进程运行 `hybrid` starter 的索引 Worker，同时继续摄取和查询。

```sh
python -m agent_app watch-index --consumer primary
```

在 POSIX 上，Ctrl-C 或 SIGTERM 会让当前页完成后退出，并输出最终状态与已确认位置。
重启时沿用原消费名称和索引配置。命令只打开知识与向量数据库，应用可继续打开
自己的执行数据库。

生产程序也可以直接运行 SDK Worker。知识库需实现变更读取、检查点和租约端口。
宿主持有 Retriever 及其客户端，并提供停止信号。

```python
from relf_agent import KnowledgeIndexWorker

worker = KnowledgeIndexWorker(retriever, scope, "runbooks", consumer="primary")
report = await worker.run(stop_event=shutdown_event)
```

默认每页 32 条。处理完整页后立即读取下一页，空闲或租约被占用时每秒检查一次。
单页的异步等待期限默认 60 秒，租约默认 30 秒并在处理期间续租。暂时的后端错误、
供应商未接受请求及单页超时最多额外重试 3 次。轮询、期限、租约与重试额度
均可配置，退避上限 30 秒。租约冲突独立等待，无需占用故障重试额度。

`worker.status` 提供当前状态、最近一次确认的位置、连续失败次数与错误码。
`stop_event.set()` 会唤醒空闲等待并保留已接纳的当前页。取消宿主任务会中断
该页并传递取消结果，由原租约清理或到期后允许接管。宿主在 Worker 退出后关闭
所持有的资源。单页期限依赖底层客户端配合取消，应同时保留客户端自身的 I/O 期限。

### 按已确认位置保留变更日志

长时间运行的应用可以由宿主按 Scope 和 namespace 显式调用
`compact_knowledge_changes`。SQLite 和内存直接返回结果，PostgreSQL 需要
`await`。

```python
progress = await store.compact_knowledge_changes(
    scope, "runbooks", through=last_sequence_eligible_for_cleanup, limit=128,
)
```

每次最多清理 `limit` 条，`through` 给出宿主允许清理的最大序号。清理还受到
最慢的具名消费者位置限制，并保留最新一条记录用来延续下一次序号。没有登记的
消费者时本次清理为零。摄取与删除回执继续支持原命令重试。

`progress.retained_after` 是当前最早可用的排他游标。比它更旧的分页游标会
收到 `KnowledgeCursorExpired`，异常也提供该位置。持续 Worker 沿原名称恢复。
首次清理前应登记此命名空间的所有长期消费者，并让手动读者保存所需历史。
日志截断后，为新索引使用下面的基线重建入口，再启动持续 Worker。
清理在宿主显式调用时发生。部署应在启用前将读取程序升级到支持保留边界的版本。

### 为新索引重建基线

为新索引创建独立的向量目标、`VectorRetriever` 和具名消费者。原业务继续使用
旧索引。内存、SQLite、PostgreSQL 知识库支持基线分页，目标需支持版本清理和
向量来源验证。PostgreSQL 升级后先初始化知识库 schema，并让同一命名空间的
写入程序升级到支持基线契约的版本。

```python
while True:
    progress = await replacement.bootstrap_knowledge_index(
        scope, "runbooks", consumer="replacement", limit=32,
    )
    if progress.complete:
        break

page = await replacement.advance_knowledge_index(
    scope, "runbooks", consumer="replacement", limit=32,
)
```

首次调用在同一知识库固定已提交变更的位置 `feed_after` 和文档扫描上界。
每次调用凭原租约处理有界文档页，并在验证向量来源后保存 `last_document`。
重新打开原知识库与目标后，用同一名称和配置重试即可。若上次写入完成后响应
丢失，重试会核对已有向量，然后继续提交该页。

扫描期间，使用 `IngestionCoordinator` 和带 `command_id` 的删除继续写入。
它们的新变更都保留在已固定位置之后。处于重建中的命名空间会拒绝无回执的直接
写入，旧索引继续使用已登记的消费位置。若文档在一个页的发布期间变动，可重试该页。

`complete` 表示基线文档扫描完成。随后沿同一名称继续调用 `advance_knowledge_index`
或启动 `KnowledgeIndexWorker`，追到业务需要的已确认变更位置后，由宿主切换查询流量。
选择目标时使用新的空索引或此基线已绑定的原目标。

### 查看或中止基线重建

使用原向量目标查询进度，或永久中止尚未完成的重建。进程取消会保留进度，稍后可重试。
显式中止则保存终态回执，并让新版清理程序释放该消费者的日志保留约束。

```python
state = await replacement.knowledge_index_bootstrap_status(
    scope, "runbooks", consumer="replacement",
)
receipt = await replacement.abort_knowledge_index_bootstrap(
    scope, "runbooks", consumer="replacement",
)
```

状态查询可以返回扫描进度、`KnowledgeIndexBootstrapAbort` 回执，或未登记时的
`None`。租约仍有效时，中止返回 `CoordinatorBusy`。已完成并交给增量消费的基线
继续由原消费者运行。重复中止同一目标返回原回执。

中止记录会保留原暂存目标的绑定。原名称和新名称都无法通过新版具名消费者接管此目标。
目标中已写入的向量留待宿主清理；过期进程的远端写入也可能随后到达该目标。
重新重建时创建新目标和新消费者。部署时需将同一知识库的重建与清理程序升级到
支持中止的版本，并让 PostgreSQL 初始化新增状态表。

### 让查询按持久路由切换索引

使用 `routable=True` 开始新基线。启用后，同一命名空间通过带回执的摄取和删除
维持完整变更流，已完成的索引可以持续追增量。先升级写入方并初始化数据库，再向
所有查询进程部署包含新旧目标的目录。

```python
from relf_agent import RoutedVectorRetriever

router = RoutedVectorRetriever(
    knowledge, {"blue": blue, "green": green}, route="runbooks",
)
current = await router.current_route(scope, "runbooks")
receipt = await router.promote(
    scope, "runbooks", consumer="green",
    expected_revision=current.revision if current else 0,
    command_id="rollout-2026-12",
)
result = await router.retrieve(scope, "runbooks", query)
```

`promote` 在同一个知识库事务中检查基线已完成、具名消费位置追平当时的源日志、
路由版本符合预期，然后写入新版本及回执。落后时返回 `KnowledgeIndexNotCaughtUp`，
候选继续追增量后可重试。并发修改返回 `IdempotencyConflict`。原命令和原参数重试
会返回原回执，并可在相同入口用已追平的旧目标回滚。

`RoutedVectorRetriever` 每次检索读取一次已提交的路由，并以选中的目标完成该次
查询。稍后的引用校验仍以原知识源为准。查询目录缺少选中的目标或固定绑定不符
时会明确报错。路由事务之后的文档变更继续由索引 Worker 处理，部署系统负责
目录更新和向量库物理清理。

### 确认各读取进程具备候选目录

需要协调多进程切流时，为路由声明一组稳定的读取槽位。先升级该路由的读取与
控制进程，并初始化 PostgreSQL 状态表。新路由可以在首次切流前声明槽位；
为已有路由启用保护前，各槽位需先用兼容当前目标的目录取得租约。

控制进程调用：

```python
await router.configure_readers(scope, "runbooks", readers=["east", "west"])
```

各读取进程设置各自的 `reader_id`，按宿主生命周期启动目录租约：

```python
async with router.reader(scope, "runbooks", reader_id="east") as reader:
    # 在整个服务生命周期内持有 reader，可借给 KnowledgeContext。
    result = await reader.retrieve(scope, "runbooks", query)
```

同一槽位同时只能有一个有效租约。上下文会续租，退出时按原令牌释放。
候选切换要求每个声明槽位都持有有效租约，且目录包含候选的确切绑定。
否则返回 `KnowledgeIndexReadersNotReady`，其中的 `readers` 给出待处理槽位。
同一命令的原回执继续可查。

更新目录时，先在各进程配置中加入候选目标，再依次替换旧读取会话。
有保护的路由要求通过 `reader` 接入新查询。旧令牌失效时，已接入的查询可以
完成。槽位名单当前在该路由上固定；宿主负责部署目录、为各进程分配槽位和
安排物理清理。

### 退役已经下线的索引目标

需要保留回滚能力时，让旧消费者继续追增量。准备永久退役时，先把同一
命名空间中仍指向该目标的路由移开，再以读到的路由版本提交命令。PostgreSQL
升级后需初始化新增状态表，并升级执行索引维护的进程。

```python
active = await router.current_route(scope, "runbooks")
receipt = await router.retire(
    scope, "runbooks", consumer="blue",
    expected_revision=active.revision, command_id="retire-blue",
)
stored = await router.retirement(scope, "runbooks", consumer="blue")
```

退役与切流使用同一知识库事务锁。满足路由条件且原租约释放或到期后，
系统封存旧绑定、记录退役回执，并从日志保留计算中排除该消费者。
重复提交原命令返回原回执，原有切换历史和命令回执仍可重放。
`KnowledgeIndexWorker` 观察到退役后以 `retired` 状态退出。
读取退役回执只需当前目录和旧消费者名。

向量数据继续保留，正在进行的查询仍可返回原目标的有效结果。
宿主需确认相关读者、索引进程和外部请求已退出，再安排物理清理。若之后
需要恢复旧配置，使用新的向量目标和消费者重建，再按原切流条件接管。

## 重建和清理向量索引

内存、SQLite、Qdrant 和 pgvector 的 `VectorRetriever.index_document` 先发布
当前知识版本的向量，再清理同一文档的旧版本。知识源在写入期间变化时，该调用
清理自己发布的旧版本并报错。清理边界始终固定，已经发布的更高版本会保留。
例如文档删除后，可根据原删除回执反复清理残留向量：

```python
# SQLite Store。PostgreSQL Store 使用 await store.delete(...)。
store.delete(scope, "runbooks", "pool", expected_version=1, command_id="delete-pool-001")
receipt = await retriever.purge_deleted_document(scope, "runbooks", "delete-pool-001")
```

每次只清理当前 Scope、知识 namespace、Embedding 组合和原文档 ID 下，
低于删除版本的点。更换 Embedding 组合后，每条需要清理的索引使用它自己的
`VectorRetriever`。如果清理请求的响应丢失，可以用同一命令再调用。
索引写入和清理分两步提交，检索仍回读知识权威核对版本。部分失败后的重建可能
再次调用 Embedding，物理清理则只使用原回执及索引。

自定义向量索引可实现 `VersionedVectorIndex.prune_document(..., through_version=...)`，
按包含上界清理文档版本。自定义知识库须为各版本的块提供独立 ID。只实现原
`VectorIndex` 的适配器继续使用原重建路径。Qdrant 用整数版本字段表达范围，
上界须在可精确表示的整数范围内。
[Qdrant 按条件删除](https://api.qdrant.tech/api-reference/points/delete-points)

## 对照本地语义检索

从源码目录运行以下命令。第一步使用已校验的本地 MiniLM 资产生成同一批查询和
文档向量，之后各框架读取同一个向量文件。对照按相同的 `manuals` 文档集合计算
Recall@1、@3 和 @8，各环境可分别安装对应框架的依赖。

```bash
/ABS/semantic/bin/python -m evals.semantic_retrieval_comparison embed \
  --cases evals/rag-cases.json \
  --cases evals/semantic-retrieval-distractors.json \
  --model-directory /ABS/paraphrase-multilingual-MiniLM-L12-v2 \
  --output /ABS/retrieval-vectors.json

/ABS/semantic/bin/python -m evals.semantic_retrieval_comparison rank \
  --backend relf --vectors /ABS/retrieval-vectors.json --output /ABS/relf-rank.json
/ABS/langchain/bin/python -m evals.semantic_retrieval_comparison rank \
  --backend langchain --vectors /ABS/retrieval-vectors.json --output /ABS/langchain-rank.json
/ABS/agentscope/bin/python -m evals.semantic_retrieval_comparison rank \
  --backend agentscope --vectors /ABS/retrieval-vectors.json --output /ABS/agentscope-rank.json
```

LangChain 路径使用 `InMemoryVectorStore` 和 NumPy。AgentScope 路径使用
`QdrantStore` 与 `qdrant-client` 的进程内模式。[Qdrant 客户端说明](https://pypi.org/project/qdrant-client/1.20.0/)

第十二版诊断 SDK 的三方向量排序在九个查询上逐项一致。原混合检索在四种
跨语言干扰任务的八次试验中展示了四次正确来源。使用同一索引核对
`RRFFusion(rank_constant=1)` 后，展示了八次正确来源。这组数据可用于
定位融合排序造成的遗漏，部署前应在自己的独立语料上验证参数。
[验收记录](../architecture/reviews/2026-12-03-integrated-alignment.md#第十二版真实语义嵌入复验)

在同一轮端到端评测中，只改变 RRF 参数即可对照模型实际看到的来源、引用和
重连结果。先运行默认组，然后追加 `--fusion-json '{"rank_constant":1}'`
运行对照组。每组分别指定新 `--evidence-dir` 和 `--report`。

```bash
python -m relf_agent.semantic_rag_reference --offline --typed-answers \
  --model-directory /ABS/paraphrase-multilingual-MiniLM-L12-v2 \
  --cases evals/semantic-retrieval-distractors.json \
  --repeats 2 --max-cases 4 --max-calls 8 \
  --evidence-dir /ABS/default-evidence --report /ABS/default-report.json
```

## 独立人工标注语料复验

`evals.nomiracl_retrieval` 在 NoMIRACL 的原标注候选内比较词法、向量和两组
RRF。准备 `chinese`、`english`、`japanese`、`spanish` 四个目录，每个目录
保留上游的 `corpus.jsonl.gz`、`topics/dev.relevant.tsv` 和
`qrels/dev.relevant.tsv`。[固定数据版本](https://huggingface.co/datasets/miracl/nomiracl/tree/ecd08778d0426a5ca28ac99763b0c9ddc2c78e68/data) · [论文](https://aclanthology.org/2024.findings-emnlp.730/)

```bash
python -m evals.nomiracl_retrieval \
  --source /ABS/nomiracl/data \
  --model-directory /ABS/paraphrase-multilingual-MiniLM-L12-v2 \
  --output /ABS/new-nomiracl-evidence
```

每种语言按查询 ID 的哈希选 20 个候选齐全的混合判断问题。所有配置共享同一批
文档和本地嵌入，报告同时给出 Recall@1、@3、@8 及逐语种结果。输出的
`vectors.json` 可交给上文的两套向量对照环境，`selection.json` 保存语料哈希和
入选 ID。这个实验衡量已标注文段内的召回，并保留完整明细用于复核。

## 显式 HTTP Embedding

```python
from relf_agent import OpenAIEmbeddingProvider

async with OpenAIEmbeddingProvider(
    model="YOUR_EMBEDDING_MODEL",
    base_url="https://YOUR_ENDPOINT/v1",
    api_key="YOUR_EXPLICIT_KEY",
    dimensions=1536,
) as embedding:
    report = await embedding.embed_result(["connection pool exhausted"])
    print(report.vectors, report.usage, report.batches)
```

适配器实现 `/embeddings` 的 float 协议：显式 model 与 input，通过返回的 index 恢复顺序，拒绝缺项、重复索引、错误模型、维度、布尔／非有限／零向量及错误完成。`send_dimensions=True` 才发送可选 dimensions 字段；是否支持这一参数由所选模型决定。[协议依据](https://developers.openai.com/api/reference/resources/embeddings/methods/create)

提供模型、端点、维度与凭据；SDK 不读取默认宿主密钥。显式选择无认证本地端点时可 `api_key=None`。默认客户端首次请求时创建并由 Provider 关闭；传入 httpx.AsyncClient 则借用，不关闭宿主客户端。Provider 固定事件循环，活动请求期间拒绝关闭；取消等待真正的 HTTP 操作退出，关闭失败保留重试句柄并拒绝继续使用。连接／响应错误不记录远端正文、密钥或输入。没有隐式重试、重定向或模型下载。

请求在第一批发送前完成全部输入校验；空列表不产生请求。绝对上限为 4096 个输入、单文本 32768 字符、总文本 4MiB 字符、总向量标量 4000000。默认 batch_size=32（最多 256），每批最多 262144 字符、解码响应最多 8MiB，timeout 默认 60 秒且不超过 300。可调小这些界限。字符数不等于供应商 token 限额，使用者仍需按实际模型约束分块。

`embed` 保持旧向量列表接口；`embed_result` 额外返回不可变 EmbeddingResponse，按请求记录供应商 prompt_tokens／total_tokens，缺失时为 null。费用未估算；embedding／外部重排不计入已有 synthetic execution credits。部分批次失败或取消前可能已产生供应商费用，不能依据本地未返回结果推断零费用。

国内外提供相同 float/index 协议的端点可显式配置；型号兼容、维度与线上语义质量需逐端点验证。本轮本地 HTTP fixture 使用散列向量，只证明协议与生命周期；未调用真实语义模型。

## 声明式装配

新增三个名字，原声明保持：`sqlite-hybrid` 为同步离线默认，`sqlite-hybrid-http` 为显式异步 HTTP，`postgres-qdrant-hybrid` 为异步远程默认／HTTP。示例：

```python
from relf_agent import RuntimeBuilder, RuntimeProfile

profile = RuntimeProfile(
    "my-hybrid",
    "1",
    {"default": {"adapter": "offline-echo"}},
    components={
        "knowledge": {
            "adapter": "sqlite-hybrid",
            "config": {
                "namespace": "docs",
                "path": "knowledge.sqlite",
                "index_path": "vectors.sqlite",
                "reranker": "token-overlap",
                "embedding": {"type": "hash", "config": {"dimensions": 128}},
                "fusion": {"rank_constant": 60, "weights": {"lexical": 1, "vector": 1}},
            },
        }
    },
)
runtime = RuntimeBuilder(base_dir=APPLICATION_DIR).build(profile, RUN_DB)
```

HTTP 声明为 `embedding.type='openai'`，config 明确 model／dimensions／base_url 和 `api_key_env`；不接受内联密钥。无认证端点需显式 `anonymous=True`。HTTP／远程使用 `await RuntimeBuilder(...).abuild(...)` 并 `await runtime.aclose()`，不能通过同步 ProfiledEngine／CLI 偷渡异步资源。装配不请求 Embedding 或索引，但可按显式 initialize 初始化远程表／collection。未知字段、权重分支、维度冲突和缺少环境引用在执行库／远程连接分配前拒绝。

PostgreSQL/Qdrant 额外声明 dsn_env、backend_id、url_env、index_backend_id、collection 与显式 initialize。连接与配置参考[远程接入](remote-data.md)和[异步装配](async-assembly.md)。只选择新 Profile／保留旧版本即可切换，运行中替换组件不能改变已接受任务的恢复配置。

也可选 `postgres-pgvector-hybrid`，让知识和派生向量共用一个带 pgvector 的 PostgreSQL 数据库。保留相同的 Embedding、融合、来源回读与缓存契约。[pgvector 配置](remote-data.md#在-postgresql-中使用-pgvector-混合检索)

## 缓存重复查询的向量

在混合检索 Profile 的 `components.knowledge.config` 加入以下配置，即可为向量分支开启精确查询缓存。使用 `type = "memory"` 时省略 `path`。两种后端的默认 TTL 为 300 秒，默认容量为 128 条。

```toml
[components.knowledge.config.query_embedding_cache]
type = "sqlite"
path = "embedding-cache.sqlite"
ttl_seconds = 300
max_entries = 128
```

配置适用于 `sqlite-hybrid`、`sqlite-hybrid-http`、`sqlite-hybrid-rerank-http`、`postgres-qdrant-hybrid` 和 `postgres-pgvector-hybrid`。SQLite 路径相对装配目录，省略时使用装配的数据库路径加 `.embeddings.sqlite` 后缀，由装配负责关闭。使用独立缓存文件，按向量数据的敏感度设置文件访问权限。TTL 支持 1–86400 秒，容量支持 1–10000 条。访问时到期即未命中，写入时执行容量淘汰。容量按条目计，SQLite 文件大小需由部署方管理。

SDK 可直接传入 `VectorRetriever(store, index, embedding, query_embedding_cache=InMemoryEmbeddingCache())`。自定义 `EmbeddingCacheStore` 提供稳定的 JSON `identity`、`get(key)` 和 `put(key, vector)`，并负责 TTL、容量及客户端关闭。键包含可信 workspace／principal、知识 namespace、Embedding 身份／维度、缓存配置和精确查询文本的摘要。SQLite 记录保存摘要与向量。版本化自定义 Embedding 的 `identity`，让模型变更产生新的键。

启用缓存时使用新 Profile 版本。既有索引可继续使用，文档摄取维持原流程。缓存命中只复用查询向量，候选排名、来源回读、版本和过期校验每次执行。未命中、无效向量或缓存 I/O 失败会回到原 Embedding 调用，取消和组件身份漂移仍按原契约处理。SQLite 重开可复用未过期向量，Temporal 已确认的上下文仍从原 History 恢复。

## 容量、失败与边界

Hybrid 支持 1–8 个命名分支；每分支不超过 256 候选，总候选不超过 256，配置要求 branch_limit × 分支数 ≤ candidate_limit；候选 JSON 总预算最多 1MiB（默认 64000），查询最多 32768 字符。最终返回仍服从调用方 limit／max_chars。并行分支采用结构化任务，失败／取消会等待其他分支退出，组件借用生命周期由宿主管理；插件内部创建的线程／远程请求须由插件负责真实退出。

默认 `failure_policy='strict'`：任一失败即拒绝。显式 `degrade` 只允许 ProviderError／MemoryBackendError 的召回分支失败，结果 mode 包含缺失名字，例如 `hybrid:rrf:degraded:vector`；全部分支失败仍拒绝。错误 Schema／重复候选／来源冲突／越界／Scope／固定身份／来源权威失败始终拒绝。默认 KnowledgeContext 保留引用格式，调用方可通过 retriever.retrieve 的 mode 观察降级；它不是企业检索诊断平台。

本轮增加协议与组合能力，不证明语义召回、答案／引用正确性或同等模型下优于其他框架。D3 token 上下文、大结果卸载、摘要／长期记忆提炼，D4 真实质量与外部采用，仍见[智能数据设计](../architecture/viewpoints/intelligent-data-pipeline.md)。
