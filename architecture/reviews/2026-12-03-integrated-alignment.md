# 框架对齐开发快照的合并验收

本轮以开发工作区 `0a8979e` 及其未提交的编排、会话、模型、工具和服务增量为输入。
全量源码回归使用按文件冻结的 2,960 项输入。诊断制品和本机验收证据保存在
`dist/framework-integrated-local/`。

原快照的整轮回归自然结束，共 17,117 项通过、1,358 项按条件跳过、
160 项失败，记录保存在 `source.log` 和 `source.xml`。后续复验保留原用例
与超时。修复后的整轮结果单独记录。

## 发现与修复

- 原诊断 sdist 随包提供了默认链路验收测试，却漏装了
  `tools/evaluate_default_chains.py`，解包运行出现 `FileNotFoundError`。
  比较程序和它们的依赖声明也未随包提供。更新 `MANIFEST.in` 后，从修订
  sdist 核对了 73 份评测输入，运行打包和默认链路验收共 27 项通过。
- 全量源码运行发现三项 Codex 本地容量用例在测试准备阶段失败。夹具试图
  在生成的 peer 源码中匹配已经改动的输出分支，导致用例在提交 Run 前
  退出。改为让测试直接在原 peer 的 `turn/start` 分支设置文件屏障。
  原 8 秒屏障和 10 秒恢复边界保留，仍检查实际 peer 已退出、原 Action
  和 attempts 未重复、取消期间容量仍由原调用持有。容量、原生 Runner
  和传输相邻用例共 34 项通过。
- Facts 索引崩溃恢复在全量轮有三项未在 5 秒内到达原崩溃点或终态，
  独立复跑原夹具有两项失败。原夹具对进程中的所有 Python 帧逐行跟踪。
  限缩为被验证的原方法，并只在嵌入窗口跟踪行事件后，原六个真实进程
  窗口全部通过。5 秒等待、进程退出码、原回执和预算断言均沿用原条件。
- Local 交互 starter 在业务回执自动查询期间可能提前打印 `running`。
  控制等待现在会等待实际核验完成或进入需要人工证据的停点。
  `pending()` 仍能读到原未知效果。新回归保留业务写入后退出，
  并用受控的较慢查询触发该窗口。
- Local 消息压缩允许正常的列表更新时间戳，沿原事务更新索引元数据，
  保留原 Action、效果、预算、事件和回执。未知扩展、未结算和活跃操作
  仍按原条件拒绝压缩。

## 修订诊断包

| 制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.2-py3-none-any.whl` | `58b7b5e391473cd8e8aff0c7646a22ed399f29ae6d9f4c6f25856bcf9493dc91` |
| `relf_agent-0.1.0a8+alignment.20261203.2.tar.gz` | `db08ea7785b324203f313903ca8b0e254ef36a60c4c84b8ad97ddf6f427c0c7b` |

修订 sdist 重建的 wheel 字节与上表一致。源码、wheel 与隔离安装之间
核对了 582 个产品文件，唯一版本覆盖位于 `__version__`。包冻结后
另行验证上述 Codex 和 Facts 测试夹具修复。

隔离安装的 MCP、Session 恢复、编排、Team、模型路由、A2A 和 Temporal
部署状态回归共 354 项通过、28 项按服务条件跳过。仅安装运行依赖的环境
完成 starter 提交、审批、恢复及重复请求核对，独立进程共写入一笔业务效果。

同一个 wheel 在本机真实 Redis 7.4.12、PostgreSQL 16.16 和 Qdrant 1.19.2
的数据组通过 287 项，14 项按服务条件跳过。隔离测试目录最初缺少 A2A 安装
夹具重建 wheel 所需的源码，2 项准备出错。改用同一 sdist 提供构建输入，
运行代码仍来自已安装的 wheel，原错误日志保留。另用 Temporal Server 1.32.0
和 PostgreSQL 验证 21 项 MCP 恢复，7 个原效果键各有一笔业务写入，回执均已采纳。
本机测试服务均已停止。

Temporal SDK 1.35.0 和 1.37.0 分别回放同一组 59 份 History，哈希、事件数
与 Workflow 类型逐项一致。集合包含原 Ubuntu 定位归档的 49 份 History、9 份
MCP 内容及效果 History，以及 1 份 MCP 原调用进度 History。

## 同一制品的对照

从修订 sdist 解压目录运行既有确定性任务，使用同一个 RELF wheel。

| 对照版本 | 任务 | 通过 |
| --- | --- | --- |
| LangGraph 1.2.24，SQLite Checkpointer 3.1.3 | 审批、业务提交后退出及回执恢复 | 27/27 |
| AgentScope 源码 2.0.10dev | 相同审批与业务台账，直接重放和查询策略 | 27/27 |
| AutoGen AgentChat 0.7.5 | 团队轮转、模型选人和跨进程续接 | 18/18 |
| OpenAI Agents SDK 0.26.1 | 专家启动与业务写入两层审批 | 18/18 |

结果只覆盖固定离线任务。真实模型质量、外部采用、Ubuntu 固定门禁与
跨宿主生产验收继续按各自证据判断。公开推荐候选与历史制品沿用原记录。

## 全量回归后的修复

`0.1.0a8+alignment.20261203.3` 包含两处 Local 产品修复。隔离安装回归
通过 143 项、4 项按实际服务条件跳过，四个框架的同包对照再次通过 90 项。

Temporal 回归中，共享部署夹具缺原请求、原只读执行夹具缺状态和请求，
父流程夹具缺图类型，直接实例化 Workflow 的测试缺固定 SDK 时钟。
补齐这些显式夹具字段后，继续核对旧 Worker 停止、原生 RPC 诊断、
拓扑验证和历史制品门槛。原失败复跑第一轮保留 21 项失败，
剩余修复后 Temporal SDK 1.35.0 和 1.37.0 的同一选择集各通过 160/160 项。

图检查点的启动读取使用现有的原来源验证，注册时接入 Worker 的实际调用
所有权。首次真实服务用例给无 Scope 的旧直连模型路径启用了全部 Activity
所有权，模型调用失败。保留直连场景，另用携带 Scope 的会话协议验证
托管路径。原失败记录保留。

`0.1.0a8+alignment.20261203.4` 包含上述 Worker 所有权修复。源码、
wheel 与隔离安装的 582 个产品文件逐字节一致，从 sdist 重建的
wheel 也逐字节一致。

| 制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.4-py3-none-any.whl` | `59b886bd9f209f9927cb50fbeff953e85a095e66cb481582eef321791878109d` |
| `relf_agent-0.1.0a8+alignment.20261203.4.tar.gz` | `165f091f41081e80884ba82b73a824a5f7ac48619f7306de46f9bb2ceeba70e1` |

从同一 sdist 的解包目录加载隔离 wheel，原失败及相邻回归共 193 项通过、
两项按实际服务条件跳过。随后用本机实际 Temporal 分别在源码和隔离
安装验证这两项，直连及带所有权的 Worker 各完成分支、断线重连、
原审批、取消和 History 回放。首轮实际服务中的其余六项通过，
包含原 scoped 和公共 Session 分支。

隔离 wheel 在两版 SDK 分别回放同一组 65 份 History，均通过。
包含前述 59 份及本轮直连、托管 Worker 的六份来源、分支和取消 History。
逐份核对哈希、事件数和 Workflow 类型。修订候选的整轮源码复验使用
`source-manifest-r4.json`。18,636 个用例中，17,277 项通过、1,359 项按条件
跳过、零失败。原 160 个失败 ID 在整轮结果中均通过。原真实服务检查点用例
拆为直连和受管理两种路径，分别保留实际服务记录。本轮进程成功退出，
`source-r4.log` 和 `source-r4.xml` 与原失败记录分开保存。

## 第四版候选的参考任务与对照

在仓库外仅安装第四版 wheel 及其运行依赖。单 Agent 业务和 RAG 各完成
24 项，Plan 和 Team 各完成 15 项。规划 CLI 使用原文件中的三个固定
响应各重复三次，9 项通过。RAG 使用离线嵌入，Plan 使用规则 DAG，
Team 使用固定 Supervisor，所有报告的真实模型质量字段均为空。

第四版 wheel 还通过本机 Redis 7.4.12、PostgreSQL 16.16 和 Qdrant 1.19.2
的数据组 287 项，14 项按服务条件跳过。在本机 Temporal 和隔离
PostgreSQL 上通过 MCP 恢复 21 项。七个原效果键、业务结果、采纳摘要
与效果证据一一对应，各服务均已退出。
同包另通过 11 项 Worker 主机服务用例，覆盖版本切换、原回执恢复、
准入容量和资源关闭。测试专用 Temporal 与 PostgreSQL 已退出。

结构化输出仍使用相同六个场景和三套已安装框架。原脚本在第四版 wheel
上通过 48 项，六项沿用了旧的未知状态预期。更新评测脚本后，第一次
核验通过 51 项，三项用量断言缺少纠正次数。最终默认模式通过 54 项，
严格核对终态、已结算额度、拒绝回执、已知 token 用量和纠正次数。
显式历史模式在原旧包也通过 54 项，保留六个原未知状态作为观测。
关闭 Python 断言时，脚本在运行前退出。新脚本及其哈希单独记录，第四版
冻结制品、原 48/54 和 51/54 日志及历史报告均保留。

| 同包离线对照 | 通过 |
| --- | --- |
| LangGraph 审批和回执恢复 | 27/27 |
| LangGraph 未知效果 | 12/12 |
| LangGraph 补偿 | 30/30 |
| AutoGen 团队 | 18/18 |
| OpenAI Agents SDK 类型化交接 | 30/30 |
| OpenAI Agents SDK 专家工具 | 24/24 |
| OpenAI Agents SDK 两层审批 | 18/18 |
| AgentScope 审批和回执恢复 | 27/27 |
| LangChain 与 OpenAI Agents SDK 结构化输出 | 54/54 |

九组对照共 240 项通过，另有三项 OpenAI 专家派发检查通过。逐份核对
报告所用版本和行级结果。汇总与各报告哈希保存在
`dist/framework-integrated-local/comparisons-r4/evidence-summary.json`。
结构化输出使用本轮修订的评测脚本，其他组从原第四版 sdist 解包运行。

## PostgreSQL 检查点分支复验

在 macOS ARM64 上使用第四版 wheel、Python 3.12.7、PostgreSQL 16.16 与
Temporal Server 1.32.0。用例从独立解包目录运行，每个数据集使用独立测试
schema。调用沿用原 Run、Action、命令回执及超时。离线检测通过 17 项，
15 项因服务开关跳过。新增实际服务用例覆盖以下恢复路径。

- Scoped 静态图与动态 DAG 继承源 Run 已采纳的外置根页面及私有成员页面，
  通过重复审批和 Worker 切换，后续 Turn 继续使用分支地址。
- History 根会话为两个成员绑定独立 PostgreSQL 数据集，分支按成员地址读取，
  源数据集修订保持正确。
- 静态图继承确定性 Provider 的原生模型工具消息，Worker 切换后取回同一审批，
  源流和目标流分别只保存自己的完整往返。
- 公共 Registry 4 的静态图走同一外置会话路径，审批后续跑新 Turn，
  并核对原配额退役。

首次试跑的关键字匹配扩大了用例范围，完成一项后中断并关闭专用服务。
按明确用例 ID 运行的第一轮五项用例均通过，pytest 在退出时因配置根目录
落在 `/dev`、无法写入缓存而返回失败。指定解包测试目录并关闭缓存插件后，
同包五项通过且进程以成功结束。公共部署用例耗时 189.617 秒，原门槛为
220 秒。测试用的 Temporal 和 PostgreSQL 已关闭。

旧诊断脚本直接调用底层回放入口，17 份 History 中 6 份报告工作流未注册。
切换到公开的 `relf_agent.replay_temporal_history` 后，Temporal SDK 1.35.0
和 1.37.0 回放同一批 22 份 History，逐份核对 SHA-256、事件数与工作流类型，
均通过。证据包含来源、分支、后续 Turn、Coordinator、成员及公共 Registry。
原试跑和诊断日志保存在 `dist/framework-integrated-local/`。两个候选制品的
SHA-256 再次核对，源码和隔离安装的 582 个产品文件与冻结 wheel 对应。

## 第四版候选的本地语义检索

在独立 Python 3.12.7 环境安装相同 wheel 和已锁定的模型依赖。复用固定版
多语 MiniLM-L12-v2 的 11 份本机资产，逐份核对 SHA-256。首次命令传入了旧
下载记录，缺少运行配置，CLI 在加载模型前拒绝并记录 `configuration_invalid`。
随后使用 SDK 内置清单验证同一批资产。两次日志均保留。

本地神经嵌入与词项散列分别运行原八个 RAG 任务三次，两组均通过 24 项，
找到全部 18 条所需证据。每组 54 次 Embedding 调用，重新连接原 Run 时
没有新增 Embedding 或生成调用。两组使用相同的离线生成夹具，生成质量字段
保留为空。两组报告保存在 `dist/framework-integrated-local/semantic-r4.ILgNSd/`。

同一 wheel 在 macOS ARM64 的 Python 3.11.14 新环境中也通过基础依赖检查、
`relf --help` 和八项离线 RAG 任务。该组使用默认词项散列。

另冻结四个跨语言干扰用例，每个用例含一条正确来源和九条同主题干扰文档，
中、英、德、西语组合各按固定输入重复两次。真实本地嵌入的混合检索通过
四项，词项散列的混合检索通过零项。两组运行和恢复均完成。差异发生在
正确来源是否进入展示的八条证据，生成仍由同一个离线夹具负责。

对遗漏的两组查询复核分支排名，正确来源均处于向量分支第一个位置，
等权 RRF 将其排到合并结果第十位。失败和两组逐行结果均保留。
语料原件 `multilingual-distractors.json` 的 SHA-256 为
`5743c6c950c41f9a673784f4d65d95817eccbde80d3de2a34b6623eeb8dd4c29`。

使用同一向量索引的独立副本、相同的八条证据预算和公开 `HybridRetriever`
接口复验。将已有 `RRFFusion` 的 `rank_constant` 从 60 显式设为 1，正确
来源进入窗口的次数从 4/8 变为 8/8，逐条来源验证通过。这是检索层诊断。
默认配置及冻结评测结果继续沿用原值，生产配置需用独立语料验证。

## 推荐 Profile 的显式融合配置

`recommended_profile("semantic-knowledge", fusion=...)` 使用现有 Hybrid
组件的声明和校验器。调用方完整替换知识组件时，由替换声明提供融合配置。
省略参数时，八种推荐组合在两个配置版本中的 16 份身份和声明与第四版
逐项一致。显式配置随 Profile 固定，可经 JSON 装配。

使用本机回环 Embedding 夹具，从磁盘重开未完成 Run。取得不同融合身份的
Runtime 在调用模型前拒绝推进，恢复原配置后用原回执完成。再次重开终态
Run 未发出额外 Embedding 请求。另一组安装验收按第四版到第五版及反向
各执行一次原 starter 审批和恢复。两组重复提交与审批都找回原回执，各只有
一笔业务效果。

| 本地制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.5-py3-none-any.whl` | `40bab5d52da79e2f340fda2acef105894132584ae41c9e64b755598ebc9335a9` |
| `relf_agent-0.1.0a8+alignment.20261203.5.tar.gz` | `ed8a52d70535a92463ef647bfa1fbc2efcc4ef0c5533f80ca6dffe364e707961` |

从 sdist 重建的 wheel 字节一致。隔离安装逐份核对 582 个产品文件。
第五版与第四版的产品差异集中在推荐 Profile 和包版本。源码针对性回归
69 项通过，隔离安装 202 项通过。另 1 项随后在本机 Temporal Server 1.32.0
和 SDK 1.37.0 通过，覆盖 Worker 切换、向量缓存复用、来源复核及 History
回放。专用服务已关闭。日志与制品保存在
`dist/framework-integrated-local/recommended-fusion.2V5GWe/`，第四版的全量
验收和原制品另存。

## 检查点分支的双框架对照

使用同一第五版 wheel 和 LangGraph 1.2.24、Checkpointer 4.3.2、SQLite
Checkpointer 3.1.3。本地采用同一合成图和 SQLite 业务台账，分别重复批准与
拒绝三次。两边各六项通过。每次保留原上游读取、重开分支和新审批，拒绝把
源审批提交到分支。重复批准或拒绝保持原结果，不增加业务调用。

RELF 重复提交同一分支命令返回原 Run。LangGraph 通过 `update_state` 产生
另一个 checkpoint，仍可按第一次返回的 checkpoint 恢复待审批分支。源结果
通过原 Run 或原 checkpoint 读取。具体操作和复现方式见
[双框架对照](../../docs/recovery-comparison.md#静态图检查点分支)。

两轮试验分别遇到 RELF 回执的评测序列化错误和 LangGraph 源检查点选择错误。
评测器改为显式转换回执和沿源 checkpoint 的父链定位上游节点。产品代码和
第五版制品均沿用原快照。逐步日志、SQLite 台账和报告保存在
`dist/framework-integrated-local/checkpoint-langgraph.zHB602/`。

同包另在本机 Temporal Server 1.32.0 通过静态图检查点测试四项。其中直连与
受管理 Worker 真实执行覆盖原审批、更换 Worker、分支取消与来源证据。两版
SDK 1.35.0 和 1.37.0 均回放同一组六份 History，哈希、类型与事件数逐项一致。
专用 Temporal 服务已关闭。

## Local CLI 的检查点查询和分支

`relf checkpoint` 从受 Scope 约束的原 SQLite 记录读取节点检查点。`relf fork`
沿用原执行引擎的分支提交协议。配置入口按源 Run 的发布身份选取 Profile，重复
请求可直接从原命令账本取回回执。分支提交完成后通过原 `resume` 和审批命令
继续。用法见 [Local CLI](../../docs/static-workflows.md#在-local-cli-查看和分支)。

测试覆盖原 Profile 变更、回执重提、非法输入、Scope 拒绝、显式 JSON null、
会话新身份和分支新审批。第五版 SDK 写入的回执由第六版 CLI 原样找回，
第六版提交的分支可由第五版继续执行。最初三项测试确认了入口缺失。新增会话用例
的首次运行使用了错误的引用属性，纠正后五项通过，原日志保留。

| 本地制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.6-py3-none-any.whl` | `45fec7ae3a1f76269dba59dab47c1ac22c4c7ec471d5eea323c2e80a6de32ed9` |
| `relf_agent-0.1.0a8+alignment.20261203.6.tar.gz` | `eaecae982e9df68194ad390e77b3d2f51c917c879c4d111ebe79028403a0f62a` |

第六版 sdist 重建的 wheel 字节一致，核对源码、wheel 与隔离安装的 582 个
产品文件。隔离安装运行 63 项相关回归，覆盖 CLI、图、动态 DAG、会话及本机
Temporal Worker 切换。SDK 1.35.0 与 1.37.0 均通过同一批九份 History 回放。
服务已关闭。制品和日志保存在 `dist/framework-integrated-local/checkpoint-cli.N6mYUu/`，
第五版制品的哈希复核通过。主机 Docker 引擎未提供套接字，Linux 门禁仍待验收。

## Python 基础矩阵与 SQLite 连接关闭

macOS ARM64 上串行验证同一第六版 wheel。Python 3.11.14、3.12.7、3.13.13
均通过常规安装冒烟，覆盖原审批回执、分支控制、连续 starter 路径和八项 RAG
任务。补充的 Python 3.13 严格资源检查发现内置 Demo 在四个操作后留下四个
未关闭连接。生成的 oncall、固定命令和 MCP 模板，以及业务评测使用了同样的
事务上下文写法。保留第六版制品和首次警告原件。

第七版给这些连接补上显式关闭，写入操作继续按原事务提交或回滚。五个连接
生命周期用例在修复前复现，修复后通过。源码相关套件通过 75 项。Python 3.13
对同一 Demo 操作复验，未关闭连接数由四个降为零。

Python 3.13 的隔离安装首次运行缺少 sdist 中的示例输入。补入示例后，测试
在自身的 SQLite 断言夹具中另报四次未关闭连接。修正夹具后用同一 wheel
复验，42 项通过且进程正常退出。两轮失败分别留档。

| 本地制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.7-py3-none-any.whl` | `f6f11669dad19417987b2bab7532c8c57e0f1a9c76138e432ee56b07f83796c7` |
| `relf_agent-0.1.0a8+alignment.20261203.7.tar.gz` | `e1913665b1dbe528ed419bca58d9c6bc656cd6da46ab439851bdac2c0662adef` |

从 sdist 重建的 wheel 逐字节一致。三个解释器独立安装后核对全部 582 个发布
文件并启用严格资源警告。三个环境均完成原审批、重复命令、分支、五个 starter
阶段、八项 RAG 和八项业务任务。矩阵使用离线生成。

| Python | SQLite | 矩阵墙钟时间 | 单子进程最大 RSS |
| --- | --- | --- | --- |
| 3.11.14 | 3.50.4 | 15.587 秒 | 58.2 MiB |
| 3.12.7 | 3.53.3 | 18.523 秒 | 60.5 MiB |
| 3.13.13 | 3.50.4 | 11.260 秒 | 58.2 MiB |

内置 Demo 的服务身份包含实现指纹。第六版已接受的 Demo Run
在第七版执行前被拒绝，业务写入仍为零。使用第六版原运行时恢复后仅写入一次，
第七版可读取终态。已生成应用继续使用原文件与工厂配置，新生成模板包含修复。
矩阵、回归和兼容探针保存在 `dist/framework-integrated-local/sqlite-fixture-lifecycle.wa9rpj/`。

## 第七版固定门禁

第七版诊断包沿用 a8 固定门禁的离线安装器、依赖锁、期限及两项 starter 验收。
核对 a8 验收归档中的 370 个 pytest 用例 ID，全部保留。新增四个工具来源
回归及十四个检查点、模板资源用例。已冻结 sdist 的 CLI 测试夹具通过原门禁的
测试修正规则应用连接关闭补丁。校验修改前后的 SHA-256，原包继续使用原哈希。

macOS ARM64／Python 3.12.7 在仓库外通过完整门禁，六组共 388 项、零失败、
零跳过，两项 starter 各写入一次。门禁清单 SHA-256 为
`46abad0a7006b087b6f08a803cd42a046ef0d09f6c154fb84f7285422914d673`。

Linux ARM64 用同一组输入执行原容器入口，清单固定 2 CPU、2 GiB、禁用交换，
Python 3.11、3.12、3.13 串行。Docker Desktop 启动超时，重查套接字仍不存在。
三项在创建容器前均失败，停在引擎连接阶段。原生 AMD64 与远端服务另行验收。
清单、两组日志及用例对照保存在 `dist/framework-integrated-local/alignment-gate-r7.IWII98/`。

## Local CLI 的未知效果核验

`relf reconcile` 沿原执行权威提交已核实的业务 JSON，支持文件及内联输入。
`inspect` 在原 Action 进入未知效果状态后显示可复制的命令。源码测试在真实
SQLite 业务事务提交后让子进程退出，在新进程重开原 Run。错误动作和修改后的
重复证据均拒绝，同一证据重提返回原回执。正常与取消两条路径各只写入一次。

第七版产生的未知效果由第八版 CLI 确认，第七版重新打开原 Run 后成功完成；
业务台账仍只有一条记录。由同一 sdist 重建 wheel 字节一致，582 个安装文件
与包内源码一致。第五版以后原制品保留。

| 本地制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.8-py3-none-any.whl` | `ab9c1d66d4a5c382c4df21c296ea03d198165dec694759e0563c269db5d45869` |
| `relf_agent-0.1.0a8+alignment.20261203.8.tar.gz` | `8252c6bd0d2603e34b5e00c2c0abf74c348bd232c976cbda44b3adc21e08df28` |

Python 3.13 的第一次隔离回归开出一条未关闭连接警告。独立复验通过
`tracemalloc` 定位到原配置路由测试的只读 SQLite 断言。修正后仍使用同一个
wheel 复验，55 项通过且进程正常退出。原失败、跨版本台账及诊断包保存在
`dist/framework-integrated-local/cli-reconciliation.YdDleY/`。

## A2A 节点采纳检查点

`tasks/nodeCheckpoint` 通过认证 Scope 读取原 Run 已采纳的节点状态。
服务需显式开启。静态图使用节点 ID，动态 DAG 同时使用原计划修订号。
客户端校验 Task、Run、节点与修订号，复用现有检查点投影和服务响应大小限制。
Local 重启后经 SQLite 或配置路由读取，Temporal 由替换后的 Worker 从原 History
回答。测试核对工具调用次数、事件流、拒绝跨 Scope 访问及不匹配的客户端响应。

在 Python 3.12.7 上，源代码及真实 Temporal 回归共 27 项通过。
从这轮源代码运行提取九份 History，在同一个第九版 wheel 上固定 Python 3.12.7，
分别用 temporalio 1.35.0、1.37.0 回放，两组各 9/9。
Python 3.13.13 从同一 wheel 生成的节点检查点 History 在该解释器下以两版
Temporal SDK 分别通过。跨解释器探针中，Python 3.13.13 回放 Python 3.12.7
生成的 History，两版 SDK 均通过六份并在三份带工具执行协议的 History 触发原指纹保护。
跨解释器探针的失败继续保留，Worker 版本选择沿用原解释器约束。

严格隔离测试保留了父目录 pytest 配置误加载旧源码的日志。将测试复制到仓库外并
显式固定 pytest 配置后，`tracemalloc` 将七项失败中的未关闭 SQLite 连接定位到
旧 A2A 测试的业务台账夹具。修正夹具的连接释放、保留原事务语义后，以原第九版
wheel 重跑隔离回归，离线 144 项通过、三项按环境条件跳过。在本机启动真实
Temporal 后使用同一已安装 wheel 整轮复验，147 项全部通过。
第九版 sdist 保留原测试副本，隔离回归仅覆写测试夹具，安装的产品来自原 wheel。

第九版本地诊断制品由同一 sdist 重建出字节一致的 wheel，583 个模块和资源的字节
与输入和安装内容一致。第八版制品哈希仍与原验收记录一致。

| 本地制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.9-py3-none-any.whl` | `132467e39be31d9d488df6e74b74af6ec2efc54bd22b09f633d638bed313828d` |
| `relf_agent-0.1.0a8+alignment.20261203.9.tar.gz` | `faff8cb798080411ed228d152df8e741d7a3ab321239c37d608382269b73c7eb` |

原失败、回放输入哈希、环境隔离和完整输出位于
`dist/framework-integrated-local/a2a-checkpoints.9G8zov/`。

## 第六版全量源码回归

冻结输入清单包含 2,962 个文件。全量回归进程以状态码 0 退出，17,289 项
通过、1,364 项按条件跳过、零失败。与第四版逐条对照保留全部 18,636 个用例，
新增 17 项。最初失败的 160 个用例在本轮全部通过。
原始日志、JUnit 和节点差异位于 `checkpoint-cli.N6mYUu/` 的
`source-r6.log`、`source-r6.xml`、`source-r6-audit.json`。
这是第六版源码结果，后续源码和制品按各自运行记录验收。

## SDK 与资料助手配套交付

先用第十版四份冻结制品逐条执行应用源码包内的安装教程。搭配安装和
`pip check` 通过，解包后复制配置失败。SDK sdist 漏掉应用的
`MANIFEST.in`，用它重建应用后，应用 sdist 缺少配置模板和演示资料。
增加嵌套归档回归后复现。根清单纳入应用的清单文件，按原流程重建第十一版。
第十版四份制品及安装失败日志保存在 `paired-delivery.z9SfVh/`。

第十一版从同一冻结输入发布为本地诊断归档。应用精确要求同批 SDK。两个
sdist 分别重建出字节一致的 wheel，SDK 583 项、应用 8 项包内文件与
冻结源码逐字节一致。根据应用 sdist 中的指南在仓库外复跑，核对三个
制品哈希、`pip check`、两条 CLI 入口和解包后配置与演示资料。用第十版 SDK
搭配第十一版应用时，pip 按应用元数据拒绝该组合。随后在同一独立环境以
回环模型夹具通过 54 项应用回归，覆盖报告预览、跨进程审批、恢复、重复命令、
会话及取消，实际写入按原回执核对。第九版和第十一版 SDK 的 583 个包内文件
逐项比较，唯一字节差异为包版本。

| 本地制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.11-py3-none-any.whl` | `8289fe1b5dd313fc9575962b1763c65e3e1f1f866cd688eaed58b1ab69eb53a7` |
| `relf_agent-0.1.0a8+alignment.20261203.11.tar.gz` | `cdf044aa17a138132ddcb83b4b46ec27e3a08884d7acad37bd936403dd56fbaa` |
| `relf_local_documents_example-0.1.0+alignment.20261203.11-py3-none-any.whl` | `03376ca1e77513a4d4aea5b41a3e0eccbfe69645975683ea9e663f9d15aea700` |
| `relf_local_documents_example-0.1.0+alignment.20261203.11.tar.gz` | `2b8ff9fe9284f0a95eac4a2914b02dc85fb8dfba041bbb978c001ed0fd82d49d` |

同批 SDK 在 macOS ARM64／Python 3.12.7 上通过原六组固定门禁，388 项
零失败与跳过，两项 starter 各产生一次业务写入。打包与发布工具源码回归
通过 103 项。Linux 平台、Ubuntu 远端服务与上线资格按后续环境验收。

制品、输入清单和运行日志位于 `dist/framework-integrated-local/paired-delivery.SgWGct/`。

## 从安装包生成 A2A 审批示例

`relf init --template a2a` 附带可选的订单工作流。使用回环 HTTP 和 SQLite，
通过原 SDK 提交订单、读取 `prepare` 采纳检查点、查看待审批目标，再关闭并
重开服务。从原 Task 找回同一目标，向原 owner 提交批准。重复批准取回原回执，
重复消息找回原 Task。独立业务台账在批准前为空，最终只有一条订单记录。
生成项目中的 README 提供完整命令。

初始测试保留了入口缺失和两项实现复验失败。其中一项是源码侧子进程导入了
旧 wheel，另一项是原 A2A 文本便利方法持久化为 data part，示例误读了 text
字段。源码测试明确固定子进程的源码位置，示例以 SDK 实际采纳的内容绑定。
源码相邻组 37 项通过，两项按真实 Temporal 条件跳过。用同一组冻结测试在
仓库外运行第十二版 wheel，临时启动本机 Temporal 后 39 项全部通过。
安装轮的 starter 测试直接使用该 venv 的 `relf` 生成项目，测试目录只有用例，
完成后临时 Temporal 正常退出。

第十二版诊断 SDK 从 sdist 重建出字节一致的 wheel。四份第十一版配套制品
均按原哈希核对。第十二版用于验证 SDK starter，资料助手与 SDK 的配套安装
继续使用第十一版。

| 本地诊断制品 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261203.12-py3-none-any.whl` | `9da05514b97939a2f791658297b56631c4925381e908a2dd19aa9056a7b02ca0` |
| `relf_agent-0.1.0a8+alignment.20261203.12.tar.gz` | `cd6431a667bade50608e887df689c318ecf84b6705043ea0e3b7fc4a7fc7a84a` |

原始日志、输入哈希和制品位于 `dist/framework-integrated-local/a2a-starter.1GXqDS/`。

## 第十二版 SDK 的框架对照门禁

`python -m evals.framework_matrix` 以五个独立解释器运行原九组测试。
执行前按每个环境核对 wheel 安装来源的 SHA-256，以及已安装的 583 个 SDK
文件的内容。使用第十一版环境冒充第十二版的反例在开始对照前被拒绝。

本轮以第十二版 SDK wheel 和该版 sdist 中的原评测作为输入，新入口单独固定
哈希。74 个既有评测与门禁输入和 sdist 逐字节相符。通过后与第四版已存档
报告逐组核对，每个用例 ID、参照框架版本和独立专家派发检查均一致。
AgentScope 使用源码 `2.0.10dev`，本机 checkout 的提交为
`48c4b9ce0f9a3f86e5c3385d43cd2220245eef10`，发行元数据为 `2.0.8`。
AgentScope 运行在 Python 3.11.14，其余四个环境使用 Python 3.12.7。

| 对照 | 通过 |
| --- | --- |
| LangGraph 的审批恢复、未知效果与补偿 | 69/69 |
| AutoGen 的团队编排和跨进程续接 | 18/18 |
| OpenAI Agents SDK 的交接、专家工具和两级审批 | 72/72 |
| AgentScope 的审批恢复 | 27/27 |
| RELF、LangChain 和 OpenAI Agents SDK 的结构化输出 | 54/54 |

九组共 240 项通过，另有三项独立专家派发检查。同一 wheel 上，与 LangGraph
对照检查点分支另通过 12 项。两侧分支在批准时各追加一条业务写入，在拒绝时
仅保留源 Run 的写入。提交后进程退出的回执恢复场景中，RELF 和 LangGraph
显式查询方案各有一次写请求，LangGraph 直接重放方案发出两次请求，
业务端的幂等约定将其折叠为一次实际变更。

上述结果覆盖固定离线任务。模型质量、平台生产验收及外部接入继续依据各自
试验。脚本、输入 SHA-256、原始报告与逐项复核位于
`dist/framework-integrated-local/matrix-r12/`。

## 第十二版真实语义嵌入复验

从同一份隔离的第十二版 wheel 运行 8 个原 RAG 任务，每种配置重复三次。
MiniLM 神经嵌入和词项散列各 24/24，通过原引用与恢复检查，各找回 18/18
条必需证据。每组各 54 次嵌入调用，读回终态时没有额外生成或嵌入调用。
MiniLM 使用早先核验的 11 份本机模型资产，生成仍使用确定性离线夹具。

使用五个有必需来源的原 RAG 查询和四个冻结的跨语言干扰查询做向量排序。
先由本机模型对相同的 `manuals` 文档及查询生成向量，再分别交给 RELF
内存向量索引、LangChain Core 1.8.5 的内存 VectorStore、AgentScope 的
QdrantStore。AgentScope 源码版本为 `2.0.10dev`，搭配
`qdrant-client==1.20.0` 的进程内模式。三方读取相同向量文件，九个查询的
前八条以内排序逐项一致。平均 Recall@1 为 83.3%，Recall@3 和 Recall@8
均为 100%。无必需来源的案例继续由原端到端流程验收。排序对照在嵌入前
统一筛选可见语料，范围为向量排序。

第十二版原混合流程对四项跨语言干扰各重复两次，正确来源展示 4/8。取本轮
索引的副本，再以原 `HybridRetriever` 分别运行 `rank_constant=60` 和
`rank_constant=1`，正确来源分别进入展示窗口 4/8 和 8/8。各返回来源按原
校验器复核。这是同一冻结语料上的融合参数探针，独立语料与真实生成质量
仍需另验。

向量 SHA-256 为
`cb759c766ccc14586d91893e54d811229d0539fd01b42c83b56300223267922a`。
冻结干扰语料 SHA-256 与第四版实验记录相同。初始 LangChain 环境缺 NumPy，
复验复用本机同 ABI 的 NumPy；AgentScope 复用原 gRPC 等依赖，补齐固定版
Qdrant 客户端及五个小型 wheel 中的相关组件。依赖哈希、原结果及重新运行的
报告位于 `dist/framework-integrated-local/semantic-r12.Mefw6d/`。

## 第十三版混合检索端到端对照

RAG SDK 和 CLI 复用语义 Profile 的融合参数校验。显式 RRF 配置进入原
Profile、Run Manifest 和报告。排队 Run 重新装配时，改变 RRF 参数会在派发
前返回 `DefinitionMismatch`；恢复原配置后沿原回执执行。省略参数的两组试验
与第十二版逐项比较，Profile 摘要、可见来源摘要及评分一致。

同一份隔离 wheel 在 macOS ARM64／Python 3.12.7 上使用原 MiniLM 本地资产，
生成采用确定性离线夹具。每组沿原摄取、混合检索和 Agent 执行流程评分。

| 任务集 | 默认 RRF 通过 | RRF `rank_constant=1` 通过 | 必需来源展示 | 每组嵌入调用 |
| --- | ---: | ---: | --- | ---: |
| 四项跨语言干扰，两次重复 | 4/8 | 8/8 | 4/8 → 8/8 | 88 |
| 八项原 RAG 任务，三次重复 | 24/24 | 24/24 | 18/18 → 18/18 | 54 |

独立读取 SQLite 复核 64 个 Run 的原 Manifest 和模型 Action。每个 Run
均记录一次生成；重连返回原快照和原提交回执，新增生成和嵌入调用均为零。
默认组的四次干扰失败、第一次隔离测试缺少冻结语料的失败和早期命令行调用
错误均已保留。补齐 sdist 中的原语料后，源码和隔离安装分别通过 152 项。
从 sdist 重建的 wheel 逐字节相同，另在新环境验证了安装后的 `relf-evaluate-rag`。

诊断版本 `0.1.0a8+alignment.20261203.13`：wheel SHA-256 为
`c6fc00d686e2b6d9c6430b4b6af5ecc4b5e351d7d8d85bb0c7b16f0a7536a0d0`，
sdist SHA-256 为 `3679622dc8a8ffdbd89fa85c3877518c6e3cecac34971e2e1a3769727bea2964`。
命令、报告、原日志和只读复核位于
`dist/framework-integrated-local/rag-fusion-gate.icf0rN/`。
对照结果适用于冻结语料，真实生成质量、独立语料及 Linux 服务矩阵继续待验。

## NoMIRACL 独立检索对照

使用第十三版冻结 wheel 和原本地 MiniLM，在 NoMIRACL 四个语种的开发集中各
选 20 个问题。排序试验前按 `SHA-256(language:query_id)` 固定选择，保留同时有
相关和不相关判断且文段齐全的问题。原中文候选有 21 个问题缺少已标注文段，
在选择前一并排除。语料中的同 ID 同正文条目合并，冲突正文会被拒绝。
最终 80 个问题含 814 个判断，其中 250 个相关。每个问题只在它的已标注文段内
比较，标题与正文作为一个片段。原数据不随 SDK 分发。
[上游数据版本](https://huggingface.co/datasets/miracl/nomiracl/tree/ecd08778d0426a5ca28ac99763b0c9ddc2c78e68/data) · [数据论文](https://aclanthology.org/2024.findings-emnlp.730/)

| 内存知识库检索 | Recall@1 | Recall@3 | Recall@8 |
| --- | ---: | ---: | ---: |
| 词法 | 14.49% | 40.92% | 79.68% |
| 向量 | 21.03% | 47.30% | 87.42% |
| 默认 RRF | 20.32% | 49.97% | 84.19% |
| RRF `rank_constant=1` | 22.18% | 48.67% | 85.79% |

四组均使用 8,000 字符的来源预算并复核返回来源。调低常数改善首条和前八条
的平均召回，前三条平均召回下降，继续保留默认值。相同向量交给 RELF、
LangChain Core 1.8.5 与 AgentScope 2.0.10dev 的内存 Qdrant 路径后，80 个
问题的原向量排序逐项一致，未经来源预算处理的 Recall@8 为 89.28%。

独立复算发现，8,000 字符预算改变了 22 个问题的前八条结果。保持预算，先取
十个候选再截取前八条，仍为 87.42%。因此当前样本无法支持仅增加向量候选数
就能提升可交给模型的证据召回。实验没有运行生成模型或评估全库召回。

来源哈希、查询选择、逐语言报告、三套排序结果和复核记录保存在
`dist/framework-integrated-local/nomiracl-r13.BKuQQU/`，新评测源码及原检索
的 48 项相关测试通过。首次语料读取因重复条目和缺失文段中止，两份日志保留。
[复现命令](../../docs/hybrid-retrieval.md#独立人工标注语料复验)

## 第十四版的文档来源重排

显式 `document-diversity` 接入原 Hybrid Reranker 端口。对同一 Scope、
namespace 和文档的多个候选，优先采用排名最高的片段；余量继续沿原排名
补充其他片段。来源完整验证、版本、模型证据预算和恢复继续走原 Run 协议。
未选择时沿用 `preserve-order`。

沿用 NoMIRACL 的 80 个问题、相同来源和本地 MiniLM，在摄取后看
`KnowledgeContext.references()` 最终可用的文档级召回，字符预算仍为 8,000。
这次计量包含参考结构，数值与上一节单独测量 Retriever 的口径不同。

| 切块字数／重叠 | 保序 Recall@8 | 分散来源 Recall@8 | 有重复来源的问题数 |
| --- | ---: | ---: | ---: |
| 原完整文段 | 80.90% | 80.90% | 0 → 0 |
| 1,000／100 | 81.76% | 82.66% | 8 → 0 |
| 500／50 | 83.05% | 88.07% | 30 → 0 |

500／50 组的分散来源 Recall@3 为 46.62%，低于 1,000／100 保序组的
49.19%。选择切块和重排参数仍应结合首条准确率、展示窗口和多片段任务。
从安装后的实际组件运行所得 80 条明细与诊断原型逐字节相同。NoMIRACL
证据仅覆盖已标注文段的召回；另用离线模型夹具核对最终模型请求的原文引用。

Local 回归覆盖切换重排器后排队 Run 拒绝派发、恢复原 Profile 后按原回执
执行、终态再次打开时零新增生成。第十三版以默认配置提交的 Run 由第十四版
使用同一回执恢复，并可由第十三版重新观察。实际本机 Temporal Server
1.32.0／SDK 1.37.0 的原生 Agent 收到两份不同文档的原文。更换 Worker 后
观察到相同回执与快照，Run 和命令 Registry 两份 History 均通过回放，整例
模型只调用一次。初次 Temporal 探针因检查了错误的注册字段提前停止，原
日志保留，复验只修正探针字段。

源码和隔离安装各通过 194 项相关回归。从 sdist 重建的 wheel 逐字节一致。
诊断版本 `0.1.0a8+alignment.20261203.14` 的 wheel SHA-256 为
`3d96a7a2bf8d038521ff385c67824f09ba6c371e28c7d55d89723bb949e5658f`，
sdist SHA-256 为 `9a2478f0bfe77b909f7fd3993b62623521b4f7ff8f0cdee283a02e8324620f21`。
复现脚本、逐查询报告、回放文件和失败记录位于
`dist/framework-integrated-local/knowledge-evidence-budget.3U0aUs/`。
[声明方式](../../docs/hybrid-retrieval.md#让不同文档优先进入结果)

## 第十五版 Local Agent 并发读取

LangGraph 的 `ToolNode` 与 AgentScope 的 `ReActAgent` 都支持同一轮并发
工具调用。本批沿 RELF 原 Local Run／Action／Attempt 实现受限的只读批次。
宿主同时设置 `LocalExecutionPolicy.max_parallel_read_tools` 和逐工具的
`relf_parallel_safe`。原额度逐条保留，已接收回执先落原 SQLite 权威，
再按模型提出的顺序采纳。审批、写入、外部 ToolSource、自定义授权和自定义
执行器维持原路径。
[LangGraph ToolNode](https://github.com/langchain-ai/langgraph/blob/main/libs/prebuilt/langgraph/prebuilt/tool_node.py) · [AgentScope 并发工具](https://doc.agentscope.io/tutorial/task_agent.html#parallel-tool-calls)

用同一组四个合成读取验证实际进入 handler 的数量，以及完整结果顺序。

| 路径 | 同时运行的峰值 | 返回顺序 |
| --- | ---: | --- |
| RELF 串行 | 1 | 原调用顺序 |
| RELF 显式上限 2 | 2 | 原调用顺序 |
| LangGraph 1.2.24 `ToolNode` 默认 | 4 | 原调用顺序 |

真实子进程在第二条读取的回执落库后以退出码 73 结束。重开时第一条仍为
`executing`、第二条已为 `receipt_received`。原回执、Action 与调用顺序
保持，第一条读取重新执行一次，第二条无需重新调用，最终模型仅继续执行一轮。
第三进程读取终态时没有新增调用。另验证取消期间等待现有读取退出，单条失败
不会在其他读取仍执行时公布暂停或取消终态。

第十四版以原默认执行策略接受的 Run，在第十五版使用同一回执恢复，再由
第十四版观察。源码和隔离安装各 **258 项通过、18 项远程条件跳过**。
初次 LangGraph 探针直接调用节点时缺少运行配置，改由编译后的图执行，原始
错误保留。第十五版诊断包从 sdist 重建的 wheel 逐字节一致，哈希为
`138132966524b7210fbe55ae6c1907bd6159f3e3a7447c84f22959f112ea8192`。
sdist SHA-256 为 `7590fbab67defd428e73902078ffec220c292957c147da8df8c26bf7c8b21d1a`。
脚本、安装产物、比较与恢复记录位于
`dist/framework-integrated-local/local-read-batches.wkRQyt/`。
比较范围为同轮只读调度，Temporal 同轮并发和系统吞吐需独立验收。
[配置说明](../../docs/managed-tools.md#local-agent-并发读取)

## 第十六版 Temporal Agent 并发读取

scoped 原生 Agent 可显式设置 `TemporalExecutionPolicy.max_parallel_read_tools`，
并为异步只读 Python 工具标记 `relf_parallel_safe`。原 Run History 为每个
读 Action 保留额度、Activity ID、互斥派发许可和实际结束证明。记录的后序
Activity 回执可以等待前序核验，生成仍按模型原调用顺序接收工具结果。
本批并发覆盖无 EffectJournal 的内置执行器。其他组合沿其原调度路径。

| 验收 | 观察结果 |
| --- | --- |
| 读结果未知后更换 Worker | 后序回执保留。首项经原 Action 核验后按顺序汇合，两次读取各执行一次，重提核验沿用原回执 |
| 主动取消三项读取 | 上限为 2，实际只派发两项。两项退出前诊断保留未确认结束，退出后原额度完成结算 |
| 后序 Activity 完成后实际终止 Worker 进程 | 两条读取各启动一次，替代 Worker 复用原提交回执。已返回的后序结果保留，首项处于未知且无实际结束证明，Run 等待核验 |

源码和隔离安装各通过 202 项定向回归、两项真实服务用例。另用准确 wheel
运行上述进程终止探针。SDK 1.35.0 和 1.37.0 分别回放同 72 份 History，
包含 67 份原记录和 5 份本批记录，逐份核对 SHA-256、Workflow 类型和事件
数量。SDK 1.35.0 的首次独立环境缺少 Protobuf，补齐原依赖后完成回放；
原日志和早期夹具失败保留。

诊断版本 `0.1.0a8+alignment.20261203.16`，sdist 重建的 wheel 与原 wheel
逐字节相同。wheel SHA-256 为
`ab3dfff78f4f7ed926dc18e7198343d6ee9b80845990010aa877ee6d179c02c1`，
sdist SHA-256 为 `a215e97660bcdcdb8df3c45b76308f47714c3faa1c7e0eca851dc42dbad33907`。
证据保存在 `dist/framework-integrated-local/temporal-read-batches.k9i2f0/`。
本轮使用本机 Temporal Server 1.32.0 和离线模型夹具，生产吞吐及其他
部署组合按各自验收范围记录。
[使用](../../docs/temporal-execution.md#temporal-agent-同轮并发读取)

## 第十七版 Temporal 并发读取与审批写入

同一个 scoped 原生 Agent 可以选择内置 PostgreSQL EffectJournal，先并发执行
两条读取，再通过原 Action 审批写入。短事务提交读取回执后释放连接锁，工具
处理期间保留读取并发。写入继续使用原效果键、审批回执和 PostgreSQL 写入互斥。
自定义 EffectJournal 维持串行调度。

在 macOS ARM64／Python 3.12.7 上使用 Temporal Server 1.32.0、PostgreSQL
16.16 和离线模型夹具。两条读 handler 确认同时运行，后序读取先完成，模型
仍按原顺序收到结果。换 Worker 后重提取得原提交回执，重复批准或拒绝取得原
审批回执。批准后原效果键对应一次业务写入，拒绝后为零。既有跨 Run 写入互斥
及提交回执丢失后的核验同时通过。隔离安装另验证了 TOML 装配 PostgreSQL
journal 并产生并发读取注册。

源码和隔离安装分别通过 **206 项定向回归及 5 项真实服务用例**。
Temporal SDK 1.35.0 和 1.37.0 从同一隔离安装分别回放同 9 份 History，
包括新批准／拒绝用例的 4 份记录和第十六版的 5 份记录。逐份核对 SHA-256、
Workflow 类型和事件数；两个版本均为 9/9。初始用例中 PostgreSQL release
缺少并发注册的失败日志保留。

本地诊断版本为 `0.1.0a8+alignment.20261203.17`，从 sdist 重建的 wheel
与原 wheel 逐字节相同。wheel SHA-256 为
`90d5c6efda773b2bbd7c36c2dba4a22aeed808e5c7728eb4c959297cfcb026f7`，
sdist SHA-256 为 `4b11d310763bce94a8b193c856acf04cd17b6c7eb5d032fb8d31233c95714f55`。
原制品、回归日志和 History 清单保存在
`dist/framework-integrated-local/temporal-pg-parallel-reads.pAPxEx/`。
本批证据覆盖 scoped 原生 Agent 的内置组件组合。生产吞吐、远端 Ubuntu 门禁及
自定义 journal 的并发继续按各自范围验收。
[配置](../../docs/temporal-execution.md#temporal-agent-同轮并发读取)

## 第十八版 Temporal 顺序 Workflow 的同轮并发读取

顺序 Workflow 的每个 Agent 步骤可使用已有 `max_parallel_read_tools` 和
`relf_parallel_safe`，包括 scoped Session Turn。并发仅发生在当前步骤
已采纳的一组读取内。原 Action 继续绑定额度、调用身份和实际结束证明；
结果按模型提出的顺序采纳。后续步骤等待当前步骤完成。

实际 Temporal Server 1.32.0 验证了两个场景。

| 场景 | 观察结果 |
| --- | --- |
| 第一步并发查询后审批 | 两条读取重叠，后序先返回。更换 Worker 后原提交回执与待审批 Action 保持，重复批准返回同一回执。下一步收到原顺序的结果，会话接受第二轮 |
| 第一步读取时取消 | 两个原 handler 结束前会话保持忙。注入两次回执确认失败后，新 Worker 使用原 `drive` 清空确认义务并释放会话。读取各调用一次，审批处理器和下一步骤均未运行 |

第十七版 wheel 在实机服务生成 83 事件的顺序 Workflow History，两个工具
的并发峰值为 1。第十八版新 Run 的 History 含
`relf-sequence-parallel-reads-v1` 补丁，旧记录沿串行路径回放。SDK 1.35.0 和
1.37.0 分别用同一份第十八版 wheel 回放 83 份 History，包括该旧顺序记录、
新批准／取消两例的 6 份记录和 76 份既有记录。逐份核对 SHA-256、Workflow
类型和事件数，两侧通过数均为 83。

首次取消场景在观察窗口内仍显示会话忙，原日志保留。原始记录未包含
确认债务快照，无法把该次延迟归因给确认传输。随后未插桩的批准／取消
组合串行通过三轮，再用显式注入复现并验证了回执确认恢复。首次隔离安装
运行误读父工作区的 pytest 配置，导入了外层源码；保留该日志，后续用
独立 pytest 配置和隔离解释器核对准确导入路径。

源码和准确 wheel 隔离安装各通过 **170 项定向回归及 12 项真实服务用例**。
定向回归各有 9 个服务条件用例跳过，12 项服务用例通过独立运行取得证据，
包含 PostgreSQL 16.16 的原写入互斥和效果核验。Temporal SDK 的沙箱晚导入
警告保留在服务日志中。

本地诊断版本为 `0.1.0a8+alignment.20261203.18`，从 sdist 重建的 wheel
与原 wheel 逐字节相同。wheel SHA-256 为
`924824e825d63461e8438260a0edb333f75f624f084ebd42fc814ed6e08238e6`，
sdist SHA-256 为 `e6590addf66b41a13cdf1fd39f252a5ff5df3b5fdf060c3122e1ec97630fcb31`。
证据位于 `dist/framework-integrated-local/temporal-sequence-reads.G7Zpsi/`。
本机服务使用 macOS ARM64、Python 3.12.7 和离线模型夹具。
[配置](../../docs/temporal-execution.md#temporal-agent-同轮并发读取)

## 第十九版 Local 顺序 Workflow 的同轮并发读取

独立提交的顺序 Workflow 和 scoped Session Turn 可以用原
`LocalExecutionPolicy.max_parallel_read_tools` 和工具标记
`relf_parallel_safe`。一次只调度当前步骤连续的异步只读工具。新 Run 的
Release 固定并发资格，同一 SQLite 权威继续保存 Action、Attempt、预算、
审批和结果。旧 Run 保持原调度。图的直接工具节点及由父 Run 管理的嵌套顺序
Workflow 沿原路径。

同一组四个合成读取使用相同调用顺序和三个阶段。三侧的最终结果都为
`one, two, three, four`。按实际在途 handler 计量并发峰值。

| 安装版本 | 设置 | 峰值 |
| --- | --- | --- |
| RELF .18 | 上限 2，顺序 Workflow | 1 |
| RELF .19 | 上限 2，顺序 Workflow | 2 |
| LangGraph 1.2.24 | 默认 ToolNode | 4 |

本地 Session 的批准场景确认实际读取重叠、后序先返回。更换运行实例后，
重提仍得到原 Turn，重复批准使用同一回执，批准处理器只执行一次。
取消场景确认会话等待两条已启动的读取结束，审批和下一步骤均未执行，重新
打开后可提交下一轮。

三步 Workflow 在第二步后序读取回执落盘后真实退出，退出码为 73。新进程
复用原 Run／Action，仅为前序读取生成新 Attempt。第一步结果和后序回执
均保留，第三个进程只观察终态。前序旧 Attempt 的 1 个未知额度仍占用，
6 个已确认额度结算。首次探针误把成功终态等同于无未知额度，保留失败，
复验核对原标识和独立额度行。另确认 .18 接受的顺序 Run 在 .19 恢复时峰值
仍为 1，.18 读取新 Run 后在派发前拒绝其不同 Release。

源码和准确 wheel 的隔离安装各通过 **312 项定向回归**。诊断版本
`0.1.0a8+alignment.20261203.19` 的 wheel 与 sdist 重建产物逐字节一致。
wheel SHA-256 为 `06b1590d729ac71f58e02c4ef26d0705d5ba2e5ec3bc29496a9430050ad31102`，
sdist SHA-256 为 `d12df193526deb3c4347648b363b3d0f20c718c25af24b044a97dc29069bb517`。
本机证据、原失败和对照脚本位于
`dist/framework-integrated-local/local-sequence-reads.W8PLlA/`。对照只覆盖
固定输入下的工具重叠与结果顺序，真实模型质量和生产吞吐需单独测量。
[配置](../../docs/managed-tools.md#local-agent-并发读取)

## 第二十版 Local 嵌套顺序 Workflow 并发读取

新 Team 和动态 Workflow 的 Release 固定其顺序子 Run 的并发资格。
创建中间 Team 或最终顺序子 Run 时，从原父 Release 继承资格。资格只控制
当前 Agent 步骤，沿原 Action、审批、子 Run escrow 和会话占用执行。
动态 DAG 分支使用源 Run 的调度规则。

SQLite Session 回归覆盖直接 Team → 顺序 Workflow 与动态 DAG → Team →
顺序 Workflow。批准路径确认两条读取重叠、后序先完成、复用原 Turn 和
子 Action 审批回执，并按原结果顺序推进下一步骤。取消路径确认递归通知
原子 Run、两条已派发读取结束、审批和下一步骤未开始，父级和叶子原额度
完成结算。两个路径都验证会话最终可继续接收请求。

使用原 .19 wheel 在同一 SQLite 文件接受动态 DAG，切换到 .20 后才首次
派发。原实例与从其检查点分支的实例都保持串行，读取峰值为 1；.20 新接受的
相同 DAG 与其分支都达到峰值 2。检查点分支保留前缀结果，工具子 Run 使用
独立身份，父级 escrow 归零。

本地诊断版本 `0.1.0a8+alignment.20261203.20` 的 wheel 与从 sdist
重建的 wheel 逐字节一致。wheel SHA-256 为
`2523c91f6f05b2583af5ef5efbba37c162af8e04ea08d7e8e607d1ec75b40f4c`，
sdist SHA-256 为 `fc78e029e365704331985ee62af6cacfa15b401fe88605e8aeb7f6a32120019f`。
旧候选保留在原目录。脚本、原串行失败及新候选的证据记录位于
`dist/framework-integrated-local/local-nested-sequence-reads.qHCToF/`。
本轮为本机 SQLite、离线模型夹具和隔离安装的测试，生产吞吐继续独立验收。
源码和准确 wheel 的隔离安装各通过 **407 项定向回归**，各有 6 项真实服务
条件用例跳过。本机新做的批准、取消、兼容和检查点对照均完成。
[配置](../../docs/managed-tools.md#local-agent-并发读取)

## Temporal 并发读取的共享 Worker 容量

两个原生 Run 共用容量为 2 的默认 Tool owner。旧实现中，第一个 Run 占满
容量后，第二个 Run 会在没有启动业务 handler 时以 `memory_backend_error`
失败。现将真实未启动凭据交给原 History 的容量协议。History 固定并校验
旧传输的序号、请求摘要和未领取状态，再根据现有退避及原 Activity 总期限
重派传输。同一个 Action、Attempt、效果键和额度预留保持原身份。

第二条读取先返回时，原 History 保存其响应，等待前序结果再按模型调用顺序
采纳。已经领取且实际结束未确认的操作继续保留结束义务。容量到期或取消后，
已证明未启动的调用逐项结算为零，已在执行的 handler 仍需原结束证据。

| 实际服务用例 | 已观察行为 |
| --- | --- |
| 槽位释放后继续 | 等待 Run 在获得槽位前没有领取或执行；释放后两条读取各一次，结果顺序不变 |
| 等待中取消 | 等待 Run 没有调用 handler，两项预留释放；原持有 Run 正常完成 |
| 整批等待到期 | 返回 `node_capacity_timeout`，结清等待批次，只收取发起调用的模型额度 |
| 同轮读取后审批写入 | 原 PostgreSQL 效果键、审批回执与一次业务写入仍受原协议约束 |

原 .20 wheel 的默认并发 Release 可在新 wheel 中以显式
`ToolExecutionOwner(version="parallel-reads-1", max_calls=2)` 重建，标准化
Manifest 逐字节一致。新默认 Release 发布容量协议。首次接入、待处理响应
阻塞队首、未清空其余到期预留的失败记录保留。源码服务初次运行中的旧
Worker 重启夹具由父子进程导入路径不一致导致失败，源码专用环境已重新
验证该用例。原隔离安装产物保留。

最终本地版本 `0.1.0a8+alignment.20261203.22` 的 wheel 与 sdist 重建产物
逐字节一致。wheel SHA-256 为
`e084368c290e3ab0d4c406a0dc3092961600f32e4261584472e32f9eb78aa952`，
sdist SHA-256 为 `5f6c669f9abcd5724c40776a85ed7706ffabf522aa833485b97c90a7654f44f8`。
验收文件位于 `dist/framework-integrated-local/temporal-parallel-capacity-final.lMUXKR/`，
中间 .21 制品与故障日志保留在
`dist/framework-integrated-local/temporal-parallel-capacity.LaVDrh/`。

源码和准确 wheel 的隔离安装各通过 **362 项定向回归**，各跳过 9 项服务条件
用例。真实 Temporal／PostgreSQL 验证覆盖 12 项，隔离安装一轮全通过；源码
11 项首轮通过，第 12 项在修正夹具导入路径后单独通过。Temporal SDK 1.35.0
和 1.37.0 用同一份 wheel 分别回放同 99 份 History，两侧均通过。清单含
83 份旧记录和 16 份来自本轮容量、顺序会话及审批写入的记录，并逐份比对
SHA-256、Workflow 类型和事件数。
[配置](../../docs/temporal-execution.md#temporal-agent-同轮并发读取)

## 同一 .22 安装包的 Temporal 编排组合验收

使用现有 `0.1.0a8+alignment.20261203.22` wheel，追加本机实际 Temporal
组合回归。两条顺序子 Workflow 共用同一个两槽 Tool owner，覆盖直接 Team
和动态 DAG → Team 的 scoped Session Turn。

| 组合 | 验收观察 |
| --- | --- |
| Team 与嵌套 DAG 的审批恢复 | 等待方的读取在槽位释放后各调用一次。更换 Worker 后使用原 Turn、叶子 Action 和重复批准回执继续，Supervisor 使用两份按原顺序采纳的结果，根 Run 共消费 12 个额度 |
| Team 与嵌套 DAG 的父级取消 | 等待方零工具调用，持有方保留实际结束义务。两条原读取结束后，子、父额度结清，根 Run 共消费 4 个额度，会话不再占用 |
| 静态图的异步执行器与 Agent | 两个异步节点占满槽位时 Agent 原工具请求等待。释放后共执行四个实际 handler，峰值为 2，图按原依赖组装结果并结清根额度 |

仅新增验收夹具和用法说明。首轮静态图夹具省略了 Python 工具的显式效果
声明，使用 `effect="read_only"` 后复验。日志与 History 文件位于
`dist/framework-integrated-local/temporal-composite-tool-capacity.OvTN0B/`。
混合静态图测试显式构造两槽内置 owner，默认值随 Worker 装配。证据覆盖
scoped 本机 Temporal Server 1.32.0，跨 Worker 集群吞吐与公共部署组合仍
各自验收。

源码、SDK 1.37.0 的隔离安装和 SDK 1.35.0 的独立隔离安装各通过同 5 项
真实服务回归。用原 wheel 回放同一批 127 份 History，其中 99 份来自前批，
28 份来自本轮 1.37.0 安装验收。两个 SDK 均为 127/127，逐份核对 SHA-256、
Workflow 类型和事件数。测试中的沙箱晚导入警告保留在运行日志。
[使用](../../docs/temporal-composition.md#share-tool-capacity-across-child-runs)
