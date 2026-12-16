# Changelog

## Unreleased

- 新增本地工作台 `apps/web`，支持多轮对话、停止与续写、会话备份、多 Agent 编排、隔离仓库任务、逐轮审阅、确认发布 Draft PR 和查看 CI 日志。源码包包含工作台及浏览器资源。
- LocalEngine 可显式启用模型流中断。原生 Codex 执行器支持独立任务时限，连接模型的执行器可注册工作区适配器。Responses 用量解析支持缓存写入的分档统计。

## 0.1.0a22

- 保留显式记忆策略和提炼器，拒绝缺少策略实现的授权配置。
- 固定 Temporal 工具执行与效果恢复的原始组件，避免重连时重新显示过期审批。
- 校验并行图重启前两个子 Run 的审批状态，修复测试进程的 PID 读取竞态。[发行说明](docs/releases/0.1.0a22.md)

## 0.1.0a21

- 在原 Run 确认采纳释放回执后才记录保留测试的基线 History。保留原 SQL 回滚、逐字节比较和回放断言。[发行说明](docs/releases/0.1.0a21.md)

## 0.1.0a20

- 统一资料助手导入版本、SDK、CLI 和发行元数据，构建自 SDK sdist 的资料助手原包核对在完整回归前执行。[发行说明](docs/releases/0.1.0a20.md)

## 0.1.0a19

- 避免原生 Session 发布重复复制已采纳的历史，同时保持原容量、内容与回放契约。
- 等待原回执完成后退出测试 Worker，收紧截止和死信夹具的前置状态。[发行说明](docs/releases/0.1.0a19.md)

## 0.1.0a18

- 统一 Python、CLI 与发行元数据版本，提前执行安装入口核对。
- 保留原业务窗口并关闭回环 HTTP 测试的 SQLite 连接。[发行说明](docs/releases/0.1.0a18.md)

## 0.1.0a17

- 复用模型派发的原 JSON，避免反复序列化和复制长 Session 证据。
- 显式关闭安装回归夹具的 SQLite 连接，保留原事务和断言。[发行说明](docs/releases/0.1.0a17.md)

## 0.1.0a16

- 在测试 Worker 退出前等待 Context 结束回执，并在已完成前置 Turn 后验证 Local Session 端口。
- 原业务、回放和关闭断言沿用同一门禁。[发行说明](docs/releases/0.1.0a16.md)

## 0.1.0a15

- 复用 Session 保存阶段已解析的成员配置，保留原快照、Action 和 History 契约。
- 隔离独立 History 与 Deployment 测试组的进程。原用例、顺序、2 秒激活限制及作业期限继续适用。[发行说明](docs/releases/0.1.0a15.md)

## 0.1.0a14

- 收口 Temporal 子 Run 观察与 Session 保存的重复工作，修复断线恢复和 Python 3.13 安装验证的测试夹具。
- 并行调度独立 Composition 检查，保留原测试用例、顺序和 45 分钟总门槛。详见[发行说明](docs/releases/0.1.0a14.md)。

## 0.1.0a12

- 减少 Local Coding 的重复资源校验，以及 Temporal 上下文采纳和 Session 入队的重复复制。
- 保留 Ubuntu Composition 的即时失败堆栈和原验收门槛。SDK 和资料助手使用同批版本。
- 版本范围、兼容条件与历史验收见[发行说明](docs/releases/0.1.0a12.md)。

## Unreleased — a8 后维护

- 默认 oncall starter 直接导出可编辑的连续工单应用及组件替换示例；原审批工厂与其他27类模板保持字节一致。应用支持借用 Provider／异步工具／同步或异步组合记忆，初始化 Facts 等待实际结果；不新增框架端口、模板或执行能力。

- 按新目标冻结生命周期／事件／模型工具增量流第一批，明确唯一私有制品与支持边界；补齐慢消费者逐页重连、原生 Temporal 未知回执查询及原 namespace 重放，源码／安装风险回归各156项、真实服务各4项通过。第二批直接 Tool 节点探索完整暂存，不混入本批。

- 补齐原生文本Agent增量流的真实Temporal Service／精确私有安装验证：观察取消、限额gap、审批期间Worker进程重启后重复审批及History重放。仅增加测试／装配说明，产品与原a8制品未改。
- 增量订阅拒绝并发读取时保留原观察者；超大整数展示超时统一返回 ValidationError。补齐取消发生在流迭代器关闭期间的清理重试回归，原业务取消与所有权不变。
- 显式 StreamUpdatePolicy＋StreamedModelProvider 支持有界模型文本与异步工具 JSON 进度；AgentRun.stream_updates 复用原 Local／Temporal 持久事件、原 Action／Attempt 和游标，不改变审批、取消、效果恢复或默认未启用路径。
- 流适配器严格消费实际 AsyncIterator；EOF 完整响应不因普通关闭失败丢失，保留显式关闭重试；展示停用后停止切块，避免大文本二次方处理。原 a8 制品不包含此增量。
- AgentRun 新增 `subscribe_events()`，Local／Temporal 统一复用原持久事件和游标；关闭／取消订阅只停止观察，保留原 Runtime／Worker 所有权，不隐式恢复或取消 Run。
- 事件观察与控制回执复用有限 DTO JSON 校验；非法原生／循环数据和非字符串状态返回 ValidationError，拒绝整页时游标不推进。
- TaskControlBridge 在复制前校验回执、状态与输入诊断数据；内嵌原生对象、循环数据和非字符串状态统一拒绝为 ValidationError。合法返回仍为独立副本，已受理命令可用原身份重试找回回执。
- 配置路由校验替换读端口返回的原命令回执：完成值、命令／目标、状态和有限JSON一致后再采纳，返回独立副本；无效回执不触发执行实例装配。
- LocalA2AService观察关闭等待取消后的后台异常，保留原关闭阶段重试与等待者异常传播，避免事件循环的未处理任务报告。
- BuildContext 在实际清理开始后停止资源登记，失败或取消不重新开放；共享 Context 遵循原持有者，被拒绝对象仍由创建方关闭。
- 高层 Agent 仅在 `definition=None` 时选择默认定义；显式无效空值在入口拒绝，合法但布尔值为假的 Spec 保持其原定义。
- RuntimeInstance 的已有可选控制／观察方法也受关闭状态保护，缓存 `send_input`、`patch_plan`、消息压缩和阶段查询不能在异步关闭开始后继续调用；取消外层关闭等待不重新开放业务入口。
- BuildContext 的同步／异步清理共用台账重入与并发保护；取消后重试继续等待原清理 Task，失败资源保留，完成资源不重复关闭。
- CLI 在业务命令完成后也检查 Engine 的同步关闭返回值；惰性或非 None 结果不再被当作成功退出，关闭异常转为脱敏配置错误并保留原清理句柄。
- 关闭失败不撤销已经受理的命令；修正工厂和关闭原执行者后，以原 command_id 和相同请求重试，取回原 Run。原 a8 两包、固定门禁和历史记录保持，不包含本维护补丁。

## 0.1.0a8 — 扩展失败清理修复候选

- 将`7e9fac1`／`ac92006`维护修复纳入独立a8；版本／安装提示统一，原a7两包和全部历史失败保留。
- 新增仅手动的a8暂存、原生固定门禁和OIDC发布定义，原336项加21所有权／13CLI清理及两starter；本地实际结果见[a8清单](docs/alpha8-validation-status.md)，不借旧包或私有包成绩。

### 已纳入的a7后维护修复

- 自定义 CLI Engine 的方法属性读取失败时，返回结构化配置错误并清理已接管对象；校验中断完成清理后传播原异常，清理失败保留可重试句柄和原租约。
- RuntimeBuilder／ProfiledEngine 在校验中断或关闭属性读取失败时，先保留真实实例的清理责任；被拒绝 Builder 实例的 cleanup 句柄拒绝业务访问，允许重试关闭。正常活动实例因忙碌拒绝同步关闭时，原取消能力保持。
- 维护基线ac92006的完整离线回归14,334通过／891条件跳过；该记录及独立私有包不代签a8新候选。原 a7 两包、固定门禁和历史验收保持，不以维护源码或私有包替代原包资格。详见[稳定性维护记录](architecture/reviews/2026-10-25-runtime-failure-ownership.md)。

## 0.1.0a7 — 中断清理修复候选

- 同步 RuntimeBuilder 在工厂或清理受到 KeyboardInterrupt、CancelledError、SystemExit 中断时保留资源清理责任；清理成功后原样传播中断，未完成时提供可重试的 cleanup 句柄。
- 明确连续教程的 a6 环境和历史 a2 固定示例，更新官网迁移、部署及当前验收状态。
- 将 `2d17808` 修复冻结为独立 a7 wheel／sdist；保留原 311 基础／16 恢复／两 starter，增加独立 9 项中断清理阶段，单独记录本地安装结果。
- 新增仅手动触发的 a7 暂存、原生门禁和 OIDC 发布流程。不增加功能、依赖或协议，不重建或覆盖原 a6 制品，不借旧包成绩取得新平台或公开发行资格。

## 0.1.0a6 — 公共入口统一候选

- Python包统一为`relf_agent`，CLI及工具统一为`relf`／`relf-*`；发行名仍为`relf-agent`。
- 同步动态导入、生成应用、操作提示、当前文档与显式发布身份校验；不新增能力。
- 原配置、数据和协议标识保持，旧环境／原包和验收保留，不提供旧Run或History自动迁移。


## 0.1.0a5 — Distribution rename candidate

- Rename the Python distribution to `relf-agent`; retain `ralf_agent`, `ralf` and existing execution protocol identities. Update install guidance and metadata URLs without adding capabilities.
- Freeze separate renamed wheel/sdist and explicit distribution-aware gate/preflight/publication contracts. Add manual a5 workflows; retain original a4 archives, manifests, completed Linux evidence and all historical failures.
- Local validation does not qualify a5 Linux/native CI, account permissions or public installation. Existing wider SDK CI failures remain tracked separately; no remote execution or publication in this preparation.

## 0.1.0a4 — Alpha preparation (not published)

- Preserve valid rejected cancellation receipts through TaskControlBridge and recognize both Local and legacy Temporal refusal formats in A2A.
- Print executable starter entry commands; refuse bare Agent function lists before I/O with explicit ToolRegistry/effect guidance.
- Pin the declared internal source/index/embedding methods of native retrieval combinations; document direct-method protection and adapter backend responsibilities.
- Prepare synthetic Coding CLI fixtures before bounded business calls; reject failed readiness before creating test Runner journals. Preserve product deadlines, historical failures and the distinction between fixture hardening and an unconfirmed historical trigger.
- Correct release/capability status: `eb62d57` was pushed, a3 remains unpublished, and its immutable artifacts do not contain these fixes. Freeze these fixes as separate 0.1.0a4 wheel/sdist with their own manifest, manual workflows and local installation evidence; preserve the original a2/a3 packages. Linux, remote CI and publication require independent qualification.

## 0.1.0a3 — Alpha preparation (not published)

- Align the Relf-Agent brand, Python package metadata and absolute long-description links with `RalfNick/relf-agent`; retain distribution `ralf-agent`, imports `ralf_agent` and the `ralf` CLI.
- Prepare a separate wheel/sdist and explicit a3 gate manifest. Preserve all original a2 artifacts, workflows, passing scopes and historical failures; SDK sources change only the version.
- Add manual frozen-candidate staging, native qualification and TestPyPI/PyPI OIDC workflows. Publication verifies the exact successful source run, native reports and file hashes, and never rebuilds during upload.
- Local tests and installation evidence are recorded separately. Preparation commit `eb62d57` was subsequently pushed as authorized with `[skip ci]`; no remote workflow, account configuration, upload or new runtime feature was executed in that batch.

## 0.1.0a2 — Alpha (2026-10-22)

- Freeze the runtime fixes accepted in `8e09ec7` as a distinct Alpha candidate; change only the package version in SDK sources. Preserve the original a1 artifacts and their platform evidence.
- Align the current installation, release and capability documentation, and a separate wheel/sdist with a fixed external artifact manifest. Retain the original 311 basic checks, 16 recovery checks, two starters and dependency lock.
- Record the dev19 selected S2 18/18 and prior fingerprint qualification as separate historical evidence, with matching-Worker and unknown-effect restrictions. These are not new-package or cross-platform qualifications.
- Publish the exact original wheel/sdist and artifact checksums through GitHub prerelease v0.1.0a2. Native AMD64 and ARM64 Python3.11–3.13 gates each pass311/16/two starters; anonymous public-URL installation, both original recovery starters and five-stage replay checks pass.
- Qualify the optional Temporal fingerprint inventory node separately in three matching SDK environments. Source regression:14,003 passed/891 conditional skips; preserve the sandbox failures and all historical evidence. No new runtime feature or dependency; PyPI remains unpublished.

## 0.1.0a1 — Local SDK Alpha candidate (not published)

- Freeze the first Local SDK Alpha scope and experimental boundaries; align package, CLI, installation and release documentation. No runtime capability, dependency or storage-format change.
- Include dev123 adapter fixes and Linux per-frame Artifact recovery assertions with explicit SQLite fixture cleanup in the source distribution; keep original failure evidence intact.
- Build and validate a separate candidate wheel and sdist. Exact scope and results are recorded in docs/releases/0.1.0a1.md and the candidate acceptance; no public upload, new historical compatibility qualification or model-quality claim.
- Function-fingerprint qualification and S2 remain deferred with their original failures and acceptance requirements.

## 0.1.0.dev123 — SDK adapter consistency

- Use the shared native-async callable check for existing ToolSource/MCP, memory extraction, managed Artifact, Local Engine control and Facts maintenance ports; preserve their original result, identity and ownership contracts. Async-only ports still reject sync coroutine factories; Artifact stores retain their existing all-sync or all-async modes.
- Exercise actual adapter dispatch, approval/restart, grounded memory deduplication, Artifact evidence and generation maintenance; clarify first-use failure and recovery guidance. No new execution capability or dependency.
- Retain fingerprint qualification and S2 deferral. Exact offline, installed and selected service evidence is recorded separately in the batch acceptance.

## 0.1.0.dev122 — Review contract fixes

- Reject non-boolean Local approval decisions before accepting commands; report failed hosts before nonterminal facade wait results.
- Preserve the full candidate window of scoped semantic Facts recall through optional structural recall-mode metadata; keep legacy cursor bindings unchanged and account for provenance within output bounds. Existing scoped semantic releases must retain their original environment rather than be rebound silently.
- Accept native async callable Embedding ports consistently; reject oversized JSON-RPC IDs before business acceptance and bound fallback responses.
- Correct installed CI test paths and add existing scoped audit/retention service gates. No new execution features, model-quality claims, fingerprint qualification or S2 acceptance.

## 0.1.0.dev121 — Local basic SDK delivery

- Give the current basic SDK a distinct installable version and one recommended artifact directory; preserve historical dev120 wheels and their exact evidence.
- Add one support-ticket walkthrough reusing existing Provider/tools, durable Session, local lexical RAG, explicit Facts and sequential Workflow; offline by default, live models opt in.
- Clarify structural ports, inheritance-based managed stages and currently restricted facade/backend extensions. No new execution features; fingerprint qualification and S2 remain deferred.

## Unreleased — Basic SDK reliability and usage

- Fix Runtime capability discovery for custom ExecutionStore adapters without optional Session extensions; version-only declarations no longer advertise unsupported Sessions. Share component identity and sync/async callable validation across Local, Temporal, bindings and assembly while retaining their execution authorities and existing validator entry signatures. Fingerprint qualification and S2 remain deferred.
- Reject typed tool proposals that omit required callable inputs before approval or dispatch, even when an explicit Schema admits them. Validate against the original frozen parameter declaration and captured defaults; later Python signature/default metadata cannot change the accepted arguments. Existing valid Schemas, tool Manifests and approval recovery retain their identities.
- Correct first-use examples for observation timeouts, durable Session busy receipts, per-Action approval command IDs, configuration recovery and RAG updates. A repeated command retrieves its original receipt; a new task or refreshed answer needs a new command identity.
- Document and exercise a manual backup/recovery drill for the default offline Local starter, including its separate business-effect database. This is a limited application procedure, not framework-wide backup, migration or a completed phase-three gate.
- Keep the frozen phase-one/two evidence and outstanding phase-three gates separate from these basic fixes. Current supported scope and verification are listed in [basic capabilities](docs/basic-capabilities.md) and the [phase-three matrix](docs/phase3-support-matrix.md).
- Verify the fixed `b871f61` product in one complete offline source run: 12,749 passed, 838 configuration-dependent skips, no failures/errors. Hashes of 425 product files and 862 Python test files match before and after; two JSON fixtures match the fixed commit, making 864 test/fixture files in total. Full Ruff and formatting checks pass. Independent installation retains its separately scoped evidence; this run adds no live-model or external-service acceptance.

## 0.1.0.dev120 — Public Temporal Coding deployment

- Admit the existing bounded native Agent/sequence, graph, Team, Dynamic and recursive Coding scope through deployment3 and the original shared Registry. Preserve History grants, effects, budgets, physical closure and independent native/tool/deployment/effect ACK obligations.
- Use original child-fact notifications, compact identity/CONTROL transport and the documented steady read-set boundary. Remove duplicate fresh-owned publication work while retaining final coupled validation, actual SDK identity checks and original business deadlines.
- Keep exact original Tool cold fencing and trusted observation/native-stop/retirement maintenance through owned close. Unknown work retains its original claim and recovery resources; no timeout or missing process forces release.
- Re-execute all 12,651 offline cases: 11,847 passed, 804 skipped, no failures/errors; four later test-only changes pass 92 focused checks against unchanged 416 product files. Verify independent installation and immutable dev119 default History replay/continuation with zero new Provider calls.
- Retain the installed normal matrix's 13 passes/1 failure, then verify the corrected parallel-close normal single case separately: 1 passed in 152.70s with actual fault, unchanged pins and expected unknown retention. This is not one 14-case green run. Bound the test's recovery to two public close calls with unchanged 300s total/80s per-call limits; keep the diagnostic pass and earlier failure separate. See [the batch record](architecture/reviews/2026-10-15-temporal-deployment-coding.md).
- Structural native peers and historical Docker/topology cases add no new model-quality or latency-SLO claim. Public SDK Session-coordinator admission remains unavailable; S1/S2, phase-three batch 2 and complete R01–R26/R13 remain required follow-up.

## 0.1.0.dev119 — Public ordinary Temporal deployment

- Add public Runtime／Engine／Profile deployment admission with fixed protocol v2, reusing existing bounded policy factories. Preserve private worker-only v1 held-only behavior; refuse public activation against an existing v1 Registry.
- Atomically retain the first logical request, Manifest, Activity timeout and queue in original Registry History. Recover original receipts after uncertain reserve/start replies and alias changes, with actual namespace UUID, SDK epoch, queue and accepted timeout checks. Canonicalize selected public requests at the SDK JSON boundary without changing their canonical digest or default codec.
- Record actual Activity ownership in original Run／Parent History, seal the closed original tree, and retire root capacity only through the Registry's own SDK verification Activity. Preserve unknown effects, zero-cost obligations and failed end acknowledgements; retain retired commands and receipts.
- Recover a sealed but held root through public `drive`: validate original acceptance and SDK identity, then wake original History with a fresh exact duplicate seal Update. Preserve the certificate and terminal business state; never release Registry quota from the Facade. A real stationary retirement-outage P2 reproducer passes its targeted retry and final public Service matrix. Parent cancellation can acknowledge before descendants stop; deferred completed-Action effect ACK resumes through original `drive`, not an effect-query retry.

- Frozen source and independent installation each pass 953 checks from 46 affected modules, 27 public v2 actual Service cases and 17 private v1 cases, with zero failures／errors／skips. Verify 410 matching product files, 48 fixed test modules, original dev118 default publication／History compatibility and owned cleanup; [the batch record](architecture/reviews/2026-10-15-temporal-deployment-public.md) preserves earlier failures separately. Real zero-cost write／ACK recovery windows use a test-only SQLite effect-evidence adapter; other deterministic cases use default components. No model／PostgreSQL／Docker calls; the Temporal＋PG stage gate remains open.
- Selected Coding physical close and SDK Session-coordinator admission remain explicitly unsupported and mandatory follow-up. Phase-three batch 2 and R01–R26 remain open; no new model-quality claim, delivered with a local commit, no push.

## 0.1.0.dev118 — Original SDK deployment dispatch admission

- Connect the internal selected Worker to original Run/Parent SDK admission before business Activities, selection or child dispatch. Validate actual namespace UUID, original execution epoch, Registry reservation and bounded original Parent ancestry; descendants share one root claim.
- Publish the fixed policy, Registry address and source inventory. Guard every registered business Activity while preserving its original payload and digest; pin child metadata and SDK epochs in the original Parent History. Default releases remain compatible.
- Verify selected Agent, sequence, graph, Team, Dynamic and nested dispatch, managed stage contracts, approval/restart/cancellation and replay: frozen source and independently installed builds each pass 814 affected checks and 17 actual Service cases. Final provenance is recorded in [the acceptance record](architecture/reviews/2026-10-14-temporal-deployment-dispatch.md).
- Public Engine/Profile activation, uncertain-start recovery, Coding physical-close and Session-coordinator admission, original closure proofs and safe release remain mandatory next work. Phase-three batch 2 remains open; this batch adds no new model-quality claim.

## 0.1.0.dev117 — Temporal deployment admission History foundation

- Extend the original CommandRegistry Workflow with an internal deployment mode: immutable policy and namespace, deployment-addressed Registry/root IDs, scoped command identity and atomic total/Scope root quota.
- Preserve original duplicate reservations while full, retain first manifest selection, admit controls without a new root slot, and refuse capacity without creating a command. Pin caller-supplied SDK epoch identity without treating it as verified business execution.
- Add detached scoped observation, strict envelopes, safe Worker imports, actual concurrent service and Worker restart/History replay coverage; default scoped mode stays compatible.
- Public Engine/Profile selection, original Run/Parent dispatch and descendants, uncertain-start recovery and safe physical release remain required next work. No release or public activation is added by this foundation; phase-three batch 2 remains open.

## 0.1.0.dev116 — Durable Local deployment admission

- Add independent `DeploymentAdmissionPolicy`, Local `admission_policy/bounded` declaration and sync/async replacement. Builder host policy supports unchanged legacy Profiles; dual sources fail before resource I/O.
- Fix policy under the original Coordinator before submission, atomically claim deployment/Scope root quota, seed legacy roots without rewriting releases, and prevent hidden-port insertion bypass. Children share the original root.
- Preserve unknown, zero-credit reservations, auxiliary writes, original child accounting and actual handler ownership; no TTL or force release. Expose failed release hosts in original diagnostics.
- Retire known finished verifier stages through the original journal, preserving received proposals and declining late verdict adoption; unknown verifier work remains held. Add opt-in Schema 16, crash recovery and installed checks.
- Temporal deployment admission remains a required phase-three batch-2 continuation; per-Run and Runner limits do not close that gate.

## 0.1.0.dev115 — Persistent Local execution deadlines

- Add immutable `LocalExecutionPolicy`, `execution_policy/local-bounded` profiles and caller UTC `deadline_at` for Local Engine and stateless Agent facade submissions; omitted defaults remain unchanged.
- Persist acceptance and first approval deadlines in the original Run/Action transaction, inherit original parent deadlines, and reject late proposal, child admission and final success across selected Local orchestration.
- Keep actual handlers, unknown effects and original accounting owned after expiry; observe waits remain separate from business cancellation. Expose failed deadline observers and resume only with restored original bindings.
- Add opt-in SQLite Schema 15 and an optional deadline Store port, process recovery and installed contract checks; old readers reject the new schema. Deployment admission and the remaining phase-three governance gates remain open.

## 0.1.0.dev114 — Declared Temporal execution policies

- Expose the existing immutable Temporal execution policy through Profile/SDK/JSON/TOML and synchronous or asynchronous registered factories. Validate built-in deadlines, capacities, allowlists and fields before component construction.
- Reject invalid explicitly declared factory results, including `None`, and complete owned construction cleanup; preserve omitted default Profile and full Manifest bytes.
- Retain the original History deadline, approval expiry, late evidence and Worker ownership. Record real-service/installed recovery and original selected Worker compatibility in [the batch acceptance](architecture/reviews/2026-10-14-temporal-policy-profiles.md).
- Freeze the [phase-three support matrix](docs/phase3-support-matrix.md); Local deadlines, deployment capacity, hosted management, identity/ACL, retention and framework backup/restore remain required later batches.

## 0.1.0.dev111 — Original Coding resource safety

- Share capacity one across original invocations using the same physical Runner root, regardless of Scope, tool aliases, task arguments or journal client. Wait before native admission without repeating attempts or startup grants.
- Retain durable original obligations across process exit; release only after definitely-undispatched completion or original validated physical retirement and actual cleanup. Waiting cancellation does not clear the holder.
- Record opt-in create submission before Docker CREATE. Cold control can discover, fully validate and retire only the original CID after lost replies or locator persistence failure; empty queries remain unknown.
- Fix cold stop owner replacement and stale cleanup races with identity checks. Pin transitive capacity, environment and typed policy helpers for both Local and selected Temporal execution.
- Publish selected native v4/binding18 and composition v5/binding19. Keep unselected defaults unchanged; previous selected histories require immutable matching Workers. Retain negative create barriers, CLI supervision, persistent queues, cross-host recovery and complex Coding quality as open work.

## 0.1.0.dev110 — Temporal Coding orchestration

- Extend selected Coding composition to bounded Team and Dynamic parents with direct Agent members; keep nested/sequence members explicitly unsupported.
- Resolve actual member bindings for DAG/Team Runner backpressure; require financial settlement and original physical stop before advancing selection, verification or dependencies.
- Freeze child planning revisions, retain earlier stop obligations through replan, and permit only pending-node dynamic DAG patches. Late receipts cannot replace current results.
- Publish native v3/binding16 and composition v4/binding17 with explicit helper inventories. Preserve unselected default publication; historical selections require their matching immutable Worker.
- Add structural recovery tests and usage guidance. Model quality remains separately recorded; no new general Coding or autonomous planning quality claim.

## 0.1.0.dev109 — Managed native model connections

- Add explicit nonsecret Responses connection data, lazy borrowed credential sources and connected Local/Temporal factories. Share the original approved Coding loop through a protected transport-construction hook; do not create another Run/Action authority.
- Authenticate once on the original connection with exact API-key notification/readback barriers. Reject late auth-state traffic and sanitize remote errors; credentials stay out of configuration, Docker Env/argv, identity and journals.
- Validate and discard finite native quota and pure progress notifications so token bursts cannot displace terminal evidence. Preserve original final thread/read and namespace retirement. Keep full per-helper checks on the Worker and pin a bounded public inventory digest within existing journal limits.
- Publish selected native protocol2/binding14 and bounded static composition version3/binding15; unselected defaults remain byte compatible and older selected runs require their matching Worker. See [connection guide](docs/codex-model-connection.md), [finite real baseline](evals/results/deepseek-coding-dev109.json) and [acceptance boundaries](architecture/reviews/2026-10-14-codex-model-connection.md).

## 0.1.0.dev108 — Bounded Temporal Coding graphs

- Extend explicit Coding composition to binding protocol13/version2 bounded static Agent graphs. Reuse original parent/child Histories, caps, bindings and native loop; distinct Runners overlap and shared Runners queue through effective-grant resource backpressure.
- Attempt every independently verified descendant stop, match complete PG resources to original History requests, and require physical/ancestor proof on final scan. Recover failed original stops without reopening cancelling blocked business; retain unknown caps and resources on incomplete close.
- Keep default/native protocol11 publication unchanged. Selected old12 releases need their matching dev107 Worker/wheel, while old Workers refuse13 before business I/O. Installed/real-service evidence and pending Team/Dynamic, global capacity, authentication and quality gates are recorded in [the batch record](architecture/reviews/2026-10-14-temporal-parallel-coding.md).

## 0.1.0.dev107 — Original Temporal serial Coding graph

- Add explicit composition selection for serial static Agent graphs over existing parent/child Histories and the original Coding loop. Preserve protocol11 and default publication; protocol12 fixes original namespace, requests, child SDK epochs and complete helper fingerprints.
- Separate physical descendant closure from financial settlement; unknown effects and child caps remain held. Own real SDK submissions through observer cancellation, close accepted root admissions before resource fencing, and retain original receivers and resource ledgers for retry.
- Fix canonical SDK wire comparisons, root request identity and repeated same-Profile shutdown admission. Provide explicit namespace for History replay and SDK/JSON/TOML configuration. Final integration status and open authentication, quality, parallel/Team/Dynamic/nested and cross-host gates are recorded in [the batch record](architecture/reviews/2026-10-14-temporal-coding-composition.md).

## 0.1.0.dev106 — Original Temporal Coding delegation

- Add explicit Agent/sequence Coding selection, Runner bindings and asynchronous SDK/JSON/TOML PostgreSQL factories. Publish binding protocol 11 with fixed Coding protocol 1; default Local/Temporal releases preserve their bytes.
- Keep phase grants, results and credits in the original History. Bind the original Tool claim to its actual process owner, store prepare intent and native receipts through the exact original EffectJournal, and reuse the native loop and pure rules with Local.
- Pin PG/History configuration to an exact read-only file bind. A protected unauthenticated native-control probe passes with original config bytes/inode preserved, original container retirement, History replay and no pending PG resource; retain earlier configuration-drift failures and their manual cleanup evidence. Local omitted/False environment identity and create arguments remain unchanged.
- Recover by querying/stopping original resources and retain independent candidates, fences, actual owner closure, unknown effects and budget holds. Owned shutdown keeps original clients and evidence receivers alive for retry. Bounded validation and preserved failure evidence are recorded in [the acceptance record](architecture/reviews/2026-10-14-temporal-coding-delegation.md); complex Temporal Coding, cross-host recovery, native authentication and real Coding task quality remain open. [Guide](docs/temporal-coding.md).

## 0.1.0.dev105 — Original Local Coding composition

- Extend selected Coding tools and Runner bindings to Local graph Agent/direct Tool nodes, bounded parallel nodes, Team/Dynamic and nested original child Runs. New composition protocol1 gates readers; existing true-root and non-Coding releases keep their bytes.
- Keep native requests on the original Run/Action, release and node index. Schedule actual granted Runner resources, preserve shared ownership and permit distinct resource concurrency.
- Wait for original descendant fencing and actual workers before parent cancellation/failure; retain unknown effects and held escrow. Fix excluded-tool blocking, legal deepest-leaf closure and private quiescence receipts during owned cleanup. Temporal Coding, native credentials and task quality remain open. [Scope and evidence](architecture/reviews/2026-10-14-coding-local-composition.md).

## 0.1.0.dev104 — Runner bindings and owned Coding profiles

- Add opt-in Runner descriptor schema 3 and `local-bindings-18` for root Local Agent/sequence. Borrow the exact already-granted Runner through inherit/ref/disabled; omitted roles preserve legacy bytes.
- Add asynchronous multi-Runner JSON/TOML declarations and pure registered-tool references; validate declarations before acquiring journals and close owned resources in reverse order with retries.
- Check concrete physical dependencies before model I/O and quarantine the original Engine before cleanup awaits. Stop or close failures retain the Coordinator and original resource ledger. Temporal and complex parent Coding remain explicitly unsupported; native authentication/model quality remain open. [Scope and evidence](architecture/reviews/2026-10-14-coding-bindings-and-profiles.md).

## 0.1.0.dev103 — Local original-Action Coding delegation

- Add an explicit borrowed SDK Coding tool, a bounded Codex Runner and original Local Action admission, budget, approval, startup receipts, cancellation and cold recovery. Root unbound Agent and sequence are the supported subset; graph, Team, dynamic, per-Agent binding and Temporal delegation remain open.
- Add opt-in same-container retirement and durable fencing without changing the retained environment default. Success requires original Turn completion, final original Thread readback, actual resource retirement and transport closure; ambiguous outcomes retain independent effect evidence.
- Close five integration findings and a Darwin CLI zombie-group exit race through the same independent reviewer. Keep unknown usage, unsupported credentials and fake business protocols distinct from actual native controls and model quality. Final validation and compatibility evidence are registered in [the acceptance record](architecture/reviews/2026-10-14-local-coding-delegation.md).

## 0.1.0.dev102 — Retained Coding environment and shared startup evidence

- Add an explicit retained Docker Coding resource with exact container ID/generation, private configuration, exclusive lease and actual command ownership; record finite native isolation, whole-container stop and cold same-resource inspection.
- Add a PostgreSQL startup journal borrowed from the original EffectJournal, with atomic dispatch/startup intent and bounded stage rules shared with Local; closing the view preserves its owner.
- Close the failed-initialization routing P1 and loop-wide real-thread cancellation P2 through same-reviewer actual probes; affected source and independent wheel installation each pass 301 checks with no skips. Installed native controls, same-container stop and cold resource reattachment pass without auth/model requests. Original Action admission, stale-start fencing, Temporal History, dedicated native authentication and a business Coding Turn remain open. [Scope and evidence](architecture/reviews/2026-10-14-codex-environment-journal.md).

## 0.1.0.dev101 — Codex Coding control preflight

- Add a pinned pure Coding profile and control-only native readback probe with strict config layers, origins and capability inventory. Control verification never admits business execution.
- Package the exact Docker29 seccomp delta used by native read/write/test, path/network denial and detached-child container-stop probes; preserve upstream attribution and original failure evidence.
- Fix accepting a final control reply after peer protocol failure. Preserve the original six-method schema bytes while allowing semantically identical cross-platform generation inputs. Native authentication, complete Coding Turn and Local/Temporal lifecycle integration remain open. [Boundaries](docs/codex-coding-preflight.md).

## 0.1.0.dev100 — Codex delegated startup foundation

- Add a reviewed Codex 0.144.4 protocol subset, bounded POSIX stdio transport and exclusive durable Thread/Turn startup evidence. Lost native receipts never grant a second submission; cancellation intent and native acknowledgment remain separate.
- Preserve the existing engines, default components and historical Run behavior. Close a cancelled-start process ownership finding through same-reviewer real-process reproduction; affected source and fixed-wheel installation each pass 127 checks. This batch does not provide a runnable isolated Coding Runner, Agent binding, configuration factory, or Codex/Temporal conformance claim. [Acceptance](architecture/reviews/2026-10-14-codex-runner-foundation.md).

## 0.1.0.dev99 — Reference business delivery gates

- Add explicit inventory member completion verification through existing per-Agent bindings, committed tool receipts and bounded feedback; preserve legacy defaults and original parent completion checks.
- Provide an installed local semantic RAG reference application with explicit pinned model assets, optional CPU dependencies, borrowed generation/embedding components and owned worker cleanup. Add opt-in native JSON answer instructions without changing strict scoring or old prompts.
- Prioritize installed SingleAgent, semantic RAG, Plan and Team delivery gates. Preserve unsuccessful real-model baselines and distinguish finite reference task quality from framework, deployment and adoption acceptance. Close the finite Local reference gates after 8397 source checks / 617 configured skips, core/SDK each 254 installed checks, actual bound-member process recovery and dev98 compatibility. Semantic RAG passes 24/24; separately frozen non-JSON Plan/Team each pass 15/15, with all prior failures preserved. SingleAgent reuses the unchanged dev98 24/24 chain with dev99 installation checks. Full R01–R26 remains open. Local commit only, no public release claim. [Acceptance](architecture/reviews/2026-10-13-phase1-business-chains.md).

## 0.1.0.dev98 — Managed native Facts index maintenance

- Add opt-in source-snapshot generations and an original Graph ToolAction before an ordinary reader Agent. Preserve original index defaults, current-source validation, execution authority and exact historical effect receipts.
- Provide native SQLite/Hash async factories, paired read/write ports, SDK/JSON/TOML and the editable `memory-index` starter with explicit Session IDs, grounded automatic writes and recorded-profile recovery.
- Pin actual shutdown owners and original close methods; reject identity-equality catalog substitution and classify native source-read races without concealing ordinary CAS/budget errors.
- Accept this local subset after 8298 source tests / 617 configured skips, core and SDK installations each 163 zero-skip tests, 12 installed configuration combinations, six-window process recovery, original dev97 compatibility and 349-module provenance. Four review findings closed by the same reviewer; two P3 strict-validation observations remain deferred. Semantic/model quality, remote/Temporal maintenance, background/GC, full R01–R26/H3/M1 and independent adoption remain open. Local commit only; no public release claim. [Evidence](architecture/reviews/2026-10-13-fact-index-maintenance.md).

## 0.1.0.dev97 — ModelProvider replacement

- Develop fixed core/tools ModelProvider contracts and an editable configured
  Agent/RAG/Plan/Team business application under the original execution authority.
- Preserve explicit resume/new-Attempt cost semantics and original unknown holds;
  read-only inspection does not dispatch. Six P2 repairs are closed; frozen source 8183 passed / 617 configured skips, core/SDK each 205 zero-skip checks, repaired application 192 configurations, original dev96 compatibility and 345-module provenance pass. Actual model/service quality and full R01–R26 remain open.

## 0.1.0.dev96 — Facts adapter contract preview

- Develop explicit core and managed Facts profiles with current reads, CAS, expiry, bounded recall and original memory-stage recovery checks.
- Provide an independent editable SQLite reference, configured defaults and process recovery evidence through the original execution authorities.
- Accept the bounded subset after 7989 source checks / 617 configured skips, core and SDK installations each 262 zero-skip checks, original dev95 compatibility and 342-module provenance. Same-reviewer closure fixes timing, bounded namespaces and borrowed audit snapshots. Indexing, other adapter roles, arbitrary remote certification, full R25/R01–R26 and actual model/service/adoption quality remain open.

## 0.1.0.dev95 — Session adapter contract preview

- Add explicit core and receipts Session adapter profiles while retaining Knowledge v1 evidence bytes.
- Validate completed Local Session reads and acknowledgements, preserving legitimate idempotent original revisions.
- Provide an independently editable SQLite replacement, configuration/starter and original save recovery reference.
- Accept the bounded subset after 7727 source checks / 617 configured skips, isolated core 272 and SDK 166 / 1 skip, 13 installed commands, original dev94 compatibility and 338-module provenance. Scope, cancellation and example-address repairs are closed by the same reviewer. Strict malformed raw inputs, remaining adapter roles, full R25, service/model quality and independent adoption remain open.

## 0.1.0.dev94 — Knowledge adapter contract preview

- Accept the bounded first role after 7516 source checks, isolated core/SDK installs, original native Temporal Worker recovery and dev93 compatibility. Five Important review findings are repaired; see the acceptance record. Other roles, model/semantic quality and full R01–R26 remain open.

- Develop the first fixed KnowledgeRetriever black-box suite with truthful partial reports, optional private evidence and explicit offline selection.
- Add an independent SQLite replacement and installed configuration/consumer/recovery reference; retain original execution authorities and defaults.
- General adapter roles, service certification, semantic/model quality and full R01–R26 remain open.

## 0.1.0.dev93 — Durable user input preview

- Add explicit intrinsic questions, fixed reply policies and durable original-owner controls on Local and Temporal. Replies continue the original Run/Turn without changing submitted task or repeating adopted work.
- Support selected flat/DAG planning conclusions and graph/Team/nested child questions; preserve original budgets, native model history and separate business-effect receipts.
- Provide replaceable named policies, SDK/Profile configuration, CLI/starter and explicit A2A continuation. Observation cancellation remains independent of business cancellation.
- Accepted source: 7339 passed / 617 configured skips; isolated core / SDK: 259 / 277 passed with no skips. Source and installed Temporal each pass 12 actual recovery cases with 24 reaped Workers and 48 saved History replays. Old dev92 defaults and original Runs remain compatible; six review findings are fixed. Fixture Providers do not establish live model quality, full R01–R26/H3/M1 or independent adoption.

## 0.1.0.dev92 — Receipt-backed parent completion preview

- Add explicit, replaceable Plan/Team completion policies, strict original-child/tool evidence, receipt rules and a concrete inventory gate.
- Manage a fixed tool-free verification Agent through the original Local/Temporal authorities, with separate source/intent/proposal/adoption records and bounded real Plan feedback. A model verdict cannot waive the pure gate or replace the candidate.
- Provide SDK/Profile configuration, an installed offline inventory reference and opt-in independent evaluation; retain original recommended defaults and Run identities.
- Final source, actual Worker recovery, installed package and compatibility gates are recorded separately. Literal evidence, limited domain rules and protocol fixtures do not establish live model quality, full R10/H3/M1/R01–R26 or independent adoption.

## 0.1.0.dev91 — Responses reasoning continuation preview

- Add explicit OpenAIResponsesReasoningProvider / openai-responses-reasoning, stateless native reasoning/function history, preserved assistant phase and original arguments.
- Expose fixed effort/context/summary/mode options in SDK, Local/Temporal declarations, per-Agent bindings and all four evaluation consoles. Old Responses and other model defaults remain unchanged.
- Continue using original receipt/adoption and complete-history authorities; unsupported or incomplete wire evidence cannot produce tool proposals.
- Protocol, recovery, installed package and compatibility gates are recorded in the batch acceptance document. Live model/account quality, full R05/H3/M1/R01–R26 and independent adoption remain open.

## 0.1.0.dev90 — DeepSeek thinking continuation preview

- Add explicit `DeepSeekThinkingProvider`/`deepseek-thinking` text, native tools and complete SSE. Preserve original reasoning, nullable protocol fields and argument strings through original continuation/history contracts.
- Register replaceable SDK/Profile providers and model/planning/RAG/Plan/Team CLI selection with strict effort options; reject missing native continuation opt-in before Local/Temporal resource construction.
- Exercise original Local receipt/adoption and Session final-history recovery, managed members and actual Temporal Worker loss/History replay. Retain default non-thinking behavior and prior Run identities.
- Protocol fixtures do not establish live model quality. Complete R05/H3/M1/R01–R26, deployment governance and independent adoption remain open; final validation is recorded separately.

## 0.1.0.dev89 — Complete native Session history preview

- Add explicit `CompleteModelHistory(scope="session")`, pure frame methods and per-Agent history selection/configuration while retaining old defaults and run-mode identities.
- Preserve successful complete native episodes across Local and Temporal Agent, sequence, graph, Team, Plan/DAG and nested Turns. Keep current tasks, reference recall and each member's model owner separate.
- Reuse original Session CAS/receipts and root-success publication; verify unknown writes without repeating adopted model/tool work. Support replaceable data backends and a connection-free `NativeHistoryPublicationStore`.
- Reject lazy publication, unpublished native references and full streams before success. Retain actual handler ownership and atomically reject parent episode capacity overflow.
- Final acceptance is recorded separately. Temporal service History limits, Continue-As-New, live model quality, external adoption and complete R01–R26 remain open.

## 0.1.0.dev88 — Complete adopted model history preview

- Add pure, replaceable `ModelHistoryPolicy` and explicit `CompleteModelHistory` configuration for Local and Temporal joint 7.
- Persist original final assistant/continuation once; verifier retries append feedback without rebuilding normalized model output.
- Protect complete native history before dispatch, fail on budget exhaustion and require explicit tool-result projection permission. Retain artifact authority and reject opaque continuation in reference evidence.
- Keep old default and dev87 continuation contracts. Cross Session transcripts, other reasoning adapters, live model quality and complete R01–R26 remain open.

## 0.1.0.dev87 — Native model continuation preview

- Add explicit `GeminiFunctionProvider` and typed continuation evidence while preserving the original text Provider and three-field `ModelResponse`.
- Preserve signed native parts and raw tool arguments across Local recovery and Temporal joint 6 receipt/adoption phases; reject owner or Harness drift before tool adoption.
- Register SDK/Profile/CLI opt-ins and delegate continuation through observational middleware and audited RAG/Plan/Team chains.
- Validate actual process/Worker loss, duplicate approvals, History replay, independent core installation and old dev86 compatibility. Fixture transport does not establish live Gemini model quality.


## 0.1.0.dev86 — End-to-end task evaluation preview

- Add installed SDK/CLI RAG ingestion, hybrid retrieval, answer/citation scoring and frozen source cases. Score only original document text offered in the final model request, preserving chunk provenance through clipping.
- Add installed Plan/Team execution evaluation with managed members, actual lookup/calculation receipts, typed HTTP JSON evidence and terminal/unknown observation-only recovery.
- Separate model and embedding accounting, private exclusive evidence, repeats and failure denominators. Provider and embedding clients remain borrowed; CLI-owned async components close on failures and cancellation.
- Final source5681/447 configured skips (830.34s), core installation161, actual installed CLI/SDK, old85 defaults/receipt compatibility and298-module provenance pass. Two Important and one Minor findings fixed. Real model/service quality, framework comparison, external adoption and complete R01–R26 remain open.

## 0.1.0.dev85 — Versioned evidence chains and repeats

- Add explicit v2 recommended Plan DAG result chains and complete resource replacement without unused embedding settings; retain v1 defaults.
- Add repeated-task summaries and strict proposal/model-output boundaries; unfinished business recovery observes without retry.
- Accepted source5520/447 configured skips, core installation171, old84 receipt/default compatibility and292-module provenance. Offline scores do not close full H3/M1 or real quality.

## 0.1.0.dev84 — Scoped Artifact bindings preview

- Add borrowed ArtifactBindingResource and async views with pinned physical identity, host namespace allowlists and actual sync-handler ownership; reuse memory/SQLite/POSIX JSON stores and custom sync/async ports.
- Add independent per-Agent artifacts ref/disabled/inherit and scoped-store Profile declarations. Preserve original Context summary/projection settings and inherited release identities.
- Publish explicit Local bindings15 and joint Temporal binding5/artifacts1 through original authorities. Original History permits one fenced retry only for an Artifact read/verify that was never granted dispatch; content verification never replaces writer-end proof.
- Final source5431/447 configured skips, installed core104/SDK242, actual source51/installed51, old83 bidirectional/22 starters/pre-Activity refusal and291-module provenance pass. Nine Important findings are fixed; owned service stopped and waited. Full R01–R26 stays open.

## 0.1.0.dev83 — Native Sandbox preview

- Add replaceable SandboxProvider, bounded DTOs and explicit preinstalled Docker native default.
- Reuse original ToolSource, async owned assembly, per-Agent sandbox binding and recognized Temporal protocol4/1.
- Actual Local/Temporal six compositions, native stop/cancel, lost create/start receipt and cold process recovery pass. Final source 5280 passed/418 configured skips; core182/SDK149, actual source32/installed32, old82 bidirectional/22 starters/pre-Activity refusal and287 module provenance pass. Six Important fixed, two Minor deferred; owned service stopped and waited. Complete R01–R26 remains open.

## 0.1.0.dev82 — Passive Skill directory discovery

- Add replaceable pure SkillSelector/LexicalSkillSelector and borrowed SkillDirectoryRetriever through native KnowledgeContext and original execution authority.
- Add explicit JSON/default and optional SKILL.md directory declarations; metadata never loads bodies or grants tools. Per-Agent native Knowledge bindings remain reusable.
- Final source5089 passed/386 configured skips; core155/SDK271, actual source8/installed8, old81 bidirectional/22 starters/pre-business refusal and281 module provenance pass. Three review findings fixed; owned service stopped and waited; complete R01–R26, semantic selection, plugin activation, Sandbox/Runner and model quality stay open.


## 0.1.0.dev81 — Actual Tool execution lifetime

- Add an explicit replaceable ToolExecutionPort and bounded tracked owner; defaults remain unchanged.
- Temporal original History separates actual execution end from effect receipt, gates further business dispatch, and retains cancellation terminal state.
- Temporal-only Profile factories own cleanup; injected owners are borrowed. Worker and native workspace resources drain actual handlers and original end acknowledgements before close.
- Verify six native write compositions and two injected receipt-loss/restart scenarios with real Temporal and PostgreSQL. Final acceptance is recorded separately.

## 0.1.0.dev80 — Standard Skill documents

- Add replaceable pure SkillDocumentParser/ParsedSkillDocument, optional bounded safe YAML and frozen explicit SKILL.md File catalog.
- Add async tools/skills-markdown declarations through original Source1, Skills binding and Local/Temporal authority; original JSON/default profiles remain compatible.
- Final source4954 passed/370 configured skips; fresh core35 withoutYAML/SDK359, source/installed6 real Temporal, actual79 compatibility/22 templates and272 identical modules pass. Three Important fixes pass14 RED→GREEN; two Minor items remain deferred. Owned service stopped and waited; automatic Context, Sandbox and full capabilities remain open.

## 0.1.0.dev79 — Per-Agent Skills bindings

- Add original per-Agent Skills ref/disabled binding, borrowed registered-tools resources, Local/Temporal fixed grants and explicit protocol admission.
- Two Important fixes preserve legacy business configs and verify actual native handler/reconciler provenance; core55/SDK127 installed, actual6 source/installed, old78 compatibility/refusal, final source4823/364 configured skips and owned service stop/wait pass. Selectors/automatic Context/Sandbox remain separate.

## 0.1.0.dev78 — Managed Skills catalogs

- Add immutable scoped SkillSpec/CatalogPort, Memory and fixed JSON/Markdown File defaults, original managed readonly tools and skills-file async declarations.
- Four Important snapshot/config/capacity fixes pass22 RED→GREEN regressions; core142/SDK204 installed, actual7 Temporal, old77 compatibility, final source4757/357 configured skips and owned service stop/wait pass. Instruction text grants no permissions; dedicated skills role, full YAML/async loaders and Sandbox remain separate.

## 0.1.0.dev77 — Managed Workspace writes

- Add replaceable writable Workspace ports, Memory/POSIX defaults, CAS, stable downstream effect receipts and actual-owner leases. Native Source2 and per-Agent selections reuse original approvals, effects and Local/Temporal authority.
- Independent review fixes preserve native filesystem aliases, DELETE+EXTRA durable commit barriers and ordinary file permissions. Related214, installed core100/SDK214 and source/installed six actual Temporal/PostgreSQL cases pass; final source4615/351 configured skips, actual old76 compatibility and service shutdown/wait gates pass. Actual native cancellation/close lease window is a deferred evidence gap. No Sandbox or complete-framework claim.

## 0.1.0.dev76 — Per-Agent Workspace bindings

- Add borrowed WorkspaceBindingResource, per-Agent read-only root/tool selection and workspace/registered-tools declarations for Local and Temporal. Business grants remain; no implicit tool expansion or same-name root remapping.
- Final source4501 passed/345 configured skips; core59/installed160 contracts, source/installed6 actual Temporal cases each, actual75↔76 recovery and old Worker opt-in refusal pass.259 product modules match; owned services stopped. One Important JSON identity mismatch is fixed, one live drift error-category Minor deferred. Writes, subroot selectors, Skills and Sandbox stay open.

## 0.1.0.dev75 — Read-only Workspace

- Add replaceable bounded WorkspacePort and POSIX/Memory defaults with pinned resource identities.
- Add three original managed read tools and async workspace-read declarations, true handler/FD lifetime and host Scope preallocation checks.
- Final source4431 passed/339 configured skips; core127/installed191 contracts, required source/installed2 actual Temporal cases, old74 recovery and22 templates pass.258 product modules match. Eight Important fixes verified; owned service stopped. One C1-control path Minor remains deferred. Workspace binding, writes, Skills and Sandbox remain open.

## 0.1.0.dev74 — MCP HTTP tools

- Add fixed HTTP MCP JSON/POST SSE transport, bounded RPC/session framing and actual thread/client ownership.
- Add async tools/mcp-http declaration using original discovery, explicit policy and effect recovery.
- Final source4304 passed/337 configured skips; core79/installed320 contracts and required source/installed8 actual Temporal/PostgreSQL cases pass. Original73 compatibility and254 product modules remain consistent. Three Important review findings fixed; owned services stopped.

## 0.1.0.dev73 — Fixed business tools

- Add fixed POST JSON HTTP ToolSource with copied host configuration, actual client/thread ownership and original effect contracts.
- Add async tools/http-json factory; share finite UTF-8 JSON adoption with CLI.
- Refuse malformed CLI cwd before allocation, allow fixed empty arguments and provide version2 read/plan/approved-write starter.
- Original generated version1 apps remain recoverable with their original code; final source4225/333 configured skips and installation/actual service/old72 compatibility gates pass.

## 0.1.0.dev72 — Fixed-command CLI tools

- Add bounded JSON CLI ToolSource with fixed host argv/environment and real process/thread ownership.
- Reuse original approval/effect-key/unknown-write contracts; async Local/Temporal tools factory and installed cli starter.
- Process management is trusted POSIX execution; one Important Unicode result validation fix passes RED→GREEN.
- Final source4159 pass/331 configured skips; core45 and installed154 contracts, required source/installed2 services and actual71↔72 compatibility pass. CLI path/empty-argument/read-plan demonstration minors remain deferred.

## 0.1.0.dev71 — Temporal basic startup preflight

- Reuse original Engine timeout contract and validate ordinary Host options before namespace RPCs or startup state.
- Check installed SDK field names, primitive/cross-field Worker constraints and every hosted release build identity.
- Retain complex SDK objects as borrowed/delegated; defaults and original execution protocols remain unchanged.
- Three Important review fixes pass RED→GREEN; source4114 pass/329 configured skips, installed136 contracts and7 required service cases, actual70↔71 compatibility pass. Extreme numeric SDK boundaries remain deferred.

## 0.1.0.dev70 — Temporal multiversion Profile Host

- Snapshot and preflight up to32 registered Profiles before construction, retaining one owned-resource ledger and original version queues.
- Keep ordinary Facade dispatch and attachment pinned to original Scope/Client/namespace UUID/release; reject unavailable historical queues and observed stale Session bindings.
- Drain original RPCs and all actual handlers/threads/end notifications before stopping every Worker and releasing shared resources, including admission configuration drift.
- Declare the existing PostgreSQL EffectJournal through Temporal-only configuration; add an offline-first installed catalog example.
- Final frozen full/installed/service/compatibility gates pass; full R01–R26 and production quality remain open.

## 0.1.0.dev69 — Temporal Profile assembly

- Add explicit immutable Temporal catalogs, ten binding-role factory assembly and owned async resources without a Local execution store.
- Retain actual SDK Activity calls, bridge threads, Worker lifetime and original end acknowledgment during retryable close.
- Add an installed offline-first configuration module and actual process/service recovery evidence.

## 0.1.0.dev68 — Temporal Context read lifetime

- Retain original read admission, actual handler/thread completion and accurate end notification separately in the original History.
- Keep default-off and native save-v1 compatible; extend shared context ownership across actual native and composite service recovery.

## 0.1.0.dev67 — Temporal persistent Session trees

- Add explicit advanced root/member persistent data addresses, original root/private source snapshots and cross-Turn recall.
- Keep business completion, actual handler stop and original Session busy responsibility distinct.

## 0.1.0.dev66 — Native persistent Temporal Session saves

- Add explicit original History save intents, admitted CAS writes, exact received receipts and separate adoption/completion gates.
- Keep real handler completion distinct from receipt existence; retain unknown credits and Session occupancy through observer cancellation, Worker loss and notification failure.
- Add actual dataset UUID and namespace Session identity, native/sequence root recall, same-source sequence and idle no-migration rules, plus protected History projection without duplicate context injection.
- Real Redis/PostgreSQL identity inspection is explicit and fixed; resources remain borrowed. Advanced root/member saves, full configuration, cross-authority leases and complete H1/H2/H3/M1 remain open.
- Verified full regression, installed/core-only, real Worker/database recovery and old/new compatibility; no live model quality claim.

## 0.1.0.dev65 — Temporal fixed Session data reads

- Add opt-in host/per-Agent scoped Session read registrations, bounded original Context evidence and managed Context forwarding for stateless native/sequence Runs.
- Pin original bridge methods, actual clients and PostgreSQL initialized table schema routing; include nested managed model planners in unsupported-combination preflight.
- Keep History Conversation separate. External Session writes, persistent SessionKey routing and advanced member addressing remain open; selected unsupported combinations refuse before admission.
- Document recovery, real-service and installed-package evidence separately; no live model quality claim.

## 0.1.0.dev64 — Default exact Session receipts

- Add synchronous memory/SQLite message receipt inspection and the async thread-safe bridge, preserving exact Scope/address/ID, original revision and detached JSON.
- Preserve original message ID types with independently invalidated SQLite receipt metadata; retain old data formats, colocated Local routes and borrowed lifecycle.
- Cover actual native/Team process loss before/after Session commit, default composite roots and old/new wheel Session/data/approval compatibility.
- Specify complete Temporal external Session responsibilities; managed external reads/writes and per-Agent Session bindings remain open.

## 0.1.0.dev60 — Temporal durable Session Turns

- Add opt-in History-owned Session binding revisions, serial Turn admission, stable busy receipts, original Run start intents and idle CAS rebind.
- Discover actual Namespace UUIDs for Session identities; reuse common asynchronous Session/AgentRun APIs with frozen declarations, managed RPC completion and detach-only client lifecycle.
- Independently verify root and descendant execution quiescence before conversation commit; preserve ordinary/managed Context, Knowledge/Facts provenance and the current task query.
- Preserve default-off protocols; cover actual worker-kill recovery and History replay. External Session data, retention, deployment migration and complete capability acceptance remain open.

## 0.1.0.dev59 — Temporal scoped Knowledge bindings

- Add host-allowlisted Knowledge namespace selectors to per-Agent bindings, using the original Context Activity and native/composite Temporal Histories.
- Fix the selected namespace in effective releases, independently validate original source evidence and preserve Facts/Knowledge classification through managed finalization.
- Pin native retrieval composition, methods, SQLite/PG addresses and HTTP clients; validate sources before History dispatch admission so cancellation during reads stops model dispatch.
- Preserve default-off and raw Knowledge releases; document borrowed SDK assembly, recovery and remaining Session/role/quality boundaries.

## 0.1.0.dev58 — Temporal scoped Facts recall

- Add opt-in Facts registration, per-Agent inherit/ref/disabled and host namespace selectors over the original native/composite Temporal Histories.
- Reuse bounded recall policy/planner and legacy adapters; fix page-query identity and total allowances, native client/resource pins, independently validated Knowledge/Facts provenance and accepted context evidence.
- Preserve completed responses, History dispatch admission and conservative unknown-model behavior; document borrowed ownership and SDK assembly boundaries.

## 0.1.0.dev57 — Native PostgreSQL Facts scanning

- Add persistent scoped dataset epochs and bounded native PostgreSQL FactScanner under existing transaction/advisory locks. Named server cursors cap key/value bytes before JSON decoding and avoid buffering entire pages in libpq.
- Reuse complete-corpus indexing and CAS metadata composition, explicit async configuration and owned lifecycle; add actual PostgreSQL connection/Agent/process recovery tests and remote CI coverage.
- Initialization explicitly adds the epoch table; old session/fact schemas and existing data remain. Temporal Facts bindings, automatic indexing and actual semantic quality remain open.

## 0.1.0.dev56 — Complete-corpus Facts indexing

- Add bounded FactScanner and snapshot ports for memory/SQLite/Redis; preserve original recall and scoped Agent visibility.
- Add IndexedMemoryStore, replaceable sync/async CAS metadata SPI and explicit embedding/vector/catalog factories; offline SQLite/Hash defaults, HTTP embedding and Qdrant configuration.
- Persist accepted embedding responses and complete index publication; cover real process loss, authority validation, scoped recall and Redis reconnection. Writes need explicit rebuild; PostgreSQL scanning, Temporal Facts binding, repair/GC and semantic quality remain open.

## 0.1.0.dev55 — Durable file artifacts

- Add core-only POSIX FileArtifactStore, bounded JSON payloads and a SQLite receipt index through the existing ArtifactStore contract; preserve Scope, TTL, capacity, digest and original references.
- Add explicit sync/async JSON/TOML file factories with owned lifecycle; keep SQLite defaults and existing release identities.
- Cover process-loss publication, orphan replay durability, descriptor/index drift, shared process capacity and managed Local/Temporal restoration. GC, disk quota and cloud storage remain open.

## 0.1.0.dev54 — Replaceable tokenization and token budgets

- Add pure TextTokenizer, UTF8ByteTokenizer, optional owned TiktokenTokenizer, TokenizerMessageCounter and TokenChunker. Keep character defaults unchanged.
- Add explicit output reserve in canonical-text units and byte counter declarations for budgeted/managed context. Vendor framing, tool schema, exact billing and model quality remain separate.
- Cover Unicode/special markers, bounded chunks, invalid/lazy completions, original knowledge receipts, process-loss atomicity, Local approval recovery and Temporal state acceptance.

## 0.1.0.dev53 — Optional bounded PDF ingestion

- Add explicit optional pypdf text extraction with bounded page/Form work and fixed native configuration, shared source/chunk/atomic receipt contracts and installed PDF ingest.
- Keep core import and original text/HTML/DOCX declarations independent of pypdf; test receipt replay without the parser dependency and commit-window process loss. OCR/layout and corpus-wide compatibility remain open.

## 0.1.0.dev52 — Native DOCX body ingestion

- Add bounded ZIP/XML DOCX body parsing over the original DocumentParser and atomic knowledge ports; preserve paragraphs, tables and original source provenance.
- Extend installed ingest to .docx with malformed/hidden/deleted content checks, ZIP alias rejection and original receipt/process-loss recovery. Other Office formats remain open.

## 0.1.0.dev51 — Native HTML ingestion

- Add pure bounded UTF-8 HtmlDocumentParser over the existing parsing and atomic knowledge interfaces; preserve original source digest and parsed-character positions.
- Extend the installed ingest template to explicit .html/.htm files, with offline cited evidence and unchanged text/Markdown defaults.
- Cover excluded content, malformed fragments, structure limits, original receipt reopen and before/after-commit process loss. Browser/CSS rendering, network fetching, PDF/Office and live quality remain open.

## 0.1.0.dev50 — Opt-in model query transformation

- Add ModelQueryTransform over borrowed completed async ModelProvider with bounded strict JSON proposals, original-query preservation, no tools and fixed provider/input contracts.
- Add explicit named-provider Knowledge/Facts declarations, JSON/TOML and scoped binding preflight; preserve original eight defaults, provider ownership and execution authorities.
- Cover native HTTP, actual process restart and Temporal accepted Knowledge snapshot reuse. Preparation before acceptance may repeat; automatic query policy, Temporal Facts and real quality remain open.

## 0.1.0.dev49 — Query transformation and semantic Facts recall

- Add completed sync/async QueryTransform, deterministic identity/literal-alias defaults and bounded multiquery Retriever composition with original-source validation.
- Add borrowed SemanticMemoryStore over native bounded Facts: explicit embeddings, finite cosine/dimensions/volume, stable source ordering, unchanged CAS/version/TTL and task-text recall planner.
- Add semantic-memory async Profile and ordered pure reference selector; explicit Hybrid/lexical query declarations, JSON/TOML and original-ledger owned HTTP lifecycle. Old seven declarations/classes remain.
- Cover real localhost embeddings, scoped Graph Facts, original Temporal Query Knowledge replay and process-death model-response/approval snapshot reuse. No corpus-wide index, built-in generative rewrite, Temporal semantic Facts or live-quality claim.

## 0.1.0.dev48 — Explicit HTTP reranking

- Add HTTPReranker through existing AsyncReranker, detached original-ID/score/search-unit reports and bounded indexed-results HTTP; explicit model/endpoint, no redirects, retries, downloads or bootstrap calls.
- Add async hash+HTTP rerank configuration and optional nested HTTP rerank in existing HTTP Hybrid/PG-Qdrant factories and semantic recommended Profile; old pure ranks and absent-option identities retained.
- Pin source/method/client ownership, validate before and after awaits, track active requests and retryable close; malformed rankings fail and branch degradation cannot silently bypass the reranker.
- Cover localhost HTTP/source update, actual process-exit snapshot/approval reuse and pure Temporal Context→Model integration. Paid retrieval preparation is not durable model execution; no currency ceiling or live quality claim.

## 0.1.0.dev47 — H3 semantic retrieval, relevant recall and orchestration combinations

- Add explicit semantic-knowledge, memory-recall, plan-and-execute and team Profiles; semantic retrieval requires caller-selected HTTP Embedding and async assembly, with no hash fallback or bootstrap requests.
- Add replaceable pure ReferenceSelector and opt-in RelevantDataContext: retain recent Session and Knowledge retrieval ordering, rank bounded Facts by task overlap, persist original selection through managed summary recovery.
- Add recommended_harness using existing DynamicWorkflowSpec/TeamSpec, immutable AgentHarness, scoped member bindings, approvals and managed child execution; original version-1 presets and ManagedDataContext retain their identities.
- Cover real localhost embedding transport/index/source invalidation, JSON/TOML and owned cleanup, custom/nested approval reconnect, model planner fixtures and eight process-exit summary recovery windows.
- Full semantic recall, memory revision, autonomous search/tools, business verification and live model/answer/citation quality remain unverified; Temporal integration here is protocol-level only.

## 0.1.0.dev46 — Temporal automatic memory and Agent bindings

- Explicit temporal-3 releases reuse scoped AgentDefinition/BoundDefinition selections for provider, context, knowledge, tool_set and stage_policy across actual native/sequence/graph/Team/dynamic/nested Agents.
- History records independent grounded memory source, selector response/adoption, first-version CAS intent and exact inspection; selector/write Activities never retry, optional stages reserve execution credits.
- Dispatch grants prevent new model/selector/CAS disclosure after cancellation; fixed targets and methods are checked across awaits. Terminal recovery reads original fact evidence, and uncertain remote execution retains parent allowance.
- Worker restart, parent/child replay, JSON identity, scoped target replacement and installed compatibility gates cover the new protocol; old temporal-1/2 releases retain their behavior.
- Temporal shared Sessions, other binding roles/resource selectors, semantic memory quality and complete H3 remain pending.

## 0.1.0.dev45 — Local composite automatic memory

- Existing rule/model-selected grounded memory stages support Local graph/parallel/Team/dynamic/nested actual Agents; explicit optional Store admission enables Schema12.
- Parallel source/fact keys include original workflow_node; journals, selector/fact budgets and pure queries remain in the original Run projection.
- Explicit terminal root resume recovers original owned terminal children through existing drive locks, with no new model/CAS dispatch; unresolved evidence retains parent allowance.
- Recommended managed-memory Profile supports advanced sync/async facade assembly and reconnect. Native/sequence policies, releases and Schema7/9 identities are retained.
- Process-death and replacement/default acceptance are covered; Temporal memory stages, free-form semantic memory and full H3 quality remain pending.

## 0.1.0.dev44 — Composite and Temporal managed context

- Local graph/parallel/Team/dynamic/nested Agent decisions reuse original managed history compression and artifact projections; optional semantic Schema11 admission.
- Parallel frame evidence and node-scoped summary reservations stay in the original Run; terminal recovery settles already received auxiliary responses.
- Explicit temporal-2 worker registration separates planning, artifact read/write/verification, summary response and snapshot adoption in History; writes and summaries are single-attempt, unknown effects retain evidence and credits.
- Original History atomically admits managed external dispatch after preparatory reads; accepted cancellation blocks unadmitted calls. Unknown artifact execution retains parent allowance even after a receipt or later successful tool.
- Actual process crash coverage and real Temporal Worker kill/restart/History replay. Raw execution storage is retained; advanced automatic memory writes and full H3 quality acceptance remain open.

## 0.1.0.dev43 — Recommended Local data context

- Versioned Basic, Knowledge and Managed Memory Profiles with existing configurable ports.
- Opt-in pure ManagedDataContext projections: original-Run artifact intents/read-back receipts, source-bound reference excerpts and existing history/model summaries.
- Native Local/sequence semantic Schema10, owned SQLite or borrowed/replacement async artifacts; default and old release semantics retained.
- Recovery coverage for durable intent, lost write acknowledgment, receipt, unavailable/changed artifacts and already received model responses. Full H3/semantic quality/advanced automatic stages remain pending.

## 0.1.0.dev42 — Managed model memory selection

- Add opt-in pure ManagedModelMemoryPolicy and existing JSON/TOML stage factories with explicit model mode.
- Original authority persists selector request/response/keys/credits before grounded CAS writes; unknown calls hold credits without retries or rule fallback.
- Preserve original business evidence, actual operation ownership and evidence-only terminal selection recovery; schema9 admission is atomic.
- Default rules and schemas1–8 stay compatible; free-form, advanced/Temporal automatic stages and model quality remain pending.

## 0.1.0.dev41 — Managed context preparation

- Add opt-in per-Agent pure ManagedContextPipeline and JSON/TOML managed-summary factories for Local native Agents/sequences.
- Journal complete history sources, model dispatch/response, frozen business projection and independent original-Run credits; unknown summaries fall back without retries.
- Preserve tool evidence, protected latest groups, fixed reference validation and actual operation ownership; terminal recovery consumes evidence only.
- Atomically enable schema8 on admission; default identities and schemas1–7 remain compatible. Session/RAG compression, advanced/Temporal stages and model quality remain pending.

## 0.1.0.dev37 — Configured conversation entry

- Assemble authorized root resources through JSON/TOML Profile and sync/async Runtime builders, borrowing the original SQLite connection.
- Add an installed sessions starter with exact Turn/Profile reconnect, immutable reference replay and configuration-free status.
- Preserve absent-component Profile identities, previous20 starters and default schema behavior; remote Sessions and Temporal bindings remain pending.

## 0.1.0.dev36 — Authorized composite conversation namespaces

- Add borrowed host conversation resources and composite namespace selection;
  same-ID roots use independent canonical parent/member addresses.
- Fix original resource/default/allowlist in binding revisions; validate before
  effects and final save while preserving received evidence.
- Persist independent configured Turn admission evidence on the original Run,
  including None; missing metadata cannot silently become a legacy route.
- Configured roots enable monotonic schema4; default1/2/3 remains compatible.
  Remote/shared Temporal Sessions, Profile declaration and full H2 remain pending.

## 0.1.0.dev35 — Local composite Session Turns

- Extend the same durable AgentSession API to colocated Graph/parallel, Team,
  Dynamic linear-plan/DAG and nested definitions with original member bindings.
- Commit the stable whole-turn conversation result and parent success atomically;
  descendant handlers, unknown effects, frame lifecycle and missing save evidence
  retain occupancy. Explicit late-evidence controls adopt terminal housekeeping.
- Successful composite open/rebind enables monotonic schema3; actual dev34 readers
  refuse it before dispatch. Native-only schema1/schema2 behavior remains compatible.
- Remote/shared Temporal Sessions, composite root namespaces, FIFO and complete H2
  remain pending. See [Session API](docs/session-api.md).

## 0.1.0.dev34 — Temporal composite Agent facade

- Extend Agent entry to registered Graph/Team/Dynamic/nested Temporal definitions with original parent History and receipts.
- Discover actual native child approvals/unknown tools through pinned bounded observation and original parent intent/release validation.
- Accept parent outcome_unknown observations; terminal native snapshots omit unusable approvals without altering action/receipt ledgers.
- Fix real sandbox sequential-plan imports and use a compatible parent v2 patch marker for resource evidence, preserving marker-less legacy History rules.
- Preserve Local schemas and client detach; Temporal bindings/shared Sessions, direct Tool/Transform graph nodes and public DAG patch helpers remain pending.

## 0.1.0.dev33 — Temporal native Agent facade

- Add Runtime.from_temporal plus common async areference/aattach through existing Agent/AgentRun APIs; native Agent/sequence only, original History/release/command formats unchanged.
- Validate actual endpoint/namespace/Scope and original release; strongly own outbound RPC completion independently of caller cancellation.
- Bound remote observations with last validated snapshots and actual observed_at; detach-only client close flushes RPCs without stopping borrowed Client/Workers.
- Keep Local stateless/Session behavior and schema1/schema2 compatibility. Advanced Temporal facade combinations, shared Sessions and complete H2 remain pending.

## 0.1.0.dev32 — Colocated durable Local Sessions

- Add portable SessionKey/SessionRef/TurnAdmission, borrowed AgentSession and optional authority-bound SessionAdmissionStore.
- Atomically accept native/sequence Turns, stable busy/mismatch receipts and idle CAS rebind through existing command/Run authority; preserve original bindings and raw native schema1 contracts.
- Retain occupancy through real handlers/unknown effects and required result-save confirmation; protect physical route aliases and raw bypass.
- Explicit Session activation enables schema2; older SDKs refuse it before dispatch. Remote/composite Sessions, FIFO, Temporal facade and complete H2b remain pending.

## 0.1.0.dev31 — Local stateless Agent facade

- Add immutable AgentHarness, portable RunRef, observation-only WaitResult and online AgentRun without changing legacy RunHandle or accepted releases.
- Add standalone Agent and shared Runtime/Profile factories with independent Local task hosting, original-root control routing and explicit unsupported capability refusal.
- Add owned/borrowed drain or explicit cancel closing, retained unknown effects, shielded cleanup and retryable CloseIncomplete; actual threads retain Coordinator responsibility.
- Durable Session/Turn, Temporal facade and managed automatic Harness stages remain pending. No new runtime dependency or remote publication.

## 0.1.0.dev30 — Local Agent limits

- Add pure AgentLimitsPolicy/FixedAgentLimits and immutable accepted decision/context/tool-Action caps.
- Support limits bindings and Profile factories across Local compositions; host caps cannot be removed.
- Reject over-limit tool batches before adoption; preserve legacy unconfigured manifests and existing Action recovery.

## 0.1.0.dev29 — Local completion verification

- Add pure, replaceable CompletionVerifier, receipt correspondence rules and durable bounded feedback before final Session save.
- Support per-Agent verifier bindings and Profile factories for Local compositions; preserve unconfigured legacy releases.
- Add explicit business evaluation receipt gate; managed model verification and Temporal bindings remain pending.

## 0.1.0.dev28 — H1d Local scoped data bindings (local, unreleased)

- Add host-allowlisted Facts/Knowledge namespace resources and immutable borrowed views across native, sequential, graph, team, dynamic and nested Local Agent routing.
- Preserve source provenance, actual delegated client/retriever identity, cursor/expiry/version checks and bounded continuation of fitting facts. Default scoped Facts bridge may perform multiple source reads; legacy full-read limits remain explicit.
- Add JSON/TOML facts-resource/knowledge-resource factories, retain owned/borrowed and async lifecycle, use local-bindings-4 only for scoped data resources; mixed Session refs preserve original actual-address admission.
- Run one fixed DeepSeek trial: business8×2=10/16 (repair0/6), scoped extraction4/4,26 calls. Preserve false resolved results with zero business writes; no parity/production or broad RAG claim.
- Other resource roles, Temporal bindings and H2 facade remain pending. No new base dependency, commit, push or publication.

## 0.1.0.dev27 — H1c Local Session bindings (local, unreleased)

- Select sync/async Session backends and host-allowlisted namespace views per native or composite Agent, using the existing Session ports and data adapters.
- Persist actual-address admission within the existing execution authority, including catalog/default aliases, serial future steps and parallel child isolation. Session refs use local-bindings-3; original native/H1a/H1b release identities remain unchanged without refs.
- Add JSON/TOML session-resource assembly through the existing owned/borrowed lifecycle. Selected views cannot be registered again or used as host defaults; invalid admission results cannot close borrowed objects.
- Advertise only actual authority capabilities. Temporal bindings, other resource selectors, H2 Facade/Turn/closing and cross-authority Session leases remain separate work.
- No new runtime dependency, live model call, Git commit or remote publication.

## 0.1.0.dev26 — H1b Local composite bindings (local, unreleased)

- Extend BoundDefinition to Graph/Team/Dynamic and recursive nested native members with stable declaration paths.
- Pin local-bindings-2 composite releases, compiler/scheduler/strategy/planner identities and member releases; route isolated graph node views and managed children to their selected components.
- Preserve host tool approval/effects, parent budgets/cancellation, response evidence and original submit/control receipts. Add real graph/nested process-death recovery scenarios.
- Preserve unbound and H1a local-bindings-1 identity; Session refs/selectors, Temporal bindings and H2 Facade remain unsupported.
- Preserve legacy native H1a acceptance for large valid schemas; composite size checks operate on declarations and keep historical sequence codec bounds.
- No new runtime dependency, model calls, Git commit or remote publication.

## 0.1.0.dev25 — H1a capability bindings (local, unreleased)

- Add immutable AgentDefinition/BoundDefinition wrappers and inherit/ref/disabled capability choices without changing AgentSpec.
- Select providers, pure policies, context, facts, knowledge and tool subsets per native Agent/sequential step in one Local authority; pin per-step manifests and preserve received evidence on drift.
- Add scoped borrowed BindingCatalog and JSON/TOML catalog v2 assembly through existing sync/async lifecycle.
- Keep unbound local-4/Profile v1/command identities; advanced/Temporal bindings and Session selectors are explicit refusals. H2 Facade/Turn/close semantics remain design requirements.
- No new base dependency, model-quality baseline, commit or remote release.

## 0.1.0.dev24 — shared model and context contracts

- Share pure decision, effective tool argument and call-ID validation between Local and new Temporal Activity evidence.
- Preserve completed Temporal model responses/usage before proposal or release refusal; rejected decisions settle known execution without creating tool Actions.
- Preserve recorded legacy Activity transitions for History replay.
- Keep recent whole Session turns when full optional history exceeds context budgets, including native task/result records; both context assemblers use one selector.
- No per-Agent bindings, input continuation, paid-model baseline or enterprise production claim is added.

## 0.1.0.dev23 — Unreleased

- Add opt-in synchronous invocation middleware with immutable observations,
  preserved after-hook receipts, executable identities and default profile adapters.
- Add bounded scoped durable-event subscription, resumable cursors/SSE encoder,
  read-only event CLI and twentieth observable starter.
- Keep old native releases/19starters compatible; no new base dependencies.
  Input continuation/Workspace/Sandbox remain separate work.


记录用户可见行为和兼容边界。版本为开发预览；此记录不表示已经上传 PyPI、创建 Git 标签或发布 GitHub Release。

## 0.1.0.dev22 — Unreleased

- Add native stateless Responses text/functions/SSE and explicit JSON/native strict Schema configuration.
- Add pure bounded typed-tool inference, keyword/async bridges and explicit host Context injection.
- Add bounded managed model compatibility checks, safe not_run console and nineteenth offline starter.
- Preserve native identities and old templates; no new base dependency, live quality or framework parity claim.

## 0.1.0.dev21 — Unreleased

新增显式自动长期记忆链路：规则／受管理模型选择器、来源字段允许列表、追加观察、命令与来源绑定、CAS／分页去重、过期与当前版本复核。业务结果和记忆回执分别保存；现有 SQLite／Redis／PostgreSQL 端口可复用。

新增受管理模型摘要与冻结纯摘要适配器；Temporal 自定义 ContextBuilder 有独立 Activity／History 快照及代码／包装器发布摘要，原生默认保持兼容。新增显式非流式 JSON 对象模式和第十八种离线 memory starter。独立审查的四项 P2 已有复现与修复。

完成 38 次真实 DeepSeek 调用，保留初次失败和不同配置的子集复测。完整最终配置任务集、自动运行中压缩、语义事实修订、完整 M1 与企业验收仍未完成。见[记忆指南](docs/managed-memory.md)、[上下文指南](docs/temporal-custom-context.md)和[真实质量报告](docs/live-model-quality.md)。本轮不提交到远端。

## 0.1.0.dev20 — Unreleased

新增 MessageCounter／ContextBudgeter／ContextSummarizer 与 ContextMeasure／ContextSummary，默认精确字符计量、完整消息组裁剪、显式 UTF-8 token 估算和确定性历史摘录。BudgetedContextAssembler 采用有界、分离的提案，固定实现／配置，保护任务与最新完整工具组；Engine 在 Harness 处理后的实际请求再次校验。

新增带 Scope／后端／内容摘要／字节／TTL 身份的 ArtifactReference 和同步／异步存储端口，内存／SQLite 默认实现提供显式 put/get/delete、重复去重、事务容量、读取上限和完整性校验。应用工具显式选择大结果引用契约；无自动卸载、GC 或远程 Artifact 后端。

新增 budgeted 配置入口和第十七种 context 包内模板，离线大结果→引用→有界样本→重启恢复。旧十六模板、默认 ContextAssembler、local-4、原生 Temporal History 和基础依赖保持。自动事实提炼、模型摘要、Temporal 自定义 Context、企业治理和真实智能质量仍待验收。详见[指南](docs/context-artifacts.md)。

## 0.1.0.dev19 — Unreleased

Review 后补摄取回执的确定性块 ID／定位顺序与上限校验。新增显式 OpenAIEmbeddingProvider float 协议，乱序 index 恢复、有限向量／维度／批次／usage、预检与客户端生命周期。没有隐式密钥、重试或付费请求。

新增 RankFusion／RRFFusion、同步／异步 Reranker 和默认保序／词项重排；HybridRetriever 通过来源 Store 采用并行分支结果，固定注册、候选去重／预算和严格／显式降级。重排 ID 立即冻结，融合后与异步等待后复核来源。

新增三种 Hybrid 装配入口和第十六种包内 hybrid 模板，用户文档摄取→显式索引→离线证据查询／恢复。原十五份模板、旧适配声明、local-4 与原生 Temporal History 保持；基础依赖不变。真实语义质量、D3／D4 与完整 M1 尚未验收。详见[指南](docs/hybrid-retrieval.md)。

## 0.1.0.dev18 — Unreleased

新增 DocumentParser／Chunker 结构化端口与有界不可变来源／位置／回执 DTO。UTF-8 文本与 Markdown、兼容字符分块和可选段落分块提供离线默认；IngestionCoordinator 固定组件身份，在写入前拒绝错误、惰性和越界结果。

内存／SQLite／PostgreSQL 原子提交文档 CAS、完整块集、词项与不可变摄取回执。请求身份独立于首次解析／分块发布；相同命令在配置移动、更新、过期或删除后仍返回历史回执。SQLite 拒绝未提交的外部事务，PG 通过共享文档／namespace 锁控制并发去重与容量；向量索引保持显式独立。

新增第十五种 ingest 包内模板，直接读取用户有界 UTF-8 文件，完成摄取、查询引用及跨进程恢复。原十四种模板、旧 put／块标识、native local-4 和 Temporal History 默认保持兼容。基础依赖不变；真实模型质量、语义／混合检索、智能上下文／记忆与完整 M1 尚未验收。详见[摄取指南](docs/document-ingestion.md)。

## 0.1.0.dev17 — Unreleased

新增独立 TemporalParentState／ParentWorkflow 与显式 orchestration_release，支持 Agent-node 静态图、有限 Plan/DAG、Team 与嵌套成员；子调用意图、稳定身份、预算 escrow、观察与补丁 CAS 归 History。默认原生 release、请求与原十三种模板保持。注册策略可替换且固定实现摘要；模型规划使用受管理子 Workflow，不隐藏调用。

新增独立 RAG Context Activity、固定引用快照与派发前校验，兼容真实 PostgreSQL/Qdrant。新增不可变 TemporalExecutionPolicy，按任务约束子数、并发、深度、工具、期限与审批过期；取消和未知效果保留真实执行容量。查询到业务回执不能证明丢失的远程调用停止，父级继续保留 escrow。

新增包内 temporal starter 和 ralf-evaluate-business；八个不同业务场景验证诊断、参数、审批、停止和重启恢复，默认 not_run，离线回归不代表真实模型质量。审查修复动态 Schema 的非本地引用、矛盾额度观察和先修复后诊断的错误评分。

企业 IAM／全局容量／History 清理与部署治理、共享 Sessions、直接 Tool/Transform 图节点、真实模型质量仍待验收。见[分布式指南](docs/temporal-composition.md)与[业务评测](docs/business-evaluation.md)。

## 0.1.0.dev16 — Unreleased

新增 SyncTaskControls/AsyncTaskControls 和 TaskControlBridge，A2AApplication 可组合原生异步 Temporal 控制。固定 Scope、同步／异步模式、方法代码及 callable entry point；统一验证完成 DTO 和有限 JSON，Inbox I/O 后、wakeup 前复核。保留 RuntimeInstance 动态委托，拒绝惰性完成。

新增 PostgresInbox/PostgresOutbox，共享事务接收、完整消息身份、不可变回执和按 Scope 原子容量；网络发布在事务外，崩溃后用原消息重放。连接显式初始化／所有权／可重试关闭。默认保留全部去重证据，无隐式 TTL／清理。

修复 Temporal 首次 Update／Query 可能先于 run() 到达时的未初始化拒绝，原 History 重放兼容。

新增 LocalA2AService 与第十三种包内 a2a 模板，显式宿主凭据、离线 Provider、真实 HTTP／Run／Inbox；跟踪 drive，关闭前取消、等待真实 handler，并分阶段关闭资源。共享 HTTP／Temporal／PG 的实际双进程去重和接收窗口恢复已加入测试。原十二种模板及合法执行身份保留，基础依赖不变；Temporal 能力仍为 Agent／sequence 子集，完整 M1 和真实模型质量未验收。

## 0.1.0.dev15 — Unreleased

新增 DAGNode/DAGProposal、RuleDAGPlanner/ModelDAGPlanner 和 structured refused/needs_input，复用静态依赖/引用/条件验证。受管理子 Run 并发、保存绑定与结果、原计划恢复，以及 scoped command + expected_plan_revision 的 pending-node patch。Team/Dynamic 支持 Agent、sequence、graph、team 和 dynamic 嵌套成员，固定祖先发布、递归预算结算和有限深度，后代真实线程结束前保留根 Session。新增 dag/nested 包内模板；原十种模板和旧 flat 身份保留。

新增 MessageBus/Inbox/Outbox/CommandAdapter 结构化同步或异步端口，内存/SQLite 默认实现及真实 Redis Streams。A2A0.3 轮询子集、显式宿主 Scope、可替换客户端和受管理 queryable-write ToolSource；接收/命令/完成/ack 与 outbox/publication 分阶段。传输不拥有 Run，也不隐式 drive。容量满明确拒绝，保留去重与待处理证据。

新增 AsyncExecutionEngine/AsyncRuntimeDiagnostics 与 TemporalEngine，Workflow/History 独立管理状态，注册的 Provider/ToolExecutor Activities 不包装 LocalEngine。EffectJournal/PostgresEffectJournal 只保存效果证据及未知写守卫。当前仅原生 Agent/sequence，其他能力显式拒绝；真实 Service/独立 Worker 中断、审批、回执丢失、取消和 History replay 有验证，完整部署治理仍未交付。

新增冻结20任务的真实 ModelDAGPlanner 提案语义评测、调用/token/timeout 上限、失败分母和私有证据。默认 not_run；离线fixture不产生model_quality，严格货币上限无法保证时拒绝调用。实际模型成绩、端到端任务质量及跨框架对等 benchmark 尚未建立。

审查修复及最终证据见[dev15记录](architecture/reviews/2026-10-07-dag-remote-execution.md)。基础依赖仍为 httpx/jsonschema，Temporal/server为显式可选extras；不承诺外部效果 exactly-once、全企业能力或竞品全面超越。

## 0.1.0.dev14 — Unreleased

新增真实 RedisMemory、PostgresMemory、PostgresKnowledgeStore 和 QdrantVectorIndex，复用会话/事实/知识/向量端口，提供 CAS、去重、逻辑 TTL、范围隔离与分页。Qdrant 确认完成状态，并经权威知识库回读版本/摘要；HashEmbeddingProvider 是可替换的离线词项散列基线。客户端使用可选 redis/postgres/remote extras；新增 async 默认工厂和显式初始化，无基础运行依赖增加。

新增 TeamSpec、DynamicWorkflowSpec、TeamStrategy、Planner/PlanVerifier 和不可变提案快照。默认 Sequential/Router/Supervisor、RulePlanner/受管理 ModelPlanner/CompleteVerifier；子 Run 创建、父子链接和父额度 escrow 同事务，保持独立 Session、原生审批、取消与未知效果恢复。收到计划和采纳修订分阶段持久化，有界重规划，提供 JSON/TOML 与包内 plan/team 模板。

独立审查的三个问题已用 RED→GREEN 回归修复：并行子失败立即取消兄弟且等待真实调用退出；Qdrant 关闭失败/取消仍可重试；受管理 Planner 调用遵守父并发容量。五个真实进程窗口验证提案/修订/子提交/子完成/Verify 的恢复。

原 native/sequence/static graph 的 local-4、Schema v1、合法请求与默认 Manifest 保持；新的父 Run 和带 parent_call 的子 Run 需 dev14，不自动迁移。原八种模板保持兼容。实际服务、完整 suite、安装升级与打包证据见[审查记录](architecture/reviews/2026-10-07-data-orchestration.md)。

有限本地委派计划不包含动态 DAG、嵌套 Team/Workflow、MQ/A2A、分布式权威或企业身份。真实模型规划/语义检索质量、全局容量、deadline、完整 M1 和竞品对等基准仍待验收。见[远程数据](docs/remote-data.md)和[规划/团队](docs/orchestration.md)。

## 0.1.0.dev13 — Unreleased

新增 AsyncLifecycle、显式 register_async、RuntimeBuilder.abuild、BuildContext.own_async 与 RuntimeInstance.aclose/async with。同步/异步客户端可以逆序管理，失败保留重试句柄；取消外层等待后保留真实清理 Task，拒绝清理自重入。异步资源绑定创建循环，缓存的 drive 方法同样在派发前检查；关闭开始后拒绝新的执行入口。

Store/Engine 创建与执行权关闭仍同步，默认 build/close、local-4、ExecutionStore v1 和合法请求身份不变。构造失败时，被拒绝的部分 Engine 通过自身 close 检查并释放执行权，不能被无效的排空方法阻断。正常实例仍严格检查排空完成。

新增安装包内 async starter，用离线 HTTP transport 验证真实 AsyncClient、Profile 恢复、命令重放和资源关闭；原七种模板内容保持不变。新增 28 项测试，完整 1018 项通过；仓库外 wheel 契约 92 项通过，实际 dev12→dev13 原生/v3 任务恢复与原回执保留通过。无新增运行依赖。

同步 ProfiledEngine/CLI 尚不路由异步工厂；模板通过自己的 async Python 入口运行。Redis/PostgreSQL/托管向量适配器、动态 Plan、多 Agent 和分布式执行仍需独立交付与验证。见[异步装配指南](docs/async-assembly.md)和[审查记录](architecture/reviews/2026-10-06-async-assembly.md)。

## 0.1.0.dev12 — Unreleased

新增显式有界并行静态图（max_concurrency=2..32，计划 v3）、纯 WorkflowScheduler／WorkflowBatch 与默认 static-ready 调度器。每个节点保存独立执行帧和派生 Session，依赖／条件／结果绑定显式合并，共享一个 Run、预算、命令和事件权威。默认 max_concurrency=1 保持旧声明、v1/v2 计划和 Manifest。

新增 parallel starter、JSON/TOML 并发配置、调度工厂和节点诊断。独立审批／未知效果暂停不阻止其他就绪分支；失败／取消停止新调度并保存已派发证据。监督任务、节点 Task 和真实线程保持 Coordinator；终态的 Session 预留保留到资源静止，并支持崩溃后保守清理。

修复授权回调核验 Action 后仍可能重复派发的原生循环问题，串行／并行共用；补齐父级失败事件。独立审查复现的效果与 Session 竞争均有回归。922 项测试、安装包 dev11 升级／恢复与五个并行崩溃窗口通过。无新增运行依赖；ExecutionStore v1 需遵循可选 session_ids／quiescent 字段的预留契约。

当前并发仅按单 Run 限制；全局容量、动态 Planner、ChildRun／团队、MQ、分布式、沙箱和完整 M1 仍未交付或未验收。预览未发布到 PyPI／GitHub Release。

后续框架审查修复：租约 acquire/release 与 Store.close 强制同步完成并返回 None；关闭未完成可重试且禁止继续执行；复用租约获取失败不会释放原持有者。submit 与本地 Session 后端统一拒绝非字符串/空白 ID，合法身份与原回执保持兼容。配置 SDK/CLI 的诊断补齐图节点与分支 Session。新增 68 项回归，最终 990 项通过；旧 dev12 安装包创建的原生/v3 任务与回执可由修复包继续处理。见[框架审查与修复证据](architecture/reviews/2026-10-06-framework-parity.md)。

## 0.1.0.dev11 — Unreleased

新增 Graph Tool 节点，无需模型即可执行 async／同步业务工具。沿用授权、审批、预算、稳定效果身份及独立回执采纳；Tool 计划使用 v2，既有 Agent／sequence／Graph v1 的序列化和身份不变。

新增 ToolDescriptor／ToolPolicy／ToolSource 与原子选择性注册，可替换异步工具源；宿主决定效果／审批，明确注入保留幂等参数。新增 MCPTransport／MCPToolSource 和 POSIX 一次会话 stdio 默认实现，真实 worker 管理超时、取消、消息／发现限制与进程组清理。提供包内 mcp starter 和接入指南，无新增运行依赖。

这是 G2 的工具增量；图仍串行。MCP HTTP／OAuth、持久会话、CLI 沙箱、动态 Plan、团队和分布式未交付，完整 M1 和真实模型质量未验收。

## 0.1.0.dev10 — Unreleased

新增不可变 ExecutionPlan v1、GraphWorkflowSpec、值引用／映射／条件、纯 WorkflowCompiler／WorkflowInterpreter／NodeTransform；提供 static 编译／解释和 identity 变换默认实现。图支持依赖、跳过传播、显式可选分支合并与 Schema 验收，当前串行调度。

图首次接受时固定计划与组件身份，保存节点输入／结果，恢复不重新编译。Agent 节点沿用审批、预算、效果核验和独立证据采纳；纯变换与节点完成原子提交。新增 JSON/TOML graph、组件工厂注册、只读计划／节点诊断和可编辑 graph starter。

默认旧 Agent／sequence 的请求摘要、local-4 Manifest、ExecutionStore v1 和原有 starter 文件保持兼容；工作流组件通过 Graph 入口启用。Graph 增加工作流 Manifest，dev9 不能继续这些新 Run。并行、循环、动态 Plan、ChildRun、通用异步自定义节点、流式数据编排及完整 M1 仍未交付或未验收。

## 0.1.0.dev9 — Unreleased

新增 ModelCapabilities、StreamingModelProvider 和 ModelStreamEvent。Chat Completions 支持 temperature/top_p/stop/seed 和 SSE；默认 identity 保持 dev8。流文本为临时展示，工具参数只在完整结束/JSON 校验后返回，Engine 仍独立接收完整响应。可选纯请求预检在预算预留和实际调用前执行，旧 Provider 保持兼容。

新增原生 Anthropic 文本/客户端工具及 Gemini 文本协议，认证、历史、生成参数、用量与流式归一化。DeepSeek 非思考 preset 明确关闭 thinking，采用对应地址/凭据和 max_tokens。Gemini 工具、opaque thinking continuation、server tools 和多模态不支持；不静默丢弃不可表达的命名/推理历史。

新增声明式模型 adapter 和独立 model starter；占位与非法配置在创建执行库前拒绝，密钥仅经显式参数/环境取得。独立 Review 修复空参数 delta、SSE 错误标记、畸形响应和原生历史丢失；关闭工具能力时也拒绝模型擅自返回工具。

保留 local-4、ExecutionStore v1、旧调用摘要和离线模板。协议 fixture 与安装恢复有本地证据；线上厂商/型号兼容、真实模型质量、分支并行、多 Agent、MCP/沙箱和 Temporal 仍未交付或未验收。

## 0.1.0.dev8 — Unreleased

新增公共 ExecutionEngine／RuntimeDiagnostics 和独立 RunDiagnostics，CLI 不要求 LocalEngine 继承关系或 .store。KnowledgeContextPort 支持直接实现知识流程；RecallPlanner 可以按 Agent／输入生成查询，实际计划保存到模型 Action，未知重试保持原查询和快照。MemoryRecallPolicy 保持配置 DTO。

新增不可变 RuntimeProfile／RuntimeCatalog、严格 JSON／TOML 加载、显式 ComponentRegistry、RuntimeBuilder 和资源管理。默认组件可声明装配；配置不动态 import/eval，自定义适配器由应用注册。Chat 凭据通过环境变量名称引用。附属资源在引擎停止后清理，失败保留重试句柄；不完整 close 不能释放归属或确认完成。

ProfiledEngine 按保存的 profile 身份恢复旧任务，默认版本仅控制新提交。回执查询先于新配置装配；缺失或改写原配置拒绝继续，无 profile 的旧 Run 要显式 legacy_factory。新增 --config、run --spec 及独立 config 模板，保留原 oncall/rag 路径。

默认 local-4、执行 Schema v1、请求摘要及 dev7 Manifest 不变，仅显式 profile/planner 增加身份。Catalog 不归档代码或外部数据；Graph／并行 Workflow、MCP／沙箱、多 Agent、模型流式／能力协商、Temporal 和完整 M1 验收仍未交付。

## 0.1.0.dev7 — Unreleased

新增可显式启用的 `MemoryRecallPolicy`、分页 `RecallQuery/RecallPage` 及同步／异步端口。内存／SQLite 后端限制候选数与返回字符量，Session 高水位保持完整消息顺序，事实 generation 固定分页集合；超大记录跳过并推进。旧后端通过 Legacy 桥接，明确标记全量读取，Threaded 桥保留真实线程归属。

新增独立 KnowledgeStore／Retriever／EmbeddingProvider／VectorIndex：内存和 SQLite 知识库提供 CAS、TTL、文档分块、范围隔离和删除版本；默认 LexicalRetriever 支持中英文词项，向量实现显式注入 Embedding 并作真实 cosine 排序，当前为本地线性检索。旧向量命中需回读权威来源并校验版本与摘要。

Engine 固定可选召回／知识配置，保存原引用与最终请求快照。每次实际模型派发前复核事实和知识，异步读取结束后复核全部已知有效期。未知模型重试拒绝已失效来源、保留原快照及预算；已收到响应直接采纳。新增可编辑 `ralf init --template rag`、源码示例及接入教程；不增加运行依赖或隐藏收费调用。

保留 local-4、ExecutionStore v1、默认 Manifest 和调用方摘要。未启用新能力的 dev6 Run 可用原配置续跑；启用新组件须保持原配置，不能把新默认策略加到旧 Run。Redis／PostgreSQL／托管向量库、自动语义记忆、多 Agent、MCP／沙箱、容量、并行与 Temporal 仍未交付，完整 M1 和真实模型质量尚待验收。

## 0.1.0.dev6 — Unreleased

尚未公开发布。本轮组件与两个接收／采纳窗口已通过本地回归；完整 M1 未完成。

### 新增

- 公开 Harness、NativeHarness、ModelRequest／DecisionProposal 及 ToolExecutor、PythonToolExecutor、DispatchEnvelope／EffectObservation；默认装配保持简洁，自定义 identity 固定到 Manifest。
- 模型完整响应与 handler／执行器核验观察先独立接收，再分别执行 DecisionCommit／ResultCommit；receiver commit 后的恢复、取消和精确结算由真实进程回归验证。
- 源码离线 execution_components 示例，展示按 Agent 的策略与受审批业务执行器，以及顺序 Workflow。
- CLI inspect 展示等待采纳的耐久证据，区别于未确认写效果。

### 边界修复

- 固定真正调用的 Provider／Executor 对象并在调用前和接收后复核身份，防止注册表替换掩盖实际组件配置漂移。
- 意图保存后的未开始调用明确记录 not_dispatched，并释放本次预留；历史未知 Attempt 仍可阻断／核验，不让零结算重试覆盖真正派发的费用。

### 兼容与范围

内核升级为 local-4。dev3–dev5 的 local-3 Run 仍可观察／取消／人工核验，继续必须使用原版本和原配置，不自动迁移；dev3 起的请求摘要和 SQLite Schema v1 不变。人工 reconcile 仍为命令去重与结果同事务。真实模型质量、RAG／向量适配、容量控制、并行、MCP／沙箱与 Temporal 未因本轮组件分离而交付。

## 0.1.0.dev5 — Unreleased

尚未公开发布，M1 仍为核心预览。

### 新增

- 独立离线 Agent 项目入口 `ralf init DIRECTORY`，生成项目可使用安装的 SDK，不依赖源码 examples。
- CLI 只读 `inspect` 诊断和全局 `--format text` 可读输出；默认 JSON 保留。
- 首次使用、恢复、常用 API 与发布指南，以及安全报告政策。
- M1 验收、LangGraph 对等比较和外部采用协议；20 个任务原型与 JSON Schema 为待实现的评测规格，没有真实模型成绩。

### 修复

- 初始化拒绝替换当前工作目录，避免 `ralf init .` 成功后同一 Shell 无法找到生成的应用；其他新／空目标仍原子生成。

### 兼容与范围

保留 dev4 运行时协议、local-3 内核身份及 dev3 调用方摘要；合法 dev3／dev4 Run 和回执保持兼容。本轮集中改善首次使用和诊断，未新增 Temporal、多进程、MCP 或企业能力。

## 0.1.0.dev4 — 2026-10-05

### 新增

- `LocalEngine.wait_for_threads()`，用于服务关闭前等待框架管理的真实同步调用。

### 修复

- 同步授权策略仅允许返回 None；上下文管理器、布尔、容器和其他非 None 返回值在工具执行意图前拒绝。
- 线程工具、核验函数和 ThreadedMemoryAdapter 的真实完成独立于 Task；取消全部 Task 或关闭循环不会提前释放 Coordinator。
- Store 关闭失败后旧 Engine 停止其他操作并保留租约；安全重试关闭。Store 已关闭而租约释放失败时只重试释放。

### 兼容与范围

保留 local-3、SQLite Schema v1 和 dev3 调用方请求摘要，合法 dev3 Run／回执可继续使用。曾返回 True／False 等值的 policy 需改为返回 None 或抛 AuthorizationDenied。M1 尚未完成：Harness／ToolExecutor 分离、独立响应／效果回执持久化窗口、容量与分页召回、Temporal 探针及真实模型质量验证仍待交付。

## 0.1.0.dev3 — 2026-10-05

- 固定 SQLite 路径与文件身份，拒绝硬链接，避免别名绕过同一数据库的 Coordinator。
- submit 请求身份与首次解析 Release 分离，配置变化后重复原请求仍返回原回执。
- 公共 final_output 边界拒绝缺失／空白模型结果，保留合法 Schema null。
- 会话保存后复核固定后端，释放已完成 Task／Run 锁，统一验证长期记忆过期时间。
- 拒绝直接异步和 generator 授权配置，以及同步策略返回的 awaitable／generator；dev4 进一步收紧为唯一 None 返回契约。
- 内核身份升级为 local-3；自动迁移尚未实现。dev1／dev2 Run 的继续执行和旧 submit 重放需要原版本与配置。

## 0.1.0.dev2 — 2026-10-05

- 显式 ExecutionStore、CoordinatorLease、ContextBuilder 及同步／异步记忆扩展端口；自建 Agent 使用可信 CLI factory 恢复。
- 修复晚到结果／取消竞态、固定历史成本结算、可变工具配置与后端身份、上下文真实选择记录。
- 增加打包与已安装 CLI 验证，整理扩展与实现范围。内核身份 local-2。

## 0.1.0.dev1 — 2026-10-05

- 原生 Agent、顺序 Workflow、SQLite 执行日志、模型／工具提案采纳、审批／取消／未知效果核验、整数 credits 预算。
- 内存和 SQLite 会话／长期事实、离线 Demo、真实进程崩溃恢复测试、基础 CLI 与架构契约。
- 初始 M1 核心预览；后续修订继续完善可靠性和扩展边界。
