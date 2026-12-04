# 混合节点图的跨轮原生模型历史

通过原 `enable_workflow_node_sessions` 和 `CompleteModelHistory(scope="session")`
选择混合图的原生模型历史。普通和部署准入模式都可使用 History 或外置 Session 树。
原模型策略负责完整帧的装配，原执行权威负责审批、效果回执、保存与发布。

Agent 依旧使用固定的图声明路径、发布身份和原生帧。executor 只沿原子 Run 执行，
原输入、配置、Action 和观察标识参与结算。已发布历史、外置根快照和 Agent 谱系均
留在原 Agent／Parent 路径。Coordinator 仍要求原请求相符、后代完成且根成功。部署
准入还需接受原根退休证据。外置库的物理候选和已发布历史仍按既有协议区分。

## 本地验收

- 首轮源码探针 5 项通过。四种混合图场景分别对照普通或部署准入，以及 History
  或 SQLite 会话树。每项在批准前更换 Worker，重复批准后完成两轮，随后取消第三轮。
  核对两轮 Agent 的 stream 相同，第二轮收到第一轮的完整签名、消息和工具结果，
  executor 子请求保持原观察标识和空的会话历史。取消轮无额外业务写入。
- 源码与隔离 wheel 并行执行相同的 325 项回归，各通过 324 项。新增取消用例
  两组均通过：Agent 已写入物理候选、下游 executor 尚待审批时取消，后续轮次读取的
  已发布原生历史为空，根会话只保存成功轮次，业务只发生批准后的写入。
- 并行两组各有一项部署准入加 SQLite 场景失败。源码的第二轮根 Run 在 45 秒观察
  结束时仍在运行；隔离安装组在第三轮取消后的 Session 状态查询触及 220 秒用例期限。
  两组的第二轮根 History 分别记录了 2 次和 5 次 executor 子 Run `observe` Activity
  的 10 秒 Start-to-Close 超时。原 pytest 日志和从服务库提取的时间线均已保留。
- 同一隔离 wheel 串行重验该用例，146.79 秒通过，沿用 10 秒 Activity、45 秒观察
  和 220 秒用例期限。本地串行功能验收通过，并行负载下的部署准入时序仍待稳定性验收。
- 隔离安装从文档 TOML 组装四种 Profile。523 个包文件与阶段源码及隔离安装一致，
  仓库源码仅在诊断版本号上与制品不同。
- temporalio 1.35.0 与 1.37.0 对相同的 30 份 History 回放通过，包含本批 26 份
  原会话、父子 Run 及 Registry History，以及上一批 4 份外置 Session 树 History。
  两组逐份核对 SHA-256。统一候选和首轮冻结目录的 8 份原制品也通过原 SHA-256 核对。
- 本机 Temporal CLI 1.9.1／Server 1.32.0，实际测试使用 temporalio 1.37.0。
  签名由离线模型夹具生成，外置数据使用 SQLite。
- 本地诊断 wheel 为 `0.1.0a8+nodesessiondiag.6`，SHA-256 为
  `d5d172fb341c643cc5fc31cd254fae4b8dcae9387bab0df4a85bd885110aef1c`。
  制品与回放日志位于 `dist/framework-workflow-node-native-session-verification`，
  活体测试日志位于 `dist/temporal-integration-20261126` 的对应目录。

Coding composition、executor 图的父流程完成验证及不同厂商的真实签名验收仍按
各自的验证范围推进。

## 部署准入并行复验

原失败定位到父 Run 在第二轮读取 executor 状态。旧路径分别核验父 Run、子 Run 和
两次祖先投影，一次观察累计读取同一 Session Coordinator 的接纳 History 八次。
这条链路保留原始 SDK 事实，其中 Session 来源的重复读取可合并。

已选择节点 Session 且子执行 epoch 已固定时，executor 观察复用原分组只读核验。
请求、发布身份、父子关系、命名空间、Registry 持有额度和 SDK 子执行信息仍从原入口
读取，并刷新父边的固定记录。在读组返回前，重新从 Coordinator History 和已持久接纳的
命令校验原 Session 来源。观察中发生原身份变化会拒绝结果。尚未固定子执行 epoch
时，沿原控制路径提交一次 epoch 登记。注册、取消和恢复沿用各自的原路径。

源码与隔离 wheel 并行执行相同用例，分别通过 423／424 项和 424／424 项。
部署准入加 SQLite 场景中，两组均无 executor 观察 Activity 超时，最长成功观察
分别为 2.544 秒和 1.864 秒。源码在首轮根会话保存时触及 45 秒观察期限，
随后记录 Session 资源关闭不完整。原日志与服务 History 保存在
`dist/temporal-integration-20261126/framework-workflow-node-observation-*`。
保留 executor 修复后，源码停止并行服务并按原期限串行重验该用例，113.19 秒通过。
跨 Worker 重连、重复审批、两轮签名历史续接、取消第三轮及资源关闭均完成。

同一路径扩展到 Agent 子 Run 后，虽然接纳 History 的读取次数也从八次降至一次，
最长成功观察却从 4.392／4.148 秒升至 9.456／7.979 秒。两个并行组均有两项失败，
分别出现在部署准入的轮次等待和普通 SQLite 会话的关闭。服务同期记录了 SQLite
锁争用，无法将全部延迟归因于这一改动。已撤回该扩展，保留原日志和诊断 wheel
`0.1.0a8+nodesessiondiag.8`。

当前定向回归覆盖 executor 读取次数从八次降至一次、诊断读取期间的原身份漂移，
以及未固定 epoch 时的原登记。采用的诊断 wheel 为 `0.1.0a8+nodesessiondiag.7`，
SHA-256 为 `9fe7eedec2a7f15db08c225974aac2147e9df4c1fdb83f6b6b59945f59912aba`，
523 个安装文件已逐一比对。

使用该安装包对 56 份原 History 回放通过，包含优化前后的混合图会话及外置
Session 树的兼容记录。temporalio 1.35.0 和 1.37.0 使用逐份相同的 History 哈希。

## 接纳读取与关闭顺序

从上一次失败的已停止服务库核对 Activity 时间。第一轮根保存到第 57.19 秒才进入
检查阶段，实际写入 Activity 用时 0.52 秒。父 Run 对 Agent 的 16 次观察累计耗时
33.51 秒，与 Agent 执行重叠。单独运行时同一轮 10 次观察累计 18.93 秒，根保存
在第 39.22 秒开始。业务存储写入的耗时不足以解释原轮次超时。

在已选择节点 Session 的部署准入路径，Registry 记录、原运行身份和启动数据仍逐项
读取。原 Coordinator 接纳证据在这些只读步骤结束后独立验证一次。验证前后核对
SDK 句柄工厂、命名空间读取、解码器和验证入口。定向回归使用原 Registry、原父
Run、原始启动时间及 SDK 接纳事件，覆盖 History 从两次减到一次，以及固定 SDK
入口或原 Coordinator epoch 变化后的拒绝。旧 Session 配置的核验路径保留。

测试夹具现在在 Worker 仍轮询时等待 Session 结束回执，由宿主最终检查关闭；
原始用例错误和关闭错误同时发生时一并保留。业务 Run 的等待和 Activity 期限沿用
原值。三个复现分别记录在本地 `start-binding-red.log` 和 `fixture-drain-red.log`。

本地诊断 wheel 为 `0.1.0a8+nodesessiondiag.9`，SHA-256 为
`5dbe950d344dc564004555d55579572d5a621ff29501fcfb2eab559d3d8b00c1`。
523 个安装文件已逐一核对。此前的诊断制品和失败日志保存在各批验收目录。

首次并行回归，源码与该 wheel 各通过 431／432 项。两组均完成部署准入 SQLite
用例的业务步骤并保存原 History，第一轮根会话保存完成于根启动后 35.92 秒和
36.43 秒。唯一失败在测试宿主清理。新夹具过早关闭 Session owner，导致部署
owner 关闭时拒绝其已关闭的 Runtime。原失败保留，夹具恢复部署 owner 先正式关闭
的顺序，并继续在 Worker 停止前排空 Session 结束回执。后续夹具复验使用同一 wheel。

修正夹具后，源码和同一隔离 wheel 并行执行相同的 13 项定向回归，全部通过。
两组均核对跨 Worker 重连、重复批准、两轮签名历史、第三轮取消、根退休和两个
Worker 的关闭。普通 SQLite 场景再次验证在下游待批准时取消，下一轮不会读取
Agent 已写入的未发布记录。两组本机服务均正常停止。

同一 wheel 在 temporalio 1.35.0 和 1.37.0 上回放 82 份不同 History，逐份
核对两个 SDK 的输入 SHA-256。证据覆盖三批混合节点会话及外置树旧记录。
统一候选和首轮冻结目录共 8 份原制品通过原 SHA-256 校验。
