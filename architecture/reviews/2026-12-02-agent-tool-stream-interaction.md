# 专家运行树的增量、审批停点与续读

主 Agent 的 Profile 可在其原生模型 Provider 外装配现有流式包装器。
文本和显式开启的函数参数增量由原模型 Attempt 发布。专家执行期间的
工具进度由专家子 Run 发布。运行树根据各自原事件序号读出这些记录。
主 Agent 的原完整响应在接收之后才可由 Team 采纳为专家委派。
[配置及接入](../../docs/orchestration.md#跟读主-agent-与专家的进度)

本地和远程树订阅可用 `stop_on_control=True`。发现原人工操作目标后
再检查一轮已提交事件，排空后返回原控制视图和最后交付游标。继续执行使用
原所有者的显式命令。远程复用已有树分页和交互查询。
[SDK 观察](../../docs/agent-stream-updates.md#在需要人工处理时暂停观察) ·
[远端观察](../../docs/http-events.md#pause-tree-observation-at-a-control)

首次 Temporal 探针的模型增量和子 Run 审批均已入账，但 25 秒观察超时。
该实现借用了 `wait_for_control(0)`，而 Temporal 在零期限走缓存路径。
订阅改为在原读取期限内主动观察一次状态和原控制目标，保持既有公开等待
期限。固定 25 秒停点重新通过。另保留不完整 SSE 的关闭夹具调整，
在确认专家未派发后显式取消原未决 Run，原关闭规则成功完成。

初轮并发回归保留源码 163 通过、2 失败、2 个夹具错误，隔离安装
159 通过、1 失败、7 个夹具错误。两边的旧冷重启夹具在控制目标刚出现、
原 Drive 尚未退出时关闭服务，触发原宿主取消。夹具现显式等待已托管
Drive 停稳后保存交互视图。另有旧远程树的读取超时及回环 HTTP 夹具
的 5 秒启动超时。保留所有失败日志和原测试期限。

第一次串行源码回归为 166 通过、1 失败。冷重启与回环 HTTP 用例已通过。
旧 Responses 流的最后一个工具参数片段缺失。读取原本机 Temporal 数据库的
History 确认，该 Attempt 的完整模型 Activity 回执已提交，展示报告为
`publisher_error`，测试期待的完整片段数未达到。保留该 History 和原期限。

## 本机验收

- 在 Python 3.12、Temporal Server 1.32.0／SDK 1.37.0 和 PostgreSQL 16.16
  的本机环境下，源码与隔离 wheel 最终分别串行通过同组 167 项，零失败、零跳过。
  复验保留全部测试和原期限。隔离包另在 SDK 1.35.0 通过新专项。
- SDK 1.35.0 和 1.37.0 各回放同一批 44 份旧 History，
  逐份核对原事件数和 SHA-256。
- 新专项覆盖完整原生 Chat Completions SSE 组装、非权威模型函数增量、
  专家工具增量、SQLite 重开、实际 Temporal Worker 替换和 History 回放。
  主 Agent 流被切断时仍可观察已记入的片段，专家未派发。
- A2A 专项覆盖原审批视图和单记录分页，从最后交付游标续读，以及读取
  停点期间由另一消费者批准时继续交付后续事件。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.38`，SHA-256
  `3ee6468fb35a9fb1d613e03b5bd8491bd95c068d8e85d721556de143dcb5f16d`。
  531 个产品文件在归一化诊断版本号后逐项匹配源码与安装目录。
  未选流的主 Agent Provider、普通 Temporal、Coding Worker 和纯 History
  发布身份对照通过。原冻结制品摘要校验通过。

原始探针、隔离安装和新旧记录在
`dist/temporal-integration-20261126/framework-expert-stream-*/` 与
`dist/framework-expert-stream-verified/`。真实模型质量、Ubuntu 和跨宿主
服务验收仍需单独完成。
