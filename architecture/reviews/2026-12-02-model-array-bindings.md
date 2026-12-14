# 模型 DAG 的有序数组与 Temporal 结果采纳

`ModelDAGPlanner(array_bindings=True)` 在原单决策、无工具的 Planner 子
Run 中声明递归绑定 Schema。SDK 与 Profile 工厂使用同一构造契约。不启用
该设置时的普通 Release 及既有默认批量 Release 逐项相同。项目原有 DAG
提案校验继续负责来源、依赖、绑定数量和嵌套上限。[使用方式](../../docs/dynamic-dag.md#模型规划中的有序数组)

评测入口可用 `--array-bindings`，用例 oracle 的 `items` 逐项比较来源、
顺序及常量。同时验证可判定的输入 Schema 约束。冻结默认用例数据保留。
诊断 wheel 的 CLI 在 checkout 外接受一个自定义数组夹具，结果为 1/1，
`model_quality` 为 null。[评测方式](../../docs/planning-evaluation.md#评测有序数组)

## Temporal 结果与恢复

首轮真实 Temporal 验收发现普通动态 DAG 虽已计算出声明输出，原默认完成
验证只收到各子 Run 的结果。因此模型计划的外层数组丢失，无汇总的旧数组
分发也会直接返回最后一个子值。新版本在显式数组绑定输出处记录
`ralf-dag-array-result-v1`，通过原验证 Activity 传递已计算输出。新
History 已逐项核对验证输入；上一隔离包记录的相同单项分发仍保留其原标量
结果和 Activity 请求形状。

`TemporalParentWorkflow.run` 的 Coding Worker 指纹变化已核对。原纯
History 指纹逐项相同，原 Coding Release 继续使用匹配的冻结 Worker。
本轮没有执行原 Coding 任务或替换冻结制品。

## 验收

- 源码与隔离安装同 304 个离线用例，各 299 通过、5 个服务条件跳过。
  其中覆盖 SQLite 重开、原命令恢复、重复审批以及模型提案仅提交一次。
- 源码与隔离安装各 3 项本机真实 Temporal 测试通过，覆盖模型数组计划
  Worker 替换、无汇总数组分发及静态图回归。上一诊断 wheel 的独立
  单项分发复现通过，两代测试服务均正常清理。
- temporalio 1.35.0 与 1.37.0 均回放同一批 75 份 History。逐份核对
  事件数和 SHA-256，包含上一版本记录的标量分发结果。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.16`，SHA-256 为
  `1e8191452baaff5b1ad2ae44f7f8dd6bca04e970e8921a7302dfc08206b9b847`。
  525 个包文件逐项一致，`pip check` 通过，两组共 8 份冻结原制品通过
  原 SHA-256 校验。

早期本地夹具修正了模型响应封装、Planner 计入步骤上限，以及嵌套审批
入口。隔离离线首轮缺规划夹具 JSON，同包补齐后 299 项通过。上一包的
首轮复现继承了父 checkout 的 pytest 搜索路径，采用独立 pytest 配置后
得到旧 History。产品回归首轮的结果错配及上述隔离失败日志均保留。

证据在工作区 `dist/framework-model-array-bindings-final/` 和
`dist/temporal-integration-20261126/framework-model-array-bindings-*`。
本轮为离线模型夹具及本机执行契约验证。线上模型质量、Ubuntu
remote-contracts 和公开交付各有独立验收范围。
