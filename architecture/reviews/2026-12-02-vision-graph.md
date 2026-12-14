# 静态图 Workflow 图片路由验收

`GraphNode(include_images=True)` 只接受使用默认 `ValueRef()` 的 Agent 节点。
`VisionInput.text` 是图计划、调度器、分支条件和状态映射的根输入。Local 并行图
按已固定的计划向对应节点执行视图提供图片，原图保存在根 Run。若自定义编译器
增删图片接收者或改写已声明的接收节点，Local 在接受请求前拒绝。Temporal 由
原父 Workflow 启动读图子 Run，通过独立的 `graph_vision_protocol=1` 固定发布。
普通文本图与顺序 Workflow 保留既有行为。事件与工作流诊断省略请求内嵌图片。

新增用例覆盖声明校验、文本兼容、Temporal Profile 独立开关、Local 编译器路由
校验和三个执行场景。Local 串行及并行重开 SQLite，Temporal 更换 Worker 后以原
Run 引用和原审批恢复。重复提交返回原回执，变更图片触发同一命令的幂等冲突，
重复批准返回原回执且效果只确认一次。读图节点前后两次收到同一原图，独立文本
分支和汇总节点收到各自的纯文本输入。

首次整组运行在 Temporal 父诊断中发现子请求图片泄露。修复过滤诊断中的请求
图片，原 History 继续保存恢复所需数据。该轮也包含已有的 Workflow Node 进程
测试，该夹具启动的子进程加载了已安装包，父测加载源码，包路径断言失败。
保留原日志 `framework-vision-graph-source-fixed-selectors/pytest.log`。
统一父测和 Worker 的包来源后，同一旧审批用例与编排回归在源码和安装环境
各通过 21 项。

主回归使用本机真实 Temporal CLI 1.9.1／Server 1.32.0 及 temporalio 1.37.0。
源码和隔离安装 `0.1.0a8+visiongraphdiag.1` 各通过 248 项，零跳过。
诊断 wheel 的 SHA-256 为
`64ba0c4f82a74a4e50b55da51ad21856b909ec4948df809af2b01ffb9bca73a5`。

同一组 7 份已保存 History 使用 temporalio 1.35.0 和 1.37.0 回放通过。
包含本批图父 Run 和三个子 Run、前批带图顺序 Workflow、旧版纯文本顺序 Workflow
和旧版纯文本静态图。核对读图子 Run 的两次模型 Activity 均携带原图，其余两个
子 Run 的启动请求和模型 Activity 均没有图片。逐份 SHA-256 与本地诊断 wheel
校验记录位于 `dist/framework-vision-graph-verification/SHA256SUMS`。

本批使用离线模型夹具。真实视觉型号、Team／动态规划媒体路由、图 Session、
HTTP 图请求和媒体保留治理仍待验证或实现。
