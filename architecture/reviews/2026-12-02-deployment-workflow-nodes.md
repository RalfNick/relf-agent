# Temporal 部署准入的受管理异步节点

开发源码通过 `enable_deployment_workflow_nodes` 显式接通公共部署准入 v2 与
`GraphNode(executor=...)`。SDK 和 Profile 共用同一布尔配置。原发布仍可沿
默认路径执行。选择新能力时，发布指纹纳入节点请求协议、注册和容量实现。

静态图、Team 和动态 Workflow 内的嵌套图继续由同一个根 Run 持有部署额度。
节点是原 Parent 调度的私有 ToolAction 子 Run，实际父执行、原请求、Scope、
注册身份与版本继续参与核对。Registry 和各 Workflow 的 History 分别持有
原容量与执行证据。等待审批或效果回执确认时继续占用根额度，直到原树结算。

## 证据

- 在本机 Temporal Server 1.32.0、CLI 1.9.1 与 temporalio 1.37.0 上验证了
  独立静态图及 Team／动态 Workflow 中的嵌套图。每项在单根额度下等待原审批，
  停止并重启 Worker，从相同命令找回原 Run 和回执。延迟效果回执确认时额度
  仍被占用，驱动原节点后复用原效果并释放额度。重复批准只执行一次业务写入；
  下一轮在批准前被取消，写入次数保持不变。
- 源码与隔离 wheel 同组各 **192 passed**、无跳过。文档中的 TOML 片段通过安装包装配检查，
  并对照默认关闭的发布。安装与归档包含的 523 个包文件一致。
  另有源码与隔离 wheel 各 **113 passed** 的部署 Registry、策略、认领和装配离线回归。
- 使用相同字节对照 temporalio 1.35.0 和 1.37.0，共 **12 份实际 History**，
  包括新图／Team／动态 Workflow 的根 Run、节点 Run、Registry，以及三份此前
  部署准入文本 Session History。核对节点的原根归属、请求摘要、一次工具调用
  和两次效果回执确认尝试。
- 本地诊断 wheel 为 `0.1.0a8+deploymentnodediag.1`，SHA-256 为
  `c69cc629bdaf9b1fe49923694eb6bc57ccaa04517ec4590e22d3ecf69443a7ae`。
  wheel、回放脚本和逐份哈希在 `dist/framework-deployment-node-verification`，
  实际服务日志在 `dist/temporal-integration-20261126` 对应
  `framework-deployment-node-*` 目录。

保留首轮失败。注入回执延迟后，测试由持续查询改为等待原 deferred 回执并显式
驱动原子 Run。另有四个原测试夹具未模拟 Workflow 时钟，上一版 wheel 可复现，
只修正夹具。源码整组探针的子进程还曾加载上一个安装包。夹具会清理环境变量，源码复验改用独立
环境固定源码导入路径。各次运行使用原服务测试期限。

Session、Coding composition 及 executor 图上的 parent completion 继续独立验收。
本地回放证据覆盖确定性，运行中的旧部署仍使用各自已固定的 Release。
