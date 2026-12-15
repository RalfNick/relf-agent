# 顺序 Workflow 图片输入验收

根 `WorkflowSpec` 接受现有 `VisionInput`。首步在实际模型派发前附上原图，后续步骤使用
前一步已采纳的结果。Local 固定带图 Run 的工作流协议，Temporal 通过显式发布选项
`enable_vision_workflows` 固定 Worker 和客户端使用的 Release。

- Local 与实际本机 Temporal 均运行视觉检查、人工审批、纯文本报告三个环节。SQLite 重开
  或 Worker 替换后延续原 Run，换图重提原命令发生冲突。重复批准返回原回执，工具各执行一次。
- Temporal History 记录首步两次模型请求使用同一图片。第二步的模型请求只包含首步的
  已采纳文字结果。Local 的独立绑定序列冒烟和 Temporal 绑定请求规范化也通过。
- TOML 装配会发布新选项。省略选项或显式设为 false 得到相同默认 Profile。旧配置可继续
  处理普通输入，拒绝未声明能力的图片 Workflow。

源码和隔离安装各通过同组 289 项且无跳过。用上一版独立 wheel 在本机 Temporal 生成
纯文本两步 Workflow History。该文件与本轮图片 Workflow 及另外三份新旧 History
一起用 SDK 1.35.0 和 1.37.0 回放，五份文件在两组结果中的 SHA-256 一致。

本地诊断包版本为 `0.1.0a8+unified.20261201.1.visionworkflowdiag.1`，SHA-256 为
`5e5366669ec2822b4c84d25ec5d31fbd814b95ec4e724c64baaa8a3138533f79`。520 个 Python
文件与源码对应，打包暂存树仅调整版本常量。安装元数据、Python 和 CLI 版本一致。
真实视觉模型、图节点媒体路由及线上部署继续分别验收。

[SDK 与 Profile 用法](../../docs/vision-inputs.md#用顺序-workflow-检查图片并生成报告)
