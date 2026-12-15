# Team 图片委派验收

独立根 Team 使用 `TeamSpec(image_members=(...))` 固定可接收原图的直接 Agent。
成员别名去重并规范化，未配置图片成员的 Team 提交 `VisionInput` 时会返回
校验错误。策略收到文本任务、成员结果和原有状态字段。实际委派时只给授权的
成员输入追加图片，按原调用和预算协议创建子 Run。顺序策略生成的对象输入仍作为
子 Run 的业务输入，模型消息用其规范 JSON 文本与图片构建。公开诊断和事件省略
请求中的图片，持久记录保留恢复所需的快照。

Temporal 通过 `enable_vision_teams` 显式选择独立的 `team_vision_protocol=1`。
已有文本 Team 和图图片 Release 的兼容性由相同 History 回放核验。

## 验收环境与结果

- 本机 Temporal CLI 1.9.1／Server 1.32.0，执行使用 temporalio 1.37.0。源码与隔离安装各通过 160 项，无跳过。用例覆盖 Local 重开 SQLite、Temporal 替换 Worker、顺序与 Supervisor 委派、变更图片的提交冲突、重复审批和图／顺序 Workflow 回归。
- 同一组 12 份 History 在 temporalio 1.35.0 与 1.37.0 回放通过。包括顺序 Team 3 份、Supervisor Team 4 份、前批带图静态图 4 份，以及前批 wheel 生成的纯文本 Team 父 History 1 份。
- 核对两类 Team 读图成员的启动请求及批准前后两个模型 Activity，图片与父 Run 原始请求一致。其他成员的启动请求和模型 Activity 均无图片。检查顺序策略的原 JSON 输入在两次模型请求中保持一致。
- 本地诊断 wheel 标记为 `0.1.0a8+visionteamdiag.1`。SHA-256 为 `14f09b128b925e97fe7d9d9f87b86464c49a913bb6598444f9a8459066f29534`。制品、Histories 和校验记录位于 `dist/framework-vision-team-verification`。

本批使用离线模型夹具。真实视觉模型质量、动态编排媒体路由、Team Session
图片入口及媒体保留治理仍待验收或实现。
