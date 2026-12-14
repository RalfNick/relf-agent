# 图片 Artifact 跨轮复用验收

`ImageArtifacts` 借用宿主固定 Scope 和命名空间的 `ArtifactView`，用已有 `ImagePart` 格式保存图片。加载前验证整组引用，再通过原存储口检查内容、物理后端和固定回执。生成的 `VisionInput` 由已有 Run／Turn 协议接受。

- 内存、SQLite、文件及异步替换夹具通过引用序列化、内容去重和图片顺序检查。
- 跨 Scope、后端或命名空间的引用在后端读取前拒绝。总大小过限不会启动后端读取。内容变动和读取中到期会失败。
- Local 和本机 Temporal 实际 Session 首轮持久保存截图。第二轮重开 SQLite Artifact 库，按原引用加载旧图，再加载另一张图。待审批后删除两份 Artifact，重开 SQLite Run 存储或替换 Worker，继续同一 Run 并使用同一审批回执。工具只执行一次。
- 核对 Temporal History 后确认比较 Run 保存两张图的内容，审批前后的两次模型派发使用相同的原图与顺序。

源码和隔离安装各通过同组 219 项且无跳过。本机服务为 Temporal Server 1.32.0。相同五份 History 在隔离安装中分别通过 Temporal SDK 1.35.0 和 1.37.0 回放，包括本轮两份 Run 与协调器，以及历史图片和文字 Session。

诊断 wheel 版本为 `0.1.0a8+unified.20261201.1.imageartifactsdiag.1`，SHA-256 为 `d2c1595df63c72d8bd3fe75e0683b524d242a3b82ca2bee174de6d48e0de036f`。519 个 Python 文件与源码对应，暂存树仅调整版本常量。安装元数据、Python 和 CLI 版本一致。自动媒体历史、适配对象存储及真实视觉模型质量继续独立验收。

[SDK 用法](../../docs/vision-inputs.md#用-artifact-在后续-turn-复用图片)
