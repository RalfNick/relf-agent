# 原生结构化输出与受管理模型的拒绝回执

Claude Messages、Gemini GenerateContent（文本与函数两个适配器）和 OpenAI Responses 收到完整回复后，会用固定 Schema 验证最终文本。原生适配器以明确的 Schema 拒绝交付已知用量。Local 和 Temporal 在原 Model Action 保存拒绝回执，结束 Run 并结算该 Action 的执行额度。无效正文、解析异常细节和工具建议不会进入决策。

Responses SSE 先核对事件顺序、增量片段和最终帧，读完整条流后才校验 Schema。片段冲突或终帧后的非法事件仍按传输证据不足处理。JSON object 模式沿用原处理。

受管理的摘要和记忆选择也沿各自原接收阶段记录同一拒绝证据。摘要采用已固定的回退上下文，选择失败不会生成 Facts。已有独立额度凭原回执结算。Local 保存在原上下文或记忆阶段日志，Temporal 通过既有 Activity 返回与 History 保存。业务 Run 可按原策略继续。

## 验证

修复前，四个原生适配器以普通响应和 SSE 运行，分别输入类型不合规与 JSON 不完整的正文，共 16 项复现未知模型尝试。Responses SSE 片段冲突和非法尾帧两项对照按未知处理。Local 和 Temporal 的摘要、记忆四条路径均复现已收到拒绝却继续占用额度。首次探针遗漏 Local 工具注册表和 Gemini 函数所需的显式续接设置，随后补齐夹具。

源码和隔离安装各运行 360 项。第一次运行分别通过 350 项和 352 项，其中适配器、模型回执和受管理阶段共 332 项全部通过。四种原生适配器各经过一次真实 Worker 重启，均复用原拒绝回执且模型仅调用一次。四份新 History 和前一轮四份函数式拒绝 History 在 SDK 1.35.0 和 1.37.0 上通过相同字节的回放。

首次全组测试的失败集中于两个旧的跨进程服务模块。源码的 `file-parallel` 在原等待期限内仍处于运行中，按原期限串行复验通过。记忆用例的回放失败在上一版冻结包也能复现。四份留存 History 在两个包和两个 SDK 的组合中，用 `ReplayNamespace` 回放均失败，传入原 `client.namespace` 后均通过。测试夹具的四处回放入口现已传入原 namespace，原测试期限和断言保留。源码和隔离安装的完整记忆服务模块串行复验均为 16/16。按测试身份合并首次通过和串行复验结果，源码和隔离安装各完成 360 项的覆盖。原失败及复验分别保存。

四个原生适配器的八组默认和 Schema 配置与上一版 Provider 指纹一致。所比较的 Local Release 清单仅有临时 SQLite 存储资源路径差异。

诊断 wheel 为 `relf_agent-0.1.0a8+unified.20261201.1.nativeschemareceiptdiag.1-py3-none-any.whl`，SHA-256 为 `a807b45dfc7bed93711029bfce817c4e0477e84f803f764d201e721c44b28b8c`。测试使用固定模型回复。
