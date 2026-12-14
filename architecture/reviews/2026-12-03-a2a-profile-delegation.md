# A2A 委派的 Profile 装配

Local 和 Temporal 的异步 Builder 注册 `tools/a2a`。声明固定工具名、对端
URL、版本和 Bearer 凭据的环境变量名。装配预检全部声明和重复工具名，随后
由新客户端发现对端。对端需要公布 A2A 1.0 原回执扩展。任一发现失败时，
原资源台账关闭已拥有的客户端。工具可独立装配，也可加入 tool bundle。
[配置](../../docs/http-events.md#configure-a2a-delegation-in-a-profile)

装配沿用 `A2AToolSource` 和审批策略，默认需要审批。稳定效果键用作
远端 Message ID，启用原只读核验器。工具身份固定对端、协议、Local Scope
和凭据引用。令牌由环境提供，轮换应保持同一远端主体。该配置只支持
HTTPS 或本地回环 HTTP。Temporal 沿用写效果需要持久 EffectJournal 的契约。

## 验证

- 修复前的定向用例确认 Profile 缺少该适配器。新入口通过身份校验、工具名
  冲突预检、凭据配置拒绝和部分装配失败后的客户端清理。测试使用临时凭据。
- JSON 和 TOML 装配从 Local 图实际访问独立回环 HTTP 对端，批准前停在
  原审批，重复命令仅对应一个远端 Run。另在 Inbox 完成前注入丢失回执，冷重启
  后只查询原 Message ID，继续完成父图。
- Temporal Profile 使用真实 Worker 和本地 PostgreSQL 16.16 效果日志，
  验证原审批、原 Action 调用和 History 回放。第一次源码用例使用了缺少
  EffectJournal 的夹具，配置拒绝及原日志保留。同包补齐夹具后通过。
- 隔离安装核心组 **295 通过、8 跳过**。本地实际服务组
  **73 通过、12 跳过**，跳过项为未配置的独立 SDK 或其他条件。
- .117 诊断 wheel 的 SHA-256 为
  `5348b26c8f05ef7881d56221993d1e5cf31802b4ba53eeafa26ba1448669d20e`。
  572 个 Python 模块在源码、wheel 和隔离安装间逐字节一致。四份原统一
  候选哈希已核对。

证据和诊断包位于工作树同级的 `framework-a2a-profile/`。临时服务已关闭。
Ubuntu `remote-contracts`、跨宿主与真实模型质量继续独立验收。
