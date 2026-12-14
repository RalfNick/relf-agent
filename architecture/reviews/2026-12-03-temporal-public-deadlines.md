# Temporal 公共部署独立 Run 的绝对期限

普通公共发布协议 2 的独立 Agent、顺序 Workflow、图、Team、动态 DAG 支持 `deadline_at`。原 Registry 以同一 `submit` 命令登记绝对 UTC 秒及原发布配置，复用原命令摘要、根 ID、执行 Epoch 和回执。重复请求按原命令恢复。原 Run History 负责到期，后代沿实际父身份继承有效截止时间。[使用及部署说明](../../docs/deployment-admission.md#公共部署-run-的绝对期限)

带期限的发布固定相应源码指纹。准入和后代控制检查实际 Workflow 类型、原父链与请求摘要。到期后原 History 拒绝新的模型和编排选择许可。已经登记的原处理器结束、效果核验和退休继续按原协议执行。根额度以原 Registry 证书和退休为准。

## 失败与定位

- 上一轮隔离包 `.92` 明确拒绝普通公共部署传入 `deadline_at`。保留基线回归失败。
- 首次实现的发布常量与原生 Session 分支的局部导入同名。更正导入后公共发布可构建。合成 Coding 发布和哈希测试夹具同步按各自协议构造发布源清单。
- 首次嵌套实机测试由夹具的 10 秒 Activity 截止时间先触发，三份失败 History 仍保留。通过 `ActivityTaskTimedOut` 和根期限定时器事件确认顺序。复验使用 45 秒 Activity 期限以隔离 25 秒业务截止时间，原业务截止时间保持不变。
- Worker 更换用例首次断言将空审批元组当作列表。修正后确认原业务 Run 到期、待审批释放、根容量退休及原回执恢复。

## 本机验收

- 使用诊断 wheel `0.1.0a8+nodesessiondiag.93`。SHA-256 为 `eb8598b8df438b60b60e0764d26d281ad90ab5742842314dd004582a3a608089`。556 个模块源码、wheel、隔离安装逐字节一致，CLI 帮助通过。
- 隔离安装回归通过 359 项，23 项按服务条件跳过。原公共原生及嵌套 Workflow 的两项实机派发和退休回归通过。
- SDK 1.35.0 和 1.37.0 各通过七项实机回归。五种已过期定义均无模型、选择、工具和子 Run 派发。嵌套用例逐份核对三层原 Run 的期限、实际父身份和准入链。根取消时保持占用，处理器结束后完成退休和重连。
- 两版 SDK 分别用同一 wheel 核对 SHA-256 并回放同一批 197 份 History，结果一致。包含 165 份历史基线及本轮两版 SDK 各 16 份。专用 Temporal 服务已关闭。
- 原 271 项 Coding Callable 指纹、`.92` 安装包和四份统一候选原制品通过核对。

这轮覆盖普通公共部署独立 Run。公共 Session Turn 的后续支持见[单独记录](2026-12-03-temporal-public-session-deadlines.md)。Coding 和 Ubuntu remote-contracts 分别验收。
