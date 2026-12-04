# 部署准入 Temporal Session 图片轮次验收

通过 `enable_vision_deployment_sessions` 显式启用。原生 Agent、顺序 Workflow、
静态图、Team 与动态 Workflow 沿原部署准入 Session 提交。四种编排同时选择
各自的图片开关，读图节点和成员沿原编排定义授权。

Registry 在接受原 `submit` 时固定逻辑请求、执行信封与图片。Coordinator 把图片
纳入 Turn 输入摘要，Registry 在记录接受回执及根 Run 认领时复核这些证据。
会话树仍沿原成员 Run 解析审批。处于审批等待的 Turn 持有原根额度，原 Run
退休并发布会话结果后接受下一轮。下一轮文本历史只携带已接受的提示和结果。

## 验证

- 在真实的本机 Temporal 服务验证五种组合。每项都使用一个根额度，测试停止 Worker
  后使用同一发布恢复原 Turn 和原审批，更换图片触发幂等冲突，重复批准只执行一次工具。
  确认退休后根额度归零，后续文本轮次能正常提交。公开事件不包含原图。
- Registry 回归覆盖未启用的发布拒绝带图提交、重复提交回执、图片参与 Turn 摘要，
  及改图后即使重算 intent 自身摘要仍无法通过原接受信封核对。
- 源码与隔离 wheel 各 **177 passed**，无跳过。实际服务使用 temporalio 1.37.0、
  Temporal CLI 1.9.1 和 Server 1.32.0。隔离安装另验证文档 TOML 装配和默认关闭。
- 同一组 12 份实际 History 在 temporalio 1.35.0 和 1.37.0 上完成回放。包括新原生
  Agent 4 份、新 Team 5 份和上一版诊断包生成的旧文本 Session 3 份。另核对
  Registry 只接受两次业务命令、图片参与原摘要、Team 子请求沿部署谱系核对，以及
  下一轮的纯文本历史。首次核对脚本误用了普通 Session 的谱系字段，原日志保留；
  修正后按部署 Admission 的原 Turn 和子请求摘要核对。同一批 History 字节保持固定。
- 本地诊断 wheel 为 `0.1.0a8+visiondeploydiag.1`，SHA-256 为
  `135a4f243f573bcbd56e2ebbc49a7599c645abd9eb3663dcb8d15df14c8f0e4f`。
  wheel、回放脚本和逐份哈希在 `dist/framework-vision-deployment-session-verification`，
  测试日志和本地服务结果在 `dist/temporal-integration-20261126` 对应
  `framework-vision-deployment-session-*` 目录。首次旧文本采集的本机进程启动受限，
  保留失败记录，使用同一 wheel 在回环地址重跑后通过。

运行中任务继续使用原 Release。源码变化影响当前发布指纹；旧文本 History 回放
证据覆盖确定性，不代表原 Worker 可以直接更换已固定发布。模型使用离线视觉夹具；
生产视觉型号、媒体治理和完整部署矩阵仍待单独验收。
