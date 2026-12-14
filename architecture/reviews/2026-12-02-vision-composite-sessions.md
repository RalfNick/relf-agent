# 编排 Session 图片轮次验收

Local 和普通 Temporal Session 可以提交顺序 Workflow、静态图、Team 和动态
Workflow 的带图轮次。图片参与原 Turn 的提交身份。Session 仍串行管理轮次，
等待审批时拒绝新的 Turn。Local 保留原会话组件身份，并按已接受的图片输入
核对这一轮的路由协议。Temporal 通过 `enable_vision_session_workflows` 和对应
编排图片标记固定已发布的 Release。

图节点或成员收到原图的条件由宿主定义。Temporal 的会话树在读图成员的原始谱系
中保存图片摘要。公开诊断隐藏请求图片，Session 的原始完成证明包含核对授权成员
与原请求所需的证据。完成后发布提示和已采纳结果，后续轮次中的文本历史不带原图。

## 验证范围

- Local 4 种与普通 Temporal 4 种编排。额外覆盖真实 Temporal 成员存储的图、Team、
  动态 Workflow。测试重开 SQLite 或替换 Worker，恢复原审批与原回执，重复批准
  只执行一次工具。还检查图片更换冲突、等待审批时的串行限制，以及后续普通文本轮次。
- 回放 10 份相同 History，使用 temporalio 1.35.0 与 1.37.0。包含此前原生图片
  Session 3 份、顺序 Workflow 3 份、带成员存储的 Team 4 份。核对原 Turn 图片、
  读图成员的原图摘要、两次模型调用及下一轮的纯文本历史。
- 最终源码与隔离 wheel 各通过 191 项，无跳过。用原成员请求验证替换或移除图片，
  两者都被拒绝。隔离环境加载文档 TOML 得到对应图片 Release。
- 本机运行用到 Temporal CLI 1.9.1／Server 1.32.0、temporalio 1.37.0。新增
  Worker 切换场景的 Activity 截止时间设为 3 秒，对齐已有会话树测试的设置。
- 本地诊断 wheel 为 `0.1.0a8+visionsessiondiag.1`，SHA-256 为
  `9646f3ec8bc42a12c4465817e36f72b72a9b2881421ace41ac4119cf31b2a1fb`。
  wheel、History 哈希及回放输出位于 `dist/framework-vision-composite-session-verification`。

首次复验遇到原始观察尚未完成时的轮次超时，且子请求的公开诊断投影移除了
Session 比对所需的原图字段。原日志保存在 `framework-vision-composite-session-source`
和定向复验目录。修复后由私有完成证明携带原请求，定向夹具通过公开会话的
`busy` 状态等待原 Turn 释放。

使用离线视觉模型夹具。部署准入型 Temporal Session 带图入口、生产视觉型号和
媒体治理仍待实现或验收。
