# History Session 异步节点的并行复验

上轮并行验收中，源码的动态部署场景完成业务写入后，在会话发布 Activity 中超时。
隔离安装的动态部署场景已收到原批准，节点 Tool Activity 在业务 handler 启动前
超时。失败场景保留在上一批记录中。[原失败证据](2026-12-02-workflow-node-sessions.md)

此次缩减两个读取路径：

- 有原 Session 来源且已固定祖先边的深层节点和控制 Activity 使用已有的分组只读
  祖先核验。在读组出口重新核验实际 SDK Session 身份和原接纳记录。若尚未固定
  子执行 epoch，仍由原流程负责确认身份。无 Session 来源的 Run 走原流程。
- Coordinator 先查询原 Registry 是否已有匹配退休记录，再在同一棵封存树采集
  后代完成证据。以原请求与子 Run 身份核对每份证据，在组出口独立验证 Session
  原接纳身份。原树封存、原 Registry 退休和根身份复核仍是发布条件。

单元回归固定祖先路径选择，检查封存树每个后代只增加一次结果读取。替换后代请求
会被拒绝，读取过程中无 SDK 写入。

## 验收环境

本机 Temporal CLI 1.9.1／Server 1.32.0，活体验证使用 temporalio 1.37.0。
源码和隔离安装各使用独立服务，在同一主机并行测试。复用上一批的完整测试选择，
并加入只读组核验测试。Activity 期限仍为 10 秒，观察期限仍为 45 秒。

## 结果

源码和隔离安装并行各通过 **345 项**，无失败、错误或跳过。两边执行了相同用例，
本机服务均正常关闭。两边的动态场景都复核了原审批恢复、重复批准的一次写入、原根
退休后继续下一轮，以及取消后的会话发布。

从两边各七份动态场景原始 History 读取的 Activity 时长如下。时间单位为秒，
取从 SDK 记录的实际开始到结束的最大值。

| 场景 | Tool | Control | Session Control | Activity 超时 |
| --- | ---: | ---: | ---: | ---: |
| 源码 | 0.594 | 4.139 | 2.962 | 0 |
| 隔离 wheel | 0.437 | 4.509 | 2.952 | 0 |

同一组 **28 份 History** 在 temporalio 1.35.0 和 1.37.0 上均回放成功，包含
七份动态场景记录、静态图和 Team 的原会话及子 Run，以及上一版无会话部署原记录。
两次回放使用逐份相同哈希。

以上为本机此次并行场景，未将结果外推为生产负载保证。测试日志保存在
`dist/temporal-integration-20261126/framework-workflow-node-sessions-concurrent-repair-*`。

本地复验 wheel 为 `0.1.0a8+nodesessiondiag.3`，SHA-256 为
`151709daca0a34f7458c1f53d6e82ef5b72517913f623011c20ef828ddd1cddd`。
制品和本地 History 在 `dist/framework-workflow-node-sessions-concurrency-verification`，
原制品与失败记录保留。线上服务与不同负载需依据各自的验收数据。
