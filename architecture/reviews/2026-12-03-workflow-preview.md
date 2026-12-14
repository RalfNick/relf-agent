# 提交前编排预览

通过 `relf preview` 或 `preview_definition()` 使用原定义编解码和输入
Schema 获得拓扑。静态节点标记依赖及条件，动态 Workflow 和 Team 标记
运行时选择，并展开已声明的成员。JSON 提供节点类型、版本、显式绑定身份
和定义摘要。文本和 Mermaid 使用可打印的拓扑标签。配置预检调用原组件
验证器，执行仍走正常 Run 提交入口。
[使用指南](../../docs/static-workflows.md#提交前预览编排)

## 验收

- 源码与隔离安装的 CLI、装配、编排及 starter 回归各 **223 项通过、
  2 项按服务配置跳过**。安装首轮有 4 个 starter 夹具错误，来自隔离
  测试目录缺失重新构建所需源码。最终隔离夹具使用已核验的 wheel，
  产品文件和业务断言保持一致，首轮日志及夹具差异保留。
- 在源码目录外使用安装的 `relf` 生成 nested starter，输出 JSON 和
  Mermaid 并核对预览时未创建运行目录。随后使用同一 Profile 和定义
  执行成功。坏类型、错误样例、未知适配器和显式 Python 工厂请求均有
  回归覆盖。预览不回显样例值、提示词或绑定选择器内容。
- LangGraph 1.2.24 和 RELF 使用相同的三节点汇合定义，两边报告
  相同的业务节点依赖，并各自导出 Mermaid 文本。
  [LangGraph 可视化](https://docs.langchain.com/oss/python/langgraph/graph-api-visualize)
- 隔离环境连接实际本机 Temporal 后，原 Team 与循环反馈组合的 **14 项**
  回归通过，包括等待审批后的 Worker 接替。临时服务已关闭。
  另将已保留的 **21 份 History** 分别交给 SDK 1.35.0 和 1.37.0 回放，
  两组均通过，逐份事件数和 SHA-256 一致。
- 诊断 wheel `0.1.0a8+nodesessiondiag.132` 的 SHA-256 为
  `c5782eb849896a29eac5a3b2cb642bada19782f2126921c6a823a99126ecef25`。
  核对源码、wheel 和安装目录的 580 个产品文件。两组原统一候选及
  前一批 .131 wheel 通过各自原摘要校验。

日志、对照图源和诊断包位于 `dist/framework-workflow-preview/`。
组件连接、动态部署路径和外部首次采用继续按各自场景验收。
