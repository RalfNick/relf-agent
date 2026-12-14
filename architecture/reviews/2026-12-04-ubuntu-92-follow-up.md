# 2026-12-04 Ubuntu .92 验收与修复

.92 远端运行使用候选分支 `9b87841` 和原四份冻结制品。四份 SHA-256 已复核。
[Ubuntu 原运行](https://github.com/RalfNick/relf-agent/actions/runs/47282283661)

| 分组 | 原结果 |
| --- | --- |
| Data | 294 通过，22 跳过 |
| Deployment | 734 通过 |
| Installed | 40 通过，16 失败。效果 ACK 用例已通过，失败来自后续模型历史测试 |
| History | 559 通过，7 失败，4 错误 |
| Composition | 前两批 124 通过，第三批 81 通过，4 失败，3 错误 |
| 普通 CI | Python 3.11 为 17621 通过、1647 跳过、48 失败。Python 3.12 和 3.13 已取消 |

## 修复边界

- 修正 Installed 模型历史、Coding 发布的测试替身，以及 Session 树的 Agent 标识断言。取消场景在原 Worker 退出前等待处理器结束和回执，继续检查处理器阻塞期间关闭必须报告未完成。
- Temporal 为继承宿主 Session 的成员读取已校验的 Session 声明，并减少模型历史容量计算中的复制。显式绑定沿用原校验。容量限制、执行权威及业务回执语义保持原契约。
- Linux 夹具使用较短的 Unix socket 路径，Workspace 错误注入仅作用于目标文件描述符。并行崩溃夹具先等待两路初始模型结果均已持久化，再在原业务提交边界中断。
- HTML 和 PDF 在解析时拒绝本批暴露的畸形声明和文本定位参数。Facts 索引复用同一源码快照的函数文本，保留原指纹和源文件漂移检查。

原始日志及制品按原结果归档。远端的用例期限、SDK 激活限制和 45 分钟作业上限继续用于复验。
修复后的 Ubuntu 结果需绑定包含变更的新冻结候选。

## 本地复验

- macOS ARM64 上使用 Temporal Server 1.32.0、Redis 7 和 PostgreSQL 16，11 个定向场景全部通过。第 129 次模型调用被原容量限制拒绝后，Session 释放占用。该用例耗时 181.87 秒。
- 同一组 20 份历史分别使用 temporalio 1.35.0 和 1.37.0 回放，两套均通过。Temporal 定向源码回归通过 289 项。
- 仓库外安装临时测试 wheel，`pip check`、CLI 版本及 229 项定向回归通过。Python 3.11 的解析、Workspace 与 Facts 专项通过 100 项。
- 首轮本机 PDF 专项使用 pypdf 6.20.0，随后补测 Ubuntu CI 的 6.21.4。

## .93 本地候选预检

- 父 Run 的容量检查直接读取已结算且成功的子 Run 证据。导出的证据仍为独立副本，容量规则及原动作身份保持原契约。
- Python 3.11 与 Ubuntu CI 同版 pypdf 6.21.4 在 .92 原 wheel 上复现 6 个参数化解析失败。修复后 HTML／PDF 专项 55 项通过。
- SDK 与资料助手各准备一份 wheel 和 sdist。SDK sdist、独立应用 sdist 与内嵌应用源码重建的 wheel 均与对应原 wheel 字节一致。两套隔离安装通过版本、入口与依赖检查，各回放通过同一组 20 份历史。
- .93 的仓库外安装通过 Installed 原失败步骤的 56 项和一项真实 Redis Plan 恢复，共 57 项。Ubuntu 常规 CI 原 48 个失败用例，在 macOS Python 3.11、pypdf 6.21.4、temporalio 1.37.0、psycopg 3.3.9 上隔离复验通过，共 52 项，包含解析用例新增的四个参数。
- 四份制品按本地源码快照和 SHA-256 验证。远端门禁仍指向 .92，.93 待绑定不可变 Git 源码后执行 Ubuntu 五组验收及常规 CI。
