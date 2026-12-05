# 当前交付

## 0.1.0a21

a21 已在 [GitHub Releases](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) 公开。SDK 与资料助手同为
`0.1.0a21`，资料助手精确依赖配套 SDK。发布标签指向
`2e6ede54c17b40787bcbc6d2104b6c1c27e05a35`，同一候选的
[12 个验收作业](https://github.com/RalfNick/relf-agent/actions/runs/47515321691)全部通过。
四份制品的 SHA-256 见[冻结清单](../tools/unified_candidate_artifacts.json)。

### 安装 SDK

使用 Python 3.11–3.13 并在空目录执行。命令中的 SHA-256 固定公开 wheel。

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_agent-0.1.0a21-py3-none-any.whl#sha256=b460d984ac5e46822de023f11a5a4ebc2f102f892e86d9c1800ebb253d86141b'
python -m pip check
relf --version
```

版本应显示 `Relf-Agent 0.1.0a21`。可接着运行
[离线首用教程](getting-started.md)。

### 安装资料助手

在激活的独立虚拟环境中一并安装两份 wheel。

```bash
python -m pip install \
  'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_agent-0.1.0a21-py3-none-any.whl#sha256=b460d984ac5e46822de023f11a5a4ebc2f102f892e86d9c1800ebb253d86141b' \
  'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_local_documents_example-0.1.0a21-py3-none-any.whl#sha256=1e1217800eaa1e412cf6ec0ba971945f04c9a5a95732e38e80684391ed691b85'
python -m pip check
relf-docs --help
```

从同一 Release 下载资料助手 sdist，核对摘要后解压其中的示例配置和资料，
再按[资料助手教程](../examples/local_documents/README.md)配置模型和本地目录。

公开 wheel 已在 macOS ARM64 的 Python 3.11–3.13 安装验证，公开 sdist
已在 Python 3.12 构建安装验证。SDK 离线示例与资料助手的查询、审批和恢复
均已跑通，资料助手使用回环模型夹具。索引发布另有
[SDK PyPI 流程](pypi-publishing.md)。

## 0.1.0a20

保留 a20 的[原清单](https://github.com/RalfNick/relf-agent/blob/b894f96dd14a2294cb62399f34e6168a2ac404a0/tools/unified_candidate_artifacts.json)
和原制品。安装门禁的 History 差异是原 Run 在快照后采纳 Registry 释放回执。
[原门禁](https://github.com/RalfNick/relf-agent/actions/runs/47513858850) ·
[安装失败](https://github.com/RalfNick/relf-agent/actions/runs/47513858850/job/145654994132)

## 0.1.0a19

保留 a19 的[原清单](https://github.com/RalfNick/relf-agent/blob/cf1077260202d934e9dde7b05bd1aec98f4edff0/tools/unified_candidate_artifacts.json)
和原制品。资料助手原包的导入版本常量偏差由原构建测试复现，现已纳入发行前核对。
[原门禁](https://github.com/RalfNick/relf-agent/actions/runs/47511455030) ·
[发行说明](releases/0.1.0a19.md)

## 0.1.0a18

保留 a18 的 [原清单](https://github.com/RalfNick/relf-agent/blob/47d537baaf2f164766515aa937c45f055372b093/tools/unified_candidate_artifacts.json)
和原制品。History-Context 的并行恢复观察超时和定向回放失败见
[原门禁](https://github.com/RalfNick/relf-agent/actions/runs/47509036698)及
[同包诊断](https://github.com/RalfNick/relf-agent/actions/runs/47510549931)。

## 0.1.0a17

保留 a17 的 [原清单](https://github.com/RalfNick/relf-agent/blob/970a7248a503374a1aeec4ce1af800e86db244af/tools/unified_candidate_artifacts.json)
和原制品。a15–a17 原候选的发行元数据未与 Python／CLI 的版本常量同步。
[原始门禁](https://github.com/RalfNick/relf-agent/actions/runs/47507441626) ·
[发行说明](releases/0.1.0a17.md)

## 0.1.0a16

SDK 和资料助手均为 `0.1.0a16`。保留 [原清单](https://github.com/RalfNick/relf-agent/blob/c6b63509220dac65d2f45d1d52913303c20c658d/tools/unified_candidate_artifacts.json)
和原制品。Installed Artifact 原失败及精确同包复现见
[发行说明](releases/0.1.0a17.md)。

## 0.1.0a15

SDK 和资料助手均为 `0.1.0a15`。保留 [原清单](https://github.com/RalfNick/relf-agent/blob/c8130e9356033a0d5cc542c042e792bb75bc90e8/tools/unified_candidate_artifacts.json)
和原制品。Installed 在测试 Worker 退出后等待 Context 结束回执失败。
[原始验收](https://github.com/RalfNick/relf-agent/actions/runs/47504385873) ·
[发行说明](releases/0.1.0a15.md)

## 0.1.0a14

SDK 和资料助手均为 `0.1.0a14`。保留 [原清单](https://github.com/RalfNick/relf-agent/blob/c65fe9f7c8154025727965328f51720025e3a3da/tools/unified_candidate_artifacts.json)
及原制品。Composition 两组在 36 分 52 秒内通过，History／Context 和
Deployment 各有一项激活超时。[原始门禁](https://github.com/RalfNick/relf-agent/actions/runs/47500690204) ·
[发行说明](releases/0.1.0a14.md)

本地 a13 预检包保存在原目录，未推送或上传。[a13 预检记录](releases/0.1.0a13.md)

## 0.1.0a12 原候选

SDK 和资料助手均为 `0.1.0a12`。本版包含 Local Coding 校验与 Temporal 上下文、
Session 激活修订。源码提交和四份制品的 SHA-256 见[原固定门禁清单](https://github.com/RalfNick/relf-agent/blob/f04b7cf7b6b65eac4817d42315d3b8fea5a7b1a5/tools/unified_candidate_artifacts.json)。
验收范围见[发行说明](releases/0.1.0a12.md)。

## 0.1.0a11 原候选

SDK 和资料助手均为 `0.1.0a11`。本候选包含根读取请求序列化与关闭顺序修订。
四份制品由 `f3ef285` 冻结，SHA-256 见[原固定门禁清单](https://github.com/RalfNick/relf-agent/blob/9856d061989d4be02b8055e999ac6422ffc1e336/tools/unified_candidate_artifacts.json)。
版本范围和验收方式见[发行说明](releases/0.1.0a11.md)。

## 0.1.0a10 原候选

SDK 和资料助手均为 `0.1.0a10`。本候选修复 a9 验收暴露的会话读取开销，并为 History
分配两个并行作业。四份制品由 `46da108` 冻结，SHA-256 见[原固定门禁清单](https://github.com/RalfNick/relf-agent/blob/dcb5450951f891c24c73768209e379049a144f32/tools/unified_candidate_artifacts.json)。
验收范围和兼容说明见[发行说明](releases/0.1.0a10.md)。

## 0.1.0a9 原候选

SDK `relf-agent` 与资料助手 `relf-local-documents-example` 均使用 `0.1.0a9`。
从源码提交 `d157fe4` 冻结四份制品。按[原门禁清单](https://github.com/RalfNick/relf-agent/blob/cb3a8d412e03d775ffa91b6d347db7503408b0d4/tools/unified_candidate_artifacts.json)
核对 SHA-256，按[发行说明](releases/0.1.0a9.md)核对验收范围和兼容边界。

## 2026-12-01 统一候选

| 制品 | 精确版本 |
| --- | --- |
| SDK | `relf-agent==0.1.0a8+unified.20261201.1` |
| 资料助手 | `relf-local-documents-example==0.1.0+unified.20261201.1`，依赖同批 SDK |

候选从公开 `main` 的 `6895a8b` 出发，整合 `6b5fe32`、Temporal 回放与会话稳定性维护及 `d09ea73`。
其中包括资料助手审批预览的终端安全修复、Local／Temporal 受管理节点，以及十批交互与受控回退。
实际验收、源码和各制品 SHA256 见[统一候选记录](../architecture/reviews/2026-12-01-unified-candidate.md)。

安装时先核对候选清单与 SHA256。在独立环境中安装同批 wheel，运行 `python -m pip check` 及 `relf --version`。
需要资料助手时，将两只同批 wheel 一起交给 pip，运行 `relf-docs --help`，并用 `python -m pip show relf-local-documents-example` 核对版本。
旧 Run 保留匹配的 Profile、SDK、Worker 和原数据。历史 Alpha、制品与验收按各自的快照使用。


修复候选 `0.1.0a8+unified.20261201.2` 与同批资料助手已保存在本地。
原制品哈希、源码和隔离安装通过补验。候选清单仍需绑定不可变源码提交，
Ubuntu 固定门禁待重验。
[回归与候选状态](../architecture/reviews/2026-12-01-unified-ubuntu-regressions.md#普通-ci-补验)

## 框架对齐本机试用

本地审查修订候选使用 SDK `0.1.0a8+alignment.20261204.92` 和资料助手
`0.1.0+alignment.20261204.92`。SDK sdist 内的资料助手源码和独立资料助手制品
使用同一精确 SDK 依赖。四份原制品的 SHA-256 和源码提交见
[.92 固定门禁清单](https://github.com/RalfNick/relf-agent/blob/9b87841f473e53b111744239a9b77b42a1c478d3/tools/unified_candidate_artifacts.json)。按
[资料助手安装教程](../examples/local_documents/README.md#1-从空目录安装)
校验同批制品，安装两个 wheel 后运行 `pip check`。.92 的 Ubuntu 验收通过 Data 和 Deployment，
Installed、History 和 Composition 仍有失败。修复源码需随新冻结候选按原门禁复验。
[.92 验收和修复](../architecture/reviews/2026-12-04-ubuntu-92-follow-up.md) ·
[原 .91 验收](../architecture/reviews/2026-12-04-ubuntu-91-follow-up.md)

较早的 .59 SDK／资料助手配套包见[完整性清单](../architecture/reviews/2026-12-04-paired-local-delivery.md)。

较早的 .11 SDK／资料助手配套包见[当时的交付验收](../architecture/reviews/2026-12-03-integrated-alignment.md#sdk-与资料助手配套交付)。
统一候选和公开 Alpha 的入口见各自版本记录。

## 历史交付

更新：2026-11-10。本页区分推荐组合、已推源码和各批有限验证包。先选择下表中的准确快照，再使用对应指南；历史验收与平台、模型或服务资格不在快照之间自动继承。

## 先选择交付快照

| 使用目标 | 准确快照 | 范围与选择 |
| --- | --- | --- |
| 运行当前推荐 SDK／资料助手 | SDK `0.1.0a8+maintenance.a97223496646bac0` ＋应用 `0.1.0+local.3d98685c70e5` | 保持 2026-11-01 原组合；[精确 SHA 与安装](#原推荐组合与来源)，不包含其后各批增量 |
| 阅读最新已推开发源码 | `aa77b90`（含 `ec23ae5`），`codex/callable-preview-fixes` | 已推送、保留 `[skip ci]`，2026-11-09推送回执核验两提交 CI 均为0；包含容量／诊断及节点／检索维护；其后批量／有界循环及HTTP增量仍仅本地，推送不等于上传安装包 |
| 检查固定 HTTP 更新接口 | `0.1.0a8+httpwrite.a4280abf0e1f6df9` | PUT／PATCH与显式空204，所选本地／安装验收；[本批记录](../architecture/reviews/2026-11-10-http-write-methods.md)，不替换推荐组合 |
| 阅读公开 main | 2026-11-09推送回执观察为 `096f554` | 相对 `e94c57c` 仅网站增量，SDK源码／测试相同；与开发分支分开，不能据 main 链接推导最新开发能力已合入 |
| 检查节点扩展接入 | `0.1.0a8+ncontracts.4335e907afe20318` | [有限 Local 读取型检查](node-adapter-contracts.md)，仅本地验证，不替换推荐组合 |
| 验证容量背压／关闭诊断 | `0.1.0a8+capacity.c5a29d8fa601a9ec`，基线 `4bb46fe` | 464产品私有验证包；源码／准确安装各884项及各5项Service、完整离线15685通过／913条件跳过；不替换推荐组合 |
| 验证本轮节点／检索边界 | `0.1.0a8+guards.34d5fe53e3fe66ef`，基线 `ec23ae5` | 464产品私有验证包；源码／准确安装同603项通过，完整离线15718通过／913条件跳过；不替换推荐组合 |
| 验证有界动态批处理 | `0.1.0a8+fanout.b4d9e82927e77bf2`，基线 `aa77b90` | 466产品私有验证包；源码／安装各498项、真实Service各2项及完整离线15816通过／915条件跳过；不替换推荐组合 |
| 验证有界迭代／结果检查 | `0.1.0a8+loop.1f1b6e386ee578cd`，基线 `085c0f5` | 468产品私有验证包；源码／安装各692项、真实Service各2项及完整离线16001通过／917条件跳过；不替换推荐组合 |
| 核对官网／公开发行 | 原官网固定教程、原 Alpha 和公开安装记录 | 本轮不部署官网、上传制品或公开发布；与上述本地验证分开 |

## 2026-11-10 固定 HTTP 写方法（有限验收完成）

2026-11-10 固定 HTTP 写接口（有限验收完成）：在 `3965925` 基线补固定 PUT／PATCH 与严格 bool `allow_empty_204`，默认 POST／GET source 身份与传输实参保持。原 ToolPolicy、审批、unknown、线程所有权及 Local／Temporal 权威不变。源码／仓库外准确安装同12模块、280项各全过，零失败／跳过；原包／源码／安装所选 POST／GET Local 发布元数据一致。仅运行依赖9条检查含真实回环审批重开／重复回执、wheel／sdist 重建后运行；468产品一致。准确私有候选 `0.1.0a8+httpwrite.a4280abf0e1f6df9`，不替换推荐组合。原315份包、35份非本批文件与全部失败保留；本批未重跑全框架、真实Temporal／模型或平台矩阵，不关闭完整R项。见[工具指南](http-tools.md)、[能力对照](../architecture/reviews/2026-11-10-framework-comparison.md)与[验收](../architecture/reviews/2026-11-10-http-write-methods.md)。仅本地提交，不推送／公开发布。包内文档为冻结时快照，最终记录不重建原包。

| 本批私有制品 | 准确值 |
| --- | --- |
| SDK | `0.1.0a8+httpwrite.a4280abf0e1f6df9`；468产品／1599执行输入 |
| wheel | `dist/http-write-methods-20261110/sdk-artifacts/relf_agent-0.1.0a8+httpwrite.a4280abf0e1f6df9-py3-none-any.whl` |
| wheel SHA256 | `602b6cf3144b958fd7a58c406b55106817dfb41982a71e14ccbdf920b0c7bd89` |
| sdist | `dist/http-write-methods-20261110/sdk-artifacts/relf_agent-0.1.0a8+httpwrite.a4280abf0e1f6df9.tar.gz` |
| sdist SHA256 | `4bff95ec018aa341e083971c47850087474082a9edf94131ca87cf5fe27b3bdb` |

源码／安装JUnit为39.331／39.879秒。新恢复14项覆盖实际回环写、独立SQLite效果台账、审批重开／重复命令、丢响应的两类效果策略、null Schema及取消后关闭重试；未执行真实进程崩溃或新Temporal服务测试。旧POST／GET元数据对照无业务调用，不授予任意旧History或私有函数指纹迁移。声明显式新增false字段仍可能改变Profile摘要，须保留原声明。原受限回环RED和验证器提前启动（无测试开始）等工具失败完整保留，见验收。原推荐、Alpha、所有历史失败和后置资格不变。

## 2026-11-10 有界迭代组合（有限验收完成）

2026-11-10 有界循环（有限验收完成）：在 `085c0f5` 基线增加显式BoundedLoopPolicy及planners／plan_verifiers两个bounded-loop工厂。同一纯策略提出原单节点DAG并检查已采纳结果，使用原修订与父子Run，不新增执行权威或放开静态环。准确候选 `0.1.0a8+loop.1f1b6e386ee578cd` 固定468产品／1596执行输入；源码／目录外安装同26模块、692个ID全通过／零跳过；真实Temporal同2个ID各2/2通过，覆盖三轮收敛、第二轮审批静止窗口Worker进程重启、命令去重与History回放。仅运行依赖15条、指南首Python原文、完整审批应用及sdist468产品一致、所选8个catalog／普通发布与默认策略表兼容通过。同冻结输入完整离线自然退出0，16001通过／917条件跳过、零失败／错误，共16918项；旧16731个ID与原通过状态保持、新增187项、本批692项在整轮全过，原五个10秒恢复窗口通过。原313份包、35份非本批文件及封存证据SHA保持，pytest／guard与12个服务测试进程退出。原失败、推荐组合与Alpha保留，本轮仅本地提交，不推送／公开发布，不授予新平台、模型质量或完整R项。见[指南](bounded-loop-workflows.md)、[验收](../architecture/reviews/2026-11-10-bounded-loop.md)与[当前交付](current-delivery.md)。

| 本批私有制品 | 准确值 |
| --- | --- |
| SDK | `0.1.0a8+loop.1f1b6e386ee578cd`；468产品，1596执行输入 |
| wheel | `dist/bounded-loop-20261110/sdk-artifacts/relf_agent-0.1.0a8+loop.1f1b6e386ee578cd-py3-none-any.whl` |
| wheel SHA256 | `a966e0531837293e21914b75f10f630f6c4106134be2ad0ffbade410a34c48c4` |
| sdist | `dist/bounded-loop-20261110/sdk-artifacts/relf_agent-0.1.0a8+loop.1f1b6e386ee578cd.tar.gz` |
| sdist SHA256 | `6ce4868db6ea027ff03a8939cfe5a71d26c0ed86fb750811210e9659c2211828` |

源码／安装JUnit为99.372／94.882秒；真实Service为39.980／37.169秒。每例三次业务调用、三个效果身份／回执，每轮previous均为原已采纳结果；每例8份History实际回放后零新增调用。完整应用在第二轮审批暂停时累计1次，重开新增2次完成，重复命令／sdist重装后重放均零新增调用。

原Service首轮两失败来自新夹具误用Local的held字段，三轮业务已完成但0份History，不授予回放资格。仅改测试为原Temporal预算／关闭字段后，同期限source-fixed与准确安装各2/2通过；源码Service快照与最终1596输入完全一致。另一次元数据探针错误把同步Verifier按异步检查，修正工具参数后同三方元数据一致；没有改产品／门槛，原日志和数据库保留。

首个完整轮另有1项旧Coding的原5秒就绪超时；精确慢点未确认，原记录保留。同权限、同代码、同门槛的精确1项／原顺序4项／新Loop前缀192项复验全过，再完成本轮整轮复验。受限沙箱的Unix Socket拒绝属于单独环境失败，详见验收记录。

策略的调用ID保持不透明，顺序／已采纳真实性由执行权威保证；实际轮次身份另用后端执行测试核对。至少执行一轮；配置必须同时选择planner与verifier。次数上限不满足时失败，缺条件证据明确拒绝。静态图循环、共享可变状态、逐记录Workflow流及自主规划质量不由此提供；纯Verifier恢复时允许重算，不能在纯方法加入业务I/O。

未显式选择时原默认Planner／Verifier表、普通Local／Temporal Release、节点／检索身份和8个catalog保持；不外推任意旧History、Session、Coding／部署或私有辅助函数迁移资格。包内文档保留构建时的验收中快照，最终文字不重建包；原推荐组合、FanOut及Alpha不自动获得本批能力。准确分层结果与边界见验收及机器记录；本地提交以Git为准，未推送、触发远端CI、部署官网或公开发布。

## 2026-11-10 有界动态批处理（有限验收完成）

2026-11-10 有界批量规划（有限验收完成）：在 `aa77b90` 基线增加显式 `FanOutDAGPlanner` 与 `planners/fan-out` 工厂。有限列表按原索引绑定分发给已注册成员，可选由已有汇总成员处理稳定结果映射；Local／Temporal继续各自唯一执行权威。准确候选 `0.1.0a8+fanout.b4d9e82927e77bf2` 固定466产品／1588执行输入；源码与目录外安装同22模块、498个ID全部通过，零跳过；真实Temporal同2个ID各2/2通过，覆盖正常批处理与审批静止窗口Worker进程重启及History重放。仅运行依赖15条检查、指南首Python原文、跨进程完整示例、sdist466产品一致及所选8个catalog／默认发布身份兼容通过。同冻结输入完整离线自然退出0，15816通过／915条件跳过、零失败／错误，共16731项；原16631个ID与通过状态保持，新增100项及本批498个定向ID按实际审计核对，原五个10秒恢复窗口通过。两个Service条件跳过不代替其独立真实运行。原311份包、35份非本批文件与封存原始证据SHA保持，pytest／guard及本批8个服务测试进程已退出；原失败、推荐组合与Alpha保留，不关闭完整R项或授予模型质量／新平台资格。见[批量指南](fan-out-workflows.md)、[本批验收](../architecture/reviews/2026-11-10-fan-out-planning.md)与[交付入口](current-delivery.md)。本地提交以Git记录为准；未推送或公开发布。

| 本批私有制品 | 准确值 |
| --- | --- |
| SDK | `0.1.0a8+fanout.b4d9e82927e77bf2`；466产品，1588执行输入 |
| wheel | `dist/fan-out-20261110/sdk-artifacts/relf_agent-0.1.0a8+fanout.b4d9e82927e77bf2-py3-none-any.whl` |
| wheel SHA256 | `786d4c6189d7bdd0b6706963ddbb1dd7023bbe90c42e0e5901cc5aa315e45dce` |
| sdist | `dist/fan-out-20261110/sdk-artifacts/relf_agent-0.1.0a8+fanout.b4d9e82927e77bf2.tar.gz` |
| sdist SHA256 | `bb7699c3495e4c3fe1acd9a7fb9e6c312671c12996cc6d1f9c5d1657ba1e8247` |

源码／安装JUnit分别97.007／100.624秒；真实Service分别33.574／39.130秒。每例业务审计均规划1次、Worker3次、汇总1次，4个效果键／4张回执；每例重放10份History后零新增业务调用。数学工具的审计不代表任意外部写恰好一次。完整回归与条件跳过分别解释，不以局部成绩代签。

这不是循环、共享状态reducer、流式数据流或主动重规划。Planner本身不调模型、开资源或调度；新成员仍遵守原权限、预算、审批、unknown、取消与关闭。未选择新工厂时原默认Planner表、普通Local／Temporal Release与所选检索／节点身份保持；不推导任意旧History、Session、Coding／部署或私有辅助函数迁移资格。

包内文档为构建时的验收中快照，最终成绩由本页、独立验收与机器记录补齐，不重建已冻结包。原推荐组合、Alpha、各批平台与真实质量证据保留，均不自动获得本能力。本轮仅本地交付，不触发远端CI、部署官网或公开发布。

## 2026-11-09 节点／检索后续维护（有限验收完成）

基于已本地提交、尚未推送的 `ec23ae5`，本轮只修复 Local 节点公共注册端口漂移和异步向量检索跨 TTL 返回问题。准确候选固定464产品／1580输入，源码与目录外准确安装同33模块、603个测试ID全部通过、零跳过，JUnit分别107.505／144.493秒；同一冻结输入的完整离线回归自然退出0，**15718通过／913条件跳过、零失败／错误**，共16631项，JUnit2347.255秒、runner2351.459秒。完整成绩来自本轮实际运行，不以定向或上批成绩代签。指南见[受管理节点](managed-async-nodes.md)与[检索](hybrid-retrieval.md)。

最终审计确认原16598个测试ID及其15685通过／913跳过状态保持，新增33项全部通过，本批603项在完整轮中全部通过；原五个10秒恢复窗口及两项连接关闭检查通过。464产品／1580输入、308份原包和封存历史证据SHA保持，原pytest／guard进程组已退出。跳过项不授予真实服务资格，推荐组合、平台和模型质量范围保持。

| 本轮私有制品 | 准确值 |
| --- | --- |
| SDK | `0.1.0a8+guards.34d5fe53e3fe66ef`；464产品，1580冻结输入 |
| wheel | `dist/framework-maintenance-20261109/sdk-artifacts/relf_agent-0.1.0a8+guards.34d5fe53e3fe66ef-py3-none-any.whl` |
| wheel SHA256 | `bce93dd4312ffb61f182016add8b6628d7ba7ccbac261f8acdb2e52761fafe84` |
| sdist | `dist/framework-maintenance-20261109/sdk-artifacts/relf_agent-0.1.0a8+guards.34d5fe53e3fe66ef.tar.gz` |
| sdist SHA256 | `760d9bd723a806b1a8ac3f2f354918586e175f54028e7ef82c55a46486c9b8f6` |

首次安装回归为600通过／3个旧RAG starter构建夹具错误，原XML保留。只在隔离测试环境补齐显式 `build`／`setuptools`／`pyproject_hooks` 和冻结构建输入后，同603项通过；未给产品增加这些开发依赖。安装检查无checkout `pythonpath`，SDK继续从该虚拟环境的site-packages导入；夹具重建包的464产品亦一致。独立的仅运行依赖环境10条检查通过，sdist重建464产品字节一致。所选普通Local／Temporal、节点与Knowledge身份及8个catalog摘要保持；仅为所选元数据兼容，不授予任意旧History、Session、Coding／部署或私有辅助函数漂移兼容。

Local六公共入口固定沿用原注册边界；本轮已保存回执的await漂移场景中Run保持原 `failed/definition_mismatch`，该回执可在原恢复路径采纳／结算，不重派发或重开失败终态。检索只复核最终采用结果的已知TTL，不新增来源I/O或自动刷新。准确分层证据见[本轮记录](../architecture/reviews/2026-11-09-framework-maintenance.md)和[机器记录](../evals/results/relf-framework-maintenance-20261109.json)。原308份包、所有历史失败、推荐组合及上批容量包保留，不增加新的平台／模型／服务或完整R项资格。仅本地提交，以Git记录为准，不推送或公开发布；包内文档是冻结时快照，最终状态以本页及本轮记录为准。

## 2026-11-09 容量背压／关闭诊断维护（有限验收完成）

本轮只处理原 Temporal 节点 owner 饱和后的未启动拒绝、兼容的只读关闭诊断和本页入口整理。新默认节点 owner 的未 claim 容量证明交原 Native History 有界 timer，保持同 Action／attempt／effect key 与预算；关闭诊断只读投影，原 report、取消及 owned/borrowed 责任保持。准确源码／目录外安装各46模块 **884 passed、0 skipped**，最终源码／安装真实 Service 矩阵同5个ID各 **5/5通过**，分别95.17／89.25秒。仅运行依赖16条检查通过，sdist重建后464产品逐字节相同；冻结源码完整离线 **15685 passed、913 skipped，零失败／错误**，共16598项，JUnit2438.285秒；本轮有限维护按这些分层证据验收。

| 本轮私有制品 | 准确值 |
| --- | --- |
| SDK | `0.1.0a8+capacity.c5a29d8fa601a9ec`；464产品，1578冻结输入 |
| wheel | `dist/temporal-capacity-close-20261109/sdk-artifacts/relf_agent-0.1.0a8+capacity.c5a29d8fa601a9ec-py3-none-any.whl` |
| wheel SHA256 | `5536d856fa3b91bbb12c85a094ce6e928077ca4c4a3bf1d01b7c747d5b4ad918` |
| sdist | `dist/temporal-capacity-close-20261109/sdk-artifacts/relf_agent-0.1.0a8+capacity.c5a29d8fa601a9ec.tar.gz` |
| sdist SHA256 | `506ba759b648dbb3c77e3f8304c4a7fc3a77111608007d1e70202c5c3afe9d2d` |

源码／安装Service覆盖单图17节点、两个 Run 共用16＋1槽、History Worker 冷重启、容量等待中取消及 ACK 拖延后的关闭重试；冷重启保留独立 Activity Worker 和真实处理器，不代签物理执行 Worker 全冷恢复。原10秒Activity／20秒Worker ready／30秒就绪／120秒用例期限保持；完整轮中旧五个编排崩溃测试另有各10秒子进程门槛，二者分别核对。

所选兼容检查确认七个旧catalog、普通Temporal release、显式原节点owner release、原Context execute／wait／aclose及通知描述相同；新默认节点owner身份变化符合预期。这仅为所选元数据兼容，不授予任意旧History、Coding或部署指纹迁移资格。完整轮首轮因默认沙箱阻断本机端口而主动中止，原部分结果保留；同一命令和门禁在允许本机端口的上下文完整复验已自然结束、退出0；原16490个测试ID全部保留，本批884个定向ID及原五个10秒崩溃窗口全过，464产品和1578输入未变。913项条件跳过包含本次5个Service用例，其真实Service资格来自上述源码／准确安装各5/5独立运行，不由跳过授予。协议、原失败和分层结果见[本轮验收](../architecture/reviews/2026-11-09-temporal-capacity-close.md)及[机器记录](../evals/results/relf-temporal-capacity-close-20261109.json)，使用见[Temporal 节点](temporal-managed-nodes.md)与[关闭诊断](close-diagnostics.md)。

原推荐组合、Alpha、所有历史制品与失败记录保留。新默认节点发布及所选 Coding／部署指纹变化，旧任务须原包／匹配 Worker；不外推任意旧 History、平台、模型或企业资格。本地提交以Git记录为准，单次跳过钩子；未推送或公开发布。包内文档是冻结时快照，最终验收以本页和本轮记录为准。

## 2026-11-09 节点扩展检查

新增显式 `node-executor/core` N01–N10、独立 SQLite 参考与可编辑组件示例，复用原 AdapterContractSuite／LocalEngine。默认检查仍不运行 fixture 或访问服务；CLI／SDK 明确选定才执行，缺少控制能力保留未验证。原四角色摘要、执行权威与制品保持。使用与限制见[节点扩展检查](node-adapter-contracts.md)；本批源码／目录外准确安装各815项、仅运行依赖14条检查已通过；完整源码回归 **15582 passed、908 skipped，零失败／错误**。验证包为 `0.1.0a8+ncontracts.4335e907afe20318`，461个产品文件，准确制品和原失败见[本批验收](../architecture/reviews/2026-11-09-node-executor-contract.md)。不授予完整 R25、写效果、Temporal 或真实业务质量资格。

## 2026-11-05 Temporal 受管理节点

基于 `8244e38` 的当前源码增加无会话的 Temporal `GraphNode(executor=...)`，复用原 NodeExecutorRegistry、Parent History 和 Native 单 Tool 子 Run；支持静态串行／有界并行、显式 Agent 混合图及原 Team／Dynamic 嵌套。默认 identity 与 SDK／Temporal Profile 的工厂装配沿原生命周期；不增加执行权威，完整边界和显式 Service 示例见[使用指南](temporal-managed-nodes.md)。

源码与准确隔离 wheel 的真实 Service／恢复矩阵各13项、同组离线回归各690项通过；原完整轮15479通过／1项旧夹具失败／908条件跳过；该夹具修复后原模块源码／安装各8项通过，459产品未改，未重新执行整轮。验证 SDK 为 `0.1.0a8+tnodes.3675891f64d0664f`，459个产品文件；准确制品、历史失败和所选旧 History 兼容见[本批验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)。这些不授予新的平台／模型质量资格。Session／Turn／native history、Coding composition、部署准入及 parent completion 组合继续拒绝。旧 Coding History 固定纯实现指纹，须保留原包／匹配 Worker，不保证使用新 Worker 透明回放。

下方原推荐 SDK／应用、Local 节点验证包、接入边界验证包及原 a8 全部保持原字节和原验收范围，均不包含本批节点能力。Temporal 源码其后随 `5e2b57e` 推送开发分支，原包仍未上传或公开发布；本包仅为本能力本地验证，不替换原推荐组合；不使用之前15397项或旧 Service成绩代签。

## 2026-11-05 接入边界维护

对比 AgentScope／LangChain／LangGraph 后，先修复既有 Schema、Embedding 和聊天入口的稳定性／易用性问题，保持执行权威与恢复契约，不增加新功能。范围、实际验证和准确安装来源见[维护验收](../architecture/reviews/2026-11-05-framework-boundaries.md)，剩余短板见[对比](../architecture/reviews/2026-11-05-framework-alignment.md)；普通工具与节点的引用／升级约束见[Schema 指南](schema-validation.md)。原推荐组合与节点验证包均保留；它们不包含本批产品修复，本轮源码完整回归15397通过／895条件跳过、准确安装1344项和运行依赖14条检查通过。验证SDK为 `0.1.0a8+boundaries.78b549d7aed371da`，仅本地验证，不替换原推荐组合；包内文档是构建时快照，最终范围以维护验收为准。

## 2026-11-04 编排崩溃测试收口

本批仅修复测试运行环境与 SQLite 连接所有权，SDK 的455个产品文件未改，原推荐组合、节点验证包和历史制品保持。原五个窗口继续使用每子进程10秒，源码／准确安装相关集合各33项、旧新夹具双向20个进程和修复后完整离线回归 **15319 passed、895 skipped，零失败／错误** 通过，原测试ID全部保留。宿主睡眠与FD增长有直接记录，历史子进程的精确停点／唯一原因仍不作推断。范围、阶段证据和已知限制见[本批验收](../architecture/reviews/2026-11-04-orchestration-crash-timeouts.md)。仅本地提交，不推送、触发远端CI或公开发布。

## 2026-11-04 本地 Workflow 能力增量

新增 Local 通用受管理异步节点，声明、默认实现和替换配置见[指南](managed-async-nodes.md)。准确验证包为 `relf-agent==0.1.0a8+nodes2.636723b3b3d32c60`，对应 `e75c756` 之后本批源码快照；455 个产品文件一致，wheel／sdist 的完整 SHA、安装和恢复证据见[本批验收](../architecture/reviews/2026-11-04-managed-async-nodes.md)。构建时源码尚未提交，最终本地提交包含同一产品快照和后续文档收尾，原构建记录保留。

最终源码／准确安装各 **1003 项**通过；README 长描述同时修正四个基线既存相对链接，首验证包另行保留。首次全量预检的 6 项链接失败已闭环，另 2 项旧崩溃窗口超时在原 10 秒期限下三轮复验通过，但整轮时序尚未验证为稳定，这是该首轮的历史结果；后续修复和整轮复验见本页上方专项，原失败保持。

本批支持 Local 串行／有界并行图及原 Team／Dynamic 的嵌套图，复用原 Tool Action 协议。Temporal 不支持 executor 图；真实服务、模型质量和新平台资格均未由此次离线验证授予。验证包仅供本能力本地试用，不替换下方 SDK／资料助手推荐组合；原推荐包不含这些新节点。源码 `1c5bd47` 已按后续授权推送上述开发分支；验证包仍仅本地，未触发远端 CI、部署官网或公开发布。原 Alpha／其他制品均保留。

## 2026-11-03 本地能力增量

按用户新授权补齐固定 HTTP GET 查询／参数映射，以及既有增量策略的 JSON／TOML 配置；相关源码与准确安装各440项通过，独立本地验证包及边界见[本批验收](../architecture/reviews/2026-11-03-foundation-gaps.md)。本批源码、测试与文档已随 `1c5bd47` 推送开发分支；本地验证包未替换下方原推荐候选，也未部署官网或公开发布。原包不含这两项新增配置能力。

## 原推荐组合与来源

| 项目 | 当前固定值 |
| --- | --- |
| 实现提交 | `80de9bdc2188d27067c7acd752f5f5a796cbea48`，本地 `codex/callable-preview-fixes` 分支 |
| SDK | `0.1.0a8+maintenance.a97223496646bac0`；发行名 relf-agent，导入 relf_agent，CLI relf |
| SDK wheel | `dist/callable-preview-fixes-20261101/sdk-artifacts/relf_agent-0.1.0a8+maintenance.a97223496646bac0-py3-none-any.whl` |
| SDK wheel SHA256 | `5cfbfec568a26445efd8a9c6009adc60660f320fcf875a747ddfea37e370363b` |
| SDK sdist | `dist/callable-preview-fixes-20261101/sdk-artifacts/relf_agent-0.1.0a8+maintenance.a97223496646bac0.tar.gz` |
| SDK sdist SHA256 | `b88d0b054b721f6f8e3eadbf57dcf7c20ddd47ee0e651aaf639299dc80d99a92` |
| 资料助手 | `0.1.0+local.3d98685c70e5`，精确依赖上述 SDK；模块 local_documents，CLI relf-docs |
| 应用 wheel | `dist/callable-preview-fixes-20261101/application-artifacts/relf_local_documents_example-0.1.0+local.3d98685c70e5-py3-none-any.whl` |
| 应用 wheel SHA256 | `e7a8d3488590ef92d96d96e7e440b763dae099e08d22072b177069b50add4fbf` |
| 应用 sdist | `dist/callable-preview-fixes-20261101/application-artifacts/relf_local_documents_example-0.1.0+local.3d98685c70e5.tar.gz` |
| 应用 sdist SHA256 | `10f48dc1394136be272e7eefe17f72fafcbc22690e2be721c205ce1656c55bb7` |

相对前候选 `.f3da3f48e894e745`，451个SDK产品文件只有tools.py改变；应用只修复人工呈现并固定依赖。源码基版本仍是0.1.0a8／0.1.0，隔离构建副本同时设置发行与模块私有版本。制品内文档是准确构建提交快照，最终验收以本页和[本批记录](../architecture/reviews/2026-11-01-callable-preview-fixes.md)为准；文档收尾不重建已冻结包。

## 安装与依赖

先核对本页SHA，将文件名替换为收到的实际绝对路径，再从新目录执行：

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install /ABS/relf_agent-0.1.0a8+maintenance.a97223496646bac0-py3-none-any.whl
python -m pip check
relf --version
relf init my-agent
```

资料助手的三份准确材料、完整哈希核对与启动步骤见[应用交付](local-documents-assistant.md)。默认SDK仅需原httpx／jsonschema，不需Temporal、Redis、Docker或模型密钥；实际模型由使用者显式配置。没有新增依赖或公共执行接口。

## 冻结支持范围

| 范围 | 本批已验证与边界 |
| --- | --- |
| Callable | 普通函数／方法、partial与子类、Python／标准property的__call__、类的有效metaclass-call/new/init继承入口静态固定；已捕获原生函数保留原绑定，不按类名重取。未知描述符、partial.func遮蔽和无原身份元数据的method-wrapper提前明确拒绝 |
| 身份与恢复 | 原持久工具Manifest／implementation_digest不变；getter返回的任意辅助对象、闭包／默认参数／状态／外部依赖仍需显式version/config；不递归证明任意Python执行图 |
| 审批呈现 | 人工stdout/stderr使终端控制与格式字符可见；预览明确标注转义显示。原始正文、SHA、Action／摘要、JSON字段值和保存回执不变 |
| 原执行链路 | 沿用Agent／Session／Workflow、预算／审批／unknown核验和Local／Temporal各自权威；没有增加后端、节点或执行模式 |
| 官网 | 本地源码的当前交付链接指向main；教程代码／其他repo链接、元数据日期和源哈希仍固定300c62c。仅本地构建，没有部署或线上核验；main链接展示公开main而非本地未推送的新候选 |
| 验收资格 | 本批macOS ARM64／Python3.12；原模型、平台和Service成绩保持原制品范围，不授予新平台、真实模型或企业完整资格 |

具体允许／拒绝形态见[扩展指南](extending.md)。原应用任务仍须保留原代码、配置、数据库和目录恢复；本批不提供自动任务迁移。直接代码变更被拒绝时保留原证据与资源，恢复原实现后处理原Run并重试原实例关闭，已发生的外部效果不会回滚。

## 本批验收

- 源码与准确SDK＋应用安装各 **1407 passed**，零失败／错误／跳过，同一测试ID；原1320节点和1项排除保持，分别306.35／304.87秒。矩阵在独立进程／临时数据库中执行，不是全SDK或平台验收。
- 新增59项Callable与28项终端反例；集中审查的已捕获原生方法误判以4个RED闭环，相关240项转绿。原失败与环境失败保留。
- 独立运行依赖环境无pytest／Temporal，24条命令通过；准确SDK sdist中的应用重新构建／安装成功；聊天双次启动关闭无Run或模型请求；所选前SDK↔新SDK默认业务审批／重启／去重双向通过，每例一次效果。
- 官网31项测试、14对双语源核对、Astro零错误／警告、本地32页构建与1985链接／资源核对通过；固定教程离线命令验证通过。没有远端检查、部署或线上资格。
- 21份历史制品和原始记录保持，原未跟踪审查文件没有修改或代为提交。

## 已关闭与待验证

本批五项问题已收口，不自动增加开发队列。新候选没有真实模型调用或新Service／平台验收。所选真实模型任务质量、其他平台／解释器、其余Temporal故障窗口、独立采用、公开包／索引安装、完整M1／R01–R26和对等比较仍独立待验证。未闭合斜杠命令引号退出聊天的问题已在2026-11-05维护源码修复；原推荐应用包不含该补丁。

<a id="当前执行目标2026-11-01-本地示例-agent"></a>
<a id="当前执行目标2026-10-30-再审后"></a>

## 源码推送历史

更新：2026-11-09。本页是当前 SDK／资料助手私有候选的唯一入口。下方推荐组合保持 2026-11-01 的准确候选，后续维护与能力增量按日期小节独立验证，原推荐包不含这些增量。此前源码 `e94c57c` 已使用 RalfNick 合入并推送 main，当时两个所选提交 CI 运行数核对为 0；包仍按本地文件交付，没有创建 Release。其后 `1c5bd47` 及必要祖先已按授权推送至 `codex/callable-preview-fixes`，保留 `[skip ci]`，当时核验 CI 运行数为0；未合入 main 或上传制品。其后 `e317a48` 已按授权推送同一开发分支并保留 `[skip ci]`，核验 CI 运行数为0；main、官网及原制品保持。接入边界维护源码其后已随 `8244e38` 按授权推送同一开发分支，保留 `[skip ci]`，未触发远端 CI；该维护验证包仍仅本地。Temporal 节点源码已按后续授权随 `5e2b57e` 推送同一开发分支，保留 `[skip ci]`，当时核验 CI 运行数为0；原验证包未上传。节点扩展检查源码其后随 `4bb46fe` 按授权推送同一开发分支，保留 `[skip ci]`，当时核验 CI 运行数为0；原验证包没有上传。下方各批“仅本地”描述保留冻结时状态，本轮容量背压／关闭诊断维护另行本地验证，不推送或公开发布。

## 历史交付与目标

资料助手首版及前次四项P2／源码包修复已经完成，原 `.f3da3f48e894e745`／应用 `0.1.0+local.ddcf607b0929` 保持原SHA与[验收](../architecture/reviews/2026-11-01-stability-review-fixes.md)。更早SDK／应用、Alpha、S2和函数指纹记录按原范围保留。独立业务采用继续后续，见[接入流程](independent-onboarding.md)。新源码推送、CI、发布或官网部署均需另外明确授权。
