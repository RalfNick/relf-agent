# 预览版本验证与发布

公开 Alpha 为 [0.1.0a21](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21)。
SDK 与资料助手的安装及验收见[当前交付](current-delivery.md)。
SDK 索引发布使用[a21 PyPI 流程](pypi-publishing.md)。

## 历史发布记录

**a8 候选（2026-10-26）：`relf-agent==0.1.0a8`。** 纳入`ac92006`及`7e9fac1`的CLI／Builder／路由扩展失败清理与重试，不扩功能。相对维护基线`ac92006`仅改版本与安装提示；原a7两包、门禁和验收保持。新原包目录`dist/alpha8-candidate/`，固定外置清单`tools/release_gate_manifest.alpha8.json`，实际SHA与本地结果见[a8说明](releases/0.1.0a8.md)、[a8清单](alpha8-validation-status.md)和[准备记录](../architecture/reviews/2026-10-26-alpha8-candidate.md)。

固定门禁保留311基础／16恢复／9中断，增加21所有权／13CLI清理及两starter，原期限、依赖锁和Linux2CPU／2GiB条件保持。后续仅手动`alpha8-stage-candidate.yml`→`alpha8-release-gate.yml`→`alpha8-pypi-publish.yml`，在同一提交使用准确run／attempt和同两包。远端CI、账号配置与公开发行另需授权；本轮只本地提交，保留`[skip ci]`，单次跳过钩子。官网a6基线不改。步骤见[门禁](release-gate.md)和[a8 PyPI 准备](pypi-publishing-alpha8.md)。

## a7及更早批次（历史记录）

**维护源码（2026-10-25）：** 自定义 CLI Engine 失败清理补丁尚未打包，原 a7 两包与成绩保持。带补丁发行须另行准备唯一版本；继续原 a7 流程则选产品匹配的固定源码，不能以维护 HEAD 的来源预检代替原候选。见[修复与验证](../architecture/reviews/2026-10-25-cli-factory-cleanup.md)。本轮仅本地提交，不推送、触发远端 CI 或公开发布。

**当前候选（2026-10-24）：`relf-agent==0.1.0a7`。** 纳入 `2d17808` 的装配中断清理修复，沿用 `relf_agent`、`relf` 及原执行协议，不扩功能。独立目录 `dist/alpha7-candidate/` 和 `tools/release_gate_manifest.alpha7.json` 固定新两包；原 311／16／两 starter 加独立 9 项中断清理，原期限和 Linux 2 CPU／2 GiB 条件保持。实际成绩、SHA 与外部待办见[a7 说明](releases/0.1.0a7.md)、[a7 清单](alpha7-validation-status.md)及[准备记录](../architecture/reviews/2026-10-24-alpha7-candidate.md)。

准备提交 `8a58986` 已以 RalfNick 推送 main，保留 `[skip ci]`，当次 Actions 为0、网站构建跳过。相同 a7 原包的本地 Linux ARM64 三 Python 已[独立验收](../architecture/reviews/2026-10-24-alpha7-linux-arm64.md)，复验命令见[当前 a7 门禁](release-gate.md#复验当前-a7-原包)。本轮不改 SDK、不重建制品，文档仅本地提交。

后续仅手动 `alpha7-stage-candidate.yml` → `alpha7-release-gate.yml` → `alpha7-pypi-publish.yml`，使用同一提交、准确 run／attempt 和两份原包；账号及流程见[PyPI 准备](pypi-publishing.md)。原生 AMD64／远端 CI 需另行授权，本批不触发或公开发布。原 a6 及更早制品、manifest、工作流与历史成绩保持。官网继续固定已部署的 a6 源码，网站部署不授予 a7 SDK 资格。

## a6 及更早准备记录（历史）

**当前维护（2026-10-24）：** a6 后未发行源码修复同步装配中断清理，并统一当前文档。没有重建 a6 或准备新候选；原 a6 两包、外置 manifest 和历史失败保持。维护源码产品树已不同于原包，原 a6 远端门禁须选择产品匹配的固定源码，不以修改原 SHA 或重建同版本包接纳补丁。后续候选另行冻结、命名和验收。[a6 清单](alpha6-validation-status.md)区分原包资格、已完成的网站部署与 SDK 待办，[维护记录](../architecture/reviews/2026-10-24-alpha6-review-fixes.md)记录本次范围。本次仅本地提交，不推送或公开发布。

**当前a6入口迁移（2026-10-23）：** `relf-agent==0.1.0a6`统一Python导入`relf_agent`、CLI`relf`／`relf-*`。仅移动已有实现和公共入口，不扩功能；`RALF_*`、`.ralf`、数据库及协议标识保持。新旧任务使用独立版本环境，不提供自动History或指纹迁移。原a5及更早制品、记录和历史失败保留。当前独立制品、实际验收和待办见[a6说明](releases/0.1.0a6.md)、[a6清单](alpha6-validation-status.md)和[PyPI准备](pypi-publishing.md)。本轮只本地提交，不推送、触发远端CI、配置账号或公开发布。

以下a5及更早条目保留其各批次范围，不作为a6实际资格。

**当前维护：`relf-agent==0.1.0a5` 改名候选。** 保留`ralf_agent`导入与`ralf`命令，不新增功能。原包、manifest与验收范围分别见[a5说明](releases/0.1.0a5.md)、[a5清单](alpha5-validation-status.md)及[PyPI准备](pypi-publishing.md)。本轮只本地提交，不推送或公开发布；a4原包与下方已完成平台成绩保留，不继承为a5资格。最新更广SDK CI的既有失败仍按[原清单](../architecture/reviews/2026-10-23-sdk-ci-dependency-fix.md)开放。

**原a4维护：独立 `0.1.0a4` Local SDK Alpha 候选。** 包含 `210a79e` 公共契约修复及 `672d0cf` Coding 测试夹具修正；SDK 相对这两个修复提交只调整包版本，不改依赖、Schema 或执行身份。新包目录 `dist/alpha4-candidate/`，固定门禁显式选择 `tools/release_gate_manifest.alpha4.json`。两包 SHA、实际安装结果与未完成步骤见[a4 说明](releases/0.1.0a4.md)、[验收清单](alpha4-validation-status.md)和[PyPI 准备](pypi-publishing.md)。准备提交 `b545aba` 已推送，随后按授权建立默认 `main` 并同步[官网](https://relfagent.com/)入口；原开发分支保留。随后按授权完成a4原包Linux ARM64及原生AMD64三Python版本门禁，暂存run39892431094与原生run39892578674／attempt1固定86823f9，证据已取回复核；账号配置、上传及公开安装待完成。本批不部署网站或公开发布a4。

原 a2／a3 包、历史失败和旧 manifest 保留。原 a3 准备提交 `eb62d57` 已推送，但两包不含后续修复，发布暂停；不能重新使用 a3 版本号、覆盖原包或借旧成绩放行 a4。默认 manifest 继续固定 a2，a4 必须显式传入新 manifest；sdist 内是构建输入快照，执行放行使用最终外置 manifest。

**当前推荐：`0.1.0a2` Local SDK Alpha。** 包含`8e09ec7`的近期修复，SDK仅版本调整；范围见[当前Alpha说明](releases/0.1.0a2.md)。发行源码`1b72c05`已按授权推送；原a1、dev19及全部失败分别保留。本轮已按新授权完成必要推送、固定CI与GitHub预发行，平台关口、门禁修订2与当前结果见[验证清单](alpha2-validation-status.md)，不能沿用原a1成绩。

**公开入口：** [v0.1.0a2](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a2)，精确wheel URL及实测安装步骤见[安装指南](https://github.com/RalfNick/relf-agent/blob/3ead6ec67c279162ced61928411e4d87c5d0f1c2/docs/installation.md#从公开-alpha-安装)。Tag固定验收代码3a92720；当前文档维护不移动Tag或改写原包。GitHub预发行及匿名安装已完成，PyPI未发布。验收见[公开交付记录](../architecture/reviews/2026-10-22-alpha2-public-release.md)。

## 当前a2本地交付

以下是原 a2 交付记录，保持历史锚点；当前本地候选为上文 a4。

新交付目录为`dist/alpha2-candidate/`，只选其中精确wheel／sdist，核对`SHA256SUMS`及`delivery.json`。发行来源为`8e09ec7`加本批发行工作区，完整输入摘要见`source-inputs.json`，不能将原提交或其原dev19 wheel冒充a2。交付包内版本均为`0.1.0a2`，原a1包不覆盖。

```bash
cd /ABS/ralf-agent/dist/alpha2-candidate
shasum -a 256 -c SHA256SUMS
python3.12 -m venv /tmp/ralf-a2-install
/tmp/ralf-a2-install/bin/python -m pip install ./ralf_agent-0.1.0a2-py3-none-any.whl
/tmp/ralf-a2-install/bin/ralf --version
```

当前checkout的[固定门禁](release-gate.md)与外置manifest绑定a2。sdist所含manifest为构建前输入快照，不包含最终制品SHA；使用交付`gate/`工具套件或最终维护checkout的外置manifest，不以修改SHA或仅运行`--plan`放行。

追加的第2版外置门禁只修正一个Session测试观察竞态，原包和本目录的50项校验保持。补验使用当前维护checkout或追加证据中的第2版`gate/`；本目录冻结的第1版工具只对应原本地成绩。完整原失败、前后测试SHA和仍未放行项目见[验证清单](alpha2-validation-status.md)。

```bash
python3.12 tools/release_preflight.py \
  --wheel /ABS/ralf_agent-0.1.0a2-py3-none-any.whl \
  --sdist /ABS/ralf_agent-0.1.0a2.tar.gz --output /ABS/new-a2-handoff
```

本地预检须返回0、`passed_local_preflight`且复制后摘要正确；它检查来源产品、版本和许可证，不运行平台门禁，`publication_ready`保持false。本地实际安装、311／16／2、sdist离线重建及连续示例由独立报告取证。Linux ARM64和原生AMD64三Python版本均按原包／第2版门禁通过；远端a2 CI、GitHub权限／Tag／预发行及匿名安装由各自实际报告验收。预检输出的`publication_ready=false`及外部责任列表仅表示该工具不代签这些步骤，不是当前实时待办；当前状态以本页公开记录为准。

原dev19的S2与指纹资格按原制品和环境引用；新a2不新增服务或模型质量成绩。兼容、旧Worker与未定位未知异常见[当前Alpha说明](releases/0.1.0a2.md#兼容与已知限制)。

## 历史a1流程与原制品记录

以下保留原a1及其后各候选的原始记录。它们不覆盖本页顶部的a2当前候选；历史“后置／待验／不推送”描述当时状态。原a1复验须使用固定维护提交`0b9b6c9682c40285d91994cd831aa93d7e814bf1`的源码与工具，不用当前a2 checkout冒充原输入。

**历史dev13结果（2026-10-21）：** 同一私有a2.dev13（SHA `a4f5fec1ebd0a5783e88c839984f8e582ed24529fad47cf2f7c06769bfbdd8af`），442产品字节不变、不重建制品。用户仅将S2既有统一Activity80改90，其余期限保持，SDK默认不变。并行诊断1通过／374.414秒；首项1通过／436.114秒并清理后才运行剩余17项，结果15通过／2失败／零跳过，正式矩阵合计 **16/18通过**。矩阵并行图再次通过／352.956秒，原递归及冷交接第二Turn仍在ready80失败，关闭CloseIncomplete；两意外schema及hard-kill精确预期保留均保存，自有服务已停止、零停止错误。受影响源码及同包隔离安装各134通过／零跳过；本轮未重跑无筛选全量，前批13819通过／891缺配置跳过仅为历史证据。未找到可安全删去的重复校验，本轮没有追加产品修复，不将性能波动归因于单一配置或将旧失败报绿。**S2／P3-2／第三阶段仍开放**，不推送或公开发布；见[本批记录](../architecture/reviews/2026-10-21-s2-activity90.md)。

**前批本机专项候选：`0.1.0a2.dev5`。** wheel SHA `a25686241dbdf91ab285f76c5cf3de44a10eae056df1f6390f4c44b3e1a1cbb0`，442产品文件源码／wheel／隔离安装一致。定向原五失败3通过／2失败；完整安装回归主动中止（5800通过／139跳过，非全量通过），S2仍未通过，不能作为已支持Coding Session的发行制品。默认材料、两旧History及两starter通过；源码固定的历史部署Worker仍使用各自原包，新默认patch不追溯修改旧History。详见[本批记录](../architecture/reviews/2026-10-20-s2-five-failures.md)。a1及dev4保持原字节和证据，本批不复用a1平台门禁，不推送或公开发布。

**600秒门槛复验：** 产品及wheel未变，只改两处测试常量，安全证据在`dist/s2-600-second-gate-20261020/`，详见[修订验收](../architecture/reviews/2026-10-20-s2-600-second-gate.md)。原360秒失败及a1／dev3／dev4原包和各自证据不变，专项仍未完成。

**前批本机专项候选：`0.1.0a2.dev4`。** wheel SHA `6cf80ff5a776e397625da3c220b84b31a001018b82d0c215f7fffef827250f62`，本地安全证据在 `dist/s2-query-buffer-20261020/`，原包位于其中 `ralf-s2-query-buffer-fix-20261020/wheel/`。默认材料／两原History及starter兼容通过；S2按用户修订600秒门槛首项通过、其余17项12通过／5失败，零跳过，仍不能列为已支持S2。详见[验证范围和兼容限制](../architecture/reviews/2026-10-20-s2-query-buffer-and-session-close.md)。原a1／dev3不可覆盖，显式源码固定的历史Worker继续匹配原包；不推送、不公开发布，不沿用a1平台结论。

**2026-10-20专项恢复：** 用户已恢复函数指纹／S2验证。a2.dev1／a2.dev2为独立本机私有候选；原a1推荐包及其冻结门禁不重建、不覆盖，新候选不能套用原a1平台验收。版本、兼容范围与当前结果见[恢复验证记录](../architecture/reviews/2026-10-20-s2-fingerprint-resume.md)；原a1不包含本轮指纹P2修复，私有a2也未取得S2支持资格。S2仍开放，不推送或公开发布。下文原a1及旧开发批次的“后置”保留其历史范围。

历史推荐 **0.1.0a1 Local 基础 SDK Alpha 未公开候选**。首版范围、实验性能力和平台边界见[Alpha说明](releases/0.1.0a1.md)。基于fc128b8，只统一发行版本和材料，不新增运行时能力；函数指纹专项、S2、完整第三阶段与R01–R26状态保持。

CI检查与构建不自动发布到PyPI／GitHub Release。原a1制品保持不变，后续经授权暂存原包并执行所选原生AMD64手动门禁，CI维护提交已推送；未公开发行。临时未发布草稿已删除；历史制品及失败证据保留，见[远端验收](../architecture/reviews/2026-10-20-alpha1-native-ci-validation.md)。

## 本轮本地交付

候选目录为 `dist/alpha1-candidate/`，包含 `ralf_agent-0.1.0a1-py3-none-any.whl`、`ralf_agent-0.1.0a1.tar.gz`、`delivery.json`、`SHA256SUMS`及有限验收证据。原dev123及更早制品不可覆盖。原包另经授权暂存到Actions artifact；当前仍为未公开候选，不是公开PyPI或GitHub Release。

```bash
cd /ABSOLUTE/PATH/ralf-agent/dist/alpha1-candidate
shasum -a 256 -c SHA256SUMS
python -m pip install ./ralf_agent-0.1.0a1-py3-none-any.whl
ralf --version
```

版本应为`0.1.0a1`。验证记录见[候选验收](../architecture/reviews/2026-10-19-alpha1-release-candidate.md)；首用、连续教程和扩展指南保持原入口。包版本、Run Release、Schema与Worker身份分别管理，本候选不授予额外历史恢复资格。发布前后仍按本文第4节人工核验权限、Tag、精确制品和公开安装；本次不执行这些外部动作。

重复验证使用[固定发布门禁与平台矩阵](release-gate.md)，显式提供原制品与哈希锁定wheelhouse；脚本本身不执行发布。原a1制品仍绑定ba7bc46，维护工具的提交和运行报告单独定位。

### 首版原制品交接预检

在当前维护checkout中执行以下**离线**检查；输出目录必须不存在，原候选不覆盖：

```bash
python3.12 tools/release_preflight.py \
  --wheel /ABS/ralf_agent-0.1.0a1-py3-none-any.whl \
  --sdist /ABS/ralf_agent-0.1.0a1.tar.gz \
  --output /ABS/new-alpha1-handoff
```

预检复用固定SHA／442产品／939测试输入及原显式校正校验，并核对当前源码产品字节、pyproject版本和两包内的Apache-2.0声明／LICENSE／NOTICE。它不import SDK、运行模型或测试、重建包、连接账号、创建Tag或上传文件。成功后才生成只含两份原包的`candidate/`、`candidate.sha256`和`preflight.json`；复制后再次核对SHA。失败输出保留，不能把`candidate.pending/`当作成功交接目录。

交接放行须同时满足CLI返回0、`preflight.json`为`passed_local_preflight`及`candidate.sha256`核对通过，不能仅凭`candidate/`存在放行。该状态只说明上述本地检查通过，`publication_ready`仍为false；原生AMD64／远端CI须有各自实际报告，公开发行权限／授权、公开安装及独立采用仍分别列出，不能由本地预检代签。原包仍来自`ba7bc46`；新工具、测试和文档不回填原sdist，也不以同版本重建包替代它。当前checkout与原产品树不同时，预检拒绝，需要明确另起版本与验收，不能修改固定SHA绕过。

交接目录准备后按[原生／手动CI步骤](release-gate.md#原生-amd64-与远端手动-ci)操作。本轮已授权的暂存run为39361602003、原生通过run为39362466673，原包摘要及三版本完整回执已复核；artifact保留14天，失效后须重新暂存精确原包。只形成所选基础SDK平台证据，不触发公开发行或宽泛CI。

公开发行前还须人工核对目标仓库、维护者／PyPI项目控制权、最终源码提交／Tag、原包SHA与有限平台声明。上述检查与公开发布均未执行；只有另行授权后才进行。函数指纹与S2继续后置，不能据本地预检关闭完整第三阶段。

## 历史基础 SDK 制品（dev123）

原目录为 `dist/basic-sdk-dev123/`：

- `ralf_agent-0.1.0.dev123-py3-none-any.whl`：已验证的安装包。
- `ralf_agent-0.1.0.dev123.tar.gz`：包含源码、测试、文档与连续示例。
- `delivery.json`：精确 SHA、工作区来源和有限验证范围。
- `SHA256SUMS`：目录校验清单。

```bash
cd /ABSOLUTE/PATH/ralf-agent/dist/basic-sdk-dev123
shasum -a 256 -c SHA256SUMS
python -m pip install ./ralf_agent-0.1.0.dev123-py3-none-any.whl
ralf --version
```

版本应为 `0.1.0.dev123`。先按[首用教程](getting-started.md)完成审批和重启，再按[连续教程](support-journey.md)加入已有能力；遇到失败按[现象与错误码](recovery-guide.md#按现象定位下一步)定位。扩展模式见[扩展指南](extending.md)。

[本批验收](../architecture/reviews/2026-10-19-dev123-sdk-stabilization.md)分别记录受影响源码 379 项、安装 160 项、两条 starter、既有服务 24 项及独立 CI 适配器门禁 11 项。局部结果有重叠，不作为全量验收或真实模型成绩；本机执行相同门禁不等于 GitHub Actions 已运行。服务仅使用本批新建的本地 Temporal／PostgreSQL，关闭记录随制品保留。

不覆盖 dev122 或其他历史目录。包版本、Run Release、SQLite Schema 和 Temporal Worker 身份分别管理；本批不改存储格式，也不新增旧 History／函数指纹兼容资格。已接受任务保留原匹配组件和 Worker，替换方法形状仍须保持原资源及来源契约，不能静默重绑。函数指纹和 S2 继续后置，不恢复专项。

## 历史基础 SDK 制品（dev122）

原目录为 `dist/basic-sdk-dev122/`：

- `ralf_agent-0.1.0.dev122-py3-none-any.whl`：已验证的安装包。
- `ralf_agent-0.1.0.dev122.tar.gz`：包含源码、测试、文档与连续示例。
- `delivery.json`：精确 SHA、工作区来源和有限验证范围。
- `SHA256SUMS`：目录校验清单。

```bash
cd /ABSOLUTE/PATH/ralf-agent/dist/basic-sdk-dev122
shasum -a 256 -c SHA256SUMS
python -m pip install ./ralf_agent-0.1.0.dev122-py3-none-any.whl
ralf --version
```

版本应为 `0.1.0.dev122`。先按[首用教程](getting-started.md)运行审批／恢复，再按[连续教程](support-journey.md)逐步增加能力。[本批验收](../architecture/reviews/2026-10-19-dev122-review-fixes.md)区分源码、安装、回归和实际服务证据，不将不同范围拼成全量验收。

不同可安装候选使用独立版本和目录，不覆盖 dev121。包版本、Run Release、SQLite Schema 和 Temporal Worker 身份分别管理。**本批 scoped 语义 Facts 资源新增窗口模式身份**，旧任务须保留原匹配环境，不能静默重绑；普通游标资源身份保持。不新增旧 History／函数指纹兼容资格，也不恢复 S2。

以下各段保留对应历史制品的原始范围。

## 历史基础 SDK 制品（dev121）

原目录为 `dist/basic-sdk-dev121/`：

- `ralf_agent-0.1.0.dev121-py3-none-any.whl`：安装用包。
- `ralf_agent-0.1.0.dev121.tar.gz`：包含文档和连续示例的源码包。
- `delivery.json`：精确制品 SHA、源码输入、安装验证和未验收范围。
- `SHA256SUMS`：该目录的文件校验清单。

```bash
cd /ABSOLUTE/PATH/ralf-agent/dist/basic-sdk-dev121
shasum -a 256 -c SHA256SUMS
python -m pip install ./ralf_agent-0.1.0.dev121-py3-none-any.whl
ralf --version
```

`ralf --version` 应为 `0.1.0.dev121`，也可用 `python -m pip show ralf-agent` 核对安装元数据。安装后先按[首用教程](getting-started.md)验证审批与重启，再按[连续工单教程](support-journey.md)增加能力。没有公开发布到 PyPI／GitHub Release，本地提交不等于公开发行。

本候选已完成19模块源码290项、最终wheel独立安装82项及两项原starter审批／进程恢复；精确SHA和限制见[本批验收](../architecture/reviews/2026-10-19-dev121-basic-delivery.md)。这些是分别取证的有限范围，不合并为同次全量通过。

每个推荐的不同可安装版本使用唯一版本号。后续修改使用新的预览版本，不在当前目录覆盖已验证的 wheel；历史 dev120 同版本多候选只作为内部实验记录，通过原目录和 SHA 定位。

包版本、Run Release、SQLite Schema 和 Temporal Worker 身份是不同概念。升级安装不能改写旧 Run：保留旧数据、原组件和匹配 Worker，按[恢复指南](recovery-guide.md)与[备份／回退](framework-backup-restore.md)操作。此包没有执行新的旧 History／函数指纹兼容专项，不能据包版本递增声称所有历史任务可直接续跑；S2 及完整分布式组合仍后置。

以下各段为历史制品证据，不能视为本包同次验证结果。

## 历史基础 SDK 制品（dev120）

本轮交付物放在仓库的 `dist/basic-sdk-b871f61/`：`ralf_agent-0.1.0.dev120-py3-none-any.whl`、`SHA256SUMS` 与 `delivery.json`。这是本地制品，未推送或发布到远端；当前支持范围只以[当前摘要](implementation-status.md#当前交付摘要)为准。

```bash
python -m pip install "/ABSOLUTE/PATH/ralf-agent/dist/basic-sdk-b871f61/ralf_agent-0.1.0.dev120-py3-none-any.whl"
ralf --version
ralf --format text init my-agent
cd my-agent
python -m agent_app --ticket INC-001
```

完整审批与跨进程恢复按[首用教程](getting-started.md)执行；模型与工具定制从[SDK指南](sdk-model-tools.md)开始。安装前在制品目录执行 `shasum -a 256 -c SHA256SUMS` 核对文件；路径及命令由使用者替换为实际位置。

本轮复用固定产品的完整离线源码回归（12,749通过／838配置依赖跳过）、原独立安装62项及其他已登记基础证据；最终wheel已通过隔离安装、版本／入口、starter审批、重复审批、恢复及原命令回读验证，业务只写入一次，结果见 `delivery.json`。wheel与交付记录的SHA-256校验通过。该smoke不改称完整安装矩阵或新的真实模型质量，阶段未验收项保持不变。后续CLI核验便利命令等可选项不进入本轮，现有SDK人工核验可用。

## Temporal 工具结束证据补丁

原 `basic-sdk-b871f61` 制品保留，不替换其哈希。后续发现默认无 `ToolExecutionOwner` 的 Temporal 工具存在P1：超时工具经人工确认效果后，另一个工具成功可能让父任务提前结算。新补丁 `dist/p3-tool-end-20261016/` 的同版本wheel独立校验、安装与验收，细节见[补丁记录](../architecture/reviews/2026-10-16-temporal-unowned-tool-end.md)。该批证据绑定该精确制品，后续增量按各自验收选择；不能只凭 `dev120` 版本号区分。

补丁用 `ralf-unowned-tool-end-evidence-v1` 标记保护新Run，默认Card／普通发布身份保持。无标记旧History为确定性重放保留原行为，**没有自动升级或追溯修复**；重放通过不等于原风险消失。默认Local起步不受本问题影响。无Owner的原工具超时后，即使外部已看到线程退出，没有原History结束回执仍保留义务；没有新增人工清除入口。旧未知Run的安全迁移／处理仍是开放项，不能据本补丁关闭P3-3或P3-5。

## P3-3 scoped 人工恢复增量

后续已验收制品 `dist/p3-scoped-manual-final-20261016/ralf_agent-0.1.0.dev120-py3-none-any.whl`，SHA256 `4c90e3312f611676e6bc12d126810511621dffe1b2bff6949638766692c417ac`，附 `verification.json`／`SHA256SUMS`。它包含上述新Run结束证据修复，并补原普通Tool在默认scoped满容量后的有限人工核验路径。源码／隔离安装各1,233项及实际SDK图child验收见[本批记录](../architecture/reviews/2026-10-16-temporal-scoped-manual-recovery.md)。默认Local基础制品仍冻结，P3-3／其他阶段未关闭，旧不安全Run未追溯升级；所选实验发布指纹变化后，旧History仍使用原匹配Worker。中间候选与失败包不作为交付物替代此精确制品。

## P3-4 身份与脱敏审计增量

本地制品 `dist/p3-service-audit-20261018/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `101e537100f0531e6cc3fdde31713b24ba83969644c0640bc05c63cba5097ba3`，附`verification.json`与`SHA256SUMS`。
原基础／P3-3制品不覆盖。本批默认关闭审计，原Card、普通发布身份及保存默认History兼容通过。
有限源码／安装／实际HTTP证据及4项已复现的原输入夹具失败分别登记于[验收记录](../architecture/reviews/2026-10-18-p3-service-audit.md)。
安全保留和所选远程身份／审计尚未完成；不宣称完整P3-4或强制耐久审计。仅本地提交，不推送／发布。

## P3-4 默认Local保留增量

本地制品 `dist/p3-local-retention-20261018/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `068b90130f25dd9a7a3ada5ec7e55d2c5f3cae6831231a938f6eb3622c149111`，附验证及校验清单。
源码／隔离安装各245项通过，旧已安装SDK可读压缩原库；使用限制及证据见[验收记录](../architecture/reviews/2026-10-18-local-retention.md)。
这是显式工作副本逻辑压缩，原动作／效果／幂等与恢复证据不删除，完整P3-4仍开放。
上批审计及HTTP证据仍绑定原439文件wheel，不拼为本440文件同次实际服务验证。

## P3-4 所选远程身份／审计补证

本批没有产品改动或新wheel，继续使用上述440产品的`068b901…`原制品。
实际HTTP／Temporal／PG双身份与审计2项通过，资源授权交集安装52项通过，
原始文件与范围见[验收记录](../architecture/reviews/2026-10-18-temporal-scope-audit.md)。
仅此所选子集补证，完整P3-4的PG安全保留仍待；旧失败及原制品不覆盖。

## 1. 准备版本与兼容说明

1. 同步 `pyproject.toml` 和 `src/ralf_agent/__init__.py` 中的包版本。
2. 更新 [CHANGELOG](../CHANGELOG.md)、[实现清单](implementation-status.md) 和已验证的使用指南。
3. 分别审查包版本、内核 Manifest 身份、SQLite Schema 和命令摘要的兼容性；安全补丁不自动意味着旧 Run 可恢复。
4. 明确列出已支持的 OS／Python、适配器和验证类型。当前 CI 为 Linux、Python 3.11／3.12／3.13；本地开发可在 macOS 验证。

dev6 新增 Harness／Executor 固定身份与接收阶段语义，内核改为 local-4。dev3–dev5 的 local-3 Run 可观察、取消及人工核验，继续需原版本和原配置；不静默迁移。SQLite Schema v1、dev3 起的调用方 submit 摘要保持不变，相同请求可找回旧回执，但不能用新内核续跑。dev1／dev2 历史 submit 摘要重放仍需原版本；自动摘要／Run 迁移尚未交付。

dev9 保留 dev8 默认 Manifest 和缺省 Chat identity。实际制品验证需先安装 dev8 创建任务，再安装 dev9 用原默认工厂重放回执并续跑；同一离线 HTTP fixture 也要验证旧 Chat 配置。启用 Recall／Knowledge／planner／profile、生成参数或流模式会固定新的身份；不能在旧 Run 上静默启用新策略，也不能因同一提交找回回执就忽略配置不匹配。

## 2. 在干净检出中验证

首版a1使用已冻结的有限门禁；先按[门禁指南](release-gate.md)准备wheelhouse，再在对应平台执行。以下只读计划不会运行测试：

```bash
python3.12 tools/release_gate.py --plan
python -m ruff check .
python -m ruff format --check .
git diff --check
```

实际放行须执行带明确`--wheel`、`--sdist`、`--wheelhouse`和全新`--output`的门禁，不能以`--plan`代替。函数指纹专项和S2仍后置；广泛源码回归、真实服务和模型评测另行授权及记录，不自动作为本门禁步骤。

后续新候选使用干净构建目录，不用`dist/*`混入历史wheel，也不覆盖已验收的a1包。新制品或测试集合变化须同步审查manifest／lock和实际门禁证据。记录源码提交、维护工具提交、平台、依赖和制品SHA；离线门禁不构成真实模型质量成绩。

## 3. 在源码目录外安装 wheel

这里 `/path/to/ralf_agent-0.1.0a1-py3-none-any.whl` 是实际构建文件的占位路径。使用新的虚拟环境和源码目录外的临时目录，避免 editable install 或 PYTHONPATH 掩盖打包遗漏。

```bash
python3 -m venv /tmp/ralf-wheel-check
source /tmp/ralf-wheel-check/bin/activate
python -m pip install "/path/to/ralf_agent-0.1.0a1-py3-none-any.whl"
python -m pip check
mkdir /tmp/ralf-release-smoke
cd /tmp/ralf-release-smoke
ralf --version
ralf --format text init my-agent
cd my-agent
python -m agent_app --ticket RELEASE-001
```

确认停在 waiting_approval，然后按 [首次使用指南](getting-started.md) 从独立进程 inspect、批准、resume。再重提原命令，核对回执／Run ID 稳定和业务写入没有重复。检查包内包含 starter，生成项目不导入 `examples`。源码包还应包含文档、许可证和测试所需文件。

dev6 制品还需核对 Harness／ToolExecutor／DTO 公开导入、默认与自定义组件身份拒绝恢复，以及两个接收提交后的真实进程故障回归。源码示例使用 [execution_components.py](../examples/execution_components.py)；wheel 不要求包含或导入仓库 examples。保存新／旧内核的拒绝续跑证据，不能只验证一次无故障运行。

dev7 制品还需在源码目录外运行 `ralf init my-knowledge-agent --template rag`，测试中英文来源与无证据拒答，独立进程 resume、原引用版本和 tombstone／TTL 不被启动过程复活。核对 Recall／Knowledge／Vector 的公共导入；两个 RAG 崩溃窗口分别保持原快照及直接采纳已收响应。Embedding 未配置时不产生远程调用。

dev8 制品还需运行 `ralf init my-config-agent --template config`，在只改默认版本后从新进程恢复旧任务，核对原 profile／模型／工具及精确命令回执。补充资源构造／关闭失败重试和真实线程活动时切换拒绝；核对 ExecutionEngine、KnowledgeContextPort、RecallPlanner 与配置 API 的公开导入。配置缺少旧版本时应拒绝续跑，原回执查询不依赖该版本装配。

dev9 制品还需验证三个 HTTP/SSE 协议和 DeepSeek 固定 non-thinking 参数，独立 model 模板的占位/缺凭据拒绝及实际离线 HTTP 配置运行。核对全部公开导入和原 oncall/rag/config 模板字节保持一致。fixture 请求不能记为线上兼容/模型质量成绩；真实付费调用另行执行与记录。

## 4. 人工发布与安装核验

发布者先确认项目名控制权、维护者权限、目标仓库和预览版本号。审查 release notes、许可证、产物清单与摘要后，再通过授权的 PyPI 上传方式或 GitHub Release 界面发布已验证的精确产物；不要把新打包或依赖重新解析视为等同于此前验证的 wheel。

发布后从目标发行入口下载或安装对应版本，在新的虚拟环境中执行同样的 wheel 冒烟与恢复流程。只有这一步通过，README 才能把该 PyPI 安装命令／Release 下载链接列为已验证入口。保留上传记录、产物摘要和安装验证报告；不要把仓库存在等同于发行包可安装。

## 5. 发布后的维护边界

发布说明应注明预览 API、当前能力和升级限制。漏洞处理见 [安全政策](../SECURITY.md)，功能／缺陷贡献见 [贡献指南](../CONTRIBUTING.md)。

变更固定身份或存储格式前，先实现迁移／拒绝策略与真实恢复测试。未知业务效果先核验；回滚程序版本并不自动回滚数据库或远端写入。修复发布不能依赖删除执行日志来获得干净状态。

dev12 制品还需在源码外运行 `ralf init my-parallel --template parallel`，验证历史 Profile 恢复、分支 Session／审批、共享预算与五个崩溃窗口；旧 dev11 native/v1/v2 请求／Manifest 保持精确，dev11 续跑 v3 在派发前拒绝。检查终态资源尚未静止时仍保留 Session 预留，原生授权回调核验不会再次派发。

## P3-3 原Run必要控制增量

制品`dist/p3-run-command-20261016/ralf_agent-0.1.0.dev120-py3-none-any.whl`，SHA256
`185b1d23c5967ba29daad647be9d56f9a3ac36559150dc9ac14d275165c900b2`，附独立
`verification.json`／`SHA256SUMS`。它包含前批修复及本次原Run必要控制运输窄修。
源码／隔离安装各1,272项；相同wheel三个实际SDK场景分别通过，原失败、warning及
各自运行快照详见[验收记录](../architecture/reviews/2026-10-16-temporal-run-command-capacity.md)。
此前12组制品不变。默认Card／普通发布与保存History兼容通过；所选实验指纹变化，
历史所选发布仍需精确匹配Worker。不可变旧Worker只保留原Update兼容路径及其上限，
没有追溯修复或未知义务清除。完整P3-3、原P3-2失败及后续门槛均未关闭。

## P3-3 scoped 人工证明运输增量

制品`dist/p3-manual-transport-20261016/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `1d083edf1bcfddf22bdfee71ca2dc58174764424ff98c7177a0b555f62e0f95f`，附
`verification.json`／`SHA256SUMS`。源码／隔离安装各1,316项；同包真实压力和旧manual
Worker兼容分别通过，详见[验收记录](../architecture/reviews/2026-10-16-temporal-scoped-manual-transport.md)。
此前13组制品不变。默认发布／保存History兼容通过；所选实验指纹变化仍要求匹配的
历史Worker。旧manual Worker兼容路径保留其Update上限，没有追溯升级或清除未知义务。
首次结束ACK等剩余生命周期、完整P3-3及P3-2原失败不关闭。


## P3-3 原执行结束运输候选

制品`dist/p3-execution-end-final-20261016/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `9cbea0c142741001ff445ec0179f50195ae1f41e03146a943b81f79c576169f7`，附`verification.json`／`SHA256SUMS`。
源码／独立安装各2,340 passed／6 skipped，434产品一致，默认声明和保存History兼容通过。
它只修复四类原end运输，不增加准入；同包真实Temporal **2 passed／1 failed**，
公有部署后续效果ACK的begin登记仍在2,000 Update上限失败，Owner未排空，不能作为该
组合验收通过的发行。默认Tool压力／重启和旧Worker兼容有通过证据；此前14组冻结
制品不变，实验发布指纹变化仍须匹配历史Worker。原失败及8条失败History重放、完整
P3-3／P3-2门槛见[验收记录](../architecture/reviews/2026-10-16-temporal-execution-end-capacity.md)。
仅本地候选，不推送或发布远端。


## P3-3 公有begin／seal容量修复

制品`dist/p3-deployment-lifecycle-final-20261016/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `e71780943d331351aa47192aca83d4278a55ab027b103ba8141c3da564040a67`，附独立校验与
验收JSON。源码／隔离安装各2,381 passed／6 skipped，435产品一致；同包实际3 passed／
21.426秒，原公有普通2满2,000 Run Update后效果ACK、实际结束、封存退休和Owner关闭
通过。两类旧Worker按各自端点验证；旧selected仍需匹配SDK／Worker／replayer，不放宽
当前版本校验。默认配置／保存History及此前15组制品校验通过；旧有限候选与原失败
保持不变。原指纹错误、一次源码组超时与最终复核分开记录，见[验收记录](../architecture/reviews/2026-10-16-temporal-deployment-lifecycle-capacity.md)。
仅该公有恢复子集完成；完整P3-3、P3-2/S2、Registry／Session／native和其他History门槛
继续开放。不推送或发布远端。

### 同一制品的独立HTTP／PG补证

上述435文件制品未重建。其原安装包的HTTP／Temporal／PostgreSQL三场景独立
**3 passed／26.847秒**，受影响离线47项通过，产品／测试输入不变。此前16组制品
及其原验收JSON／SHA256SUMS均保持有效；新证据见[冻结范围核对](../architecture/reviews/2026-10-16-phase3-control-evidence-audit.md)。
这不关闭完整P3-3，也不替代原S2失败、模型质量或外部采用验收。

## P3-3 原Registry退休容量修复

制品 `dist/p3-registry-retirement-20261018/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `7a2dc32ab734956b5998bb9cb48d36e575fd60025e6aee9f605560d36cc06cd6`，
附独立 `verification.json`／`SHA256SUMS`。436产品文件与源码／隔离安装一致，安装
2,404 passed／6配置依赖跳过；源码8项socket沙箱失败的原样复验及分批证据单独保留。
相同wheel真实Temporal3 passed／28.621秒，含原Registry满2,000 Update后安全退休、
原Run压力及默认Tool结束，均有重启／History／owned关闭证据。默认发布／保存History
兼容和此前16组制品校验通过。只关闭该根退休子门槛；本批没有新HTTP／PG、模型质量
或native Coding压力验收，历史selected仍用匹配SDK／Worker。完整P3-3／P3-2及后续
门槛保持开放，详见[验收记录](../architecture/reviews/2026-10-18-temporal-registry-retirement-capacity.md)。


## P3-3 公有原Action强人工证明容量修复

制品 `dist/p3-public-manual-20261018/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `6dad78871e44f579109838e45a6f8b7cc98ebc1938cc80570532e0a108748e23`，
附独立 `verification.json`／`SHA256SUMS`。437产品文件与源码／隔离安装一致，911测试
输入固定；源码和安装各2,429 passed／6配置依赖跳过。相同wheel真实Temporal
1 passed／127.745秒：原Registry4,096逻辑身份＋2,000 Update后首次强人工核验、
实际结束与效果ACK分别保护额度、原回执、根退休及Worker重启／History重放通过。
使用相同CLI、原服务默认值和新自有数据库，原180秒场景期限保持，服务已关闭。
默认声明／保存History和此前17组制品校验通过。只关闭该恢复子门槛，没有新PG／HTTP、
模型质量或native Coding压力验收。旧selected仍用匹配SDK／Worker，完整P3-3、P3-2原
失败及后续门槛保留；详见[验收记录](../architecture/reviews/2026-10-18-temporal-public-manual-capacity.md)。仅本地提交，不推送或发布远端。


## P3-3 原Coding回执与停止容量修复

制品 `dist/p3-coding-recovery-final-20261018/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `62837413eaab1764d00f6ee70ee0565c8f9e00c541eca4992c3988da68ff5426`，
附独立 `verification.json`／`SHA256SUMS`。438产品与源码／隔离安装一致；源码及安装
129模块各2,454 passed／6配置跳过，之后测试夹具增量另验88项（0跳过）。
相同wheel实际Temporal／PG 2 passed／58.684秒，覆盖正常原stop和原单Agent
Coding满2,000 Update后的必要取消／恢复、PG采纳、原stop ACK重启、退休及安全关闭。
源码／安装后的服务及清理夹具修订分开记录，不声称913测试文件跨所有批次不变。
默认发布／保存History与此前18组制品校验通过。原失败及失败服务卷仍保留；正常满容量
续跑的新grant未升级，不外推实际Docker、模型质量、Coding父级压力或完整P3-3。
历史selected使用匹配SDK／Worker；P3-2及后续门槛保持。详见[本批验收](../architecture/reviews/2026-10-18-temporal-coding-recovery-capacity.md)。
仅本地提交，不推送或发布远端。


## P3-3 已封存Coding父级资源关闭修复

制品 `dist/p3-coding-parent-sealed-20261018/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `196c9877afe600598f4b29f27c4378d0ed11bf4064579a0f3720eea7734e77dd`，附独立 `verification.json`／`SHA256SUMS`。
438产品及916测试文件在最终源码／隔离安装／实际验证中固定；131模块源码和安装
各2,526 passed／6配置跳过。默认发布和保存原／续接History兼容通过；此前19组制品
校验不变。同包真实Temporal／PG正常及已封存Parent2,000 Update压力2 passed／
171.032秒，原回执、PG采纳、实际停止、退休、Worker重启／History与owned关闭通过；
94项夹具／清理单独通过。失败候选、SDK并发封存drive竞态及失败卷保持；已放弃的
Parent运输候选不作为交付物。最终仅一个产品模块复用原完整只读封存验证，无Parent
协议／业务授权扩展。历史所选发布仍需匹配SDK／Worker，原基础制品不替换。

只关闭已封存原Parent资源关闭子门槛；未封存首次采纳、任意History、实际Docker、
模型质量及完整P3-3／P3-2／后续阶段不由此推定。见[验收记录](../architecture/reviews/2026-10-18-coding-parent-capacity-probe.md)。
下一批仅核对冻结P3-3证据。仅本地提交，不推送或发布远端。


## P3-3 冻结交付门槛收口

2026-10-18 [P3-3证据归并](../architecture/reviews/2026-10-18-p3-3-closeout.md)接受所选
最小服务控制、持久观察、有界背压及原任务必要取消／恢复门槛。运行时代码仍为
`9eb8c35`，复用上述原精确制品，未重建wheel或改写此前的批次验证记录。
20组既有制品校验及原始XML／HTTP结果／Parent和leaf History再次核对通过；
各批次结果不相加冒充单次全绿，不声称最新wheel重跑全部历史服务矩阵。
本批没有新模型或服务调用、全量阶段回归或新的历史selected兼容声明。

当前原包的 `whole_p3_3_complete=false` 仍表示该修复批次单独验收的范围；
新的[P3-3收口审查](../architecture/reviews/2026-10-18-p3-3-closeout.md)是独立的冻结要求
归并结论。P3-2/S2原失败及P3-4／5／A依赖保持，完整第三阶段、R01–R26及企业可用
不由一个门槛推定。仅本地提交，不推送或发布远端。


## P3-A 独立候选验证（2026-10-18）

候选 `dist/p3-candidate-20261018/ralf_agent-0.1.0.dev120-py3-none-any.whl`，
SHA256 `26546603a6bd9370dfc0bca71f48ecc83310ba3d52a8259fd1847d3a62e61ade`。
基础交付和此前各包不覆盖；同dev120按SHA区分。442产品仅一处SDK修复：允许
原Update-only Worker的合法`outcome_unknown` Parent接收必要取消，原完整
Scope／namespace／epoch／两次查询及typed回执检查保持。

受影响源码123项、隔离安装126项均零失败／跳过；同包真实PG／Temporal／HTTP与
两次全数据恢复25项通过（52.825秒）。默认发布材料、两份原保存History、
首用审批／重复回执／跨进程恢复通过，业务只写一次。首轮完整回归13,341通过／891跳过／24失败；仅补SDK观察、Workflow patch与namespace隔离夹具后，最终源码272项及安装275项通过。产品未再变化，最终930测试／20额外输入固定，第二轮完整回归13,374通过／891配置跳过、零失败／错误（JUnit 2224.610秒）。制品附`verification.json`、最终与首轮测试输入清单及`SHA256SUMS`，原失败保留。
旧不可变Worker同原任务取消RED→GREEN及零Signal取证通过，三份完整原History
由匹配Worker重放；其原执行停止未知不因人工效果核验清除，完整脚本的后续父级
quiescent等待失败保留。详见[候选记录](../architecture/reviews/2026-10-18-candidate-verification.md)。

用户明确授权独立候选验收。P3-2/S2原360秒失败、P3-A整体及第三阶段未完成保持；
没有新功能矩阵、模型质量或任意History迁移声明。仅本地提交，不推送或发布远端。
