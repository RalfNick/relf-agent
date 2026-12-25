# Relf Workspace

独立的本地 Web App。HTTP 负责创建会话、提交消息、读取历史和取消任务。SSE 负责实时显示任务进度和回复。开发进度和后续验收见 [开发计划](ROADMAP.md)。

## 启动

在仓库根目录安装依赖并启动。

```bash
python -m pip install -e '.[server]'
python -m apps.web
```

打开 [Relf Workspace](http://127.0.0.1:8765)。默认使用本地演示模型，回复会显示本轮和上轮输入。先发送「请记住北极星」，再问「我刚才说了什么？」即可观察多轮上下文。生成过程中可以刷新页面，或点「停止」取消任务。

如果已经配置 `OPENAI_API_KEY`，可用自己的 OpenAI Responses 模型 ID 启动。

```bash
python -m apps.web --model YOUR_MODEL_ID
```

默认监听 `127.0.0.1:8765`，可通过 `--port` 更改端口。会话及事件保存在 `.ralf/web-app/demo` 或 `.ralf/web-app/openai`。可用 `--data-dir` 选择目录。每个目录由一个本地服务实例持有。

从旧入口迁移时，用 `python -m apps.web` 并保留原来的 `--data-dir` 和仓库配置。自定义数据目录中保存着会话、仓库任务、PR 发布记录及 CI 状态缓存。

## 管理会话

侧栏可按项目、状态和关键词筛选。运行期间可切换会话，等待批准、测试失败和执行失败的任务会出现在「需处理」中。点标题旁的会话设置可以改名或归档，归档保留历史、产物和 worktree。运行中的会话需先结束或停止。

未发送的输入、仓库选择和测试命令保存在本标签页的 `sessionStorage`，按工作台与会话隔离。刷新后可恢复，关闭标签页后可能丢失。长任务会显示执行进度。宽屏可收起右侧「任务详情」，手机上直接在回复下查看产物。

## 执行模式

新建会话时，可在输入框旁选择「多 Agent 规划执行」。规划 Agent 根据任务分工，分析和复核 Agent 并行执行，汇总 Agent 在收到两份结果后给出最终答复。计划和执行状态会显示在会话内，刷新后可重新查看。

选择「Coding + 文档示例」并发送「修复折扣价示例，运行测试并生成变更说明」。Coding Agent 为内置 Python 示例提交修复，测试节点在临时目录分别执行修复前后的单元测试。只有验证成功，文档 Agent 才会根据实际 diff 和测试日志编写说明。会话中可下载 `discount.patch`、`CHANGELOG.md` 和 `tests.txt`，刷新页面后仍可下载。该模式的代码修改范围是内置示例函数的返回表达式。

### 原生 Codex 仓库任务

该模式使用框架管理的原生 Codex 容器执行代码修复。启动前准备运行中的 Docker、[固定 Codex 镜像](../../docs/codex-coding-preflight.md#固定环境与实际证据)、测试依赖已安装的本地镜像和 `OPENAI_API_KEY`。下面以 Python 仓库为例。

```bash
docker build -t relf-web-python-tests:3.12 - <<'EOF'
FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir 'pytest==8.4.2' 'httpx==0.28.1' 'jsonschema==4.25.1'
EOF
python -m apps.web --model gpt-6.2-sol --port 8769 \
  --data-dir .ralf/web-app/repositories --repository /absolute/path/to/relf-agent \
  --native-test-image "$(docker image inspect --format '{{.Id}}' relf-web-python-tests:3.12)"
```

可以重复传入 `--repository`，在网页里选择要处理的仓库。新会话选择「原生 Codex · 仓库任务」，填写修复需求和测试命令，再点击「批准容器执行与仓库修复」。默认每轮锁定提交时的 `HEAD`，从 Git 导出受支持的代码、配置和测试文件，在新建的 `codex/web-repo-*` worktree 保留改动。默认 worktree 根目录是 `~/.codex/worktrees`，可用 `--worktree-root` 配置。源仓库里的未提交文件不会进入任务。导出按文件类型和目录限制范围，会跳过文档、隐藏目录和符号链接。

测试命令在独立的无网络容器里运行，能在临时仓库副本中生成缓存和构建文件。会话会显示退出状态、worktree 路径和可展开的 diff，还可下载 `changes.patch`、`CHANGELOG.md` 和 `tests.txt`。测试退出非零时仍保留 diff 和日志，方便复查。测试镜像需要预装执行命令所需的工具与依赖。

需要执行测试现场生成的 CLI 夹具时，可在仅配置可信仓库的独立服务上启用 `--native-test-exec-fixtures`，再为 pytest 指定 `--basetemp=/fixtures/pytest`。原生执行器的进程校验还需要镜像提供 `/bin/ps`（Debian 的 `procps` 包）。镜像或执行选项变化后需新建会话，既有会话仍可查看。此选项默认关闭，开启后该服务的仓库测试容器会多一个 64 MiB 的临时可执行目录 `/fixtures`，容器退出即销毁。`/tmp`、`/repo`、非特权用户及无网络设置不变。

### 接续修改和修复测试

上轮已完成、有未发布变更且仓库一致时，可勾选「继续修改上轮 worktree」。操作会沿用原始提交、专用分支和上轮补丁。切换仓库会清除勾选。若分支、暂存区、文件或发布状态变化，服务会拒绝接续。保留人工编辑，核对现场后再决定下一步。

测试失败时可以点「起草修复请求」。页面会填入退出码和最多 8 个 pytest 用例标识，复用原测试命令，允许编辑。已有草稿不会被覆盖。用户仍需发送请求并批准新一轮容器执行。连续两轮修复未通过时，页面提示人工复核日志，仍可手动输入需求。

每轮保留 `tests.txt` 和 `CHANGELOG.md`。接续后可分别查看本轮增量 `increment.patch` 和累计变更 `changes.patch`，可展开文件查看增删行及行号。以最新一轮的累计变更作为发布范围。

`--native-repo` 仍可启动此前的固定段落修复示例。

### 审阅并发布 Draft PR

为服务进程配置 `GH_TOKEN`、`GITHUB_TOKEN` 或 `GITHUB_PERSONAL_ACCESS_TOKEN`，可以从已完成的仓库任务打开「审阅并创建 Draft PR」。GitHub 凭据需要能推送到该仓库的 `origin`，并有创建 Pull Request 的权限。审阅页展示发布范围、目标分支、完整 diff 和 Draft PR 说明，可以填写提交标题及正文。

测试未通过时，确认按钮默认禁用。若确实要发布失败状态的草稿，需另行勾选确认，PR 正文会显示失败警告和退出码。审阅时请核对文件、目标、可见性和测试结果。

点击「确认提交、推送并创建 Draft PR」后，服务会复核 worktree 与原 diff 一致，在专用分支创建提交，将该提交推送到 GitHub，并向仓库默认分支创建 Draft PR。发布进度会持久化，连接中断后重新打开审阅可以继续同一次发布。重试时会重新核对权限、目标分支和仓库可见性，目标发生变化时停止发布。

发布后，会话内的「PR 与 CI」会定期刷新 PR 状态以及 GitHub Checks、Commit Status 的进度。展开一项检查可查看摘要、注释及 Actions 作业步骤。已结束的 Actions 作业提供日志预览，完整日志可从检查链接打开。其他 CI 平台通过各自的检查链接提供日志。刷新页面会重新打开上次查看的检查并读取日志，GitHub 暂时不可用时保留最近成功获取的检查状态。读取 Actions 作业和日志需要相应的 GitHub Actions 读取权限。

「筛选检查」将失败、取消、进行中等状态分开展示。点开失败作业可查看失败步骤、最近一次失败的 pytest 统计和排查建议。每个作业最多扫描 8 MiB 日志，只预览已读取部分的末尾 64 KiB。排查建议最多列出 8 个不同的失败用例，忽略参数值，与 PR 及检查提交绑定。页面分别提示扫描中断、用例未全部列出和预览截断。此功能只读，不会运行日志中的命令、提交代码或重试远端作业。

### 在原 PR 上修复失败的 CI

用上面的仓库任务命令启动工作台，并提供有仓库写入、PR 和 Actions 读取权限的 GitHub 凭据。工作台通过 GitHub origin 匹配一个已配置的干净仓库。原发布记录与当前 PR 的仓库、分支和提交必须一致。已导入的发布证据仍然只读，可以作为新修复会话的来源。只有明确启用了仓库执行器的工作台才能执行修复。

1. 打开失败的 GitHub Actions 作业，点「生成修复计划」。如失败依赖目标分支的新代码，可先勾选「同时合入目标分支」。工作台会核对合并预览的两个父提交，并列出主干变更规模和比较链接。
2. 编辑修复要求和容器测试命令。默认计划使用失败步骤编号和经过筛选的 pytest 标识。如果 CI 在临时目录执行测试，且所选提交中没有日志原路径、但有对应的 `tests/…` 文件，计划会使用仓库内的路径。检查详情保留原始标识。请核对项目依赖与测试范围。点击「新建修复任务」，到新会话批准容器执行后才创建独立 worktree。
3. 查看测试结果、下载补丁并审阅增量 diff。默认相对原 PR 的提交，选择合入主干时相对已核对的合并预览。测试失败时可接续修复，禁止发布失败结果。
4. 展开「审阅并更新 PR」，填写提交标题，核对目标分支、变更文件和同步范围。只有点击「确认提交并推送到原 PR」才会提交和推送。同步主干时生成双父提交，保留原 PR 的历史。工作台检查原提交是新提交的祖先，并要求远端分支仍位于已审阅的 SHA。
5. 在同一 PR 跟踪新提交的检查。遇到断线可重新打开同一会话继续已确认的发布。若分支被其他人更新、PR 已关闭、权限变化或存在额外改动，请重新核对，工作台不会覆盖远端或新开 PR。


## 备份和恢复

不要把长期工作台放在系统临时目录。服务独占数据目录，启动时校验数据库和 SDK 会话引用。已有历史但数据库缺失时会拒绝初始化。请先保留原目录和 worktree。

启动和正常关闭时，非空工作台每天每个阶段最多各保存一次快照。默认位置为 `.ralf/web-backups/<工作台标识>/YYYY-MM-DD-startup` 和 `YYYY-MM-DD-shutdown`。用 `--backup-dir` 设置其他备份根目录。快照可能含对话、代码和测试输出，请放在仅本人可读的位置。目前不会自动清理。

手动检查和备份前先停止服务。以下命令在仓库根目录执行，备份目标必须是数据目录以外的新目录。

```bash
python -m apps.web --data-dir .ralf/web-app/demo --check-data
python -m apps.web --data-dir .ralf/web-app/demo --backup-to .ralf/manual-before-upgrade
```

恢复前将旧目录另行保留，确保原路径空缺。SDK 会话绑定原绝对路径。恢复时会校验清单、SHA-256 和数据库，拒绝覆盖现有目录。

```bash
python -m apps.web --data-dir .ralf/web-app/demo --restore-from .ralf/manual-before-upgrade
python -m apps.web --data-dir .ralf/web-app/demo
```

快照包含两份 SQLite 数据库、仓库请求、发布记录、CI 状态和增量补丁。它不包含 Git worktree、原生执行器的运行环境或 GitHub 日志全文。普通对话可按原模型配置继续。含原生任务的快照恢复后，请省略 `--repository` 和 `--native-repo`，历史仓库任务仅供查看和下载。新原生任务请另选数据目录。

### 仅剩已发布的任务产物

若原数据库已丢失，仍有完整的已发布证据包，可导入带缺失提示的只读记录。包内需要包含 `run.json`（含原 `session_id`、`run_id`、`state`、`worktree`、`verification`、`publication_status`）、`publication.json`、`changes.patch`、`CHANGELOG.md` 和 `tests.txt`。可选 `ci.json` 必须匹配原 PR 和提交。导入会校验补丁摘要、报告和测试退出码，不会重建原始消息、重放任务或授予发布权限。

```bash
python -m apps.web --data-dir .ralf/web-app/recovered --import-record /absolute/path/to/bundle
python -m apps.web --data-dir .ralf/web-app/recovered --read-github
```

命令会输出原会话查询参数。使用 `--read-github` 时，凭据来自服务进程的环境变量。未配置读取权限时只能查看已有检查缓存。

## 通讯

| HTTP 请求 | 用途 |
| --- | --- |
| `GET /api/sessions` | 返回会话列表和当前模型 |
| `POST /api/sessions` | 用客户端生成的 `id` 创建或重试创建会话。可选 `mode` 为 `single`、`team`、`mixed`、已启用的 `repository` 或 `native` |
| `GET /api/sessions/{id}` | 读取会话历史和每轮运行状态 |
| `POST /api/sessions/{id}/settings` | 设置 `title` 或布尔值 `archived` |
| `POST /api/sessions/{id}/turns` | 以 `{id, text}` 提交一轮。仓库任务另需 `repository`（仓库 ID）和 `test_command`。可选 `previous_seq` 指定接续的上轮序号。同一个请求 ID 可用于网络重试 |
| `GET /api/sessions/{id}/turns/{seq}/events` | 订阅 SSE。多 Agent 模式会发送 `plan` 事件。重连通过 `Last-Event-ID` 从原 Run 的事件游标续读 |
| `POST /api/sessions/{id}/turns/{seq}/cancel` | 取消原 Run。可用 `cursor` 指定页面已显示的最后一段文字，尚无文字时传 `null` |
| `POST /api/sessions/{id}/turns/{seq}/continue` | 续写当前会话最后一条已停止且有文字的回复，发送空 JSON 对象 |
| `POST /api/sessions/{id}/turns/{seq}/approve` | 用原生 Coding 运行返回的 `approval.action_id` 和 `approval.digest` 批准当前轮的容器任务 |
| `GET /api/sessions/{id}/turns/{seq}/artifacts/{name}` | 下载已完成任务的产物。使用 `artifacts` 内的文件名，有增量时还可下载 `increment.patch` |
| `GET /api/sessions/{id}/turns/{seq}/publication` | 只读审阅一个仓库任务的 diff、GitHub 目标和发布阶段 |
| `POST /api/sessions/{id}/turns/{seq}/publication` | 使用 `review_id`、`title`、`message` 确认提交、推送和创建 Draft PR。测试失败时另需布尔值 `accept_failed_tests: true` |
| `GET /api/sessions/{id}/turns/{seq}/checks` | 读取已发布 PR 的状态、当前提交和 CI 检查列表 |
| `GET /api/sessions/{id}/turns/{seq}/checks/{check_id}` | 读取当前列表中指定检查的详情、注释、Actions 日志预览及可用的 `diagnosis` |
| `POST /api/sessions/{id}/turns/{seq}/checks/{check_id}/repair` | 提交 `head`、`check_sha`、`job`、`sync` 生成计划。追加 `plan_id`、新会话 `id`、`text`、`test_command` 创建待审批任务 |

页面刷新时从服务端重新读取历史。进行中的任务会从头回放已记录的进度，并继续接收新事件。流式文字用于预览，最终回复以 Run 的结果为准。

点击「停止」后，页面立即停止追加文本。服务端关闭正在读取的模型流，并保存取消状态和页面已显示的最后一个文本游标。刷新后，会话历史会从原 Run 的事件恢复已显示的部分回复，并继续标记为「任务已停止」。

点击「继续生成」会在同一会话中提交新 Run。模型收到原问题和已显示的回复，界面去掉续写开头与原回复重叠的文字，并把新的文字接到原回复后面。

## 验证

安装 `.[dev,server]` 后，在仓库根目录运行 Web 回归。默认使用临时仓库、模拟的 Codex 通讯和离线测试结果。以下第二条命令通过已有的 Docker 镜像执行真实测试，仍使用模拟模型，不需要 OpenAI 或 GitHub 凭据。

```bash
python -m pytest -q tests/test_web*.py
RELF_WEB_TEST_IMAGE="$(docker image inspect --format '{{.Id}}' relf-web-python-tests:3.12)" \
  DOCKER_HOST="$(docker context inspect --format '{{.Endpoints.docker.Host}}')" \
  python -m pytest -q tests/test_web_repository_flow.py tests/test_web_publication.py
```

浏览器验收使用单独的演示数据目录，避免向工作会话写入测试消息。启动后在另一终端用已安装的 Playwright CLI 执行。前两项通过实际 HTTP 和 SSE 工作，后三项模拟仓库及发布接口。

```bash
python -m apps.web --port 18772 --data-dir .ralf/web-app/ui-tests
```

```bash
playwright-cli open http://127.0.0.1:18772/ --browser=chrome
playwright-cli resize 1280 820
playwright-cli run-code --filename=apps/web/tests/workspace.js
playwright-cli run-code --filename=apps/web/tests/continuation.js
playwright-cli run-code --filename=apps/web/tests/review.js
playwright-cli run-code --filename=apps/web/tests/iteration.js
playwright-cli run-code --filename=apps/web/tests/pr-repair.js
playwright-cli close
```
