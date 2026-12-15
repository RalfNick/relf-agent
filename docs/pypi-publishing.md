# SDK PyPI 发布

SDK `relf-agent` 的发布仅使用通过同一轮完整验收的 wheel 和 sdist。
资料助手留在 [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a22)，不上传至包索引。

## a22 原包与验收

手动工作流为 [alpha21-pypi-publish.yml](../.github/workflows/alpha21-pypi-publish.yml)。
TestPyPI 和 PyPI 的 Trusted Publisher 均绑定此文件名，发布版本由校验脚本固定。
它从 a22 标签提交 `adb6da42c12a545d30b312f14bdb7c129c6eecea`
读取冻结清单，使用 [CI 49495052767 的第 1 次运行](https://github.com/RalfNick/relf-agent/actions/runs/49495052767/attempts/1)。
该次运行的 12 个作业覆盖 Ubuntu 七组远程契约及 Python 3.11–3.13 的完整回归和安装检查。

预检确认标签、公开 Release、原 CI 和各作业都对应同一提交，再下载 SDK
wheel 与 sdist。它复核两份文件的公开元数据、长度和 SHA-256，并运行
`twine check --strict`。上传作业从本次工作流接收这两份原包，复核文件集合和摘要后
使用 OIDC 发布。默认输入 `verify` 只运行预检。

## Trusted Publisher 配置

在 TestPyPI 和 PyPI 分别准备账号，完成邮箱验证与双重认证，并确认 `relf-agent`
的项目创建或维护权限。
首次发布添加 pending Trusted Publisher。已有项目则在项目设置的 Publishing 页面添加。

| 字段 | TestPyPI | PyPI |
| --- | --- | --- |
| Project name | `relf-agent` | `relf-agent` |
| Owner | `RalfNick` | `RalfNick` |
| Repository | `relf-agent` | `relf-agent` |
| Workflow filename | `alpha21-pypi-publish.yml` | `alpha21-pypi-publish.yml` |
| Environment | `testpypi` | `pypi` |

在 GitHub 仓库创建对应环境，限制发布分支为 `main`，并设置维护者审批。
OIDC 所需的 `id-token: write` 只授予上传作业。
[首次 OIDC 发布](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/) ·
[Trusted Publisher 字段](https://docs.pypi.org/trusted-publishers/adding-a-publisher/)

## 执行顺序

1. 工作流进入 `main` 后，手动选择 `verify`，核对验收和输出摘要。
2. 两处账号及对应环境就绪后，获准时手动选择 `testpypi`。审批后核对索引显示的
   版本和两份 SHA-256，再从 TestPyPI 下载并安装精确版本。SDK 的运行依赖单独从正式
   PyPI 安装，目标 SDK 从 TestPyPI 使用 `--no-deps` 安装。[TestPyPI 指南](https://packaging.python.org/en/latest/guides/using-testpypi/)
3. TestPyPI 演练通过并取得正式发布授权后，手动选择 `pypi`。上传完成后，从
   PyPI 匿名安装 `relf-agent==0.1.0a22`，复核两份文件摘要、`pip check`、
   CLI 与导入版本，并复跑本地审批和恢复。保留发布回执，之后同步索引安装入口。

## 本地预检

在含 a22 标签提交的仓库中运行。为 `--output` 提供一个尚未存在的目录。

```bash
python3.12 tools/check_sdk_publication.py --output /tmp/relf-a22-sdk
python -m twine check --strict \
  /tmp/relf-a22-sdk/relf_agent-0.1.0a22-py3-none-any.whl \
  /tmp/relf-a22-sdk/relf_agent-0.1.0a22.tar.gz
```

历史版本见 [a21](https://github.com/RalfNick/relf-agent/blob/adb6da42c12a545d30b312f14bdb7c129c6eecea/docs/pypi-publishing.md)、[a8](pypi-publishing-alpha8.md)、
[a7](pypi-publishing-alpha7.md)、[a6](pypi-publishing-alpha6.md)、
[a5](pypi-publishing-alpha5.md) 和 [a4](pypi-publishing-alpha4.md) 的各自发布流程。
