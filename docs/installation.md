# 安装与环境

a21 的安装已验证 Python 3.11–3.13。默认本地 SDK 使用 SQLite，无需 Redis、PostgreSQL、Temporal、Docker 或模型凭据。可选能力的支持范围见[实现清单](implementation-status.md)。

## 从 GitHub 安装 a21

Python 3.11–3.13 可从 [a21 GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) 下载公开制品。
[当前交付入口](current-delivery.md)提供带 SHA-256 的 SDK 安装命令、资料助手
配套 wheel 和验收记录。安装后可继续[首用教程](getting-started.md)和
[连续教程](support-journey.md)。

以下 a8 安装命令用于历史环境和旧任务。

## 原 a8 源码或本地原包（历史）

`relf-agent==0.1.0a8`沿用 `relf_agent` 导入与 `relf`／`relf-*` 命令，包含 `ac92006` 及 `7e9fac1` 的扩展失败清理与关闭重试修复。原包、精确SHA、本地及外部待办见[a8 说明](releases/0.1.0a8.md)和[a8 清单](alpha8-validation-status.md)。未验证的PyPI／远端安装不作为已交付入口。

在**包含 a8的源码目录**创建新环境：

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -c 'import relf_agent; print(relf_agent.__version__)'
relf --version
```

维护者也可以安装精确的本地原wheel：

```bash
python3.12 -m venv /tmp/relf-a8
source /tmp/relf-a8/bin/activate
python -m pip install /ABS/relf_agent-0.1.0a8-py3-none-any.whl
python -m pip show relf-agent
python -m pip check
python -m relf_agent --version
relf --version
```

预期版本`0.1.0a8`，CLI显示`Relf-Agent 0.1.0a8`。`pip show`检查的是发行名`relf-agent`，Python导入检查的是`relf_agent`，两者用途不同。新包不提供`ralf_agent`和`ralf`别名。

安装后按[首用教程](getting-started.md)生成自己的工程，再用[连续教程](support-journey.md)逐步接入Session、RAG、记忆和Workflow。wheel包含生成器，仓库`examples/`从源码或sdist获取。

## 可选能力

从源码安装可运行 `python -m pip install -e '.[pdf,tokenizer]'`。使用公开 wheel 时，先从[当前交付](current-delivery.md)下载并核对摘要，再运行 `python -m pip install '/实际路径/relf_agent-0.1.0a21-py3-none-any.whl[pdf,tokenizer]'`。

| extra | 用途 |
| --- | --- |
| `pdf` | 受限文本 PDF 解析 |
| `xlsx` | Excel 工作簿摄取与可追溯行号 |
| `tokenizer` | tiktoken协议计量 |
| `skills` | YAML Skill文档 |
| `redis`／`postgres`／`remote` | 对应远程数据适配 |
| `temporal` | Temporal执行与对应存储依赖 |
| `server` | HTTP服务运行 |
| `dev` | 本地开发、构建和测试工具 |

extra只是依赖选择，不等于某个服务组合已经验收。`RALF_*`配置、`.ralf`数据目录与现有协议名保持。

<a id="从公开-alpha-安装"></a>

## 历史公开 a2 及原 a3–a7

原公开a2下载地址和SHA保持，其导入是`ralf_agent`、CLI是`ralf`：

```bash
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a2/ralf_agent-0.1.0a2-py3-none-any.whl#sha256=dfac0e38b2a879d8eb0c23dd5889774a0d64860c9ffe1945f9ef945629f95a46'
ralf --version
```

原a7原包及其[独立验收](releases/0.1.0a7.md)保留，不包含本次维护修复。原 a6 已使用新导入和 CLI，但不含本次中断清理修复；其[原包和验收](releases/0.1.0a6.md)保持，不能以 a6 成绩放行 a8。

这组命令只在独立旧环境使用，配合[a2原说明](releases/0.1.0a2.md)，不要接着运行上文 a8 示例。原a3／a4的发行名也是`ralf-agent`；a5发行名已为`relf-agent`，但仍是旧导入与旧CLI。旧任务必须保留原环境和匹配Worker；原包／验收不回写，不自动迁移History、未知效果或指纹。详见[名称边界](project-naming.md)。

## 排障

| 现象 | 检查 |
| --- | --- |
| 找不到`relf` | 激活目标虚拟环境，执行`python -m pip show relf-agent`核对位置及版本 |
| `import relf_agent`失败 | 是否实际安装了a5或更早包，是否使用另一个Python环境 |
| 只有`ralf`能运行 | 当前是旧SDK环境，不要以别名掩盖版本差异 |
| 缺少可选依赖 | 在同一环境为当前版本安装对应 extra，参照专题能力边界 |
| 原Run提示定义／绑定不匹配 | 保留旧版本、旧定义和组件，按[恢复指南](recovery-guide.md)核对，不清除身份检查 |
