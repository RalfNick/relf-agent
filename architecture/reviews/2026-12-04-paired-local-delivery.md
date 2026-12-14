# SDK 与资料助手本机配套验收

本批基于 .57 冻结输入。资料助手以精确版本要求同批 SDK，两套 wheel 的
发行元数据和 Python 导入版本均已核对。与 .57 相比，SDK wheel 的 601 个
包内文件只有 `__init__.py` 中的版本值发生变化。

首轮配套 .58 的应用 wheel 声明了新版本，模块仍报告早期统一候选版本。
新增打包断言在 .58 冻结输入上复现了不一致。.59 将应用源码、发行元数据和
SDK 依赖一起固定。原 .57 和 .58 制品均保留，SHA-256 复核通过。

## 本机制品

目录为 `dist/framework-integrated-local/paired-59.yuZjOR/artifacts/`。

| 文件 | SHA-256 |
| --- | --- |
| `relf_agent-0.1.0a8+alignment.20261204.59-py3-none-any.whl` | `f0a1d0fdc1cc7a51ed02a3e00377cda3541431fbf95d73a9eaa7e601c5486e53` |
| `relf_agent-0.1.0a8+alignment.20261204.59.tar.gz` | `060d4d2832fde83ef1d4685462c8184e924820a5016a7ece9cda121bbf296e81` |
| `relf_local_documents_example-0.1.0+alignment.20261204.59-py3-none-any.whl` | `8e8df633dd16a712f00e7bbeb8073b28a03d95e25072a089e8f0023d2cc37d98` |
| `relf_local_documents_example-0.1.0+alignment.20261204.59.tar.gz` | `f1de299e14f417e0c04188fc9ffce599765f32875dc0419dc779ef20bb515f1d` |

各自的 sdist 以同一构建时间戳重建出字节一致的 wheel。SDK sdist 内嵌的应用
源码也能独立重建出同一应用 wheel，配置模板、演示资料、许可证和说明完整。

## 隔离验收

- 原六组 SDK 固定门禁共 388 项通过，零跳过。两个 starter 均只产生一次
  业务写入，原门禁的用例标识、依赖锁和警告策略沿用。
- 在独立空目录逐条执行资料助手安装教程，核对哈希、pip 依赖、两个命令入口
  和解包内容。旧 .57 SDK 与 .59 应用混装时，pip 按精确依赖拒绝。
- 使用本机回环模型夹具执行 83 项应用回归，覆盖文件引用、终端输出、
  跨进程审批、恢复、会话和取消。

验收环境为 macOS ARM64／Python 3.12.7。结果保存在制品目录的上一级，
包含 `verification.json`、固定门禁报告和应用 JUnit。Ubuntu 五组验收
仍使用原门槛，远端运行前还需将制品绑定到不可变源码提交。真实厂商模型
质量与公开发布按各自门禁验收。
