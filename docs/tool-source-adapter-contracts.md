# ToolSource 适配检查

安装 SDK 后，可使用同一个 `AdapterContractSuite` 检查自定义工具源。
`tool-source/core` 验证注册、参数校验与 Local 审批恢复。
`tool-source/receipts` 增加已提交效果的回执恢复。
`tool-source/temporal-receipts` 验证更换 Temporal Worker 后的审批与效果回执。

```sh
relf-check-adapter --role tool-source
relf-check-adapter --role tool-source --offline
relf-check-adapter --role tool-source --profile receipts --offline
relf-check-adapter --role tool-source --profile temporal-receipts
```

不指定 fixture 时，命令只返回待验项。显式使用 `--offline` 运行包内
SQLite 参考工具和实际 Local Engine。用 `--evidence-dir` 指定一个新目录
可保留报告和本地工作库。

| 检查 | 实际断言 |
| --- | --- |
| T01 | 只注册选中的工具，保留来源身份、工具版本和宿主策略，业务调用为零。 |
| T02 | 无效参数或调用方提供的保留效果键在审批和派发前被拒绝。 |
| T03 | 拒绝时业务调用为零。关闭并重开原库后，用原回执批准并重复提交；原工具只调用一次。 |
| T04 | 业务提交后丢失回执，原 Action 保持待核验并保留额度。重开原库后，使用同一效果键核验并采纳原回执。 |
| T05 | 拒绝时无工具调用。更换 Worker 后使用原审批目标，重复提交与审批返回原回执，工具调用一次。回放批准和拒绝两份原 History。 |
| T06 | 业务提交后丢失响应，原 Action 与未知额度保留。更换 Worker 后查询原效果键，核验、采纳与日志确认均完成。原执行未重跑，回放原 History。 |

## 检查自己的工具源

实现原 `ToolSource` 接口，再为检查器准备隔离的测试配置。审批由检查器
控制，输入和预期结果由 fixture 提供。以下示例的 `test_source`
代表你的测试适配器。

```python
from relf_agent import AdapterContractSuite, ToolPolicy, ToolSourceContractSession


class Fixture:
    async def prepare(self, case_id, workspace):
        source = await test_source.open(workspace)
        return ToolSourceContractSession(
            source=source,
            tool_name="inventory",
            policy=ToolPolicy("1", effect="read_only", effect_key_argument="request_key"),
            arguments={"quantity": 2},
            expected_result={"available": 2},
            invalid_arguments={"quantity": "two"},
            audit=source.audit_test_ledger,
            aclose=source.aclose,
        )


async def check():
    suite = AdapterContractSuite(role="tool-source")
    try:
        report = await suite.run(Fixture())
        return report.to_dict()
    finally:
        await suite.aclose()
```

fixture 的 `audit()` 是异步只读探针，应返回累计 `tool_calls`、
`effect_count`、`reconcile_calls` 和 `last_effect_key`。没有观察到效果键时
填 `None`。T02 至少提供无效参数或注册保留效果键。T04 的测试配置需要使用
`queryable_write`、保留效果键和原核验器，并复现业务先提交、原调用后失去响应。
缺少适用配置时，`prepare()` 可以返回 `None`，该项记为未验证。

固定回执可用 `expected_result` 比较完整 JSON。对端会生成 Task ID 或其他
动态字段时，改用 `result_schema` 校验形状和可预期的业务字段。两种方式
都继续检查原效果键、调用次数和结算记录。

`aclose` 负责 fixture 拥有的资源。借用资源由调用方管理。清理失败时保留
同一个 Suite，在原事件循环重试 `await suite.aclose()`。报告提供固定状态码、
计数和身份摘要。报告中的 Local 恢复来自 SQLite 原执行权威。
[Local 验收](../architecture/reviews/2026-12-03-tool-source-adapter-contract.md)

## 使用 Temporal 验证

安装 `relf-agent[temporal]`，在专用测试环境中连接 Temporal 并初始化一个
持久 EffectJournal，例如 `PostgresEffectJournal`。通过 SDK 提供这两个
已装配的组件与每项测试专用的工具源。T05 可使用只读工具。T06 使用和 T04
相同的故障配置。

```python
from relf_agent import AdapterContractSuite, TemporalToolSourceContractSession


class TemporalFixture:
    async def prepare(self, case_id, workspace):
        # prepare_tool_probe returns an isolated ToolSourceContractSession or None.
        probe = await prepare_tool_probe(case_id, workspace)
        if probe is None:
            return None
        return TemporalToolSourceContractSession(probe, temporal_client, effect_journal)


async def check_temporal():
    suite = AdapterContractSuite(role="tool-source", profile="temporal-receipts")
    try:
        return (await suite.run(TemporalFixture())).to_dict()
    finally:
        await suite.aclose()
```

SDK 每项创建独立队列和 Scope。第一个 Worker 停止并排空后，替换 Worker 沿原
History 继续执行。工具 fixture 的关闭钩子在 Worker 停止后调用。传入的 Client
和 EffectJournal 由调用方管理。测试的 Run 和 History 留在所选 namespace，
由该测试环境的保留策略处理。CLI 可列出 Temporal 待验项，实际连接使用 SDK。

本组合的 Worker 替换发生在同一宿主，工具响应丢失由 fixture 注入。跨宿主
部署、生产业务效果、负载和外部采用继续单独验收。
[Temporal 验收](../architecture/reviews/2026-12-03-temporal-tool-source-adapter-contract.md)
