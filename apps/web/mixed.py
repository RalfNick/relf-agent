"""A Coding Agent, real Python tests, and a documentation Agent in one DAG."""

import ast
import asyncio
import difflib
import json
import sys
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory

from relf_agent import (
    AgentSpec,
    DAGNode,
    DAGProposal,
    DynamicWorkflowSpec,
    GraphNode,
    GraphWorkflowSpec,
    InputMap,
    Literal,
    ModelResponse,
    ModelStreamEvent,
    NodeExecutorRegistry,
    NodeExecutorSpec,
    OpenAIResponsesProvider,
    OpenAIResponsesReasoningProvider,
    StreamedModelProvider,
    ValueRef,
)
from relf_agent.errors import ValidationError

from ._compat import preserve_executor_module

FUNCTION = "def discounted_price(price_cents, discount_percent):\n    return "
ORIGINAL = FUNCTION + "price_cents * discount_percent // 100\n"
PROPOSAL = {
    "type": "object",
    "properties": {"expression": {"type": "string"}},
    "required": ["expression"],
    "additionalProperties": False,
}
TESTS = """\
import runpy
import unittest

discounted_price = runpy.run_path("discount.py")["discounted_price"]


class DiscountTests(unittest.TestCase):
    def check_price(self, price, discount, expected):
        result = discounted_price(price, discount)
        self.assertIs(type(result), int)
        self.assertEqual(result, expected)

    def test_no_discount(self):
        self.check_price(1000, 0, 1000)

    def test_full_discount(self):
        self.check_price(1000, 100, 0)

    def test_partial_discount(self):
        self.check_price(1000, 25, 750)

    def test_round_down_to_cents(self):
        self.check_price(101, 10, 90)

    def test_zero_price(self):
        self.check_price(0, 25, 0)


unittest.main(verbosity=2)
"""
ARTIFACTS = {
    "discount.patch": ("evidence", "diff", "text/x-diff"),
    "CHANGELOG.md": (None, "document", "text/markdown"),
    "tests.txt": ("evidence", "test_log", "text/plain"),
}


class MixedPlanner:
    identity = {"kind": "relf-web-mixed-planner", "version": "1"}

    async def plan(self, request, caller):
        return DAGProposal(
            [
                DAGNode(
                    "coding",
                    "coding",
                    input=InputMap({"assignment": Literal("修复示例中的折扣价计算。")}),
                ),
                DAGNode(
                    "tests",
                    "tests",
                    depends_on=("coding",),
                    input=InputMap(
                        {
                            "assignment": Literal("执行修复前后的 Python 单元测试并记录结果。"),
                            "proposal": ValueRef("coding"),
                        }
                    ),
                ),
                DAGNode(
                    "document",
                    "document",
                    depends_on=("tests",),
                    input=InputMap(
                        {
                            "assignment": Literal("根据补丁与测试记录编写 Markdown 变更说明。"),
                            "evidence": ValueRef("tests"),
                            "task": ValueRef(),
                        }
                    ),
                ),
            ],
            output=InputMap({"evidence": ValueRef("tests"), "document": ValueRef("document")}),
        )


def mixed_definition():
    return DynamicWorkflowSpec(
        "relf-web-mixed",
        {
            "coding": AgentSpec(
                "web-mixed-coding",
                "Fix the return expression in this Python function:\n\n" + ORIGINAL + "\n"
                "Return only the JSON expression field, containing a single Python expression. "
                "Return the price after applying the given percentage discount, rounded down "
                "to integer cents. Use only the parameter names, integer constants, parentheses, "
                "and the arithmetic operators +, -, * and //. Both inputs are nonnegative integers "
                "and the discount is from 0 to 100 inclusive.",
                provider="web-mixed-coding",
                output_schema=PROPOSAL,
                max_decisions=1,
            ),
            "tests": GraphWorkflowSpec(
                "web-mixed-verification",
                [GraphNode("verify", executor="web-mixed-tests")],
                output=ValueRef("verify"),
            ),
            "document": AgentSpec(
                "web-mixed-document",
                "Write a compact Markdown change note in the user's language for discount.py. "
                "Describe the bug, the fix and what the actual tests verified. Use the supplied "
                "unified diff and test logs as evidence. Report only changes and tests in that evidence. "
                "Return the Markdown itself without an enclosing code fence.",
                provider="web-mixed-document",
                max_decisions=1,
            ),
        },
        planner="web-mixed",
        plan_mode="dag",
        max_steps=3,
        max_revisions=1,
        max_concurrency=1,
        max_depth=3,
        child_budget=2,
    )


def validated_expression(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 160:
        raise ValidationError("Expected a short Python return expression")
    try:
        tree = ast.parse(value.strip(), mode="eval")
    except SyntaxError as error:
        raise ValidationError("Invalid Python return expression") from error
    allowed = (ast.Expression, ast.BinOp, ast.Add, ast.Sub, ast.Mult, ast.FloorDiv, ast.Load)
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in {"price_cents", "discount_percent"}:
            continue
        if isinstance(node, ast.Constant) and type(node.value) is int and 0 <= node.value <= 1000:
            continue
        if not isinstance(node, allowed):
            raise ValidationError("Only fixture variables and integer arithmetic are allowed")
    return ast.unparse(tree)


async def run_tests(directory, source):
    (directory / "discount.py").write_text(source, encoding="utf-8")
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        "-B",
        "test_discount.py",
        cwd=directory,
        env={},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        output, _ = await asyncio.wait_for(process.communicate(), timeout=5)
    finally:
        if process.returncode is None:
            with suppress(ProcessLookupError):
                process.kill()
            await process.wait()
    return process.returncode, output.decode().replace(str(directory) + "/", "")


@preserve_executor_module
class VerifyDiscount:
    identity = {"kind": "relf-web-mixed-tests", "version": "1"}

    async def execute(self, input, config, context):
        fixed = FUNCTION + validated_expression(input["proposal"]["expression"]) + "\n"
        with TemporaryDirectory(prefix="relf-web-discount-") as temporary:
            directory = Path(temporary)
            (directory / "test_discount.py").write_text(TESTS, encoding="utf-8")
            before_status, before = await run_tests(directory, ORIGINAL)
            after_status, after = await run_tests(directory, fixed)
        if before_status != 1 or "FAILED (failures=" not in before or after_status != 0:
            raise ValidationError("The patch must fix the reproduced discount failure")
        return {
            "diff": "".join(
                difflib.unified_diff(
                    ORIGINAL.splitlines(keepends=True),
                    fixed.splitlines(keepends=True),
                    fromfile="a/discount.py",
                    tofile="b/discount.py",
                )
            ),
            "test_log": f"Before patch\n{before}\nAfter patch\n{after}",
            "baseline_failed": True,
            "passed": 5,
        }


def mixed_executors():
    registry = NodeExecutorRegistry()
    registry.register(
        NodeExecutorSpec("web-mixed-tests", "Verify the discount example", effect="read_only"),
        VerifyDiscount(),
    )
    return registry


class DemoMixedModel:
    def __init__(self, role):
        self.role = role

    @property
    def identity(self):
        return {"kind": "relf-web-mixed-demo", "version": "1", "role": self.role}

    async def complete(self, messages, tools):
        raise AssertionError("The Web App uses the streaming provider port")

    async def stream(self, messages, tools):
        await asyncio.sleep(0.3)
        if self.role == "coding":
            result = {"expression": "price_cents * (100 - discount_percent) // 100"}
        else:
            evidence = json.loads(messages[1]["content"])["evidence"]
            result = (
                "# 折扣价计算修复\n\n"
                "原公式返回折扣金额。修复后按剩余比例计算应付价格，并向下取整到分。\n\n"
                f"修复前复现了失败，修复后 {evidence['passed']} 项 Python 单元测试全部通过。\n"
            )
        yield ModelStreamEvent("response", response=ModelResponse(output=result))


def mixed_providers(model, reasoning, worker):
    if model:
        provider_class = OpenAIResponsesReasoningProvider if reasoning else OpenAIResponsesProvider
        options = {"reasoning_effort": "low"} if reasoning else {}
        coder = provider_class(
            model,
            stream=True,
            max_output_tokens=1024,
            output_schema=PROPOSAL,
            schema_name="discount_fix",
            **options,
        )
    else:
        coder = DemoMixedModel("coding")
        worker = StreamedModelProvider(DemoMixedModel("document"))
    return {"web-mixed-coding": StreamedModelProvider(coder), "web-mixed-document": worker}
