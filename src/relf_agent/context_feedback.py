"""Preserve the latest correction and its following evidence atomically."""

from .tool_argument_feedback import is_tool_argument_feedback


def protect_feedback_tail(groups):
    for index in range(len(groups) - 1, -1, -1):
        group = groups[index]
        if is_tool_argument_feedback(group[0]) or (
            len(group) >= 2
            and group[0].get("role") == "assistant"
            and not group[0].get("tool_calls")
            and group[1].get("role") == "user"
            and isinstance(group[1].get("content"), str)
            and group[1]["content"].startswith("Completion verification: ")
        ):
            return groups[:index] + [[m for g in groups[index:] for m in g]]
    return groups
