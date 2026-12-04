"""A local MCP peer advertising content capabilities without production tools."""

import json
import sys

URI = "mcp://handbook/returns"
OTHER_URI = "mcp://handbook/payments"


def answer(request, *, wrong_uri=False, repeat_cursor=False, capabilities=None):
    method = request["method"]
    params = request.get("params", {})
    if method == "initialize":
        return {
            "protocolVersion": "2025-11-25",
            "capabilities": {"resources": {}, "prompts": {}}
            if capabilities is None
            else capabilities,
            "serverInfo": {"name": "content-fixture", "version": "1"},
        }
    if method == "resources/list":
        if "cursor" not in params:
            return {"resources": [{"uri": URI, "name": "Returns"}], "nextCursor": "opaque:+/2"}
        assert params["cursor"] == "opaque:+/2"
        return {
            "resources": [{"uri": OTHER_URI, "name": "Payments"}],
            **({"nextCursor": "opaque:+/2"} if repeat_cursor else {}),
        }
    if method == "prompts/list":
        return {"prompts": [{"name": "review", "arguments": [{"name": "topic", "required": True}]}]}
    if method == "resources/templates/list":
        return {
            "resourceTemplates": [{"uriTemplate": "mcp://handbook/{section}", "name": "Handbook"}]
        }
    if method == "resources/read":
        assert params == {"uri": URI}
        return {"contents": [{"uri": OTHER_URI if wrong_uri else URI, "text": "Returns policy"}]}
    if method == "prompts/get":
        assert params == {"name": "review", "arguments": {"topic": "returns"}}
        return {
            "messages": [{"role": "user", "content": {"type": "text", "text": "Review returns"}}]
        }
    raise AssertionError(method)


if __name__ == "__main__":
    for line in sys.stdin:
        message = json.loads(line)
        if "id" in message:
            print(
                json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": answer(message)}),
                flush=True,
            )
