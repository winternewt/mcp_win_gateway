"""End-to-end validation of the tool-list hot-swap over real stdio.

Spawns the server exactly like a client would (`python -m warmcp`)
with a short swap delay, then checks:

  1. The first tools/list shows only `mcp_status`.
  2. A `notifications/tools/list_changed` arrives after the delay.
  3. A second tools/list now shows `tool_a` and `tool_b`.

Run with:  uv run pytest        (or: uv run python tests/test_swap.py)
"""

import asyncio
import sys

import mcp.types
import pytest
from fastmcp import Client
from fastmcp.client.messages import MessageHandler
from fastmcp.client.transports import StdioTransport

SWAP_DELAY = 3  # seconds; keep the test fast


class SwapWatcher(MessageHandler):
    def __init__(self) -> None:
        self.changed = asyncio.Event()

    async def on_tool_list_changed(
        self, message: mcp.types.ToolListChangedNotification
    ) -> None:
        print(">> received notifications/tools/list_changed")
        self.changed.set()


@pytest.mark.asyncio
async def test_tool_list_hot_swap() -> None:
    transport = StdioTransport(
        command=sys.executable,
        args=["-m", "warmcp"],
        env={"WARMCP_SWAP_DELAY": str(SWAP_DELAY)},
        keep_alive=True,
    )
    watcher = SwapWatcher()
    client = Client(transport, message_handler=watcher)

    async with client:
        before = sorted(t.name for t in await client.list_tools())
        print(f"phase 1 tools: {before}")
        assert before == ["mcp_status"], f"unexpected startup tools: {before}"

        status = await client.call_tool("mcp_status", {})
        print(f"mcp_status -> {status.data!r}")

        print(f"waiting up to {SWAP_DELAY + 5}s for the swap...")
        await asyncio.wait_for(watcher.changed.wait(), timeout=SWAP_DELAY + 5)

        after = sorted(t.name for t in await client.list_tools())
        print(f"phase 2 tools: {after}")
        assert after == ["tool_a", "tool_b"], f"unexpected swapped tools: {after}"

        a = await client.call_tool("tool_a", {"message": "it works"})
        b = await client.call_tool("tool_b", {"left": 2, "right": 40})
        print(f"tool_a -> {a.data!r}")
        print(f"tool_b -> {b.data!r}")
        assert b.data == 42


if __name__ == "__main__":
    asyncio.run(test_tool_list_hot_swap())
    print("\nPASS: tool list hot-swapped and the client was notified.")
