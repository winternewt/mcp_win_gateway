"""POC: an MCP server that hot-swaps its tool list after a delay.

Goal of this proof-of-concept
-----------------------------
On Windows, Claude Desktop applies a hard ~60s timeout to MCP server
startup. A server whose `command` is `uvx some-pkg@latest` can blow past
that budget just downloading and building dependencies on a cold start,
and the client kills it before it ever serves a tool.

The eventual fix is a tiny proxy that launches instantly, reports a
"still loading" status tool, spins up the real (slow) server in the
background, and once it's ready *refreshes the tool list* with the real
tools -- becoming a transparent passthrough. This whole dance is legal
MCP: the server advertises `tools.listChanged` and emits
`notifications/tools/list_changed`, which makes the client re-call
`tools/list`.

This file is the *minimum* validation of that mechanism. It does NOT
proxy anything yet. It:

  1. Starts instantly and exposes a single stub tool, `mcp_status`,
     which reports "loading" plus seconds remaining.
  2. Waits WARMCP_SWAP_DELAY seconds (default 60).
  3. Removes the stub and registers two real tools, `tool_a` and
     `tool_b`, then emits `notifications/tools/list_changed`.

If Claude Desktop (or any compliant client) picks up tool_a/tool_b
without a reconnect, the standard works as we hope and the proxy is
viable. If not, scrap the approach.
"""

from __future__ import annotations

import asyncio
import os
import time

from fastmcp import Context, FastMCP
from fastmcp.server.middleware import Middleware, MiddlewareContext

# Seconds to wait before swapping the tool list. Default mirrors the
# Windows cold-start timeout we're trying to survive. Override with a
# small value (e.g. 5) for quick local testing.
SWAP_DELAY = float(os.environ.get("WARMCP_SWAP_DELAY", "60"))

mcp = FastMCP(
    name="warmcp-poc",
    instructions=(
        "warmcp proof-of-concept. Exposes a `mcp_status` tool while "
        "'loading', then hot-swaps to the real tools and notifies the "
        "client via tools/list_changed."
    ),
)


# --- Phase 1: the stub tool, available immediately on startup ----------

# Shared mutable state. asyncio is single-threaded so a plain dict is fine.
_state: dict[str, object] = {
    "started_at": None,   # time.monotonic() when the swap timer began
    "swapping": False,    # timer task launched (idempotent guard)
    "swapped": False,     # real tools are now live
}


def mcp_status() -> str:
    """Report whether the real tools have finished loading.

    Call this if the gateway only shows `mcp_status`: it tells you how
    many seconds remain before the real tools appear.
    """
    if _state["swapped"]:
        return "ready: real tools (tool_a, tool_b) are now available"
    started = _state["started_at"]
    if started is None:
        return f"loading: real tools will appear in ~{SWAP_DELAY:.0f}s"
    remaining = max(0.0, SWAP_DELAY - (time.monotonic() - started))
    return f"loading: real tools will appear in ~{remaining:.0f}s"


mcp.add_tool(mcp_status)


# --- Phase 2: the "real" tools, registered after the delay -------------

def tool_a(message: str = "hello") -> str:
    """A real tool that only exists after the gateway finishes loading.

    Echoes `message` back, tagged so you can tell it came from tool_a.
    """
    return f"tool_a says: {message}"


def tool_b(left: int = 0, right: int = 0) -> int:
    """A second real tool, proving more than one tool swaps in at once.

    Returns the sum of `left` and `right`.
    """
    return left + right


async def _swap_tools(ctx: Context) -> None:
    """Wait, register the real tools, then notify the client."""
    await asyncio.sleep(SWAP_DELAY)

    # Swap the registry: drop the stub, add the real tools.
    try:
        mcp.local_provider.remove_tool("mcp_status")
    except Exception:
        pass
    mcp.add_tool(tool_a)
    mcp.add_tool(tool_b)
    _state["swapped"] = True

    # The crux of the POC: tell the client the list changed so it
    # re-fetches tools/list. FastMCP mutates the registry but does NOT
    # emit this on its own, so we send it explicitly over the session.
    await ctx.session.send_tool_list_changed()


class SwapTimerMiddleware(Middleware):
    """Starts the one-shot swap timer the first time the client lists tools.

    A stdio client (Claude Desktop) calls `tools/list` immediately after
    `initialize`, which is the earliest point we hold a live session to
    later send the list-changed notification on.
    """

    async def on_list_tools(self, context: MiddlewareContext, call_next):
        if not _state["swapping"]:
            fctx = context.fastmcp_context
            if fctx is not None and fctx.request_context is not None:
                _state["swapping"] = True
                _state["started_at"] = time.monotonic()
                # Fire-and-forget; keep a ref so it isn't GC'd mid-flight.
                _state["_task"] = asyncio.create_task(_swap_tools(fctx))
        return await call_next(context)


mcp.add_middleware(SwapTimerMiddleware())


def main() -> None:
    """Console entry point: run the server over stdio."""
    mcp.run()


if __name__ == "__main__":
    main()
