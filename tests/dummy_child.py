"""A tiny child MCP server used to exercise warmcp, with failure modes.

DUMMY_MODE controls behaviour:
  ok (default)   normal server: an `echo` tool, a resource, a prompt.
  exit3          exit with code 3 before serving anything (failed start).
  hang           sleep forever without serving (never reaches load marker).
  crash_on_call  serve normally, but calling `boom` hard-exits the process.
  flaky          exit until DUMMY_FLAKY_MARKER exists, then serve normally.
"""

import os
import sys
import time

MODE = os.environ.get("DUMMY_MODE", "ok")

if MODE == "exit3":
    print("dummy: failing to start", file=sys.stderr, flush=True)
    sys.exit(3)

if MODE == "hang":
    while True:
        time.sleep(3600)

if MODE == "flaky":
    marker = os.environ.get("DUMMY_FLAKY_MARKER", "")
    if not (marker and os.path.exists(marker)):
        print("dummy: not ready yet", file=sys.stderr, flush=True)
        sys.exit(4)

from fastmcp import FastMCP  # noqa: E402

mcp = FastMCP(name="dummy-child")


@mcp.tool
def echo(message: str = "hi") -> str:
    """Echo a message back, tagged so we know it came from the child."""
    return f"child echoes: {message}"


@mcp.tool
def add(left: int = 0, right: int = 0) -> int:
    """Return the sum of two integers."""
    return left + right


@mcp.tool
def boom() -> str:
    """Hard-crash the child process (for post-ready crash testing)."""
    if MODE == "crash_on_call":
        os._exit(7)
    return "no boom in this mode"


@mcp.resource("dummy://info")
def info() -> str:
    """A static resource provided by the child."""
    return "dummy child resource payload"


@mcp.prompt
def greeting(name: str = "world") -> str:
    """A prompt template provided by the child."""
    return f"Say hello to {name}."


if __name__ == "__main__":
    mcp.run()
