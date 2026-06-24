"""warmcp — a transparent warm-start gateway for slow MCP servers.

Problem: on Windows, Claude Desktop hard-kills an MCP server that doesn't come
up within ~60 s. A server launched as ``uvx some-pkg@latest`` routinely blows
that budget on a cold start (downloading/building deps) and is killed before it
serves a single tool.

warmcp wraps such a server: it starts instantly, exposes a ``warmcp_status``
tool while the real child boots in the background, then — the moment the child
is ready — mirrors the child's entire surface (tools + resources + prompts)
verbatim and notifies the client via ``notifications/*_list_changed``. If the
child fails to start, hangs, or crashes, the gateway degrades to a
``warmcp_crash_report`` tool instead of vanishing.

Invocation — the rest of the arg line becomes the child command under ``uvx``:

    uvx warmcp@latest just-prs-mcp@latest stdio
          └ warmcp ┘ └─── child: `uvx just-prs-mcp@latest stdio` ───┘

Environment:
  WARMCP_TIMEOUT             ms; max time for ONE start attempt to become ready
                            (default 600000 = 10 min). Halting-problem guard.
  WARMCP_DEBUG              truthy → also expose warmcp_stdout / warmcp_stderr
                            (and warmcp_metrics once ready) alongside the child.
  WARMCP_RESTART_ON_FAILURE  int; applies to POST-READY crashes only.
                            0 = unlimited restart (default), N>0 = up to N then
                            crash_report, <0 = report-only.
  WARMCP_CHILD_COMMAND       command to spawn the child with (default "uvx").
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import sys
from collections.abc import AsyncIterator

from fastmcp import FastMCP
from fastmcp.server.middleware import Middleware, MiddlewareContext

from warmcp.supervisor import ChildSupervisor

logger = logging.getLogger("warmcp")


def _env_bool(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ[name])
    except (KeyError, ValueError):
        return default


class SessionCaptureMiddleware(Middleware):
    """Capture the gateway↔client session so the supervisor can notify it.

    The client sends ``tools/list`` right after ``initialize``; that's the
    earliest point we hold a live session to later push list_changed on.
    """

    def __init__(self, supervisor: ChildSupervisor):
        self._sup = supervisor

    async def on_list_tools(self, context: MiddlewareContext, call_next):
        if self._sup.gateway_session is None:
            fctx = context.fastmcp_context
            if fctx is not None and fctx.request_context is not None:
                self._sup.gateway_session = fctx.session
        return await call_next(context)


def build_gateway() -> FastMCP:
    command = os.environ.get("WARMCP_CHILD_COMMAND", "uvx")
    args = sys.argv[1:]
    if not args:
        logger.warning(
            "warmcp: no child command given. Usage: warmcp <package@latest> [args...]"
        )

    timeout_ms = _env_int("WARMCP_TIMEOUT", 600_000)
    supervisor_kwargs = dict(
        timeout_s=max(1.0, timeout_ms / 1000.0),
        restart_max=_env_int("WARMCP_RESTART_ON_FAILURE", 0),
        debug=_env_bool("WARMCP_DEBUG"),
    )

    @contextlib.asynccontextmanager
    async def lifespan(server: FastMCP) -> AsyncIterator[None]:
        sup: ChildSupervisor = server._warmcp_supervisor
        task = asyncio.create_task(sup.run())
        try:
            yield
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
            await sup.aclose()

    mcp = FastMCP(
        name="warmcp",
        instructions=(
            "warmcp warm-start gateway. While the wrapped server is loading, "
            "call warmcp_status. Once ready, the wrapped server's tools appear "
            "directly. On failure, see warmcp_crash_report."
        ),
        lifespan=lifespan,
    )
    sup = ChildSupervisor(mcp, command, args, **supervisor_kwargs)
    mcp._warmcp_supervisor = sup
    mcp.add_middleware(SessionCaptureMiddleware(sup))
    # Prime the startup surface now so the first tools/list never races the
    # background supervisor task.
    sup.prime_startup_surface()
    return mcp


def main() -> None:
    debug = _env_bool("WARMCP_DEBUG")
    logging.basicConfig(
        level=logging.DEBUG if debug else logging.INFO,
        stream=sys.stderr,
        format="warmcp %(levelname)s %(message)s",
    )
    if not debug:
        # The low-level server logs every request at INFO; too noisy for prod.
        logging.getLogger("mcp").setLevel(logging.WARNING)
        logging.getLogger("FastMCP").setLevel(logging.WARNING)
    build_gateway().run()


if __name__ == "__main__":
    main()
