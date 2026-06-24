"""The child supervisor: spawn → ready → mirror → crash → restart/report.

A ``ChildSupervisor`` owns the lifecycle of the wrapped child MCP server and
drives the gateway's exposed surface through a small state machine:

    STARTING ──ready──▶ READY ──crash──▶ RESTARTING ──recovered──▶ READY
        │                  │                  │
     failed             (terminal           gave up
     to start            crash, N>0          restarting
        ▼                exhausted)             ▼
      DEAD ◀───────────────┴───────────────────┘

Readiness is the *successful-load marker*: the child must initialize AND let
us enumerate its tools/resources/prompts. Only then do we mirror its surface
verbatim onto the gateway.

Failure classes (per spec):
  * Failed to start (never reached the marker) → terminal DEAD; the restart
    counter does NOT apply.
  * Crashed after a successful load → governed by WARMCP_RESTART_ON_FAILURE
    (0 = unlimited, N>0 = up to N then DEAD, <0 = report-only).
"""

from __future__ import annotations

import asyncio
import contextlib
import errno as errno_mod
import logging
import os
import time
from typing import Any

import anyio
from fastmcp import Client
from fastmcp.client.messages import MessageHandler
from fastmcp.server.providers.proxy import ProxyPrompt, ProxyResource, ProxyTool

from warmcp.sanitize import sanitize
from warmcp.transport import SupervisedStdioTransport

logger = logging.getLogger("warmcp")

STARTING = "STARTING"
READY = "READY"
RESTARTING = "RESTARTING"
DEAD = "DEAD"

_BASE_BACKOFF = 0.5
_MAX_BACKOFF = 30.0


def _describe_spawn_error(exc: BaseException) -> str:
    if isinstance(exc, OSError) and exc.errno is not None:
        code = errno_mod.errorcode.get(exc.errno, str(exc.errno))
        detail = os.strerror(exc.errno)
        hint = ""
        if exc.errno == errno_mod.ENOENT:
            hint = " — is the command installed and on PATH?"
        return f"{type(exc).__name__}: {detail} ({code}){hint}"
    return f"{type(exc).__name__}: {exc}"


class _ChildMessageHandler(MessageHandler):
    """Forwards the child's own list_changed notifications into a resync."""

    def __init__(self, supervisor: ChildSupervisor):
        self._sup = supervisor

    async def on_tool_list_changed(self, message: Any) -> None:  # noqa: ANN401
        self._sup.schedule_resync()

    async def on_resource_list_changed(self, message: Any) -> None:  # noqa: ANN401
        self._sup.schedule_resync()

    async def on_prompt_list_changed(self, message: Any) -> None:  # noqa: ANN401
        self._sup.schedule_resync()


class ChildSupervisor:
    def __init__(
        self,
        gateway: Any,  # fastmcp.FastMCP — typed Any to avoid an import cycle
        command: str,
        args: list[str],
        *,
        timeout_s: float,
        restart_max: int,
        debug: bool,
    ):
        self.gateway = gateway
        self.command = command
        self.args = args
        self.timeout_s = timeout_s
        self.restart_max = restart_max  # 0 = unlimited, N>0 = cap, <0 = off
        self.debug = debug

        self.state = STARTING
        self.current_client: Client | None = None
        self.current_transport: SupervisedStdioTransport | None = None
        self._last_transport: SupervisedStdioTransport | None = None

        self.t_spawn: float | None = None
        self.t_ready: float | None = None
        self.restart_count = 0
        self._ever_ready = False
        self.last_crash: dict[str, Any] | None = None

        self.gateway_session: Any | None = None  # captured by middleware

        self._mirror_tools: set[str] = set()
        self._mirror_resources: set[str] = set()
        self._mirror_prompts: set[str] = set()
        self._metrics_registered = False
        self._crash_tool_registered = False
        self._status_registered = False
        self._log_tools_registered = False
        self._resync_task: asyncio.Task | None = None

    # ----- factory the Proxy* objects call to reach the live child ----------
    def _client_factory(self) -> Client:
        if self.current_client is None:
            raise RuntimeError("warmcp: child client is not connected")
        return self.current_client

    # ======================================================================
    # Lifecycle
    # ======================================================================
    def prime_startup_surface(self) -> None:
        """Register the startup tools synchronously (called at build time).

        Ensures ``warmcp_status`` exists before the first ``tools/list`` rather
        than depending on the background ``run`` task being scheduled first.
        """
        self._show_status()
        if self.debug:
            self._register_log_tools()

    async def run(self) -> None:
        # Idempotent: prime_startup_surface() usually ran already at build time.
        self.prime_startup_surface()
        await self._notify()

        try:
            await self._lifecycle()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("warmcp supervisor error")

    async def _lifecycle(self) -> None:
        if not await self._bring_up():
            # Initial start never reached the load marker → terminal.
            self._go_dead()
            await self._notify()
            return

        while True:
            assert self.current_transport is not None
            await self.current_transport.exited.wait()  # post-ready crash

            self._capture_crash(self.current_transport)
            await self._teardown_client()

            if not self._should_restart():
                self._go_dead()
                await self._notify()
                return

            self._enter_restarting()
            await self._notify()
            if not await self._restart_loop():
                self._go_dead()
                await self._notify()
                return
            # Recovered → loop back and watch the new child for the next crash.

    async def _bring_up(self) -> bool:
        """One start attempt. Returns True iff the load marker was reached."""
        transport = SupervisedStdioTransport(self.command, self.args)
        client = Client(transport, message_handler=_ChildMessageHandler(self))
        self.t_spawn = time.monotonic()
        try:
            with anyio.fail_after(self.timeout_s):
                await client.__aenter__()
                surface = await self._enumerate(client)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await client.__aexit__(None, None, None)
            raise
        except (TimeoutError, Exception) as exc:  # noqa: BLE001
            timed_out = isinstance(exc, TimeoutError)
            with contextlib.suppress(Exception):
                await client.__aexit__(type(exc), exc, exc.__traceback__)
            # Ensure the process is reaped so we capture its real exit code.
            with contextlib.suppress(Exception), anyio.move_on_after(2):
                await transport.exited.wait()
            self._capture_crash(transport, error=exc, timed_out=timed_out)
            return False

        self.current_transport = transport
        self.current_client = client
        self.t_ready = time.monotonic()
        self._ever_ready = True
        self.state = READY

        self._hide_status()
        await self._sync_surface(surface)
        if self.debug and not self._metrics_registered:
            self._register_metrics_tool()
        await self._notify()
        return True

    async def _restart_loop(self) -> bool:
        while True:
            await anyio.sleep(self._backoff())
            self.restart_count += 1
            logger.warning("warmcp: restarting child (attempt %d)", self.restart_count)
            if await self._bring_up():
                if self.debug:
                    self._register_crash_tool()  # postmortem layered on live surface
                    await self._notify()
                return True
            if not self._should_restart():
                return False

    # ======================================================================
    # Surface mirroring
    # ======================================================================
    async def _enumerate(
        self, client: Client
    ) -> dict[str, list[Any]]:
        async def _safe(coro) -> list[Any]:
            try:
                return await coro
            except Exception:
                return []  # child may not support this capability

        return {
            "tools": await client.list_tools(),
            "resources": await _safe(client.list_resources()),
            "prompts": await _safe(client.list_prompts()),
        }

    async def _sync_surface(self, surface: dict[str, list[Any]]) -> None:
        factory = self._client_factory

        # ---- tools
        want = {t.name: t for t in surface["tools"]}
        for name in self._mirror_tools - want.keys():
            self._safe_remove_tool(name)
        for name, t in want.items():
            if name not in self._mirror_tools:
                self.gateway.add_tool(ProxyTool.from_mcp_tool(factory, t))
        self._mirror_tools = set(want)

        # ---- resources
        rwant = {str(r.uri): r for r in surface["resources"]}
        for uri in self._mirror_resources - rwant.keys():
            with contextlib.suppress(Exception):
                self.gateway.local_provider.remove_resource(uri)
        for uri, r in rwant.items():
            if uri not in self._mirror_resources:
                self.gateway.add_resource(ProxyResource.from_mcp_resource(factory, r))
        self._mirror_resources = set(rwant)

        # ---- prompts
        pwant = {p.name: p for p in surface["prompts"]}
        for name in self._mirror_prompts - pwant.keys():
            with contextlib.suppress(Exception):
                self.gateway.local_provider.remove_prompt(name)
        for name, p in pwant.items():
            if name not in self._mirror_prompts:
                self.gateway.add_prompt(ProxyPrompt.from_mcp_prompt(factory, p))
        self._mirror_prompts = set(pwant)

    def _clear_surface(self) -> None:
        for name in list(self._mirror_tools):
            self._safe_remove_tool(name)
        for uri in list(self._mirror_resources):
            with contextlib.suppress(Exception):
                self.gateway.local_provider.remove_resource(uri)
        for name in list(self._mirror_prompts):
            with contextlib.suppress(Exception):
                self.gateway.local_provider.remove_prompt(name)
        self._mirror_tools.clear()
        self._mirror_resources.clear()
        self._mirror_prompts.clear()

    def _safe_remove_tool(self, name: str) -> None:
        with contextlib.suppress(Exception):
            self.gateway.local_provider.remove_tool(name)

    def schedule_resync(self) -> None:
        """Trigger a surface resync off the child's receive loop (no deadlock)."""
        if self.state != READY or self.current_client is None:
            return
        if self._resync_task is not None and not self._resync_task.done():
            return
        self._resync_task = asyncio.create_task(self._resync())

    async def _resync(self) -> None:
        if self.current_client is None:
            return
        try:
            surface = await self._enumerate(self.current_client)
        except Exception:
            return
        await self._sync_surface(surface)
        await self._notify()

    # ======================================================================
    # State transitions / control + debug tools
    # ======================================================================
    def _enter_restarting(self) -> None:
        self.state = RESTARTING
        self._clear_surface()
        self._show_status()
        if self.debug:
            self._register_crash_tool()

    def _go_dead(self) -> None:
        self.state = DEAD
        self._clear_surface()
        self._hide_status()
        self._register_crash_tool()  # crash report is the prod failure surface

    async def _teardown_client(self) -> None:
        self._last_transport = self.current_transport
        if self.current_client is not None:
            with contextlib.suppress(Exception):
                await self.current_client.__aexit__(None, None, None)
        self.current_client = None
        self.current_transport = None

    def _should_restart(self) -> bool:
        if not self._ever_ready:
            return False  # failed-to-start is terminal regardless of policy
        if self.restart_max < 0:
            return False  # report-only
        if self.restart_max == 0:
            return True  # unlimited
        return self.restart_count < self.restart_max

    def _backoff(self) -> float:
        return min(_MAX_BACKOFF, _BASE_BACKOFF * (2**self.restart_count))

    def _capture_crash(
        self,
        transport: SupervisedStdioTransport,
        *,
        error: BaseException | None = None,
        timed_out: bool = False,
    ) -> None:
        self._last_transport = transport
        if timed_out:
            reason = f"timed out after {self.timeout_s:.0f}s before becoming ready"
        elif transport.spawn_error is not None:
            reason = _describe_spawn_error(transport.spawn_error)
        elif transport.returncode is not None:
            reason = f"process exited with code {transport.returncode}"
        elif error is not None:
            reason = f"{type(error).__name__}: {error}"
        else:
            reason = "process exited"
        self.last_crash = {
            "command": " ".join([self.command, *self.args]),
            "pid": transport.pid,
            "exit_code": transport.returncode,
            "reason": reason,
            "timed_out": timed_out,
            "was_ready": self._ever_ready,
            "time_to_crash_s": (
                round(time.monotonic() - self.t_spawn, 3) if self.t_spawn else None
            ),
            "restart_count": self.restart_count,
            "stdout": sanitize("\n".join(transport.stdout_lines)),
            "stderr": sanitize("\n".join(transport.stderr_lines)),
        }

    def _restarts_remaining(self) -> str:
        if self.restart_max < 0:
            return "disabled (report-only)"
        if self.restart_max == 0:
            return "∞ (unlimited)"
        return str(max(0, self.restart_max - self.restart_count))

    # ----- registration helpers --------------------------------------------
    def _add_fn(self, name: str, doc: str, fn) -> None:
        fn.__name__ = name
        fn.__doc__ = doc
        self.gateway.add_tool(fn)

    def _show_status(self) -> None:
        if self._status_registered:
            return

        def warmcp_status() -> dict[str, Any]:
            return self._status_payload()

        self._add_fn(
            "warmcp_status",
            "Report whether the wrapped MCP server has finished loading.",
            warmcp_status,
        )
        self._status_registered = True

    def _hide_status(self) -> None:
        if self._status_registered:
            self._safe_remove_tool("warmcp_status")
            self._status_registered = False

    def _register_crash_tool(self) -> None:
        if self._crash_tool_registered:
            return

        def warmcp_crash_report() -> dict[str, Any]:
            return self._crash_payload()

        self._add_fn(
            "warmcp_crash_report",
            "Postmortem of the wrapped MCP server: exit code, reason, captured "
            "stdout/stderr, time-to-crash, and restarts remaining.",
            warmcp_crash_report,
        )
        self._crash_tool_registered = True

    def _register_log_tools(self) -> None:
        if self._log_tools_registered:
            return
        self._log_tools_registered = True

        def warmcp_stdout() -> str:
            return self._active_logs("stdout")

        def warmcp_stderr() -> str:
            return self._active_logs("stderr")

        self._add_fn("warmcp_stdout", "Captured stdout of the wrapped server.", warmcp_stdout)
        self._add_fn("warmcp_stderr", "Captured stderr of the wrapped server.", warmcp_stderr)

    def _register_metrics_tool(self) -> None:
        def warmcp_metrics() -> dict[str, Any]:
            return self._metrics_payload()

        self._add_fn(
            "warmcp_metrics",
            "Runtime metrics for the wrapped server: PID, memory, time-to-ready, "
            "uptime, restart count, state.",
            warmcp_metrics,
        )
        self._metrics_registered = True

    # ----- tool payloads ----------------------------------------------------
    def _status_payload(self) -> dict[str, Any]:
        elapsed = round(time.monotonic() - self.t_spawn, 1) if self.t_spawn else 0.0
        return {
            "state": self.state,
            "command": " ".join([self.command, *self.args]),
            "elapsed_seconds": elapsed,
            "restart_count": self.restart_count,
            "message": {
                STARTING: "Wrapped server is starting; its tools will appear when ready.",
                RESTARTING: "Wrapped server crashed and is being restarted.",
                READY: "Wrapped server is ready.",
                DEAD: "Wrapped server failed; see warmcp_crash_report.",
            }[self.state],
        }

    def _crash_payload(self) -> dict[str, Any]:
        payload = dict(self.last_crash or {"reason": "no crash recorded"})
        payload["state"] = self.state
        payload["restarts_remaining"] = self._restarts_remaining()
        return payload

    def _active_logs(self, which: str) -> str:
        transport = self.current_transport or self._last_transport
        if transport is None:
            return ""
        lines = transport.stdout_lines if which == "stdout" else transport.stderr_lines
        return sanitize("\n".join(lines))

    def _metrics_payload(self) -> dict[str, Any]:
        transport = self.current_transport or self._last_transport
        rss = None
        pid = transport.pid if transport else None
        if pid is not None:
            try:
                import psutil

                rss = psutil.Process(pid).memory_info().rss
            except Exception:
                rss = None
        return {
            "state": self.state,
            "pid": pid,
            "rss_bytes": rss,
            "time_to_ready_s": (
                round(self.t_ready - self.t_spawn, 3)
                if self.t_ready and self.t_spawn
                else None
            ),
            "uptime_s": (
                round(time.monotonic() - self.t_ready, 1) if self.t_ready else None
            ),
            "restart_count": self.restart_count,
            "restarts_remaining": self._restarts_remaining(),
        }

    # ----- notifications ----------------------------------------------------
    async def _notify(self) -> None:
        session = self.gateway_session
        if session is None:
            return
        for sender in (
            "send_tool_list_changed",
            "send_resource_list_changed",
            "send_prompt_list_changed",
        ):
            with contextlib.suppress(Exception):
                await getattr(session, sender)()

    # ----- shutdown ---------------------------------------------------------
    async def aclose(self) -> None:
        await self._teardown_client()
