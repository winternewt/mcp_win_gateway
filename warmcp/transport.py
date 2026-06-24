"""A FastMCP client transport that OWNS the child subprocess.

FastMCP's built-in stdio transports spawn the process internally and hide the
PID, stderr, and exit code — all of which warmcp needs (memory metrics, crash
reports). So we spawn the process ourselves via ``anyio.open_process`` with
all three pipes captured, wire an ``mcp.ClientSession`` over stdin/stdout
(framing copied from ``mcp.client.stdio``), and expose the process handle.

The stdout reader is more lenient than the SDK's: non-JSON lines (startup
noise a misbehaving server prints to stdout) are buffered for the crash report
rather than turned into a session-killing error.
"""

from __future__ import annotations

import contextlib
import os
import subprocess
from collections import deque
from collections.abc import AsyncIterator

import anyio
import mcp.types as types
from anyio.abc import Process
from anyio.streams.text import TextReceiveStream
from mcp import ClientSession
from mcp.shared.message import SessionMessage
from typing_extensions import Unpack

from fastmcp.client.transports.base import ClientTransport, SessionKwargs

# Grace period (seconds) between SIGTERM and SIGKILL on teardown.
_TERM_GRACE = 3.0


class SupervisedStdioTransport(ClientTransport):
    """Stdio transport whose subprocess is owned and observable.

    One instance == one child process lifetime. Restarts create a new instance.
    """

    def __init__(
        self,
        command: str,
        args: list[str],
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        *,
        max_log_lines: int = 1000,
    ):
        self.command = command
        self.args = list(args)
        # Inherit the full environment so child-specific vars (PRS_MCP_MODE,
        # MCP_TIMEOUT, PYTHONUNBUFFERED, …) pass straight through.
        self.env = {**os.environ, **(env or {})}
        self.cwd = cwd

        self.stdout_lines: deque[str] = deque(maxlen=max_log_lines)
        self.stderr_lines: deque[str] = deque(maxlen=max_log_lines)

        self.process: Process | None = None
        self.pid: int | None = None
        self.returncode: int | None = None
        self.spawn_error: BaseException | None = None
        # Set when the child process exits (crash or normal), or when spawn fails.
        self.exited = anyio.Event()

    @contextlib.asynccontextmanager
    async def connect_session(
        self, **session_kwargs: Unpack[SessionKwargs]
    ) -> AsyncIterator[ClientSession]:
        read_writer, read_reader = anyio.create_memory_object_stream(0)
        write_writer, write_reader = anyio.create_memory_object_stream(0)

        try:
            process = await anyio.open_process(
                [self.command, *self.args],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=self.env,
                cwd=self.cwd,
            )
        except (OSError, Exception) as exc:  # noqa: BLE001 - spawn can fail many ways
            self.spawn_error = exc
            self.exited.set()
            for stream in (read_writer, read_reader, write_writer, write_reader):
                await stream.aclose()
            raise

        self.process = process
        self.pid = process.pid

        async def stdout_reader() -> None:
            assert process.stdout is not None
            try:
                async with read_writer:
                    buffer = ""
                    async for chunk in TextReceiveStream(
                        process.stdout, encoding="utf-8", errors="replace"
                    ):
                        lines = (buffer + chunk).split("\n")
                        buffer = lines.pop()
                        for line in lines:
                            if not line:
                                continue
                            self.stdout_lines.append(line)
                            try:
                                message = types.JSONRPCMessage.model_validate_json(line)
                            except Exception:
                                # Non-protocol noise on stdout — keep for the
                                # crash report, don't kill the session.
                                continue
                            await read_writer.send(SessionMessage(message))
            except anyio.ClosedResourceError:
                await anyio.lowlevel.checkpoint()

        async def stderr_drain() -> None:
            assert process.stderr is not None
            buffer = ""
            with contextlib.suppress(anyio.ClosedResourceError):
                async for chunk in TextReceiveStream(
                    process.stderr, encoding="utf-8", errors="replace"
                ):
                    lines = (buffer + chunk).split("\n")
                    buffer = lines.pop()
                    self.stderr_lines.extend(lines)
                if buffer:
                    self.stderr_lines.append(buffer)

        async def stdin_writer() -> None:
            assert process.stdin is not None
            try:
                async with write_reader:
                    async for session_message in write_reader:
                        data = session_message.message.model_dump_json(
                            by_alias=True, exclude_none=True
                        )
                        await process.stdin.send((data + "\n").encode("utf-8"))
            except anyio.ClosedResourceError:
                await anyio.lowlevel.checkpoint()

        async def waiter() -> None:
            await process.wait()
            self.returncode = process.returncode
            self.exited.set()

        async with anyio.create_task_group() as tg:
            tg.start_soon(stdout_reader)
            tg.start_soon(stderr_drain)
            tg.start_soon(stdin_writer)
            tg.start_soon(waiter)
            async with ClientSession(read_reader, write_writer, **session_kwargs) as session:
                try:
                    yield session
                finally:
                    await self._teardown(process)
                    self.exited.set()
                    tg.cancel_scope.cancel()

    async def _teardown(self, process: Process) -> None:
        """MCP stdio shutdown: close stdin, wait, SIGTERM, SIGKILL."""
        with contextlib.suppress(Exception):
            if process.stdin is not None:
                await process.stdin.aclose()
        if await self._wait_briefly(process):
            self.returncode = process.returncode
            return
        with contextlib.suppress(ProcessLookupError, Exception):
            process.terminate()
        if await self._wait_briefly(process):
            self.returncode = process.returncode
            return
        with contextlib.suppress(ProcessLookupError, Exception):
            process.kill()
        await self._wait_briefly(process)
        self.returncode = process.returncode

    @staticmethod
    async def _wait_briefly(process: Process) -> bool:
        if process.returncode is not None:
            return True
        with anyio.CancelScope(shield=True), anyio.move_on_after(_TERM_GRACE):
            await process.wait()
        return process.returncode is not None

    def __repr__(self) -> str:
        return f"<SupervisedStdioTransport {self.command} {' '.join(self.args)}>"
