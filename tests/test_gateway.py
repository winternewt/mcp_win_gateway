"""End-to-end tests for the warmcp gateway over real stdio.

Each test launches the gateway as a subprocess (`python -m warmcp <child>`),
which in turn spawns the dummy child via WARMCP_CHILD_COMMAND=python. So we
exercise the full two-process pipeline a real deployment uses.
"""

import asyncio
import sys
import time
from pathlib import Path

import pytest
from fastmcp import Client
from fastmcp.client.transports import StdioTransport

DUMMY = str(Path(__file__).parent / "dummy_child.py")


def make_client(env: dict | None = None, child_args: list[str] | None = None) -> Client:
    child_args = [DUMMY] if child_args is None else child_args
    base_env = {"WARMCP_CHILD_COMMAND": sys.executable, "PYTHONUNBUFFERED": "1"}
    base_env.update(env or {})
    transport = StdioTransport(
        command=sys.executable,
        args=["-m", "warmcp", *child_args],
        env=base_env,
        keep_alive=True,
    )
    return Client(transport)


async def tool_names(client: Client) -> set[str]:
    return {t.name for t in await client.list_tools()}


async def wait_for_tool(client: Client, name: str, timeout: float = 25.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if name in await tool_names(client):
            return True
        await asyncio.sleep(0.3)
    return False


@pytest.mark.asyncio
async def test_happy_path_mirrors_child_surface() -> None:
    async with make_client({"DUMMY_MODE": "ok"}) as client:
        assert await wait_for_tool(client, "echo"), "child tools never mirrored"
        names = await tool_names(client)
        assert {"echo", "add", "boom"} <= names
        assert "warmcp_status" not in names  # removed once ready

        echo = await client.call_tool("echo", {"message": "via gateway"})
        assert echo.data == "child echoes: via gateway"
        assert (await client.call_tool("add", {"left": 2, "right": 40})).data == 42

        resources = {str(r.uri) for r in await client.list_resources()}
        assert "dummy://info" in resources
        prompts = {p.name for p in await client.list_prompts()}
        assert "greeting" in prompts


@pytest.mark.asyncio
async def test_failed_start_early_exit_is_terminal() -> None:
    async with make_client({"DUMMY_MODE": "exit3"}) as client:
        assert await wait_for_tool(client, "warmcp_crash_report")
        names = await tool_names(client)
        assert "echo" not in names
        report = (await client.call_tool("warmcp_crash_report", {})).data
        assert report["exit_code"] == 3
        assert report["was_ready"] is False
        assert report["state"] == "DEAD"


@pytest.mark.asyncio
async def test_failed_start_spawn_error() -> None:
    client = make_client(
        {"WARMCP_CHILD_COMMAND": "definitely-not-a-real-binary-xyz"},
        child_args=[DUMMY],
    )
    async with client:
        assert await wait_for_tool(client, "warmcp_crash_report")
        report = (await client.call_tool("warmcp_crash_report", {})).data
        assert "ENOENT" in report["reason"] or "not" in report["reason"].lower()


@pytest.mark.asyncio
async def test_failed_start_timeout() -> None:
    async with make_client({"DUMMY_MODE": "hang", "WARMCP_TIMEOUT": "2000"}) as client:
        assert await wait_for_tool(client, "warmcp_crash_report", timeout=25)
        report = (await client.call_tool("warmcp_crash_report", {})).data
        assert report["timed_out"] is True


@pytest.mark.asyncio
async def test_debug_surface_exposes_diagnostics() -> None:
    async with make_client({"DUMMY_MODE": "ok", "WARMCP_DEBUG": "1"}) as client:
        assert await wait_for_tool(client, "echo")
        names = await tool_names(client)
        assert {"warmcp_stdout", "warmcp_stderr", "warmcp_metrics"} <= names

        metrics = (await client.call_tool("warmcp_metrics", {})).data
        assert metrics["pid"] is not None
        assert metrics["time_to_ready_s"] is not None


@pytest.mark.asyncio
async def test_post_ready_crash_then_restart_recovers() -> None:
    client = make_client(
        {"DUMMY_MODE": "crash_on_call", "WARMCP_RESTART_ON_FAILURE": "2"}
    )
    async with client:
        assert await wait_for_tool(client, "echo")

        # Trigger the post-ready crash; the forwarded call dies with the child.
        with pytest.raises(Exception):
            await client.call_tool("boom", {})

        # The supervisor should respawn the child and re-mirror its tools.
        await asyncio.sleep(1.0)
        assert await wait_for_tool(client, "echo", timeout=25), "did not recover"
        assert (await client.call_tool("echo", {"message": "back"})).data == (
            "child echoes: back"
        )
