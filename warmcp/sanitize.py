"""Make captured child output safe to embed in an MCP JSON tool result.

The child's stdout/stderr can contain ANSI escape sequences, raw control
characters, and invalid UTF-8 — any of which can corrupt the JSON envelope a
tool result is serialized into (control chars in particular are not valid in
JSON strings). We strip those.

We deliberately do NOT escape quotes or backslashes: the MCP serializer
JSON-encodes the string for us, so escaping here would double-escape.
"""

from __future__ import annotations

import re

# CSI / ANSI escape sequences (colour codes, cursor moves, etc.).
_ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b[@-Z\\-_]")
# C0 control chars except tab (\x09), newline (\x0a), carriage return (\x0d),
# plus DEL (\x7f).
_CTRL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def sanitize(text: str, max_bytes: int = 16_384) -> str:
    """Strip ANSI + control chars and cap size, keeping the most recent tail.

    The tail is kept because for crash diagnostics the last output before exit
    is the most useful.
    """
    if not text:
        return text
    text = _ANSI.sub("", text)
    text = _CTRL.sub("", text)
    # Round-trip through utf-8 with replacement to drop invalid sequences.
    data = text.encode("utf-8", "replace")
    if len(data) > max_bytes:
        data = data[-max_bytes:]
        return "…(truncated, showing tail)…\n" + data.decode("utf-8", "replace")
    return data.decode("utf-8", "replace")
