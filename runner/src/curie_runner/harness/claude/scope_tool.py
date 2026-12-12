"""The Claude SDK tool ``propose_repair_scope`` (ADR 0299).

`curie_runner.scope_tool` owns the schema, the bounds check and the handler
and stays free of the SDK (ADR 0140); this module only wraps that handler as
the SDK tool the ``curie`` platform server mounts.
"""

from __future__ import annotations

from typing import Any

from claude_agent_sdk import SdkMcpTool, tool

from ...completion_contract import ResultHandler
from ...scope_tool import SCOPE_DESCRIPTION, SCOPE_SCHEMA
from ...tool_names import SCOPE_TOOL


def wrap_scope_handler(handler: ResultHandler) -> SdkMcpTool[Any]:
    """The SDK tool around a scope handler."""

    return tool(SCOPE_TOOL, SCOPE_DESCRIPTION, SCOPE_SCHEMA)(handler)
