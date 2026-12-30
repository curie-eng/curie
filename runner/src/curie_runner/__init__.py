"""Curie runner: a claude-agent-sdk streaming session server speaking ACI v0.1.

Productizes the PT-2/PT-E prototypes into a long-lived, single-session HTTP server
that implements the frozen ACI contract from ``packages/aci-protocol``: it accepts
inbound event/interrupt frames, streams outbound NDJSON (text_delta / tool_note /
final / error / side_effect_flag) with protocol-version enforcement, honors the
ACI SessionConfig from the environment, enforces the per-run output-token budget,
flags non-idempotent tool calls, loads a validated plugin bundle, exports gen_ai
OTel spans to the collector, and rehydrates from a history ref on start.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .adapter import ClaudeAgentSession, ModelSession, build_options
    from .budget import BUDGET_CLASSIFICATION, BudgetTracker
    from .config import RunnerConfig
    from .conformance import conformance_producer
    from .fake import FakeModelSession
    from .harness import HarnessContribution, discover_contributions, resolve_harness
    from .hooks import load_bundle_hooks
    from .memory import (
        ConsolidationResult,
        MemoryError,
        MemoryRecord,
        MemoryStore,
        NullMemoryStore,
        Provenance,
        StateApiMemoryStore,
        SupportsReplace,
        consolidate_memory,
        consolidate_records,
        format_memory_preamble,
        merge_provenance,
        resolve_memory,
    )
    from .otel import SCHEMA_VERSION, RunTracer, SpanAttributeKey, build_tracer_provider
    from .plugin import (
        PluginBundleError,
        load_bundle_system_prompt,
        load_bundle_web_search_enabled,
        load_plugins,
    )
    from .server import create_app
    from .session import SessionRunner
    from .side_effects import (
        CLAUDE_READONLY_TOOLS,
        DEFAULT_IDEMPOTENT_TOOLS,
        PLATFORM_IDEMPOTENT_TOOLS,
        SideEffectClassifier,
    )

__version__ = "0.0.0"

_LAZY_EXPORTS: dict[str, str] = {
    "ModelSession": ".adapter",
    "ClaudeAgentSession": ".adapter",
    "build_options": ".adapter",
    "BudgetTracker": ".budget",
    "BUDGET_CLASSIFICATION": ".budget",
    "RunnerConfig": ".config",
    "conformance_producer": ".conformance",
    "FakeModelSession": ".fake",
    "RunTracer": ".otel",
    "build_tracer_provider": ".otel",
    "SpanAttributeKey": ".otel",
    "SCHEMA_VERSION": ".otel",
    "PluginBundleError": ".plugin",
    "load_plugins": ".plugin",
    "load_bundle_system_prompt": ".plugin",
    "load_bundle_web_search_enabled": ".plugin",
    "load_bundle_hooks": ".hooks",
    "create_app": ".server",
    "SessionRunner": ".session",
    "SideEffectClassifier": ".side_effects",
    "DEFAULT_IDEMPOTENT_TOOLS": ".side_effects",
    "CLAUDE_READONLY_TOOLS": ".side_effects",
    "PLATFORM_IDEMPOTENT_TOOLS": ".side_effects",
    "MemoryStore": ".memory",
    "MemoryRecord": ".memory",
    "Provenance": ".memory",
    "NullMemoryStore": ".memory",
    "StateApiMemoryStore": ".memory",
    "MemoryError": ".memory",
    "resolve_memory": ".memory",
    "format_memory_preamble": ".memory",
    "SupportsReplace": ".memory",
    "ConsolidationResult": ".memory",
    "consolidate_memory": ".memory",
    "consolidate_records": ".memory",
    "merge_provenance": ".memory",
    "HarnessContribution": ".harness",
    "discover_contributions": ".harness",
    "resolve_harness": ".harness",
}

__all__ = [
    "ModelSession",
    "ClaudeAgentSession",
    "build_options",
    "BudgetTracker",
    "BUDGET_CLASSIFICATION",
    "RunnerConfig",
    "conformance_producer",
    "FakeModelSession",
    "RunTracer",
    "build_tracer_provider",
    "SpanAttributeKey",
    "SCHEMA_VERSION",
    "PluginBundleError",
    "load_plugins",
    "load_bundle_system_prompt",
    "load_bundle_web_search_enabled",
    "load_bundle_hooks",
    "create_app",
    "SessionRunner",
    "SideEffectClassifier",
    "DEFAULT_IDEMPOTENT_TOOLS",
    "CLAUDE_READONLY_TOOLS",
    "PLATFORM_IDEMPOTENT_TOOLS",
    "MemoryStore",
    "MemoryRecord",
    "Provenance",
    "NullMemoryStore",
    "StateApiMemoryStore",
    "MemoryError",
    "resolve_memory",
    "format_memory_preamble",
    "SupportsReplace",
    "ConsolidationResult",
    "consolidate_memory",
    "consolidate_records",
    "merge_provenance",
    "HarnessContribution",
    "discover_contributions",
    "resolve_harness",
]


def __getattr__(name: str) -> Any:
    module_name = _LAZY_EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = importlib.import_module(module_name, __name__)
    value = getattr(module, name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
