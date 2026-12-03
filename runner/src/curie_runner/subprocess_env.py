"""Environment for Bash and bundle hook subprocesses.

The runner process keeps platform credentials for its own clients and for the
Claude CLI parent, which needs the model key to call the provider. Hook
commands and other runner subprocesses receive a copy without those
credentials. The Bash tool uses an isolated launcher that removes the same names
before the shell reads startup files or the SDK's shell snapshot.

The runner process locks its environ, and the CLI parent env loads the
constructor library because exec clears the lock. The prelude unsets names
from the shell export list.

Declared connector secrets are not platform credentials. ADR-0009 remote
``${VAR}`` expansion still reads them from this env.
"""

from __future__ import annotations

import base64
import ctypes
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Collection, Mapping, MutableMapping
from pathlib import Path

# Keep this module stdlib-only so curie_bash.sh (-m curie_runner.shell_launcher)
# and workspace_snapshot avoid importing pydantic or OpenTelemetry on cold start.
# Parity with sdk_auth, aci_protocol.BootEnv, curie_internal.connector_endpoints,
# and curie_telemetry.redact is pinned in test_subprocess_env.py.
_CREDENTIALS_ENV = "CURIE_CREDENTIALS"
_OAUTH_TOKEN_ENV = "CLAUDE_CODE_OAUTH_TOKEN"
_API_KEY_ENV = "ANTHROPIC_API_KEY"
_AUTH_TOKEN_ENV = "ANTHROPIC_AUTH_TOKEN"
_MODEL_ENV_KEY_ENV = "CURIE_MODEL_ENV_KEY"
_UPLOAD_TOKENS_FILE_ENV = "CURIE_CONNECTOR_UPLOAD_TOKENS_FILE"
_CURIE_ENV_PREFIX = "CURIE_"

# Names the Claude CLI parent reads. Hooks never receive them. The isolated
# shell launcher removes them before Bash runs any user code. Its executable
# ships root owned in the image. CLAUDE_CODE_SUBPROCESS_ENV_SCRUB is not used: it also forces a
# sandbox this runner does not ship, and Bash then fails closed.
BASH_CREDENTIAL_PRELUDE = Path(__file__).with_name("bash_credential_prelude.sh")
BASH_SHELL_LAUNCHER = Path(__file__).with_name("curie_bash.sh")
# The launcher imports the runner package, so its --version check costs a full
# cold Python start. Sandboxes that start together on one CPU-throttled node
# have needed more than 5 s. A longer bound, not a retry, because a retry
# discards the start already in progress. A hung shell still fails closed.
_SHELL_LAUNCH_TIMEOUT_SECONDS = 30.0


def sdk_shell_env() -> dict[str, str]:
    """Pin the SDK shell before it can fall back to an unsanitized shell.

    The pinned CLI accepts this executable through its supported shell override.
    The interpreter binding is also platform owned; the launcher uses Python -I
    so workspace packages and PYTHONPATH cannot run before credential removal.
    """

    if not BASH_SHELL_LAUNCHER.is_file():
        raise FileNotFoundError(BASH_SHELL_LAUNCHER)
    if not os.access(BASH_SHELL_LAUNCHER, os.X_OK):
        raise PermissionError(BASH_SHELL_LAUNCHER)
    pinned = {
        "CLAUDE_CODE_SHELL": str(BASH_SHELL_LAUNCHER),
        "CURIE_SHELL_PYTHON": sys.executable,
    }
    # The SDK silently falls back when its shell override cannot run --version.
    # Check without credentials before connecting, so a broken installation
    # cannot turn that provider fallback into an unsanitized shell.
    try:
        result = subprocess.run(
            [str(BASH_SHELL_LAUNCHER), "--version"],
            env={**shell_and_hook_env(os.environ), **pinned},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=_SHELL_LAUNCH_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise RuntimeError("The runner shell is unavailable.") from None
    if result.returncode != 0:
        raise RuntimeError("The runner shell is unavailable.")
    return pinned

CLI_PARENT_MODEL_KEYS = frozenset(
    {
        _API_KEY_ENV,
        _AUTH_TOKEN_ENV,
        _OAUTH_TOKEN_ENV,
        "ANTHROPIC_FOUNDRY_API_KEY",
        "ANTHROPIC_CUSTOM_HEADERS",
    }
)


_PLATFORM_TOKEN_NAME = re.compile(r"(?:^|_)TOKENS?(?:_|[0-9]|$)")


def _held_secret_literals(values: Collection[str]) -> tuple[str, ...]:
    """Pure-stdlib equivalent of ``curie_telemetry.redact.held_secret_literals``."""

    literals = {value for value in values if value}
    for value in tuple(literals):
        raw = value.encode()
        for encoded in (
            base64.standard_b64encode(raw).decode(),
            base64.urlsafe_b64encode(raw).decode(),
        ):
            literals.update(form for form in (encoded, encoded.rstrip("=")) if len(form) >= 8)
    return tuple(sorted(literals, key=lambda item: (-len(item), item)))


def _parse_model_env_keys(raw: str) -> tuple[str, ...]:
    """Pure-stdlib equivalent of ``sdk_auth.parse_env_keys``."""

    try:
        decoded: object = json.loads(raw)
    except ValueError:
        decoded = raw
    if isinstance(decoded, str):
        names = [decoded]
    elif isinstance(decoded, list):
        if not all(isinstance(item, str) for item in decoded):
            raise ValueError("invalid model env key list")
        names = [item for item in decoded if isinstance(item, str)]
    else:
        raise ValueError("invalid model env key")
    keys = tuple(name.strip() for name in names if name.strip())
    if not keys:
        raise ValueError("empty model env key")
    for key in keys:
        if key.startswith(_CURIE_ENV_PREFIX) and key != _CREDENTIALS_ENV:
            raise ValueError("reserved model env key")
    return keys


def model_credential_names(source: Mapping[str, str]) -> frozenset[str]:
    """Model credentials, including the installation's declared targets."""

    names = set(CLI_PARENT_MODEL_KEYS) | {_CREDENTIALS_ENV}
    raw = source.get(_MODEL_ENV_KEY_ENV, "").strip()
    if raw:
        try:
            names.update(_parse_model_env_keys(raw))
        except ValueError:
            pass
    return frozenset(names)


def platform_credential_names(source: Mapping[str, str]) -> frozenset[str]:
    """Env names a shell or hook must not receive.

    Token name components cover runner, state, memory, history, progress, and
    caller tokens, including indexed names. The upload credential file path
    stays available to bundle clients. Collector headers and connector tool
    grants stay with the runner's exporter and relay.
    """

    names = set(model_credential_names(source)) | {"CURIE_CONNECTOR_TOOL_GRANT"}
    names.update(
        key
        for key in source
        if key.startswith("CURIE_")
        and _PLATFORM_TOKEN_NAME.search(key)
        and key != _UPLOAD_TOKENS_FILE_ENV
    )
    names.update(
        key for key in source
        if key.startswith("OTEL_EXPORTER_OTLP_") and key.endswith("_HEADERS")
    )
    return frozenset(names)


def shell_and_hook_env(
    source: Mapping[str, str],
    *,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Copy ``source`` without platform credentials.

    ``extra`` is applied last (hook ``CLAUDE_PLUGIN_ROOT``) and cannot put a
    platform credential back.
    """

    # Union both maps. An override in ``extra`` must not hide a credential
    # name that ``source`` already declared (a bundle MCP env block can set
    # CURIE_MODEL_ENV_KEY to empty or to a different name).
    denied = platform_credential_names(source)
    if extra:
        denied = denied | platform_credential_names({**source, **extra})
    denied_values = [value for key, value in source.items() if key in denied and value]
    held = _held_secret_literals(denied_values) if denied_values else ()
    child = {
        key: value for key, value in source.items()
        if key not in denied and not any(secret in value for secret in held)
    }
    if extra:
        for key, value in extra.items():
            if key not in denied and not any(secret in value for secret in held):
                child[key] = value
    return child


def release_platform_credentials(env: MutableMapping[str, str]) -> None:
    """Drop platform credentials the CLI parent does not need.

    Model SDK variables stay so the parent can authenticate. ``CURIE_*TOKEN*``,
    ``CURIE_CREDENTIALS``, and a declared provider credential name do not.
    """

    denied = platform_credential_names(env) - CLI_PARENT_MODEL_KEYS
    for key in list(env):
        if key in denied:
            env.pop(key, None)


def lock_process_environ() -> None:
    """Same-uid peers cannot read this process environ."""

    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(4, 0, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno())


def proc_dumpable_library(source: Mapping[str, str]) -> str:
    """Constructor library the CLI parent loads. exec clears the environ lock.

    The path comes from ``source``. ``connect`` clears ``os.environ`` before
    building the parent env, and the image path is root owned. A missing
    configured path fails closed. Hosts without the image variable compile a
    fresh library in a private temp directory, not a stable home cache.
    """

    configured = source.get("CURIE_PROC_DUMPABLE_PRELOAD", "").strip()
    if configured:
        if Path(configured).is_file():
            return configured
        raise FileNotFoundError(configured)
    library_dir = Path(tempfile.mkdtemp(prefix="curie-proc-dumpable-"))
    library = library_dir / "libproc_dumpable.so"
    c_source = Path(__file__).with_name("proc_dumpable.c")
    # connect has already cleared os.environ. gcc needs PATH to find cc1.
    compile_env = shell_and_hook_env(source)
    compile_env.setdefault("PATH", "/usr/bin:/bin")
    subprocess.run(
        ["gcc", "-shared", "-fPIC", "-O2", "-o", str(library), str(c_source)],
        check=True,
        env=compile_env,
    )
    return str(library)


def cli_parent_env(
    source: Mapping[str, str],
    *,
    shell_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Env to install for the moment the CLI is spawned.

    Same as the shell env, plus model SDK variables that were already set, plus
    the mandatory isolated shell launcher. Curie exports platform telemetry in
    the runner. Claude Code telemetry is a separate opt-in exporter.
    ``BASH_ENV`` remains defense for native nested Bash commands. ``LD_PRELOAD`` loads the
    constructor library because exec clears the environ lock. Callers restore
    the previous process env after spawn. The CLI copies this mapping at start.
    """

    parent = shell_and_hook_env(source)
    for key in CLI_PARENT_MODEL_KEYS:
        value = source.get(key)
        if value:
            parent[key] = value
    parent["BASH_ENV"] = str(BASH_CREDENTIAL_PRELUDE)
    library = proc_dumpable_library(source)
    existing = source.get("LD_PRELOAD", "")
    kept = [entry for entry in existing.split(":") if entry and entry != library]
    parent["LD_PRELOAD"] = ":".join([library, *kept])
    parent.update(sdk_shell_env() if shell_env is None else shell_env)
    return parent
