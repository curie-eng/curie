"""Fixed PATH observations in a credential-free copy of the selected template."""

from __future__ import annotations

import copy
import hashlib
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

CATALOG_VERSION = 1
CATALOG = (
    "bash",
    "sh",
    "git",
    "curl",
    "wget",
    "jq",
    "make",
    "gcc",
    "cc",
    "python3",
    "pip",
    "uv",
    "pytest",
    "ruff",
    "node",
    "npm",
    "npx",
    "pnpm",
    "yarn",
    "tsc",
    "cargo",
    "rustc",
    "rustfmt",
    "go",
    "java",
    "mvn",
    "gradle",
    "ruby",
    "bundle",
    "php",
    "composer",
    "dotnet",
    "docker",
    "kubectl",
    "helm",
    "terraform",
    "psql",
    "sqlite3",
    "redis-cli",
    "valkey-cli",
    "gh",
    "shellcheck",
)
PROBE_PREFIX = "curie-tool-observer-"


def digest(value: object) -> str:
    return (
        "sha256:"
        + hashlib.sha256(
            json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    )


@dataclass(frozen=True)
class DeclaredProbe:
    """An operator-declared command probe, from the repository runner binding.

    ``command`` is an argv, never a shell string: the transport executes it
    through ``exec "$@"`` so no argument is re-parsed as shell source.
    ``public_safe`` is the operator's publication authorization for the probe
    ID (#6236 decision 5), carried current-valued with the ID through the
    selected-runner binding metadata. It is metadata, never execution input:
    no script, digest or stored fact reads it, so changing it changes neither
    the probe execution result nor an observation's identity.
    """

    name: str
    command: tuple[str, ...]
    public_safe: bool = False


@dataclass(frozen=True)
class ProbeOutcome:
    """One bounded outcome for a declared probe ID: pass, fail or unknown."""

    name: str
    state: str
    reason: str | None


@dataclass(frozen=True, repr=False)
class ProbeSelection:
    pool: str
    template: str
    spec: dict[str, Any] = field(compare=False)
    identity: str
    declared_digests: frozenset[str] = field(repr=False)
    # The operator-declared command probes of the selected repository binding
    # (#6236). Platform-routed selections carry none: an absent probe ID is
    # never inferred from the fixed PATH catalog.
    probes: tuple[DeclaredProbe, ...] = ()


@dataclass(frozen=True)
class ProbeResult:
    present: frozenset[str]
    image_digest: str = field(repr=False)
    platform: str
    user_id: int
    probes: tuple[ProbeOutcome, ...] = ()


def probe_script(probes: Sequence[DeclaredProbe] = ()) -> str:
    # POSIX command and printf are shell builtins. The lookup output is discarded.
    script = (
        "probe_system=$(uname -s) && probe_machine=$(uname -m) || exit 1; "
        'printf "platform_os=%s\\nplatform_arch=%s\\n" "$probe_system" "$probe_machine"; '
        "for name in " + " ".join(CATALOG) + "; do "
        'if command -v "$name" >/dev/null 2>&1; then value=1; else value=0; fi; '
        'printf "%s=%s\\n" "$name" "$value"; done'
    )
    # Operator-declared probes (#6236): each command runs without a shell via
    # ``exec "$@"``, with every argument passed as one single-quoted shell word
    # so its bytes stay literal. A dash-initial executable is recorded as
    # missing (127) without running: the exec builtin would parse it as an
    # option and could execute a different command, so it can never become a
    # pass. stdout, stderr and stdin are discarded: only the bounded
    # ``probe-<index>=<exit code>`` line is printed.
    declared = tuple(probes)
    if not declared:
        return script
    script += (
        "; probe_one() { probe_index=$1; shift; "
        "case \\$1 in -*) printf 'probe-%s=%s\\n' \"\\$probe_index\" 127; return; esac; "
        '( exec "$@" ) </dev/null >/dev/null 2>&1; '
        "printf 'probe-%s=%s\\n' \"$probe_index\" \"$?\"; }; "
    )
    for index, probe in enumerate(declared):
        words = " ".join(_shell_word(word) for word in probe.command)
        script += f"probe_one {index} {words}; "
    return script


def _shell_word(word: str) -> str:
    return "'" + word.replace("'", "'\\''") + "'"


def probe_outcome(name: str, code: int) -> ProbeOutcome:
    """Map one probe exit code to a bounded outcome, never a silent pass."""

    if code == 0:
        return ProbeOutcome(name, "pass", None)
    # The transport execs the argv directly, so 126/127 are the shell's
    # "not executable" / "command not found" conventions.
    if code in (126, 127):
        return ProbeOutcome(name, "fail", "missing_command")
    return ProbeOutcome(name, "fail", "nonzero_exit")


def probe_template(selection: ProbeSelection, claim: str) -> dict[str, Any]:
    """Retain scheduling and hardening, with only the image's default environment."""
    if not claim.startswith(PROBE_PREFIX):
        raise ValueError("invalid observation claim")
    spec = copy.deepcopy(selection.spec)
    pod = spec["podTemplate"]["spec"]
    runner = next(c for c in pod["containers"] if c["name"] == "runner")
    for key in (
        "env",
        "envFrom",
        "volumeMounts",
        "volumeDevices",
        "lifecycle",
        "readinessProbe",
        "livenessProbe",
        "startupProbe",
        "workingDir",
    ):
        runner.pop(key, None)
    runner["command"] = ["/bin/sh", "-c", probe_script(selection.probes)]
    runner.pop("args", None)
    pod["containers"] = [runner]
    for key in ("initContainers", "ephemeralContainers", "volumes"):
        pod.pop(key, None)
    pod["automountServiceAccountToken"] = False
    pod["enableServiceLinks"] = False
    pod["restartPolicy"] = "Never"
    pod["activeDeadlineSeconds"] = 120
    spec["podTemplate"].setdefault("metadata", {}).setdefault("labels", {})[
        "curietech.ai/sandbox-claim"
    ] = claim
    return spec


def _parse_probe_output(
    output: str, probe_count: int
) -> tuple[frozenset[str], str, tuple[int, ...]]:
    lines = output.splitlines()
    if len(lines) != len(CATALOG) + 2 + probe_count:
        raise ValueError("incomplete tool observation")
    architecture = {
        "platform_arch=x86_64": "amd64",
        "platform_arch=aarch64": "arm64",
    }.get(lines[1])
    if lines[0] != "platform_os=Linux" or architecture is None:
        raise ValueError("sandbox platform unavailable")
    present = set()
    for expected, line in zip(CATALOG, lines[2 : 2 + len(CATALOG)], strict=True):
        if line not in (f"{expected}=0", f"{expected}=1"):
            raise ValueError("invalid tool observation")
        if line.endswith("=1"):
            present.add(expected)
    codes = []
    for index, line in enumerate(lines[2 + len(CATALOG) :]):
        prefix = f"probe-{index}="
        code = line.removeprefix(prefix)
        if line == code or re.fullmatch(r"[0-9]{1,3}", code) is None or int(code) > 255:
            raise ValueError("invalid tool observation")
        codes.append(int(code))
    return frozenset(present), f"linux/{architecture}", tuple(codes)


def parse_probe(output: str) -> tuple[frozenset[str], str]:
    """Parse the fixed PATH catalog result; the existing contract, unchanged."""

    present, platform, _ = _parse_probe_output(output, 0)
    return present, platform


def parse_probe_commands(
    output: str, probe_count: int
) -> tuple[frozenset[str], str, tuple[int, ...]]:
    """Parse the catalog result plus exactly ``probe_count`` probe exit codes."""

    return _parse_probe_output(output, probe_count)


def reported_digest(image_id: str) -> str:
    match = re.search(r"(?:^|[@/])(sha256:[0-9a-f]{64})$", image_id)
    if match is None:
        raise ValueError("runner image identity unavailable")
    return match[1]


def pinned_runner_digest(selection: ProbeSelection) -> str | None:
    runner = next(
        c for c in selection.spec["podTemplate"]["spec"]["containers"] if c["name"] == "runner"
    )
    match = re.search(r"@(sha256:[0-9a-f]{64})$", runner["image"])
    return None if match is None else match[1]
