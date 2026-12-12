"""The coder bundle with the fixture's verification check declared.

A real customer declares the check the repair must run in the bundle. Without a
declaration the runner tells the agent that no check exists and not to contact a
package index, so a live model never installs the fixture's dependencies and
cannot reproduce the red test. The harness builds a private copy of the example
bundle at install time and writes ``verification/checks.json`` into it, so the
checked-in example is never modified.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

CONFIG_KEY = "verification_declaration"
SOURCE_BUNDLE = Path("examples") / "coder"
# The runner reads this file from the bundle root (curie_runner.verification,
# BUNDLE_VERIFICATION_FILE) and accepts only these keys.
DECLARATION = {
    "lockfile_installs": True,
    "checks": [
        {
            "id": "vitest",
            "paths": ["**/*.js", "**/*.md", "package.json", "package-lock.json"],
            "command": ["npm", "test"],
            "install": ["npm", "ci", "--no-audit", "--no-fund"],
        }
    ],
}


def declaration_enabled(config: dict[str, Any]) -> bool:
    """On unless the harness config sets ``verification_declaration`` to false.

    Switching it off exists only to prove the declaration is what makes the
    repair possible; it is never a fallback."""

    enabled = config.get(CONFIG_KEY, True)
    if type(enabled) is not bool:
        raise ValueError(f"{CONFIG_KEY} must be a boolean")
    return enabled


def verified_bundle(root: Path, workdir: Path, config: dict[str, Any]) -> Path:
    """The bundle directory to deploy for a repair-capable install."""

    source = root / SOURCE_BUNDLE
    if not declaration_enabled(config):
        return source
    copy = workdir / "verified-bundle"
    shutil.rmtree(copy, ignore_errors=True)
    shutil.copytree(source, copy)
    target = copy / "verification" / "checks.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(DECLARATION, indent=2) + "\n")
    return copy
