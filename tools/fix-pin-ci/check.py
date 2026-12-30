"""Apply the pull request fix pin declaration policy."""

from __future__ import annotations

import argparse
import ast
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType

COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
DECLARATION = re.compile(r"Fix pin: (?P<selector>\S+)")
DECLARATION_ATTEMPT = re.compile(
    r"^\s*(?:(?:[>#*_~`+-]+|\d+[.)]|\[[ x]\])\s*)*+fix[^\w\r\n]+pin\s*(?::|[-=])",
    re.IGNORECASE,
)
# The escape hatch is `Fix pin: n/a — <reason>`. An em dash, an en dash and an
# ASCII hyphen are all accepted because authors type whichever their keyboard and
# editor produce; the load bearing part is the stated reason, not the glyph.
NOT_APPLICABLE = re.compile(r"^Fix pin: (?i:n/a)(?P<rest>.*)$")
NOT_APPLICABLE_REASON = re.compile(r"^\s*[—–-]\s*(?P<reason>.*)$")
# GitHub closes an issue in the same repository only for a bare `#N` reference
# that follows a closing keyword. A `#` glued to a word character or a slash is a
# cross repository or URL reference and closes nothing here. The single optional
# colon covers GitHub's documented `Closes: #N` form.
# Deliberate, spec-directed over-inclusion (#2095): GitHub requires a closing
# keyword before EACH reference, so in `Closes #12, #13` only #12 actually
# closes. This gate treats every reference in the run as closed anyway, because
# an author who writes that intends to close both, and the gate only asks for a
# Fix pin line -- it closes nothing itself, so requiring a declaration is the
# safe side to err on.
CLOSING = re.compile(
    r"\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\b\s*:?"
    r"(?P<references>(?:\s*(?:,|and)?\s*(?<![\w/])#\d+)+)",
    re.IGNORECASE,
)
REFERENCE = re.compile(r"(?<![\w/])#(?P<number>\d+)")
SELECTOR = re.compile(
    r"(?:"
    r"(?:apps|packages)/[A-Za-z0-9_-]+/tests/"
    r"(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+\.py::"
    r"(?:[A-Za-z_][A-Za-z0-9_]*::)*"
    r"test[A-Za-z0-9_]*(?:\[[A-Za-z0-9_.-]+\])?"
    r"|runner/tests/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+\.py::"
    r"(?:[A-Za-z_][A-Za-z0-9_]*::)*"
    r"test[A-Za-z0-9_]*(?:\[[A-Za-z0-9_.-]+\])?"
    r"|tools/factory-e2e/tests/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+\.py::"
    r"(?:[A-Za-z_][A-Za-z0-9_]*::)*"
    r"test[A-Za-z0-9_]*(?:\[[A-Za-z0-9_.-]+\])?"
    r"|cli/tests/local/test_[A-Za-z0-9_-]+\.py::"
    r"(?:[A-Za-z_][A-Za-z0-9_]*::)*"
    r"test[A-Za-z0-9_]*(?:\[[A-Za-z0-9_.-]+\])?"
    r"|cli/tests/[A-Za-z0-9_-]+\.rs::[A-Za-z_][A-Za-z0-9_]*"
    r"|charts/curie/ci/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+\.sh"
    r")"
)
REPO_ROOT = Path(__file__).resolve().parents[2]
PYTEST_IMPACT_PATH = REPO_ROOT / "tools" / "e2e-ci-selection" / "pytest_impact.py"
STACK_TIER_NAMES = ("core", "storage", "full")
FACTORY_UPGRADE_MODULE = "tools/factory-e2e/tests/test_c4_upgrade_migration.py"
HELD_CANCELLATION_MODULE = "tools/factory-e2e/tests/test_c4_held_cancellation.py"
FORGE_INSTANCES_MODULE = "tools/factory-e2e/tests/test_c4_forge_instances.py"
# Pins in these modules run against an owned kind cluster, not the dev stack.
KIND_MODULES = frozenset(
    {
        "charts/curie/ci/automatic-thread-isolation.sh",
        "charts/curie/ci/notes-release-target-assertions.sh",
        "tools/factory-e2e/tests/test_c4_initial_binding.py",
        "tools/factory-e2e/tests/test_c4_admitted_agent.py",
        "tools/factory-e2e/tests/test_c4_static_token_rotation.py",
        FACTORY_UPGRADE_MODULE,
        HELD_CANCELLATION_MODULE,
        FORGE_INSTANCES_MODULE,
    }
)
CHART_PROVISION_HEADER = re.compile(r"^\s*#\s*fix-pin-provision:\s*(.+)$")
CHART_KIND_CREATE = re.compile(r"\bkind\s+create\b")
CHART_STACK_RUNTIME = re.compile(
    r"wait-for-langfuse"
    r"|\bdocker\s+compose\b[^\n]*\bup\b"
    r"|\b(?:TEST_DATABASE_URL|TEST_VALKEY_URL|TEST_LANGFUSE_HOST|PGHOST|PGPORT)\b"
)
RUST_CORE_STACK = re.compile(
    r"\b(?:valkey_or_skip|valkey_url|DEFAULT_VALKEY_URL|TEST_VALKEY_URL"
    r"|TEST_DATABASE_URL|pg_connect)\b"
    r"|redis::Client"
    r"|(?<!\d)(?:25432|26379)(?!\d)"
)
RUST_FULL_STACK = re.compile(
    r"wait-for-langfuse"
    r"|\bTEST_LANGFUSE_HOST\b"
    r"|(?<!\d)(?:29000|29001|28123|29009|24317|28888)(?!\d)"
)
PYTHON_STACK_FIXTURES = frozenset(
    {
        "_disposable_db",
        "migrated",
        "clean_db",
        "client",
        "hooks_client",
        "isolated_migration_db",
        "_migration_templates",
        "valkey",
        "sync_redis",
        "names",
        "redis_client",
        "pressure_redis_factory",
        "make_harness",
        "make_hook_run",
        "thread_reset_keys",
        "make_eval_harness",
        "bundles",
        "affinity",
        "admission_api",
    }
)
PYTHON_STACK_IMPORT_ROOTS = frozenset(
    {
        "asyncpg",
        "psycopg",
        "psycopg2",
        "alembic",
        "redis",
        "valkey",
        "boto3",
        "botocore",
        "langfuse",
        "clickhouse_connect",
    }
)
PYTHON_STACK_IDENTIFIERS = frozenset(
    {
        "TestClient",
        "create_app",
        "create_namespaced_app",
        "create_async_engine",
        "create_engine",
        "pg_connect",
        "pg_connect_or_skip",
        "connect_or_skip",
        "IsolatedMigrationDb",
        "MigrationTemplates",
        "pytest_plugins",
    }
)
PYTHON_DYNAMIC_IMPORTS = frozenset({"import_module", "spec_from_file_location", "__import__"})
PYTHON_STACK_STRINGS = re.compile(
    r"(?:wait-for-langfuse|compose\.dev\.yaml"
    r"|\b(?:DATABASE_URL|TEST_DATABASE_URL|TEST_VALKEY_URL|TEST_LANGFUSE_HOST"
    r"|LANGFUSE_HOST|S3_ENDPOINT_URL|OTEL_EXPORTER_OTLP"
    r"|CI_REQUIRE_POSTGRES_TESTS|CI_REQUIRE_VALKEY_TESTS|CURIE_CI_STACK_TIER)\b"
    r"|(?<!\d)(?:25432|26379|29000|29001|23000|28123|29009|24317|24318|28888)(?!\d))"
)
BUG_LABEL = "bug"
ISSUE_JQ = "{labels:[.labels[].name],body:.body}"


@dataclass(frozen=True)
class IssueRecord:
    """Labels and body of a closed GitHub issue the gate inspects."""

    labels: list[str]
    body: str


@dataclass(frozen=True)
class Declaration:
    """What the pull request body declared about its fix pin."""

    selector: str | None = None
    not_applicable: str | None = None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--event", type=Path, required=True)
    parser.add_argument("--curie")
    parser.add_argument("--ref")
    parser.add_argument(
        "--needs-curie",
        action="store_true",
        help="report whether this body needs the curie binary, dev stack, or kind",
    )
    parser.add_argument(
        "--with-stack-tier",
        action="store_true",
        help="with --needs-curie, also emit stack_tier (empty, core, storage, or full)",
    )
    return parser


def _event(event_path: Path) -> dict[str, object]:
    try:
        event = json.loads(event_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"could not read pull request event: {error}") from error

    if not isinstance(event, dict):
        raise ValueError("pull request event must be an object")
    return event


def _body(event: dict[str, object]) -> str:
    pull_request = event.get("pull_request")
    if not isinstance(pull_request, dict):
        return ""

    body = pull_request.get("body")
    if body is None:
        return ""
    if not isinstance(body, str):
        raise ValueError("pull request body must be a string or null")
    return body


def _repository(event: dict[str, object]) -> str | None:
    repository = event.get("repository")
    if isinstance(repository, dict):
        full_name = repository.get("full_name")
        if isinstance(full_name, str) and full_name:
            return full_name
    return os.environ.get("GITHUB_REPOSITORY") or None


def _base_ref(event: dict[str, object]) -> str:
    pull_request = event.get("pull_request")
    if not isinstance(pull_request, dict):
        raise ValueError("pull request event is missing pull_request")
    base = pull_request.get("base")
    if not isinstance(base, dict):
        raise ValueError("pull request is missing base")
    ref = base.get("ref")
    if not isinstance(ref, str) or not ref:
        raise ValueError("pull request base ref is missing")
    return ref


def _effective_train(event: dict[str, object]) -> str:
    base_ref = _base_ref(event)
    if base_ref in {"main", "next"}:
        return base_ref
    if not base_ref.startswith("task/"):
        raise ValueError(f"pull request base {base_ref!r} is not main, next, or a task branch")

    pull_request = event.get("pull_request")
    if not isinstance(pull_request, dict):
        raise ValueError("pull request event is missing pull_request")
    base = pull_request.get("base")
    if not isinstance(base, dict):
        raise ValueError("pull request is missing base")
    base_sha = base.get("sha")
    if not isinstance(base_sha, str) or re.fullmatch(r"[0-9a-f]{40}", base_sha) is None:
        raise ValueError("task branch pull request base sha is missing or malformed")

    repository_payload = event.get("repository")
    if not isinstance(repository_payload, dict):
        raise ValueError("pull request event is missing repository")
    repository = repository_payload.get("full_name")
    if not isinstance(repository, str) or repository.count("/") != 1:
        raise ValueError("pull request event repository full name is missing or malformed")
    owner, name = repository.split("/", 1)
    if not owner or not name:
        raise ValueError("pull request event repository full name is missing or malformed")

    base_repository = base.get("repo")
    if not isinstance(base_repository, dict) or base_repository.get("full_name") != repository:
        raise ValueError("pull request base repository does not match the event repository")

    gh = shutil.which("gh")
    if gh is None:
        raise ValueError("gh is not on PATH, so the prerequisite pull request cannot be read")
    completed = subprocess.run(
        [
            gh,
            "api",
            f"repos/{repository}/pulls",
            "--method",
            "GET",
            "--raw-field",
            f"head={owner}:{base_ref}",
            "--raw-field",
            "state=open",
        ],
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        detail = completed.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(f"could not read prerequisite pull requests: {detail}")

    try:
        payload = json.loads(completed.stdout.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"could not parse prerequisite pull requests: {error}") from error
    if not isinstance(payload, list) or len(payload) != 1:
        raise ValueError("expected exactly one open prerequisite pull request")

    prerequisite = payload[0]
    if not isinstance(prerequisite, dict) or prerequisite.get("state") != "open":
        raise ValueError("prerequisite pull request is malformed or not open")
    head = prerequisite.get("head")
    parent_base = prerequisite.get("base")
    if not isinstance(head, dict) or not isinstance(parent_base, dict):
        raise ValueError("prerequisite pull request is missing head or base")
    head_repository = head.get("repo")
    parent_base_repository = parent_base.get("repo")
    if (
        not isinstance(head_repository, dict)
        or head_repository.get("full_name") != repository
        or not isinstance(parent_base_repository, dict)
        or parent_base_repository.get("full_name") != repository
    ):
        raise ValueError("prerequisite pull request must stay in the event repository")
    if head.get("ref") != base_ref:
        raise ValueError("prerequisite pull request head does not match the dependent base")
    head_sha = head.get("sha")
    if (
        not isinstance(head_sha, str)
        or re.fullmatch(r"[0-9a-f]{40}", head_sha) is None
        or head_sha != base_sha
    ):
        raise ValueError("prerequisite pull request head sha is missing, malformed, or stale")
    parent_train = parent_base.get("ref")
    if not isinstance(parent_train, str) or parent_train not in {"main", "next"}:
        raise ValueError("prerequisite pull request must target main or next directly")
    return parent_train


def _declaration(body: str) -> Declaration:
    uncommented = COMMENT.sub("", body)
    attempts = [line for line in uncommented.splitlines() if DECLARATION_ATTEMPT.search(line)]
    if not attempts:
        return Declaration()

    if len(attempts) != 1:
        raise ValueError("Fix pin declaration must be exactly one unindented selector line")

    if (excused := NOT_APPLICABLE.fullmatch(attempts[0])) is not None:
        rest = NOT_APPLICABLE_REASON.fullmatch(excused.group("rest"))
        reason = rest.group("reason").strip() if rest is not None else ""
        if not reason:
            raise ValueError("Fix pin: n/a must state why, as `Fix pin: n/a - <reason>`")
        return Declaration(not_applicable=reason)

    if (match := DECLARATION.fullmatch(attempts[0])) is None:
        raise ValueError("Fix pin declaration must be exactly one unindented selector line")

    selector = match.group("selector")
    if SELECTOR.fullmatch(selector) is None:
        raise ValueError(f"unsupported Fix pin selector: {selector}")
    return Declaration(selector=selector)


def _docstrings(tree: ast.AST) -> set[int]:
    found: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                found.add(id(node.body[0].value))
    return found


def _fixture_spec(node: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[str, bool] | None:
    """Return ``(fixture_name, autouse)`` when a function carries a pytest fixture decorator."""
    for decorator in node.decorator_list:
        target = decorator.func if isinstance(decorator, ast.Call) else decorator
        name = (
            target.attr
            if isinstance(target, ast.Attribute)
            else target.id
            if isinstance(target, ast.Name)
            else None
        )
        if name != "fixture":
            continue
        fixture_name = node.name
        autouse = False
        if isinstance(decorator, ast.Call):
            for keyword in decorator.keywords:
                if keyword.arg == "name":
                    if isinstance(keyword.value, ast.Constant) and isinstance(
                        keyword.value.value, str
                    ):
                        fixture_name = keyword.value.value
                elif keyword.arg == "autouse":
                    if isinstance(keyword.value, ast.Constant) and isinstance(
                        keyword.value.value, bool
                    ):
                        autouse = keyword.value.value
                    else:
                        autouse = True
        return fixture_name, autouse
    return None


def _resolve_local_python_modules(
    importer: Path,
    repo_root: Path,
    level: int,
    module: str,
    names: Sequence[str],
) -> list[Path]:
    """Resolve local test helper imports, skipping stdlib and package ``src/`` trees."""
    resolved: list[Path] = []
    if level > 0:
        base = importer.parent
        for _ in range(level - 1):
            base = base.parent
        candidates: list[Path] = []
        if module:
            parts = module.split(".")
            candidates.append(base.joinpath(*parts).with_suffix(".py"))
            candidates.append(base.joinpath(*parts, "__init__.py"))
        sub = base.joinpath(*module.split(".")) if module else base
        for name in names:
            candidates.append(sub / f"{name}.py")
            candidates.append(sub / name / "__init__.py")
        for candidate in candidates:
            if candidate.is_file() and candidate.is_relative_to(repo_root):
                resolved.append(candidate)
        return resolved

    head = module.split(".", 1)[0]
    if not module or head in sys.stdlib_module_names:
        return resolved
    parts = module.split(".")
    search_dirs: list[Path] = []
    current = importer.parent
    while current != repo_root and current.is_relative_to(repo_root):
        search_dirs.append(current)
        if current.name == "tests":
            break
        current = current.parent
    search_dirs.append(repo_root)
    for base in search_dirs:
        for candidate in (
            base.joinpath(*parts).with_suffix(".py"),
            base.joinpath(*parts, "__init__.py"),
        ):
            if (
                candidate.is_file()
                and candidate.is_relative_to(repo_root)
                and "src" not in candidate.relative_to(repo_root).parts
            ):
                resolved.append(candidate)
                return resolved
    return resolved


def _node_uses_stack(
    subtree: ast.AST,
    docstrings: set[int],
    stack_names: frozenset[str],
    stack_fixtures: frozenset[str],
) -> bool:
    for node in ast.walk(subtree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.split(".", 1)[0] in PYTHON_STACK_IMPORT_ROOTS:
                    return True
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if node.level == 0 and (
                mod.split(".", 1)[0] in PYTHON_STACK_IMPORT_ROOTS
                or mod.startswith("curie_test_support")
            ):
                return True
            for alias in node.names:
                if alias.name in PYTHON_STACK_IDENTIFIERS:
                    return True
        elif isinstance(node, ast.Name):
            if (
                node.id in stack_names
                or node.id in PYTHON_STACK_IDENTIFIERS
                or node.id in PYTHON_DYNAMIC_IMPORTS
            ):
                return True
        elif isinstance(node, ast.Attribute):
            if (
                node.attr in PYTHON_STACK_IDENTIFIERS
                or node.attr in PYTHON_DYNAMIC_IMPORTS
                or node.attr == "getfixturevalue"
            ):
                return True
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) in docstrings:
                continue
            if node.value in stack_fixtures or PYTHON_STACK_STRINGS.search(node.value):
                return True
    return False


def _conftest_stack_fixtures(
    module_path: Path, repo_root: Path
) -> tuple[bool, frozenset[str]]:
    """Inspect ancestor ``conftest.py`` files (excluding root) for stack fixtures.

    Returns ``(autouse_needs_stack, stack_fixture_names)``. Fails closed to
    ``(True, PYTHON_STACK_FIXTURES)`` when any ancestor conftest cannot be parsed.
    """
    stack_fixtures = set(PYTHON_STACK_FIXTURES)
    conftests: list[Path] = []
    current = module_path.parent
    while current != repo_root and current.is_relative_to(repo_root):
        candidate = current / "conftest.py"
        if candidate.is_file():
            conftests.append(candidate)
        current = current.parent

    for conftest in reversed(conftests):
        try:
            tree = ast.parse(conftest.read_text(encoding="utf-8"), filename=str(conftest))
        except (OSError, UnicodeDecodeError, SyntaxError, ValueError):
            return True, frozenset(stack_fixtures)

        docstrings = _docstrings(tree)
        stack_bindings: set[str] = set()
        for statement in tree.body:
            if isinstance(statement, ast.Import):
                for alias in statement.names:
                    if alias.name.split(".", 1)[0] in PYTHON_STACK_IMPORT_ROOTS:
                        stack_bindings.add(alias.asname or alias.name.split(".", 1)[0])
            elif isinstance(statement, ast.ImportFrom):
                mod = statement.module or ""
                is_stack_mod = statement.level == 0 and (
                    mod.split(".", 1)[0] in PYTHON_STACK_IMPORT_ROOTS
                    or mod.startswith("curie_test_support")
                )
                local_targets = _resolve_local_python_modules(
                    conftest,
                    repo_root,
                    statement.level,
                    mod,
                    [alias.name for alias in statement.names],
                )
                for alias in statement.names:
                    local_name = alias.asname or alias.name
                    if is_stack_mod or alias.name in PYTHON_STACK_IDENTIFIERS:
                        stack_bindings.add(local_name)
                    elif local_targets and _helper_symbol_needs_stack(
                        local_targets, alias.name, repo_root
                    ):
                        stack_bindings.add(local_name)

        functions: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {
            statement.name: statement
            for statement in tree.body
            if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        tainted_functions: set[str] = set()
        fixtures: list[tuple[str, str, bool, tuple[str, ...]]] = []
        for fn_name, fn in functions.items():
            spec = _fixture_spec(fn)
            if spec is not None:
                fixture_name, autouse = spec
                params = tuple(
                    arg.arg
                    for arg in (*fn.args.posonlyargs, *fn.args.args, *fn.args.kwonlyargs)
                )
                fixtures.append((fn_name, fixture_name, autouse, params))

        changed = True
        while changed:
            changed = False
            tainted_names = frozenset(stack_bindings | tainted_functions)
            frozen_fixtures = frozenset(stack_fixtures)
            for fn_name, fn in functions.items():
                if fn_name in tainted_functions:
                    continue
                if _node_uses_stack(fn, docstrings, tainted_names, frozen_fixtures):
                    tainted_functions.add(fn_name)
                    changed = True
            for fn_name, fixture_name, _autouse, params in fixtures:
                if fixture_name in stack_fixtures:
                    continue
                if fn_name in tainted_functions or any(
                    param in stack_fixtures for param in params
                ):
                    stack_fixtures.add(fixture_name)
                    tainted_functions.add(fn_name)
                    changed = True

        for _fn_name, fixture_name, autouse, _params in fixtures:
            if autouse and fixture_name in stack_fixtures:
                return True, frozenset(stack_fixtures)

    return False, frozenset(stack_fixtures)


def _helper_symbol_needs_stack(
    candidates: Sequence[Path], symbol: str, repo_root: Path
) -> bool:
    """Check whether one imported helper symbol (or whole module on ``*``) uses the stack."""
    for candidate in candidates:
        try:
            tree = ast.parse(candidate.read_text(encoding="utf-8"), filename=str(candidate))
        except (OSError, UnicodeDecodeError, SyntaxError, ValueError):
            return True
        docstrings = _docstrings(tree)
        if symbol == "*":
            return _node_uses_stack(tree, docstrings, frozenset(), PYTHON_STACK_FIXTURES)
        for statement in tree.body:
            if (
                isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
                and statement.name == symbol
            ):
                return _node_uses_stack(
                    statement, docstrings, frozenset(), PYTHON_STACK_FIXTURES
                )
        # Re-exported or module-level binding: inspect conservatively.
        if _node_uses_stack(tree, docstrings, frozenset(), PYTHON_STACK_FIXTURES):
            return True
    return False


def _python_file_needs_stack(
    path: Path,
    repo_root: Path,
    stack_fixtures: frozenset[str],
    seen: set[Path],
) -> bool:
    resolved = path.resolve()
    if resolved in seen:
        return False
    seen.add(resolved)
    if not path.is_file():
        return True
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, UnicodeDecodeError, SyntaxError, ValueError):
        return True

    docstrings = _docstrings(tree)
    if _node_uses_stack(tree, docstrings, frozenset(), stack_fixtures):
        return True

    local_imports: list[tuple[int, str, tuple[str, ...]]] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs):
                if arg.arg in stack_fixtures:
                    return True
        elif isinstance(node, ast.Import):
            for alias in node.names:
                local_imports.append((0, alias.name, ()))
        elif isinstance(node, ast.ImportFrom):
            local_imports.append(
                (node.level, node.module or "", tuple(alias.name for alias in node.names))
            )

    for level, mod, names in local_imports:
        for helper in _resolve_local_python_modules(path, repo_root, level, mod, names):
            if _python_file_needs_stack(helper, repo_root, stack_fixtures, seen):
                return True
    return False


def _load_pytest_impact(repo_root: Path) -> ModuleType | None:
    impact_path = repo_root / "tools" / "e2e-ci-selection" / "pytest_impact.py"
    if not impact_path.is_file():
        return None
    module_name = f"curie_fix_pin_pytest_impact_{abs(hash(impact_path.resolve()))}"
    cached = sys.modules.get(module_name)
    if cached is not None:
        return cached
    spec = importlib.util.spec_from_file_location(module_name, impact_path)
    if spec is None or spec.loader is None:
        return None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except (OSError, ImportError, SyntaxError, ValueError, RuntimeError):
        sys.modules.pop(module_name, None)
        return None
    return module


def _python_stack_tier(module: str, repo_root: Path) -> str:
    """Return ``""``, ``"core"``, ``"storage"``, or ``"full"`` for a Python selector.

    Fails closed to ``"full"`` whenever the file is missing, unreadable,
    unparseable, or cannot be classified by ``pytest_impact.tiers_for``.
    """
    path = repo_root / module
    if not path.is_file():
        return "full"
    autouse_stack, stack_fixtures = _conftest_stack_fixtures(path, repo_root)
    if not autouse_stack and not _python_file_needs_stack(
        path, repo_root, stack_fixtures, set()
    ):
        return ""
    impact = _load_pytest_impact(repo_root)
    if impact is None:
        return "full"
    try:
        tiers = impact.tiers_for(repo_root, [module])
        tier_index = tiers.get(module)
    except (OSError, AttributeError, TypeError, ValueError, RuntimeError):
        return "full"
    if isinstance(tier_index, int) and 0 <= tier_index < len(STACK_TIER_NAMES):
        return STACK_TIER_NAMES[tier_index]
    return "full"


def _rust_stack_tier(module: str, repo_root: Path) -> str:
    path = repo_root / module
    if not path.is_file():
        return "full"
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return "full"
    if RUST_FULL_STACK.search(text):
        return "full"
    if RUST_CORE_STACK.search(text):
        return "core"
    return ""


def _chart_requirements(module: str, repo_root: Path) -> tuple[bool, str]:
    """Return ``(needs_kind, stack_tier)`` for a ``charts/curie/ci/*.sh`` selector."""
    if module in KIND_MODULES:
        return True, ""
    path = repo_root / module
    if not path.is_file():
        return False, "full"
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return False, "full"
    lines = text.splitlines()
    if any(CHART_PROVISION_HEADER.match(line) for line in lines[:20]) or CHART_KIND_CREATE.search(
        text
    ):
        return True, ""
    non_comment = "\n".join(line for line in lines if not line.lstrip().startswith("#"))
    if CHART_STACK_RUNTIME.search(non_comment):
        return False, "full"
    return False, ""


def _pin_requirements(
    body: str, *, repo_root: Path = REPO_ROOT
) -> tuple[dict[str, bool], str]:
    try:
        selector = _declaration(body).selector
    except ValueError:
        selector = None
    needed = selector is not None
    if selector is None:
        return (
            {
                "needed": False,
                "needs_stack": False,
                "needs_kind": False,
                "needs_factory_upgrade": False,
            },
            "",
        )

    module = selector.split("::", 1)[0]
    needs_factory_upgrade = module == FACTORY_UPGRADE_MODULE
    if module.startswith("charts/curie/ci/") and module.endswith(".sh"):
        needs_kind, stack_tier = _chart_requirements(module, repo_root)
    elif module in KIND_MODULES:
        needs_kind, stack_tier = True, ""
    elif module.startswith("cli/tests/") and module.endswith(".rs"):
        needs_kind, stack_tier = False, _rust_stack_tier(module, repo_root)
    elif module.endswith(".py"):
        needs_kind, stack_tier = False, _python_stack_tier(module, repo_root)
    else:
        needs_kind, stack_tier = False, "full"

    return (
        {
            "needed": needed,
            "needs_stack": bool(stack_tier),
            "needs_kind": needs_kind,
            "needs_factory_upgrade": needs_factory_upgrade,
        },
        stack_tier,
    )


def _report_needs_curie(event_path: Path, *, with_stack_tier: bool = False) -> int:
    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        print("Fix pin cargo guard error: GITHUB_OUTPUT is required", file=sys.stderr)
        return 1

    try:
        requirements, stack_tier = _pin_requirements(_body(_event(event_path)))
    except ValueError as error:
        print(f"Fix pin declaration error: {error}", file=sys.stderr)
        return 1

    lines = "".join(
        f"{key}={'true' if value else 'false'}\n" for key, value in requirements.items()
    )
    if with_stack_tier:
        lines += f"stack_tier={stack_tier}\n"
    try:
        with Path(output_path).open("a", encoding="utf-8") as stream:
            stream.write(lines)
    except OSError as error:
        print(f"Fix pin cargo guard error: could not write GITHUB_OUTPUT: {error}", file=sys.stderr)
        return 1
    sys.stdout.write(lines)
    return 0


def _closed_issues(body: str) -> list[int]:
    uncommented = COMMENT.sub("", body)
    numbers: list[int] = []
    for closure in CLOSING.finditer(uncommented):
        for reference in REFERENCE.finditer(closure.group("references")):
            number = int(reference.group("number"))
            if number not in numbers:
                numbers.append(number)
    return numbers


def _issue_record(repository: str | None, issue: int) -> IssueRecord:
    gh = shutil.which("gh")
    if gh is None:
        raise ValueError(f"gh is not on PATH, so the labels of issue #{issue} cannot be read")
    if repository is None:
        raise ValueError(
            f"no repository slug is available, so the labels of issue #{issue} cannot be read"
        )

    completed = subprocess.run(
        [
            gh,
            "api",
            f"repos/{repository}/issues/{issue}",
            "--jq",
            ISSUE_JQ,
        ],
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        detail = completed.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(f"could not read the labels of issue #{issue}: {detail}")

    try:
        payload = json.loads(completed.stdout.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"could not parse the labels of issue #{issue}: {error}") from error

    if not isinstance(payload, dict):
        raise ValueError(f"could not parse the labels of issue #{issue}: not an object")
    labels = payload.get("labels")
    if not isinstance(labels, list) or not all(isinstance(label, str) for label in labels):
        raise ValueError(f"could not parse the labels of issue #{issue}: not a list of names")
    body = payload.get("body")
    if body is None:
        body = ""
    if not isinstance(body, str):
        raise ValueError(f"could not parse the body of issue #{issue}: not a string")
    return IssueRecord(
        labels=[label for label in labels if isinstance(label, str)],
        body=body,
    )


def _closed_issue_records(event: dict[str, object], body: str) -> list[tuple[int, IssueRecord]]:
    issues = _closed_issues(body)
    if not issues:
        return []
    repository = _repository(event)
    return [(issue, _issue_record(repository, issue)) for issue in issues]


def _closed_bugs(event: dict[str, object], body: str) -> list[int]:
    return [
        issue for issue, record in _closed_issue_records(event, body) if BUG_LABEL in record.labels
    ]


def _print_verification_failure_guidance() -> None:
    print(
        "Fix pin verification failed. This failure is deterministic. Edit the "
        "PR body's `Fix pin:` declaration or add a changed test. Rerunning "
        "unchanged will not help.",
        file=sys.stderr,
    )


def _is_deterministic_pin_failure(stdout: bytes, stderr: bytes) -> bool:
    return b"UNPINNED" in stdout.splitlines() or any(
        marker in stderr
        for marker in (
            b"selector file was not changed by ",
            b"selected Rust test node was not changed by ",
        )
    )


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    if arguments.needs_curie:
        return _report_needs_curie(
            arguments.event, with_stack_tier=arguments.with_stack_tier
        )
    if not arguments.curie or not arguments.ref:
        print("Fix pin invocation error: --curie and --ref are required", file=sys.stderr)
        return 2

    try:
        event = _event(arguments.event)
        body = _body(event)
        declaration = _declaration(body)
    except ValueError as error:
        print(f"Fix pin declaration error: {error}", file=sys.stderr)
        return 1

    try:
        records = _closed_issue_records(event, body)
    except ValueError as error:
        print(f"Fix pin requirement error: {error}", file=sys.stderr)
        return 1

    if records:
        try:
            _effective_train(event)
        except ValueError as error:
            print(f"Pull request base error: {error}", file=sys.stderr)
            return 1

    if declaration.not_applicable is not None:
        print(f"SKIPPED: Fix pin declared not applicable: {declaration.not_applicable}")
        return 0

    if declaration.selector is None:
        try:
            bugs = _closed_bugs(event, body)
        except ValueError as error:
            print(f"Fix pin requirement error: {error}", file=sys.stderr)
            return 1
        if bugs:
            closed = ", ".join(f"#{issue}" for issue in bugs)
            print(
                f"Fix pin required: this pull request closes bug issue(s) {closed}. "
                "Add a `Fix pin: <selector>` line naming a test this pull request "
                "changed, or an explicit `Fix pin: n/a - <reason>` line.",
                file=sys.stderr,
            )
            return 1
        print("SKIPPED: no Fix pin declaration")
        return 0

    completed = subprocess.run(
        [arguments.curie, "dev", "verify-fix-pin", arguments.ref, declaration.selector],
        capture_output=True,
        check=False,
    )
    sys.stdout.buffer.write(completed.stdout)
    sys.stdout.buffer.flush()
    sys.stderr.buffer.write(completed.stderr)
    sys.stderr.buffer.flush()

    if completed.returncode != 0:
        if _is_deterministic_pin_failure(completed.stdout, completed.stderr):
            _print_verification_failure_guidance()
        return completed.returncode
    if b"PINNED" not in completed.stdout.splitlines():
        print("Fix pin verification error: verifier did not report PINNED", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
