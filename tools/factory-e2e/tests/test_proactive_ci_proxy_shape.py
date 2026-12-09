"""The proxy shape script must describe a config without ever echoing a value."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "proactive_ci_proxy_shape.py"
SENTINEL = "sk-sentinel-3f9a1c7e"


def run(text: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", str(SCRIPT)],
        input=text,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def shape(text: str) -> dict:
    result = run(text)
    assert result.returncode == 0, result.stdout
    assert result.stderr == ""
    return json.loads(result.stdout)


def test_a_config_becomes_its_key_structure_with_leaf_types():
    out = shape(
        f"request-retry: 3\nkeys:\n  - api-key: {SENTINEL}\n    weight: 1.5\n    enabled: true\n"
        "    tags: [a, b]\n    note:\n"
    )
    assert out["schema"] == 1
    assert out["parsed"] is True
    assert out["route_shape"] == {
        "request-retry": "int",
        "keys": [
            {
                "api-key": "str",
                "weight": "float",
                "enabled": "bool",
                "tags": ["str", "str"],
                "note": "NoneType",
            }
        ],
    }
    assert out["payload_rules_present"] is False
    assert out["max_tokens_rewrite"] is False
    assert (
        timedelta(0)
        <= datetime.now(UTC) - datetime.fromisoformat(out["generated_at"])
        < (timedelta(minutes=1))
    )
    assert SENTINEL not in json.dumps(out)


def test_the_payload_subtree_is_left_out_of_the_shape_and_flagged_when_non_empty():
    out = shape(f"a: 1\npayload:\n  override:\n    - key: {SENTINEL}\n")
    assert out["route_shape"] == {"a": "int"}
    assert out["payload_rules_present"] is True
    nested = shape("providers:\n  - name: x\n    payload:\n      default: [1]\n")
    assert nested["route_shape"] == {"providers": [{"name": "str"}]}
    assert nested["payload_rules_present"] is True


@pytest.mark.parametrize("empty", ["payload:\n", "payload: {}\n", "payload: []\n"])
def test_an_empty_payload_is_not_a_rule(empty):
    out = shape("a: 1\n" + empty)
    assert out["payload_rules_present"] is False
    assert out["route_shape"] == {"a": "int"}


@pytest.mark.parametrize(
    "text",
    [
        "max_tokens: 1\n",
        "max-tokens: 1\n",
        "MaxTokens: 1\n",
        "providers:\n  - max_tokens: 9\n",
        "payload:\n  override:\n    - max_tokens: 9\n",
        "max_output_tokens: 1\n",
        "providers:\n  - maxOutputTokens: 1\n",
        "max_completion_tokens: 1\n",
        "max-completion-tokens: 1\n",
    ],
)
def test_a_max_tokens_key_anywhere_is_flagged(text):
    assert shape(text)["max_tokens_rewrite"] is True


def test_a_similar_key_is_not_a_max_tokens_rewrite():
    assert shape("max_tokens_note: 1\nmaximum_tokens: 2\n")["max_tokens_rewrite"] is False


@pytest.mark.parametrize(
    ("text", "error"),
    [
        (f"key: [{SENTINEL}\n  bad: : {SENTINEL}\n", "ParserError"),
        (f"key: {SENTINEL}\n\t- tab: {SENTINEL}\n", None),
        (f"- {SENTINEL}\n", "TypeError"),
        (f"{SENTINEL}\n", "TypeError"),
        ("", "TypeError"),
        (f"a: !!python/object/apply:os.system [{SENTINEL}]\n", "ConstructorError"),
        (f'a: "{SENTINEL}\n', None),
    ],
)
def test_a_failure_prints_only_the_exception_class_and_never_a_value(text, error):
    result = run(text)
    assert result.returncode == 2
    assert SENTINEL not in result.stdout
    assert SENTINEL not in result.stderr
    assert result.stderr == ""
    out = json.loads(result.stdout)
    assert set(out) == {"schema", "generated_at", "parsed", "error"}
    assert out["parsed"] is False
    assert out["error"].isidentifier()
    if error:
        assert out["error"] == error


def test_invalid_utf8_on_stdin_fails_without_echoing_it():
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPT)],
        input=b"key: \xff" + SENTINEL.encode() + b"\n",
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 2
    assert SENTINEL.encode() not in result.stdout + result.stderr
    assert json.loads(result.stdout)["parsed"] is False


def test_the_script_writes_nothing_to_disk(tmp_path):
    before = sorted(tmp_path.rglob("*"))
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPT)],
        input=f"k: {SENTINEL}\n",
        capture_output=True,
        text=True,
        cwd=tmp_path,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0
    assert sorted(tmp_path.rglob("*")) == before


@pytest.mark.parametrize(
    "text",
    [
        f"{SENTINEL}:\n  weight: 1\n",
        f"clients:\n  {SENTINEL}:\n    weight: 1\n",
        f"clients:\n  - {SENTINEL}: 1\n    name: x\n  - other:\n      {SENTINEL}-2: [a]\n",
        f"payload:\n  {SENTINEL}: 1\nclients:\n  {SENTINEL}: 2\n",
        f"{SENTINEL}: 1\nmax_tokens: 5\n",
    ],
)
def test_a_credential_used_as_a_map_key_is_never_printed(text):
    result = run(text)
    assert result.returncode == 0
    assert SENTINEL not in result.stdout
    assert result.stderr == ""
    assert "sk-" not in result.stdout


def test_keys_that_are_not_plain_names_are_hidden_and_stay_distinct():
    out = shape(
        f"clients:\n  {SENTINEL}: 1\n  Other_Key: 2\n  name2: 3\n  7: 4\n  ok-name: 5\n"
        f"  {'a' * 41}: 6\n  {'a' * 40}: 7\n"
    )
    assert out["route_shape"]["clients"] == {
        "<key>": "int",
        "<key>#2": "int",
        "<key>#3": "int",
        "<key>#4": "int",
        "<key>#5": "int",
        "ok-name": "int",
        "a" * 40: "int",
    }
    assert out["max_tokens_rewrite"] is False
