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
        f"request-retry: 3\nclaude-api-key:\n  - api-key: {SENTINEL}\n    base-url: https://x\n"
        "    models: [a, b]\n    prefix:\n    headers:\n      x-custom: v\n"
    )
    assert out["schema"] == 1
    assert out["parsed"] is True
    assert out["route_shape"] == {
        "request-retry": "int",
        "claude-api-key": [
            {
                "api-key": "str",
                "base-url": "str",
                "models": ["str", "str"],
                "prefix": "NoneType",
                "headers": {"<key>": "str"},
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
    out = shape(f"port: 1\npayload:\n  override:\n    - key: {SENTINEL}\n")
    assert out["route_shape"] == {"port": "int"}
    assert out["payload_rules_present"] is True
    nested = shape("openai-compatibility:\n  - name: x\n    payload:\n      default: [1]\n")
    assert nested["route_shape"] == {"openai-compatibility": [{"name": "str"}]}
    assert nested["payload_rules_present"] is True


@pytest.mark.parametrize("empty", ["payload:\n", "payload: {}\n", "payload: []\n"])
def test_an_empty_payload_is_not_a_rule(empty):
    out = shape("port: 1\n" + empty)
    assert out["payload_rules_present"] is False
    assert out["route_shape"] == {"port": "int"}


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


LETTERS_ONLY = "correcthorsebatterystaple"


@pytest.mark.parametrize(
    "key",
    ["sk-live-secret-token", "correct-horse-battery-staple", LETTERS_ONLY, "Other_Key"],
)
@pytest.mark.parametrize(
    "template",
    [
        "{key}:\n  weight: 1\n",
        "clients:\n  {key}:\n    weight: 1\n",
        "claude-api-key:\n  - {key}: 1\n    name: x\n",
        "headers:\n  {key}: v\nport: 1\n",
        "payload:\n  {key}: 1\nclients:\n  {key}: 2\n",
    ],
)
def test_a_lowercase_or_plain_looking_key_that_is_not_a_schema_name_is_hidden(template, key):
    result = run(template.format(key=key))
    assert result.returncode == 0
    assert key not in result.stdout
    assert result.stderr == ""


def test_the_reviewed_inputs_print_a_placeholder_instead_of_the_key():
    secret = shape("clients:\n  sk-live-secret-token:\n    weight: 1\n")
    assert secret["route_shape"] == {"<key>": {"<key>": {"<key>": "int"}}}
    phrase = shape("clients:\n  correct-horse-battery-staple:\n    weight: 1\n")
    assert phrase["route_shape"] == secret["route_shape"]


def test_schema_names_print_and_other_keys_stay_distinct_placeholders():
    out = shape(
        f"headers:\n  {SENTINEL}: 1\n  Other_Key: 2\n  {LETTERS_ONLY}: 3\n  7: 4\n"
        "  name: 5\n  port: 6\n"
    )
    assert out["route_shape"]["headers"] == {
        "<key>": "int",
        "<key>#2": "int",
        "<key>#3": "int",
        "<key>#4": "int",
        "name": "int",
        "port": "int",
    }
    assert out["max_tokens_rewrite"] is False


def test_the_preflight_accepts_the_script_output_for_a_real_layout(tmp_path):
    import proactive_ci_preflight

    result = run(
        "port: 8317\nrequest-retry: 3\napi-keys:\n  - client-one\n"
        "routing:\n  strategy: round-robin\n"
        "claude-api-key:\n  - api-key: x\n    base-url: https://x\n    models:\n      - name: m\n"
    )
    assert result.returncode == 0
    path = tmp_path / "shape.json"
    path.write_text(result.stdout)
    proxy = {"shape_ref": str(path), "baseline_shape_ref": str(path)}
    proactive_ci_preflight._proxy_shape({"proxy": proxy})
    out = json.loads(result.stdout)
    assert set(out) == {
        "schema",
        "generated_at",
        "parsed",
        "route_shape",
        "payload_rules_present",
        "max_tokens_rewrite",
    }
    assert out["route_shape"]["claude-api-key"][0]["models"] == [{"name": "str"}]
