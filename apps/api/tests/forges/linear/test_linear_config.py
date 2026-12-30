"""A Linear tracker entry and binding are validated at load (#6111 AC 4).

A valid entry builds a binding-scoped tracker; an invalid one is refused with
a message naming the fix and never the key. Linear is a tracker only: it pairs
with every code host and is refused as one.
"""

from __future__ import annotations

import copy
import json
from typing import Any

import pytest
from curie_api.forges import types
from curie_api.forges.capabilities import mandatory_capabilities
from curie_api.forges.config import ForgesConfig
from curie_api.forges.connections import BindingTrackerConnection
from curie_api.forges.errors import InvalidPairing
from curie_api.forges.linear.connection import LinearTrackerConnection
from curie_api.forges.linear.tracker import LinearTracker
from curie_api.forges.registry import build_registry
from forge_fakes.linear import (
    BINDING_NAME,
    ORG_ID,
    TOKEN,
    TRACKER_NAME,
    LinearFake,
    fake_client,
    linear_document,
)
from pydantic import ValidationError

STARTER = "00000000-0000-4000-8000-000000000101"


def _document(**changes: Any) -> dict[str, Any]:
    document = linear_document(accounts=(STARTER,))
    for path, value in changes.items():
        node: Any = document
        *head, last = path.split("__")
        for key in head:
            node = node[int(key)] if key.isdigit() else node[key]
        if value is _DROP:
            del node[last]
        else:
            node[last] = value
    return document


_DROP = object()


def _refused(document: dict[str, Any], expected: str) -> str:
    with pytest.raises(ValidationError) as raised:
        ForgesConfig.model_validate(document)
    text = str(raised.value) + json.dumps(raised.value.errors(include_url=False), default=str)
    assert expected in text
    assert TOKEN not in text
    return text


def test_a_valid_linear_binding_builds_a_binding_scoped_tracker() -> None:
    registry = build_registry(ForgesConfig.model_validate(_document()))
    connection = registry.binding_tracker(TRACKER_NAME)
    assert isinstance(connection, LinearTrackerConnection)
    assert isinstance(connection, BindingTrackerConnection)
    tracker = connection.for_binding(fake_client(LinearFake()), registry.binding(BINDING_NAME))
    assert isinstance(tracker, LinearTracker)
    assert (tracker.kind, tracker.host) == (types.LINEAR, "linear.example")
    assert registry.config.tracker(TRACKER_NAME).workspace_url_key == "acme"
    assert TOKEN not in repr(connection) and TOKEN not in repr(registry.config)


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"bindings__0__tracker_scope_id": "acme"}, "the Linear workspace id"),
        (
            {"bindings__0__tracker_scope_id": ORG_ID.upper()},
            "the Linear workspace id",
        ),
        (
            {"bindings__0__start_authority": {"type": "group", "group_id": "starters"}},
            "a linear tracker has no groups",
        ),
        (
            {"bindings__0__start_authority": {"type": "write_check"}},
            "cannot check repository write access",
        ),
        ({"bindings__0__components": {"Mobile": "bot"}}, "has no component map"),
        ({"bindings__0__default_repo": _DROP}, "must name a default_repo"),
        ({"trackers__0__mention": "curie-factory"}, "is not a linear account"),
        ({"trackers__0__mention": _DROP}, "mention"),
        ({"trackers__0__workspace_url_key": _DROP}, "needs workspace_url_key"),
        ({"trackers__0__workspace_url_key": "acme/other"}, "needs workspace_url_key"),
        (
            {"trackers__0__credential": {"type": "static_token", "token": TOKEN, "username": "a"}},
            "takes no username",
        ),
        (
            {
                "trackers__0__credential": {
                    "type": "oauth_client_credentials",
                    "client_id": "x",
                    "client_secret": TOKEN,
                }
            },
            "cannot authenticate to linear",
        ),
        (
            {
                "trackers__0__credential": {
                    "type": "github_app",
                    "app_id": "51",
                    "private_key": TOKEN,
                }
            },
            "cannot authenticate to linear",
        ),
        ({"trackers__0__api_url": "http://api.linear.example/graphql"}, "must be an https URL"),
    ],
)
def test_an_invalid_linear_binding_is_refused_without_the_key(
    changes: dict[str, Any], expected: str
) -> None:
    _refused(_document(**changes), expected)


def test_a_workspace_url_key_on_another_tracker_kind_is_refused() -> None:
    document = _document()
    jira = copy.deepcopy(document["trackers"][0])
    jira.update(
        {
            "name": "acme-site",
            "kind": "jira_cloud",
            "host": "acme.atlassian.example",
            "api_url": "https://acme.atlassian.example",
            "mention": "712020:00000000-0000-4000-8000-0000000000b0",
            "credential": {"type": "static_token", "token": "x", "username": "bot@example.com"},
        }
    )
    document["trackers"].append(jira)
    _refused(document, "workspace_url_key is for a linear tracker only")
    del jira["workspace_url_key"]
    ForgesConfig.model_validate(document)


def test_two_linear_bindings_may_not_claim_one_workspace() -> None:
    document = _document()
    second = copy.deepcopy(document["bindings"][0])
    second["name"] = "acme-linear-two"
    document["bindings"].append(second)
    _refused(document, "claim the same tracker scope")


def test_a_linear_key_file_is_the_credential_source(tmp_path: Any) -> None:
    key = tmp_path / "linear-key"
    key.write_text(TOKEN + "\n")
    document = _document(trackers__0__credential={"type": "static_token", "token_file": str(key)})
    config = ForgesConfig.model_validate(document)
    assert config.tracker(TRACKER_NAME).credential.current_token() == TOKEN  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "code_host",
    [types.GITHUB, types.GITLAB, types.BITBUCKET_CLOUD, types.BITBUCKET_DC],
)
def test_linear_pairs_with_every_code_host(code_host: str) -> None:
    required = mandatory_capabilities(types.LINEAR, code_host)
    assert required.tracker <= {
        op for op, support in LinearTracker.capabilities.items() if support.value == "supported"
    }


def test_linear_is_refused_as_a_code_host() -> None:
    with pytest.raises(InvalidPairing, match="not a code host kind"):
        mandatory_capabilities(types.GITHUB, types.LINEAR)
    document = _document()
    document["code_hosts"][0]["kind"] = "linear"
    _refused(document, "code_hosts.0.kind")
