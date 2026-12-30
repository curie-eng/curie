"""A console write must name the identity its cookie is live for.

Every browser tab shares the console session cookie, so a sign-in in one tab
swaps the credential under a form still open in another. The console sends the
identity it believes it acts as in ``X-Curie-Expected-Principal``; the API
refuses a write whose live cookie names someone else, before the route runs.
Real Postgres and Valkey through the conftest ``client``; nothing is faked.
"""

import uuid
from collections.abc import Iterator
from typing import Any
from urllib.parse import quote

import personal_enrollment_support as enrollment
import personal_execution_support as pe
import pytest
from curie_api.expected_principal import EXPECTED_PRINCIPAL_HEADER
from curie_api.main import create_app
from curie_api.routers.console import SESSION_COOKIE
from fastapi.testclient import TestClient

ORIGIN = "https://testserver"
CHANNEL = {"kind": "slack", "address": "C0EXAMPLE1"}


def _sign_in(client: Any, auth_headers: dict[str, str], subject: str) -> str:
    minted = client.post("/console/login-codes", json={"subject": subject}, headers=auth_headers)
    assert minted.status_code == 201, minted.text
    exchanged = client.post("/console/session", json={"code": minted.json()["code"]})
    assert exchanged.status_code == 200, exchanged.text
    token = client.cookies.get(SESSION_COOKIE)
    assert isinstance(token, str) and token
    client.cookies.clear()
    return token


def _browser(token: str, expected: str | None) -> dict[str, str]:
    """What a console tab sends: the cookie, its origin and the browser's fetch metadata."""
    headers = {
        "Cookie": f"{SESSION_COOKIE}={token}",
        "Origin": ORIGIN,
        "Sec-Fetch-Mode": "cors",
    }
    if expected is not None:
        headers[EXPECTED_PRINCIPAL_HEADER] = quote(expected, safe="")
    return headers


def _create(client: Any, headers: dict[str, str], name: str) -> Any:
    return client.post("/agents", json={"name": name, "channel": CHANNEL}, headers=headers)


def _agent_names(client: Any, auth_headers: dict[str, str]) -> set[str]:
    listed = client.get("/agents", headers=auth_headers)
    assert listed.status_code == 200, listed.text
    return {agent["name"] for agent in listed.json()}


def _assert_refused(response: Any, detail: str) -> None:
    assert response.status_code == 409, response.text
    assert response.json() == {"detail": detail}
    assert response.headers["Cache-Control"] == "no-store"


def test_a_mismatched_expected_principal_is_refused_and_writes_nothing(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    _sign_in(client, auth_headers, "U0EXAMPLEA")
    bob = _sign_in(client, auth_headers, "U0EXAMPLEB")

    response = _create(client, _browser(bob, "operator:U0EXAMPLEA"), "swapped-cookie-agent")

    _assert_refused(response, "expected_principal_mismatch")
    assert "swapped-cookie-agent" not in _agent_names(client, auth_headers)


def test_the_matching_expected_principal_writes(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    _sign_in(client, auth_headers, "U0EXAMPLEA")
    bob = _sign_in(client, auth_headers, "U0EXAMPLEB")

    response = _create(client, _browser(bob, "operator:U0EXAMPLEB"), "bobs-agent")

    assert response.status_code == 201, response.text
    assert "bobs-agent" in _agent_names(client, auth_headers)


def test_a_browser_write_without_the_header_is_refused_and_writes_nothing(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    token = _sign_in(client, auth_headers, "U0EXAMPLEA")

    response = _create(client, _browser(token, None), "headerless-agent")

    _assert_refused(response, "expected_principal_required")
    assert "headerless-agent" not in _agent_names(client, auth_headers)


def test_an_undecodable_header_is_refused(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    token = _sign_in(client, auth_headers, "U0EXAMPLEA")
    headers = _browser(token, None)
    headers[EXPECTED_PRINCIPAL_HEADER] = "operator:%FF"

    _assert_refused(_create(client, headers, "garbled-agent"), "expected_principal_mismatch")
    assert "garbled-agent" not in _agent_names(client, auth_headers)


def test_the_cli_owner_client_shape_still_writes_without_the_header(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # The Rust owner client sends a copied cookie and Origin, never Sec-Fetch-Mode.
    token = _sign_in(client, auth_headers, "U0EXAMPLEA")
    headers = {"Cookie": f"{SESSION_COOKIE}={token}", "Origin": ORIGIN}

    response = _create(client, headers, "cli-agent")

    assert response.status_code == 201, response.text
    assert "cli-agent" in _agent_names(client, auth_headers)


def test_a_foreign_origin_browser_write_gets_the_origin_refusal(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    token = _sign_in(client, auth_headers, "U0EXAMPLEA")
    headers = {**_browser(token, "operator:U0EXAMPLEB"), "Origin": "https://evil.example"}

    response = _create(client, headers, "foreign-agent")

    assert response.status_code == 403, response.text
    assert response.json()["detail"] == "console session origin rejected"
    assert "foreign-agent" not in _agent_names(client, auth_headers)


def test_the_platform_key_writes_without_cookie_or_header(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    response = _create(client, {**auth_headers, "Sec-Fetch-Mode": "cors"}, "keyed-agent")
    assert response.status_code == 201, response.text


def test_the_header_is_ignored_without_a_cookie(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    headers = {
        **auth_headers,
        "Sec-Fetch-Mode": "cors",
        EXPECTED_PRINCIPAL_HEADER: quote("operator:someone-else", safe=""),
    }
    response = _create(client, headers, "keyed-header-agent")
    assert response.status_code == 201, response.text


def test_a_dead_cookie_reaches_the_routes_own_refusal(client: Any, clean_db: None) -> None:
    headers = _browser("not-a-session", "operator:U0EXAMPLEA")
    response = _create(client, headers, "dead-cookie-agent")
    assert response.status_code == 401, response.text
    assert response.json()["detail"] == "missing or invalid API key"


def test_a_login_exchange_beside_another_live_cookie_is_not_refused(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    alice = _sign_in(client, auth_headers, "U0EXAMPLEA")
    minted = client.post(
        "/console/login-codes", json={"subject": "U0EXAMPLEB"}, headers=auth_headers
    )
    assert minted.status_code == 201, minted.text

    exchanged = client.post(
        "/console/session", json={"code": minted.json()["code"]}, headers=_browser(alice, None)
    )

    assert exchanged.status_code == 200, exchanged.text
    assert exchanged.json()["subject"] == "U0EXAMPLEB"
    client.cookies.clear()


def test_the_connect_confirm_form_is_not_refused(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # A server-rendered form cannot set the header; its credential is the proof cookie.
    alice = _sign_in(client, auth_headers, "U0EXAMPLEA")
    response = client.post(
        f"/identity/connect/{uuid.uuid4().hex}/confirm",
        headers={**_browser(alice, None), "Sec-Fetch-Mode": "navigate"},
    )
    assert response.status_code != 409, response.text


def test_logout_with_another_identity_keeps_the_session(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    alice = _sign_in(client, auth_headers, "U0EXAMPLEA")
    _assert_refused(
        client.post("/console/logout", headers=_browser(alice, "operator:U0EXAMPLEB")),
        "expected_principal_mismatch",
    )
    probe = client.get("/console/session", headers={"Cookie": f"{SESSION_COOKIE}={alice}"})
    assert probe.status_code == 200, probe.text


def test_a_non_ascii_operator_subject_round_trips_percent_encoded(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    subject = "Zoë Ñúñez 東京"
    token = _sign_in(client, auth_headers, subject)
    probe = client.get("/console/session", headers={"Cookie": f"{SESSION_COOKIE}={token}"})
    assert probe.status_code == 200, probe.text
    session = probe.json()
    expected = f"{session['kind']}:{session['subject']}"

    response = _create(client, _browser(token, expected), "non-ascii-agent")

    assert response.status_code == 201, response.text
    assert "non-ascii-agent" in _agent_names(client, auth_headers)


@pytest.fixture
def principal_stack(clean_db: None) -> Iterator[tuple[TestClient, enrollment.Owner]]:
    pe.cleanup_owned()
    try:
        with (
            enrollment.identity_provider() as idp,
            TestClient(create_app(), base_url=ORIGIN) as client,
        ):
            owner = enrollment.seed_owner(enrollment.seed_tenant(), issuer=idp.issuer)
            yield client, owner
    finally:
        pe.cleanup_owned()


def test_a_principal_session_uses_the_principal_form(
    principal_stack: tuple[TestClient, enrollment.Owner], auth_headers: dict[str, str]
) -> None:
    client, owner = principal_stack
    probe = client.get("/console/session", headers=owner.headers(origin=None))
    assert probe.status_code == 200, probe.text
    session = probe.json()
    expected = f"{session['kind']}:{session['subject']}"
    assert expected == f"principal:principal:{owner.principal_id}"

    def write(identity: str, name: str) -> Any:
        headers = {
            **owner.headers(),
            "Sec-Fetch-Mode": "cors",
            EXPECTED_PRINCIPAL_HEADER: quote(identity, safe=""),
        }
        return _create(client, headers, name)

    _assert_refused(
        write(f"operator:principal:{owner.principal_id}", "operator-form-agent"),
        "expected_principal_mismatch",
    )
    created = write(expected, "principal-form-agent")
    assert created.status_code == 201, created.text
    assert _agent_names(client, auth_headers) >= {"principal-form-agent"}
    assert "operator-form-agent" not in _agent_names(client, auth_headers)
