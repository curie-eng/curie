"""Behavioral tests for `curie_api.github_app`.

Every test drives the module's real code paths. HTTP is answered by an in-process
`httpx.MockTransport`, never a network socket; time is frozen where an assertion
depends on the cache margin or the JWT clock.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from curie_api import github_app
from curie_api.config import Settings
from curie_api.github_app import (
    _JWT_BACKDATE_SECONDS,
    _JWT_LIFETIME_SECONDS,
    _REPOSITORY_CACHE_LIMIT,
    _TOKEN_REFRESH_MARGIN_SECONDS,
    GitHubAppError,
    GitHubAuth,
    GitHubCredentials,
    GitHubInstallationRefused,
    _CachedToken,
    _GitHubNotFound,
    credentials_for,
    credentials_for_auth,
    log_credential_path,
)
from curie_api.repo_full_name import InvalidRepoFullName

REPO = "octo/agent-bot"
OTHER = "octo/other-bot"
API = "https://api.github.test"

# Captured before any test patches `github_app.httpx.Client`: `github_app.httpx`
# is the same module object as this module's `httpx`, so a replacement client
# that called `httpx.Client(...)` would call itself.
_REAL_CLIENT = httpx.Client
_UNSET = object()


def _generate_key() -> str:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode()


_PRIVATE_KEY = _generate_key()


def serve(handler: Any) -> Any:
    """A replacement `httpx.Client` answering from `handler`."""

    return lambda *a, **kw: _REAL_CLIENT(transport=httpx.MockTransport(handler))


def make_auth(**over: Any) -> GitHubAuth:
    fields: dict[str, Any] = {
        "app_id": "1001",
        "private_key": _PRIVATE_KEY,
        "token": "",
        "api_url": API,
        "timeout_s": 7.5,
        "ca_bundle": "",
    }
    fields.update(over)
    return GitHubAuth(**fields)


def unique_auth(**over: Any) -> GitHubAuth:
    """An auth whose cache key cannot collide with another test's."""

    fields: dict[str, Any] = {"app_id": f"app-{uuid.uuid4().hex}"}
    fields.update(over)
    return make_auth(**fields)


def app_settings(**over: Any) -> Settings:
    values: dict[str, Any] = {
        "github_app_id": f"app-{uuid.uuid4().hex}",
        "github_app_private_key": _PRIVATE_KEY,
    }
    values.update(over)
    return Settings(**values)


def decode(token: str, key: str = _PRIVATE_KEY) -> dict[str, Any]:
    public = serialization.load_pem_private_key(key.encode(), password=None).public_key()
    return jwt.decode(
        token,
        public,
        algorithms=["RS256"],
        options={"verify_exp": False, "verify_iat": False, "verify_aud": False},
    )


class FakeClock:
    def __init__(self, now: float) -> None:
        self.now = now

    def time(self) -> float:
        return self.now


class FakeGitHub:
    """A scriptable GitHub: installation discovery, token minting and `/app`."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, Any]] = []
        self.installation_status = 200
        self.installation_body: Any = {"id": 4242}
        self.valid_installations: set[int] | None = None
        self.mint_status = 201
        self.mint_body: Any = _UNSET
        self.expires_at = "2999-01-01T00:00:00Z"
        self.app_status = 200
        self.app_body: Any = {"slug": "acme-app"}
        self.discoveries = 0
        self.mint_attempts = 0
        self.mints = 0

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        self.calls.append((request.method, str(request.url), body))
        path = request.url.path
        if path.endswith("/app"):
            if self.app_body is _UNSET:
                return httpx.Response(self.app_status, content=b"<html>not json")
            return httpx.Response(self.app_status, json=self.app_body)
        if path.endswith("/installation"):
            self.discoveries += 1
            if self.installation_body is _UNSET:
                return httpx.Response(self.installation_status, content=b"<html>not json")
            return httpx.Response(self.installation_status, json=self.installation_body)
        if path.endswith("/access_tokens"):
            self.mint_attempts += 1
            installation_id = int(path.strip("/").split("/")[-2])
            if (
                self.valid_installations is not None
                and installation_id not in self.valid_installations
            ):
                return httpx.Response(404, json={"message": "Not Found"})
            if self.mint_status != 201:
                return httpx.Response(self.mint_status, json={"message": "failure"})
            self.mints += 1
            payload = (
                self.mint_body
                if self.mint_body is not _UNSET
                else {
                    "token": f"ghs_{installation_id}_{self.mints}",
                    "expires_at": self.expires_at,
                }
            )
            return httpx.Response(201, json=payload)
        return httpx.Response(404, json={"message": "Not Found"})


@pytest.fixture
def gh(monkeypatch: pytest.MonkeyPatch) -> FakeGitHub:
    fake = FakeGitHub()
    monkeypatch.setattr("curie_api.github_app.httpx.Client", serve(fake.handle))
    return fake


def creds(auth: GitHubAuth | None = None) -> GitHubCredentials:
    return GitHubCredentials(auth=auth or make_auth())


def float_from_2999() -> float:
    return GitHubCredentials._expiry_seconds("2999-01-01T00:00:00Z")


# --------------------------------------------------------------------------- #
# GitHubAuth
# --------------------------------------------------------------------------- #
def test_from_settings_maps_every_field() -> None:
    settings = Settings(
        github_app_id="77",
        github_app_private_key="the-pem",
        github_token="ghp_pat",
        github_api_url="https://ghe.example/api/v3",
        github_app_timeout_seconds=3.5,
        code_host_ca_bundle="/etc/curie/ca.pem",
    )

    auth = GitHubAuth.from_settings(settings)

    assert auth.app_id == "77"
    assert auth.private_key == "the-pem"
    assert auth.token == "ghp_pat"
    assert auth.api_url == "https://ghe.example/api/v3"
    assert auth.timeout_s == 3.5
    assert auth.ca_bundle == "/etc/curie/ca.pem"


def test_auth_repr_hides_both_secrets() -> None:
    described = repr(make_auth(token="ghp_super_secret"))

    assert "ghp_super_secret" not in described
    assert _PRIVATE_KEY[:40] not in described
    assert "PRIVATE KEY" not in described
    assert "1001" in described


def test_credentials_for_auth_is_shared_for_equal_configuration() -> None:
    auth = unique_auth()

    first = credentials_for_auth(auth)
    assert credentials_for_auth(auth) is first
    assert credentials_for_auth(make_auth(app_id=auth.app_id)) is first


def test_credentials_for_auth_keys_on_every_field() -> None:
    base = unique_auth()
    first = credentials_for_auth(base)

    assert credentials_for_auth(make_auth(app_id=base.app_id, token="ghp_x")) is not first
    assert (
        credentials_for_auth(make_auth(app_id=base.app_id, api_url="https://other.test"))
        is not first
    )
    assert credentials_for_auth(make_auth(app_id=base.app_id, timeout_s=1.0)) is not first
    assert credentials_for_auth(make_auth(app_id=base.app_id, ca_bundle="/ca.pem")) is not first
    assert credentials_for_auth(unique_auth()) is not first
    rotated = _generate_key()
    assert credentials_for_auth(make_auth(app_id=base.app_id, private_key=rotated)) is not first


def test_credentials_for_settings_maps_the_install_settings() -> None:
    settings = app_settings(github_token="ghp_from_settings")

    first = credentials_for(settings)
    assert isinstance(first, GitHubCredentials)
    assert first.auth == GitHubAuth.from_settings(settings)
    assert first.auth.token == "ghp_from_settings"
    assert credentials_for(settings) is first
    assert credentials_for(app_settings(github_token="ghp_other")) is not first


# --------------------------------------------------------------------------- #
# Credential selection
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("app_id", "private_key", "expected"),
    [
        ("1", "pem", True),
        ("", "pem", False),
        ("1", "", False),
        ("", "", False),
    ],
)
def test_app_configured_requires_both_halves(app_id: str, private_key: str, expected: bool) -> None:
    resolver = creds(make_auth(app_id=app_id, private_key=private_key))
    assert resolver.app_configured is expected


@pytest.mark.parametrize(
    ("over", "expected"),
    [
        ({"app_id": "987", "token": "ghp_x"}, "github app (app_id=987)"),
        ({"app_id": "", "private_key": "", "token": "ghp_x"}, "personal access token"),
        ({"app_id": "", "private_key": "", "token": ""}, "none (public repositories only)"),
    ],
)
def test_describe_names_the_path_in_use(over: dict[str, Any], expected: str) -> None:
    assert creds(make_auth(**over)).describe() == expected


@pytest.mark.parametrize(
    ("over", "expected"),
    [
        ({"app_id": "1", "private_key": ""}, "private key is EMPTY"),
        ({"app_id": "", "private_key": "pem"}, "github_app_id is empty"),
        ({"app_id": "1", "private_key": "pem"}, None),
        ({"app_id": "", "private_key": ""}, None),
        ({"app_id": "", "private_key": "", "token": "ghp_x"}, None),
    ],
)
def test_half_configured_reports_only_partial_app_setup(
    over: dict[str, Any], expected: str | None
) -> None:
    warning = creds(make_auth(**over)).half_configured()

    if expected is None:
        assert warning is None
    else:
        assert warning is not None
        assert expected in warning


def test_half_configured_id_only_names_the_id_and_default_secret_shape() -> None:
    warning = creds(make_auth(app_id="1234567", private_key="")).half_configured()

    assert warning is not None
    assert "1234567" in warning
    assert "private key is EMPTY" in warning
    assert "BYO Secret" in warning


# --------------------------------------------------------------------------- #
# log_credential_path
# --------------------------------------------------------------------------- #
def test_log_credential_path_logs_the_described_path(caplog: pytest.LogCaptureFixture) -> None:
    settings = app_settings(github_token="ghp_x")

    with caplog.at_level(logging.INFO, logger="curie_api.github_app"):
        log_credential_path(settings)

    messages = [r.getMessage() for r in caplog.records]
    assert "github credential path: github app (app_id=" + settings.github_app_id + ")" in messages
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


def test_log_credential_path_warns_on_a_half_configured_app(
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = Settings(github_app_id="7654321", github_app_private_key="", github_token="ghp_x")

    with caplog.at_level(logging.INFO, logger="curie_api.github_app"):
        log_credential_path(settings)

    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1
    assert "github app is half-configured" in warnings[0].getMessage()
    assert "7654321" in warnings[0].getMessage()
    assert "private key is EMPTY" in warnings[0].getMessage()
    # The INFO line still reports what will actually be used.
    assert "github credential path: personal access token" in [
        r.getMessage() for r in caplog.records if r.levelno == logging.INFO
    ]


def test_log_credential_path_warns_when_only_the_key_is_set(
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = Settings(github_app_id="", github_app_private_key="pem", github_token="")

    with caplog.at_level(logging.INFO, logger="curie_api.github_app"):
        log_credential_path(settings)

    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1
    assert warnings[0].getMessage() == (
        "github app is half-configured: a GitHub App private key is set but "
        "github_app_id is empty, so the App is not in use."
    )
    assert (
        "none (public repositories only)"
        in [r.getMessage() for r in caplog.records if r.levelno == logging.INFO][0]
    )


def test_log_credential_path_never_logs_a_secret(caplog: pytest.LogCaptureFixture) -> None:
    settings = app_settings(github_token="ghp_supersecret")

    with caplog.at_level(logging.DEBUG, logger="curie_api.github_app"):
        log_credential_path(settings)

    text = " ".join(r.getMessage() for r in caplog.records)
    assert "PRIVATE KEY" not in text
    assert "ghp_supersecret" not in text
    assert _PRIVATE_KEY[:40] not in text


# --------------------------------------------------------------------------- #
# token_for: selection, validation, scoping and caching
# --------------------------------------------------------------------------- #
def test_token_for_rejects_an_invalid_repo_before_any_http(
    gh: FakeGitHub,
) -> None:
    resolver = creds()

    with pytest.raises(GitHubAppError) as raised:
        resolver.token_for("octo/../escape?token=x")

    assert str(raised.value) == "repo_full_name must be exactly one GitHub owner/name pair"
    assert isinstance(raised.value.__cause__, InvalidRepoFullName)
    assert gh.calls == []


def test_token_for_uses_the_pat_when_no_app_is_configured(gh: FakeGitHub) -> None:
    resolver = creds(make_auth(app_id="", private_key="", token="ghp_the_pat"))

    assert resolver.token_for(REPO) == "ghp_the_pat"
    assert gh.calls == []


def test_token_for_returns_empty_for_a_public_repo_with_no_credential() -> None:
    resolver = creds(make_auth(app_id="", private_key="", token=""))

    assert resolver.token_for(REPO) == ""


def test_token_for_prefers_the_app_over_a_configured_pat(gh: FakeGitHub) -> None:
    resolver = creds(make_auth(token="ghp_the_pat"))

    assert resolver.token_for(REPO) == "ghs_4242_1"
    assert gh.calls[0] == ("GET", f"{API}/repos/{REPO}/installation", None)
    assert gh.calls[1] == (
        "POST",
        f"{API}/app/installations/4242/access_tokens",
        {"repositories": ["agent-bot"]},
    )


def test_token_for_preserves_a_valid_repo_spelling(gh: FakeGitHub) -> None:
    repo = "Octo-Corp/repo.name_with-parts"

    assert creds().token_for(repo) == "ghs_4242_1"

    assert gh.calls[0][1] == f"{API}/repos/{repo}/installation"
    assert gh.calls[1][2] == {"repositories": ["repo.name_with-parts"]}


def test_token_for_caches_the_token_per_repository(gh: FakeGitHub) -> None:
    resolver = creds()

    assert resolver.token_for(REPO) == "ghs_4242_1"
    assert resolver.token_for(REPO) == "ghs_4242_1"

    assert gh.mints == 1
    assert gh.discoveries == 1


def test_token_for_does_not_share_a_token_between_repositories(gh: FakeGitHub) -> None:
    resolver = creds()

    first = resolver.token_for(REPO)
    second = resolver.token_for(OTHER)

    assert first != second
    assert gh.mints == 2


def test_token_for_reuses_a_token_outside_the_refresh_margin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(1_000_000.0)
    monkeypatch.setattr(github_app, "time", clock)
    resolver = creds()
    mints: list[str] = []

    def mint(repo: str) -> tuple[str, float]:
        mints.append(repo)
        return f"tok-{len(mints)}", clock.now + 1000

    monkeypatch.setattr(resolver, "_mint_installation_token", mint)

    assert resolver.token_for(REPO) == "tok-1"
    clock.now += 1000 - _TOKEN_REFRESH_MARGIN_SECONDS - 1
    assert resolver.token_for(REPO) == "tok-1"
    assert len(mints) == 1


def test_token_for_remints_at_the_exact_refresh_margin_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(1_000_000.0)
    monkeypatch.setattr(github_app, "time", clock)
    resolver = creds()
    mints: list[str] = []

    def mint(repo: str) -> tuple[str, float]:
        mints.append(repo)
        return f"tok-{len(mints)}", clock.now + 1000

    monkeypatch.setattr(resolver, "_mint_installation_token", mint)

    assert resolver.token_for(REPO) == "tok-1"
    clock.now += 1000 - _TOKEN_REFRESH_MARGIN_SECONDS
    assert resolver.token_for(REPO) == "tok-2"
    assert len(mints) == 2


def test_token_for_moves_a_hit_to_the_end_of_the_lru(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(1_000_000.0)
    monkeypatch.setattr(github_app, "time", clock)
    resolver = creds()
    counter = {"n": 0}

    def mint(repo: str) -> tuple[str, float]:
        counter["n"] += 1
        return f"tok-{counter['n']}", clock.now + 10_000

    monkeypatch.setattr(resolver, "_mint_installation_token", mint)

    resolver.token_for(REPO)
    resolver.token_for(OTHER)
    assert list(resolver._tokens) == [REPO, OTHER]

    assert resolver.token_for(REPO) == "tok-1"
    assert list(resolver._tokens) == [OTHER, REPO]


def test_token_for_uses_a_token_populated_while_waiting_for_the_mint_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The double-check under the lock must prefer the winner's token."""
    resolver = creds()

    class PopulatingLock:
        def __enter__(self) -> PopulatingLock:
            resolver._tokens[REPO] = _CachedToken("from_winner", time.time() + 3600)
            return self

        def __exit__(self, *exc: Any) -> bool:
            return False

    monkeypatch.setattr(resolver, "_mint_lock_for", lambda repo: PopulatingLock())

    def must_not_mint(repo: str) -> tuple[str, float]:
        raise AssertionError("a token that appeared under the lock must be used")

    monkeypatch.setattr(resolver, "_mint_installation_token", must_not_mint)

    assert resolver.token_for(REPO) == "from_winner"


def test_token_cache_is_bounded_and_evicts_the_oldest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(1_000_000.0)
    monkeypatch.setattr(github_app, "time", clock)
    resolver = creds()

    def mint(repo: str) -> tuple[str, float]:
        return f"token-{repo}", clock.now + 10_000

    monkeypatch.setattr(resolver, "_mint_installation_token", mint)

    for index in range(_REPOSITORY_CACHE_LIMIT + 3):
        resolver.token_for(f"acme-corp/repo-{index}")

    assert len(resolver._tokens) == _REPOSITORY_CACHE_LIMIT
    assert "acme-corp/repo-0" not in resolver._tokens
    assert "acme-corp/repo-1" not in resolver._tokens
    assert "acme-corp/repo-2" not in resolver._tokens
    assert f"acme-corp/repo-{_REPOSITORY_CACHE_LIMIT + 2}" in resolver._tokens


@pytest.mark.parametrize(
    ("cached", "now", "expected"),
    [
        (_CachedToken("tok", 1000.0), 699.999, True),
        (_CachedToken("tok", 1000.0), 700.0, False),
        (_CachedToken("tok", 1000.0), 999.0, False),
        (_CachedToken("", 10**12), 0.0, False),
    ],
)
def test_cached_token_usable_respects_the_margin_and_requires_a_token(
    cached: _CachedToken, now: float, expected: bool
) -> None:
    assert cached.usable(now) is expected


# --------------------------------------------------------------------------- #
# fresh_installation_token and token_for_verified_installation
# --------------------------------------------------------------------------- #
def test_fresh_installation_token_requires_a_configured_app() -> None:
    resolver = creds(make_auth(app_id="", private_key=""))

    with pytest.raises(GitHubInstallationRefused) as raised:
        resolver.fresh_installation_token(REPO)

    assert type(raised.value) is GitHubInstallationRefused
    assert str(raised.value) == "review feedback requires a configured GitHub App"


def test_fresh_installation_token_rejects_an_invalid_repo() -> None:
    with pytest.raises(InvalidRepoFullName, match="exactly one GitHub owner/name pair"):
        creds().fresh_installation_token("octo/../escape?token=x")


def test_fresh_installation_token_discovers_and_mints_for_the_exact_installation(
    gh: FakeGitHub,
) -> None:
    resolver = creds()

    installation_id, token = resolver.fresh_installation_token(REPO, 4242)

    assert (installation_id, token) == (4242, "ghs_4242_1")
    assert gh.calls == [
        ("GET", f"{API}/repos/{REPO}/installation", None),
        (
            "POST",
            f"{API}/app/installations/4242/access_tokens",
            {"repositories": ["agent-bot"]},
        ),
    ]
    assert resolver._installations[REPO] == 4242
    assert resolver._tokens[REPO].token == "ghs_4242_1"


def test_fresh_installation_token_preserves_a_valid_repo_spelling(gh: FakeGitHub) -> None:
    repo = "Octo-Corp/repo.name_with-parts"

    assert creds().fresh_installation_token(repo) == (4242, "ghs_4242_1")

    assert gh.calls[0][1] == f"{API}/repos/{repo}/installation"
    assert gh.calls[1][2] == {"repositories": ["repo.name_with-parts"]}


@pytest.mark.parametrize("status", [302, 400, 402, 410, 418, 451])
def test_fresh_installation_token_refuses_deterministic_4xx(gh: FakeGitHub, status: int) -> None:
    gh.installation_status = status

    with pytest.raises(GitHubInstallationRefused) as raised:
        creds().fresh_installation_token(REPO)

    assert type(raised.value) is GitHubInstallationRefused
    assert str(raised.value) == "current review installation was refused"
    assert gh.mint_attempts == 0


@pytest.mark.parametrize("status", [401, 403, 404, 429, 500, 503])
def test_fresh_installation_token_reports_indeterminate_status(gh: FakeGitHub, status: int) -> None:
    gh.installation_status = status

    with pytest.raises(GitHubAppError) as raised:
        creds().fresh_installation_token(REPO)

    assert type(raised.value) is GitHubAppError
    assert str(raised.value) == "current review installation could not be verified"
    assert gh.mint_attempts == 0


def test_fresh_installation_token_wraps_transport_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow")

    monkeypatch.setattr("curie_api.github_app.httpx.Client", serve(boom))

    with pytest.raises(GitHubAppError) as raised:
        creds().fresh_installation_token(REPO)

    assert type(raised.value) is GitHubAppError
    assert str(raised.value) == "current review installation could not be verified"
    assert raised.value.__cause__ is None


def test_fresh_installation_token_wraps_an_unreadable_body(gh: FakeGitHub) -> None:
    gh.installation_body = _UNSET

    with pytest.raises(GitHubAppError) as raised:
        creds().fresh_installation_token(REPO)

    assert type(raised.value) is GitHubAppError
    assert str(raised.value) == "current review installation could not be verified"


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"id": None},
        {"id": "4242"},
        {"id": True},
        {"id": 0},
        {"id": -7},
        {"id": 1.0},
        [{"id": 4242}],
    ],
)
def test_fresh_installation_token_refuses_a_non_positive_or_wrong_typed_id(
    gh: FakeGitHub, payload: Any
) -> None:
    gh.installation_body = payload

    with pytest.raises(GitHubInstallationRefused) as raised:
        creds().fresh_installation_token(REPO)

    assert type(raised.value) is GitHubInstallationRefused
    assert str(raised.value) == "review installation differs from the current App installation"
    assert gh.mint_attempts == 0


def test_fresh_installation_token_refuses_a_different_expected_installation(
    gh: FakeGitHub,
) -> None:
    with pytest.raises(GitHubInstallationRefused) as raised:
        creds().fresh_installation_token(REPO, 9999)

    assert str(raised.value) == "review installation differs from the current App installation"
    assert gh.mint_attempts == 0


def test_fresh_installation_token_evicts_a_token_for_a_different_installation(
    gh: FakeGitHub,
) -> None:
    resolver = creds()
    resolver._tokens[REPO] = _CachedToken("old_installation_token", time.time() + 10_000)
    resolver._installations[REPO] = 1111

    assert resolver.fresh_installation_token(REPO, 4242) == (4242, "ghs_4242_1")

    assert gh.mints == 1
    assert resolver._tokens[REPO].token == "ghs_4242_1"
    assert resolver._installations[REPO] == 4242


def test_fresh_installation_token_reuses_a_token_for_the_same_installation(
    gh: FakeGitHub,
) -> None:
    resolver = creds()
    resolver._tokens[REPO] = _CachedToken("still_valid", time.time() + 10_000)
    resolver._installations[REPO] = 4242
    resolver._tokens[OTHER] = _CachedToken("other", time.time() + 10_000)

    assert resolver.fresh_installation_token(REPO, 4242) == (4242, "still_valid")

    assert gh.mints == 0
    assert list(resolver._tokens) == [OTHER, REPO], "a hit must refresh the LRU position"


def test_fresh_installation_token_remints_an_expired_same_installation_token(
    gh: FakeGitHub,
) -> None:
    resolver = creds()
    resolver._tokens[REPO] = _CachedToken("expired", time.time() - 1)
    resolver._installations[REPO] = 4242

    assert resolver.fresh_installation_token(REPO, 4242) == (4242, "ghs_4242_1")
    assert gh.mints == 1


def test_fresh_installation_token_bounds_both_caches(gh: FakeGitHub) -> None:
    resolver = creds()

    for index in range(_REPOSITORY_CACHE_LIMIT + 2):
        resolver.fresh_installation_token(f"acme-corp/repo-{index}")

    assert len(resolver._installations) == _REPOSITORY_CACHE_LIMIT
    assert len(resolver._tokens) == _REPOSITORY_CACHE_LIMIT
    assert "acme-corp/repo-0" not in resolver._installations
    assert "acme-corp/repo-0" not in resolver._tokens
    assert "acme-corp/repo-1" not in resolver._installations
    assert "acme-corp/repo-1" not in resolver._tokens


def test_fresh_installation_token_sends_app_jwt_and_does_not_follow_redirects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    instances: list[Any] = []

    def factory(**kwargs: Any) -> Any:
        class Client:
            def __init__(self) -> None:
                self.kwargs = kwargs
                self.closed = False

            def __enter__(self) -> Client:
                return self

            def __exit__(self, *exc: Any) -> bool:
                self.closed = True
                return False

            def get(self, url: str, headers: Any = None, follow_redirects: Any = None) -> Any:
                self.get_args = (url, headers, follow_redirects)
                return httpx.Response(200, json={"id": 4242})

            def request(self, method: str, url: str, json: Any = None, headers: Any = None) -> Any:
                self.request_args = (method, url, json, headers)
                return httpx.Response(
                    201, json={"token": "tok", "expires_at": "2999-01-01T00:00:00Z"}
                )

        instance = Client()
        instances.append(instance)
        return instance

    monkeypatch.setattr("curie_api.github_app.httpx.Client", factory)
    monkeypatch.setattr("curie_api.github_app.verify_for_bundle", lambda bundle: ("verify", bundle))

    auth = make_auth(ca_bundle="/ca.pem")
    assert GitHubCredentials(auth=auth).fresh_installation_token(REPO) == (4242, "tok")

    discovery, mint = instances
    assert discovery.kwargs == {"timeout": 7.5, "verify": ("verify", "/ca.pem")}
    assert discovery.get_args[0] == f"{API}/repos/{REPO}/installation"
    assert discovery.get_args[1]["Accept"] == "application/vnd.github+json"
    assert discovery.get_args[1]["X-GitHub-Api-Version"] == "2022-11-28"
    assert discovery.get_args[1]["Authorization"].startswith("Bearer ")
    assert discovery.get_args[2] is False, "an App JWT must not follow a redirect"
    assert discovery.closed is True
    assert mint.request_args[0] == "POST"
    assert mint.request_args[2] == {"repositories": ["agent-bot"]}
    assert mint.closed is True


def test_token_for_verified_installation_passes_the_expected_id_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = creds()
    seen: list[tuple[str, int | None]] = []

    def fresh(repo: str, expected: int | None = None) -> tuple[int, str]:
        seen.append((repo, expected))
        return (7, "verified-token")

    monkeypatch.setattr(resolver, "fresh_installation_token", fresh)

    assert resolver.token_for_verified_installation(REPO, 7) == "verified-token"
    assert seen == [(REPO, 7)]


def test_token_for_verified_installation_propagates_a_refusal(gh: FakeGitHub) -> None:
    with pytest.raises(GitHubInstallationRefused):
        creds().token_for_verified_installation(REPO, 9999)


# --------------------------------------------------------------------------- #
# app_slug
# --------------------------------------------------------------------------- #
def test_app_slug_requires_a_configured_app() -> None:
    with pytest.raises(GitHubAppError) as raised:
        creds(make_auth(app_id="", private_key="")).app_slug()

    assert type(raised.value) is GitHubAppError
    assert str(raised.value) == "no GitHub App is configured"


def test_app_slug_is_read_once_and_cached(gh: FakeGitHub) -> None:
    resolver = creds()

    assert resolver.app_slug() == "acme-app"
    assert resolver.app_slug() == "acme-app"

    app_calls = [call for call in gh.calls if call[1] == f"{API}/app"]
    assert len(app_calls) == 1
    assert app_calls[0][0] == "GET"


def test_app_slug_strips_a_trailing_api_url_slash(gh: FakeGitHub) -> None:
    resolver = creds(make_auth(api_url="https://ghe.example/api/v3/"))

    assert resolver.app_slug() == "acme-app"
    assert gh.calls == [("GET", "https://ghe.example/api/v3/app", None)]


def test_app_slug_reports_an_unreadable_body_and_does_not_cache_failure(
    gh: FakeGitHub,
) -> None:
    resolver = creds()
    gh.app_body = _UNSET

    with pytest.raises(GitHubAppError) as raised:
        resolver.app_slug()

    assert str(raised.value) == f"GitHub returned an unreadable body for {API}/app"
    assert resolver._app_slug is None

    gh.app_body = {"slug": "recovered-app"}
    assert resolver.app_slug() == "recovered-app"
    assert len([call for call in gh.calls if call[1] == f"{API}/app"]) == 2


@pytest.mark.parametrize(
    "payload", [{}, {"slug": None}, {"slug": 7}, {"slug": ""}, {"slug": "   "}]
)
def test_app_slug_reports_a_missing_slug(gh: FakeGitHub, payload: Any) -> None:
    resolver = creds()
    gh.app_body = payload

    with pytest.raises(GitHubAppError) as raised:
        resolver.app_slug()

    assert str(raised.value) == f"GitHub reported no App slug at {API}/app"
    assert resolver._app_slug is None


def test_app_slug_propagates_a_signing_error(gh: FakeGitHub) -> None:
    resolver = creds(make_auth(private_key="not-a-pem"))

    with pytest.raises(GitHubAppError, match="full PEM private key"):
        resolver.app_slug()


# --------------------------------------------------------------------------- #
# Locks, installation discovery and JWT
# --------------------------------------------------------------------------- #
def test_mint_lock_is_per_repository_and_not_held() -> None:
    resolver = creds()

    first = resolver._mint_lock_for(REPO)
    assert resolver._mint_lock_for(REPO) is first
    assert resolver._mint_lock_for(OTHER) is not first
    assert set(resolver._mint_locks) == {REPO, OTHER}

    lock = resolver._mint_lock_for(REPO)
    assert lock.acquire(blocking=False) is True
    lock.release()


def test_installation_id_returns_a_cached_id_with_the_cached_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = creds()
    resolver._installations[REPO] = 11
    resolver._installations[OTHER] = 22
    discoveries: list[str] = []
    monkeypatch.setattr(
        resolver, "_discover_installation_id", lambda repo: discoveries.append(repo) or 99
    )

    assert resolver._installation_id(REPO) == (11, True)
    assert discoveries == []
    assert list(resolver._installations) == [OTHER, REPO], "a cache hit refreshes the LRU"

    assert resolver._installation_id("acme-corp/fresh") == (99, False)
    assert discoveries == ["acme-corp/fresh"]


@pytest.mark.parametrize("payload", [{}, {"id": None}, {"id": "4242"}, {"id": 1.5}])
def test_discover_installation_id_requires_an_integer(gh: FakeGitHub, payload: Any) -> None:
    gh.installation_body = payload

    with pytest.raises(GitHubAppError) as raised:
        creds()._discover_installation_id(REPO)

    assert str(raised.value) == f"GitHub did not report an installation id for {REPO!r}"


def test_discover_installation_id_caches_and_bounds_the_lru(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = creds()

    def get(url: str) -> dict[str, Any]:
        return {"id": len(resolver._installations) + 1_000}

    monkeypatch.setattr(resolver, "_get", get)

    for index in range(_REPOSITORY_CACHE_LIMIT + 1):
        resolver._discover_installation_id(f"acme-corp/repo-{index}")

    assert len(resolver._installations) == _REPOSITORY_CACHE_LIMIT
    assert "acme-corp/repo-0" not in resolver._installations
    assert f"acme-corp/repo-{_REPOSITORY_CACHE_LIMIT}" in resolver._installations


def test_the_app_jwt_claims_are_backdated_within_githubs_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(1_700_000_000.0)
    monkeypatch.setattr(github_app, "time", clock)
    resolver = creds(make_auth(app_id="555"))

    claims = decode(resolver._app_jwt())

    assert claims["iss"] == "555"
    assert claims["iat"] == 1_700_000_000 - _JWT_BACKDATE_SECONDS
    assert claims["exp"] == 1_700_000_000 + _JWT_LIFETIME_SECONDS
    assert claims["exp"] - claims["iat"] <= 600


def test_a_malformed_private_key_names_the_failure_type() -> None:
    resolver = creds(make_auth(private_key="not-a-pem"))

    with pytest.raises(GitHubAppError) as raised:
        resolver._app_jwt()

    message = str(raised.value)
    assert "could not sign a GitHub App JWT" in message
    assert "github_app_private_key" in message
    assert "full PEM private key" in message
    assert type(raised.value.__cause__).__name__ in message


# --------------------------------------------------------------------------- #
# Installation minting and reinstall recovery
# --------------------------------------------------------------------------- #
def test_mint_installation_token_reports_a_fresh_404_without_blaming_the_cache(
    gh: FakeGitHub,
) -> None:
    gh.valid_installations = set()

    with pytest.raises(GitHubAppError) as raised:
        creds()._mint_installation_token(REPO)

    message = str(raised.value)
    assert type(raised.value) is GitHubAppError
    assert REPO in message
    assert "installation 4242" in message
    assert "Discovery resolved that installation just now and nothing was cached" in message
    assert "Check the App's repository access and permissions" in message
    assert "stale" not in message
    assert "not installed on that repository" not in message
    assert gh.discoveries == 1
    assert gh.mint_attempts == 1, "a freshly discovered id must not be re-discovered"


def test_mint_installation_token_recovers_from_a_retired_cached_id(
    gh: FakeGitHub,
) -> None:
    resolver = creds()
    resolver._installations[REPO] = 1111
    gh.installation_body = {"id": 4242}
    gh.valid_installations = {4242}

    assert resolver._mint_installation_token(REPO) == ("ghs_4242_1", float_from_2999())

    assert gh.mint_attempts == 2, "the retired id 404s, then the rediscovered one mints"
    assert gh.discoveries == 1
    assert resolver._installations[REPO] == 4242


def test_mint_installation_token_reports_a_stale_cached_id_that_still_fails(
    gh: FakeGitHub,
) -> None:
    resolver = creds()
    resolver._installations[REPO] = 1111
    gh.installation_body = {"id": 4242}
    gh.valid_installations = set()

    with pytest.raises(GitHubAppError) as raised:
        resolver._mint_installation_token(REPO)

    message = str(raised.value)
    assert type(raised.value) is GitHubAppError
    assert "4242" in message, "the re-discovered id is the one to inspect"
    assert (
        "The previously cached installation was stale, so it was evicted and re-discovered"
        in message
    )
    assert "not installed on that repository" not in message
    assert "install it" not in message
    assert gh.mint_attempts == 2, "one retry, never a loop"
    assert gh.discoveries == 1


def test_mint_installation_token_reuses_the_cached_installation(
    gh: FakeGitHub,
) -> None:
    resolver = creds()

    resolver._mint_installation_token(REPO)
    resolver._mint_installation_token(REPO)

    assert gh.discoveries == 1
    assert gh.mints == 2


def test_mint_for_installation_scopes_the_token_to_one_repository(gh: FakeGitHub) -> None:
    token, expiry = creds()._mint_for_installation("Acme-Corp/repo.name_with-parts", 77)

    assert token == "ghs_77_1"
    assert expiry == float_from_2999()
    assert gh.calls == [
        (
            "POST",
            f"{API}/app/installations/77/access_tokens",
            {"repositories": ["repo.name_with-parts"]},
        )
    ]


@pytest.mark.parametrize(
    "payload",
    [
        {"expires_at": "2999-01-01T00:00:00Z"},
        {"token": ""},
        {"token": 42},
        {"token": None},
    ],
)
def test_mint_for_installation_requires_a_token(gh: FakeGitHub, payload: Any) -> None:
    gh.mint_body = payload

    with pytest.raises(GitHubAppError) as raised:
        creds()._mint_for_installation(REPO, 4242)

    assert str(raised.value) == f"GitHub returned no installation token for {REPO!r}"


# --------------------------------------------------------------------------- #
# Expiry parsing
# --------------------------------------------------------------------------- #
def test_expiry_seconds_parses_githubs_zulu_timestamp() -> None:
    assert (
        GitHubCredentials._expiry_seconds("2030-01-02T03:04:05Z")
        == datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC).timestamp()
    )


def test_expiry_seconds_reads_a_naive_timestamp_as_utc() -> None:
    naive = GitHubCredentials._expiry_seconds("2030-01-02T03:04:05")
    zulu = GitHubCredentials._expiry_seconds("2030-01-02T03:04:05Z")

    assert naive == zulu


def test_expiry_seconds_honours_an_explicit_offset() -> None:
    offset = GitHubCredentials._expiry_seconds("2030-01-02T03:04:05+02:00")

    assert offset == GitHubCredentials._expiry_seconds("2030-01-02T01:04:05Z")


def test_expiry_seconds_falls_back_to_one_hour_for_an_unparseable_string(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    clock = FakeClock(5_000_000.0)
    monkeypatch.setattr(github_app, "time", clock)

    with caplog.at_level(logging.WARNING, logger="curie_api.github_app"):
        assert GitHubCredentials._expiry_seconds("not-a-timestamp") == 5_003_600.0

    assert "unparseable GitHub token expiry; assuming one hour" in [
        record.getMessage() for record in caplog.records
    ]


@pytest.mark.parametrize("raw", [None, 1234, 12.5, [], {"expires_at": "x"}])
def test_expiry_seconds_falls_back_to_one_hour_for_a_non_string(
    raw: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = FakeClock(7_000_000.0)
    monkeypatch.setattr(github_app, "time", clock)

    assert GitHubCredentials._expiry_seconds(raw) == 7_003_600.0


# --------------------------------------------------------------------------- #
# HTTP plumbing
# --------------------------------------------------------------------------- #
def test_headers_carry_the_app_jwt_and_pinned_api_headers() -> None:
    resolver = creds(make_auth(app_id="808"))

    headers = resolver._headers()

    assert set(headers) == {"Authorization", "Accept", "X-GitHub-Api-Version"}
    assert headers["Authorization"].startswith("Bearer ")
    assert headers["Accept"] == "application/vnd.github+json"
    assert headers["X-GitHub-Api-Version"] == "2022-11-28"
    claims = decode(headers["Authorization"].removeprefix("Bearer "))
    assert claims["iss"] == "808"


def test_get_and_post_delegate_to_request(monkeypatch: pytest.MonkeyPatch) -> None:
    resolver = creds()
    seen: list[tuple[str, str, Any]] = []

    def request(method: str, url: str, body: Any) -> dict[str, Any]:
        seen.append((method, url, body))
        return {"ok": True}

    monkeypatch.setattr(resolver, "_request", request)

    assert resolver._get("https://example.test/a") == {"ok": True}
    assert resolver._post("https://example.test/b", {"x": 1}) == {"ok": True}
    assert resolver._post("https://example.test/c", None) == {"ok": True}
    assert seen == [
        ("GET", "https://example.test/a", None),
        ("POST", "https://example.test/b", {"x": 1}),
        ("POST", "https://example.test/c", None),
    ]


def test_request_wires_timeout_ca_bundle_headers_and_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    instances: list[Any] = []

    def factory(**kwargs: Any) -> Any:
        class Client:
            def __init__(self) -> None:
                self.kwargs = kwargs
                self.closed = False

            def __enter__(self) -> Client:
                return self

            def __exit__(self, *exc: Any) -> bool:
                self.closed = True
                return False

            def request(self, method: str, url: str, json: Any = None, headers: Any = None) -> Any:
                self.request_args = (method, url, json, headers)
                return httpx.Response(200, json={"ok": True})

        instance = Client()
        instances.append(instance)
        return instance

    monkeypatch.setattr("curie_api.github_app.httpx.Client", factory)
    monkeypatch.setattr("curie_api.github_app.verify_for_bundle", lambda bundle: ("verify", bundle))
    resolver = creds(make_auth(timeout_s=2.25, ca_bundle="/ca.pem"))

    assert resolver._post("https://example.test/x", {"a": 1}) == {"ok": True}

    client = instances[0]
    assert client.kwargs == {"timeout": 2.25, "verify": ("verify", "/ca.pem")}
    method, url, body, headers = client.request_args
    assert (method, url, body) == ("POST", "https://example.test/x", {"a": 1})
    assert headers["Accept"] == "application/vnd.github+json"
    assert headers["Authorization"].startswith("Bearer ")
    assert client.closed is True


def test_request_turns_a_404_into_the_install_advice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "curie_api.github_app.httpx.Client", serve(lambda r: httpx.Response(404, json={}))
    )
    url = "https://example.test/repos/octo/agent-bot/installation"

    with pytest.raises(_GitHubNotFound) as raised:
        creds()._get(url)

    assert type(raised.value) is _GitHubNotFound
    assert isinstance(raised.value, GitHubAppError)
    assert str(raised.value) == (
        f"GitHub returned 404 for {url}. Usually this means the App is not "
        "installed on that repository -- install it, or add the repository "
        "to the existing installation."
    )


@pytest.mark.parametrize("status", [400, 403, 500, 502])
def test_request_reports_other_error_statuses(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    monkeypatch.setattr(
        "curie_api.github_app.httpx.Client",
        serve(lambda r: httpx.Response(status, json={"message": "bad"})),
    )
    url = "https://example.test/app"

    with pytest.raises(GitHubAppError) as raised:
        creds()._get(url)

    assert type(raised.value) is GitHubAppError
    assert str(raised.value) == f"GitHub returned {status} for {url}"


def test_request_rejects_a_non_object_json_body(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "curie_api.github_app.httpx.Client", serve(lambda r: httpx.Response(200, json=["x"]))
    )
    url = "https://example.test/app"

    with pytest.raises(GitHubAppError) as raised:
        creds()._get(url)

    assert str(raised.value) == f"GitHub returned an unexpected body for {url}"


def test_request_wraps_a_transport_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no route to host")

    monkeypatch.setattr("curie_api.github_app.httpx.Client", serve(boom))
    url = "https://example.test/app"

    with pytest.raises(GitHubAppError) as raised:
        creds()._get(url)

    assert str(raised.value) == f"could not reach GitHub at {url}: no route to host"
    assert isinstance(raised.value.__cause__, httpx.HTTPError)


def test_request_lets_an_undecodable_200_body_raise_the_json_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # `_request` catches transport errors, not a decoder error from a 200 body;
    # `app_slug` is the caller that turns this into a GitHubAppError.
    monkeypatch.setattr(
        "curie_api.github_app.httpx.Client", serve(lambda r: httpx.Response(200, content=b"<html>"))
    )

    with pytest.raises(ValueError):
        creds()._get("https://example.test/app")
