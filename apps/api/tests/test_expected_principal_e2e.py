"""End to end over a real socket: a swapped console cookie cannot write as its new owner.

The real application is served by Uvicorn and driven only over HTTP. Two people
sign in with login codes; the tab rendered for the first computes its expected
identity from ``GET /console/session`` exactly as the console does, then sends a
write after the shared cookie has become the second person's. The write must
be refused and leave nothing behind, while the same write naming the cookie's
own identity succeeds, so the test cannot pass because writes fail for another
reason.
"""

import asyncio
import secrets
import socket
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from urllib.parse import quote

import httpx
import uvicorn
from curie_api.config import get_settings
from curie_api.main import create_app
from curie_api.routers.console import SESSION_COOKIE

EXPECTED_PRINCIPAL_HEADER = "X-Curie-Expected-Principal"
CHANNEL = {"kind": "slack", "address": "C0EXAMPLE1"}


class _ReadyServer(uvicorn.Server):
    """Uvicorn that signals once startup has finished, so the test waits without polling."""

    def __init__(self, config: uvicorn.Config) -> None:
        super().__init__(config)
        self.ready = threading.Event()

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        try:
            await super().startup(sockets=sockets)
        finally:
            self.ready.set()


@contextmanager
def _served() -> Iterator[str]:
    """Serve the real API with Uvicorn on a loopback socket."""

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(64)
    url = f"http://127.0.0.1:{sock.getsockname()[1]}"
    server = _ReadyServer(
        uvicorn.Config(create_app(), proxy_headers=True, log_level="warning", access_log=False)
    )
    thread = threading.Thread(target=lambda: asyncio.run(server.serve(sockets=[sock])), daemon=True)
    try:
        thread.start()
        assert server.ready.wait(timeout=30), "the API server did not start"
        assert server.started, "the API server exited during startup"
        yield url
    finally:
        server.should_exit = True
        thread.join(timeout=15)
        sock.close()
        assert not thread.is_alive(), "the API server did not stop"


def _loopback_peer() -> str:
    """A private source address keeps rate limit state from crossing tests."""

    return f"127.{secrets.randbelow(254) + 1}.{secrets.randbelow(256)}.{secrets.randbelow(254) + 1}"


def _session_cookie(response: httpx.Response) -> str:
    # The cookie is Secure, so an httpx jar over plain HTTP would not keep it;
    # read it from Set-Cookie the way a browser behind TLS would store it.
    for header in response.headers.get_list("set-cookie"):
        name, _, rest = header.partition("=")
        if name == SESSION_COOKIE:
            return rest.split(";", 1)[0]
    raise AssertionError("the exchange set no console session cookie")


def _sign_in(http: httpx.Client, key: dict[str, str], subject: str) -> str:
    minted = http.post("/console/login-codes", json={"subject": subject}, headers=key)
    assert minted.status_code == 201, minted.text
    exchanged = http.post("/console/session", json={"code": minted.json()["code"]})
    assert exchanged.status_code == 200, exchanged.text
    return _session_cookie(exchanged)


def _expected_principal(http: httpx.Client, cookie: str) -> str:
    """What the console computes after its session probe."""

    probe = http.get("/console/session", headers={"Cookie": f"{SESSION_COOKIE}={cookie}"})
    assert probe.status_code == 200, probe.text
    session = probe.json()
    return f"{session.get('kind') or 'operator'}:{session.get('subject') or ''}"


def _browser_write(http: httpx.Client, url: str, cookie: str, expected: str, name: str) -> Any:
    return http.post(
        "/agents",
        json={"name": name, "channel": CHANNEL},
        headers={
            "Cookie": f"{SESSION_COOKIE}={cookie}",
            "Origin": url,
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
            EXPECTED_PRINCIPAL_HEADER: quote(expected, safe=""),
        },
    )


def test_a_swapped_cookie_cannot_write_for_the_tab_rendered_before_it(clean_db: None) -> None:
    key = {"X-API-Key": get_settings().api_key}
    with _served() as url:
        transport = httpx.HTTPTransport(local_address=_loopback_peer())
        with httpx.Client(base_url=url, transport=transport, timeout=10) as http:
            alice = _sign_in(http, key, "U0EXAMPLEA")
            alice_identity = _expected_principal(http, alice)
            bob = _sign_in(http, key, "U0EXAMPLEB")
            bob_identity = _expected_principal(http, bob)
            assert alice_identity != bob_identity

            refused = _browser_write(http, url, bob, alice_identity, "alice-form-agent")
            assert refused.status_code == 409, refused.text
            assert refused.json() == {"detail": "expected_principal_mismatch"}

            created = _browser_write(http, url, bob, bob_identity, "bob-form-agent")
            assert created.status_code == 201, created.text

            listed = http.get("/agents", headers=key)
            assert listed.status_code == 200, listed.text
            names = {agent["name"] for agent in listed.json()}
            assert "bob-form-agent" in names
            assert "alice-form-agent" not in names
