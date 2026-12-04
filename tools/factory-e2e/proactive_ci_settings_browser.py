"""Drive the deployed console's factory autonomy panel in a real browser.

The settings acceptance case runs this program through a caller-configured
launcher that supplies Python and Playwright's Chromium. One JSON object in
the ``CURIE_SETTINGS_BROWSER_INPUT`` environment variable names the console
address, two single-use login codes, the factory agent and the enrolled
workflow. The program prints one JSON object
of observations on standard output and exits 0 when every step completed,
1 otherwise.

Chromium only keeps the console's ``__Host-`` session cookie when it arrives
over HTTPS; headless Chromium drops it even on ``http://localhost``. The
program therefore terminates TLS on a local relay with a throwaway
self-signed certificate, forwards plain HTTP to the console address, and
browses ``https://localhost:<port>``. The API compares the Origin's host and
port with the Host it receives, not the scheme, so the check still holds.

Steps, each read back from the rendered panel:

1. Session A signs in with its code and opens the agent's panel. The enrolled
   workflow shows the seeded pilot level.
2. Session A sets the workflow to Autonomous, saves and reloads the page.
3. Session A restores Inherit, saves and reloads the page.
4. Session A loads the panel and leaves it open. Session B signs in with the
   other code and changes the factory default. Session A, still showing the
   old version, saves a different workflow setting. The panel must show the
   conflict and the current values.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import ssl
import subprocess
import sys
import tempfile
from typing import Any

PANEL = "[data-testid=factory-autonomy-panel]"
TIMEOUT_MS = 30_000


async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except (ConnectionError, OSError):
        pass
    finally:
        with contextlib.suppress(Exception):
            writer.close()


def _tls_context(directory: str) -> ssl.SSLContext:
    key, cert = f"{directory}/key.pem", f"{directory}/cert.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1"]
        + ["-subj", "/CN=localhost", "-keyout", key, "-out", cert],
        check=True,
        capture_output=True,
    )
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(cert, key)
    return context


async def _relay(host: str, port: int, tls: ssl.SSLContext) -> asyncio.Server:
    async def handle(client_r: asyncio.StreamReader, client_w: asyncio.StreamWriter) -> None:
        try:
            upstream_r, upstream_w = await asyncio.open_connection(host, port)
        except OSError:
            client_w.close()
            return
        await asyncio.gather(_pipe(client_r, upstream_w), _pipe(upstream_r, client_w))

    return await asyncio.start_server(handle, "127.0.0.1", 0, ssl=tls)


async def _sign_in(page: Any, base: str, code: str) -> None:
    await page.goto(base + "/")
    await page.get_by_label("login code").fill(code)
    await page.get_by_test_id("console-login-submit").click()
    await page.get_by_test_id("console-login").wait_for(state="detached", timeout=TIMEOUT_MS)


async def _open_panel(page: Any, agent: str) -> None:
    # The shell re-renders while its polls settle, which can detach a node
    # between Playwright's actionability checks; a dispatched click needs
    # only the node, so it does not chase re-renders.
    nav = page.locator("nav.app-nav button").filter(has_text="Agents").first
    await nav.wait_for(timeout=TIMEOUT_MS)
    await nav.dispatch_event("click")
    card = page.get_by_test_id("agent-card-name").filter(has_text=agent).first
    await card.wait_for(timeout=TIMEOUT_MS)
    await card.dispatch_event("click")
    await page.locator(PANEL).wait_for(timeout=TIMEOUT_MS)
    await page.get_by_test_id("factory-autonomy-version").wait_for(timeout=TIMEOUT_MS)


async def _read(page: Any, workflow: int) -> dict[str, Any]:
    async def text(test_id: str) -> str | None:
        node = page.get_by_test_id(test_id)
        if await node.count() == 0:
            return None
        return (await node.first.inner_text()).strip()

    return {
        "version": await text("factory-autonomy-version"),
        "default": await page.get_by_test_id("factory-autonomy-default-select").input_value(),
        "default_changed": await text("factory-autonomy-default-changed"),
        "workflow_select": await page.get_by_test_id(
            f"factory-autonomy-workflow-select-{workflow}"
        ).input_value(),
        "workflow_effective": await text(f"factory-autonomy-workflow-effective-{workflow}"),
        "workflow_changed": await text(f"factory-autonomy-workflow-changed-{workflow}"),
        "conflict": await text("factory-autonomy-conflict"),
    }


async def _save_workflow(page: Any, workflow: int, value: str, expect: str | None) -> None:
    await page.get_by_test_id(f"factory-autonomy-workflow-select-{workflow}").select_option(value)
    await page.get_by_test_id(f"factory-autonomy-workflow-save-{workflow}").click()
    if expect is not None:
        await (
            page.get_by_test_id(f"factory-autonomy-workflow-effective-{workflow}")
            .filter(has_text=expect)
            .wait_for(timeout=TIMEOUT_MS)
        )


def _is_workflow_write(response: Any) -> bool:
    return response.request.method == "PUT" and response.url.split("?", 1)[0].endswith(
        "/factory-autonomy/workflow"
    )


async def _write_evidence(response: Any) -> dict[str, Any]:
    """The workflow write as the API saw it: the version sent and the answer."""

    try:
        sent = json.loads(response.request.post_data or "{}")
    except ValueError:
        sent = {}
    try:
        body = await response.json()
    except Exception:  # noqa: BLE001 - a non-JSON answer is recorded as absent
        body = {}
    detail = body.get("detail") if isinstance(body, dict) else None
    detail = detail if isinstance(detail, dict) else {}
    return {
        "status": response.status,
        "sent_expected_version": sent.get("expected_version"),
        "code": detail.get("code"),
        "current_version": detail.get("current_version"),
    }


async def _reload(page: Any, agent: str) -> None:
    await page.reload()
    await _open_panel(page, agent)


async def drive(request: dict[str, Any]) -> dict[str, Any]:
    from playwright.async_api import async_playwright

    host, port = request["console"].rsplit(":", 1)
    host = host.removeprefix("[").removesuffix("]")
    certificates = tempfile.TemporaryDirectory()
    relay = await _relay(host, int(port), _tls_context(certificates.name))
    local = relay.sockets[0].getsockname()[1]
    base = f"https://localhost:{local}"
    agent = request["agent_name"]
    workflow = int(request["workflow_id"])
    observed: dict[str, Any] = {"steps": []}

    def step(name: str, reading: dict[str, Any]) -> None:
        observed["steps"].append({"step": name, **reading})

    pages: list[Any] = []
    diagnostics: list[dict[str, Any]] = []

    refusals: list[dict[str, Any]] = []

    def watch(page: Any) -> Any:
        # Failure evidence: every refused request, by path and status only.
        def note(response: Any) -> None:
            if response.status >= 400:
                refusals.append(
                    {
                        "path": response.url.split("?", 1)[0].removeprefix(base),
                        "status": response.status,
                    }
                )

        page.on("response", note)
        pages.append(page)
        return page

    async def describe() -> None:
        # Failure evidence: where each page was, what it showed, and which
        # cookies (names only) its context held.
        for page in pages:
            with contextlib.suppress(Exception):
                text = await page.evaluate("document.body ? document.body.innerText : ''")
                cookies = [cookie["name"] for cookie in await page.context.cookies()]
                diagnostics.append({"url": page.url, "text": text[:1500], "cookies": cookies})

    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            try:
                first = watch(
                    await (await browser.new_context(ignore_https_errors=True)).new_page()
                )
                await _sign_in(first, base, request["code_a"])
                await _open_panel(first, agent)
                step("seeded", await _read(first, workflow))

                await _save_workflow(first, workflow, "4", "Autonomous")
                await _reload(first, agent)
                step("override_reloaded", await _read(first, workflow))

                await _save_workflow(first, workflow, "inherit", "inherited")
                await _reload(first, agent)
                step("inherit_reloaded", await _read(first, workflow))

                await _reload(first, agent)
                step("stale_form_loaded", await _read(first, workflow))

                second = watch(
                    await (await browser.new_context(ignore_https_errors=True)).new_page()
                )
                await _sign_in(second, base, request["code_b"])
                await _open_panel(second, agent)
                await second.get_by_test_id("factory-autonomy-default-select").select_option("3")
                await second.get_by_test_id("factory-autonomy-default-save").click()
                await (
                    second.get_by_test_id("factory-autonomy-default-changed")
                    .filter(has_text=request["subject_b"])
                    .wait_for(timeout=TIMEOUT_MS)
                )
                step("second_session_saved", await _read(second, workflow))

                # The stale form's save must reach the API and be refused
                # there; a console that only refreshed and showed a notice
                # locally would satisfy every on-screen check.
                async with first.expect_response(_is_workflow_write) as written:
                    await _save_workflow(first, workflow, "1", None)
                stale_put = await _write_evidence(await written.value)
                await first.get_by_test_id("factory-autonomy-conflict").wait_for(timeout=TIMEOUT_MS)
                step("stale_save_refused", {**await _read(first, workflow), "stale_put": stale_put})
            except Exception:
                await describe()
                raise
            finally:
                await browser.close()
        observed["status"] = "pass"
    except Exception as error:  # noqa: BLE001 - every failure is reported as data
        observed.update(status="fail", reason=type(error).__name__, detail=str(error)[:500])
        observed["pages"] = diagnostics
        observed["refused_requests"] = refusals[-20:]
    finally:
        relay.close()
        certificates.cleanup()
    return observed


def main() -> int:
    request = json.loads(os.environ["CURIE_SETTINGS_BROWSER_INPUT"])
    result = asyncio.run(drive(request))
    print(json.dumps(result))
    return 0 if result.get("status") == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
