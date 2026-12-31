"""Mutation-focused checks for the server-rendered connect pages.

Each test pins one observable detail (a constant, a branch, an escaping mode or
a call argument) that a small source mutation would otherwise change silently.
No database, network or external service is used.
"""

from html import escape

import pytest
from curie_api.routers.identity_connect_pages import (
    BUTTON,
    ORIGINAL_REQUEST_NOTE,
    PERSONAL_WARNING,
    RADIUS,
    REFUSALS,
    STYLE,
    STYLE_HASH,
    STYLE_SRC,
    TOKENS,
    ConfirmForm,
    SignIn,
    SlackLabels,
    _action,
    _document,
    _slack_account,
    render_connect_page,
    render_connected_page,
    render_refusal_page,
)

NOTE = "Your original request will not run. After connecting, send it again."
WARNING = (
    "Confirm only if this is your own Slack account. "
    "Anyone using it will start runs on your Claude plan."
)


def connect(*, personal: bool = True, signed_in: bool = True, **values: str) -> str:
    v = {
        "provider": "slack",
        "user_id": "UALICE001",
        "workspace_id": "TEXAMPLE1",
        "display_name": "Alice",
        "handle": "alice",
        "workspace_name": "Example Workspace",
        "who": "Alice Example",
        "login": "/console/oidc/login",
        "target": "/identity/connect/example-token",
        "csrf": "c" * 43,
        **values,
    }
    action: SignIn | ConfirmForm = (
        ConfirmForm(who=v["who"], target=v["target"], csrf=v["csrf"])
        if signed_in
        else SignIn(v["login"])
    )
    return render_connect_page(
        provider=v["provider"],
        user_id=v["user_id"],
        workspace_id=v["workspace_id"],
        slack=SlackLabels(v["display_name"], v["handle"], v["workspace_name"])
        if personal
        else None,
        action=action,
    )


def test_module_level_copy_constants_are_exact() -> None:
    assert ORIGINAL_REQUEST_NOTE == NOTE
    assert PERSONAL_WARNING == WARNING
    assert ORIGINAL_REQUEST_NOTE == (
        "Your original request will not run. After connecting, send it again."
    )
    assert PERSONAL_WARNING == (
        "Confirm only if this is your own Slack account. "
        "Anyone using it will start runs on your Claude plan."
    )


def test_style_src_wraps_the_hash_in_single_quotes() -> None:
    assert STYLE_SRC == f"'{STYLE_HASH}'"
    assert STYLE_HASH.startswith("sha256-")
    assert STYLE_SRC.startswith("'sha256-") and STYLE_SRC.endswith("'")


def test_style_fixed_structural_fragments() -> None:
    assert ":root{color-scheme:dark}" in STYLE
    assert "*{box-sizing:border-box}" in STYLE
    assert ".frame{width:min(480px,100%);min-width:0}" in STYLE
    assert "line-height:1.5" in STYLE
    assert "letter-spacing:-0.3px" in STYLE
    assert "padding:20px" in STYLE
    assert "font-size:13px" in STYLE
    assert "outline-offset:1px" in STYLE
    assert "transition:background .12s" in STYLE


def test_style_embeds_token_and_radius_and_button_values() -> None:
    assert f"background:{TOKENS['page']}" in STYLE
    assert f"color:{TOKENS['text']}" in STYLE
    assert f"background:{TOKENS['brand']}" in STYLE
    assert f"background:{BUTTON['hover']}" in STYLE
    assert f"color:{BUTTON['color']}" in STYLE
    assert f"border-radius:{RADIUS['card']}px" in STYLE
    assert f"border-radius:{RADIUS['btn']}px" in STYLE
    assert RADIUS == {"btn": 7, "card": 14}
    assert BUTTON == {"color": "#08120c", "hover": "#37b87e"}


def test_document_structure_and_title_escapes_only_angle_brackets() -> None:
    page = _document("a\"b'<c>", "BODY")
    assert page.startswith('<!doctype html><html lang="en"><head><meta charset="utf-8">')
    assert '<meta name="viewport" content="width=device-width, initial-scale=1">' in page
    assert '<meta name="color-scheme" content="dark">' in page
    # quote=False: quotes survive, angle brackets are escaped.
    assert "<title>a\"b'&lt;c&gt;</title>" in page
    assert f"<style>{STYLE}</style></head>" in page
    assert '<body><main><div class="frame">' in page
    assert '<span class="dot" aria-hidden="true"></span>Curie</div>' in page
    assert '<div class="card">BODY</div>' in page
    assert page.endswith("</div></main></body></html>")


def test_slack_account_names_join_order_and_bdi_wrapping() -> None:
    labels = SlackLabels("Alice", "alice", "Example Workspace")
    html = _slack_account("UALICE001", "TEXAMPLE1", labels)
    assert "<bdi>Alice</bdi> <bdi>@alice</bdi>" in html
    assert html.startswith("<dl>")
    assert html.endswith("</dl>")
    assert "<dt>Slack user</dt><dd><bdi>Alice</bdi> <bdi>@alice</bdi></dd>" in html
    assert '<dt>User ID</dt><dd><code dir="ltr">UALICE001</code></dd>' in html
    assert "<dt>Workspace</dt><dd><bdi>Example Workspace</bdi></dd>" in html
    assert '<dt>Workspace ID</dt><dd><code dir="ltr">TEXAMPLE1</code></dd>' in html


def test_slack_account_uses_name_unavailable_for_each_missing_label() -> None:
    html = _slack_account("U1", "T1", SlackLabels("", "", ""))
    assert "<dt>Slack user</dt><dd>Name unavailable</dd>" in html
    assert "<dt>Workspace</dt><dd>Name unavailable</dd>" in html
    # Both fallbacks are the same literal, so it must appear exactly twice.
    assert html.count("Name unavailable") == 2


def test_slack_account_ignores_none_labels() -> None:
    html = _slack_account("U1", "T1", SlackLabels(None, None, None))
    assert "<dt>Slack user</dt><dd>Name unavailable</dd>" in html
    assert "<dt>Workspace</dt><dd>Name unavailable</dd>" in html
    assert "<bdi>None</bdi>" not in html


def test_slack_account_only_handle_present_has_no_leading_space() -> None:
    html = _slack_account("U1", "T1", SlackLabels(None, "bob", "W"))
    assert "<dd><bdi>@bob</bdi></dd>" in html
    assert "<bdi>@bob</bdi> </dd>" not in html


def test_slack_account_escapes_quotes_in_every_value() -> None:
    labels = SlackLabels("A\"B'C", 'h"', "W'")
    html = _slack_account('u"1', "w'2", labels)
    # escape() defaults to quote=True, so quotes become entities.
    assert "<bdi>A&quot;B&#x27;C</bdi>" in html
    assert "<bdi>@h&quot;</bdi>" in html
    assert "<bdi>W&#x27;</bdi>" in html
    assert '<code dir="ltr">u&quot;1</code>' in html
    assert '<code dir="ltr">w&#x27;2</code>' in html


def test_action_sign_in_escapes_login_with_quotes() -> None:
    html = _action(SignIn("/a\"b'c"))
    assert html == (
        '<p class="actions"><a href="/a&quot;b&#x27;c">Sign in with your organization</a></p>'
    )


def test_action_confirm_escapes_who_target_and_csrf() -> None:
    html = _action(ConfirmForm(who="W\"x'", target="/t\"a'", csrf="c\"'"))
    assert '<form method="post" action="/t&quot;a&#x27;/confirm">' in html
    assert 'name="csrf" value="c&quot;&#x27;"' in html
    assert "<p>Connect this account to W&quot;x&#x27;?</p>" in html
    assert '<button type="submit">Confirm account connection</button></form>' in html


def test_action_discriminates_sign_in_from_confirm_form() -> None:
    sign_in = _action(SignIn("/x"))
    confirm = _action(ConfirmForm(who="w", target="/t", csrf="c"))
    assert '<form method="post"' not in sign_in
    assert "Sign in with your organization" not in confirm
    assert "<a href=" not in confirm


def test_connect_page_branch_order_and_note() -> None:
    page = connect(signed_in=False)
    h1 = page.index("<h1>Connect account</h1>")
    account = page.index('<p class="warning">')
    action = page.index('<p class="actions">')
    note = page.index(f'<p class="note">{NOTE}</p>')
    assert h1 < account < action < note
    assert "<title>Connect account</title>" in page


def test_connect_page_personal_with_all_none_labels_still_uses_dl_branch() -> None:
    page = connect(display_name="", handle="", workspace_name="")
    # `slack is not None` selects the personal branch even for empty labels.
    assert "<dl>" in page
    assert '<p class="warning">' in page
    assert '<p class="account">' not in page
    assert "slack user UALICE001" not in page


def test_connect_page_directory_sentence_and_no_warning() -> None:
    page = connect(personal=False)
    assert '<p class="account">slack user UALICE001 in workspace TEXAMPLE1</p>' in page
    assert 'class="warning"' not in page
    assert "<dl>" not in page
    assert f'<p class="note">{NOTE}</p>' in page


def test_connect_page_directory_sentence_escapes_its_values() -> None:
    page = connect(personal=False, provider='p"<x>', user_id="u'<y>", workspace_id="w<z>")
    assert "p&quot;&lt;x&gt; user u&#x27;&lt;y&gt; in workspace w&lt;z&gt;" in page
    assert '<p class="account">p"' not in page


def test_connect_page_personal_warning_uses_the_exact_constant() -> None:
    page = connect()
    assert f'<p class="warning">{WARNING}</p>' in page
    assert (
        '<p class="warning">Confirm only if this is your own Slack account. '
        "Anyone using it will start runs on your Claude plan.</p>"
    ) in page


def test_connected_page_exact_copy() -> None:
    page = render_connected_page()
    assert "<title>Account connected</title>" in page
    assert "<h1>Account connected</h1>" in page
    assert page.count("<h1>Account connected</h1>") == 1
    assert "<p>Return to your chat and send your request again.</p>" in page
    assert "Connect account" not in page
    assert '<p class="note">' not in page


def test_refusal_registry_shape() -> None:
    assert set(REFUSALS) == {400, 401, 403, 409}
    assert REFUSALS[400][0] == "This link can't be used"
    assert REFUSALS[401][0] == "Sign in required"
    assert REFUSALS[403][0] == "Request not accepted"
    assert REFUSALS[409][0] == "Account already linked"
    for status in REFUSALS:
        title, lines = REFUSALS[status]
        assert isinstance(title, str) and title
        assert isinstance(lines, tuple) and len(lines) == 2
        assert all(isinstance(line, str) and line for line in lines)


@pytest.mark.parametrize(
    ("status", "lines"),
    [
        (
            401,
            (
                "Your sign-in did not carry over to this step, or the link expired.",
                "Open the link from Slack again and sign in. If it no longer works, send your "
                "request again in Slack to get a new link.",
            ),
        ),
        (
            403,
            (
                "Confirm only from the page the link opened, not from another site.",
                "Open the link from Slack again.",
            ),
        ),
    ],
)
def test_refusal_pages_emit_exact_body_lines(status: int, lines: tuple[str, ...]) -> None:
    page = render_refusal_page(status)
    title = REFUSALS[status][0]
    expected_body = "".join(f"<p>{escape(line, quote=False)}</p>" for line in lines)
    assert f"<h1>{escape(title, quote=False)}</h1>{expected_body}" in page
    for line in lines:
        assert f"<p>{line}</p>" in page


def test_refusal_400_apostrophe_title_is_not_quote_escaped() -> None:
    page = render_refusal_page(400)
    assert "<title>This link can't be used</title>" in page
    assert "<h1>This link can't be used</h1>" in page
    assert "&#x27;" not in page


def test_refusal_page_contains_all_its_lines_and_nothing_else() -> None:
    page = render_refusal_page(403)
    assert page.count("<p>") == 2
    assert "Confirm only from the page the link opened, not from another site." in page
    assert "Open the link from Slack again." in page


@pytest.mark.parametrize("status", [200, 201, 404, 500])
def test_refusal_page_raises_key_error_for_unlisted_status(status: int) -> None:
    with pytest.raises(KeyError):
        render_refusal_page(status)


def test_refusal_page_accepts_only_listed_statuses() -> None:
    for status in (400, 401, 403):
        assert render_refusal_page(status)
