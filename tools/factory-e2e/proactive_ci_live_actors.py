"""Live GitHub, Slack and console identities for the dedicated fixture."""

from __future__ import annotations

import base64
import json
import re
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import factory_e2e as fe
import httpx
import live_github_chain as oidc
from personal_two_owner_support import SESSION_COOKIE
from proactive_ci_observation import FixtureTarget, Unverified, positive_id

_SECRET = "proactive-ci-slack"
# Bounds the cleanup scan: 20 pages of 200 messages since the actors started.
_HISTORY_PAGES = 20
_MENTION = re.compile(r"<[@!]\w+>|(?<!\w)@[\w-]+")


class LiveActors:
    def __init__(
        self, candidate: fe.Preflight, target: FixtureTarget, config: dict[str, Any]
    ) -> None:
        self.candidate = candidate
        # The shared test channel holds more than one page of history, so the
        # cleanup scan reads only what was posted since these actors started,
        # with a margin for clock skew against Slack.
        self.since = f"{time.time() - 300:.6f}"
        self.target = target
        self.config = config
        slack = config["slack"]
        self.channel = slack["channel"]
        if not re.fullmatch(r"[CG][A-Z0-9]{6,}", self.channel):
            raise Unverified("fixture_slack_channel_invalid")
        self.tokens = {
            role: Path(slack[f"{role}_token_ref"]).read_text().strip()
            for role in ("app", "bot", "writer")
        }
        if (
            not self.tokens["app"].startswith("xapp-")
            or not self.tokens["bot"].startswith("xoxb-")
            or not self.tokens["writer"].startswith("xoxp-")
        ):
            raise Unverified("fixture_slack_token_roles_invalid")
        bot, writer = (self.slack(role, "auth.test") for role in ("bot", "writer"))
        if (
            not bot.get("bot_id")
            or writer.get("bot_id")
            or bot.get("team_id") != writer.get("team_id")
            or bot.get("team_id") != slack["team_id"]
            or writer.get("user_id") != slack["writer_user_id"]
            or not re.fullmatch(r"U[A-Z0-9]{6,}", bot.get("user_id") or "")
        ):
            raise Unverified("fixture_slack_identity_unverified")
        self.bot_id = bot["bot_id"]
        self.bot_user = bot["user_id"]
        self.slack_user = writer["user_id"]
        info = self.slack("writer", "conversations.info", channel=self.channel).get("channel")
        if (
            not isinstance(info, dict)
            or info.get("id") != self.channel
            or info.get("is_archived")
            or info.get("is_private") is not False
        ):
            raise Unverified("fixture_slack_channel_unverified")
        self.oidc = oidc.chain_of(candidate)
        self.messages: set[tuple[str, str]] = set()
        self.roots: set[str] = set()
        self.owned_items: set[str] = set()

    def slack(self, role: str, method: str, **fields: Any) -> dict[str, Any]:
        # Form-encoded: read methods such as conversations.info ignore a JSON
        # body and answer invalid_arguments; every method accepts a form.
        try:
            response = httpx.post(
                f"https://slack.com/api/{method}",
                headers={"Authorization": f"Bearer {self.tokens[role]}"},
                data=fields,
                timeout=20,
                follow_redirects=False,
                trust_env=False,
            )
            body = response.json()
        except (httpx.HTTPError, ValueError):
            raise Unverified("fixture_slack_request_unavailable") from None
        if response.status_code != 200 or not isinstance(body, dict) or body.get("ok") is not True:
            raise Unverified(f"fixture_slack_{method.replace('.', '_')}_unverified")
        return body

    def prepare(self) -> Callable[[dict[str, Any]], dict[str, Any]]:
        p = self.candidate
        transform = oidc.install_values(p)
        fe.run(
            ["kubectl", "--context", p.config.kube_context, "-n", p.namespace, "create", "-f", "-"],
            input_text=json.dumps(
                {
                    "apiVersion": "v1",
                    "kind": "Secret",
                    "metadata": {"name": _SECRET},
                    "data": {
                        f"slack{role.title()}Token": base64.b64encode(
                            self.tokens[role].encode()
                        ).decode()
                        for role in ("app", "bot")
                    },
                }
            ),
        )

        def values(release: dict[str, Any]) -> dict[str, Any]:
            release = transform(release)
            dispatcher = release.setdefault("dispatcher", {})
            dispatcher["deploy"] = True
            dispatcher["slack"] = {
                "appTokenExistingSecret": _SECRET,
                "botTokenExistingSecret": _SECRET,
            }
            release.setdefault("channelGateway", {})["deploy"] = True
            return release

        return values

    def activate(self, install_link: Callable[[dict[str, str]], dict[str, Any]]) -> None:
        p = self.candidate
        agent = p.evidence["agent_id"]
        p.kubectl(
            "-n",
            p.namespace,
            "rollout",
            "status",
            f"deployment/{p.release}-channel-gateway",
            "--timeout=300s",
        )
        status, _ = p.api(
            "POST",
            f"/agents/{agent}/channels",
            headers={"X-API-Key": p.api_key},
            body={"kind": "slack", "address": self.channel},
        )
        if status != 201:
            raise Unverified("fixture_slack_channel_binding_unverified")
        status, body = p.api(
            "PATCH",
            f"/agents/{agent}",
            headers={"X-API-Key": p.api_key},
            body={"factory_public_slack_channel": self.channel},
        )
        if status != 200 or body.get("factory_public_slack_channel") != self.channel:
            raise Unverified("fixture_slack_public_channel_unverified")
        self.oidc.record["identities"] = {
            "writer_id": positive_id(self.config["github"]["engineer_id"]),
            "reader_id": positive_id(self.config["github"]["reader_id"]),
        }
        if (
            self.oidc.record["identities"]["writer_id"]
            == self.oidc.record["identities"]["reader_id"]
        ):
            raise Unverified("fixture_decision_actors_collide")
        try:
            oidc.stage_logins(p, self.oidc)
            oidc.stage_session_probe(p, self.oidc)
            oidc.stage_links(p, self.oidc)
        except oidc.ChainStopped:
            raise Unverified("fixture_console_actor_unverified") from None
        writer = self.oidc.record["session_probe"]["writer"]["principal_id"]

        def link() -> dict[str, Any] | None:
            result = install_link(
                {
                    "tenant": self.oidc.tenant_id,
                    "principal": writer,
                    "team": self.config["slack"]["team_id"],
                    "user": self.slack_user,
                }
            )
            if result.get("status") == "pass":
                return result
            if result.get("reason") != "slack_identity_not_reported":
                raise Unverified("fixture_slack_actor_link_unverified")
            return None

        fe._wait("the workload's verified Slack installation", 120, link, 3)
        p.teardown.push("delete owned decision messages", self.cleanup)

    def console(self, item_id: str, role: str, decision: dict[str, Any] | None = None) -> Any:
        p = self.candidate
        path = f"/agents/{p.evidence['agent_id']}/work-items/{item_id}"
        headers = {
            "Cookie": f"{SESSION_COOKIE}={self.oidc.sessions[role].reveal()}",
            "Origin": p.api_url,
        }
        if decision is None:
            status, outcome = p.api("GET", f"/work-items/{item_id}", headers=headers)
            if status != 200 or not isinstance(outcome, dict):
                raise Unverified("fixture_console_decision_unreadable")
            return outcome
        return p.api("POST", path + "/decision", headers=headers, body=decision)

    def refuse_revoked_writer(self, item_id: str, decision: dict[str, Any]) -> None:
        p = self.candidate
        tenant = self.oidc.tenant_id
        expected = self.oidc.record["session_probe"]["writer"]["principal_id"]
        previous = self.oidc.link_ids[0]
        headers = {"X-API-Key": p.api_key}
        path = f"/identity/admin/{tenant}"
        status, revocation = p.api("POST", f"{path}/links/{previous}/revoke", headers=headers)
        if not oidc.revoke_verified(status, revocation):
            raise Unverified("fixture_writer_revocation_unverified")
        status, refused = self.console(item_id, "writer", console_vote(decision, "once"))
        if status != 403 or refused.get("detail", {}).get("code") != "link_required":
            raise Unverified("fixture_revoked_decision_not_refused")
        link = oidc.code_host_link_body(
            principal_id=expected,
            account_id=self.config["github"]["engineer_id"],
            created_by=expected,
        )
        status, created = p.api("POST", f"{path}/code-host-links", headers=headers, body=link)
        if status != 201 or not created.get("link_id"):
            raise Unverified("fixture_writer_link_restore_unverified")
        self.oidc.link_ids.append(created["link_id"])

    def _is_root(self, message: dict[str, Any], work_items: set[str]) -> bool:
        # A public factory channel posts the root as "Factory run <work item>",
        # with no repository or issue link.
        return message.get("bot_id") == self.bot_id and any(
            (message.get("text") or "").strip() == f"Factory run {item}" for item in work_items
        )

    def root(self, work_item: str) -> str:
        def find() -> str | None:
            messages = self.slack(
                "writer", "conversations.history", channel=self.channel, limit=100
            )
            roots = [
                message["ts"]
                for message in messages.get("messages", ())
                if self._is_root(message, {work_item})
            ]
            if len(roots) > 1:
                raise Unverified("fixture_slack_multiple_roots")
            return roots[0] if roots else None

        root = fe._wait("the fixture's mapped Slack root", 180, find, 3)
        self.roots.add(root)
        return root

    def read_slack(self, root: str) -> list[dict[str, Any]]:
        body = self.slack("writer", "conversations.replies", channel=self.channel, ts=root)
        if body.get("has_more") or not isinstance(body.get("messages"), list):
            raise Unverified("fixture_slack_thread_unreadable")
        return body["messages"]

    def reply_slack(self, root: str, text: str) -> str:
        result = self.slack(
            "writer",
            "chat.postMessage",
            channel=self.channel,
            thread_ts=root,
            text=f"<@{self.bot_user}> {text}",
        )
        stamp, message = result.get("ts"), result.get("message", {})
        if (
            not isinstance(stamp, str)
            or result.get("channel") != self.channel
            or message.get("user") != self.slack_user
            or message.get("thread_ts") != root
        ):
            raise Unverified("fixture_slack_reply_unverified")
        self.messages.add(("writer", stamp))
        return stamp

    def _scan_owned_roots(self) -> bool:
        """Page through the history since the actors started for owned roots.

        Returns whether the scan reached the end of that window."""
        cursor = None
        for _ in range(_HISTORY_PAGES):
            page: dict[str, str] = {"cursor": cursor} if cursor else {}
            history = self.slack(
                "writer",
                "conversations.history",
                channel=self.channel,
                oldest=self.since,
                limit=200,
                **page,
            )
            if not isinstance(history.get("messages"), list):
                return False
            self.roots.update(
                row["ts"] for row in history["messages"] if self._is_root(row, self.owned_items)
            )
            if not history.get("has_more"):
                return True
            cursor = (history.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                return False
        return False

    def cleanup(self) -> dict[str, int]:
        scanned = self._scan_owned_roots() if self.owned_items else True
        for root in self.roots:
            for message in self.read_slack(root):
                if message.get("bot_id") == self.bot_id:
                    self.messages.add(("bot", message["ts"]))
        for role, timestamp in sorted(self.messages, key=lambda pair: pair[1], reverse=True):
            self.slack(role, "chat.delete", channel=self.channel, ts=timestamp)
        if not scanned:
            # The known roots and replies are gone; an unscanned page may still
            # hold an owned root.
            raise Unverified("fixture_slack_cleanup_history_unverified")
        return {"deleted_messages": len(self.messages)}


def console_vote(decision: dict[str, Any], choice: str) -> dict[str, Any]:
    return {
        "decision_id": decision["id"],
        "question_version": decision["question_version"],
        "choice": choice,
        "displayed_level": decision["required_level"],
        "request_key": str(uuid.uuid4()),
    }


def unassigned(text: str) -> bool:
    return not _MENTION.search(text)
