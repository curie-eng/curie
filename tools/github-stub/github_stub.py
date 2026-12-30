"""TLS GitHub factory fixture using recorded check lifecycles and real Git transport."""

from __future__ import annotations

import argparse
import base64
import hashlib
import html
import ipaddress
import json
import os
import re
import secrets
import signal
import socket
import sqlite3
import ssl
import subprocess
import threading
import time
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlencode, urlsplit

REPOSITORY = "acme-corp/acme-bot"
HUMAN = {"id": 6601, "login": "octocat", "type": "User"}
READER = {"id": 6602, "login": "reader", "type": "User"}
# A person who may accept a learned rule, and one who may not.
RULE_WRITER = {"id": 6630, "login": "rule-writer", "type": "User"}
RULE_READER = {"id": 6631, "login": "rule-reader", "type": "User"}
BOT = {"id": 51, "login": "example-app[bot]", "type": "Bot"}
HUMAN_AUTHORIZATION = "Bearer example-human-token"
# Collaborator permission levels the REST answer may carry.
# https://docs.github.com/en/rest/collaborators/collaborators#get-repository-permissions-for-a-user
PERMISSION_LEVELS = ("admin", "maintain", "write", "triage", "read", "none")
# Write operations a test can make fail or answer ambiguously, and how.
FAULT_OPERATIONS = ("issue_create", "comment_create")
# refuse: answer the status and write nothing.
# ambiguous: write the object, then answer the status as if it failed.
# unreadable: write the object, then answer 201 with a body that is not JSON.
FAULT_MODES = ("refuse", "ambiguous", "unreadable")
PERMISSIONS = {
    "contents": "write",
    "issues": "write",
    "pull_requests": "write",
    "checks": "read",
    "statuses": "read",
    "actions": "write",
    "metadata": "read",
}


def _date(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _utc() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _request_actor(handler: BaseHTTPRequestHandler) -> dict[str, Any]:
    return HUMAN if handler.headers.get("Authorization") == HUMAN_AUTHORIZATION else BOT


class GithubStub:
    """Own one disposable HTTPS server, SQLite fixture state, and bare repository."""

    def __init__(
        self,
        root: Path,
        recording: dict[str, Any],
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        seed_tree: Path,
        issue_file: Path,
        bind: str | None = None,
    ) -> None:
        if recording.get("version") != 1:
            raise ValueError("unsupported GitHub recording version")
        if not seed_tree.is_dir():
            raise ValueError("GitHub stub seed_tree must be an existing directory")
        if not issue_file.is_file():
            raise ValueError("GitHub stub issue_file must be an existing Markdown file")
        self.seed_tree = seed_tree.resolve()
        self.issue_body = issue_file.read_text()
        try:
            advertised_ip = ipaddress.ip_address(host)
        except ValueError:
            labels = host.split(".")
            if len(host) > 253 or not all(
                re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
                for label in labels
            ):
                raise ValueError("GitHub stub host must be a DNS name or IP address") from None
            self._san = f"DNS:{host}"
        else:
            self._san = f"IP:{advertised_ip}"
        bind_address = bind if bind is not None else host
        if bind_address != "localhost":
            try:
                ipaddress.ip_address(bind_address)
            except ValueError:
                if bind is not None:
                    raise ValueError(
                        "GitHub stub bind must be an IP address or localhost"
                    ) from None
        self.root = root.resolve()
        self.recording = recording
        self.oauth_client_id = os.environ.get("CURIE_GITHUB_STUB_OAUTH_CLIENT_ID", "Iv1.example")
        self.oauth_client_secret = os.environ.get(
            "CURIE_GITHUB_STUB_OAUTH_CLIENT_SECRET", "EXAMPLE-github-client-secret-sentinel"
        )
        self.host = host
        self.bind = bind_address
        self.port = port
        self.ca_file = self.root / "ca.pem"
        self._database = self.root / "state.sqlite3"
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._real_start: float | None = None
        self._closed = False
        self.handshake_timeout_s = 10.0
        # Sockets whose TLS handshake is still running; close() shuts them down
        # so a stalled peer cannot keep a worker and its socket alive past close.
        self._handshaking: set[ssl.SSLSocket] = set()
        self._handshaking_lock = threading.Lock()
        # When set, GET rules/branches answers the plan-gated 403 GitHub Free
        # returns for a private repository, and the repository row is private.
        # https://docs.github.com/en/rest/repos/rules#get-rules-for-a-branch
        # https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/available-rules-for-rulesets
        self.plan_gated_branch_rules = False
        self._git_root = self.root / "repositories"
        self._repository = self._git_root / f"{REPOSITORY}.git"

    @property
    def base_url(self) -> str:
        authority = f"[{self.host}]" if ":" in self.host else self.host
        return f"https://{authority}:{self.port}"

    @property
    def clone_url(self) -> str:
        return f"{self.base_url}/{REPOSITORY}.git"

    @property
    def unknown_requests(self) -> list[str]:
        if not self._database.exists():
            return []
        with closing(sqlite3.connect(self._database)) as connection, connection:
            return [row[0] for row in connection.execute("SELECT request FROM unsupported")]

    @property
    def rejected_auth(self) -> list[str]:
        """GET /user calls refused for an unknown bearer, as ``METHOD path`` only."""

        if not self._database.exists():
            return []
        with closing(sqlite3.connect(self._database)) as connection, connection:
            return [row[0] for row in connection.execute("SELECT request FROM rejected_auth")]

    def _run(self, *args: str, input_: bytes | None = None, **kwargs: Any) -> bytes:
        result = subprocess.run(
            args, input=input_, capture_output=True, timeout=30, check=True, **kwargs
        )
        return bytes(result.stdout)

    def start(self) -> None:
        if self._server is not None:
            raise RuntimeError("GitHub stub already started")
        self.root.mkdir(parents=True, exist_ok=True)
        self._run(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "2",
            "-subj",
            "/CN=Curie Example Test CA",
            "-keyout",
            str(self.root / "ca.key"),
            "-out",
            str(self.ca_file),
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        )
        self._run(
            "openssl",
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=localhost",
            "-keyout",
            str(self.root / "server.key"),
            "-out",
            str(self.root / "server.csr"),
        )
        extension = self.root / "server.ext"
        extension.write_text(
            f"subjectAltName={self._san},IP:127.0.0.1,DNS:localhost\n"
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
        )
        self._run(
            "openssl",
            "x509",
            "-req",
            "-in",
            str(self.root / "server.csr"),
            "-CA",
            str(self.ca_file),
            "-CAkey",
            str(self.root / "ca.key"),
            "-CAcreateserial",
            "-days",
            "2",
            "-out",
            str(self.root / "server.pem"),
            "-extfile",
            str(extension),
        )
        for name in ("ca.key", "server.key"):
            (self.root / name).chmod(0o600)
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.executescript(
                "CREATE TABLE clock(seconds REAL NOT NULL); INSERT INTO clock VALUES(0);"
                "CREATE TABLE objects(kind TEXT, id INTEGER, body TEXT NOT NULL,"
                " PRIMARY KEY(kind,id)); CREATE TABLE unsupported(request TEXT);"
                "CREATE TABLE rejected_auth(request TEXT);"
                "CREATE TABLE tokens(token TEXT PRIMARY KEY, permissions TEXT);"
                "CREATE TABLE request_log(method TEXT NOT NULL, path TEXT NOT NULL,"
                " actor TEXT NOT NULL);"
                "CREATE TABLE comment_history(comment_id INTEGER NOT NULL, at TEXT NOT NULL,"
                " body TEXT NOT NULL);"
                "CREATE TABLE oauth_codes(code_hash TEXT PRIMARY KEY, redirect_uri TEXT NOT NULL);"
                "CREATE TABLE oauth_tokens(token_hash TEXT PRIMARY KEY);"
                "CREATE TABLE collaborators(login TEXT PRIMARY KEY, permission TEXT NOT NULL,"
                " user TEXT NOT NULL);"
                "CREATE TABLE permission_faults(login TEXT PRIMARY KEY, status INTEGER NOT NULL);"
                "CREATE TABLE faults(id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " operation TEXT NOT NULL, mode TEXT NOT NULL, status INTEGER NOT NULL);"
            )
            connection.executemany(
                "INSERT INTO collaborators VALUES(?,?,?)",
                [
                    (HUMAN["login"], "write", json.dumps(HUMAN)),
                    (READER["login"], "read", json.dumps(READER)),
                    (RULE_WRITER["login"], "write", json.dumps(RULE_WRITER)),
                    (RULE_READER["login"], "read", json.dumps(RULE_READER)),
                ],
            )
        self._repository.parent.mkdir(parents=True, exist_ok=True)
        self._run("git", "init", "--bare", "--initial-branch=main", str(self._repository))
        self._run("git", "--git-dir", str(self._repository), "config", "http.receivepack", "true")
        seed_env = dict(os.environ)
        seed_env["GIT_INDEX_FILE"] = str(self.root / "seed.index")
        self._run(
            "git",
            "--git-dir",
            str(self._repository),
            "--work-tree",
            str(self.seed_tree),
            "add",
            "--all",
            "--",
            ".",
            cwd=self.seed_tree,
            env=seed_env,
        )
        tree = (
            self._run(
                "git",
                "--git-dir",
                str(self._repository),
                "write-tree",
                env=seed_env,
            )
            .strip()
            .decode()
        )
        commit = (
            self._run(
                "git",
                "-c",
                "user.name=Example Author",
                "-c",
                "user.email=author@example.com",
                "--git-dir",
                str(self._repository),
                "commit-tree",
                tree,
                input_=b"Seed example repository\n",
            )
            .strip()
            .decode()
        )
        self._run(
            "git", "--git-dir", str(self._repository), "update-ref", "refs/heads/main", commit
        )
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, _format: str, *args: Any) -> None:
                pass

            def do_GET(self) -> None:
                stub._request(self)

            def do_POST(self) -> None:
                stub._request(self)

            def do_PATCH(self) -> None:
                stub._request(self)

            def do_PUT(self) -> None:
                stub._request(self)

            def do_DELETE(self) -> None:
                stub._request(self)

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(self.root / "server.pem", self.root / "server.key")

        # Keep the listening socket plain TCP and run TLS handshakes on each
        # connection's worker thread with a bounded timeout so a stalled TCP
        # peer (such as a cancelled async TLS connect) never freezes accept()
        # or blocks shutdown().
        class Server(ThreadingHTTPServer):
            address_family = socket.AF_INET6 if ":" in stub.bind else socket.AF_INET
            request_queue_size = 64

            def process_request_thread(self, request: Any, client_address: Any) -> None:
                request.settimeout(stub.handshake_timeout_s)
                active: Any = request
                try:
                    active = context.wrap_socket(
                        request, server_side=True, do_handshake_on_connect=False
                    )
                    with stub._handshaking_lock:
                        if stub._closed:
                            self.shutdown_request(active)
                            return
                        stub._handshaking.add(active)
                    try:
                        active.do_handshake()
                    finally:
                        with stub._handshaking_lock:
                            stub._handshaking.discard(active)
                    # Requests keep the blocking behavior the stub had before
                    # handshakes moved off the accept thread.
                    active.settimeout(None)
                except OSError:
                    self.shutdown_request(active)
                    return
                if stub._closed:
                    self.shutdown_request(active)
                    return
                super().process_request_thread(active, client_address)

        server = Server((self.bind, self.port), Handler)
        self.port = server.server_port
        self._server = server
        self._put(
            "issue",
            3815,
            self._issue(3815, "Example factory change", self.issue_body, ["factory"]),
        )
        self._label_event(3815, "factory", "labeled", HUMAN)
        self._thread = threading.Thread(target=server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        if self._closed:
            return
        with self._handshaking_lock:
            self._closed = True
            stalled = list(self._handshaking)
        for sock in stalled:
            try:
                # Plain socket shutdown: the handshake thread's recv sees EOF and
                # fails at once instead of waiting out handshake_timeout_s.
                socket.socket.shutdown(sock, socket.SHUT_RDWR)
            except OSError:
                pass
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        if self.unknown_requests:
            raise RuntimeError(f"unsupported_request: {self.unknown_requests[0]}")

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("replay time cannot move backwards")
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.execute("UPDATE clock SET seconds=seconds+?", (seconds,))

    def _seconds(self) -> float:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            elapsed = float(connection.execute("SELECT seconds FROM clock").fetchone()[0])
        return elapsed + (time.monotonic() - self._real_start if self._real_start else 0)

    def _put(self, kind: str, identifier: int, body: dict[str, Any]) -> None:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.execute(
                "INSERT OR REPLACE INTO objects VALUES(?,?,?)", (kind, identifier, json.dumps(body))
            )
            if kind == "comment":
                self._remember(connection, body)

    @staticmethod
    def _remember(connection: sqlite3.Connection, comment: dict[str, Any]) -> None:
        """Keep each body a comment has held, with the instant it took it.

        The stub stores only a comment's latest body, and a status comment is
        edited in place, so a line that was visible for a while can be gone by the
        time a scenario looks. The history is what a scenario reads to place a
        line in time.
        """

        connection.execute(
            "INSERT INTO comment_history VALUES(?,?,?)",
            (comment["id"], comment.get("updated_at") or comment["created_at"], comment["body"]),
        )

    def comment_history(self, identifier: int) -> list[dict[str, str]]:
        """Every body the comment held, oldest first, each with the instant it took it."""

        with closing(sqlite3.connect(self._database)) as connection, connection:
            return [
                {"at": at, "body": body}
                for at, body in connection.execute(
                    "SELECT at, body FROM comment_history WHERE comment_id=? ORDER BY rowid",
                    (identifier,),
                )
            ]

    def _insert_new(self, kind: str, build: Callable[[int], dict[str, Any]]) -> dict[str, Any]:
        """Insert one new object, allocating its id under a write lock.

        The id is chosen and the row is inserted before the lock is released, so
        concurrent creators cannot share an id or replace one another's row.
        """

        connection = sqlite3.connect(self._database, timeout=30, isolation_level="IMMEDIATE")
        try:
            # A data-changing statement opens the write transaction. This matches
            # no row, and the id read and the insert then share that lock.
            connection.execute("UPDATE objects SET kind=kind WHERE 0")
            current = connection.execute(
                "SELECT COALESCE(MAX(id), 0) FROM objects WHERE kind=?", (kind,)
            ).fetchone()
            identifier = int(current[0]) + 1
            body = build(identifier)
            if int(body["id"]) != identifier:
                raise RuntimeError("allocated id does not match the stored object")
            connection.execute(
                "INSERT INTO objects(kind, id, body) VALUES(?,?,?)",
                (kind, identifier, json.dumps(body)),
            )
            if kind == "comment":
                self._remember(connection, body)
            connection.commit()
            return body
        finally:
            # Close rolls back when commit did not run, releasing the write lock.
            connection.close()

    def _rows(self, kind: str) -> list[dict[str, Any]]:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            return [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT body FROM objects WHERE kind=? ORDER BY id", (kind,)
                )
            ]

    def _get(self, kind: str, identifier: int) -> dict[str, Any] | None:
        return next((row for row in self._rows(kind) if row["id"] == identifier), None)

    def _issue(self, number: int, title: str, body: str, labels: list[str]) -> dict[str, Any]:
        return {
            "id": number,
            "number": number,
            "title": title,
            "body": body,
            "state": "open",
            "user": HUMAN,
            "labels": [{"name": label} for label in labels],
            "html_url": f"{self.base_url}/{REPOSITORY}/issues/{number}",
            "created_at": _utc(),
            "updated_at": _utc(),
        }

    def _label_event(
        self,
        number: int,
        label: str,
        event: str,
        actor: dict[str, Any],
        *,
        performed_via_github_app: dict[str, Any] | None = None,
    ) -> None:
        def build(identifier: int) -> dict[str, Any]:
            row = {
                "id": identifier,
                "issue_number": number,
                "event": event,
                "label": {"name": label},
                "actor": actor,
                "created_at": _utc(),
            }
            row["performed_via_github_app"] = (
                {"id": 51}
                if actor == BOT and performed_via_github_app is None
                else performed_via_github_app
            )
            return row

        self._insert_new("event", build)

    def _ref(self, branch: str) -> str:
        return (
            self._run(
                "git", "--git-dir", str(self._repository), "rev-parse", f"refs/heads/{branch}"
            )
            .decode()
            .strip()
        )

    def _find_ref(self, branch: str) -> str | None:
        result = subprocess.run(
            (
                "git",
                "--git-dir",
                str(self._repository),
                "rev-parse",
                "--verify",
                "--quiet",
                f"refs/heads/{branch}",
            ),
            capture_output=True,
            timeout=30,
            check=False,
        )
        return result.stdout.decode().strip() if result.returncode == 0 else None

    def _commit(self, sha: str) -> dict[str, Any] | None:
        """One commit as GitHub's Git database API returns it, or None."""

        if re.fullmatch(r"[0-9a-f]{40}", sha) is None:
            return None
        result = subprocess.run(
            ("git", "--git-dir", str(self._repository), "cat-file", "commit", sha),
            capture_output=True,
            timeout=30,
            check=False,
        )
        if result.returncode != 0:
            return None
        header, _, message = result.stdout.decode().partition("\n\n")
        fields = [line.split(" ", 1) for line in header.splitlines()]
        tree = next(value for key, value in fields if key == "tree")
        parents = [value for key, value in fields if key == "parent"]
        return {
            "sha": sha,
            "message": message,
            "tree": {"sha": tree},
            "parents": [
                {
                    "sha": parent,
                    "url": f"{self.base_url}/api/v3/repos/{REPOSITORY}/git/commits/{parent}",
                }
                for parent in parents
            ],
        }

    def _compare(self, base: str, head: str) -> dict[str, Any] | None:
        """GitHub's compare of ``base...head`` over every parent, or None if unknown."""

        if self._commit(base) is None or self._commit(head) is None:
            return None

        command = ("git", "--git-dir", str(self._repository), "merge-base", base, head)
        found = subprocess.run(command, capture_output=True, timeout=30, check=False)
        merge_base = found.stdout.decode().strip() if found.returncode == 0 else None
        status = "diverged"
        if base == head:
            status = "identical"
        elif merge_base == base:
            status = "ahead"
        elif merge_base == head:
            status = "behind"
        return {"status": status}

    def _repository_row(self) -> dict[str, Any]:
        return {
            "id": 4401,
            "full_name": REPOSITORY,
            "name": "acme-bot",
            "owner": {"login": "acme-corp"},
            "default_branch": "main",
            "html_url": f"{self.base_url}/{REPOSITORY}",
            "clone_url": self.clone_url,
            **({"private": True} if self.plan_gated_branch_rules else {}),
        }

    def _checks(self, sha: str) -> list[dict[str, Any]]:
        """The recorded check runs as of the stub clock, on ``sha`` like GitHub's rows."""
        now = _date(self.recording["epoch"]) + timedelta(seconds=self._seconds())
        rows = []
        for recorded in self.recording["check_runs"]:
            if _date(recorded["started_at"]) > now:
                continue
            row = dict(recorded) | {"head_sha": sha}
            if not row.get("completed_at") or _date(row["completed_at"]) > now:
                row.update(status="in_progress", conclusion=None, completed_at=None)
            rows.append(row)
        return rows

    def _json(self, handler: BaseHTTPRequestHandler, status: int, body: Any) -> None:
        payload = json.dumps(body).encode()
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)

    def _conversation_comment(
        self,
        number: int,
        body: str,
        *,
        author: dict[str, Any],
        app: dict[str, Any] | None,
        author_association: str | None,
        created: str,
        updated: str,
    ) -> Callable[[int], dict[str, Any]]:
        """Build a conversation comment row, on an issue or a pull request.

        A pull request's conversation is its issue comment list, and GitHub
        links a comment on one to ``/pull/{n}``, so a number with a pull row and
        no issue row gets that URL.
        """

        segment = (
            "pull" if self._get("issue", number) is None and self._get("pull", number) else "issues"
        )

        def build(identifier: int) -> dict[str, Any]:
            row = {
                "id": identifier,
                "body": body,
                "issue_number": number,
                "user": author,
                "performed_via_github_app": app,
                "created_at": created,
                "updated_at": updated,
                "issue_url": f"{self.base_url}/api/v3/repos/{REPOSITORY}/issues/{number}",
                "html_url": (
                    f"{self.base_url}/{REPOSITORY}/{segment}/{number}#issuecomment-{identifier}"
                ),
            }
            if author_association is not None:
                row["author_association"] = author_association
            return row

        return build

    def add_issue_comment(
        self,
        number: int,
        body: str,
        *,
        author: dict[str, Any],
        app: dict[str, Any] | None = None,
        author_association: str | None = None,
    ) -> dict[str, Any]:
        """Seed an authenticated-read comment with independent author and App provenance.

        ``number`` is an issue or a pull request number. ``author_association``
        is GitHub's ``OWNER``, ``MEMBER``, ``COLLABORATOR`` and the like, carried
        only when given.
        """

        return self._insert_new(
            "comment",
            self._conversation_comment(
                number,
                body,
                author=author,
                app=app,
                author_association=author_association,
                created=_utc(),
                updated=_utc(),
            ),
        )

    def append_comment(
        self,
        number: int,
        body: str,
        *,
        author: dict[str, Any],
        app: dict[str, Any] | None = None,
        author_association: str | None = None,
    ) -> dict[str, Any]:
        """Append a never-edited comment the way a person posts one, as ``_label_event``
        appends an event.

        Unlike ``add_issue_comment`` the row takes one instant for both
        timestamps: the factory's poll pass treats a comment whose ``updated_at``
        is later than its ``created_at`` as edited and never reads it as an answer.
        ``number`` is an issue or a pull request number.
        """

        if self._get("issue", number) is None and self._get("pull", number) is None:
            raise ValueError(f"issue or pull request {number} does not exist")
        instant = _utc()
        return self._insert_new(
            "comment",
            self._conversation_comment(
                number,
                body,
                author=author,
                app=app,
                author_association=author_association,
                created=instant,
                updated=instant,
            ),
        )

    def merge_pull(self, number: int) -> dict[str, Any]:
        """Merge an open pull request the way a fast-forward merge does.

        Moves ``main`` to the pull request head and marks the row closed and
        merged. A head that is not a descendant of ``main`` is refused.
        """

        row = self._get("pull", number)
        if row is None:
            raise ValueError(f"pull request {number} does not exist")
        if row["state"] != "open":
            raise ValueError(f"pull request {number} is not open")
        head = self._ref(row["head"]["ref"])
        base = self._ref(row["base"]["ref"])
        ancestor = subprocess.run(
            (
                "git",
                "--git-dir",
                str(self._repository),
                "merge-base",
                "--is-ancestor",
                base,
                head,
            ),
            capture_output=True,
            timeout=30,
            check=False,
        )
        if ancestor.returncode != 0:
            raise ValueError(f"pull request {number} is not a fast-forward of {row['base']['ref']}")
        self._run(
            "git",
            "--git-dir",
            str(self._repository),
            "update-ref",
            f"refs/heads/{row['base']['ref']}",
            head,
            base,
        )
        instant = _utc()
        row.update(
            state="closed",
            merged=True,
            merged_at=instant,
            merge_commit_sha=head,
            updated_at=instant,
        )
        self._put("pull", number, row)
        return self._fresh_pull(row)

    def add_user(self, user: dict[str, Any], permission: str) -> dict[str, Any]:
        """Add a repository collaborator with ``permission``; returns the user."""

        self.set_permission(str(user["login"]), permission, user=user)
        return user

    # Runtime controls. The scripted driver holds this object in process, so a
    # control is a method call, like ``advance`` and ``add_issue_comment``. Each
    # writes SQLite state the request threads read on every request.

    def set_permission(
        self, login: str, permission: str, *, user: dict[str, Any] | None = None
    ) -> None:
        """Answer ``permission`` for ``login`` from now on, adding the collaborator."""

        if permission not in PERMISSION_LEVELS:
            raise ValueError(f"unknown permission level: {permission}")
        with closing(sqlite3.connect(self._database)) as connection, connection:
            row = connection.execute(
                "SELECT user FROM collaborators WHERE login=?", (login,)
            ).fetchone()
            if user is None:
                if row is None:
                    raise ValueError(f"collaborator {login} needs a user to be added")
                user = json.loads(row[0])
            connection.execute(
                "INSERT OR REPLACE INTO collaborators VALUES(?,?,?)",
                (login, permission, json.dumps(user)),
            )

    def revoke_permission(self, login: str) -> None:
        """Drop ``login`` to read access; GitHub still lists a read collaborator."""

        self.set_permission(login, "read")

    def permission(self, login: str) -> str | None:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            row = connection.execute(
                "SELECT permission FROM collaborators WHERE login=?", (login,)
            ).fetchone()
        return None if row is None else str(row[0])

    def fail_permission_reads(self, login: str, status: int = 503) -> None:
        """Answer every permission read for ``login`` with ``status`` until cleared."""

        if status < 500:
            raise ValueError("a permission read failure is a server error status")
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.execute(
                "INSERT OR REPLACE INTO permission_faults VALUES(?,?)", (login, status)
            )

    def clear_permission_failure(self, login: str) -> None:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.execute("DELETE FROM permission_faults WHERE login=?", (login,))

    def inject_fault(self, operation: str, mode: str, *, count: int = 1, status: int = 502) -> None:
        """Make the next ``count`` ``operation`` requests fail in ``mode``.

        Faults are consumed in the order they were injected, one per request.
        """

        if operation not in FAULT_OPERATIONS:
            raise ValueError(f"unknown fault operation: {operation}")
        if mode not in FAULT_MODES:
            raise ValueError(f"unknown fault mode: {mode}")
        if count < 1:
            raise ValueError("a fault needs a positive count")
        if mode != "unreadable" and status < 500:
            raise ValueError("a refused or ambiguous write answers a server error status")
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.executemany(
                "INSERT INTO faults(operation, mode, status) VALUES(?,?,?)",
                [(operation, mode, status)] * count,
            )

    def pending_faults(self, operation: str | None = None) -> list[dict[str, Any]]:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            rows = connection.execute(
                "SELECT operation, mode, status FROM faults ORDER BY id"
            ).fetchall()
        return [
            {"operation": row[0], "mode": row[1], "status": row[2]}
            for row in rows
            if operation is None or row[0] == operation
        ]

    def _take_fault(self, operation: str) -> tuple[str, int] | None:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            row = connection.execute(
                "SELECT id, mode, status FROM faults WHERE operation=? ORDER BY id LIMIT 1",
                (operation,),
            ).fetchone()
            if row is None:
                return None
            connection.execute("DELETE FROM faults WHERE id=?", (row[0],))
        return str(row[1]), int(row[2])

    def edit_issue_body(self, number: int, body: str) -> dict[str, Any]:
        """Change an issue body out of band, as a person editing it would.

        No label or timeline event is written; the next read returns ``body``.
        """

        issue = self._get("issue", number)
        if issue is None:
            raise ValueError(f"issue {number} does not exist")
        issue.update(body=body, updated_at=_utc())
        self._put("issue", number, issue)
        return issue

    def edit_comment_body(self, identifier: int, body: str) -> dict[str, Any]:
        """Change a comment body out of band; the next read returns ``body``."""

        comment = self._get("comment", identifier)
        if comment is None:
            raise ValueError(f"comment {identifier} does not exist")
        comment.update(body=body, updated_at=_utc())
        self._put("comment", identifier, comment)
        return comment

    def branches(self) -> list[str]:
        refs = self._run(
            "git",
            "--git-dir",
            str(self._repository),
            "for-each-ref",
            "--format=%(refname:strip=2)",
            "refs/heads/",
        ).decode()
        return sorted(line for line in refs.splitlines() if line)

    def main_revision(self) -> str:
        return self._ref("main")

    @property
    def request_log(self) -> list[dict[str, str]]:
        with closing(sqlite3.connect(self._database)) as connection, connection:
            return [
                {"method": method, "path": path}
                for method, path in connection.execute(
                    "SELECT method,path FROM request_log ORDER BY rowid"
                )
            ]

    def _request(self, handler: BaseHTTPRequestHandler) -> None:
        parsed = urlsplit(handler.path)
        path = unquote(parsed.path)
        actor = _request_actor(handler)
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.execute(
                "INSERT INTO request_log VALUES(?,?,?)", (handler.command, path, actor["login"])
            )
        if path.startswith("/api/v3/"):
            path = path.removeprefix("/api/v3")
        body = handler.rfile.read(int(handler.headers.get("Content-Length", "0")))
        if path in {
            "/login/oauth/authorize",
            "/login/oauth/access_token",
            "/user",
        } or path.startswith("/applications/"):
            self._github_link_request(handler, path, parse_qs(parsed.query), body)
            return
        if path.startswith(f"/{REPOSITORY}.git/"):
            if handler.command not in {"GET", "POST"} or not (
                path.endswith("/info/refs")
                or path.endswith("/git-upload-pack")
                or path.endswith("/git-receive-pack")
            ):
                self._unsupported(handler)
                return
            try:
                self._git_request(handler, path, parsed.query, body)
            except subprocess.SubprocessError:
                self._unsupported(handler)
            return
        try:
            payload = json.loads(body) if body else {}
            result = self._rest(handler.command, path, parse_qs(parsed.query), payload, actor=actor)
        except (ValueError, KeyError, subprocess.CalledProcessError) as exc:
            self._json(handler, 422, {"message": str(exc)})
            return
        if result is None:
            self._unsupported(handler)
        elif len(result) == 3:
            # A faulted write: the object exists, the answer is not JSON.
            self._raw(handler, result[0], result[2])
        else:
            self._json(handler, *result)

    def _github_link_request(
        self, handler: BaseHTTPRequestHandler, path: str, query: dict[str, list[str]], raw: bytes
    ) -> None:
        # GitHub App user flow and token revoke shapes:
        # https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-a-user-access-token-for-a-github-app
        # https://docs.github.com/en/rest/apps/oauth-applications#delete-an-app-token
        method = handler.command
        if method == "GET" and path == "/login/oauth/authorize":
            if (
                query.get("client_id") != [self.oauth_client_id]
                or not query.get("state")
                or not query.get("redirect_uri")
            ):
                self._json(handler, 400, {"error": "invalid_request"})
                return
            raw_redirect = query["redirect_uri"][0]
            redirect = raw_redirect.replace("\r", "").replace("\n", "")
            state = re.fullmatch(r"[^\x00-\x1f\x7f-\x9f]+", query["state"][0])
            if (
                redirect != raw_redirect
                or re.search(r"[\x00-\x1f\x7f-\x9f]", redirect)
                or state is None
            ):
                self._json(handler, 400, {"error": "invalid_request"})
                return
            if urlsplit(redirect).scheme != "https":
                self._json(handler, 400, {"error": "invalid_redirect"})
                return
            if query.get("approved") == ["1"]:
                code = secrets.token_urlsafe(32)
                with closing(sqlite3.connect(self._database)) as connection, connection:
                    connection.execute(
                        "INSERT INTO oauth_codes VALUES(?,?)",
                        (hashlib.sha256(code.encode()).hexdigest(), redirect),
                    )
                handler.send_response(302)
                handler.send_header(
                    "Location",
                    redirect + "?" + urlencode({"code": code, "state": state[0]}),
                )
                handler.send_header("Cache-Control", "no-store")
                handler.end_headers()
                return
            fields = "".join(
                f'<input type="hidden" name="{html.escape(name)}" '
                f'value="{html.escape(query[name][0], quote=True)}">'
                for name in ("client_id", "state", "redirect_uri")
            )
            page = (
                '<form action="/login/oauth/authorize" method="get">'
                + fields
                + '<input type="hidden" name="approved" value="1"><p>Authorize octocat</p>'
                "<button>Authorize GitHub link</button></form>"
            ).encode()
            handler.send_response(200)
            handler.send_header("Content-Type", "text/html")
            handler.send_header("Content-Length", str(len(page)))
            handler.end_headers()
            handler.wfile.write(page)
            return
        if method == "POST" and path == "/login/oauth/access_token":
            form = parse_qs(raw.decode())
            if form.get("client_id") != [self.oauth_client_id] or form.get("client_secret") != [
                self.oauth_client_secret
            ]:
                self._json(handler, 401, {"error": "incorrect_client_credentials"})
                return
            code = form.get("code", [""])[0]
            with closing(sqlite3.connect(self._database)) as connection, connection:
                row = connection.execute(
                    "DELETE FROM oauth_codes WHERE code_hash=? RETURNING redirect_uri",
                    (hashlib.sha256(code.encode()).hexdigest(),),
                ).fetchone()
                if row is None or form.get("redirect_uri") != [row[0]]:
                    self._json(handler, 200, {"error": "bad_verification_code"})
                    return
                token = "ghu_" + secrets.token_urlsafe(32)
                connection.execute(
                    "INSERT INTO oauth_tokens VALUES(?)",
                    (hashlib.sha256(token.encode()).hexdigest(),),
                )
            self._json(handler, 200, {"access_token": token, "token_type": "bearer", "scope": ""})
            return
        token = handler.headers.get("Authorization", "").removeprefix("Bearer ")
        if method == "GET" and path == "/user":
            # https://docs.github.com/en/rest/users/users#get-the-authenticated-user
            digest = hashlib.sha256(token.encode()).hexdigest()
            with closing(sqlite3.connect(self._database)) as connection, connection:
                found = connection.execute(
                    "SELECT 1 FROM oauth_tokens WHERE token_hash=?",
                    (digest,),
                ).fetchone()
                if found is None:
                    # Record the request only. The bearer is a credential.
                    connection.execute("INSERT INTO rejected_auth VALUES(?)", (f"{method} {path}",))
            self._json(
                handler, 200 if found else 401, HUMAN if found else {"message": "Bad credentials"}
            )
            return
        if method == "DELETE" and path == f"/applications/{self.oauth_client_id}/token":
            expected = (
                "Basic "
                + base64.b64encode(
                    f"{self.oauth_client_id}:{self.oauth_client_secret}".encode()
                ).decode()
            )
            if handler.headers.get("Authorization") != expected:
                self._json(handler, 401, {"message": "Bad credentials"})
                return
            token = json.loads(raw).get("access_token", "")
            with closing(sqlite3.connect(self._database)) as connection, connection:
                connection.execute(
                    "DELETE FROM oauth_tokens WHERE token_hash=?",
                    (hashlib.sha256(token.encode()).hexdigest(),),
                )
            self._json(handler, 204, {})
            return
        self._json(handler, 404, {"message": "Not Found"})

    def _raw(self, handler: BaseHTTPRequestHandler, status: int, payload: bytes) -> None:
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)

    @staticmethod
    def _faulted(
        fault: tuple[str, int] | None, status: int, created: Any
    ) -> tuple[int, Any] | tuple[int, Any, bytes]:
        """The answer for a write that was made, under the fault that was taken."""

        if fault is None:
            return status, created
        mode, fault_status = fault
        if mode == "ambiguous":
            return fault_status, {"message": "Server Error"}
        # unreadable: a success status whose body is cut off mid-object.
        return status, None, json.dumps(created).encode()[:12]

    def _unsupported(self, handler: BaseHTTPRequestHandler) -> None:
        request = f"{handler.command} {urlsplit(handler.path).path}"
        with closing(sqlite3.connect(self._database)) as connection, connection:
            connection.execute("INSERT INTO unsupported VALUES(?)", (request,))
        self._json(handler, 501, {"message": f"unsupported_request: {request}"})

    def _git_request(
        self, handler: BaseHTTPRequestHandler, path: str, query: str, body: bytes
    ) -> None:
        env = dict(os.environ)
        env.update(
            {
                "GIT_PROJECT_ROOT": str(self._git_root),
                "GIT_HTTP_EXPORT_ALL": "1",
                "PATH_INFO": path,
                "QUERY_STRING": query,
                "REQUEST_METHOD": handler.command,
                "CONTENT_TYPE": handler.headers.get("Content-Type", ""),
                "CONTENT_LENGTH": str(len(body)),
                "REMOTE_USER": _request_actor(handler)["login"].removesuffix("[bot]"),
                "REMOTE_ADDR": handler.client_address[0],
                "HTTP_GIT_PROTOCOL": handler.headers.get("Git-Protocol", ""),
            }
        )
        output = self._run("git", "http-backend", input_=body, env=env)
        raw_headers, _, content = output.partition(b"\r\n\r\n")
        headers = [
            line.decode().split(":", 1) for line in raw_headers.split(b"\r\n") if b":" in line
        ]
        status = next(
            (int(value.strip().split()[0]) for key, value in headers if key == "Status"), 200
        )
        handler.send_response(status)
        for key, value in headers:
            if key != "Status":
                handler.send_header(key, value.strip())
        handler.send_header("Content-Length", str(len(content)))
        handler.end_headers()
        handler.wfile.write(content)

    def _rest(
        self,
        method: str,
        path: str,
        query: dict[str, list[str]],
        body: Any,
        *,
        actor: dict[str, Any] = BOT,
    ) -> tuple[int, Any] | tuple[int, Any, bytes] | None:
        if method == "GET" and path == "/app":
            # The authenticated App; its bot user, ``<slug>[bot]``, authors what
            # its installation token writes (BOT).
            # https://docs.github.com/en/rest/apps/apps#get-the-authenticated-app
            return 200, {"id": 51, "slug": BOT["login"].removesuffix("[bot]")}
        if method == "POST" and path == "/app/installations/5501/access_tokens":
            if body.get("repositories") != ["acme-bot"]:
                return 422, {"message": "token must be scoped to acme-bot"}
            token = "example-installation-token"
            with closing(sqlite3.connect(self._database)) as connection, connection:
                connection.execute(
                    "INSERT OR REPLACE INTO tokens VALUES(?,?)", (token, json.dumps(PERMISSIONS))
                )
            return 201, {
                "token": token,
                "expires_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                "permissions": PERMISSIONS,
            }
        account = re.fullmatch(r"/user/(\d+)", path)
        if method == "GET" and account:
            # https://docs.github.com/en/rest/users/users#get-a-user-using-their-id
            with closing(sqlite3.connect(self._database)) as connection, connection:
                rows = [
                    json.loads(row[0])
                    for row in connection.execute("SELECT user FROM collaborators")
                ]
            found = next((user for user in rows if str(user["id"]) == account[1]), None)
            return (200, found) if found is not None else (404, {"message": "Not Found"})
        prefix = f"/repos/{REPOSITORY}"
        # GitHub serves /repositories/{id}/... as the same resource tree.
        by_id = f"/repositories/{self._repository_row()['id']}"
        if path == by_id or path.startswith(by_id + "/"):
            path = prefix + path[len(by_id) :]
        if path != prefix and not path.startswith(prefix + "/"):
            return None
        tail = path[len(prefix) :].strip("/")
        if method == "GET" and not tail:
            return 200, self._repository_row()
        if method == "GET" and tail == "installation":
            return 200, {
                "id": 5501,
                "app_id": 51,
                "permissions": PERMISSIONS,
                "account": {"login": "acme-corp"},
            }
        if method == "GET" and tail.startswith("collaborators/") and tail.endswith("/permission"):
            login = tail.split("/")[1]
            with closing(sqlite3.connect(self._database)) as connection, connection:
                failure = connection.execute(
                    "SELECT status FROM permission_faults WHERE login=?", (login,)
                ).fetchone()
                row = connection.execute(
                    "SELECT permission, user FROM collaborators WHERE login=?", (login,)
                ).fetchone()
            if failure is not None:
                return int(failure[0]), {"message": "Server Error"}
            if row is None:
                return 404, {"message": "Not Found"}
            return 200, {"permission": row[0], "role_name": row[0], "user": json.loads(row[1])}
        if method == "GET" and tail.startswith("rules/branches/"):
            # https://docs.github.com/en/rest/repos/rules#get-rules-for-a-branch
            if self.plan_gated_branch_rules:
                # The message GitHub returns when rulesets are outside the plan.
                return 403, {
                    "message": (
                        "Upgrade to GitHub Pro or make this repository public "
                        "to enable this feature"
                    ),
                    "documentation_url": (
                        "https://docs.github.com/rest/repos/rules#get-rules-for-a-branch"
                    ),
                }
            # No ruleset on this fixture. HTTP 404 contributes no required names.
            return 404, {"message": "Not Found"}
        if method == "GET" and tail.startswith("branches/"):
            branch = tail.removeprefix("branches/")
            sha = self._find_ref(branch)
            if sha is None:
                return 404, {"message": "Branch not found"}
            return 200, {"name": branch, "commit": {"sha": sha}}
        if method == "GET" and tail.startswith("git/ref/heads/"):
            branch = tail.removeprefix("git/ref/heads/")
            sha = self._find_ref(branch)
            if sha is None:
                return 404, {"message": "Not Found"}
            return 200, {
                "ref": f"refs/heads/{branch}",
                "object": {"sha": sha, "type": "commit"},
            }
        if method == "GET" and tail.startswith("git/matching-refs/heads/"):
            # https://docs.github.com/en/rest/git/refs#list-matching-references
            branch_prefix = tail.removeprefix("git/matching-refs/heads/")
            refs = self._run(
                "git",
                "--git-dir",
                str(self._repository),
                "for-each-ref",
                "--format=%(refname) %(objectname)",
                "refs/heads/",
            ).decode()
            matches = []
            for line in refs.splitlines():
                ref, sha = line.split(" ", 1)
                if ref.startswith(f"refs/heads/{branch_prefix}"):
                    matches.append({"ref": ref, "object": {"sha": sha, "type": "commit"}})
            return 200, matches
        if method == "GET" and tail.startswith("git/commits/"):
            commit = self._commit(tail.removeprefix("git/commits/"))
            if commit is None:
                return 404, {"message": "Not Found"}
            return 200, commit
        if method == "GET" and tail.startswith("compare/"):
            # https://docs.github.com/en/rest/commits/commits#compare-two-commits
            base, _, head = tail.removeprefix("compare/").partition("...")
            compared = self._compare(base, head)
            if compared is None:
                return 404, {"message": "Not Found"}
            return 200, compared
        if method == "GET" and tail.startswith("commits/"):
            if tail.endswith("/check-runs"):
                runs = self._checks(tail.removeprefix("commits/").removesuffix("/check-runs"))
                return 200, {"total_count": len(runs), "check_runs": self._page(runs, query)}
            if tail.endswith("/status") or tail.endswith("/statuses"):
                now = _date(self.recording["epoch"]) + timedelta(seconds=self._seconds())
                statuses = [
                    row for row in self.recording["statuses"] if _date(row["created_at"]) <= now
                ]
                if tail.endswith("/statuses"):
                    return 200, self._page(statuses, query)
                state = (
                    "pending"
                    if not statuses or any(row["state"] == "pending" for row in statuses)
                    else "failure"
                    if any(row["state"] in {"failure", "error"} for row in statuses)
                    else "success"
                )
                return 200, {"state": state, "statuses": statuses, "total_count": len(statuses)}
        if method == "GET" and tail.startswith("check-runs/") and tail.endswith("/annotations"):
            return 200, []
        if tail == "issues/comments" and method == "GET":
            return 200, self._page(self._rows("comment"), query)
        if tail.startswith("issues/comments/"):
            identifier = int(tail.split("/")[-1])
            comment = self._get("comment", identifier)
            if comment is None:
                return 404, {"message": "Not Found"}
            if method == "PATCH":
                comment.update(body=body["body"], updated_at=_utc())
                self._put("comment", identifier, comment)
            if method in {"GET", "PATCH"}:
                return 200, comment
        if tail == "issues":
            if method == "GET":
                issues = self._rows("issue")
                labels = set(query.get("labels", [""])[0].split(",")) - {""}
                state = query.get("state", ["open"])[0]
                return 200, self._page(
                    [
                        row
                        for row in issues
                        if (state == "all" or row["state"] == state)
                        and labels <= {label["name"] for label in row["labels"]}
                    ],
                    query,
                )
            if method == "POST":
                fault = self._take_fault("issue_create")
                if fault is not None and fault[0] == "refuse":
                    return fault[1], {"message": "Server Error"}

                def build(number: int) -> dict[str, Any]:
                    issue = self._issue(
                        number, body["title"], body.get("body", ""), body.get("labels", [])
                    )
                    issue.update(user=BOT, performed_via_github_app={"id": 51})
                    return issue

                issue = self._insert_new("issue", build)
                for label in issue["labels"]:
                    self._label_event(issue["number"], label["name"], "labeled", BOT)
                return self._faulted(fault, 201, issue)
        if tail.startswith("issues/"):
            parts = tail.split("/")
            number = int(parts[1])
            existing_issue = self._get("issue", number)
            suffix = "/".join(parts[2:])
            # A pull request's conversation is its issue comment list, though
            # no issue row backs the number.
            # https://docs.github.com/en/rest/issues/comments#list-issue-comments
            on_pull = (
                existing_issue is None
                and suffix == "comments"
                and self._get("pull", number) is not None
            )
            if existing_issue is None and not on_pull:
                return 404, {"message": "Not Found"}
            issue = existing_issue or {}
            if not suffix and method in {"GET", "PATCH"}:
                if method == "PATCH":
                    issue.update(
                        {
                            key: value
                            for key, value in body.items()
                            if key in {"title", "body", "state"}
                        }
                    )
                    self._put("issue", number, issue)
                return 200, issue
            if suffix == "events" and method == "GET":
                return 200, self._page(
                    [row for row in self._rows("event") if row["issue_number"] == number], query
                )
            if suffix == "labels" and method in {"GET", "POST", "PUT"}:
                if method != "GET":
                    labels = body["labels"] if isinstance(body, dict) else body
                    previous = {label["name"] for label in issue["labels"]}
                    existing = (
                        [] if method == "PUT" else [label["name"] for label in issue["labels"]]
                    )
                    issue["labels"] = [
                        {"name": label} for label in dict.fromkeys(existing + labels)
                    ]
                    self._put("issue", number, issue)
                    current = {label["name"] for label in issue["labels"]}
                    for label in sorted(current - previous):
                        self._label_event(number, label, "labeled", actor)
                    for label in sorted(previous - current):
                        self._label_event(number, label, "unlabeled", actor)
                return 200, issue["labels"]
            if suffix.startswith("labels/") and method == "DELETE":
                removed = suffix.removeprefix("labels/")
                was_present = any(label["name"] == removed for label in issue["labels"])
                issue["labels"] = [
                    label
                    for label in issue["labels"]
                    if label["name"] != suffix.removeprefix("labels/")
                ]
                self._put("issue", number, issue)
                if was_present:
                    self._label_event(number, removed, "unlabeled", BOT)
                return 200, issue["labels"]
            if suffix == "comments":
                if method == "GET":
                    return 200, self._page(
                        [row for row in self._rows("comment") if row["issue_number"] == number],
                        query,
                    )
                if method == "POST":
                    fault = self._take_fault("comment_create")
                    if fault is not None and fault[0] == "refuse":
                        return fault[1], {"message": "Server Error"}

                    kind = "issues" if existing_issue else "pull"

                    def build(identifier: int) -> dict[str, Any]:
                        return {
                            "id": identifier,
                            "body": body["body"],
                            "issue_number": number,
                            "user": BOT,
                            "performed_via_github_app": {"id": 51},
                            "created_at": _utc(),
                            "updated_at": _utc(),
                            "issue_url": f"{self.base_url}{prefix}/issues/{number}",
                            "html_url": (
                                f"{self.base_url}/{REPOSITORY}/{kind}"
                                f"/{number}#issuecomment-{identifier}"
                            ),
                        }

                    comment = self._insert_new("comment", build)
                    return self._faulted(fault, 201, comment)
        if tail == "pulls/comments" and method == "GET":
            return 200, []
        if tail == "pulls":
            if method == "GET":
                pulls = [self._fresh_pull(row) for row in self._rows("pull")]
                for key in ("state", "head", "base"):
                    if key in query and query[key][0] != "all":
                        value = query[key][0].split(":")[-1]
                        pulls = [
                            row
                            for row in pulls
                            if (row[key] if key == "state" else row[key]["ref"]) == value
                        ]
                return 200, self._page(pulls, query)
            if method == "POST":
                repository = self._repository_row()
                # Resolve git refs before the write lock. _insert_new holds that
                # lock only for the id allocation and the insert.
                resolved = self._fresh_pull(
                    {
                        "head": {"ref": body["head"].split(":")[-1], "repo": repository},
                        "base": {"ref": body["base"], "repo": repository},
                    }
                )

                def build(number: int) -> dict[str, Any]:
                    return {
                        "id": number,
                        "node_id": f"PR_stub{number}",
                        "number": number,
                        "state": "open",
                        "merged": False,
                        "merged_at": None,
                        "draft": False,
                        "updated_at": _utc(),
                        "title": body["title"],
                        "body": body.get("body", ""),
                        "user": BOT,
                        "html_url": f"{self.base_url}/{REPOSITORY}/pull/{number}",
                        "head": resolved["head"],
                        "base": resolved["base"],
                    }

                return 201, self._insert_new("pull", build)
        if tail.startswith("pulls/"):
            parts = tail.split("/")
            number = int(parts[1])
            if len(parts) == 3 and parts[2] in {"comments", "reviews"} and method == "GET":
                return 200, []
            existing_pull = self._get("pull", number)
            if existing_pull is None:
                return 404, {"message": "Not Found"}
            pull = existing_pull
            if len(parts) == 3 and parts[2] == "files" and method == "GET":
                fresh = self._fresh_pull(pull)
                files = (
                    self._run(
                        "git",
                        "--git-dir",
                        str(self._repository),
                        "diff",
                        "--name-only",
                        fresh["base"]["sha"],
                        fresh["head"]["sha"],
                    )
                    .decode()
                    .splitlines()
                )
                return 200, self._page(
                    [{"filename": name, "status": "modified"} for name in files], query
                )
            if len(parts) == 2 and method in {"GET", "PATCH"}:
                if method == "PATCH":
                    pull.update(
                        {
                            key: value
                            for key, value in body.items()
                            if key in {"title", "body", "state"}
                        }
                        | {"updated_at": _utc()}
                    )
                    self._put("pull", number, pull)
                fresh = self._fresh_pull(pull)
                if method == "GET" and fresh["state"] == "open":
                    merge = subprocess.run(
                        [
                            "git",
                            "--git-dir",
                            str(self._repository),
                            "merge-tree",
                            "--write-tree",
                            fresh["base"]["sha"],
                            fresh["head"]["sha"],
                        ],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=30,
                        check=False,
                    )
                    fresh["mergeable"] = {0: True, 1: False}.get(merge.returncode)
                    if merge.returncode == 1:
                        fresh["mergeable_state"] = "dirty"
                return 200, fresh
        return None

    def _fresh_pull(self, row: dict[str, Any]) -> dict[str, Any]:
        row = dict(row)
        for key in ("head", "base"):
            row[key] = {**row[key], "sha": self._ref(row[key]["ref"])}
        return row

    @staticmethod
    def _page(rows: list[Any], query: dict[str, list[str]]) -> list[Any]:
        size = min(int(query.get("per_page", ["30"])[0]), 100)
        offset = (int(query.get("page", ["1"])[0]) - 1) * size
        return rows[offset : offset + size]


def capture(repository: str, pull_request: int, output: Path) -> None:
    """Capture only public upstream lifecycle metadata through authenticated gh."""
    if repository != "curie-eng/curie":
        raise ValueError("capture accepts only the public curie-eng/curie repository")

    def api(path: str, paginate: bool = False) -> Any:
        command = ["gh", "api", path]
        if paginate:
            command += ["--paginate", "--slurp"]
        return json.loads(
            subprocess.run(command, capture_output=True, text=True, check=True, timeout=120).stdout
        )

    pull = api(f"repos/{repository}/pulls/{pull_request}")
    sha = pull["head"]["sha"]
    pages = api(f"repos/{repository}/commits/{sha}/check-runs?per_page=100&filter=latest", True)
    checks = [
        {
            key: run[key]
            for key in ("id", "name", "status", "conclusion", "started_at", "completed_at")
        }
        | {"app": {"slug": run["app"]["slug"]}}
        for page in pages
        for run in page["check_runs"]
    ]
    if not checks or any(not row["started_at"] or not row["completed_at"] for row in checks):
        raise ValueError("capture requires completed checks with lifecycle timestamps")
    status_pages = api(f"repos/{repository}/commits/{sha}/statuses?per_page=100", True)
    statuses = [
        {key: row[key] for key in ("id", "context", "state", "created_at", "updated_at")}
        for page in status_pages
        for row in page
    ]
    recording = {
        "version": 1,
        "source": {
            "repository": repository,
            "pull_request": pull_request,
            "head_sha": sha,
            "captured_at": _utc(),
            "method": "completed-check-lifecycle",
        },
        "epoch": min(row["started_at"] for row in checks),
        "check_runs": checks,
        "statuses": statuses,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(recording, indent=2) + "\n")


def main(stub_type: type[GithubStub] = GithubStub) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="Serve recorded GitHub behavior over trusted TLS")
    serve.add_argument("--root", type=Path, required=True)
    serve.add_argument(
        "--recording", type=Path, default=Path(__file__).parent / "recordings/curie-pr-3400.json"
    )
    serve.add_argument("--seed-tree", type=Path, required=True)
    serve.add_argument("--issue-file", type=Path, required=True)
    serve.add_argument("--host", default="127.0.0.1", help="Advertised DNS name or IP address")
    serve.add_argument("--bind", help="Listening IP address, defaults to the advertised host")
    serve.add_argument("--port", type=int, default=0)
    record = commands.add_parser(
        "capture", help="Capture safe check lifecycle metadata from a public pull request"
    )
    record.add_argument("--repository", default="curie-eng/curie")
    record.add_argument("--pull-request", type=int, required=True)
    record.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "capture":
            capture(args.repository, args.pull_request, args.output)
            return 0
        stub = stub_type(
            args.root,
            json.loads(args.recording.read_text()),
            args.host,
            args.port,
            seed_tree=args.seed_tree,
            issue_file=args.issue_file,
            bind=args.bind,
        )
        stop = threading.Event()
        for signum in (signal.SIGINT, signal.SIGTERM):
            signal.signal(signum, lambda _signal, _frame: stop.set())
        try:
            stub.start()
            stub._real_start = time.monotonic()
            print(
                json.dumps(
                    {
                        "base_url": stub.base_url,
                        "clone_url": stub.clone_url,
                        "ca_file": str(stub.ca_file),
                    }
                ),
                flush=True,
            )
            while not stop.wait(0.2) and not stub.unknown_requests:
                pass
        finally:
            stub.close()
        return 0
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"github-stub: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
