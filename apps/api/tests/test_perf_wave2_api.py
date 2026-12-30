"""Unit tests for Wave 2 API performance optimizations."""

from __future__ import annotations

import asyncio
import io
import json
import subprocess
import tarfile
import threading
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from curie_api import commitpoller, gitflow, github_app, transcripts
from curie_api.config import Settings, get_settings
from curie_api.crud import agents as crud_agents
from curie_api.crud import deployments as crud_deployments
from curie_api.crud import versions as crud_versions
from curie_api.models import Agent, AgentVersion, Deployment, Environment, ThreadTranscript
from curie_api.routers import state as state_router
from fastapi import HTTPException

_REAL_HTTPX_CLIENT = httpx.Client


def _make_bundle_tar(extra_files: dict[str, bytes] | None = None) -> bytes:
    files: dict[str, bytes] = {
        ".claude-plugin/plugin.json": json.dumps(
            {"name": "acme-bot", "version": "0.1.0", "description": "test bundle"}
        ).encode("utf-8"),
        "skills/acme-bot/SKILL.md": b"---\nname: acme-bot\ndescription: test\n---\nhello\n",
    }
    if extra_files:
        files.update(extra_files)
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:") as tf:
        for rel, content in files.items():
            info = tarfile.TarInfo(rel)
            info.size = len(content)
            tf.addfile(info, io.BytesIO(content))
    return buf.getvalue()


# --------------------------------------------------------------------------- #
# 1. routers/state.py: non-ASCII UTF-8 upper bound & off-loop fallback
# --------------------------------------------------------------------------- #


def test_utf8_upper_bound_dominates_ensure_ascii_json_size() -> None:
    samples = [
        "plain ascii 123 !@#",
        "\x01\x08\x09\x0a\x0c\x0d\x1f",
        "cafe\u00e9 \u00df \u00f1 \u07ff",
        "quotes \u2018\u2019 \u201c\u201d dash \u2014 cjk \u4e2d\u6587 \u0800 \uffff",
        "emoji \U0001f680 \U0001f389 \U00010000 \U0010ffff",
        {"text": "hi \U0001f680 \u2014 caf\u00e9", "nested": [1, True, None, "\u4e2d"]},
    ]
    for value in samples:
        exact = transcripts.json_size(value)
        pg_text = json.dumps(value, ensure_ascii=False, separators=(", ", ": "))
        octets = len(pg_text.encode("utf-8"))
        chars = len(pg_text)
        upper = 5 * octets - 4 * chars
        assert upper >= exact, (value, exact, upper)


def test_enforce_caps_skips_sibling_fetch_for_non_ascii_under_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    siblings = [
        ("s1", {"msg": "shipped \U0001f680 caf\u00e9 \u201cquote\u201d"}),
        ("s2", {"msg": "notes \u4e2d\u6587 \u00e9\u00e9"}),
    ]
    pg_texts = [json.dumps(v, ensure_ascii=False, separators=(", ", ": ")) for _, v in siblings]
    total_octets = sum(len(t.encode("utf-8")) for t in pg_texts)
    total_chars = sum(len(t) for t in pg_texts)

    executed: list[str] = []

    class _FakeResult:
        def __init__(self, row: tuple[int, int, bool]) -> None:
            self._row = row

        def one(self) -> tuple[int, int, bool]:
            return self._row

    class _FakeSession:
        async def execute(self, stmt: Any) -> _FakeResult:
            sql = str(stmt)
            executed.append(sql)
            assert "octet_length" in sql.lower()
            return _FakeResult((total_octets, total_chars, False))

        async def scalar(self, _stmt: Any) -> str:
            return "existing-ns"

    sized: list[Any] = []
    real_size = transcripts.json_size

    def spy_size(val: Any) -> int:
        sized.append(val)
        return real_size(val)

    monkeypatch.setattr(state_router, "_json_size", spy_size)
    get_settings().state_max_namespace_bytes = 10_000
    try:
        incoming = {"msg": "new write \U0001f680"}
        asyncio.run(
            state_router.enforce_caps(
                _FakeSession(),  # type: ignore[arg-type]
                uuid.uuid4(),
                None,
                "existing-ns",
                "k-new",
                incoming,
            )
        )
    finally:
        get_settings.cache_clear()

    assert len(executed) == 1, "must not fetch sibling JSONB payloads when under upper bound"
    assert sized == [incoming], "must not serialize sibling payloads on the fast path"


def test_enforce_caps_falls_back_off_loop_for_tight_non_ascii_and_del(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _run_with_siblings(
        siblings: list[tuple[str, Any]],
        incoming: Any,
        cap: int,
        *,
        has_del: bool = False,
    ) -> tuple[list[int], int]:
        pg_texts = [json.dumps(v, ensure_ascii=False, separators=(", ", ": ")) for _, v in siblings]
        total_octets = sum(len(t.encode("utf-8")) for t in pg_texts)
        total_chars = sum(len(t) for t in pg_texts)

        class _AggResult:
            def one(self) -> tuple[int, int, bool]:
                return (total_octets, total_chars, has_del)

        class _RowsResult:
            def all(self) -> list[tuple[str, Any]]:
                return list(siblings)

        class _FakeSession:
            def __init__(self) -> None:
                self.calls = 0

            async def execute(self, _stmt: Any) -> Any:
                self.calls += 1
                return _AggResult() if self.calls == 1 else _RowsResult()

            async def scalar(self, _stmt: Any) -> str:
                return "ns"

        measure_tids: list[int] = []
        real_measure = state_router._measure_sibling_sizes

        def spy_measure(rows: Any) -> dict[str, int]:
            measure_tids.append(threading.get_ident())
            return real_measure(rows)

        monkeypatch.setattr(state_router, "_measure_sibling_sizes", spy_measure)
        get_settings().state_max_namespace_bytes = cap
        try:
            async def invoke() -> int:
                loop_tid = threading.get_ident()
                await state_router.enforce_caps(
                    _FakeSession(),  # type: ignore[arg-type]
                    uuid.uuid4(),
                    None,
                    "ns",
                    "incoming",
                    incoming,
                )
                return loop_tid

            loop_tid = asyncio.run(invoke())
            return measure_tids, loop_tid
        finally:
            get_settings.cache_clear()

    # Case A: 3-byte CJK chars whose upper bound (11 bytes/char) exceeds cap while
    # exact ensure_ascii size (6 bytes/char) fits -> accepted after off-loop exact check.
    cjk = "\u4e2d" * 4  # exact = 2 + 24 = 26, octets = 14, chars = 6, upper = 70 - 24 = 46
    assert transcripts.json_size(cjk) == 26
    tids, loop_tid = _run_with_siblings([("s0", cjk)], "a", cap=30)
    assert tids and tids[0] != loop_tid

    # Case B: 2-byte accented chars exactly over cap -> 413 with exact byte count.
    with pytest.raises(HTTPException) as over_exc:
        _run_with_siblings([("u0", "\u00e9" * 3)], "a", cap=20)
    assert over_exc.value.status_code == 413
    assert "would be 23 bytes" in str(over_exc.value.detail)
    assert "largest key 'u0' is 20 bytes" in str(over_exc.value.detail)

    # Case C: DEL (0x7f) expands from 1 UTF-8 byte to 6 bytes (\u007f) under ensure_ascii.
    # Upper bound is 5*5 - 4*5 = 5, incoming "a" is 3 (5 + 3 = 8 <= 10), yet exact is 20 + 3 = 23.
    del_sibling = "\x7f" * 3
    assert transcripts.json_size(del_sibling) == 20
    with pytest.raises(HTTPException) as del_exc:
        _run_with_siblings([("d0", del_sibling)], "a", cap=10, has_del=True)
    assert del_exc.value.status_code == 413
    assert "would be 23 bytes" in str(del_exc.value.detail)


# --------------------------------------------------------------------------- #
# 2. transcripts.py: off-loop JSON sizing & zero TOAST refresh
# --------------------------------------------------------------------------- #


def test_transcript_append_and_put_offload_sizing_and_avoid_refresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_id = uuid.uuid4()
    t1 = datetime(2026, 12, 1, 12, 0, 0)
    t2 = datetime(2026, 12, 1, 12, 1, 0)
    exp1 = datetime(2026, 12, 31, 12, 0, 0, tzinfo=UTC)
    exp2 = datetime(2026, 12, 31, 12, 1, 0, tzinfo=UTC)

    size_tids: list[int] = []
    real_json_size = transcripts.json_size

    def spy_json_size(val: Any) -> int:
        size_tids.append(threading.get_ident())
        return real_json_size(val)

    monkeypatch.setattr(transcripts, "json_size", spy_json_size)

    class _ReturningResult:
        def __init__(self, row: tuple[Any, ...]) -> None:
            self._row = row

        def one(self) -> tuple[Any, ...]:
            return self._row

    class _RecordingSession:
        def __init__(self, returning_rows: list[tuple[Any, ...]]) -> None:
            self._returning = list(returning_rows)
            self.executed_sql: list[str] = []
            self.commits = 0
            self.refreshes = 0

        async def execute(self, stmt: Any) -> _ReturningResult:
            self.executed_sql.append(str(stmt))
            return _ReturningResult(self._returning.pop(0))

        async def commit(self) -> None:
            self.commits += 1

        async def refresh(self, *_args: Any, **_kwargs: Any) -> None:
            self.refreshes += 1
            raise AssertionError("session.refresh must not re-fetch transcript JSONB")

    async def exercise() -> None:
        loop_tid = threading.get_ident()
        locked_row: list[ThreadTranscript | None] = [None]

        async def fake_get_locked(*_args: Any) -> ThreadTranscript | None:
            return locked_row[0]

        monkeypatch.setattr(transcripts, "_get_locked", fake_get_locked)

        # 1. Append insert (row absent)
        item1 = {"record_id": "r-1", "text": "hello"}
        sess1 = _RecordingSession([(t1, t1, exp1)])
        inserted = await transcripts.append(
            sess1,  # type: ignore[arg-type]
            agent_id,
            None,
            "thread-1",
            item1,
            None,
        )
        assert sess1.commits == 1
        assert sess1.refreshes == 0
        assert len(sess1.executed_sql) == 1
        sql_insert = sess1.executed_sql[0].lower()
        assert "insert into" in sql_insert and "returning" in sql_insert
        assert "value" not in sql_insert.split("returning", 1)[1]
        assert inserted.value == [item1]
        assert inserted.version == 1
        assert inserted.created_at == t1
        assert inserted.updated_at == t1
        assert inserted.expires_at == exp1
        assert len(size_tids) == 1 and size_tids[0] != loop_tid

        # 2. Append update (row exists, new record_id)
        locked_row[0] = inserted
        item2 = {"record_id": "r-2", "text": "world"}
        sess2 = _RecordingSession([(t2, exp2)])
        updated = await transcripts.append(
            sess2,  # type: ignore[arg-type]
            agent_id,
            None,
            "thread-1",
            item2,
            None,
        )
        assert updated is inserted
        assert sess2.commits == 1
        assert sess2.refreshes == 0
        sql_update = sess2.executed_sql[0].lower()
        assert "update" in sql_update and "returning" in sql_update
        assert "value" not in sql_update.split("returning", 1)[1]
        assert updated.value == [item1, item2]
        assert updated.version == 2
        assert updated.updated_at == t2
        assert updated.expires_at == exp2
        assert len(size_tids) == 2 and size_tids[1] != loop_tid

        # 3. Append replay (existing record_id): no refresh, no write SQL, no json_size
        sess3 = _RecordingSession([])
        replayed = await transcripts.append(
            sess3,  # type: ignore[arg-type]
            agent_id,
            None,
            "thread-1",
            item1,
            None,
        )
        assert replayed is updated
        assert sess3.commits == 1
        assert sess3.refreshes == 0
        assert sess3.executed_sql == []
        assert len(size_tids) == 2

        # 4. Put update (CAS match): off-loop sizing, RETURNING without value, no refresh
        t3 = t2 + timedelta(seconds=30)
        exp3 = exp2 + timedelta(seconds=30)
        sess4 = _RecordingSession([(t3, exp3)])
        replaced = await transcripts.put(
            sess4,  # type: ignore[arg-type]
            agent_id,
            None,
            "thread-1",
            [{"compacted": True}],
            expected_version=2,
        )
        assert replaced.value == [{"compacted": True}]
        assert replaced.version == 3
        assert replaced.updated_at == t3
        assert sess4.commits == 1
        assert sess4.refreshes == 0
        assert len(size_tids) == 3 and size_tids[2] != loop_tid

    asyncio.run(exercise())


# --------------------------------------------------------------------------- #
# 3. gitflow.py: release read tx before slow I/O & shallow single-branch clone
# --------------------------------------------------------------------------- #


def test_process_push_releases_read_transaction_before_clone_s3_and_eval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = "acme-corp/acme-bot"
    sha = "a" * 40
    clone_url = f"https://github.com/{repo}.git"
    agent = Agent(id=uuid.uuid4(), name="acme-dev", repo_full_name=repo, approval_routes={})
    version = AgentVersion(
        id=uuid.uuid4(),
        agent_id=agent.id,
        version_label=sha[:12],
        created_by="git-flow",
        commit_sha=sha,
    )
    deployment = Deployment(
        id=uuid.uuid4(),
        agent_id=agent.id,
        version_id=version.id,
        environment=Environment.dev,
        commit_sha=sha,
    )
    archive = _make_bundle_tar()

    class _TxSession:
        def __init__(self) -> None:
            self._in_tx = False
            self.commits = 0

        def begin_read(self) -> None:
            self._in_tx = True

        def in_transaction(self) -> bool:
            return self._in_tx

        async def commit(self) -> None:
            self.commits += 1
            self._in_tx = False

    session = _TxSession()
    observed_tx: dict[str, bool] = {}

    async def fake_get_agents(
        sess: Any, _full_name: str, *, tenant_id: uuid.UUID | None
    ) -> list[Agent]:
        sess.begin_read()
        return [agent]

    async def fake_get_version_by_commit(sess: Any, *_args: Any, **_kwargs: Any) -> None:
        sess.begin_read()
        return None

    async def fake_create_version_row(sess: Any, *_args: Any, **_kwargs: Any) -> AgentVersion:
        # Mirrors crud_versions.create_version_row: commit() followed by refresh() re-opens read tx.
        sess.begin_read()
        return version

    async def fake_attach_bundle(
        sess: Any, ver: AgentVersion, key: str, digest: str
    ) -> AgentVersion:
        ver.bundle_ref = key
        ver.bundle_sha256 = digest
        sess.begin_read()
        return ver

    async def fake_create_deployment_row(sess: Any, *_args: Any, **_kwargs: Any) -> Deployment:
        # Mirrors crud_deployments.create_deployment_row: refresh() leaves a read tx open.
        sess.begin_read()
        return deployment

    def fake_clone(*_args: Any, **_kwargs: Any) -> bytes:
        observed_tx["clone_and_archive"] = session.in_transaction()
        return archive

    class _Store:
        async def put(self, _key: str, _data: bytes, _content_type: str) -> None:
            observed_tx["store_put"] = session.in_transaction()

    class _EvalQueue:
        async def enqueue(self, _job: Any) -> str:
            observed_tx["eval_enqueue"] = session.in_transaction()
            return "0-1"

    monkeypatch.setattr(crud_agents, "get_agents_by_repo", fake_get_agents)
    monkeypatch.setattr(crud_versions, "get_version_by_commit", fake_get_version_by_commit)
    monkeypatch.setattr(crud_versions, "create_version_row", fake_create_version_row)
    monkeypatch.setattr(crud_versions, "attach_bundle", fake_attach_bundle)
    monkeypatch.setattr(crud_deployments, "create_deployment_row", fake_create_deployment_row)
    monkeypatch.setattr(gitflow, "clone_and_archive", fake_clone)

    result = asyncio.run(
        gitflow.process_push(
            session,  # type: ignore[arg-type]
            _Store(),  # type: ignore[arg-type]
            Settings(github_clone_base="https://github.com"),
            _EvalQueue(),  # type: ignore[arg-type]
            {
                "ref": "refs/heads/dev",
                "after": sha,
                "repository": {"full_name": repo, "clone_url": clone_url},
            },
        )
    )

    assert result.status == "deployed"
    assert result.agent_id == agent.id
    assert result.version_id == version.id
    assert result.deployment_id == deployment.id
    assert observed_tx == {
        "clone_and_archive": False,
        "store_put": False,
        "eval_enqueue": False,
    }


def test_process_push_releases_read_transaction_before_prod_store_get(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = "acme-corp/acme-bot"
    sha = "b" * 40
    clone_url = f"https://github.com/{repo}.git"
    agent = Agent(id=uuid.uuid4(), name="acme-prod", repo_full_name=repo, approval_routes={})
    prebuilt = AgentVersion(
        id=uuid.uuid4(),
        agent_id=agent.id,
        version_label=sha[:12],
        created_by="git-flow",
        commit_sha=sha,
        bundle_ref=f"bundles/{agent.id}/prebuilt.tar",
        bundle_sha256="c" * 64,
    )
    deployment = Deployment(
        id=uuid.uuid4(),
        agent_id=agent.id,
        version_id=prebuilt.id,
        environment=Environment.prod,
        commit_sha=sha,
    )
    archive = _make_bundle_tar()

    class _TxSession:
        def __init__(self) -> None:
            self._in_tx = False

        def begin_read(self) -> None:
            self._in_tx = True

        def in_transaction(self) -> bool:
            return self._in_tx

        async def commit(self) -> None:
            self._in_tx = False

    session = _TxSession()
    tx_during_store_get: list[bool] = []

    async def fake_get_agents(
        sess: Any, _full_name: str, *, tenant_id: uuid.UUID | None
    ) -> list[Agent]:
        sess.begin_read()
        return [agent]

    async def fake_get_version_by_commit(sess: Any, *_args: Any, **_kwargs: Any) -> AgentVersion:
        sess.begin_read()
        return prebuilt

    async def fake_create_deployment_row(sess: Any, *_args: Any, **_kwargs: Any) -> Deployment:
        sess.begin_read()
        return deployment

    class _Store:
        async def get(self, _key: str) -> bytes:
            tx_during_store_get.append(session.in_transaction())
            return archive

    monkeypatch.setattr(crud_agents, "get_agents_by_repo", fake_get_agents)
    monkeypatch.setattr(crud_versions, "get_version_by_commit", fake_get_version_by_commit)
    monkeypatch.setattr(crud_deployments, "create_deployment_row", fake_create_deployment_row)

    result = asyncio.run(
        gitflow.process_push(
            session,  # type: ignore[arg-type]
            _Store(),  # type: ignore[arg-type]
            Settings(github_clone_base="https://github.com"),
            object(),  # type: ignore[arg-type]
            {
                "ref": "refs/heads/main",
                "after": sha,
                "repository": {"full_name": repo, "clone_url": clone_url},
            },
        )
    )

    assert result.status == "promoted"
    assert tx_during_store_get == [False]


def _run_git(cwd: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def test_clone_and_archive_shallow_tip_unshallow_ancestor_and_reject_pull_only(
    tmp_path: Path,
) -> None:
    repo = "acme-corp/acme-bot"
    base = tmp_path / "remotes"
    work = tmp_path / "work"
    bare = base / f"{repo}.git"
    work.mkdir()
    bare.parent.mkdir(parents=True)

    _run_git(work, "init", "-q", "-b", "dev")
    (work / "ver.txt").write_text("v1\n")
    _run_git(work, "add", ".")
    _run_git(work, "commit", "-q", "-m", "v1")
    sha_ancestor = _run_git(work, "rev-parse", "HEAD")

    (work / "ver.txt").write_text("v2\n")
    _run_git(work, "add", ".")
    _run_git(work, "commit", "-q", "-m", "v2")
    sha_tip = _run_git(work, "rev-parse", "HEAD")

    _run_git(work, "checkout", "-q", "-b", "pr-branch")
    (work / "ver.txt").write_text("pr-only\n")
    _run_git(work, "add", ".")
    _run_git(work, "commit", "-q", "-m", "pr-only")
    sha_pull = _run_git(work, "rev-parse", "HEAD")

    _run_git(work, "checkout", "-q", "dev")
    _run_git(tmp_path, "clone", "--quiet", "--mirror", str(work), str(bare))
    _run_git(work, "push", "--quiet", str(bare), f"{sha_pull}:refs/pull/1/head")

    settings = Settings(github_clone_base=f"file://{base}")
    url = f"file://{bare}"

    # 1. Branch tip: shallow clone succeeds in 3 subprocess calls with no unshallow.
    real_run = subprocess.run
    tip_calls: list[list[str]] = []

    def spy_run(argv: list[str], *args: Any, **kwargs: Any) -> Any:
        tip_calls.append(list(argv))
        return real_run(argv, *args, **kwargs)

    with mock.patch("curie_api.gitflow.subprocess.run", side_effect=spy_run):
        tip_tar = gitflow.clone_and_archive(
            url, sha_tip, settings, repo_full_name=repo, ref="refs/heads/dev"
        )
    assert len(tip_calls) == 3
    assert "--depth=1" in tip_calls[0]
    assert "--single-branch" in tip_calls[0]
    assert "--branch=dev" in tip_calls[0]
    assert "--no-tags" in tip_calls[0]
    with tarfile.open(fileobj=io.BytesIO(tip_tar), mode="r:") as tf:
        extracted = tf.extractfile("ver.txt")
        assert extracted is not None and extracted.read() == b"v2\n"

    # 2. Ancestor behind tip: automatically unshallows and archives the ancestor commit.
    anc_tar = gitflow.clone_and_archive(
        url, sha_ancestor, settings, repo_full_name=repo, ref="refs/heads/dev"
    )
    with tarfile.open(fileobj=io.BytesIO(anc_tar), mode="r:") as tf:
        extracted = tf.extractfile("ver.txt")
        assert extracted is not None and extracted.read() == b"v1\n"

    # 3. Pull-only commit: still rejected as CommitNotOnBranch after unshallowing.
    with pytest.raises(gitflow.CommitNotOnBranch):
        gitflow.clone_and_archive(
            url, sha_pull, settings, repo_full_name=repo, ref="refs/heads/dev"
        )


def test_clone_and_archive_falls_back_to_mirror_when_shallow_is_unsupported() -> None:
    repo = "acme-corp/acme-bot"
    sha = "a" * 40
    settings = Settings(github_clone_base="https://github.com")
    url = f"https://github.com/{repo}.git"

    shallow_err = subprocess.CalledProcessError(
        128,
        ["git", "clone"],
        stderr=b"fatal: dumb http transport does not support shallow capabilities\n",
    )
    ok = subprocess.CompletedProcess(args=[], returncode=0, stdout=b"", stderr=b"")
    archived = subprocess.CompletedProcess(args=[], returncode=0, stdout=b"tar-data", stderr=b"")

    with mock.patch(
        "curie_api.gitflow.subprocess.run",
        side_effect=[shallow_err, ok, ok, archived],
    ) as run:
        data = gitflow.clone_and_archive(
            url, sha, settings, repo_full_name=repo, ref="refs/heads/dev"
        )

    assert data == b"tar-data"
    assert "--depth=1" in run.call_args_list[0].args[0]
    mirror_argv = run.call_args_list[1].args[0]
    assert "--mirror" in mirror_argv
    assert "http.followRedirects=false" in mirror_argv


# --------------------------------------------------------------------------- #
# 4. commitpoller.py & github_app.py: persistent httpx.Client reuse & shutdown
# --------------------------------------------------------------------------- #


def test_github_branch_tip_reuses_client_and_poller_closes_it_on_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created_clients: list[httpx.Client] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"sha": "a" * 40})

    def counting_client(*_args: Any, **_kwargs: Any) -> httpx.Client:
        client = _REAL_HTTPX_CLIENT(transport=httpx.MockTransport(handler))
        created_clients.append(client)
        return client

    monkeypatch.setattr("curie_api.commitpoller.httpx.Client", counting_client)

    class _Creds:
        def token_for(self, _repo: str) -> str:
            return "ghs_tok"

    tip = commitpoller.GitHubBranchTip(Settings(), _Creds())
    assert tip.sha_for("acme-corp/acme-bot", "dev") == "a" * 40
    assert tip.sha_for("acme-corp/acme-bot", "main") == "a" * 40
    assert tip.sha_for("acme-corp/acme-other", "dev") == "a" * 40
    assert len(created_clients) == 1
    assert not created_clients[0].is_closed

    async def run_and_cancel() -> None:
        poller = commitpoller.CommitPoller(
            session_factory=None,
            store=None,
            settings=Settings(),
            eval_queue=None,
            tips=tip,
            interval_seconds=60.0,
        )

        polled = asyncio.Event()

        async def noop_poll() -> list[commitpoller.Move]:
            polled.set()
            return []

        monkeypatch.setattr(poller, "poll_once", noop_poll)
        task = asyncio.create_task(poller.run_forever())
        await asyncio.wait_for(polled.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run_and_cancel())
    assert created_clients[0].is_closed

    # Subsequent call after close cleanly creates a new client.
    assert tip.sha_for("acme-corp/acme-bot", "dev") == "a" * 40
    assert len(created_clients) == 2
    tip.close()
    assert created_clients[1].is_closed


def test_github_credentials_reuses_http_client_and_respects_monkeypatch_swap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode()

    created_first: list[httpx.Client] = []
    requests_seen = 0

    def handler_one(request: httpx.Request) -> httpx.Response:
        nonlocal requests_seen
        requests_seen += 1
        path = request.url.path
        if path == "/app":
            return httpx.Response(200, json={"slug": "acme-app"})
        if path.endswith("/installation"):
            return httpx.Response(200, json={"id": 4242})
        if path.endswith("/access_tokens"):
            return httpx.Response(
                201, json={"token": f"ghs_{requests_seen}", "expires_at": "2999-01-01T00:00:00Z"}
            )
        return httpx.Response(404, json={})

    def client_factory_one(*_args: Any, **_kwargs: Any) -> httpx.Client:
        client = _REAL_HTTPX_CLIENT(transport=httpx.MockTransport(handler_one))
        created_first.append(client)
        return client

    monkeypatch.setattr("curie_api.github_app.httpx.Client", client_factory_one)
    creds = github_app.GitHubCredentials(
        auth=github_app.GitHubAuth.from_settings(
            Settings(github_app_id="12345", github_app_private_key=pem)
        )
    )

    assert creds.token_for("acme-corp/acme-bot").startswith("ghs_")
    assert creds.token_for("acme-corp/acme-other").startswith("ghs_")
    assert creds.app_slug() == "acme-app"
    inst_id, token = creds.fresh_installation_token("acme-corp/acme-bot", 4242)
    assert inst_id == 4242
    assert token.startswith("ghs_")
    assert requests_seen == 6
    assert len(created_first) == 1
    assert not created_first[0].is_closed

    # Swapping httpx.Client constructor replaces and closes the prior client.
    created_second: list[httpx.Client] = []

    def client_factory_two(*_args: Any, **_kwargs: Any) -> httpx.Client:
        client = _REAL_HTTPX_CLIENT(transport=httpx.MockTransport(handler_one))
        created_second.append(client)
        return client

    monkeypatch.setattr("curie_api.github_app.httpx.Client", client_factory_two)
    inst_id2, _ = creds.fresh_installation_token("acme-corp/acme-bot", 4242)
    assert inst_id2 == 4242
    assert created_first[0].is_closed
    assert len(created_second) == 1

    creds.close()
    assert created_second[0].is_closed
