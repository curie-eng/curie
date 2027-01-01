"""Console skill edits: a new version from the deployed one, nothing else changed.

Runs against the real object store and Postgres from the compose stack.
"""

import asyncio
import io
import stat
import struct
import tarfile
import threading
import uuid
import zipfile
from typing import Any

import asyncpg
import pytest
from curie_api import bundles, deploy
from curie_api.config import get_settings
from sqlalchemy import make_url

SKILL = "---\nname: {name}\ndescription: does {name} things\n---\n\n# {name}\n"
EDITED = SKILL.format(name="alpha") + "\nAn added rule.\n"
SKILL_PATH = "skills/alpha/SKILL.md"
BINARY = bytes(range(256)) * 4

# path -> (bytes, unix mode)
MEMBERS: dict[str, tuple[bytes, int]] = {
    ".claude-plugin/plugin.json": (b'{"name": "demo-plugin", "version": "0.1.0"}', 0o644),
    ".mcp.json": (
        b'{"mcpServers": {"notes": {"command": "python3", "args": ["scripts/notes.py"]}}}',
        0o644,
    ),
    "README.md": (b"# Demo\r\nCRLF stays.\r\n", 0o644),
    "scripts/notes.py": (b"#!/usr/bin/env python3\nprint('notes')\n", 0o755),
    SKILL_PATH: (SKILL.format(name="alpha").encode(), 0o644),
    "skills/alpha/references/deep/table.md": (b"| a | b |\n", 0o644),
    "skills/alpha/assets/logo.bin": (BINARY, 0o644),
    "skills/beta/SKILL.md": (SKILL.format(name="beta").encode(), 0o644),
    "evals/cases.json": (b"[]", 0o644),
}


def _pack_tar(mode: str, top: str) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode=mode) as tf:  # type: ignore[call-overload]
        for path, (body, unix_mode) in MEMBERS.items():
            info = tarfile.TarInfo(f"{top}{path}")
            info.size, info.mode, info.mtime = len(body), unix_mode, 1_700_000_000
            info.uid, info.gid, info.uname, info.gname = 1000, 1001, "builder", "staff"
            info.pax_headers = {"SCHILY.xattr.user.note": path}
            tf.addfile(info, io.BytesIO(body))
    return buf.getvalue()


def _pack_zip() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.comment = b"built by acme"
        for path, (body, unix_mode) in MEMBERS.items():
            info = zipfile.ZipInfo(path, (2026, 1, 2, 3, 4, 6))
            info.external_attr = (stat.S_IFREG | unix_mode) << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            info.comment = path.encode()
            info.extra = struct.pack("<HHBl", 0x5455, 5, 1, 1_700_000_000)
            zf.writestr(info, body)
    return buf.getvalue()


ARCHIVES = {
    "wrapped.tar.gz": lambda: _pack_tar("w:gz", "demo-plugin/"),
    "dotted.tar": lambda: _pack_tar("w:", "./"),
    "flat.zip": _pack_zip,
}


def _unpack(data: bytes) -> dict[str, tuple[bytes, int, Any]]:
    """Every member of the archive as name -> (bytes, unix mode, other metadata)."""

    if zipfile.is_zipfile(io.BytesIO(data)):
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            return {
                i.filename: (
                    zf.read(i),
                    (i.external_attr >> 16) & 0o7777,
                    (i.date_time, i.comment, i.extra, zf.comment),
                )
                for i in zf.infolist()
            }
    with tarfile.open(fileobj=io.BytesIO(data)) as tf:
        return {
            m.name: (
                body.read(),
                m.mode,
                (m.mtime, m.uid, m.gid, m.uname, m.gname, m.pax_headers),
            )
            for m in tf
            if (body := tf.extractfile(m)) is not None
        }


def _deployed(client: Any, headers: dict[str, str], archive: bytes) -> tuple[str, str]:
    agent_id = client.post(
        "/agents",
        json={"name": "edit-agent", "channel": {"kind": "slack", "address": "C0EXAMPLE1"}},
        headers=headers,
    ).json()["id"]
    version_id = _add_version(client, headers, agent_id, archive, "v0.1.0")
    _deploy(client, headers, agent_id, version_id)
    return agent_id, version_id


def _add_version(
    client: Any, headers: dict[str, str], agent_id: str, archive: bytes, label: str
) -> str:
    version_id: str = client.post(
        f"/agents/{agent_id}/versions",
        json={"version_label": label, "created_by": "cli"},
        headers=headers,
    ).json()["id"]
    put = client.put(
        f"/agents/{agent_id}/versions/{version_id}/bundle",
        files={"file": ("bundle", archive)},
        headers=headers,
    )
    assert put.status_code == 201, put.text
    return version_id


def _post_deployment(
    client: Any, headers: dict[str, str], agent_id: str, version_id: str, env: str, **extra: Any
) -> Any:
    return client.post(
        "/deployments",
        json={"agent_id": agent_id, "version_id": version_id, "environment": env, **extra},
        headers=headers,
    )


def _deploy(
    client: Any, headers: dict[str, str], agent_id: str, version_id: str, env: str = "dev"
) -> None:
    resp = _post_deployment(client, headers, agent_id, version_id, env)
    assert resp.status_code == 201, resp.text


def _edit(
    client: Any,
    headers: dict[str, str],
    agent_id: str,
    base: str,
    files: dict[str, str],
    env: str = "dev",
) -> Any:
    return client.post(
        f"/agents/{agent_id}/versions/{base}/bundle/edits",
        json={
            "version_label": "v0.1.1",
            "created_by": "ui",
            "environment": env,
            "files": files,
        },
        headers=headers,
    )


def _labels(client: Any, headers: dict[str, str], agent_id: str) -> list[str]:
    rows = client.get(f"/agents/{agent_id}/versions", headers=headers).json()
    return [row["version_label"] for row in rows]


@pytest.mark.parametrize("kind", ARCHIVES)
def test_an_edit_changes_one_skill_and_keeps_every_other_file(
    client: Any, auth_headers: dict[str, str], clean_db: None, kind: str
) -> None:
    archive = ARCHIVES[kind]()
    agent_id, base = _deployed(client, auth_headers, archive)

    resp = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: EDITED})
    assert resp.status_code == 201, resp.text
    version = resp.json()
    assert version["id"] != base
    assert (version["version_label"], version["created_by"]) == ("v0.1.1", "ui")
    assert version["bundle_ref"].endswith(kind[kind.index(".") :])

    url = f"/agents/{agent_id}/versions/{{}}/bundle"
    assert client.get(url.format(base), headers=auth_headers).content == archive
    before = _unpack(archive)
    after = _unpack(client.get(url.format(version["id"]), headers=auth_headers).content)
    assert list(after) == list(before)
    changed = [name for name in before if after[name] != before[name]]
    assert [name.endswith(SKILL_PATH) for name in changed] == [True]
    edited = changed[0]
    assert after[edited] == (EDITED.encode(), *before[edited][1:])
    script = next(name for name in after if name.endswith("scripts/notes.py"))
    assert after[script][1] == 0o755

    _deploy(client, auth_headers, agent_id, version["id"])


def test_no_edits_copies_the_deployed_bundle(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    archive = _pack_zip()
    agent_id, base = _deployed(client, auth_headers, archive)
    resp = _edit(client, auth_headers, agent_id, base, {})
    assert resp.status_code == 201, resp.text
    stored = client.get(
        f"/agents/{agent_id}/versions/{resp.json()['id']}/bundle", headers=auth_headers
    )
    assert _unpack(stored.content) == _unpack(archive)


@pytest.mark.parametrize(
    "path",
    [
        ".mcp.json",
        "scripts/notes.py",
        ".claude-plugin/plugin.json",
        "skills/new/SKILL.md",
        "../skills/alpha/SKILL.md",
        "skills/beta/../alpha/SKILL.md",
        "/skills/alpha/SKILL.md",
    ],
)
def test_only_a_listed_skill_can_be_edited(
    client: Any, auth_headers: dict[str, str], clean_db: None, path: str
) -> None:
    agent_id, base = _deployed(client, auth_headers, _pack_zip())
    resp = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: EDITED, path: "x"})
    assert resp.status_code == 422, resp.text
    assert repr(path) in resp.json()["detail"]
    assert _labels(client, auth_headers, agent_id) == ["v0.1.0"]


def test_an_invalid_edit_reports_the_upload_validation_errors(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent_id, base = _deployed(client, auth_headers, _pack_zip())
    resp = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: "no frontmatter\n"})
    assert resp.status_code == 422, resp.text
    codes = {e["code"] for e in resp.json()["detail"]["errors"]}
    assert "skill.frontmatter_missing" in codes
    assert _labels(client, auth_headers, agent_id) == ["v0.1.0"]


def test_an_edit_over_the_upload_cap_is_refused(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    archive = _pack_tar("w:", "")
    agent_id, base = _deployed(client, auth_headers, archive)
    monkeypatch.setattr(get_settings(), "bundle_upload_max_bytes", len(archive))
    big = EDITED + "x" * len(archive)
    resp = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: big})
    assert resp.status_code == 413, resp.text
    assert _labels(client, auth_headers, agent_id) == ["v0.1.0"]


def test_a_base_that_is_no_longer_deployed_is_a_conflict(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    archive = _pack_zip()
    agent_id, base = _deployed(client, auth_headers, archive)
    newer = _add_version(client, auth_headers, agent_id, archive, "v0.2.0")
    _deploy(client, auth_headers, agent_id, newer)

    resp = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: EDITED})
    assert resp.status_code == 409, resp.text
    assert "no longer the deployed version" in resp.json()["detail"]
    assert _labels(client, auth_headers, agent_id) == ["v0.1.0", "v0.2.0"]


def test_each_environment_is_edited_from_its_own_version(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    archive = _pack_zip()
    agent_id, prod = _deployed(client, auth_headers, archive)
    _deploy(client, auth_headers, agent_id, prod, "prod")
    dev = _add_version(client, auth_headers, agent_id, archive, "v0.2.0")
    _deploy(client, auth_headers, agent_id, dev)

    edits = {SKILL_PATH: EDITED}
    for env, base, other in (("dev", dev, prod), ("prod", prod, dev)):
        assert _edit(client, auth_headers, agent_id, other, edits, env).status_code == 409
        made = _edit(client, auth_headers, agent_id, base, edits, env)
        assert made.status_code == 201, made.text
        new = made.json()["id"]
        stale = _post_deployment(
            client, auth_headers, agent_id, new, env, expected_version_id=other
        )
        assert stale.status_code == 409, stale.text
        live = _post_deployment(client, auth_headers, agent_id, new, env, expected_version_id=base)
        assert live.status_code == 201, live.text


def test_an_environment_with_no_deployment_is_edited_from_the_served_version(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    archive = _pack_zip()
    agent_id, old = _deployed(client, auth_headers, archive)
    dev = _add_version(client, auth_headers, agent_id, archive, "v0.2.0")
    _deploy(client, auth_headers, agent_id, dev)

    assert _edit(client, auth_headers, agent_id, old, {}, "prod").status_code == 409
    made = _edit(client, auth_headers, agent_id, dev, {SKILL_PATH: EDITED}, "prod")
    assert made.status_code == 201, made.text
    new = made.json()["id"]
    answers = [
        _post_deployment(client, auth_headers, agent_id, new, "prod", expected_version_id=dev)
        for _ in range(2)  # the repeat is a retry after a lost response
    ]
    assert [resp.status_code for resp in answers] == [201, 201]
    assert answers[0].json()["id"] == answers[1].json()["id"]
    assert _active(client, auth_headers, agent_id) == [old, dev, new]


def _active(client: Any, headers: dict[str, str], agent_id: str) -> list[str]:
    rows = client.get("/deployments", params={"agent_id": agent_id}, headers=headers).json()
    return [row["version_id"] for row in rows]


def test_the_second_of_two_edits_of_one_version_cannot_be_deployed(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent_id, base = _deployed(client, auth_headers, _pack_zip())
    first, second = (
        _edit(client, auth_headers, agent_id, base, {path: text}).json()["id"]
        for path, text in (
            (SKILL_PATH, EDITED),
            ("skills/beta/SKILL.md", SKILL.format(name="beta") + "\nBeta rule.\n"),
        )
    )
    guard = {"expected_version_id": base}
    assert (
        _post_deployment(client, auth_headers, agent_id, first, "dev", **guard).status_code == 201
    )
    refused = _post_deployment(client, auth_headers, agent_id, second, "dev", **guard)
    assert refused.status_code == 409, refused.text
    assert "no longer the deployed version" in refused.json()["detail"]
    assert _active(client, auth_headers, agent_id) == [base, first]
    # A caller that names no expected version deploys as it always did.
    _deploy(client, auth_headers, agent_id, second)


def _run_while_held(hold: str, args: list[Any], work: Any) -> bool:
    """Run ``work`` while another transaction holds ``hold``; say whether it had to wait."""

    done: list[bool] = []
    waited = False

    def run_work() -> None:
        work()
        done.append(True)

    async def run() -> None:
        nonlocal waited
        url = make_url(get_settings().database_url)
        connect = {
            "user": url.username,
            "password": url.password,
            "host": url.host,
            "port": url.port,
            "database": url.database,
        }
        conn, observer = await asyncpg.connect(**connect), await asyncpg.connect(**connect)
        worker = threading.Thread(target=run_work)
        try:
            async with conn.transaction():
                await conn.execute(hold, *args)
                holder = await conn.fetchval("SELECT pg_backend_pid()")
                worker.start()
                async with asyncio.timeout(10):
                    while not done and not waited:
                        waited = bool(
                            await observer.fetchval(
                                "SELECT count(*) FROM pg_stat_activity"
                                " WHERE $1 = ANY(pg_blocking_pids(pid))",
                                holder,
                            )
                        )
        finally:
            await asyncio.to_thread(worker.join, 10)
            await conn.close()
            await observer.close()

    asyncio.run(run())
    return waited


def test_an_expected_version_waits_for_a_deployment_already_in_progress(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """Another writer that does not name an expected version is still seen."""

    archive = _pack_zip()
    agent_id, base = _deployed(client, auth_headers, archive)
    other = _add_version(client, auth_headers, agent_id, archive, "v0.2.0")
    edited = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: EDITED}).json()["id"]
    done: list[Any] = []
    _run_while_held(
        "INSERT INTO curie.deployments (id, agent_id, version_id, environment,"
        " workspace_enabled) VALUES ($1, $2, $3, 'dev', false)",
        [uuid.uuid4(), uuid.UUID(agent_id), uuid.UUID(other)],
        lambda: done.append(
            _post_deployment(
                client, auth_headers, agent_id, edited, "dev", expected_version_id=base
            )
        ),
    )
    assert done[0].status_code == 409, done[0].text
    assert _active(client, auth_headers, agent_id) == [base, other]


def test_stopping_a_deployment_waits_for_one_being_written(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """A stop changes the deployed version, so it takes the same lock."""

    agent_id, _ = _deployed(client, auth_headers, _pack_zip())
    listed = client.get(f"/deployments?agent_id={agent_id}", headers=auth_headers).json()
    done: list[Any] = []
    waited = _run_while_held(
        "SELECT id FROM curie.agents WHERE id = $1 FOR UPDATE",
        [uuid.UUID(agent_id)],
        lambda: done.append(
            client.delete(f"/deployments/{listed[0]['id']}", headers=auth_headers)
        ),
    )
    assert waited
    assert done[0].is_success, done[0].text
    after = client.get(f"/deployments?agent_id={agent_id}", headers=auth_headers).json()
    assert [row["status"] for row in after] == ["stopped"]


def test_the_last_deployment_written_is_the_deployed_one(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A slow deployment that began first but is written last still takes effect."""

    archive = _pack_zip()
    agent_id, base = _deployed(client, auth_headers, archive)
    slow = _add_version(client, auth_headers, agent_id, archive, "v0.2.0")
    edited = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: EDITED}).json()["id"]
    check = deploy.check_stored_bundle_for_deploy
    overtaken: list[Any] = []

    async def overtake(store: Any, version: Any, *args: Any, **kwargs: Any) -> Any:
        if str(version.id) == slow:
            overtaken.append(
                await asyncio.to_thread(
                    _post_deployment,
                    client,
                    auth_headers,
                    agent_id,
                    edited,
                    "dev",
                    expected_version_id=base,
                )
            )
        return await check(store, version, *args, **kwargs)

    monkeypatch.setattr(deploy, "check_stored_bundle_for_deploy", overtake)
    _deploy(client, auth_headers, agent_id, slow)
    assert [resp.status_code for resp in overtaken] == [201]
    assert _active(client, auth_headers, agent_id) == [base, edited, slow]


def _tar(members: list[tuple[str, bytes]], notes: dict[int, str] | None = None) -> bytes:
    """A plain tar; ``notes`` puts an archive wide record before a member's index."""

    out = io.BytesIO()
    for index, (path, body) in enumerate(members):
        if notes and index in notes:
            out.write(tarfile.TarInfo.create_pax_global_header({"SCHILY.note": notes[index]}))
        info = tarfile.TarInfo(path)
        info.size = len(body)
        out.write(info.tobuf() + body + b"\0" * (-len(body) % tarfile.BLOCKSIZE))
    return out.getvalue() + b"\0" * tarfile.BLOCKSIZE * 2


def test_a_repeated_member_takes_the_edit_once() -> None:
    manifest = (".claude-plugin/plugin.json", MEMBERS[".claude-plugin/plugin.json"][0])
    skill = (SKILL_PATH, MEMBERS[SKILL_PATH][0])
    edited = bundles.apply_skill_edits(_tar([manifest, *[skill] * 50]), {SKILL_PATH: EDITED})
    with tarfile.open(fileobj=io.BytesIO(edited)) as tf:
        assert tf.getnames() == [manifest[0], SKILL_PATH]
        assert tf.extractfile(SKILL_PATH).read() == EDITED.encode()  # type: ignore[union-attr]


def test_a_later_archive_wide_record_still_applies_to_later_members() -> None:
    names = [".claude-plugin/plugin.json", SKILL_PATH, "README.md"]
    data = _tar([(name, MEMBERS[name][0]) for name in names], {0: "first", 2: "second"})
    edited = bundles.apply_skill_edits(data, {SKILL_PATH: EDITED})
    for archive in (data, edited):
        with tarfile.open(fileobj=io.BytesIO(archive)) as tf:
            notes = [member.pax_headers["SCHILY.note"] for member in tf]
        assert notes == ["first", "first", "second"]


def test_a_failed_store_leaves_no_version(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_id, base = _deployed(client, auth_headers, _pack_zip())

    async def refuse(*_: Any) -> None:
        raise OSError("object store is down")

    with monkeypatch.context() as patch:
        patch.setattr(client.app.state.bundle_store, "put", refuse)
        with pytest.raises(OSError, match="object store is down"):
            _edit(client, auth_headers, agent_id, base, {SKILL_PATH: EDITED})
    assert _labels(client, auth_headers, agent_id) == ["v0.1.0"]


def test_an_oversized_request_is_refused_before_anything_is_built(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_id, base = _deployed(client, auth_headers, _pack_zip())
    monkeypatch.setattr(get_settings(), "bundle_upload_max_bytes", 1000)
    built: list[Any] = []
    monkeypatch.setattr(
        "curie_api.bundles.apply_skill_edits", lambda *args, **_: built.append(args) or b""
    )
    resp = _edit(client, auth_headers, agent_id, base, {SKILL_PATH: EDITED + "x" * 2000})
    assert resp.status_code == 413, resp.text
    assert resp.json()["detail"] == "bundle edit exceeds the maximum size"
    assert built == []


def test_a_base_without_a_bundle_or_an_unknown_base_is_404(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent_id, _ = _deployed(client, auth_headers, _pack_zip())
    bare = client.post(
        f"/agents/{agent_id}/versions",
        json={"version_label": "bare", "created_by": "cli"},
        headers=auth_headers,
    ).json()["id"]
    for base in (bare, str(uuid.uuid4())):
        assert _edit(client, auth_headers, agent_id, base, {}).status_code == 404
