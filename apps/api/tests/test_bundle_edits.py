"""Console skill edits: a new version from the deployed one, nothing else changed.

Runs against the real object store and Postgres from the compose stack.
"""

import io
import stat
import tarfile
import uuid
import zipfile
from typing import Any

import pytest
from curie_api.config import get_settings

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
            tf.addfile(info, io.BytesIO(body))
    return buf.getvalue()


def _pack_zip() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for path, (body, unix_mode) in MEMBERS.items():
            info = zipfile.ZipInfo(path, (2026, 1, 2, 3, 4, 6))
            info.external_attr = (stat.S_IFREG | unix_mode) << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            zf.writestr(info, body)
    return buf.getvalue()


ARCHIVES = {
    "wrapped.tar.gz": lambda: _pack_tar("w:gz", "demo-plugin/"),
    "dotted.tar": lambda: _pack_tar("w:", "./"),
    "flat.zip": _pack_zip,
}


def _unpack(data: bytes) -> dict[str, tuple[bytes, int, Any]]:
    """Every member of the archive as name -> (bytes, unix mode, timestamp)."""

    if zipfile.is_zipfile(io.BytesIO(data)):
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            return {
                i.filename: (zf.read(i), (i.external_attr >> 16) & 0o7777, i.date_time)
                for i in zf.infolist()
            }
    with tarfile.open(fileobj=io.BytesIO(data)) as tf:
        return {
            m.name: (body.read(), m.mode, m.mtime)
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


def _deploy(
    client: Any, headers: dict[str, str], agent_id: str, version_id: str, env: str = "dev"
) -> None:
    resp = client.post(
        "/deployments",
        json={"agent_id": agent_id, "version_id": version_id, "environment": env},
        headers=headers,
    )
    assert resp.status_code == 201, resp.text


def _edit(
    client: Any, headers: dict[str, str], agent_id: str, base: str, files: dict[str, str]
) -> Any:
    return client.post(
        f"/agents/{agent_id}/versions/{base}/bundle/edits",
        json={"version_label": "v0.1.1", "created_by": "ui", "files": files},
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


def test_the_prod_deployment_is_the_deployed_one_over_a_newer_dev_one(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    archive = _pack_zip()
    agent_id, prod = _deployed(client, auth_headers, archive)
    _deploy(client, auth_headers, agent_id, prod, "prod")
    dev = _add_version(client, auth_headers, agent_id, archive, "v0.2.0")
    _deploy(client, auth_headers, agent_id, dev)

    edits = {SKILL_PATH: EDITED}
    assert _edit(client, auth_headers, agent_id, dev, edits).status_code == 409
    assert _edit(client, auth_headers, agent_id, prod, edits).status_code == 201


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
