"""Worker-owned observations of each factory subject's selected runner image."""

from __future__ import annotations

import asyncio
import logging
import re
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from .binding import inject_connector_secrets
from .sandbox import SandboxSubstrate
from .sandbox.tool_probe import (
    CATALOG,
    CATALOG_VERSION,
    DeclaredProbe,
    ProbeOutcome,
    ProbeResult,
    ProbeSelection,
    digest,
)
from .sandbox.types import (
    AdmissionUnavailableError,
    CapacityExhaustedError,
    ClaimTimeoutError,
    MissingAgentPoolError,
)

logger = logging.getLogger(__name__)
INTERVAL_SECONDS = 300
EXPIRY_SECONDS = 900
# Operator-declared probe outcomes (#6236) are stored under this item prefix so
# a probe ID can never shadow a fixed PATH catalog fact.
PROBE_ITEM_PREFIX = "probe:"
_LOCK = 55800280


@dataclass(frozen=True)
class Subject:
    agent_id: uuid.UUID
    agent_name: str
    repository_id: str
    repository: str
    configuration: str
    secret_names: tuple[str, ...]


class FactoryToolObserver:
    def __init__(self, *, engine: AsyncEngine, substrate: SandboxSubstrate, db_schema: str) -> None:
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", db_schema) is None:
            raise ValueError("invalid observation schema")
        self._engine = engine
        self._substrate = substrate
        self._schema = f'"{db_schema}"'
        self._current: dict[tuple[uuid.UUID, str], tuple[str, str]] = {}

    async def subjects(self, conn: AsyncConnection) -> list[Subject]:
        rows = (
            (
                await conn.execute(
                    text(f"""
            SELECT a.id AS agent_id, a.name AS agent_name,
                   p.tracker_scope_id AS repository_id, lower(c.address) AS repository,
                   jsonb_build_object('bindings',
                       jsonb_agg(jsonb_build_array(c.id, c.generation) ORDER BY c.id),
                       'runner_resources', a.runner_resources)::text AS configuration,
                   ARRAY(SELECT jsonb_object_keys(
                       COALESCE(NULLIF(a.secrets, 'null'::jsonb), '{{}}'::jsonb))) AS secret_names
            FROM {self._schema}.agents a
            JOIN {self._schema}.agent_channels c ON c.agent_id = a.id AND c.tenant_id = a.tenant_id
            JOIN LATERAL (
                SELECT tracker_scope_id FROM {self._schema}.factory_poll_cursors
                WHERE tracker_kind = 'github' AND lower(scope_path) = lower(c.address)
                ORDER BY updated_at DESC, tracker_scope_id LIMIT 1
            ) p ON true
            WHERE c.kind = 'github'
            GROUP BY a.id, a.name, p.tracker_scope_id, lower(c.address)
            ORDER BY a.id, p.tracker_scope_id
        """)
                )
            )
            .mappings()
            .all()
        )
        return [
            Subject(**{**dict(row), "secret_names": tuple(sorted(row["secret_names"]))})
            for row in rows
        ]

    async def _delete(self, subject: Subject) -> None:
        async with self._engine.begin() as conn:
            await conn.execute(
                text(f"""
                DELETE FROM {self._schema}.factory_fact_observations
                WHERE kind = 'tool' AND agent_id = :agent AND scope = :scope
            """),
                {"agent": subject.agent_id, "scope": subject.repository_id},
            )

    async def _write(
        self,
        subject: Subject,
        *,
        identity: str,
        present: frozenset[str] | None,
        reason: str | None,
        docker: bool,
        now: datetime,
        probes: tuple[DeclaredProbe, ...] = (),
        probe_reason: str | None = None,
        probe_outcomes: tuple[ProbeOutcome, ...] | None = None,
        catalog: bool = True,
    ) -> None:
        rows = []
        if catalog:
            for item in CATALOG:
                rows.append(
                    {
                        "agent": subject.agent_id,
                        "scope": subject.repository_id,
                        "item": item,
                        "digest": identity,
                        "state": "unknown"
                        if present is None
                        else "present"
                        if item in present
                        else "absent",
                        "reason": reason,
                        "observed": now,
                        "expires": now + timedelta(seconds=EXPIRY_SECONDS),
                    }
                )
            if docker:
                rows.append(
                    {**rows[0], "item": "service:docker", "state": "configured", "reason": None}
                )
        # One bounded outcome per declared probe ID (#6236): pass, fail or
        # unknown with a bounded reason. No stdout, stderr, executable path,
        # credential or clear image name is ever stored.
        for probe in probes:
            outcome = None
            if probe_outcomes is not None:
                outcome = next((o for o in probe_outcomes if o.name == probe.name), None)
            if outcome is None:
                state = "unknown"
                bounded = probe_reason if probe_reason is not None else reason
            else:
                state = outcome.state
                bounded = outcome.reason
            rows.append(
                {
                    "agent": subject.agent_id,
                    "scope": subject.repository_id,
                    "item": PROBE_ITEM_PREFIX + probe.name,
                    "digest": identity,
                    "state": state,
                    "reason": bounded,
                    "observed": now,
                    "expires": now + timedelta(seconds=EXPIRY_SECONDS),
                }
            )
        if not rows:
            return
        async with self._engine.begin() as conn:
            await conn.execute(
                text(f"""
                INSERT INTO {self._schema}.factory_fact_observations
                    (kind, agent_id, scope, item, subject_digest, state, reason,
                     observed_at, expires_at)
                VALUES ('tool', :agent, :scope, :item, :digest, :state, :reason,
                        :observed, :expires)
                ON CONFLICT (kind, agent_id, scope, item) DO UPDATE SET
                    subject_digest = EXCLUDED.subject_digest, state = EXCLUDED.state,
                    reason = EXCLUDED.reason, observed_at = EXCLUDED.observed_at,
                    expires_at = EXCLUDED.expires_at
            """),
                rows,
            )

    async def _one(self, subject: Subject, *, now: datetime) -> None:
        key = subject.agent_id, subject.repository_id
        selector_env: dict[str, str] = {}
        inject_connector_secrets(
            selector_env, dict.fromkeys(subject.secret_names, ""), agent_label=subject.agent_id
        )
        try:
            selection, docker = await asyncio.to_thread(
                self._substrate.inspect_tools,
                workspace_repo=subject.repository,
                agent_name=subject.agent_name,
                selector_env=selector_env,
            )
        except MissingAgentPoolError:
            self._current.pop(key, None)
            await self._delete(subject)
            # The declared probes come from startup input alone, so every
            # probe ID still gets its named unknown outcome (#6236).
            await self._write(
                subject,
                identity=digest(
                    [
                        str(subject.agent_id),
                        subject.repository_id,
                        CATALOG_VERSION,
                        "runner_unavailable",
                        now.isoformat(),
                    ]
                ),
                present=None,
                reason="runner_unavailable",
                docker=False,
                now=now,
                probes=self._substrate.declared_repo_probes(subject.repository),
            )
            return
        except Exception:  # noqa: BLE001 - isolate each observation failure
            self._current.pop(key, None)
            await self._delete(subject)
            await self._write(
                subject,
                identity=digest(
                    [
                        str(subject.agent_id),
                        subject.repository_id,
                        CATALOG_VERSION,
                        "unreadable",
                        now.isoformat(),
                    ]
                ),
                present=None,
                reason="unreadable",
                docker=False,
                now=now,
                probes=self._substrate.declared_repo_probes(subject.repository),
            )
            return
        probes = selection.probes
        configuration = digest(
            [
                selection.identity,
                sorted(selection.declared_digests),
                subject.configuration,
                subject.secret_names,
                CATALOG_VERSION,
                docker,
                [[probe.name, list(probe.command)] for probe in probes],
            ]
        )
        previous = self._current.get(key)
        unchanged = previous is not None and previous[0] == configuration
        if unchanged and previous is not None:
            async with self._engine.begin() as conn:
                current = (
                    await conn.execute(
                        text(f"""
                    SELECT count(*), min(expires_at)
                    FROM {self._schema}.factory_fact_observations
                    WHERE kind = 'tool' AND agent_id = :agent AND scope = :scope
                      AND subject_digest = :digest
                """),
                        {
                            "agent": subject.agent_id,
                            "scope": subject.repository_id,
                            "digest": previous[1],
                        },
                    )
                ).one()
                if current[0] == len(CATALOG) + int(docker) + len(probes) and current[1] > now + (
                    timedelta(seconds=INTERVAL_SECONDS)
                ):
                    return
        if not unchanged:
            self._current.pop(key, None)
            await self._delete(subject)
        identity = digest(
            [
                str(subject.agent_id),
                subject.repository_id,
                selection.identity,
                CATALOG_VERSION,
                now.isoformat(),
            ]
        )
        if not selection.declared_digests:
            await self._write(
                subject,
                identity=identity,
                present=None,
                reason="unreadable",
                docker=docker,
                now=now,
                probes=probes,
            )
            self._current[key] = configuration, identity
            return
        try:
            result = await self._probe(selection, agent_name=subject.agent_name)
        except (CapacityExhaustedError, AdmissionUnavailableError):
            # No fresh claim result was obtained, so a previously recorded
            # probe pass cannot be reused (#6236): the declared probe rows are
            # replaced by a named unknown while the fixed-catalog rows keep
            # their prior observation.
            if probes:
                await self._write(
                    subject,
                    identity=digest(
                        [
                            str(subject.agent_id),
                            subject.repository_id,
                            CATALOG_VERSION,
                            "capacity_refused",
                            now.isoformat(),
                            [[probe.name, list(probe.command)] for probe in probes],
                        ]
                    ),
                    present=None,
                    reason=None,
                    docker=False,
                    now=now,
                    probes=probes,
                    probe_reason="capacity_refused",
                    catalog=False,
                )
            return
        except ClaimTimeoutError:
            await self._write(
                subject,
                identity=digest(
                    [
                        str(subject.agent_id),
                        subject.repository_id,
                        selection.identity,
                        CATALOG_VERSION,
                        "timeout",
                        now.isoformat(),
                    ]
                ),
                present=None,
                reason="unreadable",
                docker=docker,
                now=now,
                probes=probes,
                probe_reason="timeout",
            )
            return
        except Exception:  # noqa: BLE001 - isolate each observation failure
            await self._write(
                subject,
                identity=identity,
                present=None,
                reason="unreadable",
                docker=docker,
                now=now,
                probes=probes,
            )
            return
        if result.image_digest not in selection.declared_digests:
            # The declared pinned digest does not match the cluster-reported
            # one, so no probe can be recorded as pass.
            await self._write(
                subject,
                identity=identity,
                present=None,
                reason="unreadable",
                docker=docker,
                now=now,
                probes=probes,
                probe_reason="image_mismatch",
            )
            return
        if [outcome.name for outcome in result.probes] != [probe.name for probe in probes]:
            await self._write(
                subject,
                identity=identity,
                present=None,
                reason="unreadable",
                docker=docker,
                now=now,
                probes=probes,
                probe_reason="unreadable",
            )
            return
        identity = digest(
            [
                str(subject.agent_id),
                subject.repository_id,
                selection.identity,
                result.image_digest,
                result.platform,
                result.user_id,
                CATALOG_VERSION,
                now.isoformat(),
                [[probe.name, list(probe.command)] for probe in probes],
                [[outcome.name, outcome.state, outcome.reason] for outcome in result.probes],
            ]
        )
        await self._write(
            subject,
            identity=identity,
            present=result.present,
            reason=None,
            docker=docker,
            now=now,
            probes=probes,
            probe_outcomes=result.probes,
        )
        self._current[key] = configuration, identity

    async def _probe(self, selection: ProbeSelection, *, agent_name: str) -> ProbeResult:
        task = asyncio.create_task(
            asyncio.to_thread(self._substrate.probe_tools, selection, agent_name=agent_name)
        )
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            try:
                await task
            finally:
                raise

    async def tick(self, *, now: datetime | None = None) -> int:
        now = now or datetime.now(UTC)
        async with self._engine.connect() as lock:
            if not await lock.scalar(text("SELECT pg_try_advisory_lock(:key)"), {"key": _LOCK}):
                return 0
            try:
                subjects = await self.subjects(lock)
                live = {(s.agent_id, s.repository_id) for s in subjects}
                self._current = {key: value for key, value in self._current.items() if key in live}
                for subject in subjects:
                    try:
                        await self._one(subject, now=now)
                    except Exception:  # noqa: BLE001 - isolate each observation failure
                        logger.warning("factory tool observation subject failed")
                return len(subjects)
            finally:
                await lock.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": _LOCK})

    async def run_forever(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            started = time.monotonic()
            try:
                await self.tick()
            except Exception:  # noqa: BLE001 - isolate each observation failure
                logger.warning("factory tool observation tick failed")
            try:
                await asyncio.wait_for(
                    stop.wait(), timeout=max(0, INTERVAL_SECONDS - (time.monotonic() - started))
                )
            except TimeoutError:
                pass
