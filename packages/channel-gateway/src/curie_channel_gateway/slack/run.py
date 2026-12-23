"""Process entrypoint: wire config, clients, apps, and supervisors, then run.

This is the top-level composition. It reads the environment, runs the boot
gates, builds one Bolt app and Socket Mode supervisor per Slack identity that
passed preflight (ADR-0168 decision 2), installs SIGINT/SIGTERM handlers for
graceful shutdown, and runs the supervisors together. Run it with
``python -m curie_channel_gateway.slack.run``.
"""

import logging
import os
import signal
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import redis
from curie_telemetry import bootstrap_service_telemetry, configure_service_logging
from slack_bolt import App
from slack_sdk.web import WebClient

from curie_channel_gateway import __version__
from curie_channel_gateway.slack.admission import build_admission
from curie_channel_gateway.slack.heartbeat import start_heartbeat
from curie_channel_gateway.slack.valkey import build_redis

from .app import SocketModeConnection, build_app, build_web_client
from .config import DispatcherConfig
from .delivery_retry import DeliveryRetryWorker
from .handlers import delivery_retry_worker
from .http_receiver import HttpReceiverRuntime
from .http_receiver_initializer import (
    HttpReceiverInitializationError,
    build_selected_receivers,
    load_http_receiver_registrations,
    log_receiver_exclusion,
)
from .identities import (
    SlackBotIds,
    SlackIdentityCredentials,
    default_identity_credentials,
    resolve_identity_credentials,
)
from .identity import shutdown_identity_lookups
from .installation_report import InstallationReportClient, start_installation_reports
from .preflight import (
    ApiUnreachableError,
    PreflightedIdentity,
    SlackChannelPreflightError,
    check_api_reachable,
    check_slack_channel_capabilities,
)
from .socket_presence import SocketPresence
from .supervisor import BackoffPolicy, Supervisor, SupervisorGroup


@dataclass(frozen=True)
class IdentityConnection:
    """One Slack identity's live pieces.

    Its own Web API client, Bolt app and Socket Mode supervisor, so every
    placeholder, card stamp and ephemeral is made with the token of the app the
    delivery arrived on, and one identity's reconnects never touch another's.
    ``bot_ids`` is what preflight's ``auth.test`` reported.
    """

    name: str
    web_client: WebClient
    app: App
    connect: Callable[[], SocketModeConnection]
    supervisor: Supervisor
    bot_ids: SlackBotIds | None


def _socket_mode_connector(
    app: App,
    credentials: SlackIdentityCredentials,
    *,
    logger: logging.Logger,
    slack_identity: str | None,
    presence: SocketPresence,
) -> Callable[[], SocketModeConnection]:
    def connect() -> SocketModeConnection:
        return SocketModeConnection(
            app,
            credentials.app_token,
            logger=logger,
            slack_identity=slack_identity,
            identity_name=credentials.name,
            presence=presence,
        )

    return connect


def build_identity_connections(
    config: DispatcherConfig,
    identities: Sequence[PreflightedIdentity],
    *,
    redis_client: redis.Redis,
    logger: logging.Logger,
    declared_count: int | None = None,
    http_receivers: tuple[HttpReceiverRuntime, ...] = (),
    excluded_identities: frozenset[str] = frozenset(),
) -> tuple[IdentityConnection, ...]:
    """One connection per identity, all feeding the one stream ``redis_client`` writes.

    Whether a connection is labelled comes from ``declared_count``: how many
    Slack identities were resolved before preflight (an identity with a blank
    token already excluded), the same count preflight's own labelling uses --
    never how many of ``identities`` preflight admitted. It defaults to
    ``len(identities)``, for a caller whose ``identities`` are that resolved
    set. A count of one is built exactly as the single app always was: no
    label on its supervisor, no identity on its connection's log lines. When
    preflight leaves one survivor of a larger count, that survivor still names
    itself.
    """
    # @spec HTTP-INVOCATION-EXECUTION-19: invalid selection never starts legacy sockets.
    if type(http_receivers) is not tuple or type(excluded_identities) is not frozenset:
        raise ValueError("invalid_http_receiver_runtime")
    selected: dict[str, HttpReceiverRuntime] = {}
    names = {item.credentials.name for item in identities}
    for receiver in http_receivers:
        if (
            type(receiver) is not HttpReceiverRuntime or receiver.identity_name not in names
            or receiver.identity_name in selected
        ):
            raise ValueError("invalid_http_receiver_runtime")
        selected[receiver.identity_name] = receiver
    # @spec HTTP-INVOCATION-EXECUTION-25: an excluded identity opens no connection on any path.
    live = [item for item in identities if item.credentials.name not in excluded_identities]
    configured = declared_count if declared_count is not None else len(identities)
    several = configured > 1
    presence = SocketPresence(configured=configured)
    backoff = BackoffPolicy(
        initial_seconds=config.backoff_initial_seconds,
        max_seconds=config.backoff_max_seconds,
        multiplier=config.backoff_multiplier,
    )
    # Every identity whose auth.test answered, so each app admits the others'
    # bots in a thread and names them as authors (ADR-0168 decision 6). Only a
    # declaration of several asks auth.test, so a stock install maps nothing.
    identity_bots = {
        ids.bot_id: ids.bot_user_id
        for preflighted in live
        if (ids := preflighted.bot_ids) is not None and ids.bot_id and ids.bot_user_id
    }
    connections: list[IdentityConnection] = []
    # One caller-list cache for the whole process (ADR 0175): its keys carry
    # the identity, so sharing it costs nothing and saves each identity's app
    # from asking the API about a route another identity already asked about.
    admission = build_admission(config, redis_client)
    retry_worker = DeliveryRetryWorker(
        redis_client=redis_client,
        config=config,
        logger=logger,
        auto_start_on_enqueue=False,
    )
    for preflighted in live:
        credentials = preflighted.credentials
        try:
            web_client = build_web_client(config, credentials)
            receiver_kwargs: dict[str, Any] = {}
            if credentials.name in selected:
                receiver_kwargs["http_receiver"] = selected[credentials.name]
            app = build_app(
                config,
                identity=credentials,
                web_client=web_client,
                redis_client=redis_client,
                logger=logger,
                identity_bots=identity_bots,
                admission=admission,
                retry_worker=retry_worker,
                **receiver_kwargs,
            )
            connect = _socket_mode_connector(
                app,
                credentials,
                logger=logger,
                slack_identity=credentials.name if several else None,
                presence=presence,
            )
            supervisor = Supervisor(
                connect,
                backoff=backoff,
                logger=logger,
                label=f"Slack identity {credentials.name}" if several else None,
            )
        except Exception:  # noqa: BLE001 - the log names the stage, never Slack or secret bytes.
            # @spec HTTP-INVOCATION-EXECUTION-25: only a selected receiver has a boundary.
            if credentials.name not in selected:
                raise
            log_receiver_exclusion(logger, credentials.name, "app")
            continue
        connections.append(
            IdentityConnection(
                name=credentials.name,
                web_client=web_client,
                app=app,
                connect=connect,
                supervisor=supervisor,
                bot_ids=preflighted.bot_ids,
            )
        )
    return tuple(connections)


def build_supervisor(
    config: DispatcherConfig,
    *,
    logger: logging.Logger,
    identities: Sequence[PreflightedIdentity] | None = None,
    declared_count: int | None = None,
    http_receivers: tuple[HttpReceiverRuntime, ...] = (),
    excluded_identities: frozenset[str] = frozenset(),
) -> SupervisorGroup:
    """Assemble one supervisor per admitted identity, run together.

    ``identities`` defaults to ``default`` from the settings, the stock
    install. ``declared_count`` is passed through to
    ``build_identity_connections``, which says what it counts; ``main`` passes
    the number of identities resolved before preflight. It defaults to the
    number of ``identities`` (1, for the stock default).
    """
    if type(http_receivers) is not tuple or type(excluded_identities) is not frozenset:
        raise ValueError("invalid_http_receiver_runtime")
    admitted = (
        tuple(identities)
        if identities is not None
        else (PreflightedIdentity(default_identity_credentials(config), None),)
    )
    backoff = BackoffPolicy(
        initial_seconds=config.backoff_initial_seconds,
        max_seconds=config.backoff_max_seconds,
        multiplier=config.backoff_multiplier,
    )
    receiver_kwargs: dict[str, Any] = {}
    if http_receivers:
        receiver_kwargs["http_receivers"] = http_receivers
    if excluded_identities:
        receiver_kwargs["excluded_identities"] = excluded_identities
    connections = build_identity_connections(
        config,
        admitted,
        redis_client=build_redis(config),
        logger=logger,
        declared_count=declared_count if declared_count is not None else len(admitted),
        **receiver_kwargs,
    )
    group = SupervisorGroup(
        {c.name: c.supervisor for c in connections},
        logger=logger,
        restart_backoff=backoff,
    )
    # Kept on the group so ``main`` can start each identity's installation
    # report (#3039) with that identity's own Web client.
    group.identity_connections = connections  # type: ignore[attr-defined]
    return group


def _reporting_identities(group: object) -> list[tuple[str, WebClient]]:
    """Each identity's name and its own Web client, from what the group exposes.

    A group that carries no connections (a stand-in) reports nothing.
    """
    connections = getattr(group, "identity_connections", None) or ()
    return [(c.name, c.web_client) for c in connections]


def _delivery_retry_worker(group: object) -> DeliveryRetryWorker | None:
    connections = getattr(group, "identity_connections", None) or ()
    for connection in connections:
        worker = delivery_retry_worker(getattr(connection, "app", None))
        if worker is not None:
            return worker
    return None


def main() -> None:
    logger = logging.getLogger("curie_dispatcher")
    telemetry = bootstrap_service_telemetry(
        "curie-dispatcher",
        service_version=__version__,
        logger=logger,
        environ=os.environ,
    )
    configure_service_logging(
        logging.getLogger("curie_channel_gateway.slack"),
        service_name="curie-dispatcher",
        logger_provider=telemetry.logger_provider,
    )
    try:
        # BaseSettings supplies the required chat-attester secret from the
        # environment; mypy sees only the constructor signature, not that
        # runtime settings source.
        config = DispatcherConfig()  # type: ignore[call-arg]

        # Gate on the platform API wiring before touching Slack: a dispatcher that
        # cannot reach the API dead-ends every approval click (#442).
        try:
            check_api_reachable(config, logger=logger)
        except ApiUnreachableError as exc:
            logger.error("%s", exc)
            raise SystemExit(1) from exc

        try:
            identities = resolve_identity_credentials(config, logger=logger)
        except ValueError as exc:
            logger.error("%s", exc)
            raise SystemExit(1) from exc
        try:
            admitted = check_slack_channel_capabilities(
                config,
                logger=logger,
                identities=identities,
            )
        except SlackChannelPreflightError as exc:
            logger.error("%s", exc)
            raise SystemExit(1) from exc

        # @spec HTTP-INVOCATION-EXECUTION-20/25: only a configured selection passes receivers.
        # A defective file stops startup before any Socket Mode connection; one receiver's
        # failure excludes only its own identity.
        receiver_kwargs: dict[str, Any] = {}
        if config.http_receiver_dir is not None:
            try:
                selection = build_selected_receivers(
                    config,
                    admitted,
                    load_http_receiver_registrations(config.http_receiver_dir),
                    web_client_factory=build_web_client,
                    logger=logger,
                )
                receiver_kwargs["http_receivers"] = selection.receivers
                receiver_kwargs["excluded_identities"] = selection.excluded
            except HttpReceiverInitializationError as exc:
                logger.error("%s", exc)
                raise SystemExit(1) from None
        supervisor = build_supervisor(
            config,
            logger=logger,
            identities=admitted,
            declared_count=len(identities),
            **receiver_kwargs,
        )
        # Looked up as a module global so tests can keep the reports offline.
        reports_stop = threading.Event()
        start_installation_reports(
            _reporting_identities(supervisor),
            InstallationReportClient(config.api_base_url, config.api_key),
            stop_event=reports_stop,
        )
        hb_stop = start_heartbeat(config.heartbeat_file, config.heartbeat_interval_s)

        def _shut_down(signum: int) -> None:
            logger.info("received signal %s, shutting down", signum)
            hb_stop.set()
            reports_stop.set()
            supervisor.request_stop()

        def _handle_signal(signum: int, _frame: object) -> None:
            # A handler runs on the main thread between two of its bytecodes,
            # and a group of one runs its supervisor there, so the stop's locks
            # (the supervisor's, and each event's condition) may already be
            # held by the very thread it interrupted. Starting a thread takes
            # only the thread registry's lock, which is reentrant
            # (an RLock on CPython 3.13, `threading._active_limbo_lock`).
            threading.Thread(
                target=_shut_down, args=(signum,), name="dispatcher-shutdown", daemon=True
            ).start()

        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)

        retry_worker = _delivery_retry_worker(supervisor)
        if retry_worker is not None:
            retry_worker.start()

        logger.info("dispatcher starting")
        try:
            supervisor.run()
        finally:
            if retry_worker is not None:
                retry_worker.stop()
            hb_stop.set()
            reports_stop.set()
            shutdown_identity_lookups()
        logger.info("dispatcher stopped")
    finally:
        telemetry.shutdown()


if __name__ == "__main__":
    main()
