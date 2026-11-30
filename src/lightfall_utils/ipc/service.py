"""NATS-based IPC service for NCS applications.

Provides a Qt-integrated wrapper around nats-py that handles connection
lifecycle, topic routing, pub/sub, and request/reply patterns.
"""

from __future__ import annotations

import asyncio
import json
import os
import platform
import ssl
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import nats
import nats.errors
from loguru import logger
from nats.aio.client import Client as NatsClient
from PySide6.QtCore import QObject, Signal

from lightfall_utils.ipc.capability import ConnectionCapability, new_capability, new_token
from lightfall_utils.ipc.protocol import CONTRACT_VERSION, error_reply
from lightfall_utils.ipc.trust import TrustManager, TrustState
from lightfall_utils.threads import initialize_main_thread_invoker, invoke_in_main_thread

__all__ = ["IPCService", "ActionInfo", "EventInfo", "_ActionHandle"]

_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}


def _tls_for_url(url: str) -> ssl.SSLContext | None:
    """TLS context for connecting to *url*: None for a loopback broker.

    nats-py >= 2.17 (nats-io/nats.py#1118) treats a ``tls=`` context as
    "TLS required" and no longer falls back to plaintext, so passing one to a
    plaintext local nats-server fails with SecureConnWantedError. Loopback
    brokers get no context (the old effective behaviour); others keep the
    default context. Mirrors ``lightfall.services.manager``.
    """
    try:
        host = urlparse(url).hostname or ""
    except ValueError:
        host = ""
    return None if host in _LOCAL_HOSTS else ssl.create_default_context()


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------


@dataclass
class ActionInfo:
    """Metadata for an IPC action (request/reply subject)."""

    subject: str
    description: str = ""
    schema: dict[str, Any] | None = None
    private: bool = False


@dataclass
class EventInfo:
    """Metadata for an IPC event (publish/subscribe subject)."""

    subject: str
    description: str = ""
    schema: dict[str, Any] | None = None


@dataclass
class _Subscription:
    """Internal subscription record."""

    subject: str
    callback: Callable[[str, dict, str | None], Any]
    main_thread: bool
    nats_sub: Any  # nats.aio.subscription.Subscription | None


@dataclass
class _SessionChannel:
    """A live capability channel minted for a trusted app."""

    token: str
    app_name: str
    wildcard_subject: str


# ---------------------------------------------------------------------------
# _ActionHandle
# ---------------------------------------------------------------------------


class _ActionHandle:
    """Handle returned by :meth:`IPCService.register_action`.

    Calling :meth:`unregister` removes the action from the catalog and
    cancels its NATS subscription.
    """

    def __init__(self, service: IPCService, suffix: str, subject: str) -> None:
        self._service = service
        self._suffix = suffix
        self._subject = subject

    def unregister(self) -> None:
        """Remove this action from the catalog and unsubscribe."""
        self._service._action_catalog.pop(self._suffix, None)
        self._service._trusted_actions.pop(self._suffix, None)
        self._service.unsubscribe(self._subject)


# ---------------------------------------------------------------------------
# IPCService
# ---------------------------------------------------------------------------


class IPCService(QObject):
    """NATS-backed IPC service with Qt integration.

    Runs a dedicated asyncio event loop on a background daemon thread so that
    NATS async I/O does not block the Qt main thread.

    Signals:
        sigConnectionChanged(bool): Emitted whenever the NATS connection state
            changes.  True = connected, False = disconnected.
    """

    sigConnectionChanged = Signal(bool)

    def __init__(
        self,
        nats_url: str,
        topic_prefix: str = "",
        parent: QObject | None = None,
    ) -> None:
        super().__init__(parent)
        self._nats_url = nats_url
        self._topic_prefix = topic_prefix
        # One capability per instance, reused across reconnects (nats-py reuses
        # connect options on reconnect), so priv_root is stable for our lifetime.
        self._capability: ConnectionCapability = new_capability()

        self._connected_lock = threading.Lock()
        self._connected: bool = False
        self._connectivity_error_logged: bool = False
        self._nc: NatsClient | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._shutdown_event = threading.Event()
        self._subscriptions: dict[str, _Subscription] = {}
        self._action_catalog: dict[str, ActionInfo] = {}
        self._event_catalog: dict[str, EventInfo] = {}
        self._trusted_actions: dict[str, _Subscription] = {}
        self._session_channels: dict[str, _SessionChannel] = {}
        self._trust: TrustManager | None = None
        self._instance_id = f"{platform.node()}-{os.getpid()}"
        self._display_name: str | None = None

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def instance_id(self) -> str:
        """Unique identity for this IPCService instance (``{hostname}-{pid}``)."""
        return self._instance_id

    @property
    def display_name(self) -> str | None:
        """Optional human-readable name for this instance."""
        return self._display_name

    @display_name.setter
    def display_name(self, value: str | None) -> None:
        self._display_name = value

    @property
    def priv_root(self) -> str:
        """Private subject root (``_PRIV.<p>``) only this connection may subscribe."""
        return self._capability.priv_root

    @property
    def nats_url(self) -> str:
        """The configured NATS server URL."""
        return self._nats_url

    @property
    def max_payload(self) -> int:
        """Maximum NATS payload size in bytes, per the connected server (else a 1 MiB default)."""
        return self._nc.max_payload if self._nc is not None else 1_048_576

    # ------------------------------------------------------------------
    # Topic builder
    # ------------------------------------------------------------------

    def topic(self, suffix: str) -> str:
        """Build a full subject by joining the configured prefix and *suffix*.

        If the prefix is empty the suffix is returned unchanged (no leading dot).
        """
        if self._topic_prefix:
            return f"{self._topic_prefix}.{suffix}"
        return suffix

    # ------------------------------------------------------------------
    # Action & event catalog
    # ------------------------------------------------------------------

    def register_action(
        self,
        suffix: str,
        callback: Callable[[str, dict, str | None], Any],
        *,
        description: str = "",
        schema: dict[str, Any] | None = None,
        main_thread: bool = True,
        trusted: bool = False,
        private: bool = False,
    ) -> _ActionHandle:
        """Register a request/reply action handler.

        Args:
            suffix: Subject suffix (appended to the topic prefix).
            callback: Called as ``callback(subject, data, reply)`` for each
                incoming request.
            description: Human-readable description for meta-discovery.
            schema: Optional JSON Schema describing the request payload.
            main_thread: If True (default) the callback runs on the Qt main
                thread.
            trusted: If True the action is reachable ONLY through a session
                capability channel (see :meth:`mint_session_channel`); requests
                on the bare prefixed subject are rejected with a structured
                ``denied`` error. The routed payload carries
                ``data["_identity"] = {"app_name", "session_token"}``.
            private: If True the action is subscribed on ``{priv_root}.{suffix}``
                instead of the public prefixed subject, so only a peer that
                discovered ``priv_root`` can reach it. Mutually exclusive with
                ``trusted``.

        Returns:
            An :class:`_ActionHandle` whose :meth:`~_ActionHandle.unregister`
            method removes both the catalog entry and the subscription.
        """
        if private and trusted:
            raise ValueError("register_action: 'private' and 'trusted' are mutually exclusive")
        full_subject = f"{self.priv_root}.{suffix}" if private else self.topic(suffix)
        self._action_catalog[suffix] = ActionInfo(
            subject=suffix, description=description, schema=schema, private=private
        )
        if trusted:
            self._trusted_actions[suffix] = _Subscription(
                subject=suffix, callback=callback, main_thread=main_thread, nats_sub=None
            )
            self.subscribe(full_subject, self._reject_untrusted, main_thread=False)
        else:
            self.subscribe(full_subject, callback, main_thread=main_thread)
        return _ActionHandle(self, suffix, full_subject)

    def register_event(
        self,
        suffix: str,
        *,
        description: str = "",
        schema: dict[str, Any] | None = None,
    ) -> None:
        """Register an event in the event catalog (no subscription created).

        This is catalog-only — it exists so that remote clients can discover
        which events this service may publish via ``list_events()`` / the
        ``meta.events`` endpoint.

        Args:
            suffix: Subject suffix used when publishing the event.
            description: Human-readable description for meta-discovery.
            schema: Optional JSON Schema describing the event payload.
        """
        self._event_catalog[suffix] = EventInfo(
            subject=suffix, description=description, schema=schema
        )

    def list_actions(self) -> list[dict[str, Any]]:
        """Return catalog metadata for all registered actions.

        Entries for ``private=True`` actions carry ``"private": True``: they are served
        on ``{priv_root}.{subject}``, not on the public prefixed subject.
        """
        out: list[dict[str, Any]] = []
        for info in self._action_catalog.values():
            entry: dict[str, Any] = {
                "subject": info.subject,
                "description": info.description,
                "schema": info.schema,
            }
            if info.private:
                entry["private"] = True
            out.append(entry)
        return out

    def list_events(self) -> list[dict[str, Any]]:
        """Return catalog metadata for all registered events."""
        return [
            {"subject": info.subject, "description": info.description, "schema": info.schema}
            for info in self._event_catalog.values()
        ]

    # ------------------------------------------------------------------
    # Meta-discovery endpoints
    # ------------------------------------------------------------------

    def _handle_meta_actions(self, subject: str, data: dict, reply: str | None) -> None:
        """Respond to a ``meta.actions`` request with the action catalog."""
        if reply:
            self.reply(
                reply,
                {
                    "instance_id": self._instance_id,
                    "display_name": self._display_name,
                    "prefix": self._topic_prefix,
                    "priv_root": self.priv_root,
                    "actions": self.list_actions(),
                },
            )

    def _handle_meta_events(self, subject: str, data: dict, reply: str | None) -> None:
        """Respond to a ``meta.events`` request with the event catalog."""
        if reply:
            self.reply(
                reply,
                {
                    "instance_id": self._instance_id,
                    "display_name": self._display_name,
                    "prefix": self._topic_prefix,
                    "priv_root": self.priv_root,
                    "events": self.list_events(),
                },
            )

    def _handle_discover(self, subject: str, data: dict, reply: str | None) -> None:
        """Respond to ``_lightfall.discover`` with instance identity and actions."""
        if reply:
            self.reply(
                reply,
                {
                    "instance_id": self._instance_id,
                    "display_name": self._display_name,
                    "prefix": self._topic_prefix,
                    "priv_root": self.priv_root,
                    "actions": self.list_actions(),
                },
            )

    def register_meta_endpoints(self) -> None:
        """Register ``meta.actions`` and ``meta.events`` discovery endpoints."""
        self.register_action(
            "meta.actions",
            self._handle_meta_actions,
            description="List all registered actions",
        )
        self.register_action(
            "meta.events",
            self._handle_meta_events,
            description="List all registered events",
        )
        # Well-known discovery subject (not prefixed)
        self.subscribe("_lightfall.discover", self._handle_discover, main_thread=False)

    # -- Trust & auth --

    def set_trust_manager(self, trust: TrustManager) -> None:
        """Store the trust manager to use for application trust evaluation."""
        self._trust = trust

    def evaluate_trust(self, app_name: str) -> TrustState:
        """Evaluate the trust state for *app_name*.

        Delegates to the configured :class:`TrustManager`.  Returns
        :attr:`TrustState.DENIED` when no trust manager has been set.
        """
        if self._trust is None:
            return TrustState.DENIED
        return self._trust.check(app_name)

    def build_auth_response(
        self,
        *,
        approved: bool,
        reason: str = "",
        app_name: str | None = None,
        extra: Mapping[str, Any] | None = None,
    ) -> dict:
        """Build the reply to an ``auth.request`` handshake.

        ``extra`` carries the application's own approved-reply fields --
        Lightfall adds ``tiled_token``, ``tiled_url`` and ``session_id``; an
        app with nothing to add passes none. When ``app_name`` is given and the
        request is approved, a session capability channel is minted for it and
        its token returned as ``session_token``. A denial carries ``reason``
        when non-empty.
        """
        if approved:
            response: dict = {**(dict(extra) if extra else {})}
            response["status"] = "approved"
            response["contract_version"] = CONTRACT_VERSION
            if app_name:
                token = self.mint_session_channel(app_name)
                response["session_token"] = token
                response["session_subject"] = f"{self.priv_root}.session.{token}"
            return response
        response = {"status": "denied", "contract_version": CONTRACT_VERSION}
        if reason:
            response["reason"] = reason
        return response

    # ------------------------------------------------------------------
    # Capability channels (per-login-session trust)
    # ------------------------------------------------------------------

    @property
    def session_channel_count(self) -> int:
        """Number of live session capability channels."""
        return len(self._session_channels)

    def mint_session_channel(self, app_name: str) -> str:
        """Mint a capability channel for *app_name* and return its token.

        Subscribes ``{priv_root}.session.{token}.>`` and routes requests to
        trusted actions with the app identity attached. Possession of the
        token is proof of a completed auth handshake in the current login
        session.

        Tears down any existing channel(s) for *app_name* first, so a
        re-auth handshake yields exactly one live channel per app rather
        than leaking old tokens that would continue to work indefinitely.
        """
        self.teardown_session_channels(app_name)
        token = new_token()
        wildcard = f"{self.priv_root}.session.{token}.>"
        self._session_channels[token] = _SessionChannel(
            token=token, app_name=app_name, wildcard_subject=wildcard
        )
        self.subscribe(wildcard, self._route_session_message, main_thread=False)
        logger.info("IPCService: minted session channel for '{}'", app_name)
        return token

    def teardown_session_channels(self, app_name: str | None = None) -> None:
        """Tear down session channels — all of them, or one app's.

        Unsubscribes the wildcard subjects and invalidates the tokens. Called
        on logout (all) or trust revocation (per app).
        """
        for token, chan in list(self._session_channels.items()):
            if app_name is not None and chan.app_name != app_name:
                continue
            del self._session_channels[token]
            self.unsubscribe(chan.wildcard_subject)
            logger.info("IPCService: tore down session channel for '{}'", chan.app_name)

    def _route_session_message(self, subject: str, data: dict, reply: str | None) -> None:
        """Route a capability-channel request to its trusted action handler.

        Runs on the NATS loop thread. Resolves the token from the subject,
        validates it, attaches identity, and dispatches honoring the target
        action's ``main_thread`` preference.
        """
        session_prefix = f"{self.priv_root}.session."
        remainder = subject[len(session_prefix) :] if subject.startswith(session_prefix) else ""
        token, _, action_suffix = remainder.partition(".")

        chan = self._session_channels.get(token)
        if chan is None:
            self.reply(reply, error_reply("denied", "Invalid or expired session token"))
            return

        version = data.get("contract_version", CONTRACT_VERSION)
        if version != CONTRACT_VERSION:
            self.reply(
                reply,
                error_reply(
                    "version_mismatch",
                    f"Server speaks contract_version {CONTRACT_VERSION}, got {version}",
                ),
            )
            return

        target = self._trusted_actions.get(action_suffix)
        if target is None:
            self.reply(reply, error_reply("unknown", f"Unknown action: {action_suffix}"))
            return

        data.pop("_identity", None)
        data["_identity"] = {"app_name": chan.app_name, "session_token": token}
        if target.main_thread:
            invoke_in_main_thread(target.callback, action_suffix, data, reply)
        else:
            target.callback(action_suffix, data, reply)

    def _reject_untrusted(self, subject: str, data: dict, reply: str | None) -> None:
        """Reject a request that arrived on a bare (non-channel) trusted subject."""
        logger.warning("IPCService: rejected untrusted request on '{}'", subject)
        self.reply(
            reply,
            error_reply(
                "denied",
                "This action requires a session capability channel; "
                "complete the auth.request handshake and use the session subject.",
            ),
        )

    # ------------------------------------------------------------------
    # Peer discovery
    # ------------------------------------------------------------------

    @staticmethod
    def _dedupe_peers(replies: list[dict], self_id: str) -> list[dict]:
        """De-dupe discovery replies by instance_id and tag the local one.

        The local IPCService answers its own ``_lightfall.discover`` request,
        so its reply is tagged ``is_self=True`` rather than dropped. Sorted
        self-first, then by display_name, then instance_id.
        """
        by_id: dict[str, dict] = {}
        for reply in replies:
            if not isinstance(reply, dict):
                continue
            iid = reply.get("instance_id")
            if not iid or iid in by_id:
                continue
            by_id[iid] = {
                "instance_id": iid,
                "display_name": reply.get("display_name") or "",
                "prefix": reply.get("prefix") or "",
                "is_self": iid == self_id,
            }
        return sorted(
            by_id.values(),
            key=lambda p: (not p["is_self"], p["display_name"].lower(), p["instance_id"]),
        )

    def discover_peers(self, callback: Callable[[list[dict]], Any], timeout_ms: int = 500) -> None:
        """Broadcast a discovery request; deliver the peer list to *callback*.

        Non-blocking. The callback runs on the Qt main thread and receives a
        de-duped list of ``{instance_id, display_name, prefix, is_self}`` dicts
        (the local instance is tagged ``is_self=True``). When not connected the
        callback is invoked immediately with an empty list.
        A very small or zero ``timeout_ms`` may return an empty list, as peers have no time to reply.
        The local instance is included only if its own discovery reply arrives within the window.
        """
        if not self.is_connected or self._loop is None or self._nc is None:
            invoke_in_main_thread(callback, [])
            return

        async def _run() -> None:
            peers = await self._gather_peers(timeout_ms / 1000.0)
            invoke_in_main_thread(callback, peers)

        asyncio.run_coroutine_threadsafe(_run(), self._loop)

    async def _gather_peers(self, timeout_s: float) -> list[dict]:
        """Scatter-gather peers over ``_lightfall.discover``.

        Subscribes a temporary inbox, publishes a discovery request with that
        inbox as the reply subject, collects replies for *timeout_s*, then
        unsubscribes and returns the de-duped peer list.
        """
        if self._nc is None:
            return []
        replies: list[dict] = []

        async def _collect(msg: Any) -> None:
            try:
                replies.append(json.loads(msg.data.decode()))
            except Exception as exc:  # malformed reply — ignore
                logger.debug("IPCService: bad discover reply: {}", exc)

        inbox = self._nc.new_inbox()
        sub = await self._nc.subscribe(inbox, cb=_collect)
        await self._nc.publish("_lightfall.discover", b"{}", reply=inbox)
        try:
            await asyncio.sleep(timeout_s)
        finally:
            try:
                await sub.unsubscribe()
            except Exception as exc:
                logger.debug("IPCService: error unsubscribing discover inbox: {}", exc)
        return self._dedupe_peers(replies, self._instance_id)

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    @property
    def is_connected(self) -> bool:
        """True when the NATS client is connected."""
        with self._connected_lock:
            return self._connected

    def start(self) -> None:
        """Connect to NATS on a background thread.

        Must be called from the main thread: it initializes the
        ``invoke_in_main_thread`` invoker (belt and braces -- ``_get_invoker()``
        also defends against this, but doing it here up front, before the NATS
        thread exists, guarantees the invoker is set up before anything can
        possibly race it) before spawning the background NATS thread that
        delivers callbacks (e.g. ``discover_peers`` replies) via
        ``invoke_in_main_thread``.

        Does nothing when ``nats_url`` is empty or already running.
        """
        if not self._nats_url:
            return
        if self._thread is not None:
            return

        initialize_main_thread_invoker()
        self._shutdown_event.clear()
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(
            target=self._run_loop,
            daemon=True,
            name="ipc-nats",
        )
        self._thread.start()

    def stop(self) -> None:
        """Disconnect from NATS and join the background thread."""
        if self._thread is None:
            return

        # Drain BEFORE setting the shutdown event: once the event is set the
        # serve coroutine returns and _run_loop closes the loop, so any later
        # call into it raises "Event loop is closed".
        if self._loop is not None and not self._loop.is_closed() and self._nc is not None:
            try:
                future = asyncio.run_coroutine_threadsafe(self._drain_and_close(), self._loop)
                future.result(timeout=5)
            except Exception as exc:
                logger.warning("IPCService: error during drain/close: {}", exc)

        self._shutdown_event.set()

        # The serve coroutine polls the shutdown event and returns on its own,
        # letting run_until_complete finish cleanly. Stopping the loop while it
        # is still pending makes run_until_complete raise "Event loop stopped
        # before Future completed.", so only force it when the thread is stuck.
        self._thread.join(timeout=5)
        if self._thread.is_alive() and self._loop is not None and not self._loop.is_closed():
            try:
                self._loop.call_soon_threadsafe(self._loop.stop)
            except RuntimeError:
                # Loop closed between the is_closed() check and the call —
                # the thread is already exiting on its own.
                pass
            self._thread.join(timeout=1)
        self._thread = None
        self._loop = None

    # ------------------------------------------------------------------
    # Subscribe / publish / request
    # ------------------------------------------------------------------

    def subscribe(
        self,
        subject: str,
        callback: Callable[[str, dict, str | None], Any],
        *,
        main_thread: bool = True,
    ) -> None:
        """Register *callback* for messages on *subject*.

        If the service is already connected the NATS subscription is created
        immediately; otherwise it is deferred until the connection is established.

        Args:
            subject: NATS subject to subscribe to.
            callback: Called as ``callback(subject, data, reply)`` where *data*
                is the decoded JSON payload and *reply* is the reply-to subject
                (or ``None``).
            main_thread: If True (default) the callback is dispatched to the Qt
                main thread via ``invoke_in_main_thread``.
        """
        sub = _Subscription(
            subject=subject, callback=callback, main_thread=main_thread, nats_sub=None
        )
        self._subscriptions[subject] = sub

        if self.is_connected and self._loop is not None and self._nc is not None:
            asyncio.run_coroutine_threadsafe(self._create_nats_sub(subject, sub), self._loop)

    def unsubscribe(self, subject: str) -> None:
        """Remove the subscription for *subject*.

        Safe to call even when *subject* was never subscribed.
        """
        sub = self._subscriptions.pop(subject, None)
        if sub is None:
            return

        if sub.nats_sub is not None and self._loop is not None:
            asyncio.run_coroutine_threadsafe(self._drain_sub(sub.nats_sub), self._loop)

    def publish(self, subject: str, data: dict) -> None:
        """JSON-encode *data* and publish to *subject*.

        Dropped silently when not connected.
        """
        if not self.is_connected or self._loop is None or self._nc is None:
            return

        payload = json.dumps(data).encode()
        asyncio.run_coroutine_threadsafe(self._nc.publish(subject, payload), self._loop)

    def request(self, subject: str, data: dict, timeout_ms: int = 1000) -> dict | None:
        """Send a request and wait for a reply.

        Thread-safe — can be called from any thread including the Qt main
        thread.  Blocks the *calling* thread for up to *timeout_ms*.

        Args:
            subject: NATS subject to send the request to.
            data: JSON-serialisable request payload.
            timeout_ms: Maximum time to wait for a reply in milliseconds.

        Returns:
            Decoded JSON reply dict, or ``None`` on timeout / error /
            not connected.
        """
        if not self.is_connected or self._loop is None or self._nc is None:
            return None

        payload = json.dumps(data).encode()
        timeout = timeout_ms / 1000.0

        future = asyncio.run_coroutine_threadsafe(
            self._do_request(payload, subject, timeout), self._loop
        )
        try:
            result = future.result(timeout=timeout + 1.0)
            return result
        except Exception as exc:
            logger.warning("IPCService: request to '{}' failed: {}", subject, exc)
            return None

    async def _do_request(self, payload: bytes, subject: str, timeout: float) -> dict | None:
        """Async helper — execute NATS request/reply."""
        if self._nc is None:
            return None
        try:
            msg = await self._nc.request(subject, payload, timeout=timeout)
            return json.loads(msg.data.decode())
        except TimeoutError:
            logger.debug("IPCService: request to '{}' timed out", subject)
            return None
        except Exception as exc:
            logger.warning("IPCService: request error on '{}': {}", subject, exc)
            return None

    def reply(self, reply_subject: str | None, data: dict) -> None:
        """Send a reply to *reply_subject*.

        No-op when *reply_subject* is falsy (``None`` or empty string).
        """
        if not reply_subject:
            return
        self.publish(reply_subject, data)

    # ------------------------------------------------------------------
    # Internal: event loop runner
    # ------------------------------------------------------------------

    def _run_loop(self) -> None:
        """Entry point for the background daemon thread."""
        loop = self._loop
        if loop is None:
            raise RuntimeError("start() must set the loop before the thread runs")
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._connect_and_serve())
        except Exception as exc:
            logger.error("IPCService: event loop exited with error: {}", exc)
        finally:
            try:
                loop.close()
            except Exception:
                pass

    async def _connect_and_serve(self) -> None:
        """Open NATS connection, re-subscribe, then wait for shutdown."""
        try:
            tls_ctx = _tls_for_url(self._nats_url)
            self._nc = await nats.connect(
                self._nats_url,
                **self._capability.connect_kwargs(),
                tls=tls_ctx,
                error_cb=self._error_cb,
                disconnected_cb=self._disconnected_cb,
                reconnected_cb=self._reconnected_cb,
            )
        except Exception as exc:
            logger.error("IPCService: failed to connect to NATS at {}: {}", self._nats_url, exc)
            return

        with self._connected_lock:
            self._connected = True
        invoke_in_main_thread(self.sigConnectionChanged.emit, True)
        logger.info("IPCService: connected to NATS at {}", self._nats_url)

        # Re-create any subscriptions that were registered before connect
        for subject, sub in list(self._subscriptions.items()):
            await self._create_nats_sub(subject, sub)

        # Wait until stop() signals shutdown
        while not self._shutdown_event.is_set():
            await asyncio.sleep(0.1)

    async def _drain_and_close(self) -> None:
        """Drain pending messages and close the NATS connection."""
        if self._nc is None:
            return
        try:
            await self._nc.drain()
        except Exception as exc:
            logger.debug("IPCService: drain error (may be normal during shutdown): {}", exc)
        with self._connected_lock:
            was_connected = self._connected
            self._connected = False
        if was_connected:
            invoke_in_main_thread(self.sigConnectionChanged.emit, False)

    async def _create_nats_sub(self, subject: str, sub: _Subscription) -> None:
        """Create a NATS subscription and store the handle in *sub*."""
        if self._nc is None:
            return
        handler = self._make_handler(sub)
        try:
            nats_sub = await self._nc.subscribe(subject, cb=handler)
            sub.nats_sub = nats_sub
        except Exception as exc:
            logger.error("IPCService: failed to subscribe to {}: {}", subject, exc)

    @staticmethod
    async def _drain_sub(nats_sub: Any) -> None:
        """Drain a single NATS subscription."""
        try:
            await nats_sub.drain()
        except Exception as exc:
            logger.debug("IPCService: error draining sub: {}", exc)

    # ------------------------------------------------------------------
    # Internal: message handler factory
    # ------------------------------------------------------------------

    def _make_handler(self, sub: _Subscription) -> Callable:
        """Return an async NATS message handler for *sub*."""
        subject = sub.subject

        async def handler(msg: Any) -> None:
            reply: str = msg.reply if msg.reply else ""

            # Decode JSON payload
            try:
                data = json.loads(msg.data.decode())
            except Exception as exc:
                logger.warning("IPCService: malformed JSON on subject '{}': {}", subject, exc)
                if reply and self._nc is not None:
                    error_payload = json.dumps({"error": "malformed JSON"}).encode()
                    try:
                        await self._nc.publish(reply, error_payload)
                    except Exception:
                        pass
                return

            try:
                actual_subject = msg.subject or subject
                if sub.main_thread:
                    invoke_in_main_thread(sub.callback, actual_subject, data, reply)
                else:
                    sub.callback(actual_subject, data, reply)
            except Exception as exc:
                logger.error(
                    "IPCService: unhandled exception in callback for '{}': {}",
                    subject,
                    exc,
                )
                logger.exception(exc)
                if reply:
                    error_payload = json.dumps({"error": str(exc)}).encode()
                    if self._loop is not None and self._nc is not None:
                        asyncio.run_coroutine_threadsafe(
                            self._nc.publish(reply, error_payload),
                            self._loop,
                        )

        return handler

    # ------------------------------------------------------------------
    # Internal: NATS callbacks
    # ------------------------------------------------------------------

    async def _error_cb(self, exc: Exception) -> None:
        # str(exc) is often empty for nats errors (StaleConnection, SlowConsumer, ...)
        msg = str(exc) or type(exc).__name__
        # Connectivity errors fire on every reconnect attempt while the broker
        # is unreachable. Log the first one, then stay silent until we
        # reconnect (cleared in _reconnected_cb).
        if isinstance(
            exc,
            (
                nats.errors.NoServersError,
                nats.errors.ConnectionClosedError,
                nats.errors.StaleConnectionError,
                TimeoutError,
            ),
        ):
            if self._connectivity_error_logged:
                return
            self._connectivity_error_logged = True
            logger.warning(
                "IPCService: NATS {} (further reconnect errors suppressed until reconnect)",
                msg,
            )
        elif "permissions violation" in msg.lower():
            logger.warning("IPCService: NATS permissions violation: {}", msg)
        elif isinstance(exc, nats.errors.SlowConsumerError):
            logger.warning("IPCService: NATS {}", msg)
        else:
            logger.error("IPCService: NATS error: {} ({})", msg, type(exc).__name__)

    async def _disconnected_cb(self) -> None:
        logger.warning("IPCService: disconnected from NATS")
        with self._connected_lock:
            self._connected = False
        invoke_in_main_thread(self.sigConnectionChanged.emit, False)

    async def _reconnected_cb(self) -> None:
        logger.info("IPCService: reconnected to NATS")
        with self._connected_lock:
            self._connected = True
        self._connectivity_error_logged = False
        invoke_in_main_thread(self.sigConnectionChanged.emit, True)
