"""Tests for IPCService: topic builder, connection lifecycle, pub/sub."""

from __future__ import annotations

import asyncio
import os
import platform
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from lightfall_utils.ipc.service import ActionInfo, EventInfo, IPCService, _Subscription
from lightfall_utils.ipc.trust import TrustManager, TrustState

# ---------------------------------------------------------------------------
# TestTopicBuilder
# ---------------------------------------------------------------------------


class TestTopicBuilder:
    def _make(self, prefix: str) -> IPCService:
        """Create IPCService via __new__ + manual attribute injection to avoid
        Qt/NATS side effects during topic-builder unit tests."""
        svc = IPCService.__new__(IPCService)
        svc._topic_prefix = prefix
        return svc

    def test_topic_joins_prefix_and_suffix(self):
        svc = self._make("als.7011")
        assert svc.topic("commands.plan.run") == "als.7011.commands.plan.run"

    def test_topic_with_empty_prefix(self):
        svc = self._make("")
        assert svc.topic("commands.plan.run") == "commands.plan.run"


# ---------------------------------------------------------------------------
# TestConnectionLifecycle
# ---------------------------------------------------------------------------


class TestConnectionLifecycle:
    def test_start_does_nothing_when_url_empty(self, qapp):
        svc = IPCService(nats_url="", topic_prefix="test")
        svc.start()
        assert svc._thread is None
        assert not svc.is_connected

    def test_is_connected_initially_false(self, qapp):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        assert not svc.is_connected

    def test_stop_without_start_is_safe(self, qapp):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        # Must not raise even though start() was never called
        svc.stop()

    def test_stop_with_closed_loop_is_safe(self, qapp):
        """The background thread closes the loop when _connect_and_serve exits
        (e.g. NATS connect failed, or the serve loop won the shutdown race).
        stop() must tolerate an already-closed loop."""
        import threading

        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        loop = asyncio.new_event_loop()
        loop.close()
        svc._loop = loop
        thread = threading.Thread(target=lambda: None)
        thread.start()
        thread.join()
        svc._thread = thread

        svc.stop()  # must not raise RuntimeError: Event loop is closed
        assert svc._thread is None
        assert svc._loop is None

    def test_stop_with_closed_loop_and_nc_is_safe(self, qapp):
        """Same, but with a stale NATS client still set — the drain path must
        also tolerate the closed loop."""
        import threading

        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        loop = asyncio.new_event_loop()
        loop.close()
        svc._loop = loop
        svc._nc = MagicMock()
        thread = threading.Thread(target=lambda: None)
        thread.start()
        thread.join()
        svc._thread = thread

        svc.stop()
        assert svc._thread is None


# ---------------------------------------------------------------------------
# TestSubscribePublish
# ---------------------------------------------------------------------------


class TestSubscribePublish:
    @pytest.fixture
    def svc(self, qapp):
        return IPCService(nats_url="nats://localhost:4222", topic_prefix="als.test")

    def test_subscribe_stores_subscription(self, svc):
        cb = MagicMock()
        svc.subscribe("als.test.events.foo", cb)
        assert "als.test.events.foo" in svc._subscriptions
        sub = svc._subscriptions["als.test.events.foo"]
        assert sub.callback is cb
        assert sub.main_thread is True  # default

    def test_subscribe_background_dispatch(self, svc):
        cb = MagicMock()
        svc.subscribe("als.test.events.bar", cb, main_thread=False)
        sub = svc._subscriptions["als.test.events.bar"]
        assert sub.main_thread is False

    def test_unsubscribe_removes_subscription(self, svc):
        cb = MagicMock()
        svc.subscribe("als.test.cmd.run", cb)
        assert "als.test.cmd.run" in svc._subscriptions
        svc.unsubscribe("als.test.cmd.run")
        assert "als.test.cmd.run" not in svc._subscriptions

    def test_unsubscribe_nonexistent_is_safe(self, svc):
        # Must not raise for an unknown subject
        svc.unsubscribe("nope.does.not.exist")

    def test_publish_drops_when_not_connected(self, svc):
        # svc has never been started — is_connected is False
        svc.publish("als.test.cmd.run", {"plan": "count"})  # must not raise

    def test_reply_drops_when_no_reply_subject_empty_string(self, svc):
        svc.reply("", {"status": "ok"})  # must not raise

    def test_reply_drops_when_no_reply_subject_none(self, svc):
        svc.reply(None, {"status": "ok"})  # must not raise


# ---------------------------------------------------------------------------
# TestDataClasses
# ---------------------------------------------------------------------------


class TestDataClasses:
    def test_action_info_fields(self):
        ai = ActionInfo(subject="als.cmd.run", description="Run a plan")
        assert ai.subject == "als.cmd.run"
        assert ai.description == "Run a plan"
        assert ai.schema is None

    def test_action_info_with_schema(self):
        schema = {"type": "object", "properties": {"plan": {"type": "string"}}}
        ai = ActionInfo(subject="als.cmd.run", description="Run a plan", schema=schema)
        assert ai.schema == schema

    def test_event_info_fields(self):
        ei = EventInfo(subject="als.events.started", description="Plan started")
        assert ei.subject == "als.events.started"
        assert ei.description == "Plan started"
        assert ei.schema is None

    def test_event_info_with_schema(self):
        schema = {"type": "object", "properties": {"status": {"type": "string"}}}
        ei = EventInfo(subject="als.events.started", description="Plan started", schema=schema)
        assert ei.schema == schema

    def test_subscription_fields(self):
        cb = MagicMock()
        sub = _Subscription(subject="als.test.foo", callback=cb, main_thread=True, nats_sub=None)
        assert sub.subject == "als.test.foo"
        assert sub.callback is cb
        assert sub.main_thread is True
        assert sub.nats_sub is None


# ---------------------------------------------------------------------------
# TestMakeHandler
# ---------------------------------------------------------------------------


class TestMakeHandler:
    def _make_svc(self):
        return IPCService(nats_url="nats://localhost:4222", topic_prefix="test")

    @patch("lightfall_utils.ipc.service.invoke_in_main_thread")
    def test_handler_dispatches_to_main_thread(self, mock_invoke, qapp):
        svc = self._make_svc()
        callback = MagicMock()
        sub = _Subscription(subject="test.foo", callback=callback, main_thread=True, nats_sub=None)
        handler = svc._make_handler(sub)

        msg = MagicMock()
        msg.subject = "test.foo"
        msg.data = b'{"key": "value"}'
        msg.reply = ""

        asyncio.run(handler(msg))
        mock_invoke.assert_called_once_with(callback, "test.foo", {"key": "value"}, "")

    def test_handler_calls_callback_directly_off_main_thread(self, qapp):
        svc = self._make_svc()
        callback = MagicMock()
        sub = _Subscription(subject="test.foo", callback=callback, main_thread=False, nats_sub=None)
        handler = svc._make_handler(sub)

        msg = MagicMock()
        msg.subject = "test.foo"
        msg.data = b'{"x": 42}'
        msg.reply = "test._INBOX.reply"

        asyncio.run(handler(msg))
        callback.assert_called_once_with("test.foo", {"x": 42}, "test._INBOX.reply")

    def test_handler_ignores_malformed_json(self, qapp):
        svc = self._make_svc()
        callback = MagicMock()
        sub = _Subscription(subject="test.foo", callback=callback, main_thread=False, nats_sub=None)
        handler = svc._make_handler(sub)

        msg = MagicMock()
        msg.subject = "test.foo"
        msg.data = b"not valid json {"
        msg.reply = ""

        asyncio.run(handler(msg))
        callback.assert_not_called()

    def test_handler_catches_callback_exception(self, qapp):
        svc = self._make_svc()
        callback = MagicMock(side_effect=RuntimeError("boom"))
        sub = _Subscription(subject="test.foo", callback=callback, main_thread=False, nats_sub=None)
        handler = svc._make_handler(sub)

        msg = MagicMock()
        msg.subject = "test.foo"
        msg.data = b'{"ok": true}'
        msg.reply = ""

        # Must not raise even though callback raises
        asyncio.run(handler(msg))
        callback.assert_called_once()


# ---------------------------------------------------------------------------
# TestAuthHandshake
# ---------------------------------------------------------------------------


class TestAuthHandshake:
    def test_evaluate_trust_unknown_app(self):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        trust = TrustManager()
        svc.set_trust_manager(trust)
        assert svc.evaluate_trust("newapp") == TrustState.UNKNOWN

    def test_evaluate_trust_approved_app(self):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        trust = TrustManager()
        trust.approve("tsuchinoko")
        svc.set_trust_manager(trust)
        assert svc.evaluate_trust("tsuchinoko") == TrustState.APPROVED

    def test_evaluate_trust_denied_app(self):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        trust = TrustManager()
        trust.deny("badapp")
        svc.set_trust_manager(trust)
        assert svc.evaluate_trust("badapp") == TrustState.DENIED

    def test_evaluate_trust_no_manager_returns_denied(self):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        assert svc.evaluate_trust("anyapp") == TrustState.DENIED

    def test_build_auth_response_approved_mints_a_channel_and_carries_extra_fields(self):
        svc = IPCService("nats://unused", topic_prefix="als.test")
        svc.set_trust_manager(TrustManager())
        reply = svc.build_auth_response(
            approved=True, app_name="camphor-mcp", extra={"tiled_url": "https://t"}
        )
        assert reply["status"] == "approved"
        assert reply["tiled_url"] == "https://t"
        assert reply["contract_version"] == 1
        assert isinstance(reply["session_token"], str) and len(reply["session_token"]) > 20
        assert svc.session_channel_count == 1

    def test_build_auth_response_extra_cannot_overwrite_status(self):
        svc = IPCService("nats://unused", topic_prefix="als.test")
        svc.set_trust_manager(TrustManager())
        reply = svc.build_auth_response(approved=True, extra={"status": "hijacked"})
        assert reply["status"] == "approved"

    def test_build_auth_response_denied_carries_reason_only_when_given(self):
        svc = IPCService("nats://unused")
        assert svc.build_auth_response(approved=False) == {
            "status": "denied",
            "contract_version": 1,
        }
        assert svc.build_auth_response(approved=False, reason="timeout")["reason"] == "timeout"


# ---------------------------------------------------------------------------
# TestRequest
# ---------------------------------------------------------------------------


@pytest.fixture
def _reset_conn_state():
    """Reset connection state the test may have set on the services it builds."""
    made: list[IPCService] = []
    yield made
    for svc in made:
        svc._nc = None
        with svc._connected_lock:
            svc._connected = False


class TestRequest:
    def test_request_returns_none_when_not_connected(self, qapp):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        # Never started, so not connected
        result = svc.request("test.ping", {})
        assert result is None

    def test_request_returns_none_when_no_loop(self, qapp, _reset_conn_state):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        _reset_conn_state.append(svc)
        # Manually set connected but no loop
        with svc._connected_lock:
            svc._connected = True
        svc._loop = None
        result = svc.request("test.ping", {})
        assert result is None


# ---------------------------------------------------------------------------
# TestInstanceIdentity
# ---------------------------------------------------------------------------


class TestInstanceIdentity:
    @pytest.fixture
    def svc(self, qapp):
        return IPCService(nats_url="nats://localhost:4222", topic_prefix="als.test")

    def test_instance_id_contains_hostname(self, svc):
        assert platform.node() in svc.instance_id

    def test_instance_id_contains_pid(self, svc):
        assert str(os.getpid()) in svc.instance_id

    def test_display_name_defaults_to_none(self, svc):
        assert svc.display_name is None

    def test_display_name_settable(self, svc):
        svc.display_name = "CMS Hutch"
        assert svc.display_name == "CMS Hutch"


class TestCapabilityConnect:
    def test_connect_uses_capability(self, qapp, _reset_conn_state):
        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        _reset_conn_state.append(svc)
        svc._shutdown_event.set()
        fake_nc = MagicMock()
        with patch("lightfall_utils.ipc.service.nats.connect", new=MagicMock()) as conn:

            async def _fake(*a, **kw):
                return fake_nc

            conn.side_effect = _fake
            asyncio.run(svc._connect_and_serve())
        kwargs = conn.call_args.kwargs
        assert kwargs["token"] == svc._capability.secret
        assert kwargs["inbox_prefix"] == svc._capability.inbox_prefix
        assert svc.priv_root == svc._capability.priv_root

    def test_permission_violation_is_logged(self, qapp):
        import nats.errors
        from loguru import logger

        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        records = []
        hid = logger.add(lambda m: records.append(m.record), level="WARNING")
        try:
            asyncio.run(
                svc._error_cb(
                    nats.errors.Error('permissions violation for subscription to "lab.x"')
                )
            )
        finally:
            logger.remove(hid)
        assert any(r["level"].name == "WARNING" and "lab.x" in r["message"] for r in records)


# ---------------------------------------------------------------------------
# TestCleanShutdown
# ---------------------------------------------------------------------------


class TestCleanShutdown:
    def test_stop_after_connect_logs_no_error(self, qapp, _reset_conn_state):
        """A normal connect-then-stop must not log the serve loop as failed.

        Regression for GlitchTip LIGHTFALL-2: stop() set the shutdown event and
        then called ``loop.stop()`` straight away, while the serve coroutine was
        still sleeping in its 0.1 s poll. ``run_until_complete`` then raised
        "Event loop stopped before Future completed.", which _run_loop logged
        at ERROR on every ordinary app exit.
        """
        import time

        from loguru import logger

        svc = IPCService(nats_url="nats://localhost:4222", topic_prefix="test")
        _reset_conn_state.append(svc)
        fake_nc = MagicMock()
        fake_nc.drain = AsyncMock()
        fake_nc.subscribe = AsyncMock()

        async def _fake_connect(*a, **kw):
            return fake_nc

        records = []
        hid = logger.add(lambda m: records.append(m.record), level="ERROR")
        try:
            with patch(
                "lightfall_utils.ipc.service.nats.connect", new=MagicMock(side_effect=_fake_connect)
            ):
                svc.start()
                deadline = time.monotonic() + 5.0
                while not svc.is_connected and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert svc.is_connected
                svc.stop()
        finally:
            logger.remove(hid)

        assert svc._thread is None
        fake_nc.drain.assert_awaited_once()
        assert [r["message"] for r in records] == []


# ---------------------------------------------------------------------------
# TLS selection (nats-py >= 2.17 makes tls= mean "TLS required")
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "nats://127.0.0.1:4222",
        "nats://localhost:4222",
        "nats://[::1]:4222",
        "nats://LOCALHOST:4222",
    ],
)
def test_tls_for_loopback_url_is_none(url):
    from lightfall_utils.ipc.service import _tls_for_url

    assert _tls_for_url(url) is None


def test_tls_for_remote_url_is_default_context():
    import ssl

    from lightfall_utils.ipc.service import _tls_for_url

    assert isinstance(_tls_for_url("nats://broker.example.org:4222"), ssl.SSLContext)
