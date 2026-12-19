"""Tests for per-user Pushover detection alerts."""

from __future__ import annotations

import time
from unittest.mock import patch

import pytest

from malla.services import pushover_service as ps

NODE = 0xAABBCC01


@pytest.fixture(autouse=True)
def _reset():
    ps._last_sent.clear()
    yield
    ps._last_sent.clear()


def _prefs(**over):
    base = {
        ps.PREF_ENABLED: True,
        ps.PREF_USER_KEY: "ukey123456",
        "detection_notification_subscriptions": [
            {"node_id": NODE, "sensor_name": "driveway"}
        ],
    }
    base.update(over)
    return base


def _run(users, payload=b"driveway detected", **kw):
    sent = []
    with patch.object(ps, "_enqueue", side_effect=sent.append):
        n = ps.dispatch_detection_event(NODE, payload, users=users, **kw)
    return n, sent


@pytest.mark.unit
class TestMatching:
    def test_specific_and_wildcard(self):
        subs = [{"node_id": NODE, "sensor_name": "driveway"}]
        assert ps.subscription_matches(subs, NODE, "Driveway")
        assert not ps.subscription_matches(subs, NODE, "garage")
        assert not ps.subscription_matches(subs, NODE + 1, "driveway")
        assert ps.subscription_matches([{"node_id": NODE, "sensor_name": "*"}], NODE, "x")
        assert not ps.subscription_matches(None, NODE, "x")


@pytest.mark.unit
class TestDispatch:
    def test_sends_for_subscribed_trip(self):
        n, sent = _run([(1, _prefs())])
        assert n == 1
        assert sent[0]["user_key"] == "ukey123456"
        assert "driveway detected" in sent[0]["title"]

    def test_skips_disabled_or_no_key_or_unsubscribed(self):
        users = [
            (1, _prefs(**{ps.PREF_ENABLED: False})),
            (2, _prefs(**{ps.PREF_USER_KEY: ""})),
            (3, _prefs(detection_notification_subscriptions=[])),
        ]
        n, _ = _run(users)
        assert n == 0

    def test_cooldown(self):
        users = [(1, _prefs())]
        assert _run(users)[0] == 1
        assert _run(users)[0] == 0

    def test_cleared_only_when_opted_in(self):
        payload = b"driveway cleared active_ms=2000 burst_ms=3000"
        assert _run([(1, _prefs())], payload)[0] == 0
        n, sent = _run([(2, _prefs(**{ps.PREF_ON_CLEARED: True}))], payload)
        assert n == 1 and "cleared" in sent[0]["title"]

    def test_state_and_old_events_ignored(self):
        assert _run([(1, _prefs())], b"driveway state: 1")[0] == 0
        assert _run([(1, _prefs())], timestamp=time.time() - 3600)[0] == 0


@pytest.mark.unit
class TestSend:
    def test_no_token(self):
        with patch.object(ps, "get_app_token", return_value=None):
            ok, detail = ps.send_pushover("u", "t", "m")
        assert not ok and "token" in detail

    def test_send_posts_and_never_raises(self):
        with patch.object(ps.urllib.request, "urlopen", side_effect=OSError("boom")):
            ok, detail = ps.send_pushover("u", "t", "m", app_token="tok")
        assert not ok and "boom" in detail

        class Resp:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        with patch.object(ps.urllib.request, "urlopen", return_value=Resp()) as m:
            ok, _ = ps.send_pushover("u", "t", "m", app_token="tok", priority=5)
        assert ok
        assert b"priority=1" in m.call_args[0][0].data

    def test_mask_key(self):
        assert ps.mask_key("abcdefghijkl").endswith("ijkl")
        assert "abcdefghijkl" not in ps.mask_key("abcdefghijkl")
