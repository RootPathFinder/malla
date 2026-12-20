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
        ps.PREF_APP_TOKEN: "apptok123456",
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
        assert ps.subscription_matches(
            [{"node_id": NODE, "sensor_name": "*"}], NODE, "x"
        )
        assert not ps.subscription_matches(None, NODE, "x")


@pytest.mark.unit
class TestDispatch:
    def test_sends_for_subscribed_trip(self):
        n, sent = _run([(1, _prefs())])
        assert n == 1
        assert sent[0]["user_key"] == "ukey123456"
        assert sent[0]["app_token"] == "apptok123456"
        assert "driveway detected" in sent[0]["title"]

    def test_each_user_uses_own_app_token(self):
        users = [
            (1, _prefs()),
            (2, _prefs(**{ps.PREF_APP_TOKEN: "othertok9999", ps.PREF_USER_KEY: "u2"})),
        ]
        _, sent = _run(users)
        assert {s["app_token"] for s in sent} == {"apptok123456", "othertok9999"}

    def test_missing_app_token_skipped_unless_server_fallback(self):
        users = [(1, _prefs(**{ps.PREF_APP_TOKEN: ""}))]
        with patch.object(ps, "get_app_token", return_value=None):
            assert _run(users)[0] == 0
        ps._last_sent.clear()
        with patch.object(ps, "get_app_token", return_value="servertok"):
            n, sent = _run(users)
        assert n == 1 and sent[0]["app_token"] == "servertok"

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


@pytest.mark.unit
class TestPushoverRoutes:
    def test_saves_per_user_token_and_masks(self, operator_client):
        r = operator_client.post(
            "/api/pushover",
            json={
                "enabled": True,
                "app_token": "apptokABCDEFGH",
                "user_key": "userkeyABCDEFGH",
            },
        )
        assert r.status_code == 200
        body = r.get_json()
        assert body["has_app_token"] and body["has_user_key"]
        assert "apptokABCDEFGH" not in r.get_data(as_text=True)
        assert "userkeyABCDEFGH" not in r.get_data(as_text=True)

        # Blank fields keep stored values
        r = operator_client.post("/api/pushover", json={"enabled": True, "priority": 1})
        assert r.status_code == 200 and r.get_json()["has_app_token"]

    def test_profile_page_has_sensor_dropdown_and_pushover_fields(
        self, operator_client
    ):
        html = operator_client.get("/profile").get_data(as_text=True)
        for element_id in (
            'id="notifySensorSelect"',
            'id="notifySensorAddBtn"',
            'id="pushoverAppToken"',
            'id="pushoverUserKey"',
        ):
            assert element_id in html
        assert "/api/detection-sensors/catalog?hours=720" in html

    def test_enable_requires_app_token(self, operator_client):
        with patch(
            "src.malla.services.pushover_service.get_app_token", return_value=None
        ):
            r = operator_client.post(
                "/api/pushover", json={"enabled": True, "user_key": "userkeyABCDEFGH"}
            )
        assert r.status_code == 400
        assert "application token" in r.get_json()["error"]

    def test_test_endpoint_uses_user_token(self, operator_client):
        operator_client.post(
            "/api/pushover",
            json={"app_token": "apptokABCDEFGH", "user_key": "userkeyABCDEFGH"},
        )
        with patch(
            "src.malla.services.pushover_service.send_pushover",
            return_value=(True, "sent"),
        ) as m:
            r = operator_client.post("/api/pushover/test")
        assert r.status_code == 200
        assert m.call_args.kwargs["app_token"] == "apptokABCDEFGH"
