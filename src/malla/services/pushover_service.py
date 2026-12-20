"""Per-user Pushover delivery for detection-sensor alerts.

Users store ``pushover_*`` keys in their preferences, including their own
Pushover application token. A server-wide token (``pushover_app_token`` /
``MALLA_PUSHOVER_APP_TOKEN``) is an optional fallback for users without one.
"""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from ..utils.detection_payload import (
    format_dwell_label,
    normalize_detection_sensor_name,
    parse_detection_payload,
)

logger = logging.getLogger(__name__)

PUSHOVER_URL = "https://api.pushover.net/1/messages.json"
DEFAULT_COOLDOWN_SECS = 60
MAX_EVENT_AGE_SECS = 120

PREF_ENABLED = "pushover_enabled"
PREF_APP_TOKEN = "pushover_app_token"
PREF_USER_KEY = "pushover_user_key"
PREF_DEVICE = "pushover_device"
PREF_PRIORITY = "pushover_priority"
PREF_COOLDOWN = "pushover_cooldown_secs"
PREF_ON_CLEARED = "pushover_notify_cleared"

_last_sent: dict[tuple[int, int, str], float] = {}
_last_sent_lock = threading.Lock()
_queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=200)
_worker: threading.Thread | None = None
_worker_lock = threading.Lock()


def get_app_token() -> str | None:
    from ..config import get_config

    token = getattr(get_config(), "pushover_app_token", None)
    return token.strip() if isinstance(token, str) and token.strip() else None


def resolve_app_token(prefs: dict) -> str | None:
    """User's own app token, else the server fallback."""
    token = prefs.get(PREF_APP_TOKEN)
    if isinstance(token, str) and token.strip():
        return token.strip()
    return get_app_token()


def mask_key(key: str | None) -> str:
    if not key:
        return ""
    return key[:2] + "…" + key[-4:] if len(key) > 8 else "…"


def send_pushover(
    user_key: str,
    title: str,
    message: str,
    *,
    priority: int = 0,
    device: str | None = None,
    url: str | None = None,
    app_token: str | None = None,
    timeout: float = 5.0,
) -> tuple[bool, str]:
    """Send one message. Never raises; returns (ok, detail)."""
    token = app_token or get_app_token()
    if not token:
        return False, "Missing Pushover application token"
    if not user_key:
        return False, "Missing Pushover user key"
    fields: dict[str, Any] = {
        "token": token,
        "user": user_key,
        "title": title[:250],
        "message": message[:1024] or "(empty)",
        "priority": max(-1, min(1, int(priority))),
    }
    if device:
        fields["device"] = device
    if url:
        fields["url"] = url
    try:
        data = urllib.parse.urlencode(fields).encode()
        req = urllib.request.Request(PUSHOVER_URL, data=data, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            ok = 200 <= resp.status < 300
            return ok, "sent" if ok else f"HTTP {resp.status}"
    except urllib.error.HTTPError as e:
        detail = ""
        try:
            detail = ", ".join(json.loads(e.read().decode()).get("errors", []))
        except Exception:
            pass
        logger.warning("Pushover HTTP %s: %s", e.code, detail)
        return False, detail or f"HTTP {e.code}"
    except Exception as e:  # noqa: BLE001
        logger.warning("Pushover send failed: %s", e)
        return False, str(e)


def subscription_matches(subscriptions: Any, node_id: int, sensor_name: str) -> bool:
    """Same rules as detection-notifications.js: node match, sensor or ``*``."""
    if not isinstance(subscriptions, list):
        return False
    event_sensor = normalize_detection_sensor_name(sensor_name).lower()
    for sub in subscriptions:
        if not isinstance(sub, dict):
            continue
        try:
            raw_node = sub.get("node_id")
            if raw_node is None and sub.get("node_hex"):
                raw_node = int(str(sub["node_hex"]).lstrip("!"), 16)
            if raw_node is None or int(raw_node) != int(node_id):
                continue
        except (TypeError, ValueError):
            continue
        sub_sensor = normalize_detection_sensor_name(sub.get("sensor_name") or "*")
        if sub_sensor in ("*", "") or sub_sensor.lower() == event_sensor:
            return True
    return False


def _cooldown_ok(user_id: int, node_id: int, sensor: str, cooldown: float) -> bool:
    now = time.time()
    key = (user_id, node_id, sensor.lower())
    with _last_sent_lock:
        last = _last_sent.get(key)
        if last is not None and now - last < cooldown:
            return False
        _last_sent[key] = now
    return True


def _node_label(node_id: int) -> str:
    try:
        from ..database.connection import get_db_connection

        conn = get_db_connection()
        try:
            row = conn.execute(
                "SELECT long_name, short_name FROM node_info WHERE node_id = ?",
                (node_id,),
            ).fetchone()
        finally:
            conn.close()
        if row:
            name = row["long_name"] or row["short_name"]
            if name:
                return str(name)
    except Exception:
        pass
    return f"!{int(node_id):08x}"


def build_message(parsed: dict[str, Any], node_id: int) -> tuple[str, str]:
    sensor = parsed.get("sensor_name") or "sensor"
    node = _node_label(node_id)
    if parsed["event_kind"] == "cleared":
        title = f"{sensor} cleared"
        extra = format_dwell_label(parsed.get("active_ms"))
        body = f"{sensor} cleared on {node}" + (f" (active {extra})" if extra else "")
    else:
        title = f"{sensor} detected"
        extra = format_dwell_label(parsed.get("burst_ms") or parsed.get("dwell_ms"))
        body = f"{sensor} detected on {node}" + (f" ({extra})" if extra else "")
    return title, body


def dispatch_detection_event(
    node_id: int,
    raw_payload: Any,
    *,
    timestamp: float | None = None,
    users: list[tuple[int, dict]] | None = None,
) -> int:
    """Send Pushover messages to matching users. Returns the number sent.

    ``users`` (user_id, prefs) is injectable for tests; otherwise loaded from DB.
    """
    if timestamp is not None and time.time() - timestamp > MAX_EVENT_AGE_SECS:
        return 0
    parsed = parse_detection_payload(raw_payload)
    kind = parsed["event_kind"]
    if kind not in ("trip", "cleared") or not parsed["sensor_name"]:
        return 0
    if users is None:
        from .auth_service import AuthService

        users = []
        for u in AuthService.list_users():
            users.append((u.id, AuthService.get_user_preferences(u.id)))

    sent = 0
    for user_id, prefs in users:
        if not prefs.get(PREF_ENABLED) or not prefs.get(PREF_USER_KEY):
            continue
        app_token = resolve_app_token(prefs)
        if not app_token:
            continue
        if kind == "cleared" and not prefs.get(PREF_ON_CLEARED):
            continue
        if not subscription_matches(
            prefs.get("detection_notification_subscriptions"),
            node_id,
            parsed["sensor_name"],
        ):
            continue
        try:
            cooldown = float(prefs.get(PREF_COOLDOWN, DEFAULT_COOLDOWN_SECS))
        except (TypeError, ValueError):
            cooldown = DEFAULT_COOLDOWN_SECS
        if not _cooldown_ok(user_id, node_id, parsed["sensor_name"], cooldown):
            continue
        title, body = build_message(parsed, node_id)
        try:
            priority = int(prefs.get(PREF_PRIORITY, 0))
        except (TypeError, ValueError):
            priority = 0
        _enqueue(
            {
                "user_key": prefs[PREF_USER_KEY],
                "app_token": app_token,
                "title": title,
                "message": body,
                "priority": priority,
                "device": prefs.get(PREF_DEVICE) or None,
            }
        )
        sent += 1
    return sent


def _enqueue(item: dict[str, Any]) -> None:
    _ensure_worker()
    try:
        _queue.put_nowait(item)
    except queue.Full:
        logger.warning("Pushover queue full; dropping message")


def _ensure_worker() -> None:
    global _worker  # noqa: PLW0603
    with _worker_lock:
        if _worker is None or not _worker.is_alive():
            _worker = threading.Thread(
                target=_run_worker, daemon=True, name="pushover-worker"
            )
            _worker.start()


def _run_worker() -> None:
    while True:
        item = _queue.get()
        try:
            send_pushover(**item)
        except Exception:  # noqa: BLE001
            logger.exception("Pushover worker error")


def notify_detection_packet(
    node_id: int | None, portnum: int | None, raw_payload: Any
) -> None:
    """Ingest hook: safe to call for every packet; never raises."""
    if portnum != 10 or not node_id:
        return
    try:
        dispatch_detection_event(int(node_id), raw_payload, timestamp=time.time())
    except Exception:  # noqa: BLE001
        logger.exception("Pushover dispatch failed")
