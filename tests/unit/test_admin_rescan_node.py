"""Unit tests for admin node rescan (get_owner + metadata → node_info)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from meshtastic.protobuf import config_pb2, mesh_pb2

from src.malla.database.admin_repository import init_admin_tables
from src.malla.database.connection import get_db_connection
from src.malla.database.repositories import NodeRepository
from src.malla.services.admin_service import (
    AdminConnectionType,
    AdminService,
    get_role_name,
)


@pytest.fixture
def admin_db(tmp_path, monkeypatch):
    db_path = tmp_path / "admin_rescan.db"
    cfg = MagicMock()
    cfg.database_file = str(db_path)
    monkeypatch.setenv("MALLA_DATABASE_FILE", str(db_path))
    monkeypatch.setattr("malla.database.connection.get_config", lambda: cfg)
    monkeypatch.setattr("src.malla.database.connection.get_config", lambda: cfg)
    init_admin_tables()
    conn = get_db_connection()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS node_info (
            node_id INTEGER PRIMARY KEY,
            hex_id TEXT,
            long_name TEXT,
            short_name TEXT,
            hw_model TEXT,
            role TEXT,
            is_licensed INTEGER,
            mac_address TEXT,
            primary_channel TEXT,
            first_seen REAL,
            last_updated REAL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS packet_history (
            id INTEGER PRIMARY KEY,
            timestamp REAL,
            from_node_id INTEGER,
            gateway_id TEXT
        )
        """
    )
    conn.commit()
    conn.close()
    return db_path


def _read_node(node_id: int) -> dict:
    conn = get_db_connection()
    row = conn.execute(
        "SELECT * FROM node_info WHERE node_id = ?", (node_id,)
    ).fetchone()
    conn.close()
    assert row is not None
    return dict(row)


@pytest.fixture
def service(admin_db):
    AdminService._instance = None
    svc = AdminService()
    svc._connection_type = AdminConnectionType.TCP
    svc._gateway_node_id = 0x11111111
    return svc


def _owner_admin_message(
    *,
    long_name: str = "Driveway Node",
    short_name: str = "DRVY",
    hw_model: int = mesh_pb2.HardwareModel.RAK4631,
    role: int = config_pb2.Config.DeviceConfig.Role.CLIENT,
    is_licensed: bool = False,
):
    user = mesh_pb2.User(
        id="!22222222",
        long_name=long_name,
        short_name=short_name,
        hw_model=hw_model,
        role=role,
        is_licensed=is_licensed,
        macaddr=bytes.fromhex("aabbccddeeff"),
    )
    admin_msg = MagicMock()
    admin_msg.HasField = lambda name: name == "get_owner_response"
    admin_msg.get_owner_response = user
    return admin_msg


@pytest.mark.unit
def test_get_role_name():
    assert get_role_name(config_pb2.Config.DeviceConfig.Role.CLIENT) == "CLIENT"
    assert get_role_name(None) is None


@pytest.mark.unit
def test_upsert_node_identity(admin_db):
    NodeRepository.upsert_node_identity(
        0x22222222,
        hex_id="!22222222",
        long_name="Alpha",
        short_name="ALPH",
        hw_model="RAK4631",
        role="CLIENT",
        is_licensed=True,
        mac_address="aa:bb:cc:dd:ee:ff",
    )
    info = _read_node(0x22222222)
    assert info["long_name"] == "Alpha"
    assert info["short_name"] == "ALPH"
    assert info["hw_model"] == "RAK4631"
    assert info["role"] == "CLIENT"

    # Partial update keeps previous values via COALESCE
    NodeRepository.upsert_node_identity(
        0x22222222,
        long_name="Beta",
        short_name=None,
    )
    info = _read_node(0x22222222)
    assert info["long_name"] == "Beta"
    assert info["short_name"] == "ALPH"


@pytest.mark.unit
def test_get_owner_success(service, admin_db):
    publisher = MagicMock()
    publisher.send_get_owner.return_value = 0xABCD
    publisher.get_response.return_value = {
        "admin_message": _owner_admin_message(),
        "from_node": 0x22222222,
    }

    with patch.object(service, "_get_publisher", return_value=publisher):
        result = service.get_owner(0x22222222, max_retries=1, timeout=1.0)

    assert result.success is True
    assert result.response["long_name"] == "Driveway Node"
    assert result.response["short_name"] == "DRVY"
    assert result.response["role"] == "CLIENT"
    assert result.response["is_licensed"] is False
    assert result.response["mac_address"] == "aa:bb:cc:dd:ee:ff"
    publisher.send_get_owner.assert_called_once_with(target_node_id=0x22222222)


@pytest.mark.unit
def test_get_owner_timeout(service, admin_db):
    publisher = MagicMock()
    publisher.send_get_owner.return_value = 0xABCD
    publisher.get_response.return_value = None

    with patch.object(service, "_get_publisher", return_value=publisher):
        result = service.get_owner(0x22222222, max_retries=1, timeout=0.1)

    assert result.success is False
    assert "timeout" in (result.error or "").lower()


@pytest.mark.unit
def test_rescan_node_updates_identity(service, admin_db):
    publisher = MagicMock()
    publisher.send_get_owner.return_value = 0x1111
    publisher.get_response.side_effect = [
        # get_owner
        {
            "admin_message": _owner_admin_message(
                long_name="Rescanned",
                short_name="RSCN",
            ),
            "from_node": 0x22222222,
        },
    ]

    metadata_result = SimpleNamespace(
        success=True,
        error=None,
        log_id=2,
        response={
            "firmware_version": "2.8.0",
            "hw_model": "RAK4631",
            "role": 0,
            "has_wifi": False,
            "has_bluetooth": True,
            "can_shutdown": True,
            "administrable": True,
        },
    )

    with (
        patch.object(service, "_get_publisher", return_value=publisher),
        patch.object(service, "test_node_admin", return_value=metadata_result),
    ):
        result = service.rescan_node(0x22222222, max_retries=1, timeout=1.0)

    assert result.success is True
    assert result.response["long_name"] == "Rescanned"
    assert result.response["short_name"] == "RSCN"
    assert result.response["firmware_version"] == "2.8.0"
    assert result.response["owner_ok"] is True
    assert result.response["metadata_ok"] is True

    info = _read_node(0x22222222)
    assert info["long_name"] == "Rescanned"
    assert info["short_name"] == "RSCN"
    assert info["role"] == "CLIENT"


@pytest.mark.unit
def test_rescan_node_metadata_only_partial(service, admin_db):
    owner_fail = SimpleNamespace(
        success=False,
        error="No response after 1 attempts (timeout)",
        log_id=1,
        response=None,
    )
    metadata_result = SimpleNamespace(
        success=True,
        error=None,
        log_id=2,
        response={
            "firmware_version": "2.7.0",
            "hw_model": "Heltec V3",
            "role": 2,
            "administrable": True,
        },
    )

    with (
        patch.object(service, "get_owner", return_value=owner_fail),
        patch.object(service, "test_node_admin", return_value=metadata_result),
        patch.object(
            service,
            "request_nodeinfo",
            return_value=SimpleNamespace(
                success=False, error="timeout", log_id=3, response=None
            ),
        ),
    ):
        result = service.rescan_node(0x22222222, max_retries=1, timeout=1.0)

    assert result.success is True
    assert result.response["owner_ok"] is False
    assert result.response["metadata_ok"] is True
    assert result.response["firmware_version"] == "2.7.0"
    assert result.response["hw_model"] == "Heltec V3"
    assert result.response["role"] == "ROUTER"
    assert result.error is not None


@pytest.mark.unit
def test_rescan_node_falls_back_to_nodeinfo(service, admin_db):
    owner_fail = SimpleNamespace(
        success=False,
        error="No response after 1 attempts (timeout)",
        log_id=1,
        response=None,
    )
    metadata_result = SimpleNamespace(
        success=True,
        error=None,
        log_id=2,
        response={
            "firmware_version": "2.7.0",
            "hw_model": "Heltec V3",
            "role": 0,
            "administrable": True,
        },
    )
    nodeinfo_ok = SimpleNamespace(
        success=True,
        error=None,
        log_id=3,
        response={
            "hex_id": "!22222222",
            "long_name": "Fallback Name",
            "short_name": "FBCK",
            "hw_model": "Heltec V3",
            "role": "CLIENT",
            "is_licensed": False,
            "mac_address": None,
        },
    )

    with (
        patch.object(service, "get_owner", return_value=owner_fail),
        patch.object(service, "test_node_admin", return_value=metadata_result),
        patch.object(service, "request_nodeinfo", return_value=nodeinfo_ok),
    ):
        result = service.rescan_node(0x22222222, max_retries=1, timeout=1.0)

    assert result.success is True
    assert result.response["owner_ok"] is True
    assert result.response["owner_from_nodeinfo"] is True
    assert result.response["long_name"] == "Fallback Name"
    info = _read_node(0x22222222)
    assert info["long_name"] == "Fallback Name"


@pytest.mark.unit
def test_api_rescan_node_route(service, admin_db):
    from flask import Flask

    from malla.routes.admin_routes import api_rescan_node

    fake = SimpleNamespace(
        success=True,
        error=None,
        log_id=9,
        response={
            "long_name": "API Node",
            "short_name": "API1",
            "hw_model": "RAK4631",
            "role": "CLIENT",
            "firmware_version": "2.8.0",
            "owner_ok": True,
            "metadata_ok": True,
            "updated": True,
        },
    )

    app = Flask(__name__)
    with app.test_request_context("/api/admin/node/!22222222/rescan", method="POST"):
        with patch(
            "malla.routes.admin_routes.get_admin_service", return_value=service
        ):
            with patch.object(service, "rescan_node", return_value=fake) as mocked:
                resp = api_rescan_node("!22222222")

    if isinstance(resp, tuple):
        response, status = resp
    else:
        response, status = resp, 200
    data = response.get_json()
    assert status == 200
    assert data["success"] is True
    assert data["response"]["long_name"] == "API Node"
    assert data["hex_id"] == "!22222222"
    mocked.assert_called_once()
    assert mocked.call_args.kwargs["target_node_id"] == 0x22222222


@pytest.mark.unit
def test_parse_nodeinfo_user_from_packet_dict():
    from src.malla.utils.nodeinfo_request import parse_nodeinfo_user_from_packet

    packet = {
        "from": 0x22222222,
        "decoded": {
            "portnum": "NODEINFO_APP",
            "user": {
                "id": "!22222222",
                "longName": "Solicit Node",
                "shortName": "SOLI",
                "hwModel": "RAK4631",
                "role": "CLIENT",
                "isLicensed": False,
                "macaddr": "aa:bb:cc:dd:ee:ff",
            },
        },
    }
    parsed = parse_nodeinfo_user_from_packet(packet)
    assert parsed is not None
    assert parsed["long_name"] == "Solicit Node"
    assert parsed["short_name"] == "SOLI"
    assert parsed["from_node"] == 0x22222222


@pytest.mark.unit
def test_parse_nodeinfo_user_from_packet_payload():
    from src.malla.utils.nodeinfo_request import parse_nodeinfo_user_from_packet

    user = mesh_pb2.User(
        id="!22222222",
        long_name="Payload Node",
        short_name="PAYL",
        hw_model=mesh_pb2.HardwareModel.RAK4631,
        role=config_pb2.Config.DeviceConfig.Role.CLIENT,
    )
    packet = {
        "fromId": "!22222222",
        "decoded": {
            "portnum": "NODEINFO_APP",
            "payload": user.SerializeToString(),
        },
    }
    parsed = parse_nodeinfo_user_from_packet(packet)
    assert parsed is not None
    assert parsed["long_name"] == "Payload Node"
    assert parsed["short_name"] == "PAYL"
    assert parsed["hw_model"] == "RAK4631"
    assert parsed["role"] == "CLIENT"


@pytest.mark.unit
def test_request_nodeinfo_updates_identity(service, admin_db):
    publisher = MagicMock()
    publisher.request_nodeinfo.return_value = {
        "id": "!22222222",
        "long_name": "Heard Node",
        "short_name": "HRD",
        "hw_model": "RAK4631",
        "role": "CLIENT",
        "is_licensed": False,
        "mac_address": "aa:bb:cc:dd:ee:ff",
    }

    with patch.object(service, "_get_publisher", return_value=publisher):
        result = service.request_nodeinfo(0x22222222, timeout=1.0)

    assert result.success is True
    assert result.response["long_name"] == "Heard Node"
    assert result.response["method"] == "nodeinfo_solicit"
    publisher.request_nodeinfo.assert_called_once_with(
        target_node_id=0x22222222, timeout=1.0
    )
    info = _read_node(0x22222222)
    assert info["long_name"] == "Heard Node"
    assert info["short_name"] == "HRD"


@pytest.mark.unit
def test_request_nodeinfo_timeout(service, admin_db):
    publisher = MagicMock()
    publisher.request_nodeinfo.return_value = None

    with patch.object(service, "_get_publisher", return_value=publisher):
        result = service.request_nodeinfo(0x22222222, timeout=0.1)

    assert result.success is False
    assert "NODEINFO" in (result.error or "")


@pytest.mark.unit
def test_request_nodeinfo_requires_tcp_or_serial(admin_db):
    AdminService._instance = None
    svc = AdminService()
    svc._connection_type = AdminConnectionType.MQTT
    svc._gateway_node_id = 0x11111111

    result = svc.request_nodeinfo(0x22222222, timeout=1.0)
    assert result.success is False
    assert "TCP or Serial" in (result.error or "")


@pytest.mark.unit
def test_api_request_nodeinfo_route(service, admin_db):
    from flask import Flask

    from malla.routes.admin_routes import api_request_nodeinfo

    fake = SimpleNamespace(
        success=True,
        error=None,
        log_id=11,
        response={
            "long_name": "API Solicit",
            "short_name": "APIS",
            "hw_model": "RAK4631",
            "role": "CLIENT",
            "updated": True,
            "method": "nodeinfo_solicit",
        },
    )

    app = Flask(__name__)
    with app.test_request_context(
        "/api/admin/node/!22222222/request-nodeinfo", method="POST"
    ):
        with patch(
            "malla.routes.admin_routes.get_admin_service", return_value=service
        ):
            with patch.object(service, "request_nodeinfo", return_value=fake) as mocked:
                resp = api_request_nodeinfo("!22222222")

    if isinstance(resp, tuple):
        response, status = resp
    else:
        response, status = resp, 200
    data = response.get_json()
    assert status == 200
    assert data["success"] is True
    assert data["response"]["long_name"] == "API Solicit"
    assert data["hex_id"] == "!22222222"
    mocked.assert_called_once()
    assert mocked.call_args.kwargs["target_node_id"] == 0x22222222


@pytest.mark.unit
def test_tcp_publisher_match_nodeinfo_completes_pending():
    import threading

    from src.malla.services.tcp_publisher import TCPPublisher

    publisher = object.__new__(TCPPublisher)
    publisher._pending_nodeinfo_requests = {}
    publisher._pending_nodeinfo_lock = threading.Lock()

    event = threading.Event()
    response_data: dict = {}
    publisher._pending_nodeinfo_requests[0x22222222] = {
        "event": event,
        "response_data": response_data,
        "requested_at": 0,
        "generation": 1,
        "request_id": 0xABCD,
        "completed": False,
    }

    packet = {
        "from": 0x22222222,
        "requestId": 0xABCD,
        "decoded": {
            "portnum": "NODEINFO_APP",
            "requestId": 0xABCD,
            "user": {
                "id": "!22222222",
                "longName": "Matched",
                "shortName": "MTCH",
                "hwModel": "RAK4631",
                "role": "CLIENT",
            },
        },
    }
    assert publisher._match_and_complete_nodeinfo(packet) is True
    assert event.is_set()
    assert response_data["long_name"] == "Matched"


@pytest.mark.unit
def test_is_routing_ack_only():
    from src.malla.services.tcp_publisher import is_routing_ack_only

    assert is_routing_ack_only(None) is False
    assert is_routing_ack_only({}) is False
    assert (
        is_routing_ack_only(
            {
                "is_ack": True,
                "is_nak": False,
                "error_reason": "NONE",
                "routing": {"errorReason": "NONE"},
            }
        )
        is True
    )
    assert (
        is_routing_ack_only(
            {
                "is_ack": False,
                "is_nak": True,
                "error_reason": "NO_RESPONSE",
                "routing": {"errorReason": "NO_RESPONSE"},
            }
        )
        is False
    )
    assert (
        is_routing_ack_only(
            {
                "is_ack": True,
                "is_nak": False,
                "admin_message": object(),
            }
        )
        is False
    )


@pytest.mark.unit
def test_tcp_get_response_ignores_ack_until_admin_payload():
    import threading
    import time

    from meshtastic.protobuf import admin_pb2, mesh_pb2

    from src.malla.services.tcp_publisher import TCPPublisher

    publisher = object.__new__(TCPPublisher)
    publisher._pending_responses = {}
    publisher._response_events = {}
    publisher._response_lock = threading.Lock()
    publisher._admin_response_event = threading.Event()
    publisher._last_admin_response = None

    packet_id = 0xABCD
    publisher._pending_responses[packet_id] = {}

    user = mesh_pb2.User(id="!22222222", long_name="Late Owner", short_name="LATE")
    admin_msg = admin_pb2.AdminMessage(get_owner_response=user)

    def deliver():
        # Routing ACK first (what used to falsely complete get_owner)
        time.sleep(0.05)
        with publisher._response_lock:
            publisher._pending_responses[packet_id] = {
                "is_ack": True,
                "is_nak": False,
                "error_reason": "NONE",
                "routing": {"errorReason": "NONE"},
            }
            event = publisher._response_events.get(packet_id)
            if event:
                event.set()
        # Real ADMIN payload slightly later
        time.sleep(0.1)
        with publisher._response_lock:
            publisher._pending_responses[packet_id] = {
                "is_ack": True,
                "is_nak": False,
                "admin_message": admin_msg,
                "from_node": 0x22222222,
            }
            event = publisher._response_events.get(packet_id)
            if event:
                event.set()

    threading.Thread(target=deliver, daemon=True).start()
    response = publisher.get_response(
        packet_id, timeout=2.0, require_admin_payload=True
    )
    assert response is not None
    assert response.get("admin_message") is not None
    assert response["admin_message"].get_owner_response.long_name == "Late Owner"


@pytest.mark.unit
def test_tcp_get_response_still_returns_ack_when_not_required():
    import threading

    from src.malla.services.tcp_publisher import TCPPublisher

    publisher = object.__new__(TCPPublisher)
    publisher._pending_responses = {}
    publisher._response_events = {}
    publisher._response_lock = threading.Lock()
    publisher._admin_response_event = threading.Event()
    publisher._last_admin_response = None

    packet_id = 0xBEEF
    publisher._pending_responses[packet_id] = {
        "is_ack": True,
        "is_nak": False,
        "error_reason": "NONE",
        "routing": {"errorReason": "NONE"},
    }
    response = publisher.get_response(packet_id, timeout=1.0)
    assert response is not None
    assert response.get("is_ack") is True
    assert response.get("admin_message") is None
