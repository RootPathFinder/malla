"""Helpers for soliciting NODEINFO_APP identity without admin rights."""

from __future__ import annotations

from typing import Any

from meshtastic.protobuf import config_pb2, mesh_pb2


def normalize_node_id(value: Any) -> int | None:
    """Normalize fromId/from fields to an unsigned 32-bit node id."""
    if value is None or value == "":
        return None
    if isinstance(value, int):
        return int(value) & 0xFFFFFFFF
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("!"):
            text = text[1:]
        try:
            return int(text, 16) & 0xFFFFFFFF
        except ValueError:
            try:
                return int(text) & 0xFFFFFFFF
            except ValueError:
                return None
    return None


def _hw_model_name(hw_model_value: int) -> str:
    try:
        hw_enum = mesh_pb2.HardwareModel.ValueType(hw_model_value)
        return mesh_pb2.HardwareModel.Name(hw_enum).replace("UNSET", "Unknown")
    except ValueError:
        return str(hw_model_value)


def _role_name(role_value: int) -> str:
    try:
        role_enum = config_pb2.Config.DeviceConfig.Role.ValueType(int(role_value))
        return config_pb2.Config.DeviceConfig.Role.Name(role_enum)
    except ValueError:
        return str(role_value)


def user_dict_from_protobuf(user: mesh_pb2.User, node_id: int | None = None) -> dict[str, Any]:
    """Convert a mesh User protobuf into a JSON-friendly identity dict."""
    mac_address = None
    if getattr(user, "macaddr", None):
        try:
            mac_address = user.macaddr.hex(":")
        except Exception:
            mac_address = None

    hw_model = _hw_model_name(int(user.hw_model)) if user.hw_model else None
    role = _role_name(int(user.role)) if user.role is not None else None

    hex_id = getattr(user, "id", None) or (
        f"!{node_id:08x}" if node_id is not None else None
    )
    return {
        "id": hex_id,
        "long_name": user.long_name or None,
        "short_name": user.short_name or None,
        "hw_model": hw_model,
        "role": role,
        "is_licensed": bool(user.is_licensed),
        "mac_address": mac_address,
    }


def parse_nodeinfo_user_from_packet(packet: dict[str, Any]) -> dict[str, Any] | None:
    """Extract identity fields from a NODEINFO_APP packet dict."""
    decoded = packet.get("decoded") or {}
    from_node = normalize_node_id(packet.get("from") or packet.get("fromId"))

    user_obj = decoded.get("user")
    if isinstance(user_obj, dict):
        long_name = user_obj.get("longName") or user_obj.get("long_name")
        short_name = user_obj.get("shortName") or user_obj.get("short_name")
        hw = user_obj.get("hwModel") or user_obj.get("hw_model")
        role = user_obj.get("role")
        mac = user_obj.get("macaddr") or user_obj.get("mac_address")
        if isinstance(hw, int):
            hw = _hw_model_name(hw)
        if isinstance(role, int):
            role = _role_name(role)
        if isinstance(mac, (bytes, bytearray)):
            mac = bytes(mac).hex(":")
        return {
            "id": user_obj.get("id")
            or (f"!{from_node:08x}" if from_node is not None else None),
            "long_name": long_name or None,
            "short_name": short_name or None,
            "hw_model": hw,
            "role": role,
            "is_licensed": bool(
                user_obj.get("isLicensed")
                if "isLicensed" in user_obj
                else user_obj.get("is_licensed")
            ),
            "mac_address": mac,
            "from_node": from_node,
        }

    payload = decoded.get("payload")
    if isinstance(payload, (bytes, bytearray)):
        try:
            user = mesh_pb2.User()
            user.ParseFromString(bytes(payload))
            parsed = user_dict_from_protobuf(user, from_node)
            parsed["from_node"] = from_node
            return parsed
        except Exception:
            return None

    return None
