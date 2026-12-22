"""
API routes for the Meshtastic Mesh Health Web UI
"""

import json
import logging
import time
from datetime import UTC, datetime
from typing import Any

from flask import Blueprint, jsonify, request

from ..database import (
    DashboardRepository,
    LocationRepository,
    NodeRepository,
    PacketRepository,
    TracerouteRepository,
    get_db_connection,
)
from ..models.traceroute import TraceroutePacket
from ..services.analytics_service import AnalyticsService
from ..services.location_service import LocationService
from ..services.meshtastic_service import MeshtasticService
from ..services.node_service import NodeService
from ..services.traceroute_service import TracerouteService
from ..utils.cache_utils import cache_response
from ..utils.detection_events import join_detection_events, join_detection_readings
from ..utils.detection_payload import parse_detection_payload
from ..utils.export import (
    export_analytics_to_json,
    export_nodes_to_csv,
    export_nodes_to_geojson,
    export_packets_to_csv,
    get_export_formats,
)
from ..utils.formatting import format_node_display_name
from ..utils.node_utils import (
    convert_node_id,
    get_bulk_node_names,
    get_bulk_node_short_names,
)
from ..utils.performance import get_metrics, get_slow_functions
from ..utils.serialization_utils import convert_bytes_to_base64, sanitize_floats
from ..utils.traceroute_utils import parse_traceroute_payload

logger = logging.getLogger(__name__)
api_bp = Blueprint("api", __name__, url_prefix="/api")


@api_bp.route("/stats")
@cache_response(ttl_seconds=30)  # Cache for 30 seconds
def api_stats():
    """API endpoint for dashboard statistics."""
    logger.info("API stats endpoint accessed")
    try:
        gateway_id = request.args.get("gateway_id")
        stats = DashboardRepository.get_stats(gateway_id=gateway_id)
        response = safe_jsonify(stats)
        # Add cache headers for client-side caching
        response.headers["Cache-Control"] = "public, max-age=30"
        return response
    except Exception as e:
        logger.error(f"Error in API stats: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/meshtastic/hardware-models")
def api_hardware_models():
    """API endpoint for available hardware models from Meshtastic protobuf."""
    logger.info("API hardware models endpoint accessed")
    try:
        hardware_models = MeshtasticService.get_hardware_models()
        return jsonify({"hardware_models": hardware_models})
    except Exception as e:
        logger.error(f"Error in API hardware models: {e}")
        return jsonify({"error": str(e), "hardware_models": []}), 500


@api_bp.route("/meshtastic/packet-types")
def api_packet_types():
    """API endpoint for available packet types from Meshtastic protobuf."""
    logger.info("API packet types endpoint accessed")
    try:
        packet_types = MeshtasticService.get_packet_types()
        return jsonify({"packet_types": packet_types})
    except Exception as e:
        logger.error(f"Error in API packet types: {e}")
        return jsonify({"error": str(e), "packet_types": []}), 500


@api_bp.route("/meshtastic/node-roles")
def api_node_roles():
    """API endpoint for available node roles from Meshtastic protobuf."""
    logger.info("API node roles endpoint accessed")
    try:
        node_roles = MeshtasticService.get_node_roles()
        return jsonify({"node_roles": node_roles})
    except Exception as e:
        logger.error(f"Error in API node roles: {e}")
        return jsonify({"error": str(e), "node_roles": []}), 500


@api_bp.route("/analytics")
@cache_response(ttl_seconds=30)  # Cache for 30 seconds
def api_analytics():
    """API endpoint for analytics data."""
    logger.info("API analytics endpoint accessed")
    try:
        gateway_id = request.args.get("gateway_id")
        from_node = request.args.get("from_node", type=int)
        hop_count = request.args.get("hop_count", type=int)
        days = request.args.get("days", 1, type=int)
        if days not in (1, 7, 30):
            days = 1

        analytics_data = AnalyticsService.get_analytics_data(
            gateway_id=gateway_id, from_node=from_node, hop_count=hop_count, days=days
        )
        response = safe_jsonify(analytics_data)
        # Add cache headers for client-side caching
        response.headers["Cache-Control"] = "public, max-age=30"
        return response
    except Exception as e:
        logger.error(f"Error in API analytics: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/packets")
def api_packets():
    """API endpoint for packet data."""
    logger.info("API packets endpoint accessed")
    try:
        limit = request.args.get("limit", 100, type=int)
        page = request.args.get("page", 1, type=int)
        offset = (page - 1) * limit

        # Build filters
        filters: dict[str, Any] = {}
        gateway_id_arg = request.args.get("gateway_id")
        node_id_for_gateway: int | None = None
        if gateway_id_arg:
            try:
                node_id_for_gateway = convert_node_id(gateway_id_arg)
                gateway_hex = f"!{node_id_for_gateway:08x}"
                filters["gateway_id"] = gateway_hex
            except ValueError:
                # Fallback to use raw string if conversion fails (legacy)
                filters["gateway_id"] = gateway_id_arg
        from_node_str = request.args.get("from_node")
        if from_node_str:
            try:
                filters["from_node"] = int(from_node_str)
            except ValueError:
                pass
        if request.args.get("portnum"):
            filters["portnum"] = request.args.get("portnum")
        min_rssi_str = request.args.get("min_rssi")
        if min_rssi_str:
            try:
                filters["min_rssi"] = int(min_rssi_str)
            except ValueError:
                pass
        max_rssi_str = request.args.get("max_rssi")
        if max_rssi_str:
            try:
                filters["max_rssi"] = int(max_rssi_str)
            except ValueError:
                pass
        hop_count_str = request.args.get("hop_count")
        if hop_count_str:
            try:
                filters["hop_count"] = int(hop_count_str)
            except ValueError:
                pass

        # ------------------------------------------------------------------
        # Generic exclusion filters (exclude_from, exclude_to)
        # ------------------------------------------------------------------
        exclude_from_str = request.args.get("exclude_from", "").strip()
        if exclude_from_str:
            try:
                filters["exclude_from"] = int(exclude_from_str)
            except ValueError:
                pass

        exclude_to_str = request.args.get("exclude_to", "").strip()
        if exclude_to_str:
            try:
                filters["exclude_to"] = int(exclude_to_str)
            except ValueError:
                pass

        # Special convenience flag to exclude self-reported gateway messages
        exclude_self_flag = request.args.get("exclude_self", "false").lower() == "true"
        if exclude_self_flag and gateway_id_arg:
            try:
                if node_id_for_gateway is None:
                    from ..utils.node_utils import convert_node_id as _cni

                    node_id_for_gateway = _cni(gateway_id_arg)
                filters["exclude_from"] = node_id_for_gateway
            except ValueError:
                pass

        data = PacketRepository.get_packets(limit=limit, offset=offset, filters=filters)

        # Remove raw_payload from packets to avoid JSON serialization issues
        for packet in data.get("packets", []):
            if "raw_payload" in packet:
                del packet["raw_payload"]

        # Add pagination info that the test expects
        data["page"] = page
        data["per_page"] = limit

        return jsonify(data)
    except Exception as e:
        logger.error(f"Error in API packets: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/packets/activity")
def api_packets_activity():
    """API endpoint for recent packet activity (used for real-time graph animations)."""
    logger.info("API packets activity endpoint accessed")
    try:
        # Get packets from the last N seconds
        seconds = request.args.get("seconds", 10, type=int)

        conn = get_db_connection()
        cursor = conn.cursor()

        cutoff_time = int(time.time()) - seconds

        query = """
        SELECT
            from_node_id,
            to_node_id,
            timestamp,
            portnum_name,
            hop_limit,
            hop_start,
            raw_payload
        FROM packet_history
        WHERE timestamp >= ?
        ORDER BY timestamp DESC
        LIMIT 500
        """

        cursor.execute(query, (cutoff_time,))
        rows = cursor.fetchall()
        conn.close()

        # Build activity data; enrich traceroute rows with hop paths
        activities = []
        for row in rows:
            activity = {
                "from_node_id": row["from_node_id"],
                "to_node_id": row["to_node_id"],
                "timestamp": row["timestamp"],
                "portnum_name": row["portnum_name"],
                "hop_limit": row["hop_limit"],
                "hop_start": row["hop_start"],
            }

            portnum_name = row["portnum_name"] or ""
            raw_payload = row["raw_payload"]
            if portnum_name == "TRACEROUTE_APP" and raw_payload:
                try:
                    from ..models.traceroute import TraceroutePacket

                    tr_packet = TraceroutePacket(
                        {
                            "from_node_id": row["from_node_id"],
                            "to_node_id": row["to_node_id"],
                            "raw_payload": raw_payload,
                        },
                        resolve_names=False,
                    )
                    path = tr_packet.actual_rf_path or tr_packet.forward_path
                    path_nodes = list(getattr(path, "node_ids", []) or [])
                    cleaned: list[int] = []
                    for node_id in path_nodes:
                        if node_id and (not cleaned or cleaned[-1] != node_id):
                            cleaned.append(int(node_id))
                    if len(cleaned) >= 2:
                        activity["path_nodes"] = cleaned
                        activity["path_kind"] = "traceroute"
                except Exception:
                    logger.debug(
                        "Could not parse traceroute path for activity",
                        exc_info=True,
                    )

            activities.append(activity)

        return jsonify(
            {"activities": activities, "seconds": seconds, "count": len(activities)}
        )
    except Exception as e:
        logger.error(f"Error in API packets activity: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/nodes")
def api_nodes():
    """API endpoint for node data (with optional search)."""
    logger.info("API nodes endpoint accessed")
    try:
        limit = request.args.get("limit", 100, type=int)
        page = request.args.get("page", 1, type=int)
        search = request.args.get("search", "").strip()
        offset = (page - 1) * limit

        # Check if database tables exist before calling NodeRepository
        db_ready = False
        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='node_info'"
            )
            db_ready = cursor.fetchone() is not None
            conn.close()
        except Exception:
            db_ready = False

        # Get nodes from repository
        if db_ready:
            try:
                data = NodeRepository.get_nodes(
                    limit=limit, offset=offset, search=search or None
                )
            except Exception as db_error:
                # If database call fails, return limited results
                logger.info(
                    f"Database call failed, returning limited results: {db_error}"
                )
                data = {"nodes": [], "total_count": 0}
        else:
            # Database not ready, return empty results
            data = {"nodes": [], "total_count": 0}

        # Add pagination info that the test expects
        data["page"] = page
        data["per_page"] = limit

        return jsonify(data)
    except Exception as e:
        logger.error(f"Error in API nodes: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/nodes/search")
def api_nodes_search():
    """API endpoint for searching nodes by name or ID."""
    logger.info("API nodes search endpoint accessed")
    try:
        query = request.args.get("q", "").strip()
        limit = request.args.get("limit", 20, type=int)

        # Limit the search limit to prevent abuse
        limit = min(limit, 100)

        # Check if database tables exist before calling NodeRepository
        db_ready = False
        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='node_info'"
            )
            db_ready = cursor.fetchone() is not None
            conn.close()
        except Exception:
            db_ready = False

        # If no query, return most popular nodes (by packet count)
        if not query:
            if db_ready:
                try:
                    result = NodeRepository.get_nodes(
                        limit=limit,
                        offset=0,
                        order_by="packet_count_24h",  # Order by activity
                        order_dir="desc",
                    )
                    nodes = result["nodes"]
                    total_count = result["total_count"]
                except Exception as db_error:
                    # If database call fails, return empty results
                    logger.info(
                        f"Database call failed, returning empty results: {db_error}"
                    )
                    nodes = []
                    total_count = 0
            else:
                # Database not ready, return empty results
                nodes = []
                total_count = 0

            return jsonify(
                {
                    "nodes": nodes,
                    "total_count": total_count,
                    "query": "",
                    "is_popular": True,
                }
            )

        # Use the existing NodeRepository with search functionality
        if db_ready:
            try:
                result = NodeRepository.get_nodes(
                    limit=limit,
                    offset=0,
                    search=query,
                    order_by="packet_count_24h",  # Order by activity
                    order_dir="desc",
                )
                nodes = result["nodes"]
                total_count = result["total_count"]
            except Exception as db_error:
                # If database call fails, start with empty list
                logger.info(
                    f"Database search failed, returning limited results: {db_error}"
                )
                nodes = []
                total_count = 0
        else:
            # Database not ready, start with empty list
            nodes = []
            total_count = 0

        return jsonify(
            {
                "nodes": nodes,
                "total_count": total_count,
                "query": query,
                "is_popular": False,
            }
        )
    except Exception as e:
        logger.error(f"Error in API nodes search: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/gateways")
def api_gateways():
    """API endpoint for gateway list."""
    logger.info("API gateways endpoint accessed")
    try:
        gateways = PacketRepository.get_unique_gateway_ids()
        return jsonify({"gateways": gateways})
    except Exception as e:
        logger.error(f"Error in API gateways: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/gateways/search")
def api_gateways_search():
    """API endpoint for searching gateways by name or ID."""
    logger.info("API gateways search endpoint accessed")
    try:
        query = request.args.get("q", "").strip()
        limit = request.args.get("limit", 20, type=int)

        # Limit the search limit to prevent abuse
        limit = min(limit, 100)

        # Get all gateways first
        all_gateways = PacketRepository.get_unique_gateway_ids()

        # If no query, return most popular gateways (by packet count)
        if not query:
            # Get gateway packet counts to find most popular ones
            conn = get_db_connection()
            cursor = conn.cursor()

            cursor.execute(
                """
                SELECT gateway_id, COUNT(*) as packet_count
                FROM packet_history
                WHERE gateway_id IS NOT NULL AND gateway_id != ''
                GROUP BY gateway_id
                ORDER BY packet_count DESC
                LIMIT ?
            """,
                (limit,),
            )

            popular_gateways = cursor.fetchall()
            conn.close()

            # Get node names for all gateways
            gateway_node_ids = []
            for gateway_id, _ in popular_gateways:
                if gateway_id.startswith("!"):
                    try:
                        node_id = int(gateway_id[1:], 16)
                        gateway_node_ids.append(node_id)
                    except ValueError:
                        pass

            node_names = get_bulk_node_names(gateway_node_ids)

            # Format popular gateways
            filtered_gateways = []
            for gateway_id, packet_count in popular_gateways:
                gateway_info = {
                    "id": gateway_id,
                    "name": gateway_id,
                    "display_name": gateway_id,
                    "packet_count": packet_count,
                }

                # If it's a node gateway (starts with !), try to get node info
                if gateway_id.startswith("!"):
                    try:
                        node_id = int(gateway_id[1:], 16)
                        if node_id in node_names:
                            gateway_info["name"] = node_names[node_id]
                            gateway_info["display_name"] = (
                                f"{node_names[node_id]} ({gateway_id})"
                            )
                            gateway_info["node_id"] = str(node_id)
                    except ValueError:
                        pass

                filtered_gateways.append(gateway_info)

            return jsonify(
                {
                    "gateways": filtered_gateways,
                    "total_count": len(filtered_gateways),
                    "query": "",
                    "is_popular": True,
                }
            )

        # Filter gateways based on query (search by ID and node name)
        lowerQuery = query.lower()
        filtered_gateways = []

        # Get node names for all gateways that might be nodes
        gateway_node_ids = []
        for gateway in all_gateways:
            if gateway.startswith("!"):
                try:
                    node_id = int(gateway[1:], 16)
                    gateway_node_ids.append(node_id)
                except ValueError:
                    pass

        node_names = get_bulk_node_names(gateway_node_ids)

        for gateway in all_gateways:
            gateway_info = {"id": gateway, "name": gateway, "display_name": gateway}

            # If it's a node gateway (starts with !), try to get node info
            node_name = None
            if gateway.startswith("!"):
                try:
                    node_id = int(gateway[1:], 16)
                    if node_id in node_names:
                        node_name = node_names[node_id]
                        gateway_info["name"] = node_name
                        gateway_info["display_name"] = f"{node_name} ({gateway})"
                        gateway_info["node_id"] = str(node_id)
                except ValueError:
                    pass

            # Check if gateway matches query (search both ID and node name)
            matches = False
            if lowerQuery in gateway.lower():
                matches = True
            elif node_name and lowerQuery in node_name.lower():
                matches = True

            if matches:
                filtered_gateways.append(gateway_info)

        # Limit results
        filtered_gateways = filtered_gateways[:limit]

        return jsonify(
            {
                "gateways": filtered_gateways,
                "total_count": len(filtered_gateways),
                "query": query,
                "is_popular": False,
            }
        )
    except Exception as e:
        logger.error(f"Error in API gateways search: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/packets/signal")
def api_packets_signal():
    """API endpoint for packet signal quality data."""
    logger.info("API packets signal endpoint accessed")
    try:
        # Build filters
        filters: dict[str, Any] = {}
        gateway_id_arg = request.args.get("gateway_id")
        if gateway_id_arg:
            filters["gateway_id"] = gateway_id_arg
        from_node_str = request.args.get("from_node")
        if from_node_str:
            try:
                filters["from_node"] = int(from_node_str)
            except ValueError:
                pass
        start_time_str = request.args.get("start_time")
        if start_time_str:
            try:
                from datetime import datetime

                dt = datetime.fromisoformat(start_time_str)
                filters["start_time"] = dt.timestamp()
            except Exception:
                pass
        end_time_str = request.args.get("end_time")
        if end_time_str:
            try:
                from datetime import datetime

                dt = datetime.fromisoformat(end_time_str)
                filters["end_time"] = dt.timestamp()
            except Exception:
                pass

        data = PacketRepository.get_signal_data(filters=filters)
        return jsonify(
            {
                "signal_data": data,
                "total_count": len(data) if isinstance(data, list) else 0,
            }
        )
    except Exception as e:
        logger.error(f"Error in API packets signal: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute")
def api_traceroute():
    """API endpoint for traceroute data."""
    logger.info("API traceroute endpoint accessed")
    try:
        page = request.args.get("page", 1, type=int)
        per_page = request.args.get("per_page", 50, type=int)
        gateway_id = request.args.get("gateway_id")
        from_node = request.args.get("from_node", type=int)
        to_node = request.args.get("to_node", type=int)
        search = request.args.get("search")

        data = TracerouteService.get_traceroutes(
            page=page,
            per_page=per_page,
            gateway_id=gateway_id,
            from_node=from_node,
            to_node=to_node,
            search=search,
        )

        # Convert any bytes in raw_payload to base64 for JSON serialization
        for tr in data["traceroutes"]:
            if "raw_payload" in tr and isinstance(tr["raw_payload"], bytes):
                tr["raw_payload"] = convert_bytes_to_base64(tr["raw_payload"])

        return jsonify(data)
    except Exception as e:
        logger.error(f"Error in API traceroute: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute/analytics")
def api_traceroute_analytics():
    """API endpoint for traceroute analytics."""
    logger.info("API traceroute analytics endpoint accessed")
    try:
        hours = request.args.get("hours", 24, type=int)
        data = TracerouteService.get_traceroute_analysis(hours=hours)
        return jsonify(data)
    except Exception as e:
        logger.error(f"Error in API traceroute analytics: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute/<int:packet_id>")
def api_traceroute_details(packet_id):
    """API endpoint for specific traceroute details."""
    logger.info(f"API traceroute details endpoint accessed for packet {packet_id}")
    try:
        # Get specific traceroute packet
        traceroute = TracerouteRepository.get_traceroute_details(packet_id)

        if not traceroute:
            return jsonify({"error": "Traceroute packet not found"}), 404

        # Convert bytes objects to base64 for JSON serialization
        traceroute = convert_bytes_to_base64(traceroute)

        return jsonify(traceroute)
    except Exception as e:
        logger.error(f"Error in API traceroute details: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/locations")
@cache_response(ttl_seconds=30)
def api_locations():
    """
    API endpoint for node location data with network topology.
    Returns up to 14 days of data for client-side filtering.
    """
    import time

    start_time_perf = time.time()
    logger.info("API locations endpoint accessed")
    try:
        # Build filters from request parameters
        filters = {}

        # Always limit to last 14 days for performance
        from datetime import datetime, timedelta

        end_time = datetime.now()
        start_time = end_time - timedelta(days=14)
        filters["start_time"] = start_time.timestamp()
        filters["end_time"] = end_time.timestamp()

        # Gateway filter (keep this server-side for performance)
        gateway_id_arg = request.args.get("gateway_id")
        if gateway_id_arg is not None:
            try:
                filters["gateway_id"] = int(gateway_id_arg)
            except ValueError:
                return jsonify({"error": "Invalid gateway_id format"}), 400

        # Search filter (keep this server-side for performance)
        if request.args.get("search"):
            filters["search"] = request.args.get("search")

        # ------------------------------------------------------------------
        # OPTIMIZATION: Call expensive operations ONCE and pass results down
        # ------------------------------------------------------------------

        # 1. Get network topology data (used by both get_node_locations and get_traceroute_links)
        from ..services.traceroute_service import TracerouteService

        hours = 24  # Default to 24 hours for network analysis
        time_diff = filters["end_time"] - filters["start_time"]
        hours = max(1, min(168, int(time_diff / 3600)))  # Between 1 and 168 hours

        network_filters = {}
        if filters.get("start_time"):
            network_filters["start_time"] = filters["start_time"]
        if filters.get("end_time"):
            network_filters["end_time"] = filters["end_time"]
        if filters.get("gateway_id"):
            network_filters["gateway_id"] = filters["gateway_id"]

        network_data = TracerouteService.get_network_graph_data(
            hours=hours,
            include_indirect=False,
            filters=network_filters,
            limit_packets=2000,
        )

        # 2. Get packet links (used by get_node_locations and returned in response)
        packet_links = LocationService.get_packet_links(filters)

        # 3. Get enhanced location data, passing pre-computed data
        locations = LocationService.get_node_locations(
            filters, network_data=network_data, packet_links=packet_links
        )

        # 4. Get traceroute links, passing pre-computed network data
        traceroute_links = LocationService.get_traceroute_links(
            filters, network_data=network_data
        )

        duration = time.time() - start_time_perf
        logger.info(f"/api/locations completed in {duration:.3f}s")

        return safe_jsonify(
            {
                "locations": locations,
                "traceroute_links": traceroute_links,
                "packet_links": packet_links,
                "total_count": len(locations) if isinstance(locations, list) else 0,
                "filters_applied": filters,
                "data_period_days": 14,
            }
        )
    except Exception as e:
        logger.error(f"Error in API locations: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute/patterns")
def api_traceroute_patterns():
    """API endpoint for traceroute route patterns."""
    logger.info("API traceroute patterns endpoint accessed")
    try:
        data = TracerouteService.get_route_patterns()
        return jsonify(data)
    except Exception as e:
        logger.error(f"Error in API traceroute patterns: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/node/<node_id>/info")
def api_node_info(node_id):
    """API endpoint for basic node information (optimized for tooltips and pickers)."""
    logger.info(f"API node info endpoint accessed for node {node_id}")
    try:
        # Convert node_id to int
        from ..utils.node_utils import convert_node_id

        node_id_int = convert_node_id(node_id)

        # Handle broadcast node specially
        if node_id_int == 4294967295:
            broadcast_node_info = {
                "node_id": 4294967295,
                "hex_id": "!ffffffff",
                "long_name": "Broadcast",
                "short_name": "Broadcast",
                "hw_model": "Special",
                "role": "Broadcast",
                "primary_channel": None,
                "last_updated": None,
                "is_licensed": False,
                "mac_address": None,
                "first_seen": None,
                "last_seen": None,
                "packet_count_24h": 0,
                "gateway_count_24h": 0,
                "last_packet_str": None,
            }
            return jsonify({"node": broadcast_node_info})

        # Get basic node info using repository pattern
        from ..database.repositories import NodeRepository

        node_info = NodeRepository.get_basic_node_info(node_id_int)

        if not node_info:
            return jsonify({"error": "Node not found"}), 404

        # Format the response to match what the frontend expects
        return jsonify({"node": node_info})

    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API node info: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/node/<node_id>/location-history")
def api_node_location_history(node_id):
    """API endpoint for node location history."""
    logger.info(f"API node location history endpoint accessed for node {node_id}")
    try:
        limit = request.args.get("limit", 100, type=int)
        history = NodeService.get_node_location_history(node_id, limit=limit)
        return safe_jsonify(history)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API node location history: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/node/<node_id>/direct-receptions")
def api_node_direct_receptions(node_id):
    """API endpoint for bidirectional direct receptions (0-hop packets)."""
    logger.info(f"API direct receptions endpoint accessed for node {node_id}")
    try:
        limit = request.args.get("limit", 1000, type=int)
        direction = request.args.get("direction", "received", type=str)

        # Validate direction parameter
        if direction not in ["received", "transmitted"]:
            return jsonify(
                {"error": "Invalid direction. Must be 'received' or 'transmitted'."}
            ), 400

        # Convert node_id using helper to support hex strings or int
        node_id_int = convert_node_id(node_id)

        data = NodeRepository.get_bidirectional_direct_receptions(
            node_id_int, direction=direction, limit=limit
        )

        return jsonify(
            {
                "direct_receptions": data,
                "total_count": len(data),
                "total_packets": sum(node["packet_count"] for node in data),
                "direction": direction,
            }
        )
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API direct receptions: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/node/<node_id>/relay-node-analysis")
def api_node_relay_node_analysis(node_id):
    """API endpoint for relay node analysis.

    Returns relay_node statistics for packets reported by this gateway,
    including candidate source nodes based on 0-hop direct receptions.
    """
    logger.info(f"API relay node analysis endpoint accessed for node {node_id}")
    try:
        limit = request.args.get("limit", 50, type=int)

        # Convert node_id using helper to support hex strings or int
        node_id_int = convert_node_id(node_id)

        data = NodeRepository.get_relay_node_analysis(node_id_int, limit=limit)

        return jsonify(
            {
                "relay_node_stats": data,
                "total_count": len(data),
                "total_packets": sum(stat["count"] for stat in data),
            }
        )
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.exception(f"Error in API relay node analysis: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/location/statistics")
def api_location_statistics():
    """API endpoint for location statistics."""
    logger.info("API location statistics endpoint accessed")
    try:
        stats = LocationService.get_location_statistics()
        return safe_jsonify(stats)
    except Exception as e:
        logger.error(f"Error in API location statistics: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/location/hop-distances")
def api_location_hop_distances():
    """API endpoint for hop distances between nodes."""
    logger.info("API location hop distances endpoint accessed")
    try:
        distances = LocationService.get_node_hop_distances()
        return safe_jsonify({"hop_distances": distances, "total_pairs": len(distances)})
    except Exception as e:
        logger.error(f"Error in API location hop distances: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/node/<node_id>/neighbors")
def api_node_neighbors(node_id):
    """API endpoint for node neighbors within a certain distance."""
    logger.info(f"API node neighbors endpoint accessed for node {node_id}")
    try:
        max_distance = request.args.get("max_distance", 10.0, type=float)
        neighbors = NodeService.get_node_neighbors(node_id, max_distance=max_distance)
        return safe_jsonify(neighbors)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API node neighbors: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/node/<node_id>/telemetry")
def api_node_telemetry(node_id):
    """API endpoint for latest node telemetry data."""
    logger.info(f"API node telemetry endpoint accessed for node {node_id}")
    try:
        # Convert node_id to int
        node_id_int = convert_node_id(node_id)

        # Get latest telemetry using repository
        telemetry = NodeRepository.get_latest_telemetry(node_id_int)

        if telemetry is None:
            return jsonify(
                {"telemetry": None, "message": "No telemetry data available"}
            )

        return safe_jsonify({"telemetry": telemetry})
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API node telemetry: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/node/<node_id>/telemetry/history")
def api_node_telemetry_history(node_id):
    """API endpoint for node telemetry history over specified time period."""
    logger.info(f"API node telemetry history endpoint accessed for node {node_id}")
    try:
        # Convert node_id to int
        node_id_int = convert_node_id(node_id)

        # Get hours parameter (default 24, max 168 = 7 days)
        hours = request.args.get("hours", 24, type=int)
        hours = max(1, min(168, hours))

        # Get telemetry history using repository
        history = NodeRepository.get_telemetry_history(node_id_int, hours=hours)

        return safe_jsonify({"history": history})
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API node telemetry history: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/longest-links")
def api_longest_links():
    """API endpoint for longest links analysis."""
    logger.info("API longest links endpoint accessed")
    try:
        # Get query parameters
        min_distance = request.args.get("min_distance", 1.0, type=float)
        min_snr = request.args.get("min_snr", -20.0, type=float)
        max_results = request.args.get("max_results", 100, type=int)

        # Get longest links analysis
        data = TracerouteService.get_longest_links_analysis(
            min_distance_km=min_distance, min_snr=min_snr, max_results=max_results
        )

        return safe_jsonify(data)
    except Exception as e:
        logger.error(f"Error in API longest links: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute-hops/nodes")
def api_traceroute_hops_nodes():
    """API endpoint for nodes involved in traceroutes with location data."""
    start_time = time.time()
    logger.info("API traceroute-hops/nodes endpoint accessed")
    try:
        # Time the database query
        db_start = time.time()
        conn = get_db_connection()
        cursor = conn.cursor()

        # Get nodes that have been involved in traceroutes (either as source or destination)
        query = """
            SELECT DISTINCT
                ni.node_id,
                ni.long_name,
                ni.short_name,
                ni.hw_model,
                printf('!%08x', ni.node_id) as hex_id
            FROM node_info ni
            WHERE COALESCE(ni.archived, 0) = 0
              AND ni.node_id IN (
                SELECT DISTINCT from_node_id FROM packet_history
                WHERE portnum_name = 'TRACEROUTE_APP' AND from_node_id IS NOT NULL
                UNION
                SELECT DISTINCT to_node_id FROM packet_history
                WHERE portnum_name = 'TRACEROUTE_APP' AND to_node_id IS NOT NULL
            )
            ORDER BY ni.long_name, ni.short_name
        """

        cursor.execute(query)
        nodes_data = [dict(row) for row in cursor.fetchall()]
        conn.close()
        db_time = time.time() - db_start

        # Get location data for these nodes only (avoid decoding positions for the whole network)
        location_start = time.time()
        node_id_list = [n["node_id"] for n in nodes_data]
        locations_list = LocationRepository.get_node_locations(
            {"node_ids": node_id_list}
        )
        location_map = {loc["node_id"]: loc for loc in locations_list}
        location_time = time.time() - location_start

        # Combine node info with location data
        nodes = []
        for node in nodes_data:
            node_id = node["node_id"]
            display_name = node["long_name"] or node["short_name"] or f"!{node_id:08x}"

            node_info = {
                "node_id": node_id,
                "hex_id": node["hex_id"],
                "display_name": display_name,
                "long_name": node["long_name"],
                "short_name": node["short_name"],
                "hw_model": node["hw_model"],
            }

            # Add location if available
            if node_id in location_map:
                location = location_map[node_id]
                node_info["location"] = {
                    "latitude": location["latitude"],
                    "longitude": location["longitude"],
                    "altitude": location.get("altitude"),
                }

            nodes.append(node_info)

        total_time = time.time() - start_time

        # Log performance for monitoring (only if it takes longer than expected)
        if total_time > 1.0:  # Only log if it takes more than 1 second
            logger.warning(
                f"Slow traceroute-hops/nodes endpoint: {total_time:.3f}s (db: {db_time:.3f}s, location: {location_time:.3f}s)"
            )
        else:
            logger.info(f"traceroute-hops/nodes completed in {total_time:.3f}s")

        return jsonify({"nodes": nodes, "total_count": len(nodes)})
    except Exception as e:
        logger.error(f"Error in API traceroute-hops/nodes: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute-hops/distribution")
def api_traceroute_hop_distribution():
    """
    API endpoint for hop distribution analysis across all traceroutes.
    Returns nodes grouped by their observed hop counts from traceroute data.
    """
    logger.info("API traceroute-hops/distribution endpoint accessed")
    try:
        from datetime import datetime, timedelta

        from ..utils.traceroute_utils import parse_traceroute_payload

        # Get recent traceroute packets
        end_time = datetime.now()
        start_time = end_time - timedelta(days=7)

        filters = {
            "start_time": start_time.timestamp(),
            "end_time": end_time.timestamp(),
            "processed_successfully_only": True,
        }

        result = TracerouteRepository.get_traceroute_packets(
            limit=5000, filters=filters
        )

        packets = result.get("packets", [])

        # Track hop counts per node
        # Key: node_id, Value: dict with hop counts observed
        node_hop_data = {}

        for packet in packets:
            from_node = packet.get("from_node_id")
            to_node = packet.get("to_node_id")
            raw_payload = packet.get("raw_payload")

            if not raw_payload:
                continue

            route_data = parse_traceroute_payload(raw_payload)
            route_nodes = route_data.get("route_nodes", [])

            # Source node is at hop 0
            if from_node:
                if from_node not in node_hop_data:
                    node_hop_data[from_node] = {
                        "min_hops": 0,
                        "max_hops": 0,
                        "observations": 0,
                    }
                node_hop_data[from_node]["observations"] += 1

            # Each intermediate node has a hop distance from source
            for idx, node_id in enumerate(route_nodes):
                hop_distance = idx + 1  # 1-indexed
                if node_id not in node_hop_data:
                    node_hop_data[node_id] = {
                        "min_hops": hop_distance,
                        "max_hops": hop_distance,
                        "observations": 0,
                    }
                else:
                    node_hop_data[node_id]["min_hops"] = min(
                        node_hop_data[node_id]["min_hops"], hop_distance
                    )
                    node_hop_data[node_id]["max_hops"] = max(
                        node_hop_data[node_id]["max_hops"], hop_distance
                    )
                node_hop_data[node_id]["observations"] += 1

            # Destination node is at max hop distance
            if to_node and route_nodes:
                dest_hops = len(route_nodes) + 1
                if to_node not in node_hop_data:
                    node_hop_data[to_node] = {
                        "min_hops": dest_hops,
                        "max_hops": dest_hops,
                        "observations": 0,
                    }
                else:
                    node_hop_data[to_node]["min_hops"] = min(
                        node_hop_data[to_node]["min_hops"], dest_hops
                    )
                    node_hop_data[to_node]["max_hops"] = max(
                        node_hop_data[to_node]["max_hops"], dest_hops
                    )
                node_hop_data[to_node]["observations"] += 1

        # Get node names
        node_ids = list(node_hop_data.keys())
        node_names = get_bulk_node_names(node_ids)

        # Group nodes by their minimum observed hop count
        hop_groups = {}
        nodes_list = []

        for node_id, hop_info in node_hop_data.items():
            min_hops = hop_info["min_hops"]
            avg_hops = (hop_info["min_hops"] + hop_info["max_hops"]) / 2

            node_entry = {
                "node_id": node_id,
                "hex_id": f"!{node_id:08x}",
                "display_name": node_names.get(node_id, f"!{node_id:08x}"),
                "min_hops": min_hops,
                "max_hops": hop_info["max_hops"],
                "avg_hops": round(avg_hops, 1),
                "observations": hop_info["observations"],
            }
            nodes_list.append(node_entry)

            # Group for distribution chart
            hop_key = str(min_hops) if min_hops <= 4 else "5+"
            if hop_key not in hop_groups:
                hop_groups[hop_key] = []
            hop_groups[hop_key].append(node_entry)

        # Sort nodes by min_hops for consistent ordering
        nodes_list.sort(key=lambda x: (x["min_hops"], -x["observations"]))

        # Calculate distribution summary
        distribution = []
        for hop_count in ["0", "1", "2", "3", "4", "5+"]:
            group = hop_groups.get(hop_count, [])
            distribution.append(
                {
                    "hop_count": hop_count,
                    "node_count": len(group),
                    "nodes": sorted(group, key=lambda x: -x["observations"])[
                        :10
                    ],  # Top 10 per group
                }
            )

        return jsonify(
            {
                "nodes": nodes_list,
                "distribution": distribution,
                "total_nodes": len(nodes_list),
                "total_traceroutes": len(packets),
            }
        )
    except Exception as e:
        logger.error(f"Error in API traceroute-hops/distribution: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute/related-nodes/<node_id>")
def api_traceroute_related_nodes(node_id):
    """API endpoint for nodes that have traceroute connections to the specified node."""
    logger.info(f"API traceroute/related-nodes endpoint accessed for node {node_id}")
    try:
        related_nodes = NodeService.get_traceroute_related_nodes(node_id)
        return jsonify(related_nodes)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API traceroute/related-nodes: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute/link/<node1_id>/<node2_id>")
def api_traceroute_link(node1_id, node2_id):
    """API endpoint for traceroute link analysis between two specific nodes."""
    logger.info(
        f"API traceroute/link endpoint accessed for nodes {node1_id} and {node2_id}"
    )
    try:
        node1_id_int = convert_node_id(node1_id)
        node2_id_int = convert_node_id(node2_id)

        # Get ALL recent traceroute packets to search for RF hops between these nodes
        from datetime import datetime, timedelta

        end_time = datetime.now()
        start_time = end_time - timedelta(days=7)  # Look at last 7 days

        filters = {
            "start_time": start_time.timestamp(),
            "end_time": end_time.timestamp(),
            "processed_successfully_only": True,
        }

        all_packets = TracerouteRepository.get_traceroute_packets(
            limit=15000, filters=filters
        )

        # Don't convert bytes to base64 yet - TraceroutePacket needs raw bytes
        # We'll convert only at the end for JSON serialization

        # Get node names
        node_names = NodeRepository.get_bulk_node_names([node1_id_int, node2_id_int])

        # Process each packet to find RF hops between our target nodes
        processed_traceroutes: list[dict[str, Any]] = []
        direction_counts: dict[str, int] = {}
        snr_values: list[float] = []

        for packet in all_packets["packets"]:
            try:
                # Create TraceroutePacket for analysis
                tr_packet = TraceroutePacket(packet, resolve_names=True)

                # Get RF hops (no need to calculate distances for this analysis)
                rf_hops = tr_packet.get_rf_hops()

                # Find any RF hop between our two target nodes
                target_hop = None
                for hop in rf_hops:
                    if (
                        hop.from_node_id == node1_id_int
                        and hop.to_node_id == node2_id_int
                    ) or (
                        hop.from_node_id == node2_id_int
                        and hop.to_node_id == node1_id_int
                    ):
                        target_hop = hop
                        break

                if target_hop:
                    # Determine direction
                    if target_hop.from_node_id == node1_id_int:
                        direction = f"{node_names.get(node1_id_int, f'!{node1_id_int:08x}')} → {node_names.get(node2_id_int, f'!{node2_id_int:08x}')}"
                    else:
                        direction = f"{node_names.get(node2_id_int, f'!{node2_id_int:08x}')} → {node_names.get(node1_id_int, f'!{node1_id_int:08x}')}"

                    direction_counts[direction] = direction_counts.get(direction, 0) + 1

                    if target_hop.snr is not None:
                        snr_values.append(target_hop.snr)

                    # Create route_hops structure for UI - include ALL RF hops (forward and return)
                    route_hops = []
                    all_rf_hops = tr_packet.get_rf_hops()

                    for i, hop in enumerate(all_rf_hops):
                        route_hops.append(
                            {
                                "hop_number": i + 1,
                                "from_node_id": hop.from_node_id,
                                "to_node_id": hop.to_node_id,
                                "from_node_name": hop.from_node_name,
                                "to_node_name": hop.to_node_name,
                                "snr": hop.snr,
                                "direction": hop.direction,  # Include direction info (forward_rf, return_rf)
                                "is_target_hop": (
                                    (
                                        hop.from_node_id == node1_id_int
                                        and hop.to_node_id == node2_id_int
                                    )
                                    or (
                                        hop.from_node_id == node2_id_int
                                        and hop.to_node_id == node1_id_int
                                    )
                                ),
                            }
                        )

                    # Get gateway node name if available
                    gateway_node_name = None
                    if tr_packet.gateway_id:
                        try:
                            # Convert gateway_id to int if it's a hex string
                            if isinstance(
                                tr_packet.gateway_id, str
                            ) and tr_packet.gateway_id.startswith("!"):
                                gateway_id_int = int(tr_packet.gateway_id[1:], 16)
                            else:
                                gateway_id_int = int(tr_packet.gateway_id)

                            gateway_names = NodeRepository.get_bulk_node_names(
                                [gateway_id_int]
                            )
                            gateway_node_name = gateway_names.get(gateway_id_int)
                        except (ValueError, TypeError):
                            pass

                    # Create traceroute entry for UI
                    traceroute_entry = {
                        "id": packet["id"],
                        "timestamp": packet["timestamp"],
                        "timestamp_str": packet["timestamp_str"],
                        "from_node_id": packet["from_node_id"],
                        "to_node_id": packet["to_node_id"],
                        "from_node_name": tr_packet.from_node_name,
                        "to_node_name": tr_packet.to_node_name,
                        "gateway_id": tr_packet.gateway_id,
                        "gateway_node_name": gateway_node_name,
                        "hop_snr": target_hop.snr,
                        "route_hops": route_hops,
                        "complete_path_display": tr_packet.format_path_display(
                            "display"
                        ),
                    }

                    processed_traceroutes.append(traceroute_entry)

            except Exception as e:
                logger.warning(
                    f"Error processing traceroute packet {packet['id']}: {e}"
                )
                continue

        # Sort by timestamp (most recent first)
        processed_traceroutes.sort(key=lambda x: x["timestamp"], reverse=True)

        # Calculate summary statistics
        total_attempts = len(processed_traceroutes)
        avg_snr = sum(snr_values) / len(snr_values) if snr_values else None

        # Ensure direction_counts has the expected format even when empty
        if not direction_counts:
            # Create default direction labels for the two nodes
            node_names.get(node1_id_int, f"!{node1_id_int:08x}")
            node_names.get(node2_id_int, f"!{node2_id_int:08x}")
            direction_counts = {"forward": 0, "reverse": 0}

        # Create response in the format expected by the UI
        response_data = {
            "from_node_id": node1_id_int,
            "to_node_id": node2_id_int,
            "from_node_name": node_names.get(node1_id_int, f"!{node1_id_int:08x}"),
            "to_node_name": node_names.get(node2_id_int, f"!{node2_id_int:08x}"),
            "total_attempts": total_attempts,
            "avg_snr": avg_snr,
            "direction_counts": direction_counts,
            "traceroutes": processed_traceroutes,
        }

        # Convert any remaining bytes to base64 for JSON serialization
        response_data = convert_bytes_to_base64(response_data)

        return jsonify(response_data)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"Error in API traceroute graph: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/traceroute/graph")
@cache_response(ttl_seconds=30)
def api_traceroute_graph():
    """API endpoint for traceroute network graph data."""
    logger.info("API traceroute graph endpoint accessed")
    try:
        # Get parameters
        hours = request.args.get("hours", 24, type=int)
        min_snr = request.args.get("min_snr", -30.0, type=float)
        include_indirect = request.args.get("include_indirect", False, type=bool)

        # Optional primary_channel filter
        primary_channel = request.args.get("primary_channel", "").strip()

        # Validate parameters
        if hours < 1 or hours > 168:  # Max 7 days
            hours = 24
        # Allow -200 as special "no limit" value, otherwise validate normal range
        if min_snr < -200 or min_snr > 20:
            min_snr = -200.0

        # Build extra filters for service
        extra_filters = {}
        if primary_channel:
            extra_filters["primary_channel"] = primary_channel

        # Get graph data from service
        graph_data = TracerouteService.get_network_graph_data(
            hours=hours,
            min_snr=min_snr,
            include_indirect=include_indirect,
            filters=extra_filters if extra_filters else None,
        )

        # Enrich nodes with their true last_seen times from all packets (not just filtered ones)
        try:
            true_last_seen = TracerouteService.get_node_last_seen_times(
                node_ids=[n["id"] for n in graph_data["nodes"]]
            )
            # Update node last_seen with true values
            for node in graph_data["nodes"]:
                if node["id"] in true_last_seen:
                    node["last_seen"] = true_last_seen[node["id"]]
        except Exception as e:
            logger.warning(f"Error fetching true last_seen times: {e}")
            # Continue without true times, use filtered times

        return safe_jsonify(graph_data)

    except Exception as e:
        logger.error(f"Error in API traceroute graph: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/packets/data", methods=["GET"])
def api_packets_data():
    """Modern table endpoint for packets with structured JSON response."""
    logger.info("API packets modern endpoint accessed")
    try:
        # Get parameters
        page = request.args.get("page", type=int, default=1)
        limit = request.args.get("limit", type=int, default=100)
        search = request.args.get("search", default="")
        sort_by = request.args.get("sort_by", default="timestamp")
        sort_order = request.args.get("sort_order", default="desc")
        group_packets = (
            request.args.get("group_packets", default="false").lower() == "true"
        )

        # Build filters from query parameters
        filters: dict[str, Any] = {}
        gateway_id_arg = request.args.get("gateway_id")
        node_id_for_gateway: int | None = None
        if gateway_id_arg:
            try:
                node_id_for_gateway = convert_node_id(gateway_id_arg)
                gateway_hex = f"!{node_id_for_gateway:08x}"
                filters["gateway_id"] = gateway_hex
            except ValueError:
                # Fallback to use raw string if conversion fails (legacy)
                filters["gateway_id"] = gateway_id_arg
        from_node_str = request.args.get("from_node", "").strip()
        if from_node_str:
            try:
                filters["from_node"] = int(from_node_str)
            except ValueError:
                pass
        to_node_str = request.args.get("to_node", "").strip()
        if to_node_str:
            try:
                filters["to_node"] = int(to_node_str)
            except ValueError:
                pass
        portnum = request.args.get("portnum", "").strip()
        if portnum:
            filters["portnum"] = portnum
        min_rssi_str = request.args.get("min_rssi")
        if min_rssi_str:
            try:
                filters["min_rssi"] = int(min_rssi_str)
            except ValueError:
                pass
        hop_count_str = request.args.get("hop_count")
        if hop_count_str:
            try:
                filters["hop_count"] = int(hop_count_str)
            except ValueError:
                pass

        # New: primary_channel filter (packet channel_id)
        primary_channel = request.args.get("primary_channel", "").strip()
        if primary_channel:
            filters["primary_channel"] = primary_channel

        # ------------------------------------------------------------------
        # Generic exclusion filters (exclude_from, exclude_to)
        # ------------------------------------------------------------------
        exclude_from_str = request.args.get("exclude_from", "").strip()
        if exclude_from_str:
            try:
                filters["exclude_from"] = int(exclude_from_str)
            except ValueError:
                pass

        exclude_to_str = request.args.get("exclude_to", "").strip()
        if exclude_to_str:
            try:
                filters["exclude_to"] = int(exclude_to_str)
            except ValueError:
                pass

        # Special convenience flag to exclude self-reported gateway messages
        exclude_self_flag = request.args.get("exclude_self", "false").lower() == "true"
        if exclude_self_flag and gateway_id_arg:
            try:
                if node_id_for_gateway is None:
                    from ..utils.node_utils import convert_node_id as _cni

                    node_id_for_gateway = _cni(gateway_id_arg)
                filters["exclude_from"] = node_id_for_gateway
            except ValueError:
                pass

        # Handle time filters
        start_time_str = request.args.get("start_time", "").strip()
        if start_time_str:
            try:
                from datetime import datetime

                dt = datetime.fromisoformat(start_time_str)
                filters["start_time"] = dt.timestamp()
            except (ValueError, TypeError):
                # Invalid time format, ignore filter
                pass

        end_time_str = request.args.get("end_time", "").strip()
        if end_time_str:
            try:
                from datetime import datetime

                dt = datetime.fromisoformat(end_time_str)
                filters["end_time"] = dt.timestamp()
            except (ValueError, TypeError):
                # Invalid time format, ignore filter
                pass

        # Calculate offset
        offset = (page - 1) * limit

        # Map sort fields for computed columns
        sort_field_mapping = {
            "size": "payload_length",
            "gateway": "gateway_id",  # Will be handled specially for grouped data
            "gateway_count": "gateway_id",  # Will be handled specially for grouped data
            "from_node": "from_node_id",  # Map UI field to DB column
            "to_node": "to_node_id",  # Map UI field to DB column
            "hops": "hop_count",  # Map UI field to computed alias
        }
        actual_sort_by = sort_field_mapping.get(sort_by, sort_by)

        # Get packet data using repository (now optimized for grouped queries)
        result = PacketRepository.get_packets(
            limit=limit,
            offset=offset,
            filters=filters,
            search=search,
            order_by=actual_sort_by,
            order_dir=sort_order,
            group_packets=group_packets,
        )

        # Get node names for all packets
        node_ids = set()
        gateway_node_ids = set()
        for packet in result["packets"]:
            if packet.get("from_node_id"):
                node_ids.add(packet["from_node_id"])
            if packet.get("to_node_id"):
                node_ids.add(packet["to_node_id"])
            # Check if gateway is a node ID
            gateway_id = packet.get("gateway_id")
            if gateway_id and gateway_id.startswith("!"):
                try:
                    gateway_node_id = int(gateway_id[1:], 16)
                    gateway_node_ids.add(gateway_node_id)
                except ValueError:
                    pass

        node_names = get_bulk_node_names(list(node_ids | gateway_node_ids))

        # Get short names as well
        node_short_names = get_bulk_node_short_names(list(node_ids | gateway_node_ids))

        # Format data for modern table
        data = []
        for packet in result["packets"]:
            from_node_name = "Unknown"
            from_node_short = ""
            if packet.get("from_node_id"):
                from_node_name = node_names.get(
                    packet["from_node_id"], f"!{packet['from_node_id']:08x}"
                )
                from_node_short = node_short_names.get(
                    packet["from_node_id"], f"{packet['from_node_id']:08x}"[-4:]
                )

            to_node_name = "Broadcast"
            to_node_short = ""
            if packet.get("to_node_id") and packet["to_node_id"] != 4294967295:
                to_node_name = node_names.get(
                    packet["to_node_id"], f"!{packet['to_node_id']:08x}"
                )
                to_node_short = node_short_names.get(
                    packet["to_node_id"], f"{packet['to_node_id']:08x}"[-4:]
                )

            # Get text content if available (decoded in repository)
            text_content = packet.get("text_content")

            # Handle gateway display for both grouped and individual packets
            gateway_display = packet.get("gateway_id") or "Unknown"
            gateway_sort_value = 0

            if group_packets:
                # For grouped packets, show gateway count
                gateway_list = packet.get("gateway_list", "")
                gateway_count = packet.get("gateway_count", 0)

                if gateway_list and gateway_count > 0:
                    gateway_display = (
                        f"{gateway_count} gateway{'s' if gateway_count != 1 else ''}"
                    )
                    gateway_sort_value = gateway_count
                else:
                    gateway_display = "N/A"
                    gateway_sort_value = 0
            else:
                # For individual packets, show gateway name with link if it's a node
                gateway_id = packet.get("gateway_id")
                if gateway_id and gateway_id.startswith("!"):
                    try:
                        gateway_node_id = int(gateway_id[1:], 16)
                        gateway_name = node_names.get(gateway_node_id)
                        if gateway_name:
                            gateway_display = f"{gateway_name} ({gateway_id})"
                        gateway_sort_value = 1
                    except ValueError:
                        gateway_sort_value = 1 if gateway_id != "Unknown" else 0
                else:
                    gateway_sort_value = (
                        1 if gateway_id and gateway_id != "Unknown" else 0
                    )

            # Handle RSSI/SNR/Hops for grouped packets
            rssi_display = packet.get("rssi")
            snr_display = packet.get("snr")
            hops_display = packet.get("hop_count")

            if group_packets:
                if packet.get("rssi_range"):
                    rssi_display = packet["rssi_range"]
                if packet.get("snr_range"):
                    snr_display = packet["snr_range"]
                if packet.get("hop_range"):
                    hops_display = packet["hop_range"]

            # Prepare response data
            response_data = {
                "id": packet["id"],
                "timestamp": packet[
                    "timestamp"
                ],  # Send raw Unix timestamp for client-side formatting
                "timestamp_str": packet[
                    "timestamp_str"
                ],  # Keep formatted string as fallback
                "from_node": from_node_name,
                "from_node_id": packet.get("from_node_id"),
                "from_node_short": from_node_short,
                "to_node": to_node_name,
                "to_node_id": packet.get("to_node_id"),
                "to_node_short": to_node_short,
                "portnum_name": packet.get("portnum_name") or "Unknown",
                "gateway": gateway_display,
                "gateway_sort_value": gateway_sort_value,
                "rssi": rssi_display,
                "snr": snr_display,
                "hops": hops_display,
                "relay_node": packet.get("relay_node_grouped")
                if group_packets
                else packet.get("relay_node"),
                "mesh_packet_id": packet.get("mesh_packet_id"),
                "is_grouped": group_packets,
                "channel": packet.get("channel_id") or "Unknown",
                "text_content": text_content,
            }

            # Add gateway-specific fields for grouped packets
            if group_packets:
                response_data["gateway_list"] = packet.get("gateway_list", "")
                response_data["gateway_count"] = packet.get("gateway_count", 0)
                response_data["relay_node_grouped"] = packet.get("relay_node_grouped")
            else:
                # For individual packets, add gateway node info for frontend links
                gateway_id = packet.get("gateway_id")
                if gateway_id and gateway_id.startswith("!"):
                    try:
                        gateway_node_id = int(gateway_id[1:], 16)
                        response_data["gateway_node_id"] = gateway_node_id
                        response_data["gateway_name"] = node_names.get(gateway_node_id)
                    except ValueError:
                        pass

            data.append(response_data)

        response = {
            "data": data,
            "total_count": result["total_count"],
            "page": page,
            "limit": limit,
            "total_pages": (result["total_count"] + limit - 1) // limit,
        }

        return jsonify(response)
    except Exception as e:
        logger.error(f"Error in API packets modern: {e}")
        return jsonify({"error": str(e), "data": [], "total_count": 0}), 500


@api_bp.route("/nodes/data", methods=["GET"])
def api_nodes_data():
    """Modern table endpoint for nodes with structured JSON response."""
    logger.info("API nodes modern endpoint accessed")
    try:
        # Get parameters
        page = request.args.get("page", type=int, default=1)
        limit = request.args.get("limit", type=int, default=100)
        search = request.args.get("search", default="")
        sort_by = request.args.get("sort_by", default="last_packet_time")
        sort_order = request.args.get("sort_order", default="desc")

        # Build filters from query parameters
        filters: dict[str, Any] = {}
        hw_model = request.args.get("hw_model", "").strip()
        if hw_model:
            filters["hw_model"] = hw_model
        role = request.args.get("role", "").strip()
        if role:
            filters["role"] = role

        primary_channel = request.args.get("primary_channel", "").strip()
        if primary_channel:
            filters["primary_channel"] = primary_channel

        # Include archived nodes if requested
        include_archived = request.args.get("include_archived", "").strip()
        if include_archived == "1":
            filters["include_archived"] = True

        # Calculate offset
        offset = (page - 1) * limit

        # Get node data using repository
        result = NodeRepository.get_nodes(
            limit=limit,
            offset=offset,
            search=search,
            order_by=sort_by,
            order_dir=sort_order,
            filters=filters,
        )

        # Format data for modern table
        data = []
        for node in result["nodes"]:
            # Determine status
            status = "Unknown"
            if node.get("packet_count_24h", 0) > 0:
                status = "Active"
            elif node.get("last_packet_time"):
                # Check if last packet was within 7 days
                time_diff = time.time() - node["last_packet_time"]
                if time_diff < (7 * 24 * 3600):
                    status = "Inactive"

            data.append(
                {
                    "node_id": node["node_id"],
                    "hex_id": f"!{node['node_id']:08x}",
                    "node_name": node.get("long_name")
                    or node.get("short_name")
                    or "Unnamed",
                    "long_name": node.get("long_name"),
                    "short_name": node.get("short_name"),
                    "hw_model": node.get("hw_model", "Unknown"),
                    "role": node.get("role", "Unknown"),
                    "primary_channel": node.get("primary_channel"),
                    "last_packet_str": node.get("last_packet_str", "Never"),
                    "last_packet_time": node.get("last_packet_time"),
                    "packet_count_24h": node.get("packet_count_24h", 0),
                    "status": status,
                }
            )

        response = {
            "data": data,
            "total_count": result["total_count"],
            "page": page,
            "limit": limit,
            "total_pages": (result["total_count"] + limit - 1) // limit,
        }

        return jsonify(response)
    except Exception as e:
        logger.error(f"Error in API nodes modern: {e}")
        return jsonify({"error": str(e), "data": [], "total_count": 0}), 500


@api_bp.route("/traceroute/data", methods=["GET"])
def api_traceroute_data():
    """Modern table endpoint for traceroutes with structured JSON response."""
    logger.info("API traceroute modern endpoint accessed")
    try:
        # Get parameters
        page = request.args.get("page", type=int, default=1)
        limit = request.args.get("limit", type=int, default=100)
        search = request.args.get("search", default="")
        sort_by = request.args.get("sort_by", default="timestamp")
        sort_order = request.args.get("sort_order", default="desc")
        group_packets = (
            request.args.get("group_packets", default="false").lower() == "true"
        )

        # Build filters from query parameters
        filters: dict[str, Any] = {}
        gateway_id_arg = request.args.get("gateway_id")
        if gateway_id_arg:
            filters["gateway_id"] = gateway_id_arg
        from_node_str = request.args.get("from_node", "").strip()
        if from_node_str:
            try:
                filters["from_node"] = int(from_node_str)
            except ValueError:
                pass
        to_node_str = request.args.get("to_node", "").strip()
        if to_node_str:
            try:
                filters["to_node"] = int(to_node_str)
            except ValueError:
                pass
        if request.args.get("success_only"):
            filters["success_only"] = True
        if request.args.get("return_path_only"):
            filters["return_path_only"] = True
        route_node_str = request.args.get("route_node", "").strip()
        if route_node_str:
            try:
                filters["route_node"] = int(route_node_str)
            except ValueError:
                pass

        # New: primary_channel filter (packet channel_id)
        primary_channel = request.args.get("primary_channel", "").strip()
        if primary_channel:
            filters["primary_channel"] = primary_channel

        # Handle time filters
        start_time_str = request.args.get("start_time", "").strip()
        if start_time_str:
            try:
                from datetime import datetime

                dt = datetime.fromisoformat(start_time_str)
                filters["start_time"] = dt.timestamp()
            except (ValueError, TypeError):
                # Invalid time format, ignore filter
                pass

        end_time_str = request.args.get("end_time", "").strip()
        if end_time_str:
            try:
                from datetime import datetime

                dt = datetime.fromisoformat(end_time_str)
                filters["end_time"] = dt.timestamp()
            except (ValueError, TypeError):
                # Invalid time format, ignore filter
                pass

        # Calculate offset
        offset = (page - 1) * limit

        # Map sort fields for computed columns
        sort_field_mapping = {
            "size": "payload_length",
            "gateway_count": "gateway_id",
            "from_node": "from_node_id",  # UI -> DB
            "to_node": "to_node_id",  # UI -> DB
            "hops": "hop_count",  # UI -> computed alias
        }
        actual_sort_by = sort_field_mapping.get(sort_by, sort_by)

        # Get traceroute data using repository
        result = TracerouteRepository.get_traceroute_packets(
            limit=limit,
            offset=offset,
            filters=filters,
            search=search,
            order_by=actual_sort_by,
            order_dir=sort_order,
            group_packets=group_packets,
        )

        # Get node names for all traceroutes
        node_ids = set()
        gateway_node_ids = set()
        for tr in result["packets"]:
            if tr.get("from_node_id"):
                node_ids.add(tr["from_node_id"])
            if tr.get("to_node_id"):
                node_ids.add(tr["to_node_id"])
            # Check if gateway is a node ID
            gateway_id = tr.get("gateway_id")
            if gateway_id and gateway_id.startswith("!"):
                try:
                    gateway_node_id = int(gateway_id[1:], 16)
                    gateway_node_ids.add(gateway_node_id)
                except ValueError:
                    pass
            if tr.get("raw_payload"):
                try:
                    route_data = parse_traceroute_payload(tr["raw_payload"])
                    if route_data.get("route_nodes"):
                        for route_node_id in route_data["route_nodes"]:
                            node_ids.add(route_node_id)
                except Exception:
                    # If parsing fails, we'll handle it in the individual processing below
                    pass

        node_names = get_bulk_node_names(list(node_ids | gateway_node_ids))

        # Get short names as well
        node_short_names = get_bulk_node_short_names(list(node_ids | gateway_node_ids))

        # Format data for modern table
        data = []
        for tr in result["packets"]:
            # Get node names
            from_node_id = tr.get("from_node_id")
            to_node_id = tr.get("to_node_id")

            from_node_name = ""
            to_node_name = ""
            from_node_short = ""
            to_node_short = ""

            if from_node_id and from_node_id != 0:
                from_node_name = node_names.get(from_node_id, f"!{from_node_id:08x}")
                from_node_short = node_short_names.get(
                    from_node_id, f"{from_node_id:08x}"[-4:]
                )

            if to_node_id and to_node_id != 0:
                to_node_name = node_names.get(to_node_id, f"!{to_node_id:08x}")
                to_node_short = node_short_names.get(
                    to_node_id, f"{to_node_id:08x}"[-4:]
                )

            # Enhanced route data - use already-parsed route field from repository
            route_nodes = []  # Node IDs in the route
            route_names = []  # Node names/displays in the route

            # Check if repository already parsed route data
            if tr.get("route"):
                try:
                    # Route field contains JSON string of route node IDs
                    route_nodes = json.loads(tr["route"])
                    # Get names for each node in the route
                    for node_id in route_nodes:
                        node_name = node_short_names.get(
                            node_id, f"!{node_id:08x}"[-4:]
                        )
                        route_names.append(node_name)
                except Exception:
                    # If parsing fails, fall back to raw_payload parsing
                    route_nodes = []
                    route_names = []

            # If no route data from repository, try parsing raw_payload
            if not route_nodes and tr.get("raw_payload"):
                try:
                    route_data = parse_traceroute_payload(tr["raw_payload"])
                    if route_data.get("route_nodes"):
                        route_nodes = route_data["route_nodes"]
                        # Get names for each node in the route
                        for node_id in route_nodes:
                            node_name = node_short_names.get(
                                node_id, f"!{node_id:08x}"[-4:]
                            )
                            route_names.append(node_name)
                except Exception:
                    pass

            # Final fallback: use from -> to
            if not route_nodes:
                # Use short names (with hex fallback) to ensure consistency in UI display
                if from_node_id:
                    route_nodes.append(from_node_id)
                    # Prefer provided short name or fall back to hex short format
                    route_names.append(
                        from_node_short
                        or node_short_names.get(
                            from_node_id, f"{from_node_id:08x}"[-4:]
                        )
                    )
                if to_node_id and to_node_id != from_node_id:
                    route_nodes.append(to_node_id)
                    route_names.append(
                        to_node_short
                        or node_short_names.get(to_node_id, f"{to_node_id:08x}"[-4:])
                    )

            # Handle gateway display for both grouped and individual packets
            gateway_display = tr.get("gateway_id", "N/A")
            gateway_sort_value = 0

            if group_packets:
                # For grouped packets, show gateway count as number
                gateway_count = tr.get("gateway_count", 0)
                gateway_display = gateway_count
                gateway_sort_value = gateway_count
            else:
                # For individual packets, show gateway name with link if it's a node
                gateway_id = tr.get("gateway_id")
                if gateway_id and gateway_id.startswith("!"):
                    try:
                        gateway_node_id = int(gateway_id[1:], 16)
                        gateway_name = node_names.get(gateway_node_id)
                        if gateway_name:
                            gateway_display = f"{gateway_name} ({gateway_id})"
                        gateway_sort_value = 1
                    except ValueError:
                        gateway_sort_value = 1 if gateway_id != "Unknown" else 0
                else:
                    gateway_sort_value = (
                        1 if gateway_id and gateway_id != "Unknown" else 0
                    )

            # Signal displays
            rssi_display = tr.get("rssi")
            snr_display = tr.get("snr")
            hops_display = tr.get("hop_count")

            if group_packets:
                if tr.get("rssi_range"):
                    rssi_display = tr["rssi_range"]
                if tr.get("snr_range"):
                    snr_display = tr["snr_range"]
                if tr.get("hop_range"):
                    hops_display = tr["hop_range"]

            # Prepare response data
            response_data = {
                "id": tr["id"],
                "timestamp": tr.get(
                    "timestamp"
                ),  # Send raw Unix timestamp for client-side formatting
                "timestamp_str": tr.get(
                    "timestamp_str", ""
                ),  # Keep formatted string as fallback
                "from_node": from_node_name,
                "from_node_id": tr.get("from_node_id"),
                "from_node_short": from_node_short,
                "to_node": to_node_name,
                "to_node_id": tr.get("to_node_id"),
                "to_node_short": to_node_short,
                "route_nodes": route_nodes,  # Node IDs in the route
                "route_names": route_names,  # Node names/displays in the route
                "gateway": gateway_display,
                "gateway_sort_value": gateway_sort_value,
                "rssi": rssi_display,
                "snr": snr_display,
                "hops": hops_display,
                "is_grouped": group_packets,
            }

            # Add gateway-specific fields for grouped packets
            if group_packets:
                response_data["gateway_list"] = tr.get("gateway_list", "")
                response_data["gateway_count"] = tr.get("gateway_count", 0)
            else:
                # For individual packets, add gateway node info for frontend links
                gateway_id = tr.get("gateway_id")
                if gateway_id and gateway_id.startswith("!"):
                    try:
                        gateway_node_id = int(gateway_id[1:], 16)
                        response_data["gateway_node_id"] = gateway_node_id
                        response_data["gateway_name"] = node_names.get(gateway_node_id)
                    except ValueError:
                        pass

            data.append(response_data)

        response = {
            "data": data,
            "total_count": result["total_count"],
            "page": page,
            "limit": limit,
            "total_pages": (result["total_count"] + limit - 1) // limit,
        }

        return jsonify(response)
    except Exception as e:
        logger.error(f"Error in API traceroute modern: {e}")
        return jsonify({"error": str(e), "data": [], "total_count": 0}), 500


@api_bp.route("/meshtastic/channels")
def api_channels():
    """API endpoint for available primary channels (from node_info)."""
    logger.info("API channels endpoint accessed")
    try:
        channels = NodeRepository.get_unique_primary_channels()
        return jsonify({"channels": channels})
    except Exception as e:
        logger.error(f"Error in API channels: {e}")
        return jsonify({"error": str(e), "channels": []}), 500


@api_bp.route("/performance/metrics")
def api_performance_metrics():
    """
    API endpoint for performance metrics.

    Returns detailed performance statistics for monitored functions,
    useful for identifying bottlenecks and slow operations.
    """
    logger.info("API performance metrics endpoint accessed")
    try:
        function_name = request.args.get("function")
        metrics = get_metrics(function_name)
        return jsonify({"metrics": metrics, "timestamp": time.time()})
    except Exception as e:
        logger.error(f"Error in API performance metrics: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/performance/slow-functions")
def api_slow_functions():
    """
    API endpoint for identifying slow functions.

    Returns functions that exceed the specified performance threshold,
    sorted by average execution time.
    """
    logger.info("API slow functions endpoint accessed")
    try:
        threshold = request.args.get("threshold", 1.0, type=float)
        limit = request.args.get("limit", 10, type=int)

        slow_funcs = get_slow_functions(threshold=threshold, limit=limit)

        return jsonify(
            {
                "slow_functions": slow_funcs,
                "threshold": threshold,
                "limit": limit,
                "count": len(slow_funcs),
            }
        )
    except Exception as e:
        logger.error(f"Error in API slow functions: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/performance/database-pool")
def api_database_pool_stats():
    """
    API endpoint for database connection pool statistics.

    Returns information about connection pool usage, helping identify
    connection bottlenecks and resource utilization.
    """
    logger.info("API database pool stats endpoint accessed")
    try:
        from ..database.connection_pool import get_connection_pool

        pool = get_connection_pool()
        stats = pool.get_stats()
        return jsonify({"pool_stats": stats, "timestamp": time.time()})
    except Exception as e:
        logger.error(f"Error in API database pool stats: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/export/formats")
def api_export_formats():
    """API endpoint for available export formats."""
    logger.info("API export formats endpoint accessed")
    try:
        formats = get_export_formats()
        return jsonify({"formats": formats})
    except Exception as e:
        logger.error(f"Error in API export formats: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/export/packets")
def api_export_packets():
    """
    API endpoint to export packet data in various formats.

    Query parameters:
        - format: csv or json (default: csv)
        - All standard packet filter parameters
    """
    logger.info("API export packets endpoint accessed")
    try:
        from flask import make_response

        export_format = request.args.get("format", "csv").lower()

        # Get packets using existing filters
        filters = {}
        for key in request.args:
            if key != "format":
                filters[key] = request.args.get(key)

        packets_data = PacketRepository.get_packets(filters=filters)
        packets = packets_data.get("packets", [])

        if export_format == "csv":
            csv_content, filename = export_packets_to_csv(packets)
            response = make_response(csv_content)
            response.headers["Content-Type"] = "text/csv"
            response.headers["Content-Disposition"] = f"attachment; filename={filename}"
            return response
        elif export_format == "json":
            from ..utils.export import export_to_json

            json_content, filename = export_to_json(packets, pretty=True)
            response = make_response(json_content)
            response.headers["Content-Type"] = "application/json"
            response.headers["Content-Disposition"] = f"attachment; filename={filename}"
            return response
        else:
            return jsonify({"error": f"Unsupported format: {export_format}"}), 400

    except Exception as e:
        logger.error(f"Error in API export packets: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/export/nodes")
def api_export_nodes():
    """
    API endpoint to export node data in various formats.

    Query parameters:
        - format: csv, json, or geojson (default: csv)
        - All standard node filter parameters
    """
    logger.info("API export nodes endpoint accessed")
    try:
        from flask import make_response

        export_format = request.args.get("format", "csv").lower()

        # Get nodes using existing filters
        filters = {}
        for key in request.args:
            if key != "format":
                filters[key] = request.args.get(key)

        nodes_data = NodeRepository.get_nodes(filters=filters)
        nodes = nodes_data.get("nodes", [])

        if export_format == "csv":
            csv_content, filename = export_nodes_to_csv(nodes)
            response = make_response(csv_content)
            response.headers["Content-Type"] = "text/csv"
            response.headers["Content-Disposition"] = f"attachment; filename={filename}"
            return response
        elif export_format == "json":
            from ..utils.export import export_to_json

            json_content, filename = export_to_json(nodes, pretty=True)
            response = make_response(json_content)
            response.headers["Content-Type"] = "application/json"
            response.headers["Content-Disposition"] = f"attachment; filename={filename}"
            return response
        elif export_format == "geojson":
            geojson_content, filename = export_nodes_to_geojson(nodes)
            response = make_response(geojson_content)
            response.headers["Content-Type"] = "application/geo+json"
            response.headers["Content-Disposition"] = f"attachment; filename={filename}"
            return response
        else:
            return jsonify({"error": f"Unsupported format: {export_format}"}), 400

    except Exception as e:
        logger.error(f"Error in API export nodes: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/export/analytics")
def api_export_analytics():
    """
    API endpoint to export analytics data.

    Query parameters:
        - gateway_id: Optional gateway filter
    """
    logger.info("API export analytics endpoint accessed")
    try:
        from flask import make_response

        gateway_id = request.args.get("gateway_id")
        from_node = request.args.get("from_node", type=int)
        hop_count = request.args.get("hop_count", type=int)

        analytics = AnalyticsService.get_analytics_data(
            gateway_id=gateway_id, from_node=from_node, hop_count=hop_count
        )

        json_content, filename = export_analytics_to_json(analytics)
        response = make_response(json_content)
        response.headers["Content-Type"] = "application/json"
        response.headers["Content-Disposition"] = f"attachment; filename={filename}"
        return response

    except Exception as e:
        logger.error(f"Error in API export analytics: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/preferences/defaults")
def api_preferences_defaults():
    """Get default user preferences."""
    logger.info("API preferences defaults endpoint accessed")
    try:
        from ..utils.preferences import UserPreferences

        defaults = UserPreferences.get_default_preferences()
        return jsonify({"preferences": defaults})
    except Exception as e:
        logger.error(f"Error in API preferences defaults: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/preferences/schema")
def api_preferences_schema():
    """Get preference schema for UI generation."""
    logger.info("API preferences schema endpoint accessed")
    try:
        from ..utils.preferences import UserPreferences

        schema = UserPreferences.get_preference_schema()
        return jsonify({"schema": schema})
    except Exception as e:
        logger.error(f"Error in API preferences schema: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/preferences/validate", methods=["POST"])
def api_preferences_validate():
    """Validate user preferences."""
    logger.info("API preferences validate endpoint accessed")
    try:
        from ..utils.preferences import UserPreferences

        prefs = request.get_json()
        if not prefs:
            return jsonify({"error": "No preferences provided"}), 400

        validated = UserPreferences.validate_preferences(prefs)
        return jsonify({"preferences": validated, "valid": True})
    except Exception as e:
        logger.error(f"Error in API preferences validate: {e}")
        return jsonify({"error": str(e), "valid": False}), 400


@api_bp.route("/search/nodes")
def api_search_nodes():
    """
    Enhanced node search with fuzzy matching.

    Query parameters:
        - q: Search query
        - fuzzy: Enable fuzzy matching (default: true)
        - threshold: Fuzzy match threshold (default: 0.6)
        - limit: Maximum results (default: 50)
    """
    logger.info("API search nodes endpoint accessed")
    try:
        from ..utils.search import rank_search_results, search_nodes

        query = request.args.get("q", "")
        if not query:
            return jsonify({"error": "Search query required"}), 400

        fuzzy = request.args.get("fuzzy", "true").lower() == "true"
        threshold = request.args.get("threshold", 0.6, type=float)
        limit = request.args.get("limit", 50, type=int)

        # Get all nodes
        filters = {}
        nodes_data = NodeRepository.get_nodes(filters=filters)
        nodes = nodes_data.get("nodes", [])

        # Apply search
        results = search_nodes(nodes, query, fuzzy=fuzzy, threshold=threshold)

        # Rank results
        results = rank_search_results(results, boost_recent=True)

        # Limit results
        results = results[:limit]

        return safe_jsonify(
            {
                "results": results,
                "count": len(results),
                "query": query,
                "fuzzy": fuzzy,
                "threshold": threshold,
            }
        )
    except Exception as e:
        logger.error(f"Error in API search nodes: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/packets/new")
def api_packets_new():
    """
    Get newly arrived packets since a specific timestamp.
    Used for real-time updates on the packets page.

    Query parameters:
        - since: Unix timestamp (seconds) - only return packets after this time
        - limit: Maximum packets to return (default: 50, max: 500)
    """
    logger.info("API new packets endpoint accessed")
    try:
        since = request.args.get("since", type=float)
        limit = min(request.args.get("limit", 50, type=int), 500)

        if since is None:
            return jsonify({"error": "since parameter required"}), 400

        conn = get_db_connection()
        cursor = conn.cursor()

        # Get new packets since the given timestamp with node names
        query = """
        SELECT
            p.id, p.timestamp, p.from_node_id, p.to_node_id, p.portnum_name,
            p.gateway_id, p.channel_id, p.rssi, p.snr, p.hop_limit, p.hop_start,
            p.payload_length, p.processed_successfully,
            ni.long_name as from_node_name, ni.short_name as from_node_short
        FROM packet_history p
        LEFT JOIN node_info ni ON ni.node_id = p.from_node_id
        WHERE p.timestamp > ?
        ORDER BY p.timestamp DESC
        LIMIT ?
        """

        cursor.execute(query, (since, limit))
        rows = cursor.fetchall()
        conn.close()

        # Format packets
        packets = []
        for row in rows:
            packet_dict = dict(row)
            packet_dict["timestamp_str"] = datetime.fromtimestamp(
                packet_dict["timestamp"], UTC
            ).strftime("%Y-%m-%d %H:%M:%S")
            packet_dict["hop_count"] = (
                (packet_dict["hop_start"] - packet_dict["hop_limit"])
                if packet_dict["hop_start"] and packet_dict["hop_limit"] is not None
                else None
            )
            # Format node name for display
            if not packet_dict.get("from_node_name"):
                if packet_dict.get("from_node_short"):
                    packet_dict["from_node_name"] = packet_dict["from_node_short"]
                elif packet_dict.get("from_node_id"):
                    packet_dict["from_node_name"] = (
                        f"!{packet_dict['from_node_id']:08x}"
                    )
            packets.append(packet_dict)

        return jsonify({"packets": packets, "count": len(packets), "since": since})
    except Exception as e:
        logger.error(f"Error in API new packets: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/stats/packets-per-minute")
def api_packets_per_minute():
    """Get packets per minute in the last hour and current minute."""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        current_time = time.time()
        one_hour_ago = current_time - 3600
        one_minute_ago = current_time - 60

        # Get total packets in last hour
        cursor.execute(
            "SELECT COUNT(*) as count FROM packet_history WHERE timestamp > ?",
            (one_hour_ago,),
        )
        total_packets_hour = cursor.fetchone()["count"]

        # Get packets in last minute
        cursor.execute(
            "SELECT COUNT(*) as count FROM packet_history WHERE timestamp > ?",
            (one_minute_ago,),
        )
        packets_last_minute = cursor.fetchone()["count"]

        # Calculate average packets per minute
        avg_ppm = total_packets_hour / 60 if total_packets_hour > 0 else 0

        conn.close()

        return jsonify(
            {
                "packets_per_minute": round(avg_ppm, 1),
                "current_minute_packets": packets_last_minute,
                "hourly_total": total_packets_hour,
            }
        )
    except Exception as e:
        logger.error(f"Error in API packets per minute: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/stats/new-nodes-24h")
def api_new_nodes_24h():
    """Get count of new nodes first seen in the last 24 hours."""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        twenty_four_hours_ago = time.time() - (24 * 3600)

        # New nodes = first_seen within 24h (not last_updated)
        cursor.execute(
            """
            SELECT COUNT(*) as new_nodes
            FROM node_info
            WHERE first_seen IS NOT NULL
              AND first_seen > ?
              AND COALESCE(archived, 0) = 0
            """,
            (twenty_four_hours_ago,),
        )
        new_nodes = cursor.fetchone()["new_nodes"]

        # Active known (non-archived) nodes in last 24 hours for context
        cursor.execute(
            """
            SELECT COUNT(DISTINCT ph.from_node_id) as active_nodes
            FROM packet_history ph
            INNER JOIN node_info ni ON ni.node_id = ph.from_node_id
            WHERE ph.timestamp > ?
              AND ph.from_node_id IS NOT NULL
              AND COALESCE(ni.archived, 0) = 0
            """,
            (twenty_four_hours_ago,),
        )
        active_nodes = cursor.fetchone()["active_nodes"]

        conn.close()

        return jsonify(
            {
                "new_nodes_24h": new_nodes,
                "active_nodes_24h": active_nodes,
                "new_node_percentage": round(
                    (new_nodes / active_nodes * 100) if active_nodes > 0 else 0, 1
                ),
            }
        )
    except Exception as e:
        logger.error(f"Error in API new nodes 24h: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/stats/last-24h")
def api_last_24h_summary():
    """Get last-24h mesh activity summary for the dashboard."""
    try:
        from ..database.repositories import DashboardRepository

        gateway_id = request.args.get("gateway_id")
        summary = DashboardRepository.get_last_24h_summary(gateway_id=gateway_id)
        return jsonify(summary)
    except Exception as e:
        logger.error(f"Error in API last-24h summary: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/stats/gateway-coverage")
def api_gateway_coverage():
    """Get average gateway coverage and redundancy metrics."""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        twenty_four_hours_ago = time.time() - (24 * 3600)

        # Get unique gateways and average packet reception redundancy
        cursor.execute(
            """
            SELECT
                COUNT(DISTINCT gateway_id) as unique_gateways,
                COUNT(*) as total_packets,
                ROUND(AVG(gateway_count), 1) as avg_gateways_per_packet
            FROM (
                SELECT
                    mesh_packet_id,
                    COUNT(DISTINCT gateway_id) as gateway_count
                FROM packet_history
                WHERE timestamp > ?
                  AND mesh_packet_id IS NOT NULL
                  AND mesh_packet_id != 0
                GROUP BY mesh_packet_id
            ) as packet_gateways
            """,
            (twenty_four_hours_ago,),
        )
        result = cursor.fetchone()
        unique_gateways = result["unique_gateways"]
        avg_gateways_per_packet = result["avg_gateways_per_packet"]

        conn.close()

        return jsonify(
            {
                "unique_gateways": unique_gateways,
                "avg_gateways_per_packet": avg_gateways_per_packet or 0,
                "coverage_metric": round(avg_gateways_per_packet or 0, 1),
            }
        )
    except Exception as e:
        logger.error(f"Error in API gateway coverage: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/search/packets")
def api_search_packets():
    """
    Enhanced packet search.

    Query parameters:
        - q: Search query
        - search_in: Comma-separated fields to search (optional)
        - limit: Maximum results (default: 100)
    """
    logger.info("API search packets endpoint accessed")
    try:
        from ..utils.search import search_packets

        query = request.args.get("q", "")
        if not query:
            return jsonify({"error": "Search query required"}), 400

        search_in_str = request.args.get("search_in")
        search_in = search_in_str.split(",") if search_in_str else None
        limit = request.args.get("limit", 100, type=int)

        # Get recent packets (last 1000)
        filters = {}
        packets_data = PacketRepository.get_packets(limit=1000, filters=filters)
        packets = packets_data.get("packets", [])

        # Apply search
        results = search_packets(packets, query, search_in=search_in)

        # Limit results
        results = results[:limit]

        return safe_jsonify(
            {
                "results": results,
                "count": len(results),
                "query": query,
                "searched_fields": search_in,
            }
        )
    except Exception as e:
        logger.error(f"Error in API search packets: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/weather-sensors")
def api_weather_sensors():
    """
    Get weather/environment sensor data from all nodes with telemetry.

    Query parameters:
        - max_age_hours: Maximum age of readings in hours (default: 6)

    Returns sensors with temperature, humidity, pressure data and location if available.
    """
    logger.info("API weather sensors endpoint accessed")
    try:
        from meshtastic.protobuf import mesh_pb2, telemetry_pb2

        max_age_hours = request.args.get("max_age_hours", 6, type=int)
        cutoff_time = time.time() - (max_age_hours * 3600)

        conn = get_db_connection()
        cursor = conn.cursor()

        # Get recent TELEMETRY_APP packets (portnum 67) with environment data
        cursor.execute(
            """SELECT ph.from_node_id, ph.raw_payload, ph.timestamp,
                      n.short_name, n.long_name
               FROM packet_history ph
               LEFT JOIN node_info n ON ph.from_node_id = n.node_id
               WHERE ph.portnum = 67 AND ph.raw_payload IS NOT NULL
               AND ph.timestamp > ?
               ORDER BY ph.timestamp DESC LIMIT 500""",
            (cutoff_time,),
        )
        telemetry_rows = cursor.fetchall()

        # Parse telemetry and find environment readings
        sensors: list[dict[str, Any]] = []
        seen_nodes: set[int] = set()

        for row in telemetry_rows:
            node_id = row["from_node_id"]
            if node_id in seen_nodes:
                continue  # Only show most recent per node

            try:
                tel = telemetry_pb2.Telemetry()
                tel.ParseFromString(row["raw_payload"])
                if tel.HasField("environment_metrics"):
                    env = tel.environment_metrics
                    # Only include if has meaningful temperature data
                    if env.temperature != 0 or env.relative_humidity != 0:
                        seen_nodes.add(node_id)
                        sensors.append(
                            {
                                "node_id": node_id,
                                "hex_id": f"!{node_id:08x}",
                                "short_name": row["short_name"],
                                "long_name": row["long_name"],
                                "temperature": env.temperature,
                                "humidity": env.relative_humidity,
                                "pressure": env.barometric_pressure,
                                "timestamp": row["timestamp"],
                                "latitude": None,
                                "longitude": None,
                                "city": None,
                            }
                        )
            except Exception:
                continue

        # Now get position data for all sensor nodes in one query
        if sensors:
            node_ids = [s["node_id"] for s in sensors]
            placeholders = ",".join("?" * len(node_ids))
            cursor.execute(
                f"""SELECT from_node_id, raw_payload FROM packet_history
                   WHERE from_node_id IN ({placeholders}) AND portnum = 3
                   AND raw_payload IS NOT NULL
                   ORDER BY timestamp DESC""",
                node_ids,
            )
            position_rows = cursor.fetchall()

            # Build a map of node_id -> position (only keep first/latest per node)
            node_positions: dict[int, Any] = {}
            for row in position_rows:
                nid = row["from_node_id"]
                if nid not in node_positions:
                    node_positions[nid] = row["raw_payload"]

            for sensor in sensors:
                node_id = sensor["node_id"]
                if node_id in node_positions:
                    try:
                        pos = mesh_pb2.Position()
                        pos.ParseFromString(node_positions[node_id])
                        if pos.latitude_i != 0 and pos.longitude_i != 0:
                            sensor["latitude"] = pos.latitude_i / 1e7
                            sensor["longitude"] = pos.longitude_i / 1e7
                    except Exception:
                        pass

        # Skip 24-hour history by default (loaded on demand via separate endpoint)
        # This significantly improves initial load time
        include_history = request.args.get("include_history", "false").lower() == "true"
        if include_history:
            history_cutoff = time.time() - 86400  # 24 hours
            for sensor in sensors:
                node_id = sensor["node_id"]
                cursor.execute(
                    """SELECT raw_payload, timestamp FROM packet_history
                       WHERE from_node_id = ? AND portnum = 67
                       AND raw_payload IS NOT NULL AND timestamp > ?
                       ORDER BY timestamp ASC LIMIT 100""",
                    (node_id, history_cutoff),
                )
                history_rows = cursor.fetchall()
                temp_history = []
                humidity_history = []
                for hrow in history_rows:
                    try:
                        htel = telemetry_pb2.Telemetry()
                        htel.ParseFromString(hrow["raw_payload"])
                        if htel.HasField("environment_metrics"):
                            henv = htel.environment_metrics
                            if henv.temperature != 0:
                                temp_history.append(
                                    {
                                        "t": hrow["timestamp"],
                                        "v": round(henv.temperature, 1),
                                    }
                                )
                            if henv.relative_humidity != 0:
                                humidity_history.append(
                                    {
                                        "t": hrow["timestamp"],
                                        "v": round(henv.relative_humidity, 1),
                                    }
                                )
                    except Exception:
                        continue
                sensor["temp_history"] = temp_history
                sensor["humidity_history"] = humidity_history
        else:
            # Set empty history arrays for consistency
            for sensor in sensors:
                sensor["temp_history"] = []
                sensor["humidity_history"] = []

        conn.close()

        # Note: City names are not fetched here to avoid slow external API calls.
        # The frontend displays coordinates directly for performance.

        return safe_jsonify(
            {
                "sensors": sensors,
                "count": len(sensors),
                "max_age_hours": max_age_hours,
            }
        )
    except Exception as e:
        logger.error(f"Error in API weather sensors: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/weather-sensor-history/<node_id>")
def api_weather_sensor_history(node_id: str):
    """
    Get 24-hour historical temperature/humidity data for a specific sensor.

    This endpoint is used for lazy-loading sparkline history data.
    """
    try:
        from meshtastic.protobuf import telemetry_pb2

        # Parse node ID (can be hex like !1234abcd or decimal)
        if node_id.startswith("!"):
            node_id_int = int(node_id[1:], 16)
        else:
            node_id_int = int(node_id)

        history_cutoff = time.time() - 86400  # 24 hours

        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            """SELECT raw_payload, timestamp FROM packet_history
               WHERE from_node_id = ? AND portnum = 67
               AND raw_payload IS NOT NULL AND timestamp > ?
               ORDER BY timestamp ASC LIMIT 100""",
            (node_id_int, history_cutoff),
        )
        history_rows = cursor.fetchall()
        conn.close()

        temp_history = []
        humidity_history = []
        for hrow in history_rows:
            try:
                htel = telemetry_pb2.Telemetry()
                htel.ParseFromString(hrow["raw_payload"])
                if htel.HasField("environment_metrics"):
                    henv = htel.environment_metrics
                    if henv.temperature != 0:
                        temp_history.append(
                            {
                                "t": hrow["timestamp"],
                                "v": round(henv.temperature, 1),
                            }
                        )
                    if henv.relative_humidity != 0:
                        humidity_history.append(
                            {
                                "t": hrow["timestamp"],
                                "v": round(henv.relative_humidity, 1),
                            }
                        )
            except Exception:
                continue

        return safe_jsonify(
            {
                "node_id": node_id,
                "temp_history": temp_history,
                "humidity_history": humidity_history,
            }
        )
    except Exception as e:
        logger.error(f"Error in API weather sensor history: {e}")
        return jsonify({"error": str(e)}), 500


@api_bp.route("/detection-sensors")
@cache_response(ttl_seconds=10)
def api_detection_sensors():
    """
    Get detection sensor events.

    Query parameters:
        hours: Number of hours to look back (default: 24, max: 168)
        limit: Maximum number of events to return (default: 500)
        node_id: Filter by specific node ID (optional)

    Returns:
        JSON with detection events and summary statistics
    """
    try:
        hours = request.args.get("hours", 24, type=int)
        hours = min(max(hours, 1), 168)  # Clamp between 1 hour and 7 days
        limit = request.args.get("limit", 500, type=int)
        limit = min(max(limit, 1), 2000)
        # Fetch extra raw packets so trip+cleared pairs survive LIMIT before join.
        fetch_limit = min(limit * 2, 2000)
        node_id_filter = request.args.get("node_id", None)

        conn = get_db_connection()
        cursor = conn.cursor()

        # Detection sensor app is portnum 10
        detection_portnum = 10
        cutoff_time = time.time() - (hours * 3600)

        # Build query based on filters
        if node_id_filter:
            # Convert node_id if needed
            node_id_int = convert_node_id(node_id_filter)
            cursor.execute(
                """
                SELECT ph.id, ph.timestamp, ph.from_node_id, ph.gateway_id,
                       ph.rssi, ph.snr, ph.hop_limit, ph.raw_payload,
                       ni.long_name, ni.short_name
                FROM packet_history ph
                LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
                WHERE ph.portnum = ? AND ph.timestamp > ? AND ph.from_node_id = ?
                ORDER BY ph.timestamp DESC
                LIMIT ?
                """,
                (detection_portnum, cutoff_time, node_id_int, fetch_limit),
            )
        else:
            cursor.execute(
                """
                SELECT ph.id, ph.timestamp, ph.from_node_id, ph.gateway_id,
                       ph.rssi, ph.snr, ph.hop_limit, ph.raw_payload,
                       ni.long_name, ni.short_name
                FROM packet_history ph
                LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
                WHERE ph.portnum = ? AND ph.timestamp > ?
                ORDER BY ph.timestamp DESC
                LIMIT ?
                """,
                (detection_portnum, cutoff_time, fetch_limit),
            )

        rows = cursor.fetchall()

        # Collect unique node IDs to fetch their locations
        node_ids_in_events = set()
        for row in rows:
            if row["from_node_id"]:
                node_ids_in_events.add(row["from_node_id"])

        # Fetch locations for these nodes from position packets
        node_locations = {}
        if node_ids_in_events:
            from ..database.repositories import LocationRepository

            try:
                locations = LocationRepository.get_node_locations(
                    {"node_ids": list(node_ids_in_events)}
                )
                for loc in locations:
                    node_locations[loc["node_id"]] = {
                        "latitude": loc.get("latitude"),
                        "longitude": loc.get("longitude"),
                    }
            except Exception as loc_err:
                logger.warning(f"Failed to fetch locations: {loc_err}")

        conn.close()

        # Process raw packets, then join trip+cleared into one logical event.
        events = []
        nodes_with_detections = set()

        for row in rows:
            packet_id = row["id"]
            timestamp = row["timestamp"]
            from_node_id = row["from_node_id"]
            gateway_id = row["gateway_id"]
            rssi = row["rssi"]
            snr = row["snr"]
            hop_limit = row["hop_limit"]
            raw_payload = row["raw_payload"]
            long_name = row["long_name"]
            short_name = row["short_name"]

            # Get location from separately fetched position data
            loc = node_locations.get(from_node_id, {})
            latitude = loc.get("latitude")
            longitude = loc.get("longitude")

            parsed = parse_detection_payload(raw_payload)
            detection_name = parsed["sensor_name"] or parsed["raw_text"]

            node_id_hex = f"!{from_node_id:08x}" if from_node_id else None
            nodes_with_detections.add(from_node_id)

            ts_iso = datetime.fromtimestamp(timestamp, tz=UTC).isoformat()
            events.append(
                {
                    "id": packet_id,
                    "timestamp": timestamp,
                    "timestamp_iso": ts_iso,
                    "from_node_id": from_node_id,
                    "from_node_hex": node_id_hex,
                    "node_name": format_node_display_name(
                        from_node_id or 0,
                        long_name=long_name,
                        short_name=short_name,
                        hex_id=node_id_hex,
                    ),
                    "long_name": long_name,
                    "short_name": short_name,
                    "gateway_id": gateway_id,
                    "rssi": rssi,
                    "snr": snr,
                    "hop_limit": hop_limit,
                    "detection_name": detection_name,
                    "detection_text": parsed["raw_text"],
                    "event_kind": parsed["event_kind"],
                    "dwell_ms": parsed["dwell_ms"],
                    "burst_ms": parsed["burst_ms"],
                    "active_ms": parsed["active_ms"],
                    "state": parsed["state"],
                    "latitude": latitude,
                    "longitude": longitude,
                    "has_location": latitude is not None and longitude is not None,
                }
            )

        events = join_detection_events(events)[:limit]

        hourly_counts: dict[str, int] = {}
        for event in events:
            # Heartbeats are not "detections" for the chart / totals.
            if event.get("event_kind") == "state":
                continue
            ts = event.get("timestamp")
            if ts is None:
                continue
            hour_key = datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%d %H:00")
            hourly_counts[hour_key] = hourly_counts.get(hour_key, 0) + 1

        # Get unique sensor nodes with their info
        sensor_nodes = []
        if nodes_with_detections:
            node_ids = list(nodes_with_detections)
            node_names = get_bulk_node_names(node_ids)
            # Always resolve short names (falls back to last-4 hex) so UI can disambiguate
            short_names = get_bulk_node_short_names(node_ids)
            for event in events:
                nid = event.get("from_node_id")
                if nid is None:
                    continue
                if not event.get("short_name"):
                    event["short_name"] = short_names.get(nid)
            node_identity: dict[int, dict[str, str | None]] = {}
            for event in events:
                nid = event.get("from_node_id")
                if nid is None or nid in node_identity:
                    continue
                node_identity[nid] = {
                    "long_name": event.get("long_name"),
                    "short_name": event.get("short_name") or short_names.get(nid),
                }
            for node_id in nodes_with_detections:
                node_hex = f"!{node_id:08x}" if node_id else None
                event_count = sum(
                    1
                    for e in events
                    if e["from_node_id"] == node_id and e.get("event_kind") != "state"
                )
                identity = node_identity.get(node_id, {})
                long_name = identity.get("long_name")
                short_name = identity.get("short_name") or short_names.get(node_id)
                primary = (
                    long_name or short_name or node_names.get(node_id) or node_hex or "Unknown"
                )
                # Strip " (short)" if bulk display name was used as fallback
                if (
                    not long_name
                    and short_name
                    and isinstance(primary, str)
                    and primary.endswith(f"({short_name})")
                ):
                    primary = primary[: -(len(short_name) + 3)].strip() or primary
                sensor_nodes.append(
                    {
                        "node_id": node_id,
                        "node_hex": node_hex,
                        "name": primary,
                        "long_name": long_name,
                        "short_name": short_name,
                        "event_count": event_count,
                    }
                )
            # Sort by event count descending
            sensor_nodes.sort(key=lambda x: x["event_count"], reverse=True)

        # Build hourly chart data
        hourly_chart = [
            {"hour": k, "count": v} for k, v in sorted(hourly_counts.items())
        ]

        detection_event_count = sum(1 for e in events if e.get("event_kind") != "state")
        return safe_jsonify(
            {
                "events": events,
                "total_events": detection_event_count,
                "unique_sensors": len(nodes_with_detections),
                "sensor_nodes": sensor_nodes,
                "hourly_chart": hourly_chart,
                "hours_analyzed": hours,
            }
        )

    except Exception as e:
        # Handle missing table gracefully (empty database)
        if "no such table" in str(e):
            return safe_jsonify(
                {
                    "events": [],
                    "total_events": 0,
                    "unique_sensors": 0,
                    "sensor_nodes": [],
                    "hourly_chart": [],
                    "hours_analyzed": 24,
                }
            )
        logger.error(f"Error in API detection sensors: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


@api_bp.route("/detection-sensors/catalog")
@cache_response(ttl_seconds=30)
def api_detection_sensors_catalog():
    """
    Catalog of known detection sensors (node + sensor name) for notification subscriptions.

    Query parameters:
        hours: Lookback window (default 168 / 7 days, max 720)
    """
    try:
        hours = request.args.get("hours", 168, type=int)
        hours = min(max(hours, 1), 720)
        cutoff_time = time.time() - (hours * 3600)

        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT ph.from_node_id, ph.raw_payload, ph.timestamp,
                   ni.long_name, ni.short_name
            FROM packet_history ph
            LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
            WHERE ph.portnum = 10 AND ph.timestamp > ?
            ORDER BY ph.timestamp DESC
            LIMIT 5000
            """,
            (cutoff_time,),
        )
        rows = cursor.fetchall()
        conn.close()

        catalog: dict[tuple[int, str], dict] = {}
        for row in rows:
            from_node_id = row["from_node_id"]
            if not from_node_id:
                continue
            parsed = parse_detection_payload(row["raw_payload"])
            sensor_name = parsed["sensor_name"] or parsed["raw_text"] or "(unnamed)"
            # Catalog subscriptions by configured sensor name (not dwell suffix)
            key = (int(from_node_id), sensor_name)
            entry = catalog.get(key)
            if entry is None:
                node_hex = f"!{from_node_id:08x}"
                long_name = row["long_name"]
                short_name = row["short_name"]
                if not (short_name and str(short_name).strip()):
                    short_name = f"{int(from_node_id):08x}"[-4:]
                catalog[key] = {
                    "node_id": int(from_node_id),
                    "node_hex": node_hex,
                    "long_name": long_name,
                    "short_name": short_name,
                    "node_name": format_node_display_name(
                        from_node_id,
                        long_name=long_name,
                        short_name=short_name,
                        hex_id=node_hex,
                    ),
                    "sensor_name": sensor_name,
                    "event_count": 1,
                    "last_seen": row["timestamp"],
                    "last_event_kind": parsed["event_kind"],
                    "last_dwell_ms": parsed["dwell_ms"],
                    "last_burst_ms": parsed["burst_ms"],
                    "last_active_ms": parsed["active_ms"],
                }
            else:
                entry["event_count"] += 1
                if row["timestamp"] > entry["last_seen"]:
                    entry["last_seen"] = row["timestamp"]
                    entry["last_event_kind"] = parsed["event_kind"]
                    entry["last_dwell_ms"] = parsed["dwell_ms"]
                    entry["last_burst_ms"] = parsed["burst_ms"]
                    entry["last_active_ms"] = parsed["active_ms"]

        sensors = sorted(
            catalog.values(),
            key=lambda s: (-int(s["event_count"]), str(s["node_name"]), str(s["sensor_name"])),
        )
        return safe_jsonify(
            {
                "sensors": sensors,
                "total": len(sensors),
                "hours_analyzed": hours,
            }
        )
    except Exception as e:
        if "no such table" in str(e):
            return safe_jsonify({"sensors": [], "total": 0, "hours_analyzed": 168})
        logger.error(f"Error in detection sensors catalog: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


@api_bp.route("/paxcounter")
@cache_response(ttl_seconds=10)
def api_paxcounter():
    """
    Get paxcounter readings.

    Query parameters:
        hours: Number of hours to look back (default: 24, max: 168)
        limit: Maximum number of readings to return (default: 500)
        node_id: Filter by specific node ID (optional)

    Returns:
        JSON with paxcounter readings and summary statistics
    """
    try:
        hours = request.args.get("hours", 24, type=int)
        hours = min(max(hours, 1), 168)  # Clamp between 1 hour and 7 days
        limit = request.args.get("limit", 500, type=int)
        limit = min(max(limit, 1), 2000)
        node_id_filter = request.args.get("node_id", None)

        conn = get_db_connection()
        cursor = conn.cursor()

        # Paxcounter app is portnum 34
        paxcounter_portnum = 34
        cutoff_time = time.time() - (hours * 3600)

        # Build query based on filters
        if node_id_filter:
            node_id_int = convert_node_id(node_id_filter)
            cursor.execute(
                """
                SELECT ph.id, ph.timestamp, ph.from_node_id, ph.gateway_id,
                       ph.rssi, ph.snr, ph.hop_limit, ph.raw_payload,
                       ni.long_name, ni.short_name
                FROM packet_history ph
                LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
                WHERE ph.portnum = ? AND ph.timestamp > ? AND ph.from_node_id = ?
                ORDER BY ph.timestamp DESC
                LIMIT ?
                """,
                (paxcounter_portnum, cutoff_time, node_id_int, limit),
            )
        else:
            cursor.execute(
                """
                SELECT ph.id, ph.timestamp, ph.from_node_id, ph.gateway_id,
                       ph.rssi, ph.snr, ph.hop_limit, ph.raw_payload,
                       ni.long_name, ni.short_name
                FROM packet_history ph
                LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
                WHERE ph.portnum = ? AND ph.timestamp > ?
                ORDER BY ph.timestamp DESC
                LIMIT ?
                """,
                (paxcounter_portnum, cutoff_time, limit),
            )

        rows = cursor.fetchall()

        # Collect unique node IDs to fetch their locations
        node_ids_in_readings = set()
        for row in rows:
            if row["from_node_id"]:
                node_ids_in_readings.add(row["from_node_id"])

        # Fetch locations for these nodes
        node_locations = {}
        if node_ids_in_readings:
            from ..database.repositories import LocationRepository

            try:
                locations = LocationRepository.get_node_locations(
                    {"node_ids": list(node_ids_in_readings)}
                )
                for loc in locations:
                    node_locations[loc["node_id"]] = {
                        "latitude": loc.get("latitude"),
                        "longitude": loc.get("longitude"),
                    }
            except Exception as loc_err:
                logger.warning(f"Failed to fetch locations: {loc_err}")

        conn.close()

        # Process readings
        readings = []
        nodes_with_readings = set()
        hourly_stats = {}  # {hour: {wifi_sum, ble_sum, count}}
        total_wifi = 0
        total_ble = 0

        for row in rows:
            packet_id = row["id"]
            timestamp = row["timestamp"]
            from_node_id = row["from_node_id"]
            gateway_id = row["gateway_id"]
            rssi = row["rssi"]
            snr = row["snr"]
            hop_limit = row["hop_limit"]
            raw_payload = row["raw_payload"]
            long_name = row["long_name"]
            short_name = row["short_name"]

            # Get location from separately fetched position data
            loc = node_locations.get(from_node_id, {})
            latitude = loc.get("latitude")
            longitude = loc.get("longitude")

            # Parse paxcounter payload (vendored decoder supports MAC/BSSID sightings)
            wifi_count = 0
            ble_count = 0
            uptime = 0
            sightings: list[dict] = []
            sighting_count = 0
            chunk_index = 0
            chunk_total = 0
            if raw_payload:
                try:
                    from ..utils.paxcount_decode import decode_paxcount_payload

                    decoded = decode_paxcount_payload(raw_payload)
                    if decoded:
                        wifi_count = decoded.get("wifi") or 0
                        ble_count = decoded.get("ble") or 0
                        uptime = decoded.get("uptime") or 0
                        sightings = decoded.get("sightings") or []
                        sighting_count = decoded.get("sighting_count") or 0
                        chunk_index = decoded.get("chunk_index") or 0
                        chunk_total = decoded.get("chunk_total") or 0
                except Exception:
                    pass

            node_id_hex = f"!{from_node_id:08x}" if from_node_id else None
            nodes_with_readings.add(from_node_id)
            total_wifi += wifi_count
            total_ble += ble_count

            # Track hourly stats for charts
            hour_key = datetime.fromtimestamp(timestamp, tz=UTC).strftime(
                "%Y-%m-%d %H:00"
            )
            if hour_key not in hourly_stats:
                hourly_stats[hour_key] = {"wifi_sum": 0, "ble_sum": 0, "count": 0}
            hourly_stats[hour_key]["wifi_sum"] += wifi_count
            hourly_stats[hour_key]["ble_sum"] += ble_count
            hourly_stats[hour_key]["count"] += 1

            ts_iso = datetime.fromtimestamp(timestamp, tz=UTC).isoformat()
            readings.append(
                {
                    "id": packet_id,
                    "timestamp": timestamp,
                    "timestamp_iso": ts_iso,
                    "from_node_id": from_node_id,
                    "from_node_hex": node_id_hex,
                    "node_name": long_name or short_name or node_id_hex or "Unknown",
                    "short_name": short_name,
                    "gateway_id": gateway_id,
                    "rssi": rssi,
                    "snr": snr,
                    "hop_limit": hop_limit,
                    "wifi": wifi_count,
                    "ble": ble_count,
                    "uptime": uptime,
                    "sightings": sightings,
                    "sighting_count": sighting_count,
                    "chunk_index": chunk_index,
                    "chunk_total": chunk_total,
                    "latitude": latitude,
                    "longitude": longitude,
                    "has_location": latitude is not None and longitude is not None,
                }
            )

        # Get unique paxcounter nodes with their info
        pax_nodes = []
        if nodes_with_readings:
            node_names = get_bulk_node_names(list(nodes_with_readings))
            for node_id in nodes_with_readings:
                node_hex = f"!{node_id:08x}" if node_id else None
                node_readings = [r for r in readings if r["from_node_id"] == node_id]
                reading_count = len(node_readings)
                avg_wifi = (
                    round(sum(r["wifi"] for r in node_readings) / reading_count)
                    if reading_count > 0
                    else 0
                )
                avg_ble = (
                    round(sum(r["ble"] for r in node_readings) / reading_count)
                    if reading_count > 0
                    else 0
                )
                pax_nodes.append(
                    {
                        "node_id": node_id,
                        "node_hex": node_hex,
                        "name": node_names.get(node_id, node_hex or "Unknown"),
                        "reading_count": reading_count,
                        "avg_wifi": avg_wifi,
                        "avg_ble": avg_ble,
                    }
                )
            pax_nodes.sort(key=lambda x: x["reading_count"], reverse=True)

        # Build hourly chart data with averages
        hourly_chart = [
            {
                "hour": k,
                "avg_wifi": round(v["wifi_sum"] / v["count"]) if v["count"] > 0 else 0,
                "avg_ble": round(v["ble_sum"] / v["count"]) if v["count"] > 0 else 0,
                "count": v["count"],
            }
            for k, v in sorted(hourly_stats.items())
        ]

        # Calculate overall averages
        total_readings = len(readings)
        avg_wifi = round(total_wifi / total_readings) if total_readings > 0 else 0
        avg_ble = round(total_ble / total_readings) if total_readings > 0 else 0

        from ..database.pax_profile_repository import PaxProfileRepository
        from ..utils.paxcount_decode import aggregate_mac_hits, build_id_directory

        mac_hits = aggregate_mac_hits(readings)
        profile_keys = []
        for h in mac_hits:
            if h.get("stable_id"):
                profile_keys.append(h["stable_id"])
            if h.get("mac"):
                profile_keys.append(h["mac"])
        profile_map = PaxProfileRepository.get_profiles_by_macs(profile_keys)
        for hit in mac_hits:
            sid = hit.get("stable_id") or hit.get("mac") or ""
            profile = profile_map.get(sid) or profile_map.get(hit.get("mac") or "")
            if profile:
                hit["nickname"] = profile.get("nickname")
                hit["notes"] = profile.get("notes")
                hit["has_profile"] = True
            else:
                hit["nickname"] = None
                hit["notes"] = None
                hit["has_profile"] = False

        # Also attach nicknames onto per-reading sightings for timeline chips.
        for reading in readings:
            for sighting in reading.get("sightings") or []:
                sid = sighting.get("stable_id") or sighting.get("mac") or ""
                profile = profile_map.get(sid) or profile_map.get(sighting.get("mac") or "")
                if profile:
                    sighting["nickname"] = profile.get("nickname")

        id_directory = build_id_directory(mac_hits, profile_map)

        return safe_jsonify(
            {
                "readings": readings,
                "total_readings": total_readings,
                "unique_nodes": len(nodes_with_readings),
                "pax_nodes": pax_nodes,
                "hourly_chart": hourly_chart,
                "hours_analyzed": hours,
                "avg_wifi": avg_wifi,
                "avg_ble": avg_ble,
                "mac_hits": mac_hits,
                "unique_macs": len(mac_hits),
                "id_directory": id_directory,
                "named_profiles": len(
                    [p for p in profile_map.values() if p.get("nickname")]
                ),
            }
        )

    except Exception as e:
        if "no such table" in str(e) or "no such column" in str(e):
            return safe_jsonify(
                {
                    "readings": [],
                    "total_readings": 0,
                    "unique_nodes": 0,
                    "pax_nodes": [],
                    "hourly_chart": [],
                    "hours_analyzed": 24,
                    "avg_wifi": 0,
                    "avg_ble": 0,
                    "mac_hits": [],
                    "unique_macs": 0,
                    "id_directory": [],
                    "named_profiles": 0,
                }
            )
        logger.error(f"Error in API paxcounter: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


@api_bp.route("/paxcounter/profiles", methods=["GET"])
def api_paxcounter_profiles_list():
    """
    List PAX ID profiles (nicknamed addresses), optionally filtered by search.

    Query params:
        q: search nickname / mac / notes
    """
    try:
        from ..database.pax_profile_repository import PaxProfileRepository

        q = request.args.get("q")
        profiles = PaxProfileRepository.list_profiles(q=q)
        return safe_jsonify({"profiles": profiles, "total": len(profiles)})
    except Exception as e:
        logger.error(f"Error listing pax profiles: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


def _collect_pax_profile_sightings(
    normalized: str,
    *,
    hours: int,
    limit: int,
) -> tuple[list[dict], list[dict]]:
    """Scan recent PAXCOUNTER packets for sightings matching ``normalized``.

    Returns ``(readings, samples)`` where readings group sightings by packet
    and samples are flat per-sighting rows for history charts.
    """
    from ..utils.paxcount_decode import (
        decode_paxcount_payload,
        sighting_matches_profile,
    )

    conn = get_db_connection()
    cursor = conn.cursor()
    cutoff_time = time.time() - (hours * 3600)
    cursor.execute(
        """
        SELECT id, timestamp, from_node_id, raw_payload
        FROM packet_history
        WHERE portnum = 34 AND timestamp > ?
        ORDER BY timestamp DESC
        LIMIT ?
        """,
        (cutoff_time, limit),
    )
    rows = cursor.fetchall()
    conn.close()

    readings: list[dict] = []
    samples: list[dict] = []
    for row in rows:
        decoded = decode_paxcount_payload(row["raw_payload"]) if row["raw_payload"] else None
        if not decoded:
            continue
        sightings = [
            s for s in (decoded.get("sightings") or []) if sighting_matches_profile(s, normalized)
        ]
        if not sightings:
            continue
        from_node_id = row["from_node_id"]
        from_node_hex = f"!{from_node_id:08x}" if from_node_id else None
        readings.append(
            {
                "timestamp": row["timestamp"],
                "from_node_id": from_node_id,
                "from_node_hex": from_node_hex,
                "sightings": sightings,
            }
        )
        for s in sightings:
            samples.append(
                {
                    "timestamp": row["timestamp"],
                    "rssi": s.get("rssi"),
                    "kind": s.get("kind"),
                    "mac": s.get("mac"),
                    "fingerprint": s.get("fingerprint"),
                    "stable_id": s.get("stable_id"),
                    "distance_m": s.get("distance_m"),
                    "distance_band": s.get("distance_band"),
                    "distance_label": s.get("distance_label"),
                    "from_node_id": from_node_id,
                    "from_node_hex": from_node_hex,
                    "packet_id": row["id"],
                }
            )
    return readings, samples


@api_bp.route("/paxcounter/profiles/<path:mac>/history", methods=["GET"])
def api_paxcounter_profile_history(mac: str):
    """
    RSSI samples and presence buckets over time for one PAX ID.

    Query params:
        hours: lookback window (1–168, default 24)
        limit: max PAXCOUNTER packets to scan (1–5000, default 2000)
        bucket_minutes: presence bucket size (1–60, default 15)
    """
    try:
        from ..database.pax_profile_repository import PaxProfileRepository
        from ..utils.paxcount_decode import build_sighting_history, normalize_profile_id

        normalized = normalize_profile_id(mac)
        if not normalized:
            return jsonify({"error": "Invalid MAC / ID"}), 400

        hours = request.args.get("hours", 24, type=int)
        hours = min(max(hours, 1), 168)
        limit = request.args.get("limit", 2000, type=int)
        limit = min(max(limit, 1), 5000)
        bucket_minutes = request.args.get("bucket_minutes", 15, type=int)
        bucket_minutes = min(max(bucket_minutes, 1), 60)

        profile = PaxProfileRepository.get_profile(normalized)
        _readings, samples = _collect_pax_profile_sightings(
            normalized, hours=hours, limit=limit
        )
        history = build_sighting_history(
            samples,
            hours=hours,
            bucket_minutes=bucket_minutes,
        )

        return safe_jsonify(
            {
                "id": normalized,
                "profile": profile,
                "hours_analyzed": hours,
                "bucket_minutes": bucket_minutes,
                "samples": history["samples"],
                "presence": history["presence"],
                "summary": history["summary"],
            }
        )
    except Exception as e:
        logger.error(f"Error getting pax profile history: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


@api_bp.route("/paxcounter/profiles/<path:mac>", methods=["GET"])
def api_paxcounter_profile_get(mac: str):
    """Get one profile plus live sighting stats for the given ID."""
    try:
        from ..database.pax_profile_repository import PaxProfileRepository
        from ..utils.paxcount_decode import (
            aggregate_mac_hits,
            build_id_directory,
            normalize_profile_id,
        )

        normalized = normalize_profile_id(mac)
        if not normalized:
            return jsonify({"error": "Invalid MAC / ID"}), 400

        hours = request.args.get("hours", 168, type=int)
        hours = min(max(hours, 1), 168)
        limit = request.args.get("limit", 2000, type=int)
        limit = min(max(limit, 1), 5000)

        profile = PaxProfileRepository.get_profile(normalized)
        readings, _samples = _collect_pax_profile_sightings(
            normalized, hours=hours, limit=limit
        )

        mac_hits = aggregate_mac_hits(readings, limit=50)
        directory = build_id_directory(
            mac_hits,
            {normalized: profile} if profile else {},
        )
        stats = directory[0] if directory else {
            "id": normalized,
            "mac": normalized,
            "hits": 0,
            "kinds": [],
            "kind_hits": {},
            "best_rssi": None,
            "first_seen": None,
            "last_seen": None,
            "node_count": 0,
            "nickname": profile.get("nickname") if profile else None,
            "notes": profile.get("notes") if profile else None,
            "has_profile": profile is not None,
        }

        return safe_jsonify(
            {
                "profile": profile,
                "stats": stats,
                "hours_analyzed": hours,
                "matching_readings": len(readings),
            }
        )
    except Exception as e:
        logger.error(f"Error getting pax profile: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


@api_bp.route("/paxcounter/profiles/<path:mac>", methods=["PUT"])
def api_paxcounter_profile_upsert(mac: str):
    """Create or update nickname/notes for a PAX ID."""
    try:
        from ..database.pax_profile_repository import PaxProfileRepository
        from ..utils.paxcount_decode import normalize_profile_id

        normalized = normalize_profile_id(mac)
        if not normalized:
            return jsonify({"error": "Invalid MAC / ID"}), 400

        data = request.get_json(silent=True) or {}
        result = PaxProfileRepository.upsert_profile(
            normalized,
            nickname=data.get("nickname"),
            notes=data.get("notes"),
        )
        if not result.get("success"):
            return jsonify({"error": result.get("error", "Failed to save")}), 400
        return safe_jsonify(result)
    except Exception as e:
        logger.error(f"Error upserting pax profile: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


@api_bp.route("/paxcounter/profiles/<path:mac>", methods=["DELETE"])
def api_paxcounter_profile_delete(mac: str):
    """Delete a PAX ID profile (nickname/notes)."""
    try:
        from ..database.pax_profile_repository import PaxProfileRepository
        from ..utils.paxcount_decode import normalize_profile_id

        normalized = normalize_profile_id(mac)
        if not normalized:
            return jsonify({"error": "Invalid MAC / ID"}), 400

        deleted = PaxProfileRepository.delete_profile(normalized)
        return safe_jsonify({"success": True, "deleted": deleted, "mac": normalized})
    except Exception as e:
        logger.error(f"Error deleting pax profile: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


@api_bp.route("/sensors")
@cache_response(ttl_seconds=10)
def api_sensors():
    """
    Get sensor readings from multiple sensor types.

    Query parameters:
        hours: Number of hours to look back (default: 24, max: 168)
        limit: Maximum number of readings to return (default: 500)
        sensor_type: Filter by type: detection, environment, air_quality, power, or all
        node_id: Filter by specific node ID (optional)

    Returns:
        JSON with sensor readings and summary statistics
    """
    try:
        hours = request.args.get("hours", 24, type=int)
        hours = min(max(hours, 1), 168)
        limit = request.args.get("limit", 500, type=int)
        limit = min(max(limit, 1), 2000)
        sensor_type = request.args.get("sensor_type", "all")
        node_id_filter = request.args.get("node_id", None)

        conn = get_db_connection()
        cursor = conn.cursor()
        cutoff_time = time.time() - (hours * 3600)

        # Define portnums for different sensor types
        # Detection: 10, Telemetry: 67 (contains environment, air_quality, power)
        portnums = []
        if sensor_type == "all":
            portnums = [10, 67]  # Detection + Telemetry
        elif sensor_type == "detection":
            portnums = [10]
        else:
            portnums = [67]  # Environment, air_quality, power are in telemetry

        placeholders = ",".join(["?"] * len(portnums))
        params = portnums + [cutoff_time]

        # Build query
        query = f"""
            SELECT ph.id, ph.timestamp, ph.from_node_id, ph.gateway_id,
                   ph.rssi, ph.snr, ph.hop_limit, ph.raw_payload, ph.portnum,
                   ni.long_name, ni.short_name
            FROM packet_history ph
            LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
            WHERE ph.portnum IN ({placeholders}) AND ph.timestamp > ?
        """

        if node_id_filter:
            node_id_int = convert_node_id(node_id_filter)
            query += " AND ph.from_node_id = ?"
            params.append(node_id_int)

        # Fetch extra when detections are included so trip+cleared pairs survive LIMIT.
        fetch_limit = min(limit * 2, 2000) if 10 in portnums else limit
        query += " ORDER BY ph.timestamp DESC LIMIT ?"
        params.append(fetch_limit)

        cursor.execute(query, params)
        rows = cursor.fetchall()

        # Collect unique node IDs to fetch their locations
        node_ids_in_readings = set()
        for row in rows:
            if row["from_node_id"]:
                node_ids_in_readings.add(row["from_node_id"])

        # Fetch locations
        node_locations = {}
        if node_ids_in_readings:
            from ..database.repositories import LocationRepository

            try:
                locations = LocationRepository.get_node_locations(
                    {"node_ids": list(node_ids_in_readings)}
                )
                for loc in locations:
                    node_locations[loc["node_id"]] = {
                        "latitude": loc.get("latitude"),
                        "longitude": loc.get("longitude"),
                    }
            except Exception as loc_err:
                logger.warning(f"Failed to fetch locations: {loc_err}")

        conn.close()

        # Process readings
        readings = []

        for row in rows:
            from_node_id = row["from_node_id"]
            timestamp = row["timestamp"]
            portnum = row["portnum"]
            raw_payload = row["raw_payload"]

            # Determine sensor type and parse data
            reading_type = None
            data = {}

            if portnum == 10:  # Detection sensor
                reading_type = "detection"
                parsed = parse_detection_payload(raw_payload)
                if parsed["sensor_name"] or parsed["raw_text"]:
                    data["detection_name"] = parsed["sensor_name"] or parsed["raw_text"]
                    data["detection_text"] = parsed["raw_text"]
                    data["event_kind"] = parsed["event_kind"]
                    data["dwell_ms"] = parsed["dwell_ms"]
                    data["burst_ms"] = parsed["burst_ms"]
                    data["active_ms"] = parsed["active_ms"]
                    data["state"] = parsed["state"]

            elif portnum == 67:  # Telemetry
                if raw_payload:
                    try:
                        from meshtastic import telemetry_pb2

                        telemetry = telemetry_pb2.Telemetry()
                        telemetry.ParseFromString(raw_payload)

                        # Check which metrics are present
                        if telemetry.HasField("environment_metrics"):
                            env = telemetry.environment_metrics
                            reading_type = "environment"
                            if env.temperature:
                                data["temperature"] = env.temperature
                            if env.relative_humidity:
                                data["relative_humidity"] = env.relative_humidity
                            if env.barometric_pressure:
                                data["barometric_pressure"] = env.barometric_pressure
                            if env.gas_resistance:
                                data["gas_resistance"] = env.gas_resistance
                            if env.iaq:
                                data["iaq"] = env.iaq
                            if env.lux:
                                data["lux"] = env.lux
                            if env.wind_speed:
                                data["wind_speed"] = env.wind_speed
                            if env.wind_direction:
                                data["wind_direction"] = env.wind_direction
                            if env.radiation:
                                data["radiation"] = env.radiation

                        elif telemetry.HasField("air_quality_metrics"):
                            aq = telemetry.air_quality_metrics
                            reading_type = "air_quality"
                            if aq.pm10_standard:
                                data["pm10_standard"] = aq.pm10_standard
                            if aq.pm25_standard:
                                data["pm25_standard"] = aq.pm25_standard
                            if aq.pm100_standard:
                                data["pm100_standard"] = aq.pm100_standard
                            if aq.co2:
                                data["co2"] = aq.co2

                        elif telemetry.HasField("power_metrics"):
                            pwr = telemetry.power_metrics
                            reading_type = "power"
                            if pwr.ch1_voltage:
                                data["voltage"] = pwr.ch1_voltage
                            if pwr.ch1_current:
                                data["current"] = pwr.ch1_current

                    except Exception:
                        continue

            # Skip if no valid type or filtered out
            if not reading_type:
                continue
            if sensor_type != "all" and reading_type != sensor_type:
                continue

            # Get location
            loc = node_locations.get(from_node_id, {})
            latitude = loc.get("latitude")
            longitude = loc.get("longitude")

            node_id_hex = f"!{from_node_id:08x}" if from_node_id else None

            long_name = row["long_name"]
            short_name = row["short_name"]
            if not (short_name and str(short_name).strip()) and from_node_id:
                short_name = f"{int(from_node_id):08x}"[-4:]

            readings.append(
                {
                    "id": row["id"],
                    "timestamp": timestamp,
                    "from_node_id": from_node_id,
                    "from_node_hex": node_id_hex,
                    "node_name": long_name or short_name or node_id_hex or "Unknown",
                    "long_name": long_name,
                    "short_name": short_name,
                    "gateway_id": row["gateway_id"],
                    "rssi": row["rssi"],
                    "snr": row["snr"],
                    "sensor_type": reading_type,
                    "data": data,
                    "latitude": latitude,
                    "longitude": longitude,
                    "has_location": latitude is not None and longitude is not None,
                }
            )

        # Coalesce firmware trip+cleared detection pairs into one reading.
        readings = join_detection_readings(readings)[:limit]

        # Summaries after join (detection totals drop when pairs merge).
        type_counts = {"detection": 0, "environment": 0, "air_quality": 0, "power": 0}
        hourly_stats = {}
        node_stats = {}
        for reading in readings:
            reading_type = reading.get("sensor_type")
            if not reading_type:
                continue
            type_counts[reading_type] = type_counts.get(reading_type, 0) + 1
            ts = reading.get("timestamp")
            if ts is not None:
                hour_key = datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%d %H:00")
                if hour_key not in hourly_stats:
                    hourly_stats[hour_key] = {
                        "detection": 0,
                        "environment": 0,
                        "air_quality": 0,
                        "power": 0,
                        "count": 0,
                    }
                # Heartbeat state packets are not detection episodes.
                data = reading.get("data") or {}
                if not (
                    reading_type == "detection" and data.get("event_kind") == "state"
                ):
                    hourly_stats[hour_key][reading_type] += 1
                    hourly_stats[hour_key]["count"] += 1
            from_node_id = reading.get("from_node_id")
            if from_node_id is None:
                continue
            if from_node_id not in node_stats:
                node_stats[from_node_id] = {
                    "node_id": from_node_id,
                    "node_hex": reading.get("from_node_hex"),
                    "name": reading.get("long_name")
                    or reading.get("short_name")
                    or reading.get("from_node_hex"),
                    "long_name": reading.get("long_name"),
                    "short_name": reading.get("short_name"),
                    "sensor_types": set(),
                    "reading_count": 0,
                }
            node_stats[from_node_id]["sensor_types"].add(reading_type)
            node_stats[from_node_id]["reading_count"] += 1

        # Build sensor nodes list
        sensor_nodes = []
        for _node_id, stats in node_stats.items():
            short_name = stats.get("short_name")
            if not (short_name and str(short_name).strip()) and stats["node_id"]:
                short_name = f"{int(stats['node_id']):08x}"[-4:]
            sensor_nodes.append(
                {
                    "node_id": stats["node_id"],
                    "node_hex": stats["node_hex"],
                    "name": stats["long_name"] or short_name or stats["name"],
                    "long_name": stats.get("long_name"),
                    "short_name": short_name,
                    "sensor_types": list(stats["sensor_types"]),
                    "reading_count": stats["reading_count"],
                }
            )
        sensor_nodes.sort(key=lambda x: x["reading_count"], reverse=True)

        # Build hourly chart
        hourly_chart = [
            {
                "hour": k,
                "detection": v["detection"],
                "environment": v["environment"],
                "air_quality": v["air_quality"],
                "power": v["power"],
                "count": v["count"],
            }
            for k, v in sorted(hourly_stats.items())
        ]

        return safe_jsonify(
            {
                "readings": readings,
                "total_readings": len(readings),
                "unique_nodes": len(node_stats),
                "type_counts": type_counts,
                "sensor_nodes": sensor_nodes,
                "hourly_chart": hourly_chart,
                "hours_analyzed": hours,
            }
        )

    except Exception as e:
        if "no such table" in str(e) or "no such column" in str(e):
            return safe_jsonify(
                {
                    "readings": [],
                    "total_readings": 0,
                    "unique_nodes": 0,
                    "type_counts": {},
                    "sensor_nodes": [],
                    "hourly_chart": [],
                    "hours_analyzed": 24,
                }
            )
        logger.error(f"Error in API sensors: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


def safe_jsonify(data, *args, **kwargs):
    """
    A drop-in replacement for Flask's jsonify() that sanitizes NaN/Inf values.

    This prevents JSON parsing errors in browsers by converting special IEEE-754
    float values to null before Flask processes the response.
    """
    try:
        sanitized_data = sanitize_floats(data)
        return jsonify(sanitized_data, *args, **kwargs)
    except Exception as err:
        logger.debug(f"JSON sanitation failed, using original data: {err}")
        return jsonify(data, *args, **kwargs)


def register_api_routes(app):
    """Register API routes with the Flask app."""
    app.register_blueprint(api_bp)
