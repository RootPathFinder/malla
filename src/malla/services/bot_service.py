"""
Bot Service - Mesh bot that responds to commands on the LongFast channel.

This module provides a bot that listens for commands (e.g., !ping, !traceroute, !status)
on the LongFast channel and automatically responds. It integrates with the job queue
to ensure responses don't interfere with active admin operations.
"""

import logging
import queue
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from pubsub import pub

from ..config import get_config
from ..database.job_repository import JobRepository, JobStatus

logger = logging.getLogger(__name__)

# meshbridge formats: "[MC] alice: !ping" / "[MT] ABCD: hello"
_BRIDGE_ENVELOPE_RE = re.compile(
    r"^\[(?P<tag>MC|MT)\]\s+(?P<sender>[^:]+):\s*(?P<body>.*)$",
    re.IGNORECASE | re.DOTALL,
)


class BotMessagePriority(Enum):
    """Priority levels for bot messages."""

    HIGH = 1  # Immediate responses (ping)
    NORMAL = 2  # Standard responses
    LOW = 3  # Non-urgent responses


@dataclass
class BotMessage:
    """A message queued for sending by the bot."""

    text: str
    destination: int  # Node ID to send to (0xFFFFFFFF for broadcast)
    channel_index: int = 0  # Channel to send on (0 = primary, 1 = secondary, etc.)
    priority: BotMessagePriority = BotMessagePriority.NORMAL
    created_at: float = field(default_factory=time.time)
    reply_to_node: int | None = None  # Original sender to mention
    max_age: float = 300.0  # Max age in seconds before message is discarded

    def __lt__(self, other: "BotMessage") -> bool:
        """Compare by priority for queue ordering."""
        if self.priority.value != other.priority.value:
            return self.priority.value < other.priority.value
        return self.created_at < other.created_at


@dataclass
class CommandContext:
    """Context provided to command handlers."""

    command: str
    args: list[str]
    raw_message: str
    sender_id: int
    sender_name: str | None
    channel_index: int
    channel_name: str
    received_at: float
    packet: dict[str, Any]
    is_dm: bool = False  # True if this was a direct message to the bot


# Type alias for command handlers
CommandHandler = Callable[[CommandContext], str | None]


class BotService:
    """
    Mesh bot service that responds to commands on configured channels.

    Features:
    - Listens for !commands in text messages
    - Queues responses to avoid interfering with admin operations
    - Waits for active jobs to complete before sending
    - Configurable command prefix and channels
    """

    _instance: "BotService | None" = None
    _lock = threading.Lock()

    def __new__(cls) -> "BotService":
        """Singleton pattern for bot service."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self) -> None:
        """Initialize the bot service."""
        if self._initialized:
            return

        self._initialized = True
        self._config = get_config()
        self._running = False
        self._enabled = False

        # Message queue (priority queue) - tuple of (priority_value, counter, message)
        self._message_queue: queue.PriorityQueue[tuple[int, int, BotMessage]] = (
            queue.PriorityQueue()
        )
        self._queue_counter = 0  # For stable sorting

        # Worker thread
        self._worker_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

        # Command handlers
        self._commands: dict[str, CommandHandler] = {}
        self._command_descriptions: dict[str, str] = {}  # Store descriptions separately
        # Keep LongFast quieter by default; ops can re-enable in Mesh Bot UI
        self._disabled_commands: set[str] = {"uptime", "time"}
        self._command_prefix = "!"
        self._starter_commands = ("net", "mystats", "find")

        # Activity log (circular buffer)
        self._activity_log: list[dict[str, Any]] = []
        self._activity_log_max_size = 100  # Keep last 100 entries
        self._activity_lock = threading.Lock()

        # Pending traceroutes: maps dest_node_id -> (requester_id, dest_name, channel_index, timestamp)
        self._pending_traceroutes: dict[int, tuple[int, str | None, int, float]] = {}
        self._traceroute_lock = threading.Lock()
        self._traceroute_unk_snr = (
            -128
        )  # Meshtastic unknown SNR marker (raw protobuf value)
        self._traceroute_timeout = 60.0  # Seconds to wait for traceroute response

        # Traceroute rate limiting (hardware firmware limit)
        self._traceroute_min_interval = 30.0  # Seconds between traceroutes
        self._traceroute_max_per_window = 3  # Max traceroutes per window
        self._traceroute_window_seconds = 300.0  # 5 minute window
        self._traceroute_history: list[float] = []  # Timestamps of sent traceroutes
        self._last_traceroute_time = 0.0
        # Queued traceroute requests:
        # (dest_id, dest_name, channel_index, request_time, requester_id)
        self._queued_traceroutes: list[tuple[int, str | None, int, float, int]] = []
        # Track last cooldown reminder time to avoid spamming
        self._last_cooldown_reminder_time = 0.0
        self._cooldown_reminder_interval = 30.0  # Only remind once per 30 seconds

        # Statistics
        self._stats = {
            "commands_received": 0,
            "commands_processed": 0,
            "commands_ignored": 0,
            "messages_sent": 0,
            "messages_failed": 0,
            "errors": 0,
        }
        self._start_time: float | None = None

        # Configuration
        self._listen_channels: set[str] = {"LongFast"}  # Channel names to listen on
        self._respond_channel_index = (
            1  # Channel index to respond on (1 = LongFast typically)
        )
        self._wait_for_jobs = True  # Wait for admin jobs before responding
        self._min_send_interval = 2.0  # Minimum seconds between sends
        self._last_send_time = 0.0

        # Channel directory broadcast scheduling
        self._broadcast_thread: threading.Thread | None = None
        self._channel_broadcast_enabled = True
        self._broadcast_interval_hours: float = 12  # Broadcast every 12 hours
        self._last_broadcast_time: float = 0.0

        # Daily mesh network digest
        self._daily_digest_enabled = True
        # Hours (0-23) in _daily_digest_timezone; comma-separated in the UI.
        self._daily_digest_hours: list[int] = [8]
        # Digests were previously scheduled with time.localtime() (= UTC on
        # most hosts). Keep UTC as the default, but make timezone explicit.
        self._daily_digest_timezone = "UTC"
        self._daily_digest_timezones = (
            "UTC",
            "America/New_York",
            "America/Chicago",
            "America/Denver",
            "America/Los_Angeles",
            "America/Phoenix",
            "America/Anchorage",
            "Pacific/Honolulu",
            "Europe/London",
            "Europe/Berlin",
            "Australia/Sydney",
        )
        # Slots already sent today: "YYYY-MM-DD:HH"
        self._daily_digest_sent_slots: set[str] = set()
        self._last_digest_text: str | None = None

        # Periodic NWS severe-weather alerts (US ZIP → api.weather.gov)
        self._nws_alert_enabled = False
        self._nws_alert_zip = ""
        self._nws_alert_interval_minutes = 30  # poll cadence when enabled
        self._last_nws_alert_check: float = 0.0
        self._nws_known_alert_ids: set[str] = set()
        # After enable/restart, first successful poll baselines IDs (no flood).
        self._nws_alert_ids_seeded = False

        # Daily weather forecast broadcast (Open-Meteo daily → 1–2 LoRa msgs)
        self._daily_wx_enabled = False
        self._daily_wx_hours: list[int] = [7]
        self._daily_wx_timezone = "UTC"
        self._daily_wx_zip = ""
        self._daily_wx_sent_slots: set[str] = set()
        self._daily_wx_days = 3  # today + next 2 days

        # Traceroute reply style: names (default) | longnames | chain | hops
        self._traceroute_format = "names"
        self._traceroute_formats = ("names", "longnames", "chain", "hops")

        # Welcome newly discovered nodes (rate-limited)
        self._welcome_new_nodes_enabled = True
        self._welcomed_node_ids: set[int] = set()
        self._last_welcome_check = (
            time.time()
        )  # ignore nodes first_seen before bot start
        self._last_welcome_broadcast_time = 0.0
        self._welcome_min_interval = 300.0  # seconds between welcome broadcasts
        self._welcome_lookback_seconds = 900.0  # only consider recent first_seen

        # Only report routers offline within this window (skip long-dead nodes)
        self._digest_offline_max_hours = 24.0
        self._digest_offline_min_hours = 1.0
        self._digest_lowbat_hours = 24.0
        self._digest_lowbat_threshold = 20.0
        self._digest_router_roles = {
            "ROUTER",
            "ROUTER_CLIENT",
            "ROUTER_LATE",
            "REPEATER",
        }

        # Register built-in commands
        self._register_builtin_commands()

        # Overlay persisted settings (survives restart) and seed timestamps
        # so a reboot does not immediately rebroadcast digest/directory.
        self._load_persisted_settings()

        logger.info("BotService initialized")

    def _persisted_settings_snapshot(self) -> dict[str, Any]:
        """Build the settings dict that should survive restarts."""
        return {
            "command_prefix": self._command_prefix,
            "listen_channels": sorted(self._listen_channels),
            "respond_channel_index": self._respond_channel_index,
            "wait_for_jobs": self._wait_for_jobs,
            "min_send_interval": self._min_send_interval,
            "daily_digest_enabled": self._daily_digest_enabled,
            "daily_digest_hours": list(self._daily_digest_hours),
            "daily_digest_timezone": self._daily_digest_timezone,
            "channel_broadcast_enabled": self._channel_broadcast_enabled,
            "broadcast_interval_hours": self._broadcast_interval_hours,
            "traceroute_format": self._traceroute_format,
            "welcome_new_nodes_enabled": self._welcome_new_nodes_enabled,
            "nws_alert_enabled": self._nws_alert_enabled,
            "nws_alert_zip": self._nws_alert_zip,
            "nws_alert_interval_minutes": self._nws_alert_interval_minutes,
            "daily_wx_enabled": self._daily_wx_enabled,
            "daily_wx_hours": list(self._daily_wx_hours),
            "daily_wx_timezone": self._daily_wx_timezone,
            "daily_wx_zip": self._daily_wx_zip,
            "disabled_commands": sorted(self._disabled_commands),
            "last_broadcast_time": self._last_broadcast_time,
            "daily_digest_sent_slots": sorted(self._daily_digest_sent_slots),
            "daily_wx_sent_slots": sorted(self._daily_wx_sent_slots),
            "last_nws_alert_check": self._last_nws_alert_check,
            "nws_known_alert_ids": sorted(self._nws_known_alert_ids),
        }

    def _save_persisted_settings(self) -> None:
        """Persist current bot settings to SQLite."""
        try:
            from ..database.bot_settings_repository import BotSettingsRepository

            BotSettingsRepository.set_many(self._persisted_settings_snapshot())
        except Exception as e:
            logger.error("Failed to persist bot settings: %s", e, exc_info=True)

    def _persist_setting(self, key: str, value: Any) -> None:
        """Persist a single bot setting key."""
        try:
            from ..database.bot_settings_repository import BotSettingsRepository

            BotSettingsRepository.set(key, value)
        except Exception as e:
            logger.error("Failed to persist bot setting %s: %s", key, e, exc_info=True)

    def _load_persisted_settings(self) -> None:
        """Load bot settings from SQLite, seeding anti-spam timestamps if needed."""
        try:
            from ..database.bot_settings_repository import BotSettingsRepository

            stored = BotSettingsRepository.get_all()
        except Exception as e:
            logger.error("Failed to load bot settings: %s", e, exc_info=True)
            stored = {}

        if "command_prefix" in stored and isinstance(stored["command_prefix"], str):
            prefix = stored["command_prefix"].strip()
            if prefix and len(prefix) <= 3:
                self._command_prefix = prefix

        if "listen_channels" in stored and isinstance(stored["listen_channels"], list):
            self._listen_channels = {
                str(ch) for ch in stored["listen_channels"] if str(ch).strip()
            }

        if "respond_channel_index" in stored:
            try:
                self._respond_channel_index = int(stored["respond_channel_index"])
            except (TypeError, ValueError):
                pass

        if "wait_for_jobs" in stored:
            self._wait_for_jobs = bool(stored["wait_for_jobs"])

        if "min_send_interval" in stored:
            try:
                interval = float(stored["min_send_interval"])
                if 0.5 <= interval <= 60:
                    self._min_send_interval = interval
            except (TypeError, ValueError):
                pass

        if "daily_digest_enabled" in stored:
            self._daily_digest_enabled = bool(stored["daily_digest_enabled"])

        loaded_digest_hours = self._coerce_hours(
            stored.get("daily_digest_hours"),
            fallback=stored.get("daily_digest_hour"),
            default=[8],
        )
        if loaded_digest_hours:
            self._daily_digest_hours = loaded_digest_hours

        if "daily_digest_timezone" in stored and stored["daily_digest_timezone"]:
            tz_name = str(stored["daily_digest_timezone"]).strip()
            if self._is_valid_digest_timezone(tz_name):
                self._daily_digest_timezone = tz_name

        if "channel_broadcast_enabled" in stored:
            self._channel_broadcast_enabled = bool(stored["channel_broadcast_enabled"])

        if "broadcast_interval_hours" in stored:
            try:
                hours = float(stored["broadcast_interval_hours"])
                if 1 <= hours <= 168:
                    self._broadcast_interval_hours = hours
            except (TypeError, ValueError):
                pass

        if "traceroute_format" in stored:
            fmt = str(stored["traceroute_format"]).strip().lower()
            if fmt in self._traceroute_formats:
                self._traceroute_format = fmt

        if "welcome_new_nodes_enabled" in stored:
            self._welcome_new_nodes_enabled = bool(stored["welcome_new_nodes_enabled"])

        if "nws_alert_enabled" in stored:
            self._nws_alert_enabled = bool(stored["nws_alert_enabled"])

        if "nws_alert_zip" in stored and stored["nws_alert_zip"] is not None:
            self._nws_alert_zip = self._normalize_nws_zip(str(stored["nws_alert_zip"]))

        if "nws_alert_interval_minutes" in stored:
            try:
                minutes = int(stored["nws_alert_interval_minutes"])
                if 5 <= minutes <= 360:
                    self._nws_alert_interval_minutes = minutes
            except (TypeError, ValueError):
                pass

        if "daily_wx_enabled" in stored:
            self._daily_wx_enabled = bool(stored["daily_wx_enabled"])

        loaded_wx_hours = self._coerce_hours(
            stored.get("daily_wx_hours"),
            fallback=stored.get("daily_wx_hour"),
            default=[7],
        )
        if loaded_wx_hours:
            self._daily_wx_hours = loaded_wx_hours

        if "daily_wx_timezone" in stored and stored["daily_wx_timezone"]:
            tz_name = str(stored["daily_wx_timezone"]).strip()
            if self._is_valid_digest_timezone(tz_name):
                self._daily_wx_timezone = tz_name

        if "daily_wx_zip" in stored and stored["daily_wx_zip"] is not None:
            self._daily_wx_zip = self._normalize_nws_zip(str(stored["daily_wx_zip"]))

        if "disabled_commands" in stored and isinstance(
            stored["disabled_commands"], list
        ):
            self._disabled_commands = {
                str(cmd).lower() for cmd in stored["disabled_commands"] if cmd
            }

        # Timestamps: restore when present; otherwise seed to avoid restart spam.
        seed_updates: dict[str, Any] = {}
        if "last_broadcast_time" in stored:
            try:
                self._last_broadcast_time = float(stored["last_broadcast_time"])
            except (TypeError, ValueError):
                self._last_broadcast_time = time.time()
                seed_updates["last_broadcast_time"] = self._last_broadcast_time
        else:
            # Fresh install / first boot after this feature: wait a full interval.
            self._last_broadcast_time = time.time()
            seed_updates["last_broadcast_time"] = self._last_broadcast_time

        digest_now = self._digest_now()
        digest_today = digest_now.strftime("%Y-%m-%d")
        if "daily_digest_sent_slots" in stored and isinstance(
            stored["daily_digest_sent_slots"], list
        ):
            self._daily_digest_sent_slots = {
                str(s) for s in stored["daily_digest_sent_slots"] if s
            }
        elif "last_daily_digest_date" in stored and stored["last_daily_digest_date"]:
            # Migrate legacy once-per-day marker into per-hour slots.
            legacy_date = str(stored["last_daily_digest_date"])
            self._daily_digest_sent_slots = {
                f"{legacy_date}:{h:02d}" for h in self._daily_digest_hours
            }
            seed_updates["daily_digest_sent_slots"] = sorted(
                self._daily_digest_sent_slots
            )
        else:
            # Mark already-due hours as sent so a restart does not dump notices.
            self._daily_digest_sent_slots = {
                f"{digest_today}:{h:02d}"
                for h in self._daily_digest_hours
                if h <= digest_now.hour
            }
            if self._daily_digest_sent_slots:
                seed_updates["daily_digest_sent_slots"] = sorted(
                    self._daily_digest_sent_slots
                )

        wx_now = self._daily_wx_now()
        wx_today = wx_now.strftime("%Y-%m-%d")
        if "daily_wx_sent_slots" in stored and isinstance(
            stored["daily_wx_sent_slots"], list
        ):
            self._daily_wx_sent_slots = {
                str(s) for s in stored["daily_wx_sent_slots"] if s
            }
        elif "last_daily_wx_date" in stored and stored["last_daily_wx_date"]:
            legacy_date = str(stored["last_daily_wx_date"])
            self._daily_wx_sent_slots = {
                f"{legacy_date}:{h:02d}" for h in self._daily_wx_hours
            }
            seed_updates["daily_wx_sent_slots"] = sorted(self._daily_wx_sent_slots)
        else:
            self._daily_wx_sent_slots = {
                f"{wx_today}:{h:02d}"
                for h in self._daily_wx_hours
                if h <= wx_now.hour
            }
            if self._daily_wx_sent_slots:
                seed_updates["daily_wx_sent_slots"] = sorted(self._daily_wx_sent_slots)

        if "last_nws_alert_check" in stored:
            try:
                self._last_nws_alert_check = float(stored["last_nws_alert_check"])
            except (TypeError, ValueError):
                self._last_nws_alert_check = time.time()
                seed_updates["last_nws_alert_check"] = self._last_nws_alert_check
        else:
            # Don't immediately hit NWS on first boot after deploy.
            self._last_nws_alert_check = time.time()
            seed_updates["last_nws_alert_check"] = self._last_nws_alert_check

        if "nws_known_alert_ids" in stored and isinstance(
            stored["nws_known_alert_ids"], list
        ):
            self._nws_known_alert_ids = {
                str(aid) for aid in stored["nws_known_alert_ids"] if aid
            }
            self._nws_alert_ids_seeded = True
        else:
            self._nws_known_alert_ids = set()
            self._nws_alert_ids_seeded = False

        if seed_updates:
            try:
                from ..database.bot_settings_repository import BotSettingsRepository

                BotSettingsRepository.set_many(seed_updates)
            except Exception as e:
                logger.debug("Could not seed bot timestamp settings: %s", e)

    def _register_builtin_commands(self) -> None:
        """Register the built-in command handlers."""
        self.register_command(
            "ping",
            self._cmd_ping,
            "Check reachability; replies with hops/SNR/RSSI",
        )
        self.register_command("status", self._cmd_status, "Get mesh status summary")
        self.register_command("net", self._cmd_net, "Daily mesh network update")
        self.register_command(
            "fcst", self._cmd_fcst, "Daily weather forecast (!fcst [zip])"
        )
        self.register_command(
            "traceroute",
            self._cmd_traceroute,
            "Traceroute to you or !traceroute <short>",
        )
        self.register_command("help", self._cmd_help, "Show available commands")
        self.register_command("start", self._cmd_start, "New user starter tips")
        self.register_command("nodes", self._cmd_nodes, "Count of known nodes")
        self.register_command("uptime", self._cmd_uptime, "Bot uptime")
        self.register_command("mystats", self._cmd_mystats, "Your node statistics")
        # Additional useful commands
        self.register_command("whoami", self._cmd_whoami, "Full node details")
        self.register_command("heard", self._cmd_heard, "Who heard you")
        self.register_command(
            "neighbors", self._cmd_neighbors, "RF neighbors (long names)"
        )
        self.register_command("find", self._cmd_find, "Find node by name")
        self.register_command("busy", self._cmd_busy, "Channel utilization")
        self.register_command("lowbat", self._cmd_lowbat, "Low battery nodes")
        self.register_command("offline", self._cmd_offline, "Recently offline")
        self.register_command("quality", self._cmd_quality, "Your link quality")
        self.register_command("distance", self._cmd_distance, "Distance to node")
        self.register_command("time", self._cmd_time, "Server time")
        self.register_command(
            "wx", self._cmd_wx, "Weather by zip / NWS alerts (!wx 90210)"
        )
        self.register_command("lastseen", self._cmd_lastseen, "Node last activity")
        self.register_command("top", self._cmd_top, "Most active nodes")
        # Channel directory commands
        self.register_command("channels", self._cmd_channels, "List community channels")
        self.register_command("addchannel", self._cmd_addchannel, "Register a channel")
        self.register_command("rmchannel", self._cmd_rmchannel, "Remove your channel")
        self.register_command("channelinfo", self._cmd_channelinfo, "Channel details")
        self.register_command("chanurl", self._cmd_chanurl, "Get channel name + key")

    @property
    def is_enabled(self) -> bool:
        """Check if the bot is enabled."""
        return self._enabled

    @property
    def is_running(self) -> bool:
        """Check if the bot worker is running."""
        return self._running

    def enable(self) -> None:
        """Enable the bot (start listening for commands)."""
        if self._enabled:
            return

        self._enabled = True
        self._start_time = time.time()

        # Subscribe to meshtastic receive events
        try:
            pub.subscribe(self._on_message_received, "meshtastic.receive")
            # Also subscribe to traceroute-specific topic if it exists
            try:
                pub.subscribe(
                    self._on_traceroute_received, "meshtastic.receive.traceroute"
                )
            except Exception:
                pass  # Topic may not exist in all meshtastic versions
            logger.info("Bot enabled - listening for commands")
        except Exception as e:
            logger.error(f"Failed to subscribe to meshtastic events: {e}")
            self._enabled = False

    def disable(self) -> None:
        """Disable the bot (stop listening for commands)."""
        if not self._enabled:
            return

        self._enabled = False

        # Unsubscribe from events
        try:
            pub.unsubscribe(self._on_message_received, "meshtastic.receive")
            try:
                pub.unsubscribe(
                    self._on_traceroute_received, "meshtastic.receive.traceroute"
                )
            except Exception:
                pass
        except Exception:
            pass

        logger.info("Bot disabled")

    def start(self) -> None:
        """Start the bot worker thread."""
        if self._running:
            return

        self._stop_event.clear()
        self._worker_thread = threading.Thread(
            target=self._worker_loop, daemon=True, name="BotWorker"
        )
        self._worker_thread.start()
        self._running = True

        # Start channel directory broadcast thread
        self._start_broadcast_thread()

        # Also enable message listening
        self.enable()

        self._log_activity(
            "bot_started", {"listen_channels": list(self._listen_channels)}
        )
        logger.info("Bot worker started")

    def stop(self) -> None:
        """Stop the bot worker thread."""
        if not self._running:
            return

        self.disable()
        self._stop_event.set()

        if self._broadcast_thread:
            self._broadcast_thread.join(timeout=5.0)
            self._broadcast_thread = None

        if self._worker_thread:
            self._worker_thread.join(timeout=5.0)
            self._worker_thread = None

        self._running = False
        self._log_activity("bot_stopped", {"stats": dict(self._stats)})
        logger.info("Bot worker stopped")

    def register_command(
        self,
        name: str,
        handler: CommandHandler,
        description: str = "",
    ) -> None:
        """
        Register a command handler.

        Args:
            name: Command name (without prefix)
            handler: Function that takes CommandContext and returns response text
            description: Help text for the command
        """
        cmd_name = name.lower()
        self._commands[cmd_name] = handler
        self._command_descriptions[cmd_name] = description
        logger.debug(f"Registered command: {self._command_prefix}{name}")

    def is_command_enabled(self, name: str) -> bool:
        """Check if a command is enabled."""
        return name.lower() not in self._disabled_commands

    def enable_command(self, name: str) -> bool:
        """Enable a command. Returns True if command exists."""
        cmd_name = name.lower()
        if cmd_name in self._commands:
            self._disabled_commands.discard(cmd_name)
            self._log_activity("command_enabled", {"command": cmd_name})
            self._persist_setting("disabled_commands", sorted(self._disabled_commands))
            return True
        return False

    def disable_command(self, name: str) -> bool:
        """Disable a command. Returns True if command exists."""
        cmd_name = name.lower()
        if cmd_name in self._commands:
            self._disabled_commands.add(cmd_name)
            self._log_activity("command_disabled", {"command": cmd_name})
            self._persist_setting("disabled_commands", sorted(self._disabled_commands))
            return True
        return False

    def _log_activity(
        self,
        event_type: str,
        data: dict[str, Any] | None = None,
        level: str = "info",
    ) -> None:
        """Log an activity event."""
        entry = {
            "timestamp": time.time(),
            "type": event_type,
            "level": level,
            "data": data or {},
        }
        with self._activity_lock:
            self._activity_log.append(entry)
            # Trim to max size
            if len(self._activity_log) > self._activity_log_max_size:
                self._activity_log = self._activity_log[-self._activity_log_max_size :]

    def get_activity_log(
        self, limit: int = 50, since: float | None = None
    ) -> list[dict[str, Any]]:
        """Get recent activity log entries."""
        with self._activity_lock:
            if since is not None:
                entries = [e for e in self._activity_log if e["timestamp"] > since]
            else:
                entries = list(self._activity_log)
            # Sort by timestamp to ensure chronological order
            entries.sort(key=lambda e: e["timestamp"])
            return entries[-limit:]

    def get_stats(self) -> dict[str, Any]:
        """Get bot statistics."""
        uptime = None
        if self._start_time:
            uptime = time.time() - self._start_time
        return {
            **self._stats,
            "uptime": uptime,
            "start_time": self._start_time,
        }

    def unregister_command(self, name: str) -> None:
        """Unregister a command handler."""
        cmd_name = name.lower()
        self._commands.pop(cmd_name, None)
        self._command_descriptions.pop(cmd_name, None)
        self._disabled_commands.discard(cmd_name)

    def queue_message(
        self,
        text: str,
        destination: int = 0xFFFFFFFF,
        channel_index: int | None = None,
        priority: BotMessagePriority = BotMessagePriority.NORMAL,
        reply_to_node: int | None = None,
    ) -> None:
        """
        Queue a message for sending.

        Args:
            text: Message text to send
            destination: Destination node ID (default: broadcast)
            channel_index: Channel to send on (default: configured respond channel)
            priority: Message priority
            reply_to_node: Node ID of original sender (for context)
        """
        if channel_index is None:
            channel_index = self._respond_channel_index

        msg = BotMessage(
            text=text,
            destination=destination,
            channel_index=channel_index,
            priority=priority,
            reply_to_node=reply_to_node,
        )

        # Add to priority queue with counter for stable sorting
        self._queue_counter += 1
        self._message_queue.put((msg.priority.value, self._queue_counter, msg))
        logger.debug(f"Queued message: {text[:50]}...")

    def get_queue_size(self) -> int:
        """Get the current message queue size."""
        return self._message_queue.qsize()

    @staticmethod
    def unwrap_bridge_envelope(text: str) -> tuple[str, str | None, str | None]:
        """Strip meshbridge ``[MC]`` / ``[MT]`` envelopes if present.

        Returns:
            ``(body, bridge_sender, tag)`` where ``tag`` is ``"MC"`` / ``"MT"``
            or ``None`` when the text is not bridge-formatted. ``body`` is the
            original text when no envelope matches.
        """
        stripped = (text or "").strip()
        if not stripped:
            return "", None, None
        match = _BRIDGE_ENVELOPE_RE.match(stripped)
        if not match:
            return stripped, None, None
        body = (match.group("body") or "").strip()
        sender = (match.group("sender") or "").strip() or None
        tag = (match.group("tag") or "").upper() or None
        return body, sender, tag

    def _parse_command_text(self, text: str) -> tuple[str, list[str]] | None:
        """Parse inbound text into (command, args), or None if not a bot command.

        Accepts:
        - Prefixed commands: ``!ping``, ``!wx 90210`` (prefix from config)
        - Bare commands whose first word matches a registered name: ``ping``,
          ``wx 90210``, ``traceroute ABCD``
        - Bridge-enveloped forms: ``[MC] alice: !ping`` (body parsed after unwrap)

        Messages whose first word is not a registered command are ignored so
        normal chat is not treated as a command.
        """
        body, _sender, _tag = self.unwrap_bridge_envelope(text)
        stripped = (body or "").strip()
        if not stripped:
            return None

        prefix = self._command_prefix
        if stripped.startswith(prefix):
            parts = stripped[len(prefix) :].strip().split()
            if not parts:
                return None
            return parts[0].lower(), parts[1:]

        # Bare form: first token must match a registered command name.
        parts = stripped.split()
        command = parts[0].lower()
        if command not in self._commands:
            return None
        return command, parts[1:]

    def handle_inbound_command(
        self,
        text: str,
        *,
        sender_id: int = 0,
        sender_name: str | None = None,
        channel_index: int = 0,
        is_dm: bool = False,
        packet: dict[str, Any] | None = None,
        source: str = "meshtastic",
        queue_response: bool = True,
    ) -> str | None:
        """Parse and execute a bot command from free-form text.

        Used by the Meshtastic pubsub receive path and by ``/api/bot/send`` for
        MeshCore→Meshtastic bridged chat (``[MC] sender: !cmd``).

        Returns the handler response text, or ``None`` if ignored / no reply.
        """
        if not self._enabled:
            return None

        body, bridge_sender, bridge_tag = self.unwrap_bridge_envelope(text)
        parsed = self._parse_command_text(body)
        if parsed is None:
            return None

        command, args = parsed

        if command not in self._commands:
            logger.debug(f"Unknown command: {command}")
            self._stats["commands_ignored"] += 1
            self._log_activity(
                "unknown_command",
                {
                    "command": command,
                    "sender": f"!{sender_id:08x}",
                    "source": source,
                },
                level="warning",
            )
            return None

        if command in self._disabled_commands:
            logger.debug(f"Command disabled: {command}")
            self._stats["commands_ignored"] += 1
            self._log_activity(
                "command_disabled_ignored",
                {
                    "command": command,
                    "sender": f"!{sender_id:08x}",
                    "source": source,
                },
                level="info",
            )
            return None

        self._stats["commands_received"] += 1

        resolved_name = sender_name or bridge_sender or self._get_node_name(sender_id)
        channel_name = self._get_channel_name(channel_index)
        packet = dict(packet or {})
        if bridge_tag == "MC":
            packet.setdefault("via_bridge", "meshcore")
            packet.setdefault("bridge_sender", bridge_sender)

        context = CommandContext(
            command=command,
            args=args,
            raw_message=body,
            sender_id=sender_id,
            sender_name=resolved_name,
            channel_index=channel_index,
            channel_name=channel_name or "Unknown",
            received_at=time.time(),
            packet=packet,
            is_dm=is_dm,
        )

        dm_indicator = " (DM)" if is_dm else ""
        source_indicator = f" via {source}" if source != "meshtastic" else ""
        logger.info(
            f"Bot command received: {self._command_prefix}{command} "
            f"from {context.sender_name or f'!{sender_id:08x}'}"
            f"{dm_indicator}{source_indicator}"
        )

        self._log_activity(
            "command_received",
            {
                "command": command,
                "args": args,
                "sender_id": f"!{sender_id:08x}",
                "sender_name": context.sender_name,
                "channel": channel_name or f"ch{channel_index}",
                "is_dm": is_dm,
                "source": source,
                "bridge_tag": bridge_tag,
            },
        )

        handler = self._commands[command]
        try:
            logger.info(f"Executing handler for command: {command}")
            response = handler(context)
            logger.info(
                f"Command {command} returned: {response[:50] if response else 'None/empty'}..."
            )
            if response and queue_response:
                self._stats["commands_processed"] += 1
                priority = (
                    BotMessagePriority.HIGH
                    if command == "ping"
                    else BotMessagePriority.NORMAL
                )
                # Bridged MeshCore users have no Meshtastic node id — always broadcast.
                destination = (
                    sender_id
                    if context.is_dm and sender_id and source == "meshtastic"
                    else 0xFFFFFFFF
                )
                self.queue_message(
                    text=response,
                    destination=destination,
                    channel_index=channel_index,
                    priority=priority,
                    reply_to_node=sender_id or None,
                )
                dest_str = (
                    f"DM to !{sender_id:08x}"
                    if destination != 0xFFFFFFFF
                    else "broadcast"
                )
                self._log_activity(
                    "response_queued",
                    {
                        "command": command,
                        "response_preview": response[:100],
                        "priority": priority.name,
                        "destination": dest_str,
                        "channel": channel_name or f"ch{channel_index}",
                        "is_dm": is_dm,
                        "source": source,
                    },
                )
            elif response:
                self._stats["commands_processed"] += 1
            else:
                logger.info(
                    f"Command {command} returned empty/None response, no message queued"
                )
            return response
        except Exception as e:
            self._stats["errors"] += 1
            self._log_activity(
                "command_error",
                {"command": command, "error": str(e), "source": source},
                level="error",
            )
            logger.error(f"Error executing command {command}: {e}", exc_info=True)
            return None

    def handle_bridged_send_text(
        self,
        text: str,
        *,
        channel_index: int | None = None,
    ) -> str | None:
        """If ``text`` is a MeshCore bridge envelope containing a command, run it.

        Called from ``/api/bot/send`` after the chat line is queued for TX.
        Only ``[MC] …`` envelopes are treated as inbound commands (``[MT]`` is
        the opposite direction and must not loop).
        """
        _body, bridge_sender, tag = self.unwrap_bridge_envelope(text)
        if tag != "MC":
            return None
        if channel_index is None:
            channel_index = self._respond_channel_index
        return self.handle_inbound_command(
            text,
            sender_id=0,
            sender_name=bridge_sender,
            channel_index=int(channel_index),
            is_dm=False,
            packet={"via_bridge": "meshcore", "bridge_sender": bridge_sender},
            source="meshcore_bridge",
            queue_response=True,
        )

    def _on_message_received(
        self, packet: dict[str, Any], interface: Any = None
    ) -> None:
        """Handle received packets from pubsub."""
        if not self._enabled:
            return

        try:
            decoded = packet.get("decoded", {})
            portnum = decoded.get("portnum")

            # Log all text messages for debugging DM issues
            if portnum == "TEXT_MESSAGE_APP":
                from_id = packet.get("from") or packet.get("fromId")
                to_id = packet.get("to") or packet.get("toId")
                channel = packet.get("channel", 0)
                text = decoded.get("text", decoded.get("payload", ""))
                if isinstance(text, bytes):
                    text = text.decode("utf-8", errors="replace")
                # Truncate for logging
                text_preview = text[:50] + "..." if len(str(text)) > 50 else text
                logger.info(
                    f"Bot received TEXT_MESSAGE_APP: from={from_id}, to={to_id}, "
                    f"channel={channel}, text={text_preview!r}"
                )

            # Check if this is a traceroute response we're waiting for
            if portnum == "TRACEROUTE_APP":
                self._handle_traceroute_packet(packet)
                return

            # Only process text messages for commands
            if portnum != "TEXT_MESSAGE_APP":
                return

            # Get message text
            text = decoded.get("text", "")
            if not text:
                payload = decoded.get("payload")
                if payload:
                    if isinstance(payload, bytes):
                        text = payload.decode("utf-8", errors="replace")
                    elif isinstance(payload, str):
                        text = payload

            if not text:
                return

            # Get sender info early (needed for logging)
            sender_id_raw = packet.get("from") or packet.get("fromId")
            if isinstance(sender_id_raw, str) and sender_id_raw.startswith("!"):
                sender_id = int(sender_id_raw[1:], 16)
            elif isinstance(sender_id_raw, int):
                sender_id = sender_id_raw
            else:
                sender_id = 0

            # Ignore our own TX echoes (bridged [MC] lines we just sent via
            # /api/bot/send are handled there — avoid double replies).
            local_node_id = self._get_local_node_id()
            if local_node_id and sender_id == local_node_id:
                logger.debug("Ignoring own TX echo for bot command handling")
                return

            # Get channel info
            channel_index = packet.get("channel", 0)

            # Check if this is a direct message to us
            to_id = packet.get("to") or packet.get("toId")
            if isinstance(to_id, str) and to_id.startswith("!"):
                to_id = int(to_id[1:], 16)
            elif not isinstance(to_id, int):
                to_id = 0xFFFFFFFF  # Assume broadcast if unknown

            is_dm = to_id != 0xFFFFFFFF and to_id == local_node_id

            # Bot responds to all channels (no channel filtering)
            # Previously filtered to only _listen_channels but this was too restrictive

            _body, bridge_sender, bridge_tag = self.unwrap_bridge_envelope(text)
            source = "meshcore_bridge" if bridge_tag == "MC" else "meshtastic"

            self.handle_inbound_command(
                text,
                sender_id=sender_id,
                sender_name=bridge_sender or self._get_node_name(sender_id),
                channel_index=channel_index,
                is_dm=is_dm,
                packet=packet,
                source=source,
                queue_response=True,
            )

        except Exception as e:
            self._stats["errors"] += 1
            logger.error(f"Error processing message for bot: {e}", exc_info=True)

    def _on_traceroute_received(
        self, packet: dict[str, Any], interface: Any = None
    ) -> None:
        """Handle incoming traceroute response packets (from dedicated pubsub topic)."""
        if not self._enabled:
            return
        self._handle_traceroute_packet(packet)

    def _normalize_node_id(self, node_id: Any) -> int | None:
        """Normalize Meshtastic node IDs from packet fields."""
        if node_id is None:
            return None
        if isinstance(node_id, int):
            return node_id
        if isinstance(node_id, str):
            value = node_id.strip()
            if value.startswith("!"):
                value = value[1:]
            try:
                return int(value, 16)
            except ValueError:
                try:
                    return int(value)
                except ValueError:
                    return None
        return None

    def _normalize_snr_list(
        self, values: list[Any], *, scale_protobuf: bool = True
    ) -> list[float | None]:
        """Convert protobuf SNR values to dB, preserving unknown markers."""
        normalized: list[float | None] = []
        for value in values:
            if value is None:
                normalized.append(None)
                continue

            snr = float(value)
            if snr in (self._traceroute_unk_snr, -32.0):
                normalized.append(None)
                continue

            # Meshtastic protobuf SNR values are int8 values scaled by 4.
            if scale_protobuf and isinstance(value, int):
                snr /= 4.0

            normalized.append(snr)

        return normalized

    def _parse_traceroute_route_data(
        self, packet: dict[str, Any], decoded: dict[str, Any]
    ) -> tuple[list[int], list[int], list[float | None], list[float | None]]:
        """Parse RouteDiscovery data from a live traceroute packet."""
        route: list[int] = []
        route_back: list[int] = []
        snr_towards: list[float | None] = []
        snr_back: list[float | None] = []

        payload = decoded.get("payload")
        if isinstance(payload, bytes) and payload:
            from ..utils.traceroute_utils import parse_traceroute_payload

            parsed = parse_traceroute_payload(payload)
            route = [int(node_id) for node_id in parsed.get("route_nodes", [])]
            route_back = [int(node_id) for node_id in parsed.get("route_back", [])]
            snr_towards = self._normalize_snr_list(
                parsed.get("snr_towards", []), scale_protobuf=False
            )
            snr_back = self._normalize_snr_list(
                parsed.get("snr_back", []), scale_protobuf=False
            )
            return route, route_back, snr_towards, snr_back

        route_discovery = (
            decoded.get("traceroute")
            or decoded.get("routeDiscovery")
            or decoded.get("route_discovery")
        )

        if route_discovery is None:
            return route, route_back, snr_towards, snr_back

        if hasattr(route_discovery, "route"):
            route = [int(node_id) for node_id in route_discovery.route]
            route_back = [int(node_id) for node_id in route_discovery.route_back]
            snr_towards = self._normalize_snr_list(list(route_discovery.snr_towards))
            snr_back = self._normalize_snr_list(list(route_discovery.snr_back))
            return route, route_back, snr_towards, snr_back

        if isinstance(route_discovery, dict):
            route = [
                int(node_id)
                for node_id in (
                    route_discovery.get("route")
                    or route_discovery.get("route_nodes")
                    or []
                )
            ]
            route_back = [
                int(node_id)
                for node_id in (
                    route_discovery.get("routeBack")
                    or route_discovery.get("route_back")
                    or []
                )
            ]
            raw_snr_towards = (
                route_discovery.get("snrTowards")
                or route_discovery.get("snr_towards")
                or []
            )
            raw_snr_back = (
                route_discovery.get("snrBack") or route_discovery.get("snr_back") or []
            )
            snr_towards = self._normalize_snr_list(list(raw_snr_towards))
            snr_back = self._normalize_snr_list(list(raw_snr_back))

        return route, route_back, snr_towards, snr_back

    def _match_pending_traceroute(
        self,
        from_id: int | None,
        to_id: int | None,
        request_id: Any,
        route: list[int],
        route_back: list[int],
        snr_towards: list[float | None],
        snr_back: list[float | None],
    ) -> int | None:
        """Find a pending traceroute destination that matches this packet."""
        local_node_id = self._get_local_node_id()

        with self._traceroute_lock:
            pending_destinations = list(self._pending_traceroutes.keys())

        for dest_id in pending_destinations:
            if from_id == dest_id:
                return dest_id

            if local_node_id and to_id == local_node_id and from_id == dest_id:
                return dest_id

            if (
                local_node_id
                and from_id == local_node_id
                and to_id == dest_id
                and request_id
            ):
                return dest_id

            if dest_id in route or dest_id in route_back:
                if snr_towards or snr_back:
                    return dest_id

        return None

    def _is_traceroute_response_packet(
        self,
        from_id: int | None,
        to_id: int | None,
        request_id: Any,
        local_node_id: int | None,
    ) -> bool:
        """Return True when this packet is a traceroute response, not our request."""
        if request_id:
            return True

        if local_node_id and from_id == local_node_id and to_id != local_node_id:
            return False

        return bool(from_id and to_id)

    def _handle_traceroute_packet(self, packet: dict[str, Any]) -> None:
        """Process a traceroute packet and send results if we initiated it."""
        try:
            decoded = packet.get("decoded", {})
            portnum = decoded.get("portnum")

            if portnum != "TRACEROUTE_APP":
                return

            from_id = self._normalize_node_id(
                packet.get("fromId") or packet.get("from")
            )
            to_id = self._normalize_node_id(packet.get("toId") or packet.get("to"))
            request_id = packet.get("requestId") or packet.get("request_id")
            local_node_id = self._get_local_node_id()

            if from_id is None:
                return

            if not self._is_traceroute_response_packet(
                from_id, to_id, request_id, local_node_id
            ):
                logger.debug(
                    "Ignoring outbound traceroute request packet from !%08x",
                    from_id,
                )
                return

            route, route_back, snr_towards, snr_back = (
                self._parse_traceroute_route_data(packet, decoded)
            )

            current_time = time.time()
            with self._traceroute_lock:
                expired = [
                    dest_id
                    for dest_id, pending in self._pending_traceroutes.items()
                    if current_time - pending[3] > self._traceroute_timeout
                ]
                for dest_id in expired:
                    del self._pending_traceroutes[dest_id]

            matched_dest = self._match_pending_traceroute(
                from_id,
                to_id,
                request_id,
                route,
                route_back,
                snr_towards,
                snr_back,
            )
            if matched_dest is None:
                logger.debug(
                    "Received traceroute packet from !%08x to !%s with no pending match",
                    from_id,
                    f"{to_id:08x}" if to_id is not None else "?",
                )
                return

            with self._traceroute_lock:
                pending = self._pending_traceroutes.pop(matched_dest, None)
            if pending is None:
                return

            _requester_id, dest_name, channel_index, _ = pending
            source_id = local_node_id or 0
            dest_id = matched_dest
            known_names: dict[int, str] = {}
            if dest_name:
                known_names[dest_id] = dest_name

            logger.info(
                "Processing traceroute response for !%08x on channel %s "
                "(from=!%08x, to=!%s, fwd_hops=%d, back_hops=%d)",
                dest_id,
                channel_index,
                from_id,
                f"{to_id:08x}" if to_id is not None else "?",
                len(route),
                len(route_back),
            )

            response = self._format_traceroute_result(
                route,
                route_back,
                snr_towards,
                snr_back,
                source_id,
                dest_id,
                known_names=known_names,
            )

            self.queue_message(
                text=response,
                destination=0xFFFFFFFF,
                channel_index=channel_index,
                priority=BotMessagePriority.NORMAL,
            )

            channel_name = self._get_channel_name(channel_index)
            self._log_activity(
                "traceroute_result",
                {
                    "target": f"!{dest_id:08x}",
                    "target_name": dest_name,
                    "channel": channel_name or f"ch{channel_index}",
                    "hops_forward": len(route) + (1 if snr_towards else 0),
                    "hops_return": len(route_back) + (1 if snr_back else 0),
                    "status": "result received",
                },
            )
            logger.info("Traceroute result sent for !%08x", dest_id)

        except Exception as e:
            logger.error(f"Error processing traceroute response: {e}", exc_info=True)

    def _short_node_id(self, node_id: int) -> str:
        """Return a compact node identifier for mesh payloads."""
        return f"{node_id:08x}"[-4:]

    def _fetch_node_labels(
        self,
        node_ids: list[int] | set[int],
        *,
        max_len: int = 6,
        overrides: dict[int, str] | None = None,
        prefer_long: bool = False,
    ) -> dict[int, str]:
        """Bulk-resolve compact node labels from node_info.

        By default prefers short_name, then long_name, then hex.
        When prefer_long=True, prefers long_name, then short_name, then hex.
        """
        ids = [nid for nid in dict.fromkeys(node_ids) if nid]
        labels: dict[int, str] = {}

        # For short-name styles, allow caller overrides (e.g. requester name) first.
        # For long-name style, prefer DB long names and only fill gaps later.
        if overrides and not prefer_long:
            for nid, name in overrides.items():
                if nid and name:
                    cleaned = str(name).strip()
                    if cleaned:
                        labels[nid] = (
                            cleaned[:max_len] if len(cleaned) > max_len else cleaned
                        )

        missing = [nid for nid in ids if nid not in labels]
        if missing:
            try:
                from ..database.connection import get_db_connection

                conn = get_db_connection()
                cursor = conn.cursor()
                placeholders = ",".join("?" * len(missing))
                cursor.execute(
                    f"""
                    SELECT node_id, short_name, long_name
                    FROM node_info
                    WHERE node_id IN ({placeholders})
                    """,
                    missing,
                )
                for row in cursor.fetchall():
                    if prefer_long:
                        name = (row["long_name"] or row["short_name"] or "").strip()
                    else:
                        name = (row["short_name"] or row["long_name"] or "").strip()
                    if name:
                        labels[row["node_id"]] = (
                            name[:max_len] if len(name) > max_len else name
                        )
                conn.close()
            except Exception as e:
                logger.debug("Traceroute node label lookup failed: %s", e)

        if overrides and prefer_long:
            for nid, name in overrides.items():
                if not nid or not name or nid in labels:
                    continue
                cleaned = str(name).strip()
                if cleaned:
                    labels[nid] = (
                        cleaned[:max_len] if len(cleaned) > max_len else cleaned
                    )

        for nid in ids:
            if nid not in labels:
                labels[nid] = self._short_node_id(nid)
        return labels

    def _traceroute_label(
        self,
        node_id: int,
        *,
        labels: dict[int, str] | None = None,
        use_names: bool = True,
    ) -> str:
        """Return a compact node label for traceroute output."""
        if not node_id:
            return "?"
        if labels is not None:
            return labels.get(node_id, self._short_node_id(node_id))
        if use_names:
            return self._fetch_node_labels([node_id]).get(
                node_id, self._short_node_id(node_id)
            )
        return self._short_node_id(node_id)

    def _format_snr(self, snr: float | None, *, compact: bool = False) -> str:
        """Format an SNR value for traceroute output."""
        if snr is None:
            return "?"
        if compact:
            return f"{snr:.0f}" if float(snr).is_integer() else f"{snr:.1f}"
        return f"{snr:.1f}"

    def _format_traceroute_chain(
        self,
        start_id: int,
        intermediates: list[int],
        end_id: int,
        snrs: list[float | None],
        *,
        labels: dict[int, str] | None = None,
        use_names: bool = True,
        separator: str = " > ",
        compact_snr: bool = False,
    ) -> str:
        """Format a path as: A > B(-5) > C(-8)."""
        if not start_id or not end_id:
            return ""

        path_nodes = [start_id, *intermediates, end_id]
        parts = [
            self._traceroute_label(path_nodes[0], labels=labels, use_names=use_names)
        ]
        for index in range(1, len(path_nodes)):
            label = self._traceroute_label(
                path_nodes[index], labels=labels, use_names=use_names
            )
            snr = snrs[index - 1] if index - 1 < len(snrs) else None
            if snr is None and index - 1 >= len(snrs):
                parts.append(label)
            elif snr is None:
                parts.append(f"{label}(?)")
            else:
                parts.append(f"{label}({self._format_snr(snr, compact=compact_snr)})")
        return separator.join(parts)

    def _format_traceroute_hops(
        self,
        start_id: int,
        intermediates: list[int],
        end_id: int,
        snrs: list[float | None],
        *,
        labels: dict[int, str] | None = None,
        use_names: bool = True,
        compact_snr: bool = True,
    ) -> list[str]:
        """Format a path as numbered hop lines."""
        if not start_id or not end_id:
            return []

        path_nodes = [start_id, *intermediates, end_id]
        lines: list[str] = []
        for index in range(len(path_nodes) - 1):
            from_label = self._traceroute_label(
                path_nodes[index], labels=labels, use_names=use_names
            )
            to_label = self._traceroute_label(
                path_nodes[index + 1], labels=labels, use_names=use_names
            )
            snr = snrs[index] if index < len(snrs) else None
            if snr is None:
                lines.append(f"{index + 1} {from_label}→{to_label}")
            else:
                lines.append(
                    f"{index + 1} {from_label}→{to_label} "
                    f"{self._format_snr(snr, compact=compact_snr)}"
                )
        return lines

    def _collect_traceroute_node_ids(
        self,
        route: list[int],
        route_back: list[int],
        source_id: int,
        dest_id: int,
    ) -> list[int]:
        """Collect unique node IDs involved in a traceroute path."""
        return [
            nid
            for nid in (
                source_id,
                dest_id,
                *route,
                *route_back,
            )
            if nid
        ]

    def _format_traceroute_result(
        self,
        route: list[int],
        route_back: list[int],
        snr_towards: list[float | None],
        snr_back: list[float | None],
        source_id: int = 0,
        dest_id: int = 0,
        style: str | None = None,
        known_names: dict[int, str] | None = None,
    ) -> str:
        """Format traceroute results using the configured output style."""
        fmt = (style or self._traceroute_format or "names").lower()
        if fmt not in self._traceroute_formats:
            fmt = "names"

        node_ids = self._collect_traceroute_node_ids(
            route, route_back, source_id, dest_id
        )
        # Prefer node names in every style; fall back to 4-char hex when unknown.
        if fmt == "longnames":
            labels = self._fetch_node_labels(
                node_ids,
                max_len=12,
                overrides=known_names,
                prefer_long=True,
            )
        else:
            labels = self._fetch_node_labels(
                node_ids,
                overrides=known_names,
            )

        if fmt == "hops":
            message = self._format_traceroute_hops_style(
                route,
                route_back,
                snr_towards,
                snr_back,
                source_id,
                dest_id,
                labels=labels,
            )
        elif fmt == "chain":
            message = self._format_traceroute_chain_style(
                route,
                route_back,
                snr_towards,
                snr_back,
                source_id,
                dest_id,
                labels=labels,
            )
        else:
            # names + longnames share the same layout; only labels differ
            message = self._format_traceroute_names_style(
                route,
                route_back,
                snr_towards,
                snr_back,
                source_id,
                dest_id,
                labels=labels,
            )

        if len(message.encode("utf-8")) > 220:
            message = message.encode("utf-8")[:217].decode("utf-8", errors="ignore")
            message = message.rstrip() + "..."
        return message

    def _format_traceroute_chain_style(
        self,
        route: list[int],
        route_back: list[int],
        snr_towards: list[float | None],
        snr_back: list[float | None],
        source_id: int,
        dest_id: int,
        *,
        labels: dict[int, str] | None = None,
    ) -> str:
        """Compact chain format with names and SNR on arrival."""
        lines: list[str] = []
        forward = self._format_traceroute_chain(
            source_id,
            route,
            dest_id,
            snr_towards,
            labels=labels,
            compact_snr=True,
        )
        if forward:
            lines.append(f"TR → {forward}")
        if route_back or snr_back:
            back = self._format_traceroute_chain(
                dest_id,
                route_back,
                source_id,
                snr_back,
                labels=labels,
                compact_snr=True,
            )
            if back:
                lines.append(f"← {back}")
        if not lines:
            src = self._traceroute_label(source_id, labels=labels)
            dst = self._traceroute_label(dest_id, labels=labels)
            lines.append(f"TR → {src} > {dst}")
        return "\n".join(lines)

    def _format_traceroute_hops_style(
        self,
        route: list[int],
        route_back: list[int],
        snr_towards: list[float | None],
        snr_back: list[float | None],
        source_id: int,
        dest_id: int,
        *,
        labels: dict[int, str] | None = None,
    ) -> str:
        """Numbered hop-list format with node names."""
        hop_lines = self._format_traceroute_hops(
            source_id,
            route,
            dest_id,
            snr_towards,
            labels=labels,
        )
        forward_hops = (
            len(hop_lines) if hop_lines else (1 if source_id and dest_id else 0)
        )

        dst_label = self._traceroute_label(dest_id, labels=labels)
        lines = [f"TR to {dst_label} ({forward_hops} hops)"]
        if hop_lines:
            lines.extend(hop_lines)
        else:
            src = self._traceroute_label(source_id, labels=labels)
            lines.append(f"1 {src}→{dst_label}")

        if route_back or snr_back:
            back_nodes = [dest_id, *route_back, source_id]
            parts: list[str] = []
            for index in range(len(back_nodes) - 1):
                to_label = self._traceroute_label(back_nodes[index + 1], labels=labels)
                snr = snr_back[index] if index < len(snr_back) else None
                if index == 0:
                    from_label = self._traceroute_label(
                        back_nodes[index], labels=labels
                    )
                    if snr is None:
                        parts.append(f"{from_label}→{to_label}")
                    else:
                        parts.append(
                            f"{from_label}→{to_label} "
                            f"{self._format_snr(snr, compact=True)}"
                        )
                else:
                    if snr is None:
                        parts.append(f"→{to_label}")
                    else:
                        parts.append(
                            f"→{to_label} {self._format_snr(snr, compact=True)}"
                        )
            if parts:
                lines.append("← " + " ".join(parts))

        return "\n".join(lines)

    def _format_traceroute_names_style(
        self,
        route: list[int],
        route_back: list[int],
        snr_towards: list[float | None],
        snr_back: list[float | None],
        source_id: int,
        dest_id: int,
        *,
        labels: dict[int, str] | None = None,
    ) -> str:
        """Default names-first path with hop count and compact SNR."""
        forward_hops = 0
        if source_id and dest_id:
            forward_hops = max(len(snr_towards), len(route) + 1, 1)

        dst = self._traceroute_label(dest_id, labels=labels)
        lines = [f"TR to {dst} ({forward_hops} hop{'s' if forward_hops != 1 else ''})"]

        forward = self._format_traceroute_chain(
            source_id,
            route,
            dest_id,
            snr_towards,
            labels=labels,
            separator=" → ",
            compact_snr=True,
        )
        if forward:
            lines.append(forward)
        elif source_id and dest_id:
            src = self._traceroute_label(source_id, labels=labels)
            lines.append(f"{src} → {dst}")

        if route_back or snr_back:
            back = self._format_traceroute_chain(
                dest_id,
                route_back,
                source_id,
                snr_back,
                labels=labels,
                separator=" → ",
                compact_snr=True,
            )
            if back:
                lines.append(f"← {back}")

        return "\n".join(lines)

    def _worker_loop(self) -> None:
        """Worker loop that sends queued messages."""
        logger.info("Bot worker loop started")

        while not self._stop_event.is_set():
            try:
                # Process any queued traceroute requests
                self._process_queued_traceroutes()

                # Check for timed-out traceroutes and notify users
                self._check_traceroute_timeouts()

                # Wait for admin jobs if configured
                if self._wait_for_jobs and self._has_active_jobs():
                    logger.debug("Waiting for active admin jobs to complete...")
                    self._stop_event.wait(timeout=2.0)
                    continue

                # Try to get a message from the queue
                try:
                    item = self._message_queue.get(timeout=1.0)
                    # Queue items are (priority, counter, message) tuples
                    if isinstance(item, tuple) and len(item) >= 3:
                        msg = item[2]
                    else:
                        logger.warning(f"Unexpected queue item format: {type(item)}")
                        continue
                except queue.Empty:
                    continue

                # Check message age
                age = time.time() - msg.created_at
                if age > msg.max_age:
                    logger.warning(
                        f"Discarding stale message (age={age:.1f}s): {msg.text[:50]}..."
                    )
                    continue

                # Rate limiting
                time_since_last = time.time() - self._last_send_time
                if time_since_last < self._min_send_interval:
                    time.sleep(self._min_send_interval - time_since_last)

                # Send the message
                success = self._send_message(msg)
                channel_name = self._get_channel_name(msg.channel_index)
                if success:
                    self._last_send_time = time.time()
                    self._stats["messages_sent"] += 1
                    dest_str = (
                        f"!{msg.destination:08x}"
                        if msg.destination != 0xFFFFFFFF
                        else "broadcast"
                    )
                    self._log_activity(
                        "message_sent",
                        {
                            "text_preview": msg.text[:80],
                            "destination": dest_str,
                            "channel": channel_name or f"ch{msg.channel_index}",
                            "status": "sent",
                            "is_dm": msg.destination != 0xFFFFFFFF,
                        },
                    )
                    logger.info(f"Bot sent: {msg.text[:50]}...")
                else:
                    self._stats["messages_failed"] += 1
                    dest_str = (
                        f"!{msg.destination:08x}"
                        if msg.destination != 0xFFFFFFFF
                        else "broadcast"
                    )
                    self._log_activity(
                        "message_failed",
                        {
                            "text_preview": msg.text[:80],
                            "destination": dest_str,
                            "channel": channel_name or f"ch{msg.channel_index}",
                            "status": "failed",
                            "reason": "send failed",
                        },
                        level="error",
                    )
                    logger.error(f"Failed to send bot message: {msg.text[:50]}...")

            except Exception as e:
                logger.error(f"Error in bot worker loop: {e}", exc_info=True)
                self._stop_event.wait(timeout=5.0)

        logger.info("Bot worker loop stopped")

    def _has_active_jobs(self) -> bool:
        """Check if there are any active admin jobs running."""
        try:
            active_jobs = JobRepository.get_active_jobs()
            # Check for running jobs (not just queued)
            running = [j for j in active_jobs if j["status"] == JobStatus.RUNNING.value]
            return len(running) > 0
        except Exception as e:
            logger.debug(f"Could not check active jobs: {e}")
            return False

    def _get_publisher(self) -> Any | None:
        """Get the appropriate publisher based on config (TCP or serial).

        Returns:
            Publisher instance or None if not available
        """
        config = get_config()
        conn_type = config.admin_connection_type.lower()

        if conn_type == "serial":
            from .serial_publisher import get_serial_publisher

            return get_serial_publisher()
        else:
            # Default to TCP for "tcp" or "mqtt" (bot uses direct connection)
            from .tcp_publisher import get_tcp_publisher

            return get_tcp_publisher()

    def _send_message(self, msg: BotMessage) -> bool:
        """Send a message via the configured interface (TCP or serial)."""
        try:
            publisher = self._get_publisher()
            if publisher is None:
                logger.warning("Cannot send bot message: No publisher available")
                return False

            if not publisher.is_connected:
                logger.warning("Cannot send bot message: Not connected")
                return False

            interface = publisher._interface
            if interface is None:
                logger.warning("Cannot send bot message: No interface")
                return False

            # Send the text message
            interface.sendText(
                text=msg.text,
                destinationId=msg.destination,
                channelIndex=msg.channel_index,
                wantAck=False,  # Don't require ACK for bot messages
            )

            return True

        except Exception as e:
            logger.error(f"Error sending bot message: {e}", exc_info=True)
            return False

    def _get_channel_name(self, channel_index: int) -> str | None:
        """Get the channel name for a channel index."""
        try:
            publisher = self._get_publisher()
            if (
                publisher is None
                or not publisher.is_connected
                or publisher._interface is None
            ):
                return None

            channels = publisher._interface.localNode.channels
            if channels and channel_index < len(channels):
                channel = channels[channel_index]
                if hasattr(channel, "settings") and hasattr(channel.settings, "name"):
                    return channel.settings.name
        except Exception:
            pass
        return None

    def _get_node_name(self, node_id: int) -> str | None:
        """Get the display name for a node ID."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            cursor.execute(
                "SELECT short_name, long_name FROM node_info WHERE node_id = ?",
                (node_id,),
            )
            row = cursor.fetchone()
            conn.close()
            if row:
                name = (row["long_name"] or row["short_name"] or "").strip()
                return name or None
        except Exception:
            pass
        return None

    def _get_local_node_id(self) -> int | None:
        """Get the local node ID (the bot's own node)."""
        try:
            publisher = self._get_publisher()
            if (
                publisher is None
                or not publisher.is_connected
                or publisher._interface is None
            ):
                return None

            local_node = publisher._interface.localNode
            if local_node and hasattr(local_node, "nodeNum"):
                return local_node.nodeNum
        except Exception:
            pass
        return None

    # =========================================================================
    # Built-in Command Handlers
    # =========================================================================

    @staticmethod
    def _packet_field(packet: dict[str, Any], *keys: str) -> Any:
        """Return the first present non-None field from camelCase or snake_case keys."""
        for key in keys:
            if key in packet and packet[key] is not None:
                return packet[key]
        return None

    def _extract_ping_rf_stats(self, packet: dict[str, Any]) -> dict[str, Any]:
        """Pull hop/SNR/RSSI metadata from a received Meshtastic packet dict."""
        hop_start = self._packet_field(packet, "hopStart", "hop_start")
        hop_limit = self._packet_field(packet, "hopLimit", "hop_limit")
        hops: int | None = None
        if hop_start is not None and hop_limit is not None:
            try:
                start_i = int(hop_start)
                limit_i = int(hop_limit)
                if start_i >= limit_i:
                    hops = start_i - limit_i
            except (TypeError, ValueError):
                hops = None

        if hops is None:
            hops_away = self._packet_field(packet, "hopsAway", "hops_away")
            if hops_away is not None:
                try:
                    hops = int(hops_away)
                except (TypeError, ValueError):
                    hops = None

        snr = self._packet_field(packet, "rxSnr", "rx_snr", "snr")
        rssi = self._packet_field(packet, "rxRssi", "rx_rssi", "rssi")
        via_mqtt = bool(self._packet_field(packet, "viaMqtt", "via_mqtt") or False)

        return {
            "hops": hops,
            "snr": snr,
            "rssi": rssi,
            "via_mqtt": via_mqtt,
        }

    def _format_ping_reply(self, stats: dict[str, Any]) -> str:
        """Format a compact ping reply from RF stats (fits LoRa payload)."""
        lines = ["Pong!"]

        hops = stats.get("hops")
        if hops is not None:
            if hops == 0:
                lines.append("hops: 0 (direct)")
            else:
                lines.append(f"hops: {hops}")

        snr = stats.get("snr")
        if snr is not None:
            try:
                snr_f = float(snr)
                snr_s = f"{snr_f:.0f}" if float(snr_f).is_integer() else f"{snr_f:.1f}"
                lines.append(f"snr: {snr_s} dB")
            except (TypeError, ValueError):
                pass

        rssi = stats.get("rssi")
        if rssi is not None:
            try:
                lines.append(f"rssi: {int(round(float(rssi)))} dBm")
            except (TypeError, ValueError):
                pass

        if stats.get("via_bridge"):
            lines.append(f"via: {stats['via_bridge']}")
        elif stats.get("via_mqtt"):
            lines.append("via: MQTT")

        if len(lines) == 1:
            lines.append("bot online")

        return "\n".join(lines)

    def _cmd_ping(self, ctx: CommandContext) -> str:
        """Handle !ping — confirm reachability with inbound RF path stats."""
        packet = ctx.packet or {}
        stats = self._extract_ping_rf_stats(packet)
        via_bridge = packet.get("via_bridge")
        if via_bridge:
            stats["via_bridge"] = (
                "MeshCore bridge" if via_bridge == "meshcore" else str(via_bridge)
            )
        return self._format_ping_reply(stats)

    def _cmd_status(self, ctx: CommandContext) -> str:
        """Handle !status command."""
        try:
            from ..database.connection import get_db_connection
            from ..database.repositories import PacketRepository

            # Get node counts for last 30 days using direct query (efficient)
            conn = get_db_connection()
            cursor = conn.cursor()
            thirty_days_ago = time.time() - (30 * 24 * 3600)

            # Count nodes seen in last 30 days (based on packet activity)
            cursor.execute(
                """
                SELECT COUNT(DISTINCT from_node_id) as active_nodes
                FROM packet_history
                WHERE timestamp > ?
                """,
                (thirty_days_ago,),
            )
            total_count = cursor.fetchone()["active_nodes"]

            # Count nodes seen in last 15 minutes (online)
            fifteen_min_ago = time.time() - 900
            cursor.execute(
                """
                SELECT COUNT(DISTINCT from_node_id) as online_nodes
                FROM packet_history
                WHERE timestamp > ?
                """,
                (fifteen_min_ago,),
            )
            online_count = cursor.fetchone()["online_nodes"]
            conn.close()

            # Get recent packet count
            recent_packets = PacketRepository.get_packet_count_since(
                time.time() - 3600  # Last hour
            )

            # Get gateway info (truncate to fit payload)
            from .tcp_publisher import get_tcp_publisher

            publisher = get_tcp_publisher()
            gateway_name = publisher.get_local_node_name() or "Unknown"
            if len(gateway_name) > 20:
                gateway_name = gateway_name[:17] + "..."

            return (
                f"📊 Mesh Status\n"
                f"GW: {gateway_name}\n"
                f"Nodes: {online_count}/{total_count} (30d)\n"
                f"Pkts/1h: {recent_packets}"
            )
        except Exception as e:
            logger.error(f"Error in status command: {e}")
            return "Status unavailable"

    def _resolve_traceroute_destination(
        self, ctx: CommandContext
    ) -> tuple[int, str] | None:
        """Resolve traceroute target: requester, or optional short name / hex id."""
        if not ctx.args:
            label = ctx.sender_name or f"!{ctx.sender_id:08x}"
            return ctx.sender_id, label

        target = " ".join(ctx.args).strip().lower().replace("!", "")
        if not target:
            label = ctx.sender_name or f"!{ctx.sender_id:08x}"
            return ctx.sender_id, label

        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            try:
                # Prefer exact short_name match (Meshtastic 4-char short names).
                cursor.execute(
                    """
                    SELECT node_id, short_name, long_name FROM node_info
                    WHERE LOWER(short_name) = ?
                    ORDER BY last_updated DESC
                    LIMIT 1
                    """,
                    (target,),
                )
                row = cursor.fetchone()
                if row:
                    label = self._neighbor_display_name(
                        row["node_id"],
                        row["short_name"],
                        row["long_name"],
                        max_len=18,
                    )
                    return int(row["node_id"]), label

                subject = self._resolve_neighbors_subject(ctx, cursor)
            finally:
                conn.close()
        except Exception as e:
            logger.error("Traceroute destination lookup failed: %s", e, exc_info=True)
            return None

        if subject is None:
            return None

        dest_id, label = subject
        if label == "you":
            label = ctx.sender_name or f"!{ctx.sender_id:08x}"
        return dest_id, label

    def _cmd_traceroute(self, ctx: CommandContext) -> str:
        """Handle !traceroute [short|hex] with rate limiting."""
        try:
            from .tcp_publisher import get_tcp_publisher

            publisher = get_tcp_publisher()
            if not publisher.is_connected or publisher._interface is None:
                logger.warning("Traceroute failed: TCP publisher not connected")
                return "Not connected"

            resolved = self._resolve_traceroute_destination(ctx)
            if resolved is None:
                query = " ".join(ctx.args).strip() if ctx.args else ""
                hint = f" '{query}'" if query else ""
                return f"Node{hint} not found. Try !traceroute <short>"

            dest_id, dest_name = resolved

            current_time = time.time()

            # Clean up old traceroute history (outside the 5-minute window)
            self._traceroute_history = [
                t
                for t in self._traceroute_history
                if current_time - t < self._traceroute_window_seconds
            ]

            # Check if we've hit the rate limit (3 per 5 minutes)
            if len(self._traceroute_history) >= self._traceroute_max_per_window:
                oldest = min(self._traceroute_history)
                wait_time = int(
                    self._traceroute_window_seconds - (current_time - oldest)
                )
                logger.info(
                    f"Traceroute rate limit (window) for !{ctx.sender_id:08x}, wait {wait_time}s"
                )
                return f"⏳ TR limit reached. Try in {wait_time}s"

            # Check if we need to wait for the 30-second interval
            time_since_last = current_time - self._last_traceroute_time
            if time_since_last < self._traceroute_min_interval:
                # Queue this request
                wait_time = int(self._traceroute_min_interval - time_since_last)
                self._queue_traceroute(
                    dest_id, dest_name, ctx.channel_index, ctx.sender_id
                )
                display_name = dest_name
                if len(display_name) > 15:
                    display_name = display_name[:12] + "..."
                logger.info(f"Traceroute queued for {display_name}, wait {wait_time}s")

                # Only send reminder once per cooldown_reminder_interval
                time_since_reminder = current_time - self._last_cooldown_reminder_time
                if time_since_reminder >= self._cooldown_reminder_interval:
                    self._last_cooldown_reminder_time = current_time
                    return f"⏳ TR to {display_name} queued ({wait_time}s)"
                else:
                    # Silently queue without sending a message
                    return ""

            # Execute the traceroute immediately
            logger.info(
                "Executing traceroute to !%08x (requested by !%08x)",
                dest_id,
                ctx.sender_id,
            )
            return self._execute_traceroute(
                dest_id, dest_name, ctx.channel_index, publisher, ctx.sender_id
            )

        except Exception as e:
            logger.error(f"Error in traceroute command: {e}", exc_info=True)
            return "Traceroute failed"

    def _queue_traceroute(
        self,
        dest_id: int,
        dest_name: str | None,
        channel_index: int,
        requester_id: int,
    ) -> None:
        """Queue a traceroute request to be processed after rate limit expires."""
        # Don't queue duplicate requests for the same destination
        for queued in self._queued_traceroutes:
            if queued[0] == dest_id:
                return  # Already queued

        self._queued_traceroutes.append(
            (dest_id, dest_name, channel_index, time.time(), requester_id)
        )
        channel_name = self._get_channel_name(channel_index)
        self._log_activity(
            "traceroute_queued",
            {
                "target": f"!{dest_id:08x}",
                "target_name": dest_name,
                "channel": channel_name or f"ch{channel_index}",
                "queue_size": len(self._queued_traceroutes),
                "status": "queued (rate limit)",
            },
        )

    def _execute_traceroute(
        self,
        dest_id: int,
        dest_name: str | None,
        channel_index: int,
        publisher: Any = None,
        requester_id: int | None = None,
    ) -> str:
        """Execute a traceroute and update rate limiting state."""
        try:
            if publisher is None:
                from .tcp_publisher import get_tcp_publisher

                publisher = get_tcp_publisher()
                if not publisher.is_connected or publisher._interface is None:
                    return "Not connected"

            current_time = time.time()
            requester = requester_id if requester_id is not None else dest_id

            # Update rate limiting state
            self._last_traceroute_time = current_time
            self._traceroute_history.append(current_time)

            # Register this as a pending traceroute so we can send results
            with self._traceroute_lock:
                self._pending_traceroutes[dest_id] = (
                    requester,
                    dest_name,
                    channel_index,
                    current_time,
                )

            # Send traceroute in a background thread. sendTraceRoute() blocks while
            # waiting for responses, which would stall the pubsub receive callback.
            threading.Thread(
                target=self._send_traceroute_packet,
                args=(dest_id, publisher),
                name=f"traceroute-{dest_id:08x}",
                daemon=True,
            ).start()

            display_name = dest_name or f"!{dest_id:08x}"
            # Truncate name to fit payload
            if len(display_name) > 20:
                display_name = display_name[:17] + "..."

            channel_name = self._get_channel_name(channel_index)
            self._log_activity(
                "traceroute_sent",
                {
                    "target": f"!{dest_id:08x}",
                    "target_name": display_name,
                    "channel": channel_name or f"ch{channel_index}",
                    "status": "sent",
                },
            )

            return f"🔍 TR to {display_name}..."
        except Exception as e:
            logger.error(f"Error executing traceroute: {e}")
            return "Traceroute failed"

    def _send_traceroute_packet(self, dest_id: int, publisher: Any) -> None:
        """Send a traceroute request without blocking pubsub callbacks."""
        try:
            if publisher._interface is None:
                return

            publisher._interface.sendTraceRoute(
                dest=dest_id,
                hopLimit=7,
            )
        except Exception as e:
            logger.error(
                "Traceroute send/wait failed for !%08x: %s",
                dest_id,
                e,
                exc_info=True,
            )

    def _process_queued_traceroutes(self) -> None:
        """Process any queued traceroute requests if rate limit allows."""
        if not self._queued_traceroutes:
            return

        current_time = time.time()

        # Check if we can send now
        time_since_last = current_time - self._last_traceroute_time
        if time_since_last < self._traceroute_min_interval:
            return

        # Clean up old traceroute history
        self._traceroute_history = [
            t
            for t in self._traceroute_history
            if current_time - t < self._traceroute_window_seconds
        ]

        # Check window limit
        if len(self._traceroute_history) >= self._traceroute_max_per_window:
            return

        # Remove expired queued requests (older than 2 minutes)
        self._queued_traceroutes = [
            q for q in self._queued_traceroutes if current_time - q[3] < 120.0
        ]

        if not self._queued_traceroutes:
            return

        # Process the oldest queued request
        dest_id, dest_name, channel_index, _, requester_id = (
            self._queued_traceroutes.pop(0)
        )

        try:
            from .tcp_publisher import get_tcp_publisher

            publisher = get_tcp_publisher()
            if publisher.is_connected and publisher._interface is not None:
                result = self._execute_traceroute(
                    dest_id, dest_name, channel_index, publisher, requester_id
                )
                # Queue the "traceroute started" message
                self.queue_message(
                    text=result,
                    destination=0xFFFFFFFF,
                    channel_index=channel_index,
                    priority=BotMessagePriority.NORMAL,
                )
        except Exception as e:
            logger.error(f"Error processing queued traceroute: {e}")

    def _check_traceroute_timeouts(self) -> None:
        """Check for timed-out traceroutes and notify users."""
        if not self._pending_traceroutes:
            return

        current_time = time.time()
        timed_out = []

        # Find timed-out traceroutes
        with self._traceroute_lock:
            for dest_id, (
                _requester_id,
                dest_name,
                channel_index,
                start_time,
            ) in self._pending_traceroutes.items():
                if current_time - start_time > self._traceroute_timeout:
                    timed_out.append((dest_id, dest_name, channel_index))

        # Process timed-out traceroutes
        for dest_id, dest_name, channel_index in timed_out:
            with self._traceroute_lock:
                self._pending_traceroutes.pop(dest_id, None)

            display_name = dest_name or f"!{dest_id:08x}"
            if len(display_name) > 15:
                display_name = display_name[:12] + "..."

            # Notify user of timeout
            self.queue_message(
                text=f"⏱️ TR to {display_name} timed out",
                destination=0xFFFFFFFF,
                channel_index=channel_index,
                priority=BotMessagePriority.LOW,
            )

            channel_name = self._get_channel_name(channel_index)
            self._log_activity(
                "traceroute_timeout",
                {
                    "target": f"!{dest_id:08x}",
                    "target_name": dest_name,
                    "channel": channel_name or f"ch{channel_index}",
                    "status": "timed out",
                },
            )
            logger.info(f"Traceroute to !{dest_id:08x} timed out after 60s")

    def _with_dm_tip(self, ctx: CommandContext, text: str) -> str:
        """Append a short DM tip on public channel replies when space allows."""
        if not text or ctx.is_dm:
            return text
        tip = f"\nDM {self._command_prefix}help for more"
        candidate = text + tip
        if len(candidate.encode("utf-8")) <= 220:
            return candidate
        return text

    def _starter_help_text(self) -> str:
        """Compact starter card for public channels and !start."""
        prefix = self._command_prefix
        starters = [
            f"{prefix}{name}"
            for name in self._starter_commands
            if name in self._commands and name not in self._disabled_commands
        ]
        if not starters:
            starters = [f"{prefix}net", f"{prefix}find"]
        return f"👋 Mesh bot. Try: {' '.join(starters)}\nDM {prefix}help for all cmds"

    def _full_help_text(self) -> str:
        """Full enabled-command list (best sent via DM)."""
        enabled_cmds = [
            name
            for name in sorted(self._commands.keys())
            if name not in self._disabled_commands
        ]
        cmd_list = " ".join(f"{self._command_prefix}{name}" for name in enabled_cmds)
        message = f"Cmds: {cmd_list}"
        if len(message.encode("utf-8")) > 220:
            message = message.encode("utf-8")[:217].decode("utf-8", errors="ignore")
            message = message.rstrip() + "..."
        return message

    def _cmd_start(self, ctx: CommandContext) -> str:
        """Handle !start — new-user onboarding tips."""
        return self._starter_help_text()

    def _cmd_help(self, ctx: CommandContext) -> str:
        """Handle !help — starter on channel, full list in DM."""
        want_full = ctx.is_dm or (
            bool(ctx.args) and ctx.args[0].lower() in {"all", "more", "full"}
        )
        if want_full:
            return self._full_help_text()
        return self._starter_help_text()

    def _cmd_nodes(self, ctx: CommandContext) -> str:
        """Handle !nodes command."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()

            # Total nodes in database (not archived)
            cursor.execute(
                "SELECT COUNT(*) as cnt FROM node_info WHERE COALESCE(archived, 0) = 0"
            )
            total_nodes = cursor.fetchone()["cnt"]

            # Nodes seen in last 15 minutes (online)
            fifteen_min_ago = time.time() - 900
            cursor.execute(
                """
                SELECT COUNT(DISTINCT from_node_id) as cnt
                FROM packet_history
                WHERE timestamp > ?
                """,
                (fifteen_min_ago,),
            )
            online_nodes = cursor.fetchone()["cnt"]

            # Nodes with position data (from POSITION_APP packets)
            cursor.execute(
                """
                SELECT COUNT(DISTINCT from_node_id) as cnt FROM packet_history
                WHERE portnum = 3 AND raw_payload IS NOT NULL
                """
            )
            with_position = cursor.fetchone()["cnt"]

            conn.close()

            return (
                f"📡 {total_nodes} nodes, {online_nodes} online, {with_position} w/pos"
            )
        except Exception as e:
            logger.error(f"Error in nodes command: {e}", exc_info=True)
            return "Node info unavailable"

    def _cmd_mystats(self, ctx: CommandContext) -> str:
        """Handle !mystats command - show requesting node's statistics."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            node_id = ctx.sender_id

            # Get node name
            cursor.execute(
                "SELECT long_name, short_name FROM node_info WHERE node_id = ?",
                (node_id,),
            )
            node_row = cursor.fetchone()
            node_name = (
                node_row["short_name"] or node_row["long_name"]
                if node_row
                else f"!{node_id:08x}"
            )
            if node_name and len(node_name) > 10:
                node_name = node_name[:10]

            # Get message counts (last 24h and 7d)
            one_day_ago = time.time() - 86400
            seven_days_ago = time.time() - (7 * 86400)

            cursor.execute(
                """
                SELECT COUNT(*) as cnt FROM packet_history
                WHERE from_node_id = ? AND timestamp > ?
                """,
                (node_id, one_day_ago),
            )
            msgs_24h = cursor.fetchone()["cnt"]

            cursor.execute(
                """
                SELECT COUNT(*) as cnt FROM packet_history
                WHERE from_node_id = ? AND timestamp > ?
                """,
                (node_id, seven_days_ago),
            )
            msgs_7d = cursor.fetchone()["cnt"]

            # Get average hop count (from hop_start - hop_limit when > 0)
            cursor.execute(
                """
                SELECT AVG(hop_start - hop_limit) as avg_hops
                FROM packet_history
                WHERE from_node_id = ? AND timestamp > ?
                AND hop_start IS NOT NULL AND hop_limit IS NOT NULL
                AND hop_start > hop_limit
                """,
                (node_id, seven_days_ago),
            )
            hop_row = cursor.fetchone()
            avg_hops = hop_row["avg_hops"] if hop_row and hop_row["avg_hops"] else 0

            # Get latest telemetry
            cursor.execute(
                """
                SELECT battery_level, voltage, uptime_seconds, channel_utilization
                FROM telemetry_data
                WHERE node_id = ?
                ORDER BY timestamp DESC LIMIT 1
                """,
                (node_id,),
            )
            telem = cursor.fetchone()

            # Calculate availability (% of 15-min windows with activity in last 24h)
            # 24 hours = 96 fifteen-minute windows
            cursor.execute(
                """
                SELECT COUNT(DISTINCT CAST(timestamp / 900 AS INTEGER)) as active_windows
                FROM packet_history
                WHERE from_node_id = ? AND timestamp > ?
                """,
                (node_id, one_day_ago),
            )
            active_windows = cursor.fetchone()["active_windows"]
            availability = min(100, int((active_windows / 96.0) * 100))

            conn.close()

            # Build concise response (fits in ~230 bytes)
            lines = [f"📊 {node_name}"]

            # Availability and messages
            lines.append(f"Avail: {availability}% | Msgs: {msgs_24h}/24h {msgs_7d}/7d")

            # Hops info
            if avg_hops > 0:
                lines.append(f"Avg hops: {avg_hops:.1f}")

            # Telemetry line
            if telem:
                telem_parts = []
                if telem["battery_level"] is not None:
                    telem_parts.append(f"🔋{telem['battery_level']}%")
                if telem["voltage"] is not None:
                    telem_parts.append(f"{telem['voltage']:.1f}V")
                if telem["uptime_seconds"] is not None:
                    uptime_h = telem["uptime_seconds"] // 3600
                    telem_parts.append(f"Up:{uptime_h}h")
                if telem["channel_utilization"] is not None:
                    telem_parts.append(f"ChUtil:{telem['channel_utilization']:.0f}%")
                if telem_parts:
                    lines.append(" ".join(telem_parts))

            return self._with_dm_tip(ctx, "\n".join(lines))

        except Exception as e:
            logger.error(f"Error in mystats command: {e}", exc_info=True)
            return "Stats unavailable"

    def _cmd_uptime(self, ctx: CommandContext) -> str:
        """Handle !uptime command."""
        if self._start_time is None:
            return "Uptime unknown"

        uptime_seconds = time.time() - self._start_time
        hours = int(uptime_seconds // 3600)
        minutes = int((uptime_seconds % 3600) // 60)
        seconds = int(uptime_seconds % 60)

        if hours > 0:
            return f"⏱️ Bot uptime: {hours}h {minutes}m {seconds}s"
        elif minutes > 0:
            return f"⏱️ Bot uptime: {minutes}m {seconds}s"
        else:
            return f"⏱️ Bot uptime: {seconds}s"

    def _cmd_whoami(self, ctx: CommandContext) -> str:
        """Handle !whoami command - detailed node info."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            node_id = ctx.sender_id

            # Get node info
            cursor.execute(
                """SELECT long_name, short_name, hw_model, role, primary_channel,
                   first_seen, last_updated
                   FROM node_info WHERE node_id = ?""",
                (node_id,),
            )
            node = cursor.fetchone()

            if not node:
                conn.close()
                return f"📋 !{node_id:08x} - No data"

            # Get latest telemetry
            cursor.execute(
                """SELECT battery_level, voltage, uptime_seconds
                   FROM telemetry_data WHERE node_id = ?
                   ORDER BY timestamp DESC LIMIT 1""",
                (node_id,),
            )
            telem = cursor.fetchone()
            conn.close()

            lines = [f"📋 {node['long_name'] or node['short_name'] or '?'}"]
            lines.append(f"ID: !{node_id:08x}")
            if node["hw_model"]:
                lines.append(f"HW: {node['hw_model']}")
            if node["role"]:
                lines.append(f"Role: {node['role']}")
            if telem and telem["uptime_seconds"]:
                hours = telem["uptime_seconds"] // 3600
                lines.append(f"Node up: {hours}h")

            return self._with_dm_tip(ctx, "\n".join(lines))
        except Exception as e:
            logger.error(f"Error in whoami: {e}", exc_info=True)
            return "Info unavailable"

    def _cmd_heard(self, ctx: CommandContext) -> str:
        """Handle !heard command - show who heard the requester."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            node_id = ctx.sender_id
            one_day_ago = time.time() - 86400

            # Find gateways that received packets from this node
            cursor.execute(
                """SELECT gateway_id, COUNT(*) as cnt, AVG(snr) as avg_snr,
                   MAX(timestamp) as last_ts
                   FROM packet_history
                   WHERE from_node_id = ? AND timestamp > ? AND gateway_id IS NOT NULL
                   GROUP BY gateway_id
                   ORDER BY cnt DESC LIMIT 5""",
                (node_id, one_day_ago),
            )
            rows = cursor.fetchall()
            conn.close()

            if not rows:
                return "👂 No gateways heard you in 24h"

            lines = ["👂 Heard by (24h):"]
            for row in rows:
                gw = row["gateway_id"] or "?"
                if len(gw) > 10:
                    gw = gw[-8:]
                snr = f"{row['avg_snr']:.1f}dB" if row["avg_snr"] else "?"
                lines.append(f"{gw}: {row['cnt']}pkts {snr}")

            return self._with_dm_tip(ctx, "\n".join(lines))
        except Exception as e:
            logger.error(f"Error in heard: {e}", exc_info=True)
            return "Heard data unavailable"

    def _neighbor_display_name(
        self,
        node_id: int | None,
        short_name: str | None = None,
        long_name: str | None = None,
        max_len: int = 22,
    ) -> str:
        """Prefer long name, append short name when it adds info."""
        long_clean = (long_name or "").strip()
        short_clean = (short_name or "").strip()
        if long_clean and short_clean and short_clean.lower() not in long_clean.lower():
            name = f"{long_clean} ({short_clean})"
        elif long_clean:
            name = long_clean
        elif short_clean:
            name = short_clean
        elif node_id is not None:
            name = f"!{node_id:08x}"
        else:
            name = "?"
        if len(name) > max_len:
            name = name[: max_len - 1] + "…"
        return name

    def _resolve_neighbors_subject(
        self, ctx: CommandContext, cursor
    ) -> tuple[int, str] | None:
        """Resolve !neighbors subject: requester, or optional name/hex arg."""
        if not ctx.args:
            return ctx.sender_id, "you"

        target = " ".join(ctx.args).strip().lower().replace("!", "")
        if not target:
            return ctx.sender_id, "you"

        if all(c in "0123456789abcdef" for c in target) and len(target) in (4, 8):
            try:
                if len(target) == 8:
                    node_id = int(target, 16)
                else:
                    cursor.execute(
                        """
                        SELECT node_id, short_name, long_name FROM node_info
                        WHERE printf('%08x', node_id) LIKE ?
                        LIMIT 1
                        """,
                        (f"%{target}",),
                    )
                    row = cursor.fetchone()
                    if not row:
                        return None
                    label = self._neighbor_display_name(
                        row["node_id"], row["short_name"], row["long_name"], max_len=18
                    )
                    return int(row["node_id"]), label
                cursor.execute(
                    "SELECT short_name, long_name FROM node_info WHERE node_id = ?",
                    (node_id,),
                )
                row = cursor.fetchone()
                label = self._neighbor_display_name(
                    node_id,
                    row["short_name"] if row else None,
                    row["long_name"] if row else None,
                    max_len=18,
                )
                return node_id, label
            except ValueError:
                pass

        cursor.execute(
            """
            SELECT node_id, short_name, long_name FROM node_info
            WHERE LOWER(short_name) LIKE ? OR LOWER(long_name) LIKE ?
            ORDER BY
              CASE
                WHEN LOWER(short_name) = ? THEN 0
                WHEN LOWER(long_name) = ? THEN 1
                ELSE 2
              END,
              last_updated DESC
            LIMIT 1
            """,
            (f"%{target}%", f"%{target}%", target, target),
        )
        row = cursor.fetchone()
        if not row:
            return None
        label = self._neighbor_display_name(
            row["node_id"], row["short_name"], row["long_name"], max_len=18
        )
        return int(row["node_id"]), label

    def _load_neighborinfo_neighbors(
        self, node_id: int
    ) -> tuple[list[dict[str, Any]], float | None]:
        """Load RF neighbors from the latest NeighborInfo packet."""
        try:
            from .neighbor_service import NeighborService

            data = NeighborService.get_node_neighbors(node_id)
        except Exception as e:
            logger.debug("NeighborInfo lookup failed for %s: %s", node_id, e)
            return [], None

        if not data.get("has_data") or not data.get("neighbors"):
            return [], data.get("last_report")

        neighbor_ids = [
            int(n["node_id"]) for n in data["neighbors"] if n.get("node_id")
        ]
        meta = self._neighbor_node_meta(neighbor_ids)
        rows: list[dict[str, Any]] = []
        for n in data["neighbors"]:
            nid = n.get("node_id")
            if not nid:
                continue
            info = meta.get(int(nid), {})
            rows.append(
                {
                    "node_id": int(nid),
                    "short_name": info.get("short_name"),
                    "long_name": info.get("long_name"),
                    "role": info.get("role"),
                    "avg_snr": n.get("snr"),
                    "cnt": None,
                    "last_ts": n.get("last_rx_time") or data.get("last_report"),
                }
            )
        rows.sort(
            key=lambda r: (
                r["avg_snr"] is not None,
                r["avg_snr"] if r["avg_snr"] is not None else -999,
            ),
            reverse=True,
        )
        return rows, data.get("last_report")

    def _neighbor_node_meta(self, node_ids: list[int]) -> dict[int, dict[str, Any]]:
        """Bulk-load short/long/role for neighbor display."""
        if not node_ids:
            return {}
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            placeholders = ",".join("?" * len(node_ids))
            cursor.execute(
                f"""
                SELECT node_id, short_name, long_name, role
                FROM node_info
                WHERE node_id IN ({placeholders})
                """,
                node_ids,
            )
            out = {
                int(row["node_id"]): {
                    "short_name": row["short_name"],
                    "long_name": row["long_name"],
                    "role": row["role"],
                }
                for row in cursor.fetchall()
            }
            conn.close()
            return out
        except Exception as e:
            logger.debug("Neighbor meta lookup failed: %s", e)
            return {}

    def _load_inferred_neighbors(
        self, node_id: int, cursor
    ) -> tuple[list[dict[str, Any]], str]:
        """Infer neighbors from recent relays, then direct 0-hop hearability."""
        one_day_ago = time.time() - 86400
        cursor.execute(
            """
            SELECT p.relay_node as node_id,
                   n.short_name, n.long_name, n.role,
                   AVG(p.snr) as avg_snr, COUNT(*) as cnt,
                   MAX(p.timestamp) as last_ts
            FROM packet_history p
            LEFT JOIN node_info n ON n.node_id = p.relay_node
            WHERE p.from_node_id = ? AND p.timestamp > ?
              AND p.relay_node IS NOT NULL AND p.relay_node != 0
              AND p.relay_node != ?
            GROUP BY p.relay_node
            ORDER BY avg_snr DESC
            LIMIT 8
            """,
            (node_id, one_day_ago, node_id),
        )
        rows = [dict(row) for row in cursor.fetchall()]
        if rows:
            return rows, "relay"

        cursor.execute(
            """
            SELECT p.from_node_id as node_id,
                   n.short_name, n.long_name, n.role,
                   AVG(p.snr) as avg_snr, COUNT(*) as cnt,
                   MAX(p.timestamp) as last_ts
            FROM packet_history p
            LEFT JOIN node_info n ON n.node_id = p.from_node_id
            WHERE p.timestamp > ?
              AND p.from_node_id IS NOT NULL
              AND p.from_node_id != ?
              AND p.snr IS NOT NULL
              AND p.hop_start IS NOT NULL
              AND p.hop_limit IS NOT NULL
              AND (p.hop_start - p.hop_limit) = 0
              AND COALESCE(n.archived, 0) = 0
            GROUP BY p.from_node_id
            ORDER BY avg_snr DESC
            LIMIT 8
            """,
            (one_day_ago, node_id),
        )
        return [dict(row) for row in cursor.fetchall()], "heard"

    def _format_neighbors_reply(
        self,
        *,
        subject_label: str,
        is_self: bool,
        source: str,
        rows: list[dict[str, Any]],
        report_ts: float | None,
    ) -> str:
        """Build a LoRa-friendly neighbors reply with long names."""
        whose = "Your" if is_self else f"{subject_label}"
        if source == "rf":
            header = f"📡 {whose} RF neighbors ({len(rows)})"
        elif source == "relay":
            header = f"📡 {whose} relay neighbors ({len(rows)})"
        else:
            header = f"📡 Near {subject_label if not is_self else 'you'} ({len(rows)})"

        if report_ts:
            age = time.time() - float(report_ts)
            if age < 3600:
                header += f" · {int(age / 60)}m"
            elif age < 86400:
                header += f" · {int(age / 3600)}h"
            else:
                header += f" · {int(age / 86400)}d"

        lines = [header + ":"]
        for row in rows[:6]:
            name = self._neighbor_display_name(
                row.get("node_id"),
                row.get("short_name"),
                row.get("long_name"),
                max_len=20,
            )
            snr_val = row.get("avg_snr")
            if snr_val is not None:
                snr = f"{float(snr_val):.0f}dB"
            else:
                snr = "?dB"

            extras: list[str] = []
            role = (row.get("role") or "").upper()
            if "ROUTER" in role:
                extras.append("rtr")
            elif "REPEATER" in role:
                extras.append("rptr")
            cnt = row.get("cnt")
            if cnt and source != "rf":
                extras.append(f"{int(cnt)}pk")

            suffix = f" {' '.join(extras)}" if extras else ""
            lines.append(f"{name} {snr}{suffix}")

        # Keep under tip budget (~220 bytes total with DM tip)
        while len("\n".join(lines).encode("utf-8")) > 195 and len(lines) > 2:
            lines.pop()
        return "\n".join(lines)

    def _cmd_neighbors(self, ctx: CommandContext) -> str:
        """Handle !neighbors [node] — RF neighbors with long names / SNR."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            subject = self._resolve_neighbors_subject(ctx, cursor)
            if subject is None:
                conn.close()
                query = " ".join(ctx.args).strip()
                return f"📡 Node '{query}' not found"

            node_id, subject_label = subject
            is_self = node_id == ctx.sender_id

            rf_rows, report_ts = self._load_neighborinfo_neighbors(node_id)
            if rf_rows:
                conn.close()
                text = self._format_neighbors_reply(
                    subject_label=subject_label,
                    is_self=is_self,
                    source="rf",
                    rows=rf_rows,
                    report_ts=report_ts,
                )
                return self._with_dm_tip(ctx, text)

            inferred, source = self._load_inferred_neighbors(node_id, cursor)
            conn.close()

            if not inferred:
                whose = "Your" if is_self else f"{subject_label}'s"
                return f"📡 {whose} neighbors unknown"

            text = self._format_neighbors_reply(
                subject_label=subject_label,
                is_self=is_self,
                source=source,
                rows=inferred,
                report_ts=inferred[0].get("last_ts"),
            )
            return self._with_dm_tip(ctx, text)
        except Exception as e:
            logger.error(f"Error in neighbors: {e}", exc_info=True)
            return "Neighbor data unavailable"

    def _cmd_find(self, ctx: CommandContext) -> str:
        """Handle !find <name> command - find node by name."""
        try:
            if not ctx.args:
                return "Usage: !find <name>"

            search = " ".join(ctx.args).lower()
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()

            cursor.execute(
                """SELECT node_id, long_name, short_name, last_updated
                   FROM node_info
                   WHERE (LOWER(long_name) LIKE ? OR LOWER(short_name) LIKE ?)
                   AND COALESCE(archived, 0) = 0
                   ORDER BY last_updated DESC LIMIT 3""",
                (f"%{search}%", f"%{search}%"),
            )
            rows = cursor.fetchall()
            conn.close()

            if not rows:
                return f"🔍 No nodes match '{search}'"

            lines = [f"🔍 Found {len(rows)}:"]
            for row in rows:
                name = row["short_name"] or row["long_name"] or "?"
                age = time.time() - row["last_updated"]
                if age < 3600:
                    age_str = f"{int(age / 60)}m"
                elif age < 86400:
                    age_str = f"{int(age / 3600)}h"
                else:
                    age_str = f"{int(age / 86400)}d"
                lines.append(f"{name} !{row['node_id']:08x} ({age_str})")

            return "\n".join(lines)
        except Exception as e:
            logger.error(f"Error in find: {e}", exc_info=True)
            return "Find failed"

    def _cmd_busy(self, ctx: CommandContext) -> str:
        """Handle !busy command - channel utilization."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            one_hour_ago = time.time() - 3600

            # Get average channel utilization from recent telemetry
            cursor.execute(
                """SELECT AVG(channel_utilization) as avg_util,
                   AVG(air_util_tx) as avg_tx,
                   COUNT(DISTINCT node_id) as node_cnt
                   FROM telemetry_data
                   WHERE timestamp > ? AND channel_utilization IS NOT NULL""",
                (one_hour_ago,),
            )
            row = cursor.fetchone()

            # Get packet rate
            cursor.execute(
                "SELECT COUNT(*) as cnt FROM packet_history WHERE timestamp > ?",
                (one_hour_ago,),
            )
            pkt_row = cursor.fetchone()
            conn.close()

            if not row or row["avg_util"] is None:
                return f"📊 {pkt_row['cnt']} pkts/h | No util data"

            return (
                f"📊 Channel: {row['avg_util']:.1f}% util\n"
                f"TX: {row['avg_tx']:.1f}% | {pkt_row['cnt']} pkts/h\n"
                f"From {row['node_cnt']} nodes"
            )
        except Exception as e:
            logger.error(f"Error in busy: {e}", exc_info=True)
            return "Busy data unavailable"

    def _cmd_lowbat(self, ctx: CommandContext) -> str:
        """Handle !lowbat command - low battery and solar at-risk nodes."""
        try:
            from ..database.connection import get_db_connection
            from ..power_analysis import get_solar_power_conditions

            conn = get_db_connection()
            cursor = conn.cursor()
            one_day_ago = time.time() - 86400

            # Get nodes with battery < 20% using most recent telemetry only
            cursor.execute(
                """SELECT t.node_id, n.short_name, n.long_name,
                   t.battery_level, t.voltage
                   FROM telemetry_data t
                   JOIN node_info n ON t.node_id = n.node_id
                   JOIN (
                       SELECT node_id, MAX(timestamp) as max_ts
                       FROM telemetry_data
                       WHERE timestamp > ? AND battery_level IS NOT NULL
                       GROUP BY node_id
                   ) latest ON t.node_id = latest.node_id AND t.timestamp = latest.max_ts
                   WHERE t.battery_level < 20 AND t.battery_level > 0
                   ORDER BY t.battery_level ASC LIMIT 5""",
                (one_day_ago,),
            )
            rows = cursor.fetchall()

            solar_at_risk = []
            try:
                conditions = get_solar_power_conditions(conn)
                solar_at_risk = (conditions.get("at_risk") or [])[:5]
            except Exception as solar_err:
                logger.debug(f"lowbat solar conditions skipped: {solar_err}")

            solar_wx_poor = []
            try:
                from ..solar_weather import get_opted_in_solar_forecasts

                for node in get_opted_in_solar_forecasts(conn):
                    if (
                        node.get("available")
                        and node.get("overall_condition") == "poor"
                    ):
                        solar_wx_poor.append(node)
                solar_wx_poor = solar_wx_poor[:3]
            except Exception as wx_err:
                logger.debug(f"lowbat solar weather skipped: {wx_err}")

            conn.close()

            if not rows and not solar_at_risk and not solar_wx_poor:
                return "🔋 No low battery nodes"

            lines: list[str] = []
            if rows:
                lines.append("🔋 Low battery:")
                for row in rows:
                    name = (
                        row["short_name"]
                        or row["long_name"]
                        or f"!{row['node_id']:08x}"
                    )
                    if len(name) > 10:
                        name = name[:10]
                    v = f"{row['voltage']:.1f}V" if row["voltage"] else ""
                    lines.append(f"{name}: {row['battery_level']}% {v}")

            if solar_at_risk:
                lines.append("☀️ Solar at risk:")
                for node in solar_at_risk:
                    name = node.get("short_name") or node.get("name") or "?"
                    if len(name) > 10:
                        name = name[:10]
                    issue = (node.get("issues") or ["degrading"])[0]
                    if len(issue) > 28:
                        issue = issue[:25] + "..."
                    lines.append(f"{name}: {issue}")

            if solar_wx_poor:
                lines.append("☁️ Poor solar wx:")
                for node in solar_wx_poor:
                    name = node.get("short_name") or node.get("name") or "?"
                    if len(name) > 10:
                        name = name[:10]
                    tomorrow = (
                        (node.get("solar_weather") or {}).get("forecast") or {}
                    ).get("tomorrow") or {}
                    label = tomorrow.get("condition_label") or "Poor"
                    lines.append(f"{name}: {label}")

            return "\n".join(lines)
        except Exception as e:
            logger.error(f"Error in lowbat: {e}", exc_info=True)
            return "Battery data unavailable"

    def _cmd_offline(self, ctx: CommandContext) -> str:
        """Handle !offline command - recently offline nodes."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            one_hour_ago = time.time() - 3600
            one_day_ago = time.time() - 86400

            # Nodes seen in last 24h but not in last hour
            cursor.execute(
                """SELECT n.node_id, n.short_name, n.long_name,
                   MAX(p.timestamp) as last_seen
                   FROM node_info n
                   JOIN packet_history p ON n.node_id = p.from_node_id
                   WHERE p.timestamp > ? AND p.timestamp < ?
                   AND COALESCE(n.archived, 0) = 0
                   GROUP BY n.node_id
                   ORDER BY last_seen DESC LIMIT 5""",
                (one_day_ago, one_hour_ago),
            )
            rows = cursor.fetchall()
            conn.close()

            if not rows:
                return "📴 No recently offline nodes"

            lines = ["📴 Offline (1-24h):"]
            for row in rows:
                name = row["short_name"] or row["long_name"] or f"!{row['node_id']:08x}"
                if len(name) > 12:
                    name = name[:12]
                age = time.time() - row["last_seen"]
                hours = int(age / 3600)
                lines.append(f"{name}: {hours}h ago")

            return "\n".join(lines)
        except Exception as e:
            logger.error(f"Error in offline: {e}", exc_info=True)
            return "Offline data unavailable"

    def _cmd_quality(self, ctx: CommandContext) -> str:
        """Handle !quality command - link quality for requester."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            node_id = ctx.sender_id
            one_day_ago = time.time() - 86400

            # Get SNR stats for this node's packets
            cursor.execute(
                """SELECT AVG(snr) as avg_snr, MIN(snr) as min_snr,
                   MAX(snr) as max_snr, COUNT(*) as pkt_cnt,
                   AVG(hop_start - hop_limit) as avg_hops
                   FROM packet_history
                   WHERE from_node_id = ? AND timestamp > ?
                   AND snr IS NOT NULL""",
                (node_id, one_day_ago),
            )
            row = cursor.fetchone()
            conn.close()

            if not row or row["pkt_cnt"] == 0:
                return "📶 No quality data in 24h"

            lines = ["📶 Your link quality (24h):"]
            lines.append(
                f"SNR: {row['avg_snr']:.1f}dB avg "
                f"({row['min_snr']:.0f}/{row['max_snr']:.0f})"
            )
            if row["avg_hops"] and row["avg_hops"] > 0:
                lines.append(f"Avg hops: {row['avg_hops']:.1f}")
            lines.append(f"Packets: {row['pkt_cnt']}")

            return self._with_dm_tip(ctx, "\n".join(lines))
        except Exception as e:
            logger.error(f"Error in quality: {e}", exc_info=True)
            return "Quality data unavailable"

    def _cmd_distance(self, ctx: CommandContext) -> str:
        """Handle !distance <node> command - distance to another node."""
        try:
            if not ctx.args:
                return "Usage: !distance <node>"

            import math

            from meshtastic.protobuf import mesh_pb2

            from ..database.connection import get_db_connection

            target = ctx.args[0].lower().replace("!", "")
            conn = get_db_connection()
            cursor = conn.cursor()

            # Helper to get latest position from POSITION_APP packets
            def get_position(node_id: int) -> tuple[float | None, float | None]:
                cursor.execute(
                    """SELECT raw_payload FROM packet_history
                       WHERE from_node_id = ? AND portnum = 3 AND raw_payload IS NOT NULL
                       ORDER BY timestamp DESC LIMIT 1""",
                    (node_id,),
                )
                row = cursor.fetchone()
                if not row:
                    return None, None
                try:
                    pos = mesh_pb2.Position()
                    pos.ParseFromString(row["raw_payload"])
                    lat = pos.latitude_i / 1e7 if pos.latitude_i else None
                    lon = pos.longitude_i / 1e7 if pos.longitude_i else None
                    return lat, lon
                except Exception:
                    return None, None

            # Get requester position
            src_lat, src_lon = get_position(ctx.sender_id)
            if not src_lat or not src_lon:
                conn.close()
                return "📍 Your position unknown"

            # Find target node
            target_id = None
            target_name = None
            if target.isalnum() and len(target) == 8:
                try:
                    target_id = int(target, 16)
                    cursor.execute(
                        "SELECT short_name FROM node_info WHERE node_id = ?",
                        (target_id,),
                    )
                    row = cursor.fetchone()
                    target_name = row["short_name"] if row else None
                except ValueError:
                    pass

            if target_id is None:
                cursor.execute(
                    """SELECT node_id, short_name FROM node_info
                       WHERE LOWER(short_name) LIKE ? OR LOWER(long_name) LIKE ?
                       LIMIT 1""",
                    (f"%{target}%", f"%{target}%"),
                )
                row = cursor.fetchone()
                if row:
                    target_id = row["node_id"]
                    target_name = row["short_name"]

            if not target_id:
                conn.close()
                return f"📍 Node '{target}' not found"

            dst_lat, dst_lon = get_position(target_id)
            conn.close()

            if not dst_lat or not dst_lon:
                return f"📍 {target_name or target} has no position"

            # Haversine formula
            lat1, lon1 = math.radians(src_lat), math.radians(src_lon)
            lat2, lon2 = math.radians(dst_lat), math.radians(dst_lon)
            dlat, dlon = lat2 - lat1, lon2 - lon1
            a = (
                math.sin(dlat / 2) ** 2
                + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
            )
            c = 2 * math.asin(math.sqrt(a))
            km = 6371 * c

            from ..utils.geo_utils import format_distance_for_unit

            name = target_name or f"!{target_id:08x}"
            # Mesh replies stay metric; web UI maps C/F → km/mi
            return f"📍 {name}: {format_distance_for_unit(km, 'C')}"

        except Exception as e:
            logger.error(f"Error in distance: {e}", exc_info=True)
            return "Distance calc failed"

    def _cmd_time(self, ctx: CommandContext) -> str:
        """Handle !time command - server time."""
        from datetime import datetime

        now = datetime.now()
        utc = datetime.utcnow()
        return f"🕐 {now.strftime('%Y-%m-%d %H:%M:%S')} (UTC: {utc.strftime('%H:%M')})"

    def _get_nearest_city(self, lat: float, lon: float) -> str | None:
        """Reverse geocode coordinates to get nearest city name using Nominatim."""
        import json
        import urllib.error
        import urllib.request

        try:
            # Use OpenStreetMap Nominatim for reverse geocoding
            url = f"https://nominatim.openstreetmap.org/reverse?format=json&lat={lat}&lon={lon}&zoom=10"
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "Malla/1.0 (Meshtastic Mesh Health Monitor)"},
            )
            with urllib.request.urlopen(req, timeout=2) as response:
                data = json.loads(response.read().decode())
                addr = data.get("address", {})
                # Try to get city, town, village, or county in order of preference
                city = (
                    addr.get("city")
                    or addr.get("town")
                    or addr.get("village")
                    or addr.get("municipality")
                    or addr.get("county")
                )
                return city
        except Exception:
            return None

    def _http_get_json(
        self,
        url: str,
        timeout: float = 3.0,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any] | None:
        """Fetch JSON from a URL with a short timeout."""
        import json
        import urllib.request

        try:
            req_headers = {"User-Agent": "Malla/1.0 (Meshtastic Mesh Bot)"}
            if headers:
                req_headers.update(headers)
            req = urllib.request.Request(url, headers=req_headers)
            with urllib.request.urlopen(req, timeout=timeout) as response:
                return json.loads(response.read().decode())
        except Exception as e:
            logger.debug("HTTP JSON fetch failed for %s: %s", url, e)
            return None

    @staticmethod
    def _normalize_nws_zip(zip_code: str) -> str:
        """Normalize to a 5-digit US ZIP, or empty if invalid."""
        import re

        compact = (zip_code or "").strip().replace(" ", "").replace("-", "")
        match = re.fullmatch(r"(\d{5})(\d{4})?", compact)
        if not match:
            return ""
        return match.group(1)

    @classmethod
    def _parse_hours(cls, value: Any) -> list[int] | None:
        """Parse hour config from int, list, or comma-separated string.

        Returns sorted unique hours 0-23, empty list if value is blank, or
        None if the value is present but invalid.
        """
        if value is None:
            return None
        if isinstance(value, bool):
            return None
        if isinstance(value, int):
            return [value] if 0 <= value <= 23 else None
        if isinstance(value, float) and value == int(value):
            hour = int(value)
            return [hour] if 0 <= hour <= 23 else None
        if isinstance(value, (list, tuple)):
            raw_parts = value
        else:
            text = str(value).strip()
            if not text:
                return []
            raw_parts = text.replace(";", ",").split(",")

        hours: list[int] = []
        for part in raw_parts:
            if part is None:
                continue
            token = str(part).strip()
            if not token:
                continue
            try:
                hour = int(token)
            except (TypeError, ValueError):
                return None
            if hour < 0 or hour > 23:
                return None
            hours.append(hour)
        # Preserve empty list (explicit clear) vs None (invalid)
        return sorted(set(hours))

    @classmethod
    def _coerce_hours(
        cls,
        value: Any = None,
        *,
        fallback: Any = None,
        default: list[int] | None = None,
    ) -> list[int]:
        """Coerce stored/API hour values with fallback and default."""
        parsed = cls._parse_hours(value)
        if parsed:
            return parsed
        if parsed is not None and value is not None and str(value).strip() == "":
            # Explicit empty → use default rather than leaving unset.
            return list(default or [0])
        fallback_parsed = cls._parse_hours(fallback)
        if fallback_parsed:
            return fallback_parsed
        return list(default or [0])

    @staticmethod
    def _slot_key(day: str, hour: int) -> str:
        return f"{day}:{hour:02d}"

    def _prune_sent_slots(self, slots: set[str], today: str) -> set[str]:
        """Keep only today's slot markers."""
        return {s for s in slots if isinstance(s, str) and s.startswith(f"{today}:")}

    def _next_due_hour(
        self, hours: list[int], now_hour: int, today: str, sent_slots: set[str]
    ) -> int | None:
        """Return the earliest configured hour that is due and not yet sent today."""
        for hour in sorted(set(hours)):
            if hour > now_hour:
                continue
            if self._slot_key(today, hour) in sent_slots:
                continue
            return hour
        return None

    def _wmo_weather_label(self, code: int | None) -> str:
        """Map WMO weather codes to short labels."""
        if code is None:
            return "Unknown"
        mapping = {
            0: "Clear",
            1: "Mainly clear",
            2: "Partly cloudy",
            3: "Overcast",
            45: "Fog",
            48: "Fog",
            51: "Drizzle",
            53: "Drizzle",
            55: "Drizzle",
            61: "Rain",
            63: "Rain",
            65: "Heavy rain",
            66: "Freezing rain",
            67: "Freezing rain",
            71: "Snow",
            73: "Snow",
            75: "Heavy snow",
            77: "Snow grains",
            80: "Showers",
            81: "Showers",
            82: "Heavy showers",
            85: "Snow showers",
            86: "Snow showers",
            95: "Thunder",
            96: "Thunder",
            99: "Thunder",
        }
        return mapping.get(int(code), "Weather")

    def _lookup_zip_location(self, zip_code: str) -> dict[str, Any] | None:
        """Resolve a postal/zip code to coordinates via Open-Meteo geocoding."""
        import re
        import urllib.parse

        compact = zip_code.replace(" ", "").replace("-", "")
        # Prefer US geocoding for 5-digit / ZIP+4 codes
        us_match = re.fullmatch(r"(\d{5})(\d{4})?", compact)
        if us_match:
            query = us_match.group(1)
            url = (
                "https://geocoding-api.open-meteo.com/v1/search"
                f"?name={query}&countryCode=US&count=1"
            )
        else:
            query = urllib.parse.quote(zip_code.strip())
            url = f"https://geocoding-api.open-meteo.com/v1/search?name={query}&count=1"

        data = self._http_get_json(url)
        if not data:
            return None
        results = data.get("results") or []
        if not results:
            return None
        place = results[0]
        return {
            "name": place.get("name") or zip_code,
            "admin1": place.get("admin1"),
            "country_code": place.get("country_code"),
            "latitude": place.get("latitude"),
            "longitude": place.get("longitude"),
        }

    def _fetch_wx_report(
        self, latitude: float, longitude: float
    ) -> dict[str, Any] | None:
        """Fetch a compact current weather report from Open-Meteo."""
        url = (
            "https://api.open-meteo.com/v1/forecast"
            f"?latitude={latitude}&longitude={longitude}"
            "&current=temperature_2m,relative_humidity_2m,weather_code,"
            "wind_speed_10m,precipitation"
            "&temperature_unit=fahrenheit&wind_speed_unit=mph"
            "&timezone=auto"
        )
        data = self._http_get_json(url)
        if not data:
            return None
        current = data.get("current") or {}
        if "temperature_2m" not in current:
            return None
        return current

    def _format_wx_report(
        self, zip_code: str, place: dict[str, Any], current: dict[str, Any]
    ) -> str:
        """Format a short LoRa-friendly weather report."""
        label = str(place.get("name") or zip_code)
        if len(label) > 16:
            label = label[:16]

        temp = current.get("temperature_2m")
        humidity = current.get("relative_humidity_2m")
        wind = current.get("wind_speed_10m")
        precip = current.get("precipitation")
        condition = self._wmo_weather_label(current.get("weather_code"))

        lines = [f"🌤️ {zip_code} {label}"]
        if temp is not None:
            lines.append(f"{float(temp):.0f}°F {condition}")
        else:
            lines.append(condition)

        extras: list[str] = []
        if wind is not None:
            extras.append(f"Wind {float(wind):.0f}mph")
        if humidity is not None:
            extras.append(f"RH {float(humidity):.0f}%")
        if precip is not None and float(precip) > 0:
            extras.append(f"Rain {float(precip):.1f}mm")
        if extras:
            lines.append(" | ".join(extras))

        message = "\n".join(lines)
        if len(message.encode("utf-8")) > 220:
            message = message.encode("utf-8")[:217].decode("utf-8", errors="ignore")
            message = message.rstrip() + "..."
        return message

    def _wmo_weather_label_short(self, code: int | None) -> str:
        """Shorter WMO labels for multi-day forecast lines."""
        if code is None:
            return "?"
        mapping = {
            0: "Clear",
            1: "Clear",
            2: "PCloudy",
            3: "Cloudy",
            45: "Fog",
            48: "Fog",
            51: "Drizzle",
            53: "Drizzle",
            55: "Drizzle",
            61: "Rain",
            63: "Rain",
            65: "HRain",
            66: "FzRain",
            67: "FzRain",
            71: "Snow",
            73: "Snow",
            75: "HSnow",
            77: "Snow",
            80: "Showers",
            81: "Showers",
            82: "HShower",
            85: "SnShwr",
            86: "SnShwr",
            95: "Thunder",
            96: "Thunder",
            99: "Thunder",
        }
        return mapping.get(int(code), "Wx")

    def _fetch_wx_forecast(
        self, latitude: float, longitude: float, days: int = 3
    ) -> dict[str, Any] | None:
        """Fetch a compact daily forecast from Open-Meteo."""
        day_count = max(1, min(int(days), 7))
        url = (
            "https://api.open-meteo.com/v1/forecast"
            f"?latitude={latitude}&longitude={longitude}"
            "&daily=weather_code,temperature_2m_max,temperature_2m_min,"
            "precipitation_sum,precipitation_probability_max"
            f"&forecast_days={day_count}"
            "&temperature_unit=fahrenheit&precipitation_unit=inch"
            "&timezone=auto"
        )
        data = self._http_get_json(url)
        if not data:
            return None
        daily = data.get("daily") or {}
        times = daily.get("time") or []
        if not times:
            return None
        return daily

    def _format_wx_day_line(
        self,
        date_str: str,
        weather_code: Any,
        temp_max: Any,
        temp_min: Any,
        precip_sum: Any,
        precip_prob: Any,
        *,
        today_label: str | None = None,
    ) -> str:
        """Format one compact forecast day line."""
        from datetime import datetime

        if today_label:
            day = today_label
        else:
            try:
                day = datetime.strptime(str(date_str)[:10], "%Y-%m-%d").strftime("%a")
            except ValueError:
                day = str(date_str)[:5]

        cond = self._wmo_weather_label_short(
            int(weather_code) if weather_code is not None else None
        )
        hi = f"{float(temp_max):.0f}" if temp_max is not None else "?"
        lo = f"{float(temp_min):.0f}" if temp_min is not None else "?"
        line = f"{day} {cond} {hi}/{lo}"

        extras: list[str] = []
        try:
            if precip_prob is not None and float(precip_prob) >= 30:
                extras.append(f"{float(precip_prob):.0f}%")
        except (TypeError, ValueError):
            pass
        try:
            if precip_sum is not None and float(precip_sum) >= 0.05:
                extras.append(f"{float(precip_sum):.1f}\"")
        except (TypeError, ValueError):
            pass
        if extras:
            line += " " + " ".join(extras)
        return line

    def _format_wx_forecast_messages(
        self,
        zip_code: str,
        place: dict[str, Any],
        daily: dict[str, Any],
        *,
        max_days: int = 3,
        max_bytes: int = 220,
        max_messages: int = 2,
    ) -> list[str]:
        """Build 1–2 LoRa-sized forecast messages from Open-Meteo daily data."""
        label = str(place.get("name") or zip_code)
        if len(label) > 14:
            label = label[:14]

        times = list(daily.get("time") or [])[:max_days]
        codes = list(daily.get("weather_code") or [])
        highs = list(daily.get("temperature_2m_max") or [])
        lows = list(daily.get("temperature_2m_min") or [])
        precip = list(daily.get("precipitation_sum") or [])
        probs = list(daily.get("precipitation_probability_max") or [])

        day_lines: list[str] = []
        for i, date_str in enumerate(times):
            day_lines.append(
                self._format_wx_day_line(
                    date_str,
                    codes[i] if i < len(codes) else None,
                    highs[i] if i < len(highs) else None,
                    lows[i] if i < len(lows) else None,
                    precip[i] if i < len(precip) else None,
                    probs[i] if i < len(probs) else None,
                    today_label="Today" if i == 0 else None,
                )
            )

        if not day_lines:
            return []

        header = f"🌤️ FCST {zip_code} {label}"
        # Prefer a single message; spill remaining days into a 2nd if needed.
        messages: list[str] = []
        current_lines = [header]
        for line in day_lines:
            candidate = "\n".join([*current_lines, line])
            if (
                len(candidate.encode("utf-8")) > max_bytes
                and len(current_lines) > 1
                and len(messages) < max_messages - 1
            ):
                messages.append("\n".join(current_lines))
                current_lines = [line]
            elif len(candidate.encode("utf-8")) > max_bytes and len(current_lines) == 1:
                # Header alone + this line still too big: truncate line.
                budget = max_bytes - len((header + "\n").encode("utf-8"))
                truncated = line.encode("utf-8")[: max(0, budget - 3)].decode(
                    "utf-8", errors="ignore"
                ).rstrip()
                current_lines = [header, truncated + "..."]
            else:
                current_lines.append(line)
        if current_lines:
            msg = "\n".join(current_lines)
            if len(msg.encode("utf-8")) > max_bytes:
                msg = msg.encode("utf-8")[: max_bytes - 3].decode(
                    "utf-8", errors="ignore"
                ).rstrip() + "..."
            messages.append(msg)
        return messages[:max_messages]

    def _resolve_daily_wx_zip(self, zip_arg: str = "") -> str:
        """Resolve ZIP for forecast: arg → daily_wx_zip → nws_alert_zip."""
        if zip_arg:
            return self._normalize_nws_zip(zip_arg)
        if self._daily_wx_zip:
            return self._normalize_nws_zip(self._daily_wx_zip)
        if self._nws_alert_zip:
            return self._normalize_nws_zip(self._nws_alert_zip)
        return ""

    def _build_daily_wx_forecast(self, zip_code: str | None = None) -> list[str] | None:
        """Build compact daily forecast message(s) for a ZIP."""
        zip5 = self._resolve_daily_wx_zip(zip_code or "")
        if not zip5:
            return None
        place = self._lookup_zip_location(zip5)
        if (
            not place
            or place.get("latitude") is None
            or place.get("longitude") is None
        ):
            return None
        daily = self._fetch_wx_forecast(
            float(place["latitude"]),
            float(place["longitude"]),
            days=self._daily_wx_days,
        )
        if not daily:
            return None
        messages = self._format_wx_forecast_messages(
            zip5, place, daily, max_days=self._daily_wx_days
        )
        return messages or None

    def _cmd_fcst(self, ctx: CommandContext) -> str:
        """Handle !fcst - show the daily weather forecast on demand."""
        try:
            zip_arg = " ".join(ctx.args).strip() if ctx.args else ""
            zip5 = self._resolve_daily_wx_zip(zip_arg)
            if not zip5:
                return (
                    f"Usage: {self._command_prefix}fcst <zip>  "
                    "(or set Daily WX ZIP in Mesh Admin)"
                )
            messages = self._build_daily_wx_forecast(zip5)
            if not messages:
                return "🌤️ Forecast unavailable"
            # Command replies are a single string; join with blank line if 2 parts.
            text = "\n".join(messages)
            if len(text.encode("utf-8")) > 220 and len(messages) > 1:
                # Prefer first message alone for on-demand reply budget.
                text = messages[0]
            if len(text.encode("utf-8")) > 220:
                text = text.encode("utf-8")[:217].decode(
                    "utf-8", errors="ignore"
                ).rstrip() + "..."
            return text
        except Exception as e:
            logger.error(f"Error in fcst command: {e}", exc_info=True)
            return "🌤️ Forecast unavailable"

    def _daily_wx_tz(self):
        """Return the ZoneInfo used for daily weather forecast scheduling."""
        from zoneinfo import ZoneInfo

        try:
            return ZoneInfo(self._daily_wx_timezone or "UTC")
        except Exception:
            logger.warning(
                "Invalid daily wx timezone %r; falling back to UTC",
                self._daily_wx_timezone,
            )
            return ZoneInfo("UTC")

    def _daily_wx_now(self):
        """Current datetime in the configured daily weather timezone."""
        from datetime import datetime

        return datetime.now(self._daily_wx_tz())

    def _maybe_send_daily_wx(self) -> None:
        """Send weather forecast for each due hour slot (at most one per loop)."""
        if not self._daily_wx_enabled or not self._enabled:
            return

        zip5 = self._resolve_daily_wx_zip()
        if not zip5:
            return

        wx_now = self._daily_wx_now()
        today = wx_now.strftime("%Y-%m-%d")
        self._daily_wx_sent_slots = self._prune_sent_slots(
            self._daily_wx_sent_slots, today
        )
        due_hour = self._next_due_hour(
            self._daily_wx_hours or [7],
            wx_now.hour,
            today,
            self._daily_wx_sent_slots,
        )
        if due_hour is None:
            return

        messages = self._build_daily_wx_forecast(zip5)
        if not messages:
            return

        slot = self._slot_key(today, due_hour)
        self._daily_wx_sent_slots.add(slot)
        self._persist_setting(
            "daily_wx_sent_slots", sorted(self._daily_wx_sent_slots)
        )
        for text in messages[:2]:
            self.queue_message(
                text=text,
                destination=0xFFFFFFFF,
                channel_index=self._respond_channel_index,
                priority=BotMessagePriority.LOW,
            )
        self._log_activity(
            "daily_wx",
            {
                "date": today,
                "hour": due_hour,
                "hours": list(self._daily_wx_hours),
                "timezone": self._daily_wx_timezone,
                "zip": zip5,
                "parts": len(messages[:2]),
            },
        )
        logger.info(
            "Queued daily weather forecast for %s %02d:00 %s ZIP %s (%d msg)",
            today,
            due_hour,
            self._daily_wx_timezone,
            zip5,
            len(messages[:2]),
        )

    def send_daily_wx_now(self) -> dict[str, Any]:
        """Manually queue the daily weather forecast (does not consume a schedule slot)."""
        zip5 = self._resolve_daily_wx_zip()
        if not zip5:
            return {
                "success": False,
                "error": "Set daily_wx_zip (or nws_alert_zip) first",
            }
        messages = self._build_daily_wx_forecast(zip5)
        if not messages:
            return {"success": False, "error": "Forecast unavailable"}
        for text in messages[:2]:
            self.queue_message(
                text=text,
                destination=0xFFFFFFFF,
                channel_index=self._respond_channel_index,
                priority=BotMessagePriority.LOW,
            )
        self._log_activity(
            "daily_wx_manual",
            {"zip": zip5, "parts": len(messages[:2])},
        )
        return {
            "success": True,
            "message": f"Weather forecast queued ({len(messages[:2])} message(s))",
            "parts": len(messages[:2]),
        }

    def _fetch_nws_alerts(
        self, latitude: float, longitude: float
    ) -> list[dict[str, Any]] | None:
        """Fetch active NWS alerts for a lat/lon point. None = request failed."""
        url = (
            "https://api.weather.gov/alerts/active"
            f"?point={latitude:.4f},{longitude:.4f}"
        )
        data = self._http_get_json(
            url,
            timeout=8.0,
            headers={
                "User-Agent": "MallaMeshBot/1.0 (https://github.com/RootPathFinder/malla)",
                "Accept": "application/geo+json",
            },
        )
        if data is None:
            return None

        severity_rank = {
            "Extreme": 0,
            "Severe": 1,
            "Moderate": 2,
            "Minor": 3,
            "Unknown": 4,
        }
        alerts: list[dict[str, Any]] = []
        for feature in data.get("features") or []:
            props = feature.get("properties") or {}
            status = str(props.get("status") or "Actual")
            if status != "Actual":
                continue
            event = str(props.get("event") or "").strip()
            if not event or "test" in event.lower():
                continue
            alert_id = str(props.get("id") or feature.get("id") or "").strip()
            if not alert_id:
                continue
            alerts.append(
                {
                    "id": alert_id,
                    "event": event,
                    "severity": str(props.get("severity") or "Unknown"),
                    "urgency": str(props.get("urgency") or ""),
                    "certainty": str(props.get("certainty") or ""),
                    "headline": str(props.get("headline") or ""),
                    "area": str(props.get("areaDesc") or ""),
                    "expires": str(props.get("expires") or ""),
                    "ends": str(props.get("ends") or ""),
                }
            )

        alerts.sort(
            key=lambda a: (
                severity_rank.get(a["severity"], 9),
                a["event"],
                a["id"],
            )
        )
        return alerts

    def _get_nws_alerts_for_zip(self, zip_code: str) -> list[dict[str, Any]] | None:
        """Resolve ZIP and fetch NWS alerts. None on lookup/API failure."""
        zip5 = self._normalize_nws_zip(zip_code)
        if not zip5:
            return []
        place = self._lookup_zip_location(zip5)
        if not place or place.get("latitude") is None or place.get("longitude") is None:
            return None
        country = str(place.get("country_code") or "").upper()
        if country and country != "US":
            return []
        return self._fetch_nws_alerts(
            float(place["latitude"]), float(place["longitude"])
        )

    @staticmethod
    def _format_nws_expires(expires: str) -> str:
        """Compact expiry time for LoRa (e.g. '8PM PDT' or 'Jul 22 8PM')."""
        if not expires:
            return ""
        try:
            from datetime import datetime

            # NWS uses offset-aware ISO8601
            dt = datetime.fromisoformat(expires)
            hour12 = dt.strftime("%I").lstrip("0") or "12"
            ampm = dt.strftime("%p")
            tz = dt.tzname() or ""
            # Same calendar day → time only; otherwise include month/day
            now_local = datetime.now(dt.tzinfo) if dt.tzinfo else datetime.now()
            if dt.date() == now_local.date():
                stamp = f"{hour12}{ampm}"
            else:
                stamp = f"{dt.strftime('%b')} {dt.day} {hour12}{ampm}"
            if tz:
                stamp = f"{stamp} {tz}"
            return stamp
        except Exception:
            return expires[:16]

    def _format_nws_alert(self, zip_code: str, alert: dict[str, Any]) -> str:
        """Format one NWS alert for a LoRa broadcast (≤220 bytes)."""
        zip5 = self._normalize_nws_zip(zip_code) or zip_code
        event = str(alert.get("event") or "Weather Alert")
        if len(event) > 40:
            event = event[:37] + "..."

        until = self._format_nws_expires(
            str(alert.get("ends") or alert.get("expires") or "")
        )
        area = str(alert.get("area") or "")
        # First area segment only, truncated
        if ";" in area:
            area = area.split(";", 1)[0].strip()
        if len(area) > 36:
            area = area[:33] + "..."

        lines = [f"⚠️ NWS {zip5}", event]
        if until:
            lines.append(f"Until {until}")
        if area:
            lines.append(area)

        message = "\n".join(lines)
        if len(message.encode("utf-8")) > 220:
            message = message.encode("utf-8")[:217].decode("utf-8", errors="ignore")
            message = message.rstrip() + "..."
        return message

    def _format_nws_alerts_summary(
        self, zip_code: str, alerts: list[dict[str, Any]]
    ) -> str:
        """On-demand summary of active alerts for !wx alerts."""
        zip5 = self._normalize_nws_zip(zip_code) or zip_code
        if not alerts:
            return f"⚠️ NWS {zip5}: no active alerts"

        lines = [f"⚠️ NWS {zip5} ({len(alerts)}):"]
        for alert in alerts[:4]:
            event = str(alert.get("event") or "Alert")
            until = self._format_nws_expires(
                str(alert.get("ends") or alert.get("expires") or "")
            )
            entry = event if not until else f"{event} til {until}"
            if len(entry) > 48:
                entry = entry[:45] + "..."
            candidate = "\n".join([*lines, entry])
            if len(candidate.encode("utf-8")) > 220:
                omitted = len(alerts) - (len(lines) - 1)
                if omitted > 0:
                    lines.append(f"+{omitted} more")
                break
            lines.append(entry)
        else:
            if len(alerts) > 4:
                lines.append(f"+{len(alerts) - 4} more")

        message = "\n".join(lines)
        if len(message.encode("utf-8")) > 220:
            message = message.encode("utf-8")[:217].decode("utf-8", errors="ignore")
            message = message.rstrip() + "..."
        return message

    def _persist_nws_known_alert_ids(self) -> None:
        """Persist known NWS alert IDs (capped) so restarts don't rebroadcast."""
        # Keep most recent-ish ids; set is unordered so sort for stability.
        ids = sorted(self._nws_known_alert_ids)[-80:]
        self._nws_known_alert_ids = set(ids)
        self._persist_setting("nws_known_alert_ids", ids)

    def _reset_nws_alert_baseline(self) -> None:
        """Clear known IDs so the next poll baselines without broadcasting."""
        self._nws_known_alert_ids = set()
        self._nws_alert_ids_seeded = False
        self._persist_setting("nws_known_alert_ids", [])

    def _maybe_send_nws_alerts(self) -> None:
        """Poll NWS for new alerts at the configured ZIP and broadcast newcomers."""
        if not self._nws_alert_enabled or not self._enabled:
            return

        zip5 = self._normalize_nws_zip(self._nws_alert_zip)
        if not zip5:
            return

        now = time.time()
        interval_seconds = max(5, int(self._nws_alert_interval_minutes)) * 60
        if now - self._last_nws_alert_check < interval_seconds:
            return

        self._last_nws_alert_check = now
        self._persist_setting("last_nws_alert_check", now)

        alerts = self._get_nws_alerts_for_zip(zip5)
        if alerts is None:
            logger.debug("NWS alert poll failed for ZIP %s", zip5)
            return

        current_ids = {a["id"] for a in alerts}

        if not self._nws_alert_ids_seeded:
            # Baseline existing alerts — only broadcast ones that appear later.
            self._nws_known_alert_ids = current_ids
            self._nws_alert_ids_seeded = True
            self._persist_nws_known_alert_ids()
            logger.info(
                "NWS alert baseline for ZIP %s: %d active (no broadcast)",
                zip5,
                len(current_ids),
            )
            return

        new_alerts = [a for a in alerts if a["id"] not in self._nws_known_alert_ids]
        # Drop expired; add anything we are about to announce.
        self._nws_known_alert_ids = current_ids | {a["id"] for a in new_alerts}
        self._persist_nws_known_alert_ids()

        if not new_alerts:
            return

        # Cap broadcasts per poll to avoid flooding the mesh channel.
        for alert in new_alerts[:2]:
            message = self._format_nws_alert(zip5, alert)
            self.queue_message(
                text=message,
                destination=0xFFFFFFFF,
                channel_index=self._respond_channel_index,
                priority=BotMessagePriority.NORMAL,
            )
            self._log_activity(
                "nws_alert",
                {
                    "zip": zip5,
                    "event": alert.get("event"),
                    "id": alert.get("id"),
                    "severity": alert.get("severity"),
                },
            )
            logger.info("Queued NWS alert for ZIP %s: %s", zip5, alert.get("event"))

    def _cmd_wx(self, ctx: CommandContext) -> str:
        """Handle !wx <zip>, !wx alerts [zip], or !wx sensors."""
        try:
            if not ctx.args:
                return (
                    f"Usage: {self._command_prefix}wx <zip>  (or alerts [zip], sensors)"
                )

            first = ctx.args[0].lower()
            if first == "sensors":
                return self._cmd_wx_sensors(ctx)

            if first in ("alerts", "alert", "nws"):
                zip_arg = " ".join(ctx.args[1:]).strip() if len(ctx.args) > 1 else ""
                zip5 = (
                    self._normalize_nws_zip(zip_arg)
                    if zip_arg
                    else self._normalize_nws_zip(self._nws_alert_zip)
                )
                if not zip5:
                    return (
                        f"Usage: {self._command_prefix}wx alerts <zip>  "
                        "(or set NWS ZIP in Mesh Admin)"
                    )
                alerts = self._get_nws_alerts_for_zip(zip5)
                if alerts is None:
                    return "⚠️ NWS alerts unavailable"
                return self._format_nws_alerts_summary(zip5, alerts)

            zip_code = " ".join(ctx.args).strip().upper()
            # Allow common postal formats: 90210, 90210-1234, M5V 2T6
            compact = zip_code.replace(" ", "").replace("-", "")
            if (
                len(compact) < 3
                or len(compact) > 10
                or not any(c.isalnum() for c in compact)
            ):
                return f"Usage: {self._command_prefix}wx <zip>"

            place = self._lookup_zip_location(zip_code)
            if (
                not place
                or place.get("latitude") is None
                or place.get("longitude") is None
            ):
                return f"🌤️ Zip '{zip_code}' not found"

            current = self._fetch_wx_report(
                float(place["latitude"]), float(place["longitude"])
            )
            if not current:
                return "🌤️ Weather unavailable"

            return self._format_wx_report(zip_code, place, current)
        except Exception as e:
            logger.error(f"WX command error: {e}", exc_info=True)
            return "🌤️ Weather unavailable"

    def _cmd_wx_sensors(self, ctx: CommandContext) -> str:
        """Show recent mesh environment sensor readings."""
        try:
            from meshtastic.protobuf import mesh_pb2, telemetry_pb2

            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            six_hours_ago = time.time() - 21600  # 6 hours for better coverage

            # Get recent TELEMETRY_APP packets and parse for environment data
            cursor.execute(
                """SELECT ph.from_node_id, ph.raw_payload, ph.timestamp, n.short_name
                   FROM packet_history ph
                   LEFT JOIN node_info n ON ph.from_node_id = n.node_id
                   WHERE ph.portnum = 67 AND ph.raw_payload IS NOT NULL
                   AND ph.timestamp > ?
                   ORDER BY ph.timestamp DESC LIMIT 50""",
                (six_hours_ago,),
            )
            rows = cursor.fetchall()

            # Parse and find environment readings
            env_readings: list[dict] = []
            seen_nodes: set[int] = set()

            for row in rows:
                node_id = row["from_node_id"]
                if node_id in seen_nodes:
                    continue  # Only show most recent per node

                try:
                    tel = telemetry_pb2.Telemetry()
                    tel.ParseFromString(row["raw_payload"])
                    if tel.HasField("environment_metrics"):
                        env = tel.environment_metrics
                        # Only include if has meaningful data
                        if env.temperature != 0 or env.relative_humidity != 0:
                            seen_nodes.add(node_id)
                            env_readings.append(
                                {
                                    "node_id": node_id,
                                    "name": row["short_name"] or f"!{node_id:08x}",
                                    "temp": env.temperature,
                                    "humidity": env.relative_humidity,
                                    "pressure": env.barometric_pressure,
                                }
                            )
                            if len(env_readings) >= 3:
                                break
                except Exception:
                    continue

            if not env_readings:
                conn.close()
                return "🌡️ No weather sensors active"

            # Look up position for each node to get city name
            node_cities: dict[int, str | None] = {}
            for reading in env_readings:
                node_id = reading["node_id"]
                # Get most recent position for this node
                cursor.execute(
                    """SELECT raw_payload FROM packet_history
                       WHERE from_node_id = ? AND portnum = 3
                       AND raw_payload IS NOT NULL
                       ORDER BY timestamp DESC LIMIT 1""",
                    (node_id,),
                )
                pos_row = cursor.fetchone()
                if pos_row:
                    try:
                        pos = mesh_pb2.Position()
                        pos.ParseFromString(pos_row["raw_payload"])
                        if pos.latitude_i != 0 and pos.longitude_i != 0:
                            lat = pos.latitude_i / 1e7
                            lon = pos.longitude_i / 1e7
                            city = self._get_nearest_city(lat, lon)
                            node_cities[node_id] = city
                    except Exception:
                        pass

            conn.close()

            lines = ["🌡️ Mesh sensors:"]
            for r in env_readings:
                name = r["name"]
                if len(name) > 8:
                    name = name[:8]
                parts = []
                if r["temp"] != 0:
                    temp_f = r["temp"] * 9 / 5 + 32
                    parts.append(f"{temp_f:.1f}°F")
                if r["humidity"] != 0:
                    parts.append(f"{r['humidity']:.0f}%RH")
                if r["pressure"] != 0:
                    parts.append(f"{r['pressure']:.0f}hPa")
                if parts:
                    city = node_cities.get(r["node_id"])
                    location = f" ({city})" if city else ""
                    lines.append(f"{name}{location}: {' '.join(parts)}")

            return "\n".join(lines) if len(lines) > 1 else "🌡️ No readings"

        except Exception as e:
            logger.error(f"Weather sensor data error: {e}", exc_info=True)
            return "🌡️ Weather data unavailable"

    def _cmd_lastseen(self, ctx: CommandContext) -> str:
        """Handle !lastseen <node> command - when was node last active."""
        try:
            if not ctx.args:
                return "Usage: !lastseen <node>"

            from ..database.connection import get_db_connection

            target = " ".join(ctx.args).lower().replace("!", "")
            conn = get_db_connection()
            cursor = conn.cursor()

            # Find node
            if len(target) == 8 and all(c in "0123456789abcdef" for c in target):
                try:
                    target_id = int(target, 16)
                    cursor.execute(
                        """SELECT n.node_id, n.short_name, n.long_name,
                           MAX(p.timestamp) as last_seen
                           FROM node_info n
                           LEFT JOIN packet_history p ON n.node_id = p.from_node_id
                           WHERE n.node_id = ?
                           GROUP BY n.node_id""",
                        (target_id,),
                    )
                except ValueError:
                    pass
            else:
                cursor.execute(
                    """SELECT n.node_id, n.short_name, n.long_name,
                       MAX(p.timestamp) as last_seen
                       FROM node_info n
                       LEFT JOIN packet_history p ON n.node_id = p.from_node_id
                       WHERE LOWER(n.short_name) LIKE ? OR LOWER(n.long_name) LIKE ?
                       GROUP BY n.node_id LIMIT 1""",
                    (f"%{target}%", f"%{target}%"),
                )

            row = cursor.fetchone()
            conn.close()

            if not row:
                return f"👁️ '{target}' not found"

            name = row["short_name"] or row["long_name"] or f"!{row['node_id']:08x}"
            if not row["last_seen"]:
                return f"👁️ {name}: never seen"

            age = time.time() - row["last_seen"]
            if age < 60:
                age_str = f"{int(age)}s ago"
            elif age < 3600:
                age_str = f"{int(age / 60)}m ago"
            elif age < 86400:
                age_str = f"{int(age / 3600)}h ago"
            else:
                age_str = f"{int(age / 86400)}d ago"

            return f"👁️ {name}: {age_str}"

        except Exception as e:
            logger.error(f"Error in lastseen: {e}", exc_info=True)
            return "Lastseen failed"

    def _cmd_top(self, ctx: CommandContext) -> str:
        """Handle !top command - most active nodes this week."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            one_week_ago = time.time() - (7 * 86400)

            cursor.execute(
                """SELECT p.from_node_id, n.short_name, n.long_name,
                   COUNT(*) as pkt_cnt
                   FROM packet_history p
                   JOIN node_info n ON p.from_node_id = n.node_id
                   WHERE p.timestamp > ?
                   GROUP BY p.from_node_id
                   ORDER BY pkt_cnt DESC LIMIT 5""",
                (one_week_ago,),
            )
            rows = cursor.fetchall()
            conn.close()

            if not rows:
                return "🏆 No activity this week"

            lines = ["🏆 Top nodes (7d):"]
            for i, row in enumerate(rows, 1):
                name = (
                    row["short_name"]
                    or row["long_name"]
                    or f"!{row['from_node_id']:08x}"
                )
                if len(name) > 12:
                    name = name[:12]
                lines.append(f"{i}. {name}: {row['pkt_cnt']} pkts")

            return "\n".join(lines)

        except Exception as e:
            logger.error(f"Error in top: {e}", exc_info=True)
            return "Top data unavailable"

    # =========================================================================
    # Channel Directory Commands
    # =========================================================================

    _CHANNEL_DIR_MAX_BYTES = 220

    def _format_channel_directory_messages(
        self,
        channels: list[dict[str, Any]],
        *,
        include_keys: bool = True,
        numbered: bool = True,
    ) -> list[str]:
        """Build one or more verbose channel-directory ads under the LoRa budget.

        Prefer name + key + short description. Avoid Meshtastic share links —
        they have wiped existing channels on some iOS clients.
        """
        if not channels:
            return []

        prefix = self._command_prefix
        header = "📻 Community channels\nAdd in Meshtastic with name + key:"
        footer = f"{prefix}channelinfo <name> for details"

        blocks: list[str] = []
        for i, ch in enumerate(channels, 1):
            name = str(ch.get("channel_name") or "").strip()
            if not name:
                continue
            psk = str(ch.get("psk") or "AQ==").strip() or "AQ=="
            desc = " ".join(str(ch.get("description") or "").split())
            if len(desc) > 48:
                desc = desc[:45] + "..."

            lines = [f"{i}) {name}" if numbered else f"• {name}"]
            if include_keys:
                lines.append(f"Key: {psk}")
            if desc:
                lines.append(desc)
            blocks.append("\n".join(lines))

        if not blocks:
            return []

        def _byte_len(value: str) -> int:
            return len(value.encode("utf-8"))

        def _build(
            parts: list[str], *, more: int = 0, with_footer: bool = False
        ) -> str:
            body = header + "\n" + "\n".join(parts)
            if more > 0:
                body += f"\n(+{more} more)"
            if with_footer:
                body += "\n" + footer
            return body

        messages: list[str] = []
        page: list[str] = []
        idx = 0
        while idx < len(blocks):
            block = blocks[idx]
            remaining_after = len(blocks) - idx - 1
            trial = _build(
                [*page, block],
                more=0 if remaining_after == 0 else remaining_after,
                with_footer=remaining_after == 0,
            )
            if _byte_len(trial) <= self._CHANNEL_DIR_MAX_BYTES:
                page.append(block)
                idx += 1
                continue

            if page:
                left = len(blocks) - idx
                flushed = _build(page, more=left, with_footer=False)
                if _byte_len(flushed) > self._CHANNEL_DIR_MAX_BYTES:
                    flushed = _build(page, more=0, with_footer=False)
                messages.append(flushed)
                page = []
                continue

            # Lone block still too big — drop description, then key if needed.
            lines = block.split("\n")
            trimmed = block
            for cut in range(len(lines) - 1, 0, -1):
                trimmed = "\n".join(lines[:cut])
                trial = _build(
                    [trimmed],
                    more=remaining_after,
                    with_footer=remaining_after == 0,
                )
                if _byte_len(trial) <= self._CHANNEL_DIR_MAX_BYTES:
                    break
            messages.append(
                _build(
                    [trimmed],
                    more=remaining_after,
                    with_footer=remaining_after == 0,
                )
            )
            idx += 1

        if page:
            messages.append(_build(page, more=0, with_footer=True))

        return messages

    def _cmd_channels(self, ctx: CommandContext) -> str:
        """Handle !channels command - list community channels."""
        try:
            from ..database.channel_directory_repository import (
                ChannelDirectoryRepository,
            )

            channels = ChannelDirectoryRepository.get_all_channels(active_only=True)
            if not channels:
                return (
                    "📻 No community channels yet.\n"
                    f"Register with {self._command_prefix}addchannel <name> <key> [desc]"
                )

            messages = self._format_channel_directory_messages(channels)
            if not messages:
                return "📻 No community channels yet."

            # Command replies are a single packet; prefer the first page and
            # point at channelinfo / chanurl for the rest.
            if len(messages) == 1:
                return messages[0]

            prefix = self._command_prefix
            first = messages[0]
            note = f"\n…more: {prefix}chanurl # or {prefix}channelinfo <name>"
            if len((first + note).encode("utf-8")) <= self._CHANNEL_DIR_MAX_BYTES:
                return first + note
            return first
        except Exception as e:
            logger.error(f"Error in channels command: {e}", exc_info=True)
            return "Channel list unavailable"

    def _cmd_addchannel(self, ctx: CommandContext) -> str:
        """Handle !addchannel <name> <psk> [description...] command.

        Examples:
            !addchannel Dispatches AQ== EMS/Fire dispatches
            !addchannel Weather AQ==
        """
        try:
            if len(ctx.args) < 2:
                return "Usage: !addchannel <name> <key> [description]"

            channel_name = ctx.args[0]
            psk = ctx.args[1]
            description = " ".join(ctx.args[2:]) if len(ctx.args) > 2 else None

            # Validate channel name length
            if len(channel_name) > 30:
                return "Channel name too long (max 30)"

            # Validate PSK is base64-ish (basic check)
            if len(psk) < 2 or len(psk) > 48:
                return "Invalid key (base64 expected)"

            from ..database.channel_directory_repository import (
                ChannelDirectoryRepository,
            )

            result = ChannelDirectoryRepository.add_channel(
                channel_name=channel_name,
                psk=psk,
                description=description,
                registered_by_node_id=ctx.sender_id,
                registered_by_name=ctx.sender_name,
            )

            if result["success"]:
                self._log_activity(
                    "channel_registered",
                    {
                        "channel": channel_name,
                        "by": ctx.sender_name or f"!{ctx.sender_id:08x}",
                    },
                )
                return f"✅ Channel '{channel_name}' registered!"
            else:
                return f"❌ {result['error']}"
        except Exception as e:
            logger.error(f"Error in addchannel command: {e}", exc_info=True)
            return "Failed to add channel"

    def _cmd_rmchannel(self, ctx: CommandContext) -> str:
        """Handle !rmchannel <name> command - remove your registered channel."""
        try:
            if not ctx.args:
                return "Usage: !rmchannel <name>"

            channel_name = ctx.args[0]

            from ..database.channel_directory_repository import (
                ChannelDirectoryRepository,
            )

            result = ChannelDirectoryRepository.remove_channel(
                channel_name=channel_name,
                requester_node_id=ctx.sender_id,
            )

            if result["success"]:
                self._log_activity(
                    "channel_removed",
                    {
                        "channel": channel_name,
                        "by": ctx.sender_name or f"!{ctx.sender_id:08x}",
                    },
                )
                return f"✅ Channel '{channel_name}' removed"
            else:
                return f"❌ {result['error']}"
        except Exception as e:
            logger.error(f"Error in rmchannel command: {e}", exc_info=True)
            return "Failed to remove channel"

    def _cmd_chanurl(self, ctx: CommandContext) -> str:
        """Handle !chanurl <number> - return channel name + key.

        The number corresponds to the position shown by !channels.
        We intentionally avoid Meshtastic share links: on some clients
        (notably iOS) those links have wiped existing channels.
        """
        try:
            if not ctx.args:
                return (
                    f"Usage: {self._command_prefix}chanurl <#>\n"
                    "Replies with channel name + key"
                )

            try:
                idx = int(ctx.args[0])
            except ValueError:
                return (
                    f"Please provide a channel number "
                    f"(e.g. {self._command_prefix}chanurl 1)"
                )

            from ..database.channel_directory_repository import (
                ChannelDirectoryRepository,
            )

            channels = ChannelDirectoryRepository.get_all_channels(active_only=True)
            if not channels:
                return "No channels registered"

            if idx < 1 or idx > len(channels):
                return f"Invalid #. Use 1-{len(channels)}"

            ch = channels[idx - 1]
            name = ch["channel_name"]
            psk = ch.get("psk", "AQ==")
            desc = " ".join(str(ch.get("description") or "").split())
            lines = [
                f"📻 {name}",
                f"Key: {psk}",
            ]
            if desc:
                if len(desc) > 80:
                    desc = desc[:77] + "..."
                lines.append(desc)
            lines.append("Add in Meshtastic → Channels → +")
            lines.append("Enter name + key manually")
            result = "\n".join(lines)
            if len(result.encode("utf-8")) > self._CHANNEL_DIR_MAX_BYTES:
                result = result.encode("utf-8")[: self._CHANNEL_DIR_MAX_BYTES - 3].decode(
                    "utf-8", errors="ignore"
                ) + "..."
            return result
        except Exception as e:
            logger.error(f"Error in chanurl command: {e}", exc_info=True)
            return "Channel info unavailable"

    def _cmd_channelinfo(self, ctx: CommandContext) -> str:
        """Handle !channelinfo <name> command - show channel details."""
        try:
            if not ctx.args:
                return "Usage: !channelinfo <name>"

            channel_name = ctx.args[0]

            from ..database.channel_directory_repository import (
                ChannelDirectoryRepository,
            )

            ch = ChannelDirectoryRepository.get_channel(channel_name)
            if not ch:
                return f"📻 Channel '{channel_name}' not found"

            lines = [f"📻 {ch['channel_name']}"]

            if ch.get("description"):
                desc = " ".join(str(ch["description"]).split())
                if len(desc) > 80:
                    desc = desc[:77] + "..."
                lines.append(desc)

            # Share name + key only (no Meshtastic links — they can wipe iOS channels)
            lines.append(f"Key: {ch['psk']}")
            lines.append("Add in Meshtastic → Channels → +")
            lines.append("Enter name + key")

            if ch.get("registered_by_name"):
                lines.append(f"By: {ch['registered_by_name']}")

            # Show how long ago it was registered
            age = time.time() - ch["created_at"]
            if age < 3600:
                age_str = f"{int(age / 60)}m ago"
            elif age < 86400:
                age_str = f"{int(age / 3600)}h ago"
            else:
                age_str = f"{int(age / 86400)}d ago"
            lines.append(f"Added: {age_str}")

            result = "\n".join(lines)
            if len(result.encode("utf-8")) > self._CHANNEL_DIR_MAX_BYTES:
                result = result.encode("utf-8")[: self._CHANNEL_DIR_MAX_BYTES - 3].decode(
                    "utf-8", errors="ignore"
                ) + "..."
            return result
        except Exception as e:
            logger.error(f"Error in channelinfo command: {e}", exc_info=True)
            return "Channel info unavailable"

    # =========================================================================
    # Channel Directory Scheduled Broadcast
    # =========================================================================

    def _start_broadcast_thread(self) -> None:
        """Start the background thread that broadcasts channel directory."""
        if self._broadcast_thread and self._broadcast_thread.is_alive():
            return

        self._broadcast_thread = threading.Thread(
            target=self._broadcast_loop, daemon=True, name="BotChannelBroadcast"
        )
        self._broadcast_thread.start()
        logger.info("Channel directory broadcast thread started")

    def _broadcast_loop(self) -> None:
        """Background loop for channel directory and daily net digests."""
        # Wait 60 seconds after startup before first potential broadcast
        self._stop_event.wait(timeout=60.0)

        while not self._stop_event.is_set():
            try:
                now = time.time()
                elapsed = now - self._last_broadcast_time
                interval_seconds = self._broadcast_interval_hours * 3600

                if self._channel_broadcast_enabled and elapsed >= interval_seconds:
                    self._broadcast_channel_directory()
                    self._last_broadcast_time = now
                    self._persist_setting("last_broadcast_time", now)

                self._maybe_send_daily_digest()
                self._maybe_send_daily_wx()
                self._maybe_send_nws_alerts()
                self._maybe_welcome_new_nodes()

                # Check every minute so the daily digest hits near the hour
                self._stop_event.wait(timeout=60.0)
            except Exception as e:
                logger.error(f"Error in channel broadcast loop: {e}", exc_info=True)
                self._stop_event.wait(timeout=60.0)

        logger.info("Channel directory broadcast thread stopped")

    def _broadcast_channel_directory(self) -> None:
        """Build and send verbose channel directory ads (name + key, no share links)."""
        try:
            from ..database.channel_directory_repository import (
                ChannelDirectoryRepository,
            )

            channels = ChannelDirectoryRepository.get_all_channels(active_only=True)
            if not channels:
                logger.debug("No channels to broadcast")
                return

            messages = self._format_channel_directory_messages(channels)
            if not messages:
                return

            for text in messages:
                self.queue_message(
                    text=text,
                    destination=0xFFFFFFFF,  # Broadcast
                    channel_index=self._respond_channel_index,
                    priority=BotMessagePriority.LOW,
                )

            self._log_activity(
                "channel_broadcast",
                {"channel_count": len(channels), "message_count": len(messages)},
            )
            logger.info(
                "Broadcast channel directory (%s channels, %s message(s))",
                len(channels),
                len(messages),
            )

        except Exception as e:
            logger.error(f"Error broadcasting channel directory: {e}", exc_info=True)

    # =========================================================================
    # Daily mesh network digest
    # =========================================================================

    def _cmd_net(self, ctx: CommandContext) -> str:
        """Handle !net - show the daily mesh network update on demand."""
        try:
            digest = self._build_daily_digest()
            if not digest:
                return "Net update unavailable"
            return digest
        except Exception as e:
            logger.error(f"Error in net command: {e}", exc_info=True)
            return "Net update unavailable"

    def _maybe_welcome_new_nodes(self) -> None:
        """Welcome newly discovered nodes with a short public message."""
        if not self._welcome_new_nodes_enabled or not self._enabled:
            return

        now = time.time()
        if now - self._last_welcome_broadcast_time < self._welcome_min_interval:
            return

        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            since = max(
                self._last_welcome_check,
                now - self._welcome_lookback_seconds,
            )
            cursor.execute(
                """
                SELECT node_id, short_name, long_name, first_seen
                FROM node_info
                WHERE COALESCE(archived, 0) = 0
                  AND first_seen IS NOT NULL
                  AND first_seen > ?
                ORDER BY first_seen ASC
                LIMIT 5
                """,
                (since,),
            )
            rows = cursor.fetchall()
            conn.close()
            self._last_welcome_check = now

            newcomers = [
                row for row in rows if row["node_id"] not in self._welcomed_node_ids
            ]
            if not newcomers:
                return

            # Welcome one node at a time to avoid channel spam
            row = newcomers[0]
            node_id = int(row["node_id"])
            name = self._digest_node_label(
                node_id, row["short_name"], row["long_name"], max_len=12
            )
            prefix = self._command_prefix
            message = (
                f"👋 Welcome {name} to the mesh!\n"
                f"Try {prefix}start {prefix}channels {prefix}mystats"
            )

            self._welcomed_node_ids.add(node_id)
            # Bound memory growth
            if len(self._welcomed_node_ids) > 500:
                self._welcomed_node_ids = set(list(self._welcomed_node_ids)[-200:])

            self._last_welcome_broadcast_time = now
            self.queue_message(
                text=message,
                destination=0xFFFFFFFF,
                channel_index=self._respond_channel_index,
                priority=BotMessagePriority.LOW,
            )
            self._log_activity(
                "node_welcome",
                {"node_id": f"!{node_id:08x}", "name": name},
            )
            logger.info("Queued welcome for new node !%08x (%s)", node_id, name)
        except Exception as e:
            logger.error(f"Error welcoming new nodes: {e}", exc_info=True)

    def _is_valid_digest_timezone(self, tz_name: str) -> bool:
        """Return True if tz_name is a usable IANA timezone."""
        if not tz_name:
            return False
        try:
            from zoneinfo import ZoneInfo

            ZoneInfo(tz_name)
            return True
        except Exception:
            return False

    def _digest_tz(self):
        """Return the ZoneInfo used for daily digest scheduling."""
        from zoneinfo import ZoneInfo

        try:
            return ZoneInfo(self._daily_digest_timezone or "UTC")
        except Exception:
            logger.warning(
                "Invalid digest timezone %r; falling back to UTC",
                self._daily_digest_timezone,
            )
            return ZoneInfo("UTC")

    def _digest_now(self):
        """Current datetime in the configured digest timezone."""
        from datetime import datetime

        return datetime.now(self._digest_tz())

    def _maybe_send_daily_digest(self) -> None:
        """Send net digest for each due hour slot (at most one per loop)."""
        if not self._daily_digest_enabled or not self._enabled:
            return

        digest_now = self._digest_now()
        today = digest_now.strftime("%Y-%m-%d")
        self._daily_digest_sent_slots = self._prune_sent_slots(
            self._daily_digest_sent_slots, today
        )
        due_hour = self._next_due_hour(
            self._daily_digest_hours or [8],
            digest_now.hour,
            today,
            self._daily_digest_sent_slots,
        )
        if due_hour is None:
            return

        digest = self._build_daily_digest()
        if not digest:
            return

        slot = self._slot_key(today, due_hour)
        self._last_digest_text = digest
        self._daily_digest_sent_slots.add(slot)
        self._persist_setting(
            "daily_digest_sent_slots", sorted(self._daily_digest_sent_slots)
        )
        self.queue_message(
            text=digest,
            destination=0xFFFFFFFF,
            channel_index=self._respond_channel_index,
            priority=BotMessagePriority.LOW,
        )
        self._log_activity(
            "daily_digest",
            {
                "date": today,
                "hour": due_hour,
                "hours": list(self._daily_digest_hours),
                "timezone": self._daily_digest_timezone,
            },
        )
        logger.info(
            "Queued daily mesh network digest for %s %02d:00 %s",
            today,
            due_hour,
            self._daily_digest_timezone,
        )

    def send_daily_digest_now(self) -> dict[str, Any]:
        """Manually queue the net digest (does not consume a schedule slot)."""
        digest = self._build_daily_digest()
        if not digest:
            return {"success": False, "error": "Net update unavailable"}
        self._last_digest_text = digest
        self.queue_message(
            text=digest,
            destination=0xFFFFFFFF,
            channel_index=self._respond_channel_index,
            priority=BotMessagePriority.LOW,
        )
        self._log_activity("daily_digest_manual", {})
        return {"success": True, "message": "Net update queued"}

    def send_nws_alerts_now(self) -> dict[str, Any]:
        """Manually queue a compact summary of currently active NWS alerts."""
        zip5 = self._normalize_nws_zip(self._nws_alert_zip)
        if not zip5:
            return {"success": False, "error": "Set nws_alert_zip first"}
        alerts = self._get_nws_alerts_for_zip(zip5)
        if alerts is None:
            return {"success": False, "error": "NWS alerts unavailable"}
        message = self._format_nws_alerts_summary(zip5, alerts)
        self.queue_message(
            text=message,
            destination=0xFFFFFFFF,
            channel_index=self._respond_channel_index,
            priority=BotMessagePriority.NORMAL,
        )
        self._log_activity(
            "nws_alert_manual",
            {"zip": zip5, "count": len(alerts)},
        )
        return {
            "success": True,
            "message": f"NWS alert summary queued ({len(alerts)} active)",
            "count": len(alerts),
        }

    def send_notice_now(self, notice: str) -> dict[str, Any]:
        """Manually trigger a timed notice by name."""
        key = (notice or "").strip().lower().replace("-", "_")
        if key in ("daily_digest", "digest", "net"):
            return self.send_daily_digest_now()
        if key in ("daily_wx", "wx", "forecast", "fcst"):
            return self.send_daily_wx_now()
        if key in ("channel_directory", "channels", "channel"):
            try:
                self._broadcast_channel_directory()
                return {"success": True, "message": "Channel directory broadcast queued"}
            except Exception as e:
                return {"success": False, "error": str(e)}
        if key in ("nws_alerts", "nws", "alerts"):
            return self.send_nws_alerts_now()
        return {
            "success": False,
            "error": (
                "Unknown notice. Use daily_digest, daily_wx, "
                "channel_directory, or nws_alerts"
            ),
        }

    def _build_daily_digest(self) -> str | None:
        """Build a compact daily mesh network update for LoRa payloads."""
        try:
            from .alert_service import AlertService

            vitals = AlertService.get_network_vitals()
            offline_routers = self._get_recently_offline_routers()
            lowbat_count = self._get_recent_lowbat_count()
            solar_at_risk_count = int(vitals.get("solar_at_risk_nodes") or 0)
            solar_wx_poor_count = self._get_solar_wx_poor_count()
            top_names = self._get_digest_top_names(limit=3)
            nodes_delta = self._get_active_nodes_delta()
            new_nodes = self._get_new_nodes_24h(name_limit=3)
            longest_tr = self._get_longest_traceroute_24h()
            farthest_node = self._get_farthest_node_24h()
            when = self._digest_now().timetuple()

            return self._format_daily_digest(
                vitals=vitals,
                nodes_delta=nodes_delta,
                offline_routers=offline_routers,
                lowbat_count=lowbat_count,
                top_names=top_names,
                new_nodes=new_nodes,
                longest_tr=longest_tr,
                farthest_node=farthest_node,
                when=when,
                solar_at_risk_count=solar_at_risk_count,
                solar_wx_poor_count=solar_wx_poor_count,
            )
        except Exception as e:
            logger.error(f"Error building daily digest: {e}", exc_info=True)
            return None

    def _format_daily_digest(
        self,
        vitals: dict[str, Any],
        nodes_delta: int | None,
        offline_routers: list[str],
        lowbat_count: int,
        top_names: list[str],
        new_nodes: dict[str, Any] | None = None,
        longest_tr: dict[str, Any] | None = None,
        farthest_node: dict[str, Any] | None = None,
        when: time.struct_time | None = None,
        solar_at_risk_count: int = 0,
        solar_wx_poor_count: int = 0,
    ) -> str:
        """Format digest fields into a Meshtastic-friendly message."""
        when = when or time.localtime()
        date_label = f"{when.tm_mon}/{when.tm_mday}"
        new_nodes = new_nodes or {"count": 0, "names": []}

        nodes = int(vitals.get("active_nodes_24h") or 0)
        packets = int(vitals.get("packets_24h") or 0)
        avg_snr = vitals.get("avg_snr")
        packets_trend = float(vitals.get("packets_trend") or 0)
        if solar_at_risk_count <= 0:
            solar_at_risk_count = int(vitals.get("solar_at_risk_nodes") or 0)

        lines = [f"📡 Net {date_label}"]
        lines.append(f"Nodes: {nodes}{self._format_count_delta(nodes_delta)}")
        lines.append(
            f"Pkts: {self._format_compact_count(packets)}"
            f"{self._format_percent_trend(packets_trend)}"
        )

        if avg_snr not in (None, 0, 0.0):
            snr_trend = float(vitals.get("signal_trend") or 0)
            trend = ""
            if abs(snr_trend) >= 0.3:
                arrow = "↑" if snr_trend > 0 else "↓"
                trend = f" ({arrow}{abs(snr_trend):.1f})"
            lines.append(f"SNR: {float(avg_snr):.1f}dB{trend}")

        alert_parts: list[str] = []
        if lowbat_count > 0:
            alert_parts.append(f"Lowbat: {lowbat_count}")
        if solar_at_risk_count > 0:
            alert_parts.append(f"Solar⚠: {solar_at_risk_count}")
        if solar_wx_poor_count > 0:
            alert_parts.append(f"SolarWx: {solar_wx_poor_count}")
        if offline_routers:
            alert_parts.append(f"Off routers: {len(offline_routers)}")
        if alert_parts:
            lines.append(" | ".join(alert_parts))
            if offline_routers:
                names = ", ".join(offline_routers[:2])
                lines.append(f"Routers: {names}")

        new_count = int(new_nodes.get("count") or 0)
        new_names = list(new_nodes.get("names") or [])
        new_line = self._format_new_nodes_line(new_count, new_names)
        if new_line:
            lines.append(new_line)

        if longest_tr and longest_tr.get("hops", 0) > 0:
            from_name = longest_tr.get("from_name") or "?"
            to_name = longest_tr.get("to_name") or "?"
            lines.append(f"Long TR: {longest_tr['hops']} hops {from_name}→{to_name}")

        # Optional lines added only when they still fit the LoRa budget
        optional_far = self._format_farthest_node_line(farthest_node)
        optional_cta = (
            f"Say hi! {self._command_prefix}net" if new_count > 0 else None
        )
        optional_top = f"Top: {', '.join(top_names)}" if top_names else None

        message = "\n".join(lines)
        for optional in (optional_far, optional_cta, optional_top):
            if not optional:
                continue
            candidate = message + "\n" + optional
            if len(candidate.encode("utf-8")) <= 220:
                message = candidate

        if len(message.encode("utf-8")) > 220:
            message = message.encode("utf-8")[:217].decode("utf-8", errors="ignore")
            message = message.rstrip() + "..."
        return message

    def _format_count_delta(self, delta: int | None) -> str:
        if delta is None or delta == 0:
            return ""
        arrow = "↑" if delta > 0 else "↓"
        return f" ({arrow}{abs(delta)})"

    def _format_percent_trend(self, percent: float) -> str:
        if abs(percent) < 1:
            return ""
        arrow = "↑" if percent > 0 else "↓"
        return f" ({arrow}{abs(percent):.0f}%)"

    def _format_compact_count(self, value: int) -> str:
        if value >= 10000:
            return f"{value / 1000:.0f}k"
        if value >= 1000:
            return f"{value / 1000:.1f}k".replace(".0k", "k")
        return str(value)

    def _format_new_nodes_line(self, count: int, names: list[str]) -> str | None:
        """Format new-node summary as count plus sample names."""
        if count <= 0:
            return None
        if not names:
            return f"New: {count}"
        shown = ", ".join(names)
        if count > len(names):
            return f"New: {count} ({shown}…)"
        return f"New: {count} ({shown})"

    def _get_active_nodes_delta(self) -> int | None:
        """Return 24h active-node count minus prior-day active-node count."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            now = time.time()
            cursor.execute(
                """
                SELECT COUNT(DISTINCT from_node_id) as cnt
                FROM packet_history
                WHERE timestamp > ?
                """,
                (now - 24 * 3600,),
            )
            today = cursor.fetchone()["cnt"] or 0
            cursor.execute(
                """
                SELECT COUNT(DISTINCT from_node_id) as cnt
                FROM packet_history
                WHERE timestamp BETWEEN ? AND ?
                """,
                (now - 48 * 3600, now - 24 * 3600),
            )
            yesterday = cursor.fetchone()["cnt"] or 0
            conn.close()
            return int(today) - int(yesterday)
        except Exception as e:
            logger.debug(f"Could not compute active node delta: {e}")
            return None

    def _get_recently_offline_routers(self) -> list[str]:
        """Return short names of routers offline recently, not long-dead.

        Only includes infrastructure/repeater nodes last heard within the
        configured window (default: 1-24 hours ago).
        """
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            now = time.time()
            newest = now - (self._digest_offline_min_hours * 3600)
            oldest = now - (self._digest_offline_max_hours * 3600)
            roles = sorted(self._digest_router_roles)
            placeholders = ",".join("?" * len(roles))

            cursor.execute(
                f"""
                SELECT n.node_id, n.short_name, n.long_name,
                       MAX(p.timestamp) as last_seen
                FROM node_info n
                JOIN packet_history p ON n.node_id = p.from_node_id
                WHERE COALESCE(n.archived, 0) = 0
                  AND n.role IN ({placeholders})
                GROUP BY n.node_id
                HAVING last_seen BETWEEN ? AND ?
                ORDER BY last_seen DESC
                LIMIT 5
                """,
                (*roles, oldest, newest),
            )
            rows = cursor.fetchall()
            conn.close()

            names: list[str] = []
            for row in rows:
                names.append(
                    self._digest_node_label(
                        row["node_id"], row["short_name"], row["long_name"], max_len=10
                    )
                )
            return names
        except Exception as e:
            logger.error(f"Error getting recently offline routers: {e}", exc_info=True)
            return []

    def _get_solar_wx_poor_count(self) -> int:
        """Count opted-in nodes with a poor Open-Meteo solar charge window."""
        try:
            from ..database.connection import get_db_connection
            from ..solar_weather import get_opted_in_solar_forecasts

            conn = get_db_connection()
            try:
                nodes = get_opted_in_solar_forecasts(conn)
            finally:
                conn.close()
            return sum(
                1
                for n in nodes
                if n.get("available") and n.get("overall_condition") == "poor"
            )
        except Exception as e:
            logger.debug(f"Error counting poor solar weather forecasts: {e}")
            return 0

    def _get_recent_lowbat_count(self) -> int:
        """Count nodes with recent low-battery telemetry only."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            since = time.time() - (self._digest_lowbat_hours * 3600)
            cursor.execute(
                """
                SELECT COUNT(*) as cnt
                FROM (
                    SELECT t.node_id, t.battery_level
                    FROM telemetry_data t
                    JOIN (
                        SELECT node_id, MAX(timestamp) as max_ts
                        FROM telemetry_data
                        WHERE timestamp > ?
                          AND battery_level IS NOT NULL
                          AND battery_level > 0
                        GROUP BY node_id
                    ) latest
                      ON t.node_id = latest.node_id
                     AND t.timestamp = latest.max_ts
                    WHERE t.battery_level < ?
                      AND t.battery_level > 0
                )
                """,
                (since, self._digest_lowbat_threshold),
            )
            count = cursor.fetchone()["cnt"] or 0
            conn.close()
            return int(count)
        except Exception as e:
            logger.error(f"Error getting recent lowbat count: {e}", exc_info=True)
            return 0

    def _digest_node_label(
        self,
        node_id: int | None,
        short_name: str | None = None,
        long_name: str | None = None,
        max_len: int = 10,
    ) -> str:
        """Compact node label for digest lines (prefer long names)."""
        if long_name:
            name = long_name
        elif short_name:
            name = short_name
        elif node_id is not None:
            name = f"!{node_id:08x}"[-4:]
        else:
            name = "?"
        if len(name) > max_len:
            name = name[:max_len]
        return name

    def _format_farthest_node_line(
        self, farthest_node: dict[str, Any] | None
    ) -> str | None:
        """Format farthest-node digest line with distance.

        Mesh bot replies stay metric (km/m); the web UI follows the C/F
        temperature preference for km vs miles.
        """
        if not farthest_node or not farthest_node.get("name"):
            return None
        from ..utils.geo_utils import format_distance_for_unit

        name = str(farthest_node["name"])
        if len(name) > 14:
            name = name[:14]
        try:
            km = float(farthest_node.get("distance_km") or 0)
        except (TypeError, ValueError):
            return f"Far: {name}"
        if km <= 0:
            return f"Far: {name}"
        return f"Far: {name} ({format_distance_for_unit(km, 'C')})"

    def _get_farthest_node_24h(self) -> dict[str, Any] | None:
        """Return farthest active node from the primary gateway (last 24h)."""
        try:
            from ..database.repositories import DashboardRepository

            farthest = DashboardRepository.get_farthest_node_24h()
            if not farthest:
                return None
            name = str(farthest.get("name") or "?")
            if len(name) > 14:
                name = name[:14]
            return {
                "name": name,
                "distance_km": farthest.get("distance_km"),
                "from_name": farthest.get("from_name"),
            }
        except Exception as e:
            logger.debug(f"Could not get farthest node for digest: {e}")
            return None

    def _get_digest_top_names(self, limit: int = 3) -> list[str]:
        """Return short names of the most active nodes in the last 24 hours."""
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            since = time.time() - (24 * 3600)
            cursor.execute(
                """
                SELECT p.from_node_id, n.short_name, n.long_name, COUNT(*) as pkt_cnt
                FROM packet_history p
                JOIN node_info n ON p.from_node_id = n.node_id
                WHERE p.timestamp > ?
                  AND COALESCE(n.archived, 0) = 0
                GROUP BY p.from_node_id
                ORDER BY pkt_cnt DESC
                LIMIT ?
                """,
                (since, limit),
            )
            rows = cursor.fetchall()
            conn.close()

            return [
                self._digest_node_label(
                    row["from_node_id"], row["short_name"], row["long_name"]
                )
                for row in rows
            ]
        except Exception as e:
            logger.error(f"Error getting digest top names: {e}", exc_info=True)
            return []

    def _get_new_nodes_24h(self, name_limit: int = 3) -> dict[str, Any]:
        """Return count + sample names of nodes first seen in the last 24 hours."""
        empty: dict[str, Any] = {"count": 0, "names": []}
        try:
            from ..database.connection import get_db_connection

            conn = get_db_connection()
            cursor = conn.cursor()
            since = time.time() - (24 * 3600)
            cursor.execute(
                """
                SELECT COUNT(*) as cnt
                FROM node_info
                WHERE COALESCE(archived, 0) = 0
                  AND first_seen IS NOT NULL
                  AND first_seen > ?
                """,
                (since,),
            )
            count = int(cursor.fetchone()["cnt"] or 0)
            if count == 0:
                conn.close()
                return empty

            cursor.execute(
                """
                SELECT node_id, short_name, long_name, first_seen
                FROM node_info
                WHERE COALESCE(archived, 0) = 0
                  AND first_seen IS NOT NULL
                  AND first_seen > ?
                ORDER BY first_seen DESC
                LIMIT ?
                """,
                (since, name_limit),
            )
            rows = cursor.fetchall()
            conn.close()

            return {
                "count": count,
                "names": [
                    self._digest_node_label(
                        row["node_id"], row["short_name"], row["long_name"]
                    )
                    for row in rows
                ],
            }
        except Exception as e:
            logger.error(f"Error getting new nodes for digest: {e}", exc_info=True)
            return empty

    def _get_longest_traceroute_24h(self) -> dict[str, Any] | None:
        """Find the traceroute with the most hops in the last 24 hours.

        Uses route payload hop counts (lightweight) rather than full link
        distance analysis so the digest stays cheap to compute.
        """
        try:
            from ..database.connection import get_db_connection
            from ..utils.traceroute_utils import parse_traceroute_payload

            conn = get_db_connection()
            cursor = conn.cursor()
            since = time.time() - (24 * 3600)
            cursor.execute(
                """
                SELECT p.from_node_id, p.to_node_id, p.hop_start, p.hop_limit,
                       p.raw_payload,
                       nf.short_name as from_short, nf.long_name as from_long,
                       nt.short_name as to_short, nt.long_name as to_long
                FROM packet_history p
                LEFT JOIN node_info nf ON nf.node_id = p.from_node_id
                LEFT JOIN node_info nt ON nt.node_id = p.to_node_id
                WHERE p.portnum_name = 'TRACEROUTE_APP'
                  AND p.timestamp > ?
                  AND p.raw_payload IS NOT NULL
                ORDER BY p.timestamp DESC
                LIMIT 150
                """,
                (since,),
            )
            rows = cursor.fetchall()
            conn.close()

            best: dict[str, Any] | None = None
            for row in rows:
                hops = 0
                raw_payload = row["raw_payload"]
                if isinstance(raw_payload, memoryview):
                    raw_payload = raw_payload.tobytes()
                if isinstance(raw_payload, bytes) and raw_payload:
                    route_data = parse_traceroute_payload(raw_payload)
                    snr_hops = len(route_data.get("snr_towards") or [])
                    route_hops = len(route_data.get("route_nodes") or [])
                    # SNR entries cover each RF hop including the final hop
                    hops = (
                        snr_hops
                        if snr_hops > 0
                        else (route_hops + 1 if route_hops > 0 else 0)
                    )

                hop_start = row["hop_start"]
                hop_limit = row["hop_limit"]
                if hop_start is not None and hop_limit is not None:
                    consumed = int(hop_start) - int(hop_limit)
                    if consumed > hops:
                        hops = consumed

                if hops <= 0:
                    continue
                if best is None or hops > best["hops"]:
                    best = {
                        "hops": hops,
                        "from_name": self._digest_node_label(
                            row["from_node_id"],
                            row["from_short"],
                            row["from_long"],
                            max_len=8,
                        ),
                        "to_name": self._digest_node_label(
                            row["to_node_id"],
                            row["to_short"],
                            row["to_long"],
                            max_len=8,
                        ),
                    }

            return best
        except Exception as e:
            logger.error(
                f"Error getting longest traceroute for digest: {e}", exc_info=True
            )
            return None


# Singleton accessor
_bot_service_instance: BotService | None = None


def get_bot_service() -> BotService:
    """Get the singleton bot service instance."""
    global _bot_service_instance
    if _bot_service_instance is None:
        _bot_service_instance = BotService()
    return _bot_service_instance


def init_bot_service() -> BotService:
    """Initialize and start the bot service."""
    service = get_bot_service()
    service.start()
    return service
