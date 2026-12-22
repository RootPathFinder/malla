"""
Tests for database/performance fixes: retention cleanup batching, scaling
indexes, gateway ID caching, response caching, and empty last-seen lookups.
"""

import sqlite3
import time
from unittest.mock import patch

from flask import Flask, jsonify

from malla.database import connection as db_connection
from malla.database import repositories
from malla.database.repositories import PacketRepository
from malla.services.traceroute_service import TracerouteService
from malla.utils import cache_utils


def _index_names(db_path: str) -> set[str]:
    conn = sqlite3.connect(db_path)
    names = {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='packet_history'"
        )
    }
    conn.close()
    return names


class TestScalingIndexes:
    def test_scaling_indexes_created(self, temp_database, monkeypatch):
        monkeypatch.setattr(db_connection, "_SCHEMA_MIGRATIONS_DONE", set())
        conn = sqlite3.connect(temp_database)
        db_connection._ensure_schema_migrations(conn.cursor())
        conn.commit()
        conn.close()

        names = _index_names(temp_database)
        assert "idx_packet_destination" in names
        assert "idx_packet_gateway_time" in names
        assert "idx_packet_portnum_time" in names
        assert "idx_packet_history_position_lookup" in names

    def test_one_failing_index_does_not_skip_others(self, temp_database, monkeypatch):
        monkeypatch.setattr(db_connection, "_SCHEMA_MIGRATIONS_DONE", set())
        monkeypatch.setattr(
            db_connection,
            "_SCALING_INDEXES",
            (
                "CREATE INDEX IF NOT EXISTS idx_bogus ON packet_history(no_such_column)",
                "CREATE INDEX IF NOT EXISTS idx_packet_gateway_time ON packet_history(gateway_id, timestamp DESC)",
            ),
        )
        conn = sqlite3.connect(temp_database)
        db_connection._ensure_schema_migrations(conn.cursor())
        conn.commit()
        conn.close()

        names = _index_names(temp_database)
        assert "idx_bogus" not in names
        assert "idx_packet_gateway_time" in names


class TestRetentionCleanup:
    def _seed(self, db_path: str, old: int, new: int) -> float:
        now = time.time()
        conn = sqlite3.connect(db_path)
        conn.execute("DELETE FROM packet_history")
        rows = [(now - 400 * 86400, 1, 2) for _ in range(old)]
        rows += [(now - 60, 1, 2) for _ in range(new)]
        conn.executemany(
            "INSERT INTO packet_history (timestamp, topic, from_node_id, to_node_id) "
            "VALUES (?, 'msh/test', ?, ?)",
            rows,
        )
        conn.commit()
        conn.close()
        return now

    def test_deletes_old_packets_in_batches(self, temp_database):
        from malla import mqtt_capture

        self._seed(temp_database, old=23, new=7)
        executed: list[str] = []
        real_connect = sqlite3.connect

        def tracking_connect(*args, **kwargs):
            conn = real_connect(*args, **kwargs)
            conn.set_trace_callback(executed.append)
            return conn

        with (
            patch.object(mqtt_capture, "DATABASE_FILE", temp_database),
            patch.object(mqtt_capture, "DATA_RETENTION_HOURS", 24 * 180),
            patch.object(mqtt_capture, "CLEANUP_BATCH_SIZE", 5),
            patch.object(mqtt_capture.sqlite3, "connect", tracking_connect),
            patch.object(mqtt_capture.time, "sleep"),
        ):
            mqtt_capture.cleanup_old_data()

        conn = sqlite3.connect(temp_database)
        remaining = conn.execute("SELECT COUNT(*) FROM packet_history").fetchone()[0]
        conn.close()
        assert remaining == 7

        delete_statements = [s for s in executed if "DELETE FROM packet_history" in s]
        # 23 old rows with batch size 5 -> 5 batches (5,5,5,5,3)
        assert len(delete_statements) == 5

    def test_disabled_when_retention_zero(self, temp_database):
        from malla import mqtt_capture

        self._seed(temp_database, old=3, new=2)
        with (
            patch.object(mqtt_capture, "DATABASE_FILE", temp_database),
            patch.object(mqtt_capture, "DATA_RETENTION_HOURS", 0),
        ):
            mqtt_capture.cleanup_old_data()

        conn = sqlite3.connect(temp_database)
        remaining = conn.execute("SELECT COUNT(*) FROM packet_history").fetchone()[0]
        conn.close()
        assert remaining == 5


class TestGatewayIdCache:
    def test_second_call_served_from_cache(self, temp_database, monkeypatch):
        monkeypatch.setenv("MALLA_DATABASE_FILE", temp_database)
        monkeypatch.setattr(repositories, "_gateway_ids_cache", {})

        first = PacketRepository.get_unique_gateway_ids()
        with patch.object(repositories, "get_db_connection") as mock_conn:
            second = PacketRepository.get_unique_gateway_ids()
            mock_conn.assert_not_called()
        assert first == second

    def test_cache_expires(self, temp_database, monkeypatch):
        monkeypatch.setenv("MALLA_DATABASE_FILE", temp_database)
        monkeypatch.setattr(
            repositories, "_gateway_ids_cache", {"ids": (0.0, ["!stale"])}
        )
        assert "!stale" not in PacketRepository.get_unique_gateway_ids()


class TestNodeLastSeenTimes:
    def test_empty_list_skips_query(self):
        with patch("malla.database.get_db_connection") as mock_conn:
            assert TracerouteService.get_node_last_seen_times(node_ids=[]) == {}
            mock_conn.assert_not_called()


class TestGunicornConfig:
    def test_single_threaded_worker_with_lazy_app(self):
        from malla import wsgi

        captured = {}

        class FakeWSGIApplication:
            def __init__(self):
                captured["options"] = self.options
                captured["app"] = self.application

            def run(self):
                captured["ran"] = True

        with (
            patch("gunicorn.app.wsgiapp.WSGIApplication", FakeWSGIApplication),
            patch.object(wsgi, "get_application") as mock_get_app,
        ):
            wsgi.main()
            mock_get_app.assert_not_called()

        assert captured["ran"]
        assert captured["options"]["workers"] == 1
        assert captured["options"]["worker_class"] == "gthread"
        assert captured["options"]["threads"] > 1
        assert captured["app"] is mock_get_app


class TestCacheResponseSkipsErrors:
    def _app(self, responses):
        app = Flask(__name__)
        calls = {"n": 0}

        @app.route("/thing")
        @cache_utils.cache_response(ttl_seconds=60)
        def thing():
            calls["n"] += 1
            return responses[min(calls["n"], len(responses)) - 1]()

        return app, calls

    def test_error_responses_not_cached(self):
        cache_utils.clear_cache()
        app, calls = self._app(
            [lambda: (jsonify({"error": "boom"}), 500), lambda: jsonify({"ok": 1})]
        )
        with app.test_client() as client:
            assert client.get("/thing").status_code == 500
            assert client.get("/thing").status_code == 200
            assert client.get("/thing").status_code == 200
        assert calls["n"] == 2
        cache_utils.clear_cache()
