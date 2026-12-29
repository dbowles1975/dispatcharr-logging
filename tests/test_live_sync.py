import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import app


class LiveSyncTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(app, "DB_PATH", str(Path(temp) / "connections.db")))
        app.init_db()

    def test_webhook_retries_and_out_of_order_disconnects(self):
        def event(kind, client_id):
            return app.record_event({
                "event": kind, "client_id": client_id, "username": "viewer", "user_agent": "player",
            })

        self.assertEqual(event("client_connect", "old"), "session_started")
        self.assertEqual(event("client_connect", "old"), "duplicate_connect")
        event("client_connect", "new")
        self.assertEqual(event("client_disconnect", "unrelated"), "unmatched_disconnect")
        self.assertEqual(event("client_disconnect", "old"), "session_ended")
        self.assertEqual(event("client_disconnect", "old"), "unmatched_disconnect")
        self.assertEqual(event("client_connect", "old"), "duplicate_connect")
        with app.connect_db() as db:
            rows = db.execute("""
                SELECT events.client_id FROM sessions JOIN events ON events.id = start_event_id
                WHERE ended_at IS NULL
            """).fetchall()
            self.assertEqual([row["client_id"] for row in rows], ["new"])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 7)

    def test_live_view_replaces_open_webhook_rows_and_uses_channel_detail(self):
        self.enterContext(patch.object(app, "DISPATCHARR_URL", "http://dispatcharr:9191"))
        app.record_event({"event": "client_connect", "client_id": "old", "username": "viewer"})
        app.record_event({"event": "client_connect", "client_id": "new", "username": "viewer"})
        summary = {"channels": [{
            "channel_id": "news", "channel_name": "News", "client_count": 1, "clients": [],
        }]}
        detail = {"client_count": 1, "clients": [{"client_id": "new", "connected_at": 60}]}
        with patch.object(app, "fetch_dispatcharr_status", side_effect=[summary, detail]) as fetch:
            rows = app.read_dispatcharr_clients()
            fetch.assert_called_with("news")
        self.enterContext(patch.object(app, "live_snapshot", (rows, "2026-12-28T12:00:00+00:00", True)))
        sessions = app.read_sessions({})
        self.assertEqual([(row["client_id"], row["username"]) for row in sessions], [("new", "viewer")])
        self.assertEqual(app.read_sessions({"channel": ["other"]}), [])
        self.assertEqual(app.read_stats()["active_streams"], 1)
        self.assertTrue(app.read_stats()["live_sync"]["failed"])
        with patch.object(app, "live_snapshot", ((), "2026-12-28T12:00:30+00:00", False)):
            self.assertEqual(app.read_stats()["active_streams"], 0)
            self.assertEqual(app.read_sessions({}), [])
