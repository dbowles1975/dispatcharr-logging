import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import app


class MinimumWatchDurationTests(unittest.TestCase):
    def test_short_ended_sessions_hidden_but_active_and_long_sessions_visible(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(app, "DB_PATH", str(Path(tmp) / "connections.db")), patch.object(app, "MIN_WATCH_SECONDS", 60):
                app.init_db()
                def send(event, second, agent):
                    with patch.object(app, "now_iso", return_value=f"2026-12-27T12:00:{second:02d}+00:00"):
                        app.record_event({"event": event, "username": "viewer", "user_agent": agent})

                send("client_connect", 0, "buffering")
                send("client_disconnect", 10, "buffering")
                send("client_connect", 0, "long")
                with patch.object(app, "now_iso", return_value="2026-12-27T12:02:00+00:00"):
                    app.record_event({"event": "client_disconnect", "username": "viewer", "user_agent": "long"})
                send("client_connect", 20, "active")

                visible = app.read_sessions({})
                self.assertEqual({item["user_agent"] for item in visible}, {"long", "active"})
                self.assertEqual(len(app.read_sessions({"status": ["ended"]})), 1)
                self.assertEqual(len(app.read_sessions({"status": ["active"]})), 1)
                with app.connect_db() as db:
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM sessions").fetchone()[0], 3)
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 5)

                with patch.object(app, "MIN_WATCH_SECONDS", 0):
                    self.assertEqual(len(app.read_sessions({})), 3)

    def test_stats_expose_configured_threshold(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(app, "DB_PATH", str(Path(tmp) / "connections.db")), patch.object(app, "MIN_WATCH_SECONDS", 90):
                app.init_db()
                stats = app.read_stats()
                self.assertEqual(stats["min_watch_seconds"], 90)
                self.assertEqual(stats["active_streams"], 0)


if __name__ == "__main__":
    unittest.main()
