import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import app


class ProgramTitleTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(app, "DB_PATH", str(Path(temp) / "history.db")))
        self.enterContext(patch.object(app, "DISPATCHARR_URL", "http://dispatcharr:9191"))
        self.enterContext(patch.object(app, "MIN_WATCH_SECONDS", 0))
        self.enterContext(patch.object(app, "epg_snapshot", {}))
        self.enterContext(patch.object(app, "live_snapshot", ((), None, False)))
        app.init_db()

    def test_live_title_and_history_use_different_airtimes(self):
        now = datetime.now(timezone.utc)
        started = now - timedelta(minutes=5)
        with patch.object(app, "now_iso", return_value=started.isoformat()):
            app.record_event({"event": "client_connect", "client_id": "viewer-1"})
        client = {
            "channel_id": "channel-1", "client_id": "viewer-1",
            "started_at": started.isoformat(), "ended_at": None,
            **dict.fromkeys(app.SESSION_FILTERS, ""),
        }
        listing = {
            "channel_uuid": "channel-1", "title": "First show",
            "start_time": (now - timedelta(minutes=10)).isoformat(),
            "end_time": (now + timedelta(minutes=10)).isoformat(),
        }
        with patch.object(app, "fetch_dispatcharr_json", return_value=[listing]) as fetch:
            app.refresh_dispatcharr_epg([client])
            app.refresh_dispatcharr_epg([client])
            fetch.assert_called_once_with("/api/epg/current-programs/", {"channel_uuids": ["channel-1"]})
        self.assertIsNone(app.program_title_at(app.epg_snapshot["channel-1"], datetime.fromisoformat(listing["end_time"])))
        app.live_snapshot = ((client,), now.isoformat(), False)
        self.assertEqual(app.read_sessions({"status": ["active"]})[0]["program_title"], "First show")
        app.epg_snapshot = {"channel-1": (now, now + timedelta(hours=1), "Second show")}
        app.refresh_dispatcharr_epg([client])
        self.assertEqual(app.read_sessions({"status": ["active"]})[0]["program_title"], "Second show")
        app.record_event({"event": "client_disconnect", "client_id": "viewer-1"})
        self.assertEqual(app.read_sessions({"status": ["ended"]})[0]["program_title"], "First show")

    def test_migration_keeps_existing_history(self):
        app.record_event({"event": "client_connect", "client_id": "existing"})
        app.record_event({"event": "client_disconnect", "client_id": "existing"})
        with app.connect_db() as db:
            db.execute("ALTER TABLE sessions DROP COLUMN program_title")
        app.init_db()
        row, = app.read_sessions({"status": ["ended"]})
        self.assertIsNone(row["program_title"])

    def test_epg_failure_does_not_mark_live_sync_failed(self):
        with (
            patch.object(app, "read_dispatcharr_clients", return_value=()),
            patch.object(app, "refresh_dispatcharr_epg", side_effect=OSError),
            patch.object(app, "sleep", side_effect=StopIteration),
            self.assertRaises(StopIteration),
        ):
            app.poll_dispatcharr()
        self.assertFalse(app.read_stats()["live_sync"]["failed"])
        self.assertEqual(app.read_stats()["active_streams"], 0)
