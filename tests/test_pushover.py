import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs

import app


class PushoverTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(app, "DB_PATH", str(Path(temp) / "history.db")))
        self.enterContext(patch.object(app, "DISPATCHARR_URL", "http://dispatcharr:9191"))
        self.enterContext(patch.object(app, "PUSHOVER_CONFIGURED", True))
        self.enterContext(patch.object(app, "MIN_WATCH_SECONDS", 60))
        self.enterContext(patch.object(app, "epg_snapshot", {}))
        self.enterContext(patch.object(app, "live_snapshot", ((), None, False)))
        app.init_db()

    def test_playback_alert_requires_enablement_duration_and_fresh_data(self):
        now = datetime.now(timezone.utc)
        row = {
            "channel_id": "one", "client_id": "client-a", "channel": "News",
            "user_agent": "Living room", "started_at": (now - timedelta(seconds=10)).isoformat(),
        }
        app.live_snapshot = ((row,), now.isoformat(), False)
        app.epg_snapshot = {"one": (now - timedelta(minutes=5), now + timedelta(minutes=5), "Evening News")}
        with patch.object(app, "send_pushover", return_value=False) as send:
            self.assertFalse(app.read_notification_settings()["playback_enabled"])
            app.send_playback_alerts()
            with app.connect_db() as db:
                db.execute("UPDATE notification_settings SET playback_enabled = 1 WHERE id = 1")
            app.send_playback_alerts()
            row["started_at"] = (now - timedelta(minutes=2)).isoformat()
            app.live_snapshot = ((row,), (now - timedelta(hours=1)).isoformat(), False)
            app.send_playback_alerts()
            send.assert_not_called()
            app.live_snapshot = ((row,), now.isoformat(), False)
            app.send_playback_alerts()
            app.init_db()
            app.send_playback_alerts()
            send.assert_called_once_with(
                "Sessionarr playback", "Channel: News\nProgram: Evening News\nDevice: Living room",
            )

    def test_send_uses_credentials_without_exposing_them_in_settings(self):
        with (
            patch.object(app, "PUSHOVER_APP_TOKEN", "app-secret"),
            patch.object(app, "PUSHOVER_USER_KEY", "user-secret"),
            patch.object(app, "build_opener") as opener,
        ):
            opener.return_value.open.return_value.__enter__.return_value.read.return_value = '{"status": 1}'
            self.assertTrue(app.send_pushover("Title", "Message"))
            request = opener.return_value.open.call_args.args[0]
            self.assertEqual(request.full_url, "https://api.pushover.net/1/messages.json")
            self.assertEqual(parse_qs(request.data.decode()), {
                "token": ["app-secret"], "user": ["user-secret"],
                "title": ["Title"], "message": ["Message"],
            })
            self.assertNotIn("secret", json.dumps(app.read_notification_settings()))
