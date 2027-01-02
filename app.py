import base64
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import timedelta
from datetime import datetime, timezone
from hashlib import sha256
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from time import sleep
from urllib.parse import parse_qs, quote, urlencode, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener


ICON_PATH = Path(__file__).resolve().parent / "static" / "sessionarr.svg"
DB_PATH = os.environ.get("DB_PATH", "/data/connections.db")
WEBHOOK_TOKEN = os.environ.get("WEBHOOK_TOKEN", "")
# Short completed connections can be buffering/reconnect noise. Never discard the raw events.
MIN_WATCH_SECONDS = max(0, int(os.environ.get("MIN_WATCH_SECONDS", "60")))

DISPATCHARR_URL = os.environ.get("DISPATCHARR_URL", "").strip().rstrip("/")
DISPATCHARR_WEB_URL = os.environ.get("DISPATCHARR_WEB_URL", "").strip()
DISPATCHARR_API_KEY = os.environ.get("DISPATCHARR_API_KEY", "").strip()
PUSHOVER_APP_TOKEN = os.environ.get("PUSHOVER_APP_TOKEN", "").strip()
PUSHOVER_USER_KEY = os.environ.get("PUSHOVER_USER_KEY", "").strip()
PUSHOVER_CONFIGURED = bool(PUSHOVER_APP_TOKEN and PUSHOVER_USER_KEY)
POLL_SECONDS = max(5, int(os.environ.get("DISPATCHARR_POLL_SECONDS", "30")))
SESSION_FILTERS = ("username", "user_agent", "channel", "stream", "provider", "profile", "client_ip")

# Replace the entire snapshot at once so readers only see complete results.
live_snapshot = ((), None, False)
epg_snapshot = {}

QUALIFYING_SESSION_SQL = """(
    ended_at IS NULL
    OR (julianday(ended_at) - julianday(started_at)) * 86400 >= ?
)"""


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@contextmanager
def connect_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=15)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        with db:
            yield db
    finally:
        db.close()


def init_db():
    with connect_db() as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                received_at TEXT NOT NULL,
                event TEXT NOT NULL,
                username TEXT NOT NULL,
                user_agent TEXT NOT NULL,
                client_id TEXT,
                client_ip TEXT,
                channel TEXT,
                stream TEXT,
                provider TEXT,
                profile TEXT,
                raw_json TEXT NOT NULL,
                result TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL,
                user_agent TEXT NOT NULL,
                client_ip TEXT,
                channel TEXT,
                stream TEXT,
                provider TEXT,
                profile TEXT,
                started_at TEXT NOT NULL,
                ended_at TEXT,
                start_event_id INTEGER NOT NULL,
                stop_event_id INTEGER,
                end_reason TEXT,
                FOREIGN KEY(start_event_id) REFERENCES events(id),
                FOREIGN KEY(stop_event_id) REFERENCES events(id)
            );
            CREATE TABLE IF NOT EXISTS notification_settings (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                playback_enabled INTEGER NOT NULL DEFAULT 0
            );
            INSERT OR IGNORE INTO notification_settings (id) VALUES (1);
            CREATE TABLE IF NOT EXISTS playback_alert_attempts (
                channel_id TEXT NOT NULL,
                client_id TEXT NOT NULL,
                attempted_at TEXT NOT NULL,
                PRIMARY KEY (channel_id, client_id)
            );
            CREATE INDEX IF NOT EXISTS sessions_start_idx ON sessions(started_at DESC);
            CREATE INDEX IF NOT EXISTS sessions_identity_idx ON sessions(username, user_agent, ended_at);
            CREATE INDEX IF NOT EXISTS events_client_idx ON events(client_id);
            CREATE INDEX IF NOT EXISTS sessions_start_event_idx ON sessions(start_event_id);
            CREATE INDEX IF NOT EXISTS events_received_idx ON events(received_at DESC);
        """)
        columns = {row["name"] for row in db.execute("PRAGMA table_info(sessions)")}
        for name in ("program_title", "program_subtitle", "program_description"):
            if name not in columns:
                db.execute(f"ALTER TABLE sessions ADD COLUMN {name} TEXT")
        settings_columns = {row["name"] for row in db.execute("PRAGMA table_info(notification_settings)")}
        if "selected_users" not in settings_columns:
            db.execute("ALTER TABLE notification_settings ADD COLUMN selected_users TEXT")
        if "include_logo" not in settings_columns:
            db.execute("ALTER TABLE notification_settings ADD COLUMN include_logo INTEGER NOT NULL DEFAULT 0")


def clean(value, default=""):
    if value is None:
        return default
    return str(value).strip()


def record_event(payload):
    event = clean(payload.get("event")).lower()
    if event not in ("client_connect", "client_disconnect"):
        raise ValueError("event must be client_connect or client_disconnect")
    username = clean(payload.get("username"), "Unknown")
    user_agent = clean(payload.get("user_agent"), "-")
    received = now_iso()
    values = {
        "username": username,
        "user_agent": user_agent,
        "client_id": clean(payload.get("client_id")),
        "client_ip": clean(payload.get("client_ip")),
        "channel": clean(payload.get("channel")),
        "stream": clean(payload.get("stream")),
        "provider": clean(payload.get("provider")),
        "profile": clean(payload.get("profile")),
    }
    with connect_db() as db:
        cur = db.execute("""INSERT INTO events
            (received_at,event,username,user_agent,client_id,client_ip,channel,stream,provider,profile,raw_json,result)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (received,event,username,user_agent,values["client_id"],values["client_ip"],values["channel"],values["stream"],values["provider"],values["profile"],json.dumps(payload, ensure_ascii=False),"received"))
        event_id = cur.lastrowid
        result = "received"
        client_id = values["client_id"]
        matching_sessions = []
        if client_id:
            matching_sessions = db.execute("""
                SELECT sessions.id, sessions.ended_at FROM sessions
                JOIN events ON events.id = sessions.start_event_id
                WHERE events.client_id = ?
                ORDER BY sessions.started_at DESC, sessions.id DESC
            """, (client_id,)).fetchall()
        if event == "client_connect" and matching_sessions:
            result = "duplicate_connect"
        elif event == "client_connect":
            db.execute("""INSERT INTO sessions
                (username,user_agent,client_ip,channel,stream,provider,profile,started_at,start_event_id)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                (username,user_agent,values["client_ip"],values["channel"],values["stream"],values["provider"],values["profile"],received,event_id))
            result = "session_started"
        else:
            session = next((row for row in matching_sessions if row["ended_at"] is None), None)
            if not matching_sessions:
                session = db.execute("""
                    SELECT sessions.id FROM sessions
                    JOIN events ON events.id = sessions.start_event_id
                    WHERE sessions.username = ? AND sessions.user_agent = ?
                      AND sessions.ended_at IS NULL
                      AND (? = '' OR COALESCE(events.client_id, '') = '')
                    ORDER BY sessions.started_at DESC, sessions.id DESC LIMIT 1
                """, (username, user_agent, client_id)).fetchone()
            if session:
                db.execute("UPDATE sessions SET ended_at=?, stop_event_id=?, end_reason='webhook' WHERE id=?", (received,event_id,session["id"]))
                result = "session_ended"
            else:
                result = "unmatched_disconnect"
        db.execute("UPDATE events SET result=? WHERE id=?", (result,event_id))
    return result


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def read_notification_settings():
    with connect_db() as db:
        settings = db.execute("SELECT * FROM notification_settings WHERE id = 1").fetchone()
        users = [row[0] for row in db.execute("""
            SELECT DISTINCT username FROM sessions
            WHERE trim(username) <> '' AND username <> 'Unknown' ORDER BY username COLLATE NOCASE
        """)]
    return {
        "configured": PUSHOVER_CONFIGURED,
        "live_sync_enabled": bool(DISPATCHARR_URL),
        "playback_enabled": bool(settings["playback_enabled"]),
        "selected_users": json.loads(settings["selected_users"]) if settings["selected_users"] is not None else None,
        "include_logo": bool(settings["include_logo"]),
        "available_users": users,
        "min_watch_seconds": MIN_WATCH_SECONDS,
    }


def send_pushover(title, message, attachment=None):
    payload = {
        "token": PUSHOVER_APP_TOKEN,
        "user": PUSHOVER_USER_KEY,
        "title": title,
        "message": message,
    }
    if attachment:
        content, mime_type = attachment
        payload["attachment_base64"] = base64.b64encode(content).decode("ascii")
        payload["attachment_type"] = mime_type
    request = Request("https://api.pushover.net/1/messages.json", data=urlencode(payload).encode(),
                      headers={"Content-Type": "application/x-www-form-urlencoded"})
    try:
        with build_opener(NoRedirects()).open(request, timeout=5) as response:
            return json.load(response).get("status") == 1
    except (OSError, ValueError, AttributeError):
        return False


def read_channel_logo(logo_id):
    if not isinstance(logo_id, int) or logo_id < 1:
        return None
    request = Request(f"{DISPATCHARR_URL}/api/channels/logos/{logo_id}/cache/",
                      headers={"X-API-Key": DISPATCHARR_API_KEY})
    limit = 1024 * 1024
    try:
        with build_opener(NoRedirects()).open(request, timeout=3) as response:
            mime_type = response.headers.get_content_type()
            if mime_type not in ("image/png", "image/jpeg", "image/gif", "image/webp"):
                return None
            content = response.read(limit + 1)
            if 0 < len(content) <= limit:
                return content, mime_type
    except OSError:
        pass
    return None


def find_playback_logo(row):
    attachment = read_channel_logo(row.get("logo_id"))
    if attachment:
        return attachment
    channel_id = row["channel_id"]
    try:
        channels = fetch_dispatcharr_json("/api/channels/channels/by-uuids/", {"uuids": [channel_id]})
        for channel in channels:
            if channel.get("uuid") == channel_id:
                logo_id = channel.get("effective_logo_id") or channel.get("logo_id")
                if logo_id != row.get("logo_id"):
                    attachment = read_channel_logo(logo_id)
                break
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    if not attachment:
        print("Dispatcharr playback logo unavailable; sending text alert", flush=True)
    return attachment


def send_playback_alerts():
    if not PUSHOVER_CONFIGURED or not DISPATCHARR_URL:
        return
    rows, synced_at, failed = live_snapshot
    if failed or not synced_at or not rows:
        return
    settings = read_notification_settings()
    if not settings["playback_enabled"]:
        return

    now = datetime.now(timezone.utc)
    if now - datetime.fromisoformat(synced_at) > timedelta(seconds=POLL_SECONDS * 2):
        return
    programs = epg_snapshot
    for row in rows:
        started = row["started_at"]
        if not started or (now - datetime.fromisoformat(started)).total_seconds() < MIN_WATCH_SECONDS:
            continue
        with connect_db() as db:
            if settings["selected_users"] is not None:
                user = db.execute("""
                    SELECT sessions.username FROM sessions JOIN events ON events.id = sessions.start_event_id
                    WHERE events.client_id = ? AND trim(sessions.username) <> ''
                      AND sessions.username <> 'Unknown'
                    ORDER BY sessions.id DESC LIMIT 1
                """, (row["client_id"],)).fetchone()
                if not user or user[0] not in settings["selected_users"]:
                    continue
            claimed = db.execute("""
                INSERT OR IGNORE INTO playback_alert_attempts (channel_id, client_id, attempted_at)
                SELECT ?, ?, ? FROM notification_settings WHERE id = 1 AND playback_enabled = 1
            """, (row["channel_id"], row["client_id"], now.isoformat())).rowcount
        if not claimed:
            continue
        channel = row["channel"] or row["channel_id"]
        program = program_title_at(programs.get(row["channel_id"]), now)
        lines = [f"Channel: {channel[:250]}"]
        if program and program.casefold() != channel.casefold():
            lines.append(f"Program: {program[:300]}")
        if row["user_agent"]:
            lines.append(f"Device: {row['user_agent'][:250]}")
        attachment = find_playback_logo(row) if settings["include_logo"] else None
        message = "\n".join(lines)
        sent = (send_pushover("Sessionarr Playback", message, attachment)
                if attachment else send_pushover("Sessionarr Playback", message))
        if not sent:
            print("Pushover playback notification was not confirmed", flush=True)


def poll_playback_alerts():
    while True:
        try:
            send_playback_alerts()
        except (sqlite3.Error, ValueError) as exc:
            print(f"Sessionarr playback alert check failed ({type(exc).__name__})", flush=True)
        sleep(5)


def fetch_dispatcharr_status(channel_id=None):
    path = "/proxy/ts/status"
    if channel_id is not None:
        path += "/" + quote(channel_id, safe="")
    return fetch_dispatcharr_json(path)


def fetch_dispatcharr_json(path, payload=None):
    headers = {
        "Accept": "application/json",
        "X-API-Key": DISPATCHARR_API_KEY,
    }
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode()
    request = Request(DISPATCHARR_URL + path, headers=headers, data=data)
    with build_opener(NoRedirects()).open(request, timeout=5) as response:
        return json.load(response)


def read_dispatcharr_clients():
    summary = fetch_dispatcharr_status()
    if not isinstance(summary, dict) or not isinstance(summary.get("channels"), list):
        raise ValueError("Dispatcharr status is missing its channels list")
    clients = {}
    for channel in summary["channels"]:
        channel_id = clean(channel["channel_id"])
        if not channel_id:
            raise ValueError("Dispatcharr status is missing a channel ID")
        detail = channel
        if len(channel["clients"]) != channel["client_count"]:
            detail = fetch_dispatcharr_status(channel_id)
        if not isinstance(detail["clients"], list) or len(detail["clients"]) != detail["client_count"]:
            raise ValueError("Dispatcharr returned an incomplete client list")
        for client in detail["clients"]:
            client_id = clean(client["client_id"])
            if not client_id:
                raise ValueError("Dispatcharr status is missing a client ID")
            connected_at = client.get("connected_at")
            started_at = None
            if connected_at is not None:
                started_at = datetime.fromtimestamp(float(connected_at), timezone.utc).isoformat()
            clients[channel_id, client_id] = {
                "client_id": client_id,
                "channel_id": channel_id,
                "logo_id": detail.get("logo_id") or channel.get("logo_id"),
                "username": clean(client.get("username")),
                "user_agent": clean(client.get("user_agent")),
                "client_ip": clean(client.get("ip_address")),
                "channel": clean(detail.get("channel_name") or channel.get("channel_name")),
                "stream": clean(detail.get("stream_name") or channel.get("stream_name")),
                "provider": "",
                "profile": "",
                "started_at": started_at,
                "ended_at": None,
            }
    return tuple(clients.values())


def program_title_at(program, timestamp):
    if program and program[0] <= timestamp < program[1]:
        return program[2]
    return None


def refresh_dispatcharr_epg(clients):
    global epg_snapshot
    now = datetime.now(timezone.utc)
    channel_ids = sorted({client["channel_id"] for client in clients})
    programs = {
        channel_id: epg_snapshot[channel_id]
        for channel_id in channel_ids
        if program_title_at(epg_snapshot.get(channel_id), now)
    }
    missing = [channel_id for channel_id in channel_ids if channel_id not in programs]
    for offset in range(0, len(missing), 50):
        batch = missing[offset:offset + 50]
        listings = fetch_dispatcharr_json("/api/epg/current-programs/", {"channel_uuids": batch})
        if not isinstance(listings, list):
            raise ValueError("Dispatcharr EPG response must be a list")
        for listing in listings:
            channel_id = listing.get("channel_uuid")
            title = clean(listing.get("title"))
            if channel_id in batch and title:
                start = datetime.fromisoformat(listing["start_time"])
                end = datetime.fromisoformat(listing["end_time"])
                if start.tzinfo is not None and end.tzinfo is not None and start < end:
                    programs[channel_id] = (
                        start, end, title, clean(listing.get("sub_title")) or None,
                        clean(listing.get("description")) or None,
                    )
    epg_snapshot = programs

    starts = []
    for client in clients:
        if client["started_at"]:
            started_at = datetime.fromisoformat(client["started_at"])
            title = program_title_at(programs.get(client["channel_id"]), started_at)
            if title:
                program = programs[client["channel_id"]]
                subtitle, description = (program[3:] + (None, None))[:2]
                starts.append((title, subtitle, description, client["client_id"]))
    if starts:
        with connect_db() as db:
            db.executemany("""
                UPDATE sessions SET program_title = ?, program_subtitle = ?, program_description = ?
                WHERE program_title IS NULL AND id = (
                    SELECT sessions.id FROM sessions
                    JOIN events ON events.id = sessions.start_event_id
                    WHERE events.client_id = ?
                    ORDER BY sessions.id DESC LIMIT 1
                )
            """, starts)


def poll_dispatcharr():
    global live_snapshot
    epg_failed = False
    while True:
        try:
            clients = read_dispatcharr_clients()
            synced_at = now_iso()
        except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
            rows, synced_at, failed = live_snapshot
            if not failed:
                print(f"Dispatcharr live sync failed ({type(exc).__name__})", flush=True)
            live_snapshot = (rows, synced_at, True)
        else:
            try:
                refresh_dispatcharr_epg(clients)
                epg_failed = False
            except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error) as exc:
                if not epg_failed:
                    print(f"Dispatcharr program lookup failed ({type(exc).__name__})", flush=True)
                epg_failed = True
            live_snapshot = (clients, synced_at, False)
        sleep(POLL_SECONDS)


def read_live_sessions(filters):
    rows, _, _ = live_snapshot
    programs = epg_snapshot
    now = datetime.now(timezone.utc)
    matched = []
    with connect_db() as db:
        for client in rows:
            row = dict(client)
            program = programs.get(row["channel_id"])
            row["program_title"] = program_title_at(program, now)
            subtitle, description = (program[3:] + (None, None))[:2] if row["program_title"] else (None, None)
            row["program_subtitle"] = subtitle
            row["program_description"] = description
            webhook = db.execute("""
                SELECT sessions.* FROM sessions JOIN events ON events.id = sessions.start_event_id
                WHERE events.client_id = ?
                ORDER BY sessions.id DESC LIMIT 1
            """, (row["client_id"],)).fetchone()
            if webhook:
                row["id"] = webhook["id"]
                for field in (*SESSION_FILTERS, "started_at"):
                    row[field] = row[field] or webhook[field]
            row["username"] = row["username"] or "Unknown"
            if all(value.casefold() in clean(row[field]).casefold() for field, value in filters.items()):
                matched.append(row)
    return matched


def read_sessions(query):
    terms = []
    args = []
    filters = {}
    for key in SESSION_FILTERS:
        value = clean(query.get(key, [""])[0])
        if value:
            filters[key] = value
            terms.append(f"{key} LIKE ?")
            args.append(f"%{value}%")
    status = clean(query.get("status", [""])[0])
    if DISPATCHARR_URL or status == "ended":
        terms.append("ended_at IS NOT NULL")
    elif status == "active":
        terms.append("ended_at IS NULL")
    # Active sessions always show. Only completed short sessions are filtered.
    if query.get("include_short", ["0"])[0] != "1":
        terms.append(QUALIFYING_SESSION_SQL)
        args.append(MIN_WATCH_SECONDS)
    where = " WHERE " + " AND ".join(terms) if terms else ""
    limit = 500
    try:
        limit = min(1000, max(1, int(query.get("limit", ["500"])[0])))
    except ValueError:
        pass
    rows = []
    if not DISPATCHARR_URL or status != "active":
        with connect_db() as db:
            rows = [dict(row) for row in db.execute(
                f"SELECT * FROM sessions{where} ORDER BY started_at DESC LIMIT ?", (*args, limit)
            )]
    if DISPATCHARR_URL and status != "ended":
        rows.extend(read_live_sessions(filters))
        rows.sort(key=lambda row: row["started_at"] or "", reverse=True)
    return rows[:limit]


def read_stats():
    now = datetime.now(timezone.utc)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    week = today - timedelta(days=today.weekday())
    month = today.replace(day=1)
    history_sql = QUALIFYING_SESSION_SQL
    if DISPATCHARR_URL:
        history_sql += " AND ended_at IS NOT NULL"
    with connect_db() as db:
        active = db.execute("SELECT COUNT(*) FROM sessions WHERE ended_at IS NULL").fetchone()[0]
        today_count = db.execute(
            f"SELECT COUNT(*) FROM sessions WHERE started_at >= ? AND {history_sql}",
            (today.isoformat(timespec="seconds"), MIN_WATCH_SECONDS),
        ).fetchone()[0]
        week_count = db.execute(
            f"SELECT COUNT(*) FROM sessions WHERE started_at >= ? AND {history_sql}",
            (week.isoformat(timespec="seconds"), MIN_WATCH_SECONDS),
        ).fetchone()[0]
        month_count = db.execute(
            f"SELECT COUNT(*) FROM sessions WHERE started_at >= ? AND {history_sql}",
            (month.isoformat(timespec="seconds"), MIN_WATCH_SECONDS),
        ).fetchone()[0]
        last_7_days, last_30_days = (
            db.execute(
                f"SELECT COUNT(*) FROM sessions WHERE started_at >= ? AND {history_sql}",
                ((now - timedelta(days=days)).isoformat(timespec="seconds"), MIN_WATCH_SECONDS),
            ).fetchone()[0]
            for days in (7, 30)
        )
    live_rows, synced_at, failed = live_snapshot
    return {
        "active_streams": (len(live_rows) if synced_at else None) if DISPATCHARR_URL else active,
        "live_sync": {
            "enabled": bool(DISPATCHARR_URL),
            "last_success_at": synced_at,
            "failed": failed,
        },
        "streams_today": today_count,
        "streams_this_week": week_count,
        "streams_this_month": month_count,
        "streams_last_7_days": last_7_days,
        "streams_last_30_days": last_30_days,
        "timezone": "UTC",
        "min_watch_seconds": MIN_WATCH_SECONDS,
    }



def read_dashboard_stats(query):
    now = datetime.now(timezone.utc)
    period = query.get("period", ["7"])[0]
    cutoff = now - timedelta(days=30 if period == "30" else 7)
    if period == "today":
        try:
            cutoff = datetime.fromisoformat(query.get("since", [""])[0])
            if not now - timedelta(hours=26) <= cutoff <= now:
                raise ValueError
        except (TypeError, ValueError):
            cutoff = now.replace(hour=0, minute=0, second=0, microsecond=0)
    identity = "user_agent" if query.get("device", ["0"])[0] == "1" else "username"
    with connect_db() as db:
        rows = [dict(row) for row in db.execute("""
            SELECT username, user_agent, channel, started_at, ended_at FROM sessions
            WHERE (? = 0 AND ended_at IS NULL)
               OR (julianday(ended_at) > julianday(?)
                   AND ROUND((julianday(ended_at) - julianday(started_at)) * 86400, 3) >= ?)
        """, (bool(DISPATCHARR_URL), cutoff.isoformat(), MIN_WATCH_SECONDS))]
    if DISPATCHARR_URL:
        live_rows, _, failed = live_snapshot
        if not failed and live_rows:
            rows.extend(read_live_sessions({}))
    identities, channels, changes = {}, {}, {}
    total = 0
    for row in rows:
        if not row["started_at"]:
            continue
        start = max(cutoff, datetime.fromisoformat(row["started_at"]))
        end = min(now, datetime.fromisoformat(row["ended_at"])) if row["ended_at"] else now
        if end <= start:
            continue
        seconds = (end - start).total_seconds()
        total += seconds
        for counts, field in ((identities, identity), (channels, "channel")):
            name = clean(row[field])
            if name and name not in ("Unknown", "-"):
                counts[name] = counts.get(name, 0) + seconds
        changes[start] = changes.get(start, 0) + 1
        changes[end] = changes.get(end, 0) - 1
    active = peak = 0
    for moment in sorted(changes):
        active += changes[moment]
        peak = max(peak, active)
    return {
        "top_identity": max(sorted(identities), key=identities.get, default=None),
        "top_channel": max(sorted(channels), key=channels.get, default=None),
        "watch_seconds": int(total),
        "peak_viewers": peak,
    }


def read_recent_values():
    fields = ("username", "user_agent", "channel", "stream", "provider", "client_ip")
    values = {}
    with connect_db() as db:
        for field in fields:
            rows = db.execute(f"""
                SELECT {field} AS value
                FROM sessions
                WHERE {field} IS NOT NULL AND trim({field}) <> ''
                GROUP BY {field}
                ORDER BY MAX(started_at) DESC
            """).fetchall()
            values[field] = [row["value"] for row in rows]
    return values


def dispatcharr_stats_url():
    base_url = (DISPATCHARR_WEB_URL or DISPATCHARR_URL).rstrip("/")
    try:
        url = urlparse(base_url)
        if (url.scheme in ("http", "https") and url.hostname
                and url.username is None and not url.query and not url.fragment
                and not any(character.isspace() or character == "\\" for character in base_url)):
            return base_url + "/stats"
    except ValueError:
        pass
    return None


def page_html():
    icon_version = sha256(ICON_PATH.read_bytes()).hexdigest()[:16]
    stats_url = dispatcharr_stats_url()
    badge = '<div class=badge id=count>Loading…</div>'
    if stats_url:
        badge = (
            f'<a class=badge id=count href="{escape(stats_url, quote=True)}"'
            ' target="_blank" rel="noopener noreferrer"'
            ' title="Open Dispatcharr Stats in a new tab">Loading…</a>'
        )
    return """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'><title>Sessionarr</title><link rel="icon" type="image/svg+xml" href="/favicon.svg?v=__ICON_VERSION__">
<style>
:root{color-scheme:dark;--bg:#0c1117;--panel:#141c25;--line:#293541;--muted:#93a4b5;--text:#edf4fa;--green:#5ce0ad;--amber:#ffd166}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:15px/1.45 system-ui,Segoe UI,sans-serif}.wrap{max-width:1500px;margin:auto;padding:32px 24px}.head{display:flex;justify-content:space-between;gap:16px;align-items:center;margin-bottom:24px}.brand{display:flex;align-items:center;gap:14px}.logo{width:52px;height:52px;object-fit:contain;flex:none}.brand-copy h1{font-size:34px;line-height:1.1;font-weight:850;letter-spacing:-.045em;margin:0 0 5px;background:linear-gradient(110deg,#edf4fa 10%,#5ce0ad 72%,#ffd166);background-clip:text;-webkit-background-clip:text;color:transparent}.sub{color:var(--muted)}.head-actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap}.badge{text-decoration:none}.head-actions a.badge:hover,.head-actions a.badge:focus-visible{text-decoration:underline}.settings{color:var(--muted)}.settings summary{cursor:pointer}.settings label{display:flex;align-items:center;gap:6px;padding-top:6px}.badge{border:1px solid var(--line);padding:8px 12px;border-radius:999px;color:var(--green);white-space:nowrap}form{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:16px;display:grid;grid-template-columns:repeat(4,minmax(150px,1fr)) auto auto;gap:10px;margin-bottom:18px}input,select,button{font:inherit;border-radius:8px;padding:10px 12px;border:1px solid var(--line);background:#0e151d;color:var(--text)}button{cursor:pointer;background:#225f50;border-color:#307c68}button.secondary{background:transparent}.tablewrap{overflow:auto;border:1px solid var(--line);border-radius:14px;background:var(--panel)}table{width:100%;border-collapse:collapse;min-width:1000px}th,td{text-align:left;padding:12px 14px;border-bottom:1px solid var(--line);vertical-align:top}th{font-size:12px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted);position:sticky;top:0;background:var(--panel);white-space:nowrap}th button.sort{all:unset;display:inline-flex;align-items:center;gap:7px;cursor:pointer;color:inherit;font:inherit}th button.sort:hover,th button.sort:focus-visible{color:var(--text)}.sort-mark{font-size:10px;color:var(--green)}tr:last-child td{border-bottom:0}.state{color:var(--green)}.ended{color:var(--muted)}.empty{color:var(--muted);padding:28px;text-align:center}.device{font-size:12px;color:var(--muted);max-width:250px;overflow-wrap:anywhere}.foot{color:var(--muted);font-size:12px;margin-top:12px}@media(max-width:900px){form{grid-template-columns:repeat(2,minmax(120px,1fr))}.head{align-items:start;flex-direction:column}}@media(max-width:520px){.wrap{padding:22px 14px}.logo{width:44px;height:44px}.brand-copy h1{font-size:29px}form{grid-template-columns:1fr 1fr}.badge{align-self:flex-start}}
@media(max-width:700px){
  .wrap{padding:18px 12px}
  .head{gap:12px;margin-bottom:16px}
  .head-actions{width:100%;justify-content:space-between}
  .settings summary,.badge{min-height:44px}
  .settings summary{padding:10px 0}
  form{grid-template-columns:repeat(2,minmax(0,1fr));padding:12px;gap:8px}
  form input,form select,form button{min-width:0;min-height:44px;width:100%;font-size:16px}
  form select{grid-column:1/-1;order:-1}
  .tablewrap{overflow:visible;border:0;background:transparent}
  table,tbody{display:block;min-width:0}
  thead{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%)}
  thead:focus-within{position:static;width:auto;height:auto;clip-path:none}
  tbody tr{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px 14px;
    padding:14px;margin-bottom:10px;border:1px solid var(--line);border-radius:12px;background:var(--panel)}
  tbody td{display:block;min-width:0;padding:0;border:0;overflow-wrap:anywhere}
  tbody td:first-child,tbody td[data-full],tbody .empty{grid-column:1/-1}
  tbody td[data-label]::before{content:attr(data-label);display:block;
    margin-bottom:2px;color:var(--muted);font-size:12px}
  tbody .empty{padding:12px}
  .device{max-width:none}
}
  .filter-field{display:flex;min-width:0;position:relative}
  .filter-field input{flex:1;width:100%;min-width:0;border-radius:8px 0 0 8px}
  .filter-picker{flex:none}
  .filter-picker summary{display:grid;place-items:center;height:100%;min-width:42px;cursor:pointer;
    list-style:none;border:1px solid var(--line);border-left:0;border-radius:0 8px 8px 0;background:#0e151d}
  .filter-picker summary::-webkit-details-marker{display:none}
  .filter-options{display:grid;gap:2px;position:absolute;inset-inline:0;top:100%;z-index:3;
    max-height:240px;overflow:auto;padding:6px;background:var(--panel);border:1px solid var(--line);border-radius:8px}
  .filter-options button{width:100%;text-align:left;overflow-wrap:anywhere;background:#0e151d}
  .dashboard-stats{flex:1;min-width:0;width:100%}
  .stats-range{display:flex;align-items:center;gap:8px;color:var(--muted);font-size:13px}
  .stats-range select{padding:4px 8px}
  .dashboard-stats dl{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin:6px 0 0}
  .dashboard-stats dl div{padding:8px 10px;border:1px solid var(--line);border-radius:8px;background:var(--panel)}
  .dashboard-stats dt{font-size:12px;color:var(--muted)}
  .dashboard-stats dd{margin:2px 0 0;font-weight:600;overflow-wrap:anywhere}
  .program-details summary{cursor:pointer}
  .program-details p{margin:4px 0;white-space:pre-line}
  #alert-users{width:100%;max-width:240px}
  @media(max-width:700px){.dashboard-stats dl{grid-template-columns:repeat(2,minmax(0,1fr))}}
.short-filter{display:flex;align-items:center;gap:6px}
.short-filter input{width:auto;min-height:0}
</style></head><body><main class=wrap><div class=head><div class=brand><img class=logo src="/icon.svg?v=__ICON_VERSION__" alt="Sessionarr logo"><div class=brand-copy><h1>Sessionarr</h1><div class=sub>Dispatcharr Connection History</div></div></div><section class=dashboard-stats aria-label="Viewing statistics">
<label class=stats-range>Activity <select id=stats-period><option value=today>Today</option><option value=7 selected>Last 7 days</option><option value=30>Last 30 days</option></select></label>
<dl><div><dt id=stats-identity-label>Most active user</dt><dd id=stats-identity>—</dd></div>
<div><dt>Most popular channel</dt><dd id=stats-channel>—</dd></div>
<div><dt>Total watch time</dt><dd id=stats-watch>—</dd></div>
<div><dt>Peak concurrent viewers</dt><dd id=stats-peak>—</dd></div></dl>
</section><div class=head-actions><details class=settings><summary>Settings</summary><label><input type=checkbox id=device-only>Show device only</label><div id=pushover-settings><label><input type=checkbox id=playback-alerts disabled>Enable playback alerts</label>
<label for=alert-audience>Notify for</label><select id=alert-audience disabled><option value=all>All users</option><option value=selected>Selected users</option></select>
<label id=alert-users-label for=alert-users hidden>Users</label><select id=alert-users multiple size=4 hidden></select>
<label><input type=checkbox id=alert-logo disabled>Include channel logo</label>
<button type=button class=secondary id=save-pushover disabled>Save alert settings</button><button type=button class=secondary id=test-pushover disabled>Send test notification</button><div class=foot id=pushover-status role=status></div></div></details>__SESSIONS_BADGE__</div></div>
<form id=filters><div class=filter-field><input name=username autocomplete=off placeholder=Username aria-label=Username><details class=filter-picker><summary aria-label="Browse username values" title="Browse choices">▾</summary><div class=filter-options id=recent-username>Loading…</div></details></div><div class=filter-field><input name=user_agent autocomplete=off placeholder='Device / user agent' aria-label='Device / user agent'><details class=filter-picker><summary aria-label="Browse device / user agent values" title="Browse choices">▾</summary><div class=filter-options id=recent-user_agent>Loading…</div></details></div><div class=filter-field><input name=channel autocomplete=off placeholder=Channel aria-label=Channel><details class=filter-picker><summary aria-label="Browse channel values" title="Browse choices">▾</summary><div class=filter-options id=recent-channel>Loading…</div></details></div><div class=filter-field><input name=stream autocomplete=off placeholder=Stream aria-label=Stream><details class=filter-picker><summary aria-label="Browse stream values" title="Browse choices">▾</summary><div class=filter-options id=recent-stream>Loading…</div></details></div><div class=filter-field><input name=provider autocomplete=off placeholder=Provider aria-label=Provider><details class=filter-picker><summary aria-label="Browse provider values" title="Browse choices">▾</summary><div class=filter-options id=recent-provider>Loading…</div></details></div><div class=filter-field><input name=client_ip autocomplete=off placeholder='Client IP' aria-label='Client IP'><details class=filter-picker><summary aria-label="Browse client ip values" title="Browse choices">▾</summary><div class=filter-options id=recent-client_ip>Loading…</div></details></div><select name=status aria-label='Session status'><option value=''>All sessions</option><option value=active selected>Active</option><option value=ended>Ended</option></select><label class=short-filter><input type=checkbox name=include_short value=1>Include short sessions</label><button type=submit>Search</button><button type=button class=secondary id=clear>Clear</button></form>
<div class=tablewrap><table role=table><thead role=rowgroup><tr role=row><th aria-sort=none><button class=sort type=button data-sort=status>Status <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=username><span id=device-heading>User / device</span> <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=channel>Channel / program / stream <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=duration>Duration <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=provider>Provider / profile <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=client_ip>IP <span class=sort-mark></span></button></th><th aria-sort=descending><button class=sort type=button data-sort=started_at>Started <span class=sort-mark>▼</span></button></th><th aria-sort=none><button class=sort type=button data-sort=ended_at>Ended <span class=sort-mark></span></button></th></tr></thead><tbody id=rows role=rowgroup><tr role=row><td role=cell colspan=8 class=empty>Loading…</td></tr></tbody></table></div><div class=foot id=live-sync role=status></div><div class=foot> Active sessions always appear. Completed sessions shorter than <span id=min-watch>60</span> seconds are hidden by default (raw webhook events remain stored). The latest 500 matching sessions are shown by default.</div></main>
<script>
const form=document.querySelector('#filters');
const deviceOnly=document.querySelector('#device-only');
const deviceOnlyPreference='sessionarr.deviceOnly';
try { deviceOnly.checked=localStorage.getItem(deviceOnlyPreference)==='true'; } catch {}
function updateDeviceColumn(){
  document.querySelector('#device-heading').textContent=deviceOnly.checked?'Device':'User / device';
  render();
}
deviceOnly.addEventListener('change',()=>{
  try { localStorage.setItem(deviceOnlyPreference,String(deviceOnly.checked)); } catch {}
  updateDeviceColumn();
});
const audience=document.querySelector('#alert-audience');
const alertUsers=document.querySelector('#alert-users');
const alertLogo=document.querySelector('#alert-logo');
const savePushover=document.querySelector('#save-pushover');
function showAlertUsers(){
  const visible=audience.value==='selected';
  alertUsers.hidden=!visible;
  document.querySelector('#alert-users-label').hidden=!visible;
}
audience.addEventListener('change',showAlertUsers);
const playbackAlerts=document.querySelector('#playback-alerts');
const testPushover=document.querySelector('#test-pushover');
const pushoverStatus=document.querySelector('#pushover-status');
let notificationSettings;
function renderNotificationSettings(){
  playbackAlerts.checked=notificationSettings.playback_enabled;
  const selected=notificationSettings.selected_users;
  audience.value=selected===null?'all':'selected';
  alertUsers.replaceChildren(...[...new Set([...notificationSettings.available_users,...(selected||[])])].map(user=>{
    const option=document.createElement('option');
    option.textContent=user;
    option.value=user;
    option.selected=selected?.includes(user)||false;
    return option;
  }));
  alertLogo.checked=notificationSettings.include_logo;
  audience.disabled=alertUsers.disabled=alertLogo.disabled=savePushover.disabled=!notificationSettings.configured;
  showAlertUsers();
  playbackAlerts.disabled=!(notificationSettings.configured&&notificationSettings.live_sync_enabled);
  testPushover.disabled=!notificationSettings.configured;
  pushoverStatus.textContent=!notificationSettings.configured?'Set Pushover credentials in Portainer.':
    !notificationSettings.live_sync_enabled?'Playback alerts require Dispatcharr live sync.':
    'One alert per connection after '+notificationSettings.min_watch_seconds+' seconds.';
}
async function loadNotificationSettings(){
  try {
    const response=await fetch('/api/notifications');
    if(!response.ok)throw Error();
    notificationSettings=await response.json();
    renderNotificationSettings();
  } catch { pushoverStatus.textContent='Unable to load notification settings.'; }
}
savePushover.addEventListener('click',async()=>{
  savePushover.disabled=true;
  try {
    const response=await fetch('/api/notifications',{
      method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        playback_enabled:playbackAlerts.checked,
        selected_users:audience.value==='selected'?[...alertUsers.selectedOptions].map(option=>option.value):null,
        include_logo:alertLogo.checked
      })
    });
    if(!response.ok)throw Error();
    notificationSettings=await response.json();
    renderNotificationSettings();
  } catch {
    renderNotificationSettings();
    pushoverStatus.textContent='Unable to save notification settings.';
  }
});
testPushover.addEventListener('click',async()=>{
  testPushover.disabled=true;
  pushoverStatus.textContent='Sending test notification…';
  try {
    const response=await fetch('/api/notifications/test',{
      method:'POST',headers:{'Content-Type':'application/json'},body:'{}'
    });
    if(!response.ok)throw Error();
    pushoverStatus.textContent='Test notification sent.';
  } catch { pushoverStatus.textContent='Test failed. Check your credentials and network connection.'; }
  finally { testPushover.disabled=!notificationSettings.configured; }
});
loadNotificationSettings();
let sessions=[];
let sortKey='started_at';
let sortDirection=-1;
function date(value){return value?new Date(value).toLocaleString():''}
function seconds(x){if(!x.started_at)return null;return Math.max(0,Math.floor(((x.ended_at?Date.parse(x.ended_at):Date.now())-Date.parse(x.started_at))/1000))}
function duration(x){const total=seconds(x);if(total===null)return '—';return Math.floor(total/3600)+'h '+Math.floor(total%3600/60)+'m '+total%60+'s'}
function esc(value){return String(value||'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function sortValue(x,key){if(key==='username'&&deviceOnly.checked)key='user_agent';if(key==='status')return x.ended_at?1:0;if(key==='duration')return seconds(x);if(key==='started_at')return x.started_at?Date.parse(x.started_at):null;if(key==='ended_at')return x.ended_at?Date.parse(x.ended_at):null;return String(x[key]||'').toLocaleLowerCase()}
function sortedRows(){return [...sessions].sort((a,b)=>{const av=sortValue(a,sortKey),bv=sortValue(b,sortKey);if(av===null&&bv===null)return 0;if(av===null)return 1;if(bv===null)return -1;if(av<bv)return -1*sortDirection;if(av>bv)return sortDirection;return 0})}
function renderProgram(row){
  const title=row.program_title?.trim();
  const parts=[title?.toLowerCase()!==row.channel?.trim().toLowerCase()?title:null,row.program_subtitle];
  const label=parts.filter(Boolean).map(esc).join(' · ');
  if(row.program_description){
    return '<details class=program-details><summary>'+(label||'Program details')+'</summary><p>'+esc(row.program_description)+'</p></details>';
  }
  return label?'<div>'+label+'</div>':'';
}
const statsPeriod=document.querySelector('#stats-period');
let statsRequest=0;
async function loadDashboardStats(){
  const request=++statsRequest;
  const device=deviceOnly.checked;
  document.querySelector('#stats-identity-label').textContent=device?'Most active device':'Most active user';
  document.querySelector('#stats-identity').textContent='—';
  const midnight=new Date();
  midnight.setHours(0,0,0,0);
  const query=new URLSearchParams({period:statsPeriod.value,since:midnight.toISOString(),device:device?'1':'0'});
  try {
    const response=await fetch('/api/dashboard-stats?'+query);
    if(!response.ok)throw Error();
    const stats=await response.json();
    if(request!==statsRequest)return;
    document.querySelector('#stats-identity').textContent=stats.top_identity||'—';
    document.querySelector('#stats-channel').textContent=stats.top_channel||'—';
    const minutes=Math.floor(stats.watch_seconds/60);
    document.querySelector('#stats-watch').textContent=Math.floor(minutes/60)+'h '+(minutes%60)+'m';
    document.querySelector('#stats-peak').textContent=stats.peak_viewers;
  } catch {
    if(request===statsRequest){
      for(const id of ['stats-channel','stats-watch','stats-peak'])document.querySelector('#'+id).textContent='—';
    }
  }
}
statsPeriod.addEventListener('change',loadDashboardStats);
deviceOnly.addEventListener('change',loadDashboardStats);
function render(){const body=document.querySelector('#rows');const rows=sortedRows();document.querySelector('#count').textContent=rows.length+' session'+(rows.length===1?'':'s');for(const button of document.querySelectorAll('button[data-sort]')){const active=button.dataset.sort===sortKey;button.parentElement.setAttribute('aria-sort',active?(sortDirection===1?'ascending':'descending'):'none');button.querySelector('.sort-mark').textContent=active?(sortDirection===1?'▲':'▼'):'↕'}if(!rows.length){body.innerHTML='<tr role=row><td role=cell colspan=8 class=empty>No matching sessions yet</td></tr>';return}body.innerHTML=rows.map(x=>'<tr role=row><td role=cell class="'+(x.ended_at?'ended':'state')+'">'+(x.ended_at?'Ended':'Active')+'</td><td role=cell data-full>'+(deviceOnly.checked?esc(x.user_agent):esc(x.username)+'<div class=device>'+esc(x.user_agent)+'</div>')+'</td><td role=cell data-full>'+esc(x.channel)+renderProgram(x)+'<div class=device>'+esc(x.stream)+'</div></td><td role=cell data-label="Duration">'+duration(x)+'</td><td role=cell data-label="Provider / profile">'+esc(x.provider)+'<div class=device>'+esc(x.profile)+'</div></td><td role=cell data-label="IP">'+esc(x.client_ip)+'</td><td role=cell data-label="Started">'+esc(date(x.started_at))+'</td><td role=cell data-label="Ended">'+esc(date(x.ended_at)||'—')+'</td></tr>').join('')}
async function load(){try{const query=new URLSearchParams(new FormData(form));const response=await fetch('/api/connections?'+query);if(!response.ok)throw new Error('Request failed');sessions=await response.json();render()}catch(error){document.querySelector('#count').textContent='Unable to load';document.querySelector('#rows').innerHTML='<tr role=row><td role=cell colspan=8 class=empty>Could not load sessions. Please refresh and try again.</td></tr>'}}
const pickers=[...form.querySelectorAll('.filter-picker')];
for(const picker of pickers){
  picker.addEventListener('toggle',async()=>{
    if(!picker.open)return;
    for(const other of pickers){if(other!==picker)other.open=false}
    const input=picker.parentElement.querySelector('input');
    const list=picker.querySelector('.filter-options');
    list.textContent='Loading…';
    try {
      const response=await fetch('/api/suggestions');
      if(!response.ok)throw Error();
      const values=(await response.json())[input.name]||[];
      if(!picker.open)return;
      list.replaceChildren(...['',...values].map(value=>{
        const option=document.createElement('button');
        option.type='button';
        option.textContent=value||'Any';
        option.addEventListener('click',()=>{
          input.value=value;
          picker.open=false;
          input.focus();
          load();
        });
        return option;
      }));
    } catch { list.textContent='Unable to load choices.'; }
  });
}
document.addEventListener('click',event=>{
  for(const picker of pickers){if(!picker.contains(event.target))picker.open=false}
});
form.addEventListener('keydown',event=>{
  const picker=event.target.closest('.filter-picker');
  if(event.key==='Escape'&&picker?.open){
    picker.open=false;
    picker.querySelector('summary').focus();
  }
});
document.querySelectorAll('button[data-sort]').forEach(button=>button.addEventListener('click',()=>{const next=button.dataset.sort;if(next===sortKey)sortDirection*=-1;else{sortKey=next;sortDirection=1}render()}));
form.addEventListener('submit',event=>{event.preventDefault();load()});
form.elements.status.addEventListener('change',load);
form.elements.include_short.addEventListener('change',()=>{
  if(form.elements.include_short.checked&&form.elements.status.value==='active'){
    form.elements.status.value='ended';
  }
  load();
});
document.querySelector('#clear').addEventListener('click',()=>{form.reset();load()});
async function loadSettings(){try{const response=await fetch('/api/stats');if(!response.ok)return;const data=await response.json();document.querySelector('#min-watch').textContent=data.min_watch_seconds??60;const sync=data.live_sync;if(sync?.enabled){const message=sync.last_success_at?'Last live sync '+date(sync.last_success_at):'Waiting for live data';document.querySelector('#live-sync').textContent=sync.failed?'Live sync failed. '+message:message}}catch(error){}}
if(deviceOnly.checked)updateDeviceColumn();
loadSettings();loadDashboardStats();load();setInterval(()=>{loadSettings();loadDashboardStats();load()},30000);
</script></body></html>""".replace("__ICON_VERSION__", icon_version).replace("__SESSIONS_BADGE__", badge, 1)


class Handler(BaseHTTPRequestHandler):
    def send_json(self, code, value):
        body = json.dumps(value, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ('/favicon.svg', '/icon.svg'):
            body = ICON_PATH.read_bytes()
            self.send_response(200)
            self.send_header('Content-Type', 'image/svg+xml; charset=utf-8')
            self.send_header('Cache-Control', 'public, max-age=86400')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            return self.wfile.write(body)
        if parsed.path == "/health":
            return self.send_json(200, {"status": "ok"})
        if parsed.path == "/api/connections":
            return self.send_json(200, read_sessions(parse_qs(parsed.query)))
        if parsed.path == "/api/suggestions":
            return self.send_json(200, read_recent_values())
        if parsed.path == "/api/notifications":
            return self.send_json(200, read_notification_settings())
        if parsed.path == "/api/dashboard-stats":
            return self.send_json(200, read_dashboard_stats(parse_qs(parsed.query)))
        if parsed.path == "/api/stats":
            return self.send_json(200, read_stats())
        if parsed.path == "/":
            body = page_html().encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            return self.wfile.write(body)
        self.send_json(404, {"error": "not found"})

    def post_notification_settings(self, path):
        if self.headers.get_content_type() != "application/json":
            return self.send_json(415, {"error": "expected application/json"})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 32768:
                return self.send_json(413, {"error": "invalid payload size"})
            payload = json.loads(self.rfile.read(length))
        except (ValueError, UnicodeDecodeError):
            return self.send_json(400, {"error": "invalid JSON"})
        if not isinstance(payload, dict):
            return self.send_json(400, {"error": "expected JSON object"})
        if path == "/api/notifications/test":
            if not PUSHOVER_CONFIGURED:
                return self.send_json(409, {"error": "Pushover is not configured"})
            if not send_pushover("Sessionarr Test", "Pushover is connected to Sessionarr."):
                return self.send_json(502, {"error": "Pushover did not confirm delivery"})
            return self.send_json(200, {"status": "sent"})
        enabled = payload.get("playback_enabled")
        if not isinstance(enabled, bool):
            return self.send_json(400, {"error": "playback_enabled must be a boolean"})
        if enabled and not (PUSHOVER_CONFIGURED and DISPATCHARR_URL):
            return self.send_json(409, {"error": "Pushover credentials and live sync are required"})
        with connect_db() as db:
            current = db.execute("SELECT selected_users, include_logo FROM notification_settings WHERE id = 1").fetchone()
            selected = payload.get("selected_users", json.loads(current[0]) if current[0] is not None else None)
            include_logo = payload.get("include_logo", bool(current[1]))
            if (selected is not None and (not isinstance(selected, list)
                    or any(not isinstance(user, str) or not user.strip() for user in selected))):
                return self.send_json(400, {"error": "selected_users must be a list of usernames or null"})
            if not isinstance(include_logo, bool):
                return self.send_json(400, {"error": "include_logo must be a boolean"})
            db.execute("""
                UPDATE notification_settings SET playback_enabled = ?, selected_users = ?, include_logo = ?
                WHERE id = 1
            """, (enabled, json.dumps(selected) if selected is not None else None, include_logo))
        return self.send_json(200, read_notification_settings())

    def do_POST(self):
        path = urlparse(self.path).path
        if path in ("/api/notifications", "/api/notifications/test"):
            return self.post_notification_settings(path)
        if path != "/webhooks/dispatcharr":
            return self.send_json(404, {"error": "not found"})
        if WEBHOOK_TOKEN and self.headers.get("Authorization") != f"Bearer {WEBHOOK_TOKEN}":
            return self.send_json(401, {"error": "unauthorized"})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1_000_000:
                return self.send_json(413, {"error": "payload must be between 1 byte and 1 MB"})
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict):
                raise ValueError("JSON body must be an object")
            result = record_event(payload)
            return self.send_json(202, {"status": result})
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
            return self.send_json(400, {"error": str(exc)})
        except Exception:
            return self.send_json(500, {"error": "could not store event"})

    def log_message(self, fmt, *args):
        print(f"{self.log_date_time_string()} {fmt % args}", flush=True)


if __name__ == "__main__":
    if DISPATCHARR_URL:
        endpoint = urlparse(DISPATCHARR_URL)
        if endpoint.scheme not in ("http", "https") or not endpoint.hostname or not DISPATCHARR_API_KEY:
            raise SystemExit("Live sync requires an HTTP(S) DISPATCHARR_URL and DISPATCHARR_API_KEY")
    init_db()
    if DISPATCHARR_URL:
        Thread(target=poll_dispatcharr, daemon=True).start()
        if PUSHOVER_CONFIGURED:
            Thread(target=poll_playback_alerts, daemon=True).start()
    port = int(os.environ.get("PORT", "8080"))
    print(f"Listening on 0.0.0.0:{port}; database: {DB_PATH}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
