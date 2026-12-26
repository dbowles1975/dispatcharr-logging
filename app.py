import json
import os
import sqlite3
from datetime import timedelta
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


DB_PATH = os.environ.get("DB_PATH", "/data/connections.db")
WEBHOOK_TOKEN = os.environ.get("WEBHOOK_TOKEN", "")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    return db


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
            CREATE INDEX IF NOT EXISTS sessions_start_idx ON sessions(started_at DESC);
            CREATE INDEX IF NOT EXISTS sessions_identity_idx ON sessions(username, user_agent, ended_at);
            CREATE INDEX IF NOT EXISTS events_received_idx ON events(received_at DESC);
        """)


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
        if event == "client_connect":
            db.execute("""INSERT INTO sessions
                (username,user_agent,client_ip,channel,stream,provider,profile,started_at,start_event_id)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                (username,user_agent,values["client_ip"],values["channel"],values["stream"],values["provider"],values["profile"],received,event_id))
            result = "session_started"
        else:
            session = db.execute("""SELECT id FROM sessions
                WHERE username=? AND user_agent=? AND ended_at IS NULL
                ORDER BY started_at DESC, id DESC LIMIT 1""", (username,user_agent)).fetchone()
            if session:
                db.execute("UPDATE sessions SET ended_at=?, stop_event_id=?, end_reason='webhook' WHERE id=?", (received,event_id,session["id"]))
                result = "session_ended"
            else:
                result = "unmatched_disconnect"
        db.execute("UPDATE events SET result=? WHERE id=?", (result,event_id))
    return result


def read_sessions(query):
    terms = []
    args = []
    for key in ("username", "user_agent", "channel", "stream", "provider", "profile", "client_ip"):
        value = clean(query.get(key, [""])[0])
        if value:
            terms.append(f"{key} LIKE ?")
            args.append(f"%{value}%")
    status = clean(query.get("status", [""])[0])
    if status == "active":
        terms.append("ended_at IS NULL")
    elif status == "ended":
        terms.append("ended_at IS NOT NULL")
    where = " WHERE " + " AND ".join(terms) if terms else ""
    limit = 500
    try:
        limit = min(1000, max(1, int(query.get("limit", ["500"])[0])))
    except ValueError:
        pass
    with connect_db() as db:
        rows = db.execute(f"SELECT * FROM sessions{where} ORDER BY started_at DESC LIMIT ?", (*args, limit)).fetchall()
    return [dict(r) for r in rows]


def read_stats():
    now = datetime.now(timezone.utc)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    week = today - timedelta(days=today.weekday())
    month = today.replace(day=1)
    with connect_db() as db:
        active = db.execute("SELECT COUNT(*) FROM sessions WHERE ended_at IS NULL").fetchone()[0]
        today_count = db.execute("SELECT COUNT(*) FROM sessions WHERE started_at >= ?", (today.isoformat(timespec="seconds"),)).fetchone()[0]
        week_count = db.execute("SELECT COUNT(*) FROM sessions WHERE started_at >= ?", (week.isoformat(timespec="seconds"),)).fetchone()[0]
        month_count = db.execute("SELECT COUNT(*) FROM sessions WHERE started_at >= ?", (month.isoformat(timespec="seconds"),)).fetchone()[0]
    return {
        "active_streams": active,
        "streams_today": today_count,
        "streams_this_week": week_count,
        "streams_this_month": month_count,
        "timezone": "UTC",
    }


def page_html():
    return """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'><title>Dispatcharr Connection History</title><link rel="icon" type="image/svg+xml" href="/favicon.svg">
<style>
:root{color-scheme:dark;--bg:#0c1117;--panel:#141c25;--line:#293541;--muted:#93a4b5;--text:#edf4fa;--green:#5ce0ad;--amber:#ffd166}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:15px/1.45 system-ui,Segoe UI,sans-serif}.wrap{max-width:1500px;margin:auto;padding:32px 24px}.head{display:flex;justify-content:space-between;gap:16px;align-items:end;margin-bottom:24px}h1{font-size:28px;margin:0 0 4px}.sub{color:var(--muted)}.badge{border:1px solid var(--line);padding:8px 12px;border-radius:999px;color:var(--green)}form{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:16px;display:grid;grid-template-columns:repeat(4,minmax(150px,1fr)) auto auto;gap:10px;margin-bottom:18px}input,select,button{font:inherit;border-radius:8px;padding:10px 12px;border:1px solid var(--line);background:#0e151d;color:var(--text)}button{cursor:pointer;background:#225f50;border-color:#307c68}button.secondary{background:transparent}.tablewrap{overflow:auto;border:1px solid var(--line);border-radius:14px;background:var(--panel)}table{width:100%;border-collapse:collapse;min-width:1000px}th,td{text-align:left;padding:12px 14px;border-bottom:1px solid var(--line);vertical-align:top}th{font-size:12px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted);position:sticky;top:0;background:var(--panel)}tr:last-child td{border-bottom:0}.state{color:var(--green)}.ended{color:var(--muted)}.empty{color:var(--muted);padding:28px;text-align:center}.device{font-size:12px;color:var(--muted);max-width:250px;overflow-wrap:anywhere}.foot{color:var(--muted);font-size:12px;margin-top:12px}@media(max-width:900px){form{grid-template-columns:repeat(2,minmax(120px,1fr))}.head{align-items:start;flex-direction:column}}
</style></head><body><main class=wrap><div class=head><div><h1>Dispatcharr Connection History</h1><div class=sub>Webhook events and device sessions</div></div><div class=badge id=count>Loading…</div></div>
<form id=filters><input name=username placeholder=Username><input name=user_agent placeholder='Device / user agent'><input name=channel placeholder=Channel><input name=stream placeholder=Stream><input name=provider placeholder=Provider><input name=client_ip placeholder='Client IP'><select name=status><option value=''>All sessions</option><option value=active>Active</option><option value=ended>Ended</option></select><button>Search</button><button type=button class=secondary id=clear>Clear</button></form>
<div class=tablewrap><table><thead><tr><th>Status</th><th>Started</th><th>Ended</th><th>Duration</th><th>User / device</th><th>Channel / stream</th><th>Provider / profile</th><th>IP</th></tr></thead><tbody id=rows><tr><td colspan=8 class=empty>Loading…</td></tr></tbody></table></div><div class=foot>Times are recorded by the receiver in UTC. The latest 500 matching sessions are shown by default.</div></main>
<script>
const fields=['username','user_agent','channel','stream','provider','client_ip'];function date(x){return x?new Date(x).toLocaleString():''}function duration(a,b){let s=Math.max(0,Math.floor(((b?new Date(b):new Date())-new Date(a))/1000));return `${Math.floor(s/3600)}h ${Math.floor(s%3600/60)}m ${s%60}s`}async function load(){let q=new URLSearchParams(new FormData(document.querySelector('#filters')));let data=await(await fetch('/api/connections?'+q)).json();document.querySelector('#count').textContent=`${data.length} session${data.length===1?'':'s'}`;let body=document.querySelector('#rows');if(!data.length){body.innerHTML='<tr><td colspan=8 class=empty>No matching sessions yet</td></tr>';return}body.innerHTML=data.map(x=>`<tr><td class=${x.ended_at?'ended':'state'}>${x.ended_at?'Ended':'Active'}</td><td>${date(x.started_at)}</td><td>${date(x.ended_at)||'—'}</td><td>${duration(x.started_at,x.ended_at)}</td><td>${esc(x.username)}<div class=device>${esc(x.user_agent)}</div></td><td>${esc(x.channel)}<div class=device>${esc(x.stream)}</div></td><td>${esc(x.provider)}<div class=device>${esc(x.profile)}</div></td><td>${esc(x.client_ip)}</td></tr>`).join('')}function esc(s){return String(s||'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}document.querySelector('#filters').addEventListener('submit',e=>{e.preventDefault();load()});document.querySelector('#clear').onclick=()=>{document.querySelector('#filters').reset();load()};load();setInterval(load,30000)
</script></body></html>"""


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
            with open('/app/static/dispatcharr-logging.svg', 'rb') as icon:
                body = icon.read()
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

    def do_POST(self):
        if urlparse(self.path).path != "/webhooks/dispatcharr":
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
    init_db()
    port = int(os.environ.get("PORT", "8080"))
    print(f"Listening on 0.0.0.0:{port}; database: {DB_PATH}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
