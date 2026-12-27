import json
import os
import sqlite3
from datetime import timedelta
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


DB_PATH = os.environ.get("DB_PATH", "/data/connections.db")
WEBHOOK_TOKEN = os.environ.get("WEBHOOK_TOKEN", "")
# Short completed connections can be buffering/reconnect noise. Never discard the raw events.
MIN_WATCH_SECONDS = max(0, int(os.environ.get("MIN_WATCH_SECONDS", "60")))

QUALIFYING_SESSION_SQL = """(
    ended_at IS NULL
    OR (julianday(ended_at) - julianday(started_at)) * 86400 >= ?
)"""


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
    # Active sessions always show. Only completed short sessions are filtered.
    terms.append(QUALIFYING_SESSION_SQL)
    args.append(MIN_WATCH_SECONDS)
    where = " WHERE " + " AND ".join(terms)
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
        today_count = db.execute(
            f"SELECT COUNT(*) FROM sessions WHERE started_at >= ? AND {QUALIFYING_SESSION_SQL}",
            (today.isoformat(timespec="seconds"), MIN_WATCH_SECONDS),
        ).fetchone()[0]
        week_count = db.execute(
            f"SELECT COUNT(*) FROM sessions WHERE started_at >= ? AND {QUALIFYING_SESSION_SQL}",
            (week.isoformat(timespec="seconds"), MIN_WATCH_SECONDS),
        ).fetchone()[0]
        month_count = db.execute(
            f"SELECT COUNT(*) FROM sessions WHERE started_at >= ? AND {QUALIFYING_SESSION_SQL}",
            (month.isoformat(timespec="seconds"), MIN_WATCH_SECONDS),
        ).fetchone()[0]
    return {
        "active_streams": active,
        "streams_today": today_count,
        "streams_this_week": week_count,
        "streams_this_month": month_count,
        "timezone": "UTC",
        "min_watch_seconds": MIN_WATCH_SECONDS,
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
                LIMIT 50
            """).fetchall()
            values[field] = [row["value"] for row in rows]
    return values


def page_html():
    return """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'><title>Sessionarr</title><link rel="icon" type="image/svg+xml" href="/favicon.svg">
<style>
:root{color-scheme:dark;--bg:#0c1117;--panel:#141c25;--line:#293541;--muted:#93a4b5;--text:#edf4fa;--green:#5ce0ad;--amber:#ffd166}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:15px/1.45 system-ui,Segoe UI,sans-serif}.wrap{max-width:1500px;margin:auto;padding:32px 24px}.head{display:flex;justify-content:space-between;gap:16px;align-items:center;margin-bottom:24px}.brand{display:flex;align-items:center;gap:14px}.logo{width:52px;height:52px;object-fit:contain;flex:none}.brand-copy h1{font-size:34px;line-height:1.1;font-weight:850;letter-spacing:-.045em;margin:0 0 5px;background:linear-gradient(110deg,#edf4fa 10%,#5ce0ad 72%,#ffd166);background-clip:text;-webkit-background-clip:text;color:transparent}.sub{color:var(--muted)}.badge{border:1px solid var(--line);padding:8px 12px;border-radius:999px;color:var(--green);white-space:nowrap}form{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:16px;display:grid;grid-template-columns:repeat(4,minmax(150px,1fr)) auto auto;gap:10px;margin-bottom:18px}input,select,button{font:inherit;border-radius:8px;padding:10px 12px;border:1px solid var(--line);background:#0e151d;color:var(--text)}button{cursor:pointer;background:#225f50;border-color:#307c68}button.secondary{background:transparent}.tablewrap{overflow:auto;border:1px solid var(--line);border-radius:14px;background:var(--panel)}table{width:100%;border-collapse:collapse;min-width:1000px}th,td{text-align:left;padding:12px 14px;border-bottom:1px solid var(--line);vertical-align:top}th{font-size:12px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted);position:sticky;top:0;background:var(--panel);white-space:nowrap}th button.sort{all:unset;display:inline-flex;align-items:center;gap:7px;cursor:pointer;color:inherit;font:inherit}th button.sort:hover,th button.sort:focus-visible{color:var(--text)}.sort-mark{font-size:10px;color:var(--green)}tr:last-child td{border-bottom:0}.state{color:var(--green)}.ended{color:var(--muted)}.empty{color:var(--muted);padding:28px;text-align:center}.device{font-size:12px;color:var(--muted);max-width:250px;overflow-wrap:anywhere}.foot{color:var(--muted);font-size:12px;margin-top:12px}@media(max-width:900px){form{grid-template-columns:repeat(2,minmax(120px,1fr))}.head{align-items:start;flex-direction:column}}@media(max-width:520px){.wrap{padding:22px 14px}.logo{width:44px;height:44px}.brand-copy h1{font-size:29px}form{grid-template-columns:1fr 1fr}.badge{align-self:flex-start}}
</style></head><body><main class=wrap><div class=head><div class=brand><img class=logo src="/icon.svg" alt="Sessionarr logo"><div class=brand-copy><h1>Sessionarr</h1><div class=sub>Dispatcharr Connection History</div></div></div><div class=badge id=count>Loading…</div></div>
<form id=filters><input name=username list=recent-username autocomplete=off placeholder=Username aria-label=Username><datalist id=recent-username></datalist><input name=user_agent list=recent-user_agent autocomplete=off placeholder='Device / user agent' aria-label='Device / user agent'><datalist id=recent-user_agent></datalist><input name=channel list=recent-channel autocomplete=off placeholder=Channel aria-label=Channel><datalist id=recent-channel></datalist><input name=stream list=recent-stream autocomplete=off placeholder=Stream aria-label=Stream><datalist id=recent-stream></datalist><input name=provider list=recent-provider autocomplete=off placeholder=Provider aria-label=Provider><datalist id=recent-provider></datalist><input name=client_ip list=recent-client_ip autocomplete=off placeholder='Client IP' aria-label='Client IP'><datalist id=recent-client_ip></datalist><select name=status aria-label='Session status'><option value=''>All sessions</option><option value=active>Active</option><option value=ended>Ended</option></select><button type=submit>Search</button><button type=button class=secondary id=clear>Clear</button></form>
<div class=tablewrap><table><thead><tr><th aria-sort=none><button class=sort type=button data-sort=status>Status <span class=sort-mark></span></button></th><th aria-sort=descending><button class=sort type=button data-sort=started_at>Started <span class=sort-mark>▼</span></button></th><th aria-sort=none><button class=sort type=button data-sort=ended_at>Ended <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=duration>Duration <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=username>User / device <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=channel>Channel / stream <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=provider>Provider / profile <span class=sort-mark></span></button></th><th aria-sort=none><button class=sort type=button data-sort=client_ip>IP <span class=sort-mark></span></button></th></tr></thead><tbody id=rows><tr><td colspan=8 class=empty>Loading…</td></tr></tbody></table></div><div class=foot>Times are recorded by the receiver in UTC. Active sessions always appear. Completed sessions shorter than <span id=min-watch>60</span> seconds are hidden (raw webhook events remain stored). The latest 500 matching sessions are shown by default.</div></main>
<script>
const form=document.querySelector('#filters');
let sessions=[];
let sortKey='started_at';
let sortDirection=-1;
function date(value){return value?new Date(value).toLocaleString():''}
function seconds(x){return Math.max(0,Math.floor(((x.ended_at?Date.parse(x.ended_at):Date.now())-Date.parse(x.started_at))/1000))}
function duration(x){const total=seconds(x);return Math.floor(total/3600)+'h '+Math.floor(total%3600/60)+'m '+total%60+'s'}
function esc(value){return String(value||'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function sortValue(x,key){if(key==='status')return x.ended_at?1:0;if(key==='duration')return seconds(x);if(key==='started_at')return x.started_at?Date.parse(x.started_at):null;if(key==='ended_at')return x.ended_at?Date.parse(x.ended_at):null;return String(x[key]||'').toLocaleLowerCase()}
function sortedRows(){return [...sessions].sort((a,b)=>{const av=sortValue(a,sortKey),bv=sortValue(b,sortKey);if(av===null&&bv===null)return 0;if(av===null)return 1;if(bv===null)return -1;if(av<bv)return -1*sortDirection;if(av>bv)return sortDirection;return 0})}
function render(){const body=document.querySelector('#rows');const rows=sortedRows();document.querySelector('#count').textContent=rows.length+' session'+(rows.length===1?'':'s');for(const button of document.querySelectorAll('button[data-sort]')){const active=button.dataset.sort===sortKey;button.parentElement.setAttribute('aria-sort',active?(sortDirection===1?'ascending':'descending'):'none');button.querySelector('.sort-mark').textContent=active?(sortDirection===1?'▲':'▼'):'↕'}if(!rows.length){body.innerHTML='<tr><td colspan=8 class=empty>No matching sessions yet</td></tr>';return}body.innerHTML=rows.map(x=>'<tr><td class="'+(x.ended_at?'ended':'state')+'">'+(x.ended_at?'Ended':'Active')+'</td><td>'+esc(date(x.started_at))+'</td><td>'+esc(date(x.ended_at)||'—')+'</td><td>'+duration(x)+'</td><td>'+esc(x.username)+'<div class=device>'+esc(x.user_agent)+'</div></td><td>'+esc(x.channel)+'<div class=device>'+esc(x.stream)+'</div></td><td>'+esc(x.provider)+'<div class=device>'+esc(x.profile)+'</div></td><td>'+esc(x.client_ip)+'</td></tr>').join('')}
async function load(){try{const query=new URLSearchParams(new FormData(form));const response=await fetch('/api/connections?'+query);if(!response.ok)throw new Error('Request failed');sessions=await response.json();render()}catch(error){document.querySelector('#count').textContent='Unable to load';document.querySelector('#rows').innerHTML='<tr><td colspan=8 class=empty>Could not load sessions. Please refresh and try again.</td></tr>'}}
async function loadSuggestions(){try{const response=await fetch('/api/suggestions');if(!response.ok)return;const values=await response.json();for(const field of ['username','user_agent','channel','stream','provider','client_ip']){const list=document.querySelector('#recent-'+field);list.replaceChildren(...(values[field]||[]).map(value=>{const option=document.createElement('option');option.value=value;return option}))}}catch(error){}}
document.querySelectorAll('button[data-sort]').forEach(button=>button.addEventListener('click',()=>{const next=button.dataset.sort;if(next===sortKey)sortDirection*=-1;else{sortKey=next;sortDirection=1}render()}));
form.addEventListener('submit',event=>{event.preventDefault();load()});
form.elements.status.addEventListener('change',load);
document.querySelector('#clear').addEventListener('click',()=>{form.reset();load()});
async function loadSettings(){try{const response=await fetch('/api/stats');if(!response.ok)return;const data=await response.json();document.querySelector('#min-watch').textContent=data.min_watch_seconds??60}catch(error){}}
loadSettings();loadSuggestions();load();setInterval(load,30000);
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
            with open('/app/static/sessionarr.svg', 'rb') as icon:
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
        if parsed.path == "/api/suggestions":
            return self.send_json(200, read_recent_values())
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
