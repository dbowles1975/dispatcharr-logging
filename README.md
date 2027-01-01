# Sessionarr

A small Docker service that receives Dispatcharr client connect/disconnect webhooks, stores the original JSON and a searchable session history in SQLite, and provides a browser-based history view.

## Configure the webhook target

The receiver listens at:

```text
http://connection-history:8080/webhooks/dispatcharr
```

Both the connect and disconnect webhook should POST their JSON to this same path. In the supplied Compose file, `connection-history` must be on the same Docker network as Dispatcharr. The network name defaults to `proxy`; set `DISPATCHARR_NETWORK` if your network uses a different name.

The browser interface is available through Traefik at the hostname configured with `APP_HOST` (default `sessionarr.local`). The container listens on port 8080. The optional host port mapping defaults to 8484 for direct LAN access.

## Traefik and Homepage

The Compose file enables Traefik routing on the `proxy` network. Set these Portainer stack environment variables to match your Traefik setup:

```text
APP_HOST=connections.example.lan
TRAEFIK_ENTRYPOINTS=websecure
DISPATCHARR_NETWORK=proxy
```

The default router uses HTTPS (`websecure`) and TLS. If your Traefik uses a different entrypoint, change `TRAEFIK_ENTRYPOINTS`. Configure DNS or a local hosts entry for `APP_HOST` to point at Traefik. If your Traefik instance requires an explicit certificate resolver, add a `traefik.http.routers.sessionarr.tls.certresolver=<resolver-name>` label to the service.

The Homepage icon is served at `https://<APP_HOST>/icon.svg` (also available at `/favicon.svg`). In Homepage, use the URL as the service icon, for example:

```yaml
- Sessionarr:
    - Connection History:
        href: https://connections.example.lan
        icon: https://connections.example.lan/icon.svg
        widget:
          type: customapi
          url: http://connection-history:8080/api/stats
          refreshInterval: 60000
          mappings:
            - field: active_streams
              label: Active
              format: number
            - field: streams_today
              label: Today
              format: number
            - field: streams_last_7_days
              label: Last 7 days
              format: number
            - field: streams_last_30_days
              label: Last 30 days
              format: number
```

## Start it

The GitHub Actions workflow builds and publishes `ghcr.io/dbowles1975/sessionarr:latest` on each push to `main`, and a version tag when a `v*` tag is pushed. The image is linked to this public repository so Portainer can pull it without registry credentials.

In Portainer, add a stack from the public Git repository:

```text
Repository URL: https://github.com/dbowles1975/sessionarr
Compose path: docker-compose.yml
```

The stack uses the `latest` image tag. When updating the stack in Portainer, enable its option to always pull the latest image, or use **Pull and redeploy** after a new image has been published.

The stack connects to the external Docker network named `proxy`. If your network uses a different name, set it in a `.env` file alongside the Compose file:

```text
DISPATCHARR_NETWORK=your_dispatcharr_network
```

If a webhook editor supports custom headers, protect the endpoint by setting a long random `WEBHOOK_TOKEN` in `.env`, then configure the header `Authorization: Bearer <same-token>` on both webhooks. Leave it unset if Dispatcharr cannot send custom headers and the service is only reachable on a trusted Docker network.

## Live sync with Dispatcharr

To source the Active view and Homepage active count from Dispatcharr, add these
Portainer stack environment variables and redeploy:

```text
DISPATCHARR_URL=http://dispatcharr:9191
DISPATCHARR_API_KEY=<Dispatcharr admin API key>
DISPATCHARR_POLL_SECONDS=30
```

Use the actual container DNS name and internal port on the shared Docker network.
Set the API key in Portainer without committing it to Git. Leave the URL empty
to use webhook-based active tracking.

Sessionarr polls `/proxy/ts/status` and requests per-channel detail if the
summary omits clients. It retains the last successful snapshot on a failed poll
and shows the sync status in the dashboard. Before the first successful poll,
the active count is `null`. With live sync enabled, the today/week/month counters
count completed sessions that meet the watch-duration threshold. Webhooks
continue to supply history and enrich API clients when their IDs match. Polling
does not modify existing SQLite rows.

## Dashboard preferences

In **Settings**, select **Show device only** to display the device or user
agent in the table without the username. The preference is saved in the current
browser. Username filters and API fields remain available.

The sessions badge links to Dispatcharr Stats in a new tab when a Dispatcharr
URL is configured. It uses `DISPATCHARR_URL` by default. If that address is
only reachable within Docker, set `DISPATCHARR_WEB_URL` to the base URL you
open in your browser, for example `https://dispatcharr.example.com`.

## Pushover alerts

Set `PUSHOVER_APP_TOKEN` to your Sessionarr application token and
`PUSHOVER_USER_KEY` to your Pushover user or group key in Portainer, then
redeploy. In Sessionarr **Settings**, use **Send test notification** and then
**Enable playback alerts**. Playback alerts start disabled and require
Dispatcharr live sync. Use **Notify for** to choose all connections or selected webhook usernames. Unmatched users are skipped in selected mode. **Include channel logo** adds the Dispatcharr logo when available. Click **Save alert settings** to apply your choices. Settings are stored in the history volume.

A connection still active when it reaches `MIN_WATCH_SECONDS` is eligible for
one alert, including the channel, program title when available, and device.
Already-active connections can qualify when you turn alerts on. To avoid
duplicates after an uncertain delivery or restart, Sessionarr records each
automatic send attempt in SQLite and logs unconfirmed sends.

## Program titles

Live sync uses Dispatcharr's `/api/epg/current-programs/` endpoint to look up
guide listings by active channel UUID. The dashboard and `/api/connections`
show the current program on active connections. Completed sessions retain the
program scheduled at playback start when a matching listing was observed
during polling. `program_title` is `null` when no matching listing was captured.
This includes existing history and connections that end before the first poll.
If the Dispatcharr version lacks the endpoint or the guide has a gap, live
sessions and webhook history remain available.

The API also exposes `program_subtitle` and `program_description` when the
guide provides them. Expand the program in the dashboard to read its description.

## Dashboard viewing statistics

The four panels default to the last seven days. Choose Today or Last 30 days
to change the window. Rankings use time watched within that window. Watch time
sums concurrent connections, and peak viewers counts simultaneous connections.
The dashboard uses the browser's local midnight for Today. Device-only mode
ranks devices in place of users. The table filters do not affect the panels.

## Minimum watch duration

Sessionarr suppresses brief completed sessions caused by buffering or reconnects. The
default minimum is **60 seconds**. Active sessions always remain visible, and every
webhook event (including short connections) remains stored in SQLite.

Set the threshold in the Portainer stack environment or `.env`:

```text
MIN_WATCH_SECONDS=60
```

Use `30` for a less aggressive filter, `120` for two minutes, or `0` to
show all completed sessions. Redeploy Sessionarr after changing this setting.
The history page, `/api/connections`, and the today/week/month counts in
`/api/stats` apply the threshold. The `active_streams` count includes all clients from the configured live source. Existing short sessions are not deleted and reappear if the
threshold is lowered.

## How session matching works

Connects open one session per supplied client ID. A repeated connect is stored as a raw event and does not open another session. Disconnects use the client ID when available. When either side lacks an ID, Sessionarr falls back to the newest open session with the same username and user agent. If a disconnect has no matching open session, the raw event is still kept and marked as unmatched. Every webhook body is retained in the database for later inspection. Timestamps are receiver arrival times in UTC because the payload templates do not include event timestamps.

The history page supports substring filters for username, user agent, channel, stream, provider, and IP, plus active/ended status. It refreshes every 30 seconds. The JSON API is available at `/api/connections` with the same filters. Summary counts for active streams and sessions started today, this week, and this month are available at `/api/stats`; calendar periods use UTC. The rolling counts cover the preceding 7 and 30 days and use the same session eligibility rules.

## Payload expectations

The service accepts `client_connect` and `client_disconnect` events, with fields `username`, `user_agent`, `client_ip`, `channel`, `stream`, `provider`, `profile`, and `client_id`. Unknown optional fields remain preserved in the raw JSON. `client_id` is used for webhook matching and to associate live clients with stored webhook metadata.
