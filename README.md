# MBTA Alerts Discord Bot

Streams MBTA subway delays and suspensions (Red, Orange, Blue, Green, Mattapan) from the public MBTA V3 API and posts them to a Discord channel as they happen. Everything goes to one channel; members can opt in to pings for the lines they ride.

## How it behaves

- Holds a live connection to the MBTA alerts stream (server-sent events). Changes arrive within seconds, with no polling.
- Keeps only the effects in `ALERT_EFFECTS` at or above `MIN_SEVERITY`, and only alerts whose active period includes right now.
- **New alert:** posts an embed in the alert channel, including the time frame and longer details when the MBTA provides them.
- **Updated alert:** edits the original message in place.
- **Cleared or expired alert:** waits `RESOLVE_GRACE_SECONDS` (default 3 minutes) in case the MBTA briefly drops and re-adds it, then edits the message to "Resolved" and greys it out. Resolved messages are deleted after `RESOLVED_DELETE_HOURS` (default 6).
- **Severe alerts** (effect in `SEVERE_EFFECTS`, or severity at or above `SEVERE_SEVERITY`): posted in the alert channel with a ping to `OWNER_ID`. They are never sent by DM. If an existing alert becomes severe, the bot replies to it with a ping, because edits don't notify anyone.
- **Line roles:** an admin picks a role per line with `/linerole`; members join or leave it with `/subscribe` and `/unsubscribe`. Each new alert on that line pings the role once (updates don't ping again).
- **Quiet hours:** set per server with `/quiethours`, in the `TIMEZONE` time zone (default `America/New_York`). During them, alerts are still posted, but silently and with no pings. A severe alert that's still active when quiet hours end gets its owner ping then. Line-role pings missed during quiet hours are not sent later. Health DMs ignore quiet hours.
- **Health warnings:** if the MBTA stream stays down for `STREAM_DOWN_ALERT_MINUTES` (default 10), the owner gets a DM, and another when it recovers. The same happens if a server's alert channel stays broken (deleted, missing permissions, or failing updates) for `CHANNEL_PROBLEM_MINUTES` (default 3). DMs are used only for problems with the bot itself.
- If the connection drops, it reconnects automatically (backoff of 1s up to 60s). After a reconnect the MBTA re-sends the full state, so nothing is missed or duplicated.
- Once a minute it re-checks the alerts it already holds, so alerts that expire or whose start time arrives are handled even when the stream is quiet.

## Slash commands

| Command | Who | What |
|---|---|---|
| `/setchannel [channel]` | Manage Server | Where alerts get posted (defaults to current channel). Anything active is posted immediately. |
| `/stopalerts` | Manage Server | Stop posting alerts in this server |
| `/linerole line [role]` | Manage Server | Role to ping for new alerts on a line. Leave out the role to stop. Warns if the role can't be handed out or pinged. |
| `/quiethours [start] [end]` | Manage Server | Post without pings between two times, e.g. `22:00` and `07:00`. Leave both out to turn off. |
| `/subscribe line` / `/unsubscribe line` | Anyone | Join or leave a line's role |
| `/alerts [line]` | Anyone | Current alerts, shown only to you |
| `/status` | Anyone | Is the bot connected to the MBTA feed? Shows last update, alert counts, reconnects, filters, and this server's channel, line roles and quiet hours (shown only to you). The owner also sees every server the bot is in and anything broken: missing channel permissions, failed updates, deleted or unusable roles. |

## Setup on the Raspberry Pi 5

### 1. Create the Discord application
1. Go to https://discord.com/developers/applications and create an application.
2. **Bot** tab: reset/copy the token. No privileged intents are needed.
3. **OAuth2 > URL Generator**: scopes `bot` and `applications.commands`; bot permissions *Send Messages*, *Embed Links*, *Read Message History*, plus *Manage Roles* if you'll use line roles (the bot's role must sit above the line roles in Server Settings > Roles). Open the generated URL to invite the bot.

### 2. Get an MBTA API key (required)
Request a free key at https://api-v3.mbta.com. The MBTA does not allow anonymous access to streaming, so the bot won't start without one.

### 3. Install
The project uses [uv](https://docs.astral.sh/uv/). `uv sync` installs the Python version in `.python-version` (3.13) and the exact packages in `uv.lock`, so the Pi runs what was tested.
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh  # installs uv to ~/.local/bin; open a new shell after
cd ~/mbta-alerts-bot                             # the project folder, copied over or cloned with git
uv sync --frozen                                 # creates .venv exactly as uv.lock says
cp .env.example .env && nano .env                # paste DISCORD_TOKEN and MBTA_API_KEY
chmod 600 .env
```
Don't copy `.venv` from another computer; `uv sync` builds the right one for the Pi.

### 4. Try it
```bash
uv run bot.py
```
You should see `Received full alert state: N alerts` within a few seconds. In your server, run `/setchannel`, then `/alerts`.

### 5. Run it as a service
Edit `User` and paths in `mbta-alerts.service` if yours differ from `pi`, then:
```bash
sudo cp mbta-alerts.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mbta-alerts
journalctl -u mbta-alerts -f        # watch logs
```
The service starts `.venv/bin/python` directly, so booting never needs uv or the network.

### Updating
After copying or pulling new code:
```bash
uv sync --frozen && sudo systemctl restart mbta-alerts
```
To upgrade a package, change its version in `pyproject.toml`, run `uv lock`, run the tests, and commit both files.

## Owner pings and DMs

Set `OWNER_ID` in `.env` to your numeric Discord user ID: in Discord, turn on Developer Mode (User Settings > Advanced), then right-click your name and choose Copy User ID. If it's blank the bot falls back to the owner of the Discord application. For DMs to work, you must share a server with the bot and allow DMs from server members. `/status` shows who gets pinged.

## Tuning

- **Too noisy?** Raise `MIN_SEVERITY` (0-10 scale) or trim `ALERT_EFFECTS`.
- **Missing alerts you expected?** Temporarily set `MIN_SEVERITY=0` and widen `ALERT_EFFECTS`. Effect names follow the GTFS-realtime spec (e.g. `DELAY`, `SUSPENSION`, `SHUTTLE`, `STATION_CLOSURE`).
- **Reconnecting too often?** The MBTA docs don't state keep-alive timing, so the bot reconnects if the stream is silent for `STREAM_STALL_SECONDS` (default 300). That is harmless but you'll see it in the log; raise the value if it bothers you.
- Elevator/escalator-only notices are excluded automatically by the API's default activity filter.

## Troubleshooting

- `MBTA stream error: ... 403` or `401`: the API key is wrong or missing.
- `Set MBTA_API_KEY ...` on startup: the key is empty in `.env`.
- Nothing posted but `/alerts` shows alerts: run `/setchannel` again and check the bot can send messages and embeds there.

## Tests
```bash
uv run python -m unittest discover -s tests -v
```
They need no network and no Discord library. `test_core.py` covers parsing, filtering, active periods, the SSE parser, the stream request, and the SQLite store. `test_bot.py` runs the posting/editing/resolving, pings, quiet hours, problem DMs and reconnect logic against stand-ins for Discord, so it checks our logic but not how the real discord.py is called.

## Ideas for later
- Show affected stations in each alert.
- Add Commuter Rail or bus lines (extend `SUBWAY_ROUTES` and `LINES` in `mbta.py`).