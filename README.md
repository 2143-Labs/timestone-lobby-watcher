# timestone-lobby-watcher

Standalone home of the lobby-watcher service (moved out of the Timestone-dev
monorepo). Private dev tool (not shipped to players). Headless service that
polls **all Timestone v0.6+ rooms** (lobby key `TimestoneRoom=1`, full rooms
included, no protocol filter) every 15 s through the public Steamworks
lobby-search API. Pre-0.6 lobbies (`Timestone=1`) are not watched. Emits
structured **tracing events** as log lines, and optionally runs a Discord bot
with slash commands (set `DISCORD_TOKEN`).

## How it runs

Prerequisites - on the machine running it:

- Steam **Linux client running and logged in** as an account that **owns UMVC3**
  (appid 357190). The Steamworks API operates as the logged-in Steam user; there
  is no server-side equivalent. Without this, the service logs `event="init_failed"`
  every 5 s and exits with status 1 after 12 failed attempts.
- No config, no flags, no `steam_appid.txt`. One instance per machine. Logs go
  to stdout, coloured only when stdout is a terminal (plain text when the
  wrapper appends to a file); Ctrl+C stops it.

```bash
nix run .                    # built binary, logs to the terminal
nix build                    # → ./result/bin/lobby-watcher

# dev loop:
nix develop                  # sets STEAM_SDK_LOCATION + LD_LIBRARY_PATH
cargo run
```

## Self-recovery

If no lobby poll completes for 120 s the watcher logs `event="stalled"` and
exits with status 1. The NixOS wrapper that runs it on the steam VM
(`lobby-watcher-up`) respawns it after 10 s, which re-initialises the
Steamworks client. This recovers from a wedged Steamworks callback pipe, where
the process stays alive but no callback is ever delivered again.

The same wrapper restarts it after 12 failed `SteamAPI_Init` attempts (about a
minute). Each failed attempt leaks a file descriptor inside the Steam client
library, so retrying forever in one process ends in `Too many open files`.

## Lobby lifecycle log

The watcher appends one plain-text line to `./lobby-watcher.log` every time a
lobby is **created** or **deleted** (the events in the table below, diffed
against the previous poll) - a persistent history of every lobby seen, ready
to grow into a database later. Override the path with `LOBBY_LOG_FILE`. The
file is opened append-only per event, so it survives restarts and can be
rotated or deleted while the watcher runs; a write failure only logs a warning
and never stops the watcher. `tail -f lobby-watcher.log` to watch live.

Each line is one event, one row (name/host are `{:?}`-escaped so quotes,
tabs, or other odd characters in player text never break the line):

```
2026-09-08T19:40:01Z created id=109775999888744469 name="Party \"Up\"" host="John\tDoe" protocol="1" members=2 owner=76561198000000000
2026-09-08T19:43:02Z deleted id=109775999888744469 name="Party \"Up\"" host="John\tDoe" protocol="1" members=2 owner=76561198000000000
```

Columns: UTC timestamp, event (`created` / `deleted`), then the lobby fields
from the events table. A `start` line bookends each process run.

Running 24/7 (e.g. a NixOS box where Steam stays up):

```bash
  $(nix build --no-link --print-out-paths .)/bin/lobby-watcher
tail -f ~/.local/state/lobby-watcher.log   # where the wrapper writes
```

## Discord bot (optional)

Set `DISCORD_TOKEN` to enable the built-in bot. Set `DISCORD_GUILD_ID` to
register commands instantly in one server (otherwise global registration is
used, which can take up to an hour to propagate).

- `/mm` - posts a complex embed listing every open Timestone lobby (busiest
  first): one field per lobby with name, host, protocol, player count, and a
  `https://mm.b.hero.rehab/joinlobby/…` join link for each lobby. Name, host
  and protocol are written by whoever hosts the room, so the embed escapes
  Discord markdown in them and caps their length (no injected masked links).

- **Live lobby card** - set `DISCORD_LOBBY_CHANNEL_ID` (a text-channel
  snowflake, right-click → Copy Channel ID) and the bot keeps a single message
  in that channel updated with the same embed after every poll (~15 s). On
  restart it finds and reuses the existing card (no duplicates); if the message
  was deleted it reposts; if the channel/permissions are bad it logs
  `event="card_error"` and runs without the card.

```bash
DISCORD_TOKEN=... DISCORD_GUILD_ID=... DISCORD_LOBBY_CHANNEL_ID=... nix run .
```

If the server runs a third-party message-logging bot (YAGPDB, Carl-bot, …),
add the lobby-card channel (or this bot) to the logger's ignore list - every
15 s card edit would otherwise be recorded as a log entry (~5,760/day).

Player counts on Discord match the room: Steam's member count is real players,
host included. Timestone creates each room with a Steam member limit one above
the size its host chose (listing headroom, so full rooms still appear in
Steam's lobby search) and publishes that size as the `capacity` lobby data, so
the embed shows `members` of `limit - 1` ("1/8 players", "8/8 players
(full)"). The structured events and `lobby-watcher.log` keep Steam's raw
numbers.

Updating a deployed watcher: it is built into the system closure through the
`timestone-lobby-watcher` flake input in dotfiles, and the `lobby-watcher-up`
wrapper has the old binary's store path baked in. After `nixos-rebuild switch`
reboot the steam VM so the autostart wrapper relaunches the new binary. A
graphical-session restart is not enough: a wrapper from an earlier session can
outlive it and keep respawning the old binary next to the new one, and then
both edit the Discord card. After the reboot, check that
`pgrep -x lobby-watcher` prints exactly one PID and that
`readlink /proc/$(pgrep -x lobby-watcher)/exe` is the path in
`/run/current-system/sw/bin/lobby-watcher-up`.

The bot fails gracefully: a bad token logs `event="discord_error"` and the
watcher keeps polling.

Card events use the same target (only emitted when a bot is enabled): the
events below.

## Events (wire contract for future integrations)

Target `lobby_watcher`, filter on `event`:

| event | fields |
|---|---|
| `start` | - |
| `init_failed` | - (after 12 in a row the process exits 1; the supervisor restarts it) |
| `search_failed` | - |
| `created` / `updated` / `deleted` | `lobby.id`, `lobby.name`, `lobby.host`, `lobby.protocol`, `lobby.members`, `lobby.owner` (host SteamID64 for join links; 0 when unknown) |
| `poll` | `poll`, `total`, `created`, `deleted`, `updated` |
| `stalled` | `idle_secs` (the process then exits 1; the supervisor restarts it) |
| `card_start` / `card_disabled` | `channel` |
| `card_found` / `card_recreated` | `message` |
| `card_error` | `reason` + `channel` (when known); `status`/`phase` when applicable |

Diff semantics: `created` = new id; `updated` = name/host/protocol/members/
owner changed; `deleted` = absent for 2 consecutive polls (blip grace). No ping
field (steamworks 0.13.1 exposes none).

`lobby.owner` / `owner=`: Steam reports a lobby's owner only to its members,
so for searched rooms the watcher falls back to the room's `hid` lobby data
(Timestone v0.6.1+), accepted only if it is an individual SteamID64. `hid` is
**host-claimed** - a room can name any account - so use it for join links
only, never as proof of who hosts the room.

## Build notes

- `flake.nix` builds a native Linux binary; the Steamworks SDK's
  `libsteam_api.so` is committed in `sdk/` (copied from the Steam client's own
  `steamrt64/` - Valve-distributed, sha256-pinned). Do not replace it with a
  random download; if the Steam client bumps interface versions, re-copy from
  `~/.local/share/Steam/steamrt64/libsteam_api.so`.
- `steamworks = "=0.13.1"` - the build pins the SDK interface versions; bump the
  crate and the committed `.so` together.
