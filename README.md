<img src="assets/logo.svg" alt="omp-deck logo" width="64" height="64" align="right">

# omp-deck

A small CLI that serves a web dashboard for
[`omp`](https://github.com/can1357/oh-my-pi) sessions on this machine,
so you can use omp from your phone directly or through its collab relay.

One card per session: name (hover/long-press for the full working directory),
the repository (last two components of that directory),
model, a busy / input-required / idle badge, participants and how long ago it
started, with **view** and **control** links that open the `my.omp.sh` room.
Sessions the deck runs itself (Direct) sit in the same grid with **chat**
instead; every card can switch to the other connection.

## Install

```sh
cargo install omp-deck
# or from a checkout
cargo install --path .
```

`omp` must be on `PATH` (on Windows `omp.exe` is preferred over `omp.cmd`), or
pass `--omp <path>` / set `OMP_DECK_OMP`.

Have `omp` publish its sessions without anyone typing `/collab`:

```sh
omp config set collab.autoStart control
```

## Usage

```sh
omp-deck serve [--bind ADDR:PORT] [--discord-webhook URL] [--config FILE]   # prints the URL on stdout
omp-deck list [--json]                                      # terminal table / parsed model
omp-deck resume [<id>]                                      # take over a headless session on this terminal
omp-deck self-update [--yes] [--check]                       # update the binary itself
```

- `resume` lists the live sessions (numbered), asks which one, stops that
  headless instance (kills its pid, as the web "resume" does) and runs
  `omp --cwd <cwd> --resume=<id>` in the foreground, so this terminal owns
  it. `<id>` (instance id, session id or a unique prefix) skips the picker.
  With stdout not a terminal it only prints the list and exits non-zero. omp
  re-publishes through `collab.autoStart`, but under a new instance id, so
  fetch the phone link again. If omp cannot be started after the stop, the
  error prints the `omp --cwd … --resume=…` command to run by hand.
- Without `--bind`, the server listens on this machine's Tailscale IPv4
  address (`tailscale ip -4`) on a port the OS picks. If Tailscale cannot be
  queried it falls back to `127.0.0.1` and says so on stderr. It never defaults
  to `0.0.0.0`.
- `GET /` is the dashboard, `GET /api/hosts` the host list as JSON (no links).
- With `--discord-webhook <URL>` (or `OMP_DECK_DISCORD_WEBHOOK`), `serve` polls
  `omp collab list` every 15 seconds and posts a Discord message with the
  **control** link the first time a session gets a title (`sessionName`), once
  per session. Sessions already titled when `serve` starts are treated as
  seen and not announced, so "once" holds across restarts. Untitled sessions
  and repeat polls are skipped. A failed poll or webhook call (including a
  non-2xx response) is logged to stderr, does not stop the server, and the
  session is retried on the next poll.
- Links are fetched per click via `GET /go/<instanceId>/<view|control>`, which
  runs `omp collab link` and answers `302` to the URL, so the secret never
  appears in the page, the JSON, or a cache.
- If `omp` is missing or fails, the page shows the error and the API returns
  `502`. An empty list means "no live omp sessions", not an error.
- Every request spawns `omp` fresh with a 5 second timeout. With `omp.cmd` on
  Windows a timeout may leave the child of the batch wrapper running.
- Every command checks GitHub for a newer release in the background (throttled
  to once every 24 hours) and prints a banner to stderr pointing at
  `omp-deck self-update` if one exists — never a silent install. Set
  `OMP_DECK_NO_AUTOUPDATE=1` to disable the check entirely.
- The dashboard always offers **Check for updates**. `GET /api/update` uses a
  process-local cache (5 minutes after success, 30 seconds after failure),
  independent of the CLI notification's persisted 24-hour cache. The page
  refreshes this status every minute while visible, and on focus or return
  to the tab. A release published after a negative result is normally found
  within about 6 minutes while the page is visible. Hidden tabs can delay it.
- **Check for updates** (`POST /api/update/check`, with
  `X-Omp-Deck-Action: check-update`) bypasses the automatic cache and never
  installs or restarts. Manual checks share a separate 30-second cooldown;
  a recent automatic result does not suppress the first manual check.
  The endpoint returns `403` when disabled or missing the header and `502`
  on a failed fetch. Status responses preserve `available` and `to` and add
  `disabled` and `error`; failures stay visible and preserve any known update.
  `OMP_DECK_NO_AUTOUPDATE=1` blocks all web checks and installation without
  contacting GitHub. Responses use `Cache-Control: no-store`.
- Once a release is found, **Update & restart** (`POST /api/self-update`)
  checks afresh before starting the same install as `omp-deck self-update -y`.
  It installs and restarts on the same address only when an update exists.
  It answers `200` if already up to date (no restart), `202` once installation
  starts, `403` when disabled, `409` while an install is in progress, and
  `502` if the pre-install check fails. `202` is acceptance, not completion:
  installation failures are logged and do not restart the server. The page
  reloads after 8 seconds; a slow install may require a later manual reload.
- Web cache entries are fetched again after process restart. Concurrent
  discovery requests in one process share the cache; separate processes do
  not. GitHub outages and rate limits still prevent discovery and installation;
  failed automatic checks retry after 30 seconds when status is requested.
  Explicit checks can retry sooner than that after an automatic failure,
  subject to their own cooldown. The install path revalidates the release
  again through the installer and never restarts on a failed install.

## Starting a session from the dashboard

The **New session** panel has two connection modes. Filter the repository list
by name or local path (case-insensitive substring matching).

- **Collab** (default): starts `omp --cwd <checkout> [--model <model>]`.
  Send prompts from the `my.omp.sh` room; it works even when the client cannot
  reach the dashboard over Tailscale. The session appears as a normal card
  once omp publishes it (`collab.autoStart control`).
  Collab guests cannot use host-only commands such as `/model`, `/compact`,
  `/resume` or `/branch`; choose the model at launch.
- **Direct**: starts a real `omp --mode rpc-ui` process with the selected
  working directory and model. The dashboard opens its local Web Chat;
  no collab account or relay is needed. The client must be able to reach the
  dashboard (e.g. via Tailscale).

Direct Chat streams omp's responses with formatted Markdown and collapsible,
syntax-highlighted code blocks (collapsed by default). Successful tool activity
is grouped in a collapsed recent-history list; running and failed tools remain
visible separately. Send new prompts while work is running. Use `/model` (or
the model picker) to change models, `/compact` to compact context, and native
slash commands supported by omp's RPC interface. Attach images from a file or
paste them into the composer. Model vision support and image processing are
handled by omp.

Direct sessions keep running when you leave or refresh the browser. They are
listed in the same grid as Collab sessions, each card with **chat**,
**collab** and **close**. Closing a Direct session or stopping/restarting
omp-deck ends its RPC process; the saved conversation can be resumed through
the repository or **Past sessions** picker. Existing Collab sessions remain
independent of the Direct session manager.

A session can change connection without losing its conversation: **direct** on
a Collab card restarts that process under the deck's own web chat, and
**collab** on a Direct card hands it back to a regular omp process. The
process restarts either way (omp cannot attach a relay to a running RPC child),
so the button is disabled while the session is busy and enabled again once it
is idle.

## Faster collab on a phone

Opening a collab session sends the phone its whole transcript before anything
can be typed, every time it connects. `omp-deck serve` can run its own relay,
which sends a browser only the recent part. Turn it on in the config file:

```toml
[relay]
bind = "127.0.0.1:7466"
```

The web client needs HTTPS, so let Tailscale provide it, and point `omp` there:

```sh
tailscale serve --bg --https=7466 http://127.0.0.1:7466
omp config set collab.relayUrl wss://<machine>.<tailnet>.ts.net:7466
```

Sessions use it from their next start. The dashboard's links follow by
themselves.

- A browser gets up to 200 of the newest entries, about 400 KB. Older ones
  cannot be scrolled to, and long tool output, tool details and images in
  them are shortened or left out. What arrives after joining is complete, and
  the session on the PC is not changed.
- `omp join` from a terminal still gets everything.
- Only devices on the tailnet can open these links, and only while omp-deck
  runs. Sessions keep working without it and reconnect when it is back. To
  share one with somebody else, run `/collab stop` and then
  `/collab wss://my.omp.sh` in it.
- The relay asks the local `omp` for the room keys, so unlike the public one it
  can read the sessions it relays. Keys and transcripts stay in memory. If
  a future `omp` changes the format, it relays everything unshortened.
- The page itself is fetched from `my.omp.sh`.

## Config file

The repository and model lists and the relay are set in an optional file,
`<config dir>/omp-deck/config.toml` (`%APPDATA%\omp-deck\config.toml` on
Windows, `~/.config/omp-deck/config.toml` on Linux), or `--config <path>` /
`OMP_DECK_CONFIG`. A missing default file is fine; a `--config` path that does
not exist is an error.

```toml
[repos]
# ghq layout: <root>/<host>/<owner>/<repo>. Empty by default: nothing is scanned.
roots = ['C:\Users\me\src', 'D:\ghq']

[models]
# Optional favorites, passed verbatim to `omp --model`.
list = ["opus", "gpt-5.2"]
```

The file is a [teravars](https://github.com/yukimemi/teravars) Tera template
(`system.*`, `[vars]`), rendered before TOML is parsed, so write paths that
contain quotes as single-quoted TOML strings. Roots that are missing or
unreadable are skipped, and a checkout reachable through several roots is
listed once. The scan is cached for 30 seconds.

The picker also offers your GitHub repositories that are not checked out
locally, marked `[remote]` (requires the `gh` CLI, logged in; without it the
list is local-only). Starting a session on one first clones it with
`gh repo clone` into `<first root>/github.com/<owner>/<repo>`; a clone failure
is reported instead of starting a session. The remote list is cached for ten
minutes. Needs at least one configured root.

New session lists favorites first, then `omp models --json` results grouped
by provider. The list is cached for five minutes. **Refresh models** forces
`omp models refresh --json` (`POST /api/models` with JSON `null`). If discovery
fails, favorites and the last successful catalog remain available.

API: `GET /api/repos` (`{repos: [{name, path, remote}], hint}`), `GET /api/models`,
`POST /api/sessions` with `{"path": "...", "model": "..."}` (`model` optional).
It answers `202` right away; an unknown path is `404`, a model that is not a
favorite or cached catalog entry is `400`, and a failed launch is `502` with the error.

Direct uses `POST /api/direct` with the same path, remote and model choices,
or `{"resume":"<sessionId>"}` to resume a saved conversation in its recorded
directory (include `path` when resuming from a specific checkout). A
successful launch returns `202` and `{"id":"..."}` for `/direct/<id>`.
Closing a session uses `DELETE /api/direct/<id>`. Initial startup errors
appear in the chat.

External clients can discover ready Direct conversations with `GET /api/direct`
(`{"version":1,"pinnedPage":true,"sessions":[{"id":"<Direct id>","sessionId":"<omp session id>"}]}`).
Read `GET /api/direct/<id>/events?after=<cursor>` and send RPC commands with
`POST /api/direct/<id>/command`. Clients that open a known conversation should
add `sessionId=<omp session id>` to both requests. The deck refuses those
requests with `409` during a session switch and `404` if the ID no longer
matches. Discovery does not query or require Collab.

To open a conversation in the browser, link to
`/direct/<id>?sessionId=<omp session id>`. That page sends the ID with every
request, so it stops with a message instead of showing or writing to another
conversation once the Direct process has moved on. It also refuses to switch
conversations itself (`/new`, `/clear`, `/resume <id>`): open the chat from the
dashboard for that. Discovery reports `"pinnedPage": true`; decks without that
field ignore the ID.

A running deck also registers its URL under `~/.omp-deck/listeners/` for opt-in local clients:
one `<pid>-<random>.url` file per deck, holding a single `http://<host>:<port>` line.
The deck removes its file when it stops normally (Ctrl+C, SIGTERM, console close,
or a self-update restart). A hard kill or crash can still leave one behind, so treat a file
whose `<pid>` is no longer running, or whose URL does not answer, as stale.

Switching connection keeps the omp session: `POST /api/sessions/<instanceId>/direct`
stops a Collab process and reopens its session as a Direct child (`202` and
`{"id":"..."}`), and `POST /api/direct/<id>/collab` closes a Direct child and
reopens its session as a Collab process. Both are refused with `409` while a
turn, compaction, retry or unanswered dialog is in flight.

Every card also has a **close** button. It calls
`DELETE /api/sessions/<instanceId>`, which looks the id up in the same
`omp collab list` output `/` uses and kills the pid it reports for that
session (`taskkill /PID <pid> /T /F` on Windows, `kill -TERM <pid>`
elsewhere) — omp has no remote "stop" command, so this ends the process
directly, for any live session, not only ones started from this dashboard.
It then waits (up to 5s) for the pid to actually disappear before answering,
so that a resume chained onto the same kill (below) never races a fresh
process over the pid it just freed. An unknown instance id is `404`; a
session omp did not report a pid for, a failed kill, or a kill whose target
is still alive after that 5s wait, is `502` with the error; otherwise it
answers `202`. The button asks for confirmation first: there is no undo.

Cards with both a pid and a session id also get a **resume** button, for a
session whose host process is still listed but whose relay link has gone
stale (a common symptom of a relay drop that outlasted omp's own reconnect
window: `omp collab list` still shows it as live, but any link generated for
it points at a room already ended on the relay side). It calls
`POST /api/sessions/<instanceId>/resume`, which looks the id up the same way,
kills the pid exactly as the close button does — including that same up to
5s wait for the process to actually exit before continuing — and then starts
a fresh `omp --cwd <cwd> --resume=<sessionId>` detached, using the cwd and
session id `omp collab list` reported for it. `omp` restores the session's
own saved model on resume, so none is passed. It answers `202` right away;
the same `404`/`502` cases as close apply before anything is touched, and if
the kill itself fails (including timing out) nothing is started and the
response is `502`. If the kill succeeds but the relaunch fails, the response
is still `502`, with a message noting the old process is already stopped.
The button asks for confirmation first, same as close, since it kills a
running process before restarting it — and because a resumed session gets a
new instance id,
the dashboard needs a reload to show it (the page does this automatically).

### Past sessions across all repositories

The **Past sessions (all repositories)** panel lists the newest 500 sessions
omp has saved on this machine, whichever directory they ran in — not only
configured checkouts — with a case-insensitive filter on title and path, and a
**Collab** and **Direct** buttons per row. Sessions held by a running omp
(live lock) and sessions whose working directory no longer exists are left
out. Collab starts `omp --cwd <recorded cwd> --resume=<id>` detached; Direct
opens the saved conversation in local Web Chat.

API: `GET /api/past-sessions` (`{sessions: [{sessionId, title, displayTitle,
updatedAtMs, cwd}]}`, newest first) and `POST /api/past-sessions/resume` with
`{"session_id": "..."}`. The server finds the session by id in omp's own
session log and takes the directory from that record; the request never
supplies a path. An id that is unknown, live or malformed is `404`; a failed
launch is `502` with the error; otherwise `202`.

### How omp is launched

In Collab mode, `omp` is an interactive TUI. Tried by hand on Windows: with `CREATE_NO_WINDOW`,
`CREATE_NEW_CONSOLE` or `DETACHED_PROCESS` and null or inherited stdio, omp
starts and then exits within seconds (status 129, as if hung up); it stays
alive only with a real console of its own. Rust's `Command` always passes the
child explicit std handles, so instead omp-deck runs
`cmd /c start "" /min omp.exe --cwd ...`, which creates the console and
detaches omp from the server (restarting omp-deck does not end sessions). No
PTY/ConPTY dependency is needed. Trade-offs:

- Each session opens one (minimized) console window on the desktop of the
  user running omp-deck. Without an interactive desktop (a Windows service)
  this is unlikely to work.
- The launch check only sees `cmd` fail or exit non-zero within 2 seconds. A
  session that starts and then dies, or lives but never publishes (no
  `collab.autoStart`), still answers `202`.
- Arguments go through `cmd.exe`: each is quoted, and a path or model that
  contains `"`, `%`, `!`, a control character or a trailing backslash is
  refused. With `omp.cmd` instead of `omp.exe` there is one more wrapper.
- Non-Windows: omp gets a pseudo-terminal as its controlling terminal. The
  pty master is owned by a small per-session helper (this binary re-exec'd as
  the hidden `omp-deck pty-host` subcommand, in its own session), not by the
  server, so sessions survive the server exiting, crashing or self-updating.
  The helper lives until its omp exits. This covers the omp-deck process
  only: a supervisor that kills the whole cgroup (systemd
  `KillMode=control-group`, the default) still takes the helpers down, so use
  `KillMode=process` for the unit, and killing a helper itself ends its
  session. Sessions started by an omp-deck older than this change hold their
  pty in the server and cannot be handed over: stop them before updating from
  such a version. The helper's argument shape and status line stay
  backward compatible, since an old server may launch a new binary's helper
  between a self-update install and the restart.

Direct mode does not need a console or PTY. It uses piped stdio and omp's
native JSONL RPC protocol, with the dashboard keeping the process alive
independently of any browser connection.

## Security

There is **no authentication**: the tailnet is the security boundary. Control
links carry write access to the session, and anyone on the tailnet who can
reach the dashboard can use them. Bind to a tailnet address you trust, or to
`127.0.0.1`; do not expose the port beyond it. The Discord webhook receives
**control** links too: anyone with access to that Discord channel gets write
access to the session.

The dashboard can also **start omp** on this machine, so anyone who can reach
it can do that too. It is bounded: the server only spawns omp in a checkout it
listed itself from the configured roots (anything else is `404`, the same
principle as `/go/<id>`, which only accepts an id omp just reported), and only
with a favorite or cached catalog model (anything else is `400`; empty means omp's
default). Arguments are passed as an argument vector, never a shell string (on
Windows through `cmd /c start`, with the quoting described above). There is
still no authentication: the tailnet is the boundary. The request must be
`application/json`, so a web page on another origin cannot trigger it without
a CORS preflight, which the server never grants.

Direct Chat provides host-level access, not guest permissions: a person who
can reach the dashboard can send prompts, operate the native session and
view its conversation. Only expose this dashboard to trusted devices and
users. The launch model list is still validated for new sessions; Direct's
in-session model picker uses omp's actual configured model catalog.

## License

MIT
