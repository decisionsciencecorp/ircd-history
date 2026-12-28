# ircd-history

A history sidecar for [dsc-ircd]. It runs as its own process beside the
daemon, reads dsc-ircd's local event log, and serves direct-message history,
thread replies, and reactions over a small authenticated JSON API.

It is not an IRCd plugin and does not link against the ircd crate. The only
interface is the event log file (`docs/EVENT-LOG.md` in the dsc-ircd
repository). The sidecar opens that file read-only and never reads dsc-ircd's
own history database.

[dsc-ircd]: ../ircd

## What it keeps

| Event | Kept as |
|---|---|
| Channel `PRIVMSG` / `NOTICE` | Message in that channel |
| Nick `PRIVMSG` / `NOTICE` between two logged-in accounts | Message in the DM conversation of that account pair |
| Nick message where either side has no SASL account | Not stored |
| `PRIVMSG` with `+draft/reply` (or `+reply`) | Thread reply, if the parent is in the same conversation |
| `TAGMSG` with `+draft/react` (or `+react`) and a reply tag | Reaction on the parent, if it is in the same conversation |
| `TAGMSG` with `+draft/unreact` (or `+unreact`) and a reply tag | Removes that sender's reaction (all of them if the value is empty) |
| `TAGMSG` with only `+typing` or other tags | Dropped. Typing is never stored. |
| `JOIN` | Grants channel membership (durable across disconnects) |
| `PART`, `KICK` | Revokes channel membership |

Records are processed in file order and de-duplicated by `msgid`. Malformed
lines and records with an unknown `v` are skipped.

Channel scrollback itself stays dsc-ircd's job (`CHATHISTORY`). The sidecar
serves channel **tags** (reply parents, reply counts, reactions) for message
ids a client already has, and only to current members.

## Running

Requirements: the sidecar must run as the same Unix user as dsc-ircd, because
the event log is `0600`. Turn the log on in the ircd config:

```toml
[event_log]
enabled = true
path = "./data/events.ndjson"
```

Then:

```sh
cp config.example.toml config.toml   # edit paths
cargo build --release
./target/release/ircd-history --config config.toml
```

`--config` defaults to `./config.toml`. Logs go to stderr. `SIGINT` or
`SIGTERM` shuts down cleanly. The sidecar can start before the event log
exists and picks it up when it appears.

### Configuration

See `config.example.toml`. Keys: `bind` (default `127.0.0.1:7680`),
`event_log`, `db`, `accounts_file`, `poll_ms` (default 250),
`session_ttl_secs` (default 3600), and optional `cors_origin`.

`accounts_file` holds `[[accounts]]` entries with `name` and `password`, the
same shape as dsc-ircd's config, so it may point at the ircd config. It is
read at startup; restart the sidecar after changing accounts.

### Security posture

- **TLS is the operator's reverse proxy.** The service speaks plain HTTP and
  binds loopback by default. Do not expose it directly.
- The database holds DMs. Its file is created `0600` and its parent directory
  is set to `0700`, so give it a directory of its own.
- Tokens are random 32-byte values held only in memory with a TTL. Failed
  logins are rate limited. Passwords and tokens are never logged.
- A DM is visible only to its two accounts. Channel tags and channel threads
  are visible only to current members.

### Event log rotation

Follow dsc-ircd's rule: stop the daemon before truncating or replacing the
log. The sidecar notices a shorter file or a new inode, starts again from the
beginning, and skips what it has already stored by `msgid`. Its read offset
and the file's inode are saved in the same transaction as the rows.

## API

See [docs/API.md](docs/API.md). In short:

```
GET    /health
POST   /v1/session                      {"account","password"} -> {"token","account","expires_in"}
DELETE /v1/session
GET    /v1/dms
GET    /v1/dms/{peer}/messages?before=<msgid>&limit=N
GET    /v1/channels/{channel}/tags?msgids=a,b,c
GET    /v1/threads/{msgid}
```

## Testing

See [docs/TESTING.md](docs/TESTING.md).

## Not yet

Search, unread markers, files, and message edit/delete are later slices.

## License

Program source (`src/`, `tests/`, `tools/`, `Cargo.toml`, `Cargo.lock`) is
AGPL-3.0-only. Everything else, including this README, `docs/`, and
`config.example.toml`, is CC-BY-SA-4.0. See `LICENSE`.
