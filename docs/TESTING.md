# Testing ircd-history

## Unit and integration tests

```sh
cargo test
```

This runs:

- unit tests in `src/` for config, auth (password compare, sessions, rate
  limits), store (schema, permissions, queries, privacy), ingest (record
  handling, offsets, truncation, replacement, partial lines), and the HTTP
  handlers (through `tower::ServiceExt::oneshot`);
- `tests/e2e.rs`, which starts the service on an ephemeral loopback port with
  a temp event log and database, appends fixture records for alice and bob
  (JOIN, channel PRIVMSG, DM, thread reply, reactions, typing), logs in over
  real TCP HTTP, stops and restarts the service, and checks that the DM,
  thread, and reactions survive, that carol cannot read any of it, that PART
  revokes channel access, and that unauthenticated requests get `401`.

## Coverage

Target: at least 90% line coverage of the library (`src/main.rs` is a thin
wrapper and is excluded).

```sh
cargo install cargo-tarpaulin   # once
cargo tarpaulin --exclude-files 'src/main.rs' --ignore-tests --fail-under 90
```

## Against a real dsc-ircd

`tools/ircd_e2e.sh` runs the whole path with a real ircd binary: it writes a
temp ircd config with `[event_log] enabled = true` and three lab accounts,
starts ircd and the sidecar, drives two IRC clients from python3 (SASL PLAIN,
`message-tags`, JOIN, channel message, DM, `+draft/reply` reply,
`+draft/react` reactions, `+typing`), restarts the sidecar, checks the API
before and after, and checks that a live `PART` revokes channel access.

```sh
cargo build
IRCD_BIN=/path/to/dsc-ircd/target/debug/ircd tools/ircd_e2e.sh
```

Needs `python3` (standard library only). `SIDECAR_BIN` overrides the sidecar
binary path (default `target/debug/ircd-history`). `KEEP_TMP=1` keeps the
temp directory with both configs, logs, and databases.

The ircd binary must include the event-log fields this sidecar relies on:
`target_account` on records and `JOIN` / `PART` / `KICK` events.
