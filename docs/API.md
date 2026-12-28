# ircd-history HTTP API

JSON over HTTP/1.1. Every response body is JSON. Errors look like:

```json
{"error": "missing or invalid bearer token"}
```

## Transport

- The service binds `127.0.0.1:7680` by default. It does **not** speak TLS.
  If clients reach it from anywhere but the same host, terminate TLS in a
  reverse proxy (nginx, Caddy, HAProxy, ...) and keep `bind` on loopback.
- CORS headers are sent only when `cors_origin` is set, and only for a request
  whose `Origin` matches it exactly. Preflight (`OPTIONS` with
  `Access-Control-Request-Method`) is answered with `204`. Allowed methods are
  `GET, POST, DELETE`; allowed headers are `authorization, content-type`.

## Authentication

Accounts come from `accounts_file` (`[[accounts]]` `name` / `password`, the
same entries dsc-ircd uses for SASL PLAIN). Names compare ASCII
case-insensitively; passwords are compared in constant time.

Tokens are 32 random bytes, hex encoded (64 characters). They live in memory
only and expire after `session_ttl_secs`. A restart of the sidecar revokes all
of them. Passwords and tokens are never logged.

Every route except `GET /health` and `POST /v1/session` needs:

```
Authorization: Bearer <token>
```

A missing, malformed, expired, or revoked token gets `401` with
`WWW-Authenticate: Bearer`.

### Login rate limit

Failed logins are counted per account name (5 per 60 s) and globally
(100 per 60 s). Over either limit, `POST /v1/session` returns `429` until the
window passes, even for correct credentials. A success clears that name's
counter.

## Conversations and visibility

- A **DM conversation** is the unordered pair of SASL accounts
  (`account`, `target_account` in the event log). Only those two accounts can
  read it. DMs where either side was not logged in are not stored.
- A **channel** is readable through this API (tags and threads) only by
  accounts that are **currently** members: a `JOIN` in the event log grants
  membership, `PART` and `KICK` revoke it, disconnecting does not.
- Channel names and account names compare ASCII case-insensitively.

## Message object

```json
{
  "msgid": "dse-1798470000000-17",
  "ts": "2026-12-28T15:04:09.870Z",
  "command": "PRIVMSG",
  "prefix": "bob!bob@198.51.100.4",
  "account": "bob",
  "target": "alice",
  "target_account": "alice",
  "text": "got a minute?",
  "tags": {"+draft/reply": "dse-1798470000000-12"},
  "reply_to": "dse-1798470000000-12",
  "reply_count": 0,
  "reactions": [
    {"reaction": "👍", "count": 1, "accounts": ["alice"]}
  ]
}
```

- `ts` is for display; order is the event log's file order.
- `tags` holds the client-only tags as recorded, minus `+typing`.
- `reply_to` is set only when the parent exists in the same conversation.
- `reactions` are grouped by value, in the order first added.

## Routes

### `GET /health`

`200 {"ok": true}`. No authentication.

### `POST /v1/session`

Body: `{"account": "alice", "password": "..."}`

| Status | Meaning |
|---|---|
| 200 | `{"token": "...", "account": "alice", "expires_in": 3600}` (`account` as configured) |
| 400 | Body is not that JSON shape |
| 401 | Wrong name or password |
| 429 | Rate limited |
| 503 | Too many live sessions |

### `DELETE /v1/session`

Revokes the bearer token used for the request. `204`, or `401` if the token
was not valid.

### `GET /v1/dms`

DM conversations of the caller, newest activity first.

```json
{"conversations": [{"peer": "bob", "latest": { ...message... }}]}
```

### `GET /v1/dms/{peer}/messages?before=<msgid>&limit=N`

A page of the caller's conversation with `peer`, **oldest to newest**.

- `limit`: default 50, clamped to 1..200. Not an integer: `400`.
- `before`: a msgid **in this conversation**; returns messages older than it.
  An unknown msgid, or one from any other conversation, returns `404` and
  nothing else. To page back, pass the first msgid of the previous page.

```json
{"peer": "bob", "messages": [ ... ], "has_more": true}
```

Asking for a conversation you are not part of is impossible by construction:
the conversation is always `{caller, peer}`. A third account asking for
`/v1/dms/bob/messages` gets its own (usually empty) conversation with bob.

### `GET /v1/channels/{channel}/tags?msgids=a,b,c`

Thread and reaction state for messages in a channel. URL-encode the channel
(`#lab` is `%23lab`). The channel must start with `#`.

- Caller must be a current member, else `403`.
- Up to 100 distinct msgids; more is `400`. Msgids that are not messages in
  this channel are omitted.

```json
{
  "channel": "#lab",
  "messages": [
    {"msgid": "dsc4182", "reply_to": null, "reply_count": 2,
     "reactions": [{"reaction": "🎉", "count": 1, "accounts": ["bob"]}]}
  ]
}
```

### `GET /v1/threads/{msgid}?limit=N`

A message and its direct replies, oldest first. `limit` as above (applies to
replies).

```json
{"parent": { ...message... }, "replies": [ ... ], "has_more": false}
```

Returns `404` when the message does not exist **or** the caller may not see
its conversation (not a party to the DM, or not a current channel member), so
the response does not reveal whether a msgid exists.

## Status codes

| Code | When |
|---|---|
| 200 | OK |
| 204 | Logout, CORS preflight |
| 400 | Bad body, bad `limit`, bad channel name, too many msgids, over-long names |
| 401 | Missing or invalid token, wrong login |
| 403 | Channel tags for a non-member |
| 404 | Unknown route, unknown/invisible thread, unusable `before` cursor |
| 429 | Login rate limit |
| 500 | Database error (details only in the service log) |
| 503 | Session table full |
