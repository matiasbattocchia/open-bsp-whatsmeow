# Bridge contract 2

The HTTP contract a messaging bridge serves to its consumers. Two bridges serve
it: open-bsp-whatsmeow (WhatsApp, from v0.4.0) and open-bsp-gotd (Telegram,
from its first release). This document is the same in both repositories; what
differs between them is declared, never forked. Each bridge's `CONTRACT.md`
maps its platform onto the items below, row by row.

Contract 1 is what open-bsp-whatsmeow v0.3.0 serves. It stays, unchanged, for a
consumer that does not ask for contract 2 ([Contract 1](#contract-1)).

This is a draft. The choices it makes that no decision settled are listed at
the end, each with its reason ([Provisional choices](#provisional-choices)).

## Principles

1. **The contract is the HTTP API.** A bridge never reads a consumer's
   database, and never calls a consumer except to deliver a push session's
   traffic. The consumer drives: it pairs, writes the filter, pulls, reads and
   sends. Anything the consumer wants kept in step with its own state, it
   writes to the bridge.
2. **One contract, capabilities for the differences.** Where a platform cannot
   do something, the bridge declares it in `GET /capabilities` and answers
   `501`. A consumer branches on capabilities, never on the platform's name.
3. **A bridge that cannot do one thing does the rest.** A session whose keys do
   not open, a missing rule, an unreachable platform: each degrades that one
   path and says so. None stops the bridge.

| Word | Meaning |
|---|---|
| owner | An opaque string the consumer names at pairing. A consumer such as Sonar passes its organization's id. |
| address | The account's own phone number, canonical digits (E.164 without `+`), on both platforms. |
| session | One paired account of one owner: owner plus address. |
| chat | A conversation, by the platform's own reference (below). |
| item | One entry of a session's stream: a batch or a word. |
| batch | Traffic: `messages`, `statuses`, `contacts`, `rooms`, `edits`, `revokes`, `typing`, `chat_seen`. |
| word | A session's lifecycle event: `connected`, `gap`, … |

Chat references are each platform's native spelling:

| | WhatsApp | Telegram |
|---|---|---|
| Direct chat | phone digits, or `<lid>@lid` when no number is known | the user's id, `777000111` |
| Group | `<id>@g.us` | basic group `-4123456789` |
| Channel | `<id>@newsletter` (one the account runs) | `-1001234567890` |
| Broadcast list | `<id>@broadcast` | none |

A reference in a path is percent-encoded as one segment.

## Versions and capabilities

### The header

Every response carries `Bridge-Contract: 2.0`, the highest contract the bridge
serves, as `<major>.<minor>`. A minor version only adds: new routes, fields,
feeds, words and capability keys. A major version breaks.

A request opts into contract 2's breaking behaviours with the request header
`Bridge-Contract: 2`:

- **JSON errors.** Every error is `application/json`, shaped as in
  [Errors](#errors). Without the header, contract 1's routes keep their
  plain-text errors.
- **429 for rate limits.** A call refused for a rate limit answers `429` with
  `Retry-After`, and nothing was sent. Without the header, contract 1's routes
  keep answering `503`, which a consumer of contract 1 retries.

Routes new in contract 2 always behave this way, header or not: no consumer of
contract 1 calls them. A request naming a major version the bridge does not
serve answers `400 {code: "contract_unsupported", supported: ["1", "2"]}`.

### GET /capabilities

What the bridge can do, for every session it holds. Bearer as everywhere.

- A missing key means unsupported. A consumer ignores keys it does not know.
- `GET /sessions/{session}` repeats `capabilities`, holding only what differs
  for that session (for example, `{"dispatch": {"sends": false}}` while a
  Telegram account is restricted).
- An unsupported call answers `501 {code: "unsupported", capability}`, naming
  the key that says so. Never `404`, which keeps its meaning of an unknown
  session, chat or peer.

The two declarations:

```json
{
  "contract": "2.0",
  "platform": "whatsapp",
  "bridge": "open-bsp-whatsmeow/0.4.1",
  "delivery": ["push", "pull"],
  "pairing": {"methods": ["qr", "phone"], "steps": []},
  "window": {"default_hours": 12, "max_hours": 168},
  "filter": {"watch_only": ["broadcast", "min_members"]},
  "chats": {"list": "seen", "join": []},
  "history": {"at_pairing": true, "read": null, "request": "before_message"},
  "members": {"roles": ["creator", "admin", "member"], "joined_at": false, "invited_by": false, "paged": false},
  "people": {"kinds": ["phone", "lid"], "about": true, "picture_visibility": false},
  "media": {"fetch": "eager", "until": "ack", "max_bytes": 52428800},
  "dispatch": {"sends": true, "idempotency": true},
  "revokes": {"chatless": false},
  "sessions": {"import": false, "release": false},
  "words": ["connected", "disconnected", "logged_out", "temporary_ban", "replaced",
            "client_outdated", "profile", "gap", "history_done"]
}
```

```json
{
  "contract": "2.0",
  "platform": "telegram",
  "bridge": "open-bsp-gotd/0.1.0",
  "delivery": ["pull"],
  "pairing": {"methods": ["qr", "phone"], "steps": ["code", "password"]},
  "window": {"default_hours": 12, "max_hours": 168},
  "filter": {"watch_only": ["broadcast", "min_members"]},
  "chats": {"list": "all", "join": ["link", "handle"]},
  "history": {"at_pairing": false, "read": "page", "request": "since"},
  "members": {"roles": ["creator", "admin", "member"], "joined_at": true, "invited_by": true, "paged": true},
  "people": {"kinds": ["id", "username", "phone"], "about": true, "picture_visibility": true},
  "media": {"fetch": "lazy", "until": "ack", "max_bytes": 52428800},
  "dispatch": {"sends": true, "idempotency": true},
  "revokes": {"chatless": true},
  "sessions": {"import": true, "release": true},
  "words": ["connected", "disconnected", "logged_out", "banned", "restricted",
            "profile", "gap", "history_done"]
}
```

| Key | WhatsApp | Telegram | Why they differ |
|---|---|---|---|
| `delivery` | push, pull | pull | Push is the OpenBSP webhook; nothing needs it on Telegram yet |
| `pairing.steps` | none | `code`, `password` | Telegram's login sends a code back, then an optional password |
| `chats.list` | `seen`: every group, plus the other chats seen since pairing | `all`: the account's dialogs | WhatsApp keeps no chat list on the server |
| `chats.join` | none | by invite link or `@handle` | |
| `history.read` | none | `page`: synchronous pages | WhatsApp history lives on the phone |
| `history.request` | `before_message`: through the phone, best effort | `since`: from the server, complete | |
| `history.at_pairing` | yes | no | WhatsApp's pairing carries a history sync |
| `members` | no join date, no inviter, one page | join date, inviter, pages | WhatsApp does not say |
| `people.kinds` | phone, LID | id, `@username`, phone | |
| `people.picture_visibility` | no | yes | Telegram flags a picture as public or contacts-only |
| `media.fetch` | `eager` | `lazy` | WhatsApp's media must be fetched and decrypted before its link expires |
| `revokes.chatless` | no | yes | Telegram names some deletes by message id alone |
| `sessions.import`, `release` | no | yes, while the operator enables import | Moving a live Telegram session between holders ([below](#moving-a-session-import-start-release)) |

`members.roles` is the same on both: a WhatsApp group's super-admin is its
`creator`.

### Errors

```json
{"code": "rate_limited", "message": "flood wait on messages.getHistory", "retry_after": 41, "sent": false}
```

`code` is the stable part; `message` is for people. `retry_after` (seconds)
comes with `429`, matching `Retry-After`. `sent: false` comes on a dispatch that
sent nothing. `capability` comes with `501`.

| Status | `code` | Meaning |
|---|---|---|
| 400 | `bad_request`, `contract_unsupported` | The request cannot be read |
| 401 | `unauthorized` | Bearer missing or wrong |
| 403 | `import_disabled` | The operator has not enabled import |
| 404 | `unknown_session`, `unknown_pairing`, `unknown_chat`, `unknown_peer`, `no_picture`, `gone` | No such thing; `gone` is a medium whose item was read |
| 409 | `push_session` | A pull read of a session that pushes |
| 409 | `ambiguous_session` | A contract 1 route named an address that two owners hold |
| 409 | `in_flight` | The same idempotency key, or a history request on the same chat, is running |
| 409 | `outside_filter` | A send or a history request into a chat the rule refuses; watching the chat makes it succeed |
| 409 | `revision_conflict`, `session_exists`, `not_awaiting`, `no_anchor` | See their sections |
| 413 | `too_large` | A medium over the `max_bytes` asked for |
| 422 | `invalid` | The bridge will not do this, and never will (an empty text, an unknown kind, a window past `max_hours`) |
| 422 | `code_invalid`, `password_invalid` | A pairing step's input was wrong; the pairing waits for another |
| 422 | `refused` | The platform refused it for good (`PEER_FLOOD`, a WhatsApp error ack); nothing was sent |
| 422 | `key_reused` | An idempotency key sent again with another body |
| 429 | `rate_limited` | Wait `Retry-After` seconds; nothing was sent |
| 501 | `unsupported` | The capability named is not this bridge's |
| 503 | `not_connected` | The session has no link right now; nothing was sent |
| 503 | `keys_unavailable` | The session's keys do not open ([Sealing](#sealing)) |
| 503 | `filter_unavailable` | The session's rule is kept but cannot be read, so a send or a history request cannot be judged; nothing was done ([How a rule judges](#how-a-rule-judges)) |
| 503 | `standby` | Another process holds the store ([One process per store](#one-process-per-store)) |

A refusal with no code of its own carries its status's: `forbidden` (403),
`not_found` (404), `refused` (406), `conflict` (409), `internal` (500),
`upstream` (502), `unavailable` (503), else `error`. A platform's refusal of a
room write passes its status through ([Rooms](#rooms)).

## Sessions

A session is one owner's pairing of one number. Two owners may pair the same
number: each gets its own session, with its own linked device on WhatsApp or
its own authorization on Telegram, its own stream, filter and window. Neither
sees the other's traffic or acknowledgements.

### Naming a session

`{session}` in a path is `<address>@<owner>`, the owner percent-encoded:
`5491155550100@acme`. A consumer builds it from what it already holds. The
bridge answers it as `session` on pairing and on every batch and word.

Contract 1's routes name a session by `{address}` alone. They keep working while
one owner holds the number, and answer `409 ambiguous_session` once two do.

### Pairing

`POST /sessions`

```json
{
  "owner": "acme",
  "agent_id": "",
  "phone_number": "5491155550100",
  "delivery": "pull",
  "no_history": true,
  "window_hours": 72,
  "filter": {"revision": "9f2c41d0", "mode": "none", "watch": [], "ignore": []}
}
```

| Field | |
|---|---|
| `owner` | Required. Contract 1's name for it, `organization_id`, is taken when `owner` is absent. |
| `agent_id` | Optional, carried on every word: the member a personal session belongs to. |
| `phone_number` | Pair by phone. Absent: pair by QR. |
| `delivery` | `push` (default where the bridge has it) or `pull`. A push session names `webhook_url`, or the bridge's default receiver takes it. |
| `history_since`, `no_history` | What history the pairing asks for, where `history.at_pairing`: from a time (RFC 3339), or none. Neither: the bridge's default. Telegram ignores both; history there is read on demand. |
| `window_hours` | The session's delivery window ([below](#the-delivery-window)). |
| `filter` | The first rule ([The filter](#the-filter)). It applies from the pairing's first event, its history included. Absent: everything passes. |

→ `200`:

```json
{"pairing": "4be0a1c39f2d7e18", "session_id": "4be0a1c39f2d7e18", "status": "pending", "qr_code": "2@…"}
```

`session_id` is contract 1's name for `pairing`. A pairing answers one of:

| `status` | With | Next |
|---|---|---|
| `pending` | `qr_code` (rotates about every 20 s), or `pairing_code` to type on the phone (WhatsApp by phone) | Poll |
| `needs_code` | `code: {type, next_type, length, timeout}`: `type` is `app`, `sms`, `call`, `flash_call`, `missed_call`, `fragment` or `email` | Send the code |
| `needs_password` | `password_hint` | Send the password |
| `paired` | `address`, `session`, `replaced` (true when it replaced the owner's earlier session) | Pull, or wait for the push |
| `error` | `reason`, `error` (text) | Start again |

`GET /sessions/pending/{pairing}` answers the current state. A pairing that has
not finished in 10 minutes is `error`, `reason: "timeout"`.

### Pairing steps

`POST /sessions/pending/{pairing}`, where `pairing.steps` has them:

```json
{"code": "41532"}
{"password": "…"}
{"resend": true}
```

Each answers the new state. A wrong code or password answers
`422 {code: "code_invalid" | "password_invalid"}` and leaves the state as it was.
A step the pairing is not waiting for answers `409 not_awaiting`. A `resend`
under Telegram's flood limit answers `429`. On a bridge with no steps, the call
answers `501` (`capability: "pairing.steps"`).

The password becomes Telegram's SRP proof in memory. It is never stored or
logged.

### When pairing fails

`status: "error"` carries one `reason`:

| `reason` | Platform | |
|---|---|---|
| `timeout` | both | 10 minutes passed, or the platform closed the pairing |
| `phone_invalid` | both | The number is not one the platform knows |
| `code_expired` | Telegram | Resend, or start again |
| `email_setup_required` | Telegram | Telegram asks this account to set a login email first; the bridge does not do that |
| `payment_required` | Telegram | Telegram would only send the code by paid SMS |
| `code_type_unsupported` | Telegram | A delivery a server cannot receive (Firebase SMS) |
| `flood` | Telegram | `retry_after` says when a code can be asked again |
| `banned` | both | |
| `rejected` | both | Anything else the platform refused, its words in `error`; also a pairing the bridge could not save, which it unlinks |

### Pairing a number again

A pairing by the owner that already holds the number replaces that session once
the new pairing completes:

- The old device is logged out (WhatsApp), or the old authorization is
  (Telegram), so the account lists the new one alone. Nothing the old one still
  hears is delivered.
- The session keeps its stream, its window and its filter: a consumer reads on
  from its cursor, through what the old pairing left, into the new one's. A
  pairing that names a `filter` replaces the rule; one that names none keeps it.
  History the old pairing took in and had yet to post is posted by the new one;
  messages it failed to write, which never come back, are an `intake` gap.
- The consumer hears `connected` with the new device. When the new pairing's
  delivery or receiver differ from the old one's, the old receiver hears
  `logged_out` (`cause: "replaced"`) first, after an `intake` gap for history
  the old pairing had yet to post and one for messages it failed to write.

A pairing by another owner never touches the first owner's session.

### A session

`GET /sessions/{session}`

```json
{
  "session": "5491155550100@acme",
  "owner": "acme",
  "address": "5491155550100",
  "agent_id": "",
  "delivery": "pull",
  "state": "connected",
  "connected": true,
  "logged_in": true,
  "window_hours": 72,
  "filter_revision": "9f2c41d0",
  "capabilities": {}
}
```

`state` is `connected`, `connecting`, `disconnected`, `locked` (its keys do not
open), `stopped` (imported, not started) or `restricted`. `connected` and
`logged_in` are contract 1's fields.

- `GET /sessions?owner=acme`: `{sessions: [...]}`, every session of the owner;
  without `owner`, every session.
- `PATCH /sessions/{session}` with `{"window_hours": 72}`: answers the session.
- `DELETE /sessions/{session}`: logs the account out and forgets the session.
  What the bridge keeps for the account goes; what it owes the consumer stays (a
  push session's undelivered batches, a pull session's stream, which is read
  until it owes nothing and then answers `404`). With `?logout=false` the
  session is released instead ([below](#moving-a-session-import-start-release)).

### The delivery window

A session's `window_hours` is how long an item stays owed: unread in a pull
session's stream, or undelivered in a push session's outbox. Past it, the item
is dropped and a `gap` word says so ([Gaps](#gaps)).

The default is the bridge's (`default_hours`, 12 unless its operator sets
another). A session may ask up to `max_hours`; more answers `422 invalid`. A
longer window costs the bridge's disk: a pull session's unread media are kept
with their items.

## Delivery

### Push

Where `delivery` has `push`, a session's batches are posted to its receiver
(`POST <receiver>/whatsapp-web-webhook` on open-bsp-whatsmeow, the OpenBSP
shape), its media before them, and its words to
`<receiver>/whatsapp-web-management/sessions/events`. A batch is written to an
outbox first, and posted oldest first per session; one waiting out a retry lets
younger ones by. An outage (no answer, `408`, `429`, `502`, `503`, `504`) is
retried until the window ends, a `500` for 5 minutes; any other answer is the
receiver's final one. `gap` and `history_done` ride the outbox in their place
among the batches; the other words are posted once, as they happen. Everything
else in this document holds for push the same as for pull, `chat_seen` and
`gap` included.

### Pull

A consumer that accepts no connections pairs with `delivery: "pull"` and reads
the session's stream.

`POST /sessions/{session}/pull`

```json
{"after": "1841", "wait": 25, "limit": 50}
```

→ `200`:

```json
{
  "items": [
    {"cursor": "1842", "type": "batch", "body": {"session": "5491155550100@acme", "organization_address": "5491155550100", "messages": [ … ]}},
    {"cursor": "1843", "type": "event", "body": {"event": "gap", "session": "5491155550100@acme", "owner": "acme", "organization_id": "acme", "address": "5491155550100", "extra": { … }}}
  ],
  "cursor": "1843",
  "filter_revision": "9f2c41d0"
}
```

- `after` is the `cursor` the last read answered: everything through it is
  acknowledged and leaves the bridge, its media too. Absent or `""`, nothing
  is, and the read starts at the oldest item still owed. A cursor is opaque:
  send back what was answered. One above the highest the session was ever
  answered (the bridge's store was put back to an earlier day) acknowledges
  nothing either: the read starts at the oldest item owed, and a consumer goes
  on from the cursors of what it is answered.
- Items come oldest first, at most `limit` (default 20, at most 100). An item's
  `cursor` acknowledges through it; the answer's `cursor` is the last item's, or
  `after` when none came, and is the next `after`.
- With nothing owed the read waits up to `wait` seconds (default and most 30; `0`
  answers at once), and answers as soon as an item lands.
- `filter_revision` is the session's rule's revision as stored now, `null` with
  no rule ([Writing the rule](#writing-the-rule)).
- Words ride among the batches, so `logged_out` comes after the last batch
  before it. A session the bridge no longer holds is read until it owes
  nothing, then answers `404 unknown_session`. A push session answers
  `409 push_session`, once what an earlier pull pairing of it left is read.

Nothing in the reading assumes the bridge behind it: a consumer resolves `uri`
against the URL it pulled from (an absolute one stands as it is) and holds
cursors as opaque strings, so another server can answer the same reads from its
own store.

### Items

A batch's body is what a push session would post; a word's is the session
event. Both are the same on either platform. Their content parts are OpenBSP's,
which `CONTRACT.md` lists row by row: `text`, `file`, `media_placeholder`, and
data parts (`reaction`'s emoji in `text`, `location`, `contacts`, `poll`,
`poll_vote`, `unsupported`, …). What the bridge cannot read is sent as
`unsupported` (content) or `unknown` (a room line), never dropped unnamed.

Contract 2 adds to every batch and word:

| Field | On | |
|---|---|---|
| `session` | every batch and word | `<address>@<owner>` |
| `owner` | every word | `organization_id` carries the same, for contract 1 |
| `chat_seen` | batches | A refused chat's announcement ([Seen chats](#seen-chats)) |
| `request` | history batches | The history request they answer ([History](#history)) |

The facts each line carries, so a consumer can judge a line without a read:

| Fact | On | WhatsApp | Telegram |
|---|---|---|---|
| `conversation_name` | messages, edits, room lines | yes | yes |
| `conversation_members` | the same | from the group's info | from the chat; a channel's count when Telegram gives it |
| `conversation_admin` | the same | yes | yes |
| `conversation_broadcast` | the same | a channel | a channel |
| `conversation_community` | the same | the community a group belongs to | none |
| `sender_username` | messages | none | yes |
| `sender_picture: {id, visibility}` | messages | none | `visibility: {personal, min, contact, mutual}` |

Some fields are one account's view, not the chat's: `sender_saved`, `muted`,
`archived`, room `view` lines, and message ids on a platform that numbers
messages per account (Telegram's direct chats and basic groups). A consumer that
merges several accounts' items keeps these per account.

An item never carries a platform secret: no access hashes, file references,
thumbnails or contacts' phone numbers that the chat did not show.

### Gaps

When items are lost, the stream says so with a `gap` word, at the place the
loss is found:

```json
{"event": "gap", "session": "5491155550100@acme", "owner": "acme", "organization_id": "acme", "address": "5491155550100",
 "extra": {"cause": "window", "from": "2026-12-14T09:12:00Z", "to": "2026-12-14T10:40:31Z", "count": 312,
           "chats": ["120363000000000001@g.us", "5491166660200"]}}
```

| `cause` | Platform | What was lost |
|---|---|---|
| `window` | both | Items unread (or undelivered) past the session's window |
| `intake` | both | Traffic the bridge received and could not write, after its retries |
| `too_long` | Telegram | The server's catch-up after an outage was cut short |

- `from` and `to` bound the loss: when the lost items were queued (`window`),
  or when the lost traffic happened (`intake`). `count` is how many items
  (`window`) or lines (`intake`) were lost, absent when the bridge cannot tell.
  `chats` names the chats it was in, when the bridge knows; absent means any
  chat. At most 100 chats, with `chats_truncated: true` past that.
- A gap is appended when the loss is found, so it may follow items newer than
  what it names.
- Recovery is the consumer's: it re-reads the chats it admits through
  [History](#history), where the platform has it. A Telegram bridge reads back a
  channel that fell behind by itself, for admitted channels only, and says
  `too_long` only for what it could not read back.

## The filter

A session's filter decides what the bridge takes in: what it stores, downloads,
reads and delivers. The consumer writes it and remains the authority; a
consumer such as Sonar keeps judging every item itself as well. The filter
exists so that the bridge neither keeps nor fetches what the consumer would
throw away.

### The rule

`PUT /sessions/{session}/filter`

```json
{
  "revision": "9f2c41d0",
  "mode": "all",
  "watch": ["120363000000000001@g.us"],
  "ignore": ["5491166660200"],
  "watch_only": {"broadcast": true, "min_members": 50}
}
```

→ `200 {"revision": "9f2c41d0"}`

| Field | |
|---|---|
| `revision` | Required, the writer's own string, at most 128 bytes. The bridge stores it and echoes it verbatim. |
| `mode` | Required: `none` (only what is watched) or `all` (everything not refused). |
| `watch`, `ignore` | Chat references. |
| `watch_only` | Under mode `all`, what passes only when watched: `broadcast`, a channel; `min_members`, a group of at least that many members (`0` or absent: no limit). |
| `if_revision` | Optional: write only if the stored revision is this one, else `409 revision_conflict`. |

`GET /sessions/{session}/filter` answers the stored rule, or
`{"revision": null}` when there is none.

### How a rule judges

In order, the first that applies decides:

1. **Always passes:** lifecycle words; `gap`; a group's upgrade (Telegram moves
   a basic group to a new id; the line arrives on both ids); a delete that names
   no chat (Telegram, `revokes.chatless`).
2. A chat on `ignore` is refused, even when it is also on `watch`.
3. A chat on `watch` is admitted.
4. Mode `none`: refused.
5. Mode `all`: admitted, unless `watch_only` refuses it. A group whose member
   count the bridge does not know is read once to learn it, and admitted if
   that read fails. Membership lines (`joined`, `left`) skip this step: they
   are judged by mode and lists alone.

No rule: everything passes. A rule that exists but cannot be read stops the
session's intake until it can be, as a failed write does
([Intake and delivery guarantees](#intake-and-delivery-guarantees)): nothing is
judged without it. Messages wait for it, uncounted; what the platform takes as
delivered on receipt ends in an `intake` gap if the rule does not read in time.
A send or a history request meanwhile answers `503 filter_unavailable`.

A watch on a WhatsApp direct chat matches the chat under its number and under
its LID, whichever the bridge knows it by; a consumer may list both.

After an upgrade, the new id takes the old one's verdict until the consumer
writes a rule that names it. That changes no stored rule and no revision.

### What decides for each item

| Item | Judged by |
|---|---|
| Message, edit, revoke, reaction, receipt, typing | its chat |
| Room line | its chat |
| Call | the group, or the caller's direct chat |
| A message through a broadcast list (WhatsApp) | the author's direct chat |
| Contacts feed: a name, a profile | the chat the person was met in, unless their direct chat is on `ignore`; the account's own profile always passes |
| History | each conversation, by its chat |

### At intake

The filter judges first, in each kind of event the platform hands over, before
the bridge does anything that costs: before a medium is downloaded, a profile
read, a group's or channel's info read (but the one read of a group's size
`min_members` needs), a poll or a bot's buttons stored, or a peer completed. A
refused chat yields no item, only its [`chat_seen`](#seen-chats).

What the bridge still does for a refused chat is what keeps its own state
right: decryption and its ratchets, the platform's update state, its caches of
groups, channels and labels, and its record of the chat ([Seen chats](#seen-chats)).
What it never does for one is keep content: a vote on a poll posted before the
chat was watched arrives as `unsupported`, because the poll was never kept.

A rule applies to what arrives after it is written. Items already in the
stream stay.

### Writing the rule

- **The first rule rides `POST /sessions`**, so a pairing is never unfiltered.
- **Then the consumer writes it**, and nothing else does. It writes when its
  own scope changes, when the `filter_revision` a pull echoes is not the
  revision it would write, at its own start, on `connected`, on a group's
  upgrade, and before it asks for history.
- **`revision` is opaque to the bridge**: a hash of the rule's canonical form
  works, and needs no counter. "Stale" means "different". A writer that may race
  another uses `if_revision`.
- **Several owners, one number**: each session has its own rule.

## Seen chats

A refused chat yields one content-free entry in the batch's `chat_seen` feed,
so that a consumer can offer it to be watched:

```json
{"session": "5491155550100@acme", "organization_address": "5491155550100",
 "chat_seen": [{"address": "-4123456789", "kind": "group", "name": "Suppliers",
                "members": 14, "last_activity": "2026-12-17T10:02:11Z",
                "ignored": false, "reason": "first"}]}
```

| Field | |
|---|---|
| `address` | The chat. |
| `kind` | `direct`, `group`, `channel` or `list`. |
| `name` | When the bridge knows it without a read. |
| `members` | When the bridge knows it without a read. |
| `last_activity` | The time of the newest traffic seen in the chat. |
| `ignored` | The chat is on `ignore`. |
| `reason` | `first`, `renamed` or `daily`. |

When it is sent:

- The first time the chat is refused, and when its name changes.
- Then at most once a day while the chat has traffic (`daily`), so
  `last_activity` stays current. A silent chat is not announced again.
- A chat on `ignore`: on first sight and on a rename only, never daily, so the
  bridge keeps no trace of its activity.

It never carries a message, a sender or a count of messages. The bridge fills
it from what it already holds (the event, its caches, a WhatsApp pairing's chat
list) and never reads the platform for it. With no rule nothing is refused, and
`chat_seen` never comes.

The bridge keeps its record of each chat it has seen until the session ends:
the kind, name, members and last activity, and, on WhatsApp, an anchor (the
newest message's key and time, no content), which [History](#history) builds
on. A chat on `ignore` keeps only its kind, name and members: no last activity
and no anchor while it is ignored, and a rule that puts it on `ignore` clears
those recorded before, so a history request after it is unignored answers
`409 no_anchor` until its next message.

## The read family

Reads the consumer drives, under `/sessions/{session}`:

| Route | | Capability |
|---|---|---|
| `GET /people/{peer}` | A person: resolve and profile | `people` |
| `GET /people/{peer}/picture` | Their picture's bytes | `people` |
| `GET /chats` | The chat list | `chats.list` |
| `GET /chats/{chat}` | One chat's facts | |
| `GET /chats/{chat}/members` | Its members | `members` |
| `GET /chats/{chat}/messages` | History, a page at a time | `history.read` |
| `POST /chats/{chat}/history` | History, through the stream | `history.request` |
| `GET /contacts?q=` | The address book | |

Conventions:

- **Pages.** A list answers `next_cursor`, `null` at the end; send it back as
  `cursor`. `limit` defaults to 100, at most 200.
- **Rate limits.** A platform's flood limit, or the bridge's own limiter,
  answers `429` with `Retry-After`. The bridge waits out anything of 5 seconds
  or less on a read itself. It keeps one flood record per account and call
  family, and while one lasts, every caller gets `429` at once, so a burst never
  reaches the platform.
- **Unknown things.** An unknown chat is `404 unknown_chat`; a person the bridge
  cannot address is `404 unknown_peer` (on Telegram, one it has never met, so it
  holds no access hash). Neither is `unknown_session`.
- **Reads keep nothing.** A read answers what the consumer asked for, filter or
  not, and stores nothing in the stream but the profile a person's read posts
  on the contacts feed ([People](#people)). Only a history *request* is intake,
  and answers `409 outside_filter` for a chat the rule refuses.

### People

`GET /sessions/{session}/people/{peer}`, the peer being `+<E.164>`, `@handle`,
a native id (`people.kinds`), or `self` for the account itself:

```json
{
  "address": "5491166660200",
  "on_platform": true,
  "name": "Ana Pérez",
  "username": null,
  "profile": {"about": "…", "picture_id": "1734411283", "picture": "media/3f9c0a2e71d4b856",
              "read_at": "2026-12-17T10:05:00Z"}
}
```

`profile` is the shape the contacts feed carries as `extra.profile`, read
afresh, and posted on the contacts feed too (`self`'s is the `profile` word's,
and posts nothing). Its fields are the platform's: WhatsApp adds
`verified_name`, `verified_level`, `lid` and `devices`, and sends every field,
empty when WhatsApp says nothing, so a read replaces the one before it whole;
Telegram adds `visibility: {personal, min, contact, mutual}`.
`on_platform: false` answers a number with no account behind it.

`GET /sessions/{session}/people/{peer}/picture?size=small|large` answers the
picture's bytes, with `Picture-Id`, or `404 {code: "no_picture"}`.

### Chats

`GET /sessions/{session}/chats`:

```json
{"chats": [{"address": "-4123456789", "kind": "group", "name": "Suppliers", "members": 14,
            "admin": false, "muted": false, "archived": false, "last_activity": "2026-12-17T10:02:11Z"}],
 "next_cursor": null}
```

`chats.list` says what it covers: `all`, every chat the account has; `seen`,
every group the account is in plus each other chat the bridge has seen since
pairing (a WhatsApp channel the account only follows is no chat, and is left
out). The list is ordered by address, which no traffic moves, so a chat
active between two pages' reads is neither skipped nor answered twice.

`GET /sessions/{session}/chats/{chat}` answers one chat's facts: `address`,
`kind`, `name`, `members`, `admin`, `broadcast` or `community` where
the platform has them.

### Members

`GET /sessions/{session}/chats/{chat}/members`:

```json
{"members": [{"address": "5491166660200", "name": "Ana Pérez", "role": "admin",
              "joined_at": "2026-03-02T14:11:09Z", "invited_by": "5491177770300"}],
 "next_cursor": null, "complete": true, "hidden": false}
```

`role` is `creator`, `admin` or `member`. `joined_at` and `invited_by` come
where `members` says so. `complete: false` says the platform answered part of
the list; `hidden: true` says it hides the list from this account.

### History

Two ways, by capability.

**A page** (`history.read: "page"`):

`GET /sessions/{session}/chats/{chat}/messages?since=2026-12-01T00:00:00Z&cursor=&limit=100`

```json
{"batch": {"session": "…", "organization_address": "…", "history": true, "messages": [ … ]},
 "next_cursor": "…"}
```

Pages run from the newest message back to `since`; a page's messages are oldest
first. `next_cursor` is `null` once `since` or the chat's start is reached. The
batch is shaped like a stream batch, so one ingest serves both.

**A request** (`history.request`):

`POST /sessions/{session}/chats/{chat}/history`

```json
{"since": "2026-12-01T00:00:00Z", "count": 500}
```

→ `202 {"request": "a1b2c3d4e5f60718"}`

The messages arrive on the stream as batches with `history: true` and
`request`, then a `history_done` word:

```json
{"event": "history_done", "session": "…", "owner": "acme", "organization_id": "acme", "address": "…",
 "extra": {"request": "a1b2c3d4e5f60718", "chat": "120363000000000001@g.us", "messages": 143, "reason": "since"}}
```

`reason` is `since` (reached), `start` (the chat's first message), `count`
(reached), `no_answer` or `refused`.

| `history.request` | How it is served |
|---|---|
| `since` | From the server, complete, in pages the bridge paces itself. |
| `before_message` | Through the account's phone, best effort. The bridge asks for the messages before the chat's anchor (the newest message it has seen there), then before the oldest that came, until `since` or `count`. The phone must be online; one that does not answer in 2 minutes ends the request with `no_answer`. The anchor message itself is not among them: asked after the chat's next message, it is. |

One request per chat runs at a time; another answers `409 in_flight`. A chat
the bridge has never seen answers `409 no_anchor` where the request needs one.
History messages overlap live ones; a consumer deduplicates them by external
id.

### Contacts

`GET /sessions/{session}/contacts?q=ana`: `{contacts: [{address, name}]}`, the
address book's entries that match `q` (required; at most 25): names folded for
case and accents, every word found, digits matched against the address.

### Rooms

Writes on chats, where the platform allows:

| Route | Body | |
|---|---|---|
| `POST /sessions/{session}/chats` | `{name, members}` | Make a group; answers it, with `not_added` for each seat not filled |
| `POST /sessions/{session}/chats/join` | `{link}` or `{handle}` | Join (`chats.join`); answers the chat |
| `PATCH /sessions/{session}/chats/{chat}` | `{name}` | Rename |
| `DELETE /sessions/{session}/chats/{chat}` | | Leave |
| `POST /sessions/{session}/chats/{chat}/members` | `{members}` | Add |
| `DELETE /sessions/{session}/chats/{chat}/members` | `{members}` | Remove |

The platform's refusals pass through: `403` when the account is no admin, `404`
for a chat it is not in, `422` naming each seat it would not fill. What the
consumer sees of a change afterwards is the chat's own room line.

### What the bridge reads by itself

Both bridges read these with no call from the consumer, for admitted chats
only, except the list of the account's groups, which the filter judges every
group's size by:

| Read | When | WhatsApp | Telegram |
|---|---|---|---|
| A person's profile, onto the contacts feed | First meeting (their message, or the account's own to them); when the platform says their picture or about changed | yes, 20 people every 10 s | yes, spaced per account |
| The account's own profile, as the `profile` word | On its first connect in a process, daily, on change | yes | yes |
| A group's facts, stamped on its lines | First line in a process; after a change | yes | yes; a channel's count at most daily |
| Every group the account is in, with its member count, so the filter knows group sizes from the start | On connect, at most daily | yes | none needed: every update carries its basic group with the member count, and `watch_only.broadcast` needs none for a channel |
| Channel roles | A channel's first post | yes | yes |
| Names of peers an update cites by id alone | On the update | none | yes |
| A reaction's full list of reactors | When the platform sends counts only | none | yes |
| The chat of a delete that names none | From the bridge's index of admitted messages, 30 days | none | yes |
| A channel that fell behind | On catch-up | none | yes |

## Dispatch

Sending keeps contract 1's body. Contract 2 names the session in the path:

`POST /sessions/{session}/dispatch`

```http
Bridge-Contract: 2
Idempotency-Key: 7f3a9c2e-6b1d-4e8a-9c0f-2d5b8e1a4c60
```

```json
{"type": "message",
 "record": {"id": "msg_81", "organization_address": "5491155550100", "conversation_address": "5491166660200",
            "content": {"type": "text", "text": "See you at 5"}}}
```

→ `200 {"external_id": "…", "status": "sent"}`

- `type` is `message` (text, a file with `media_url`, a reaction, an edit, a
  revoke, a location, contact cards, a press on a bot's button), `status` (read,
  typing) or `contact` (save or remove an address book entry), as in contract 1.
- A chat written another way than the platform files it (a respelled number, a
  first message to `@handle`) is answered with `conversation_address`, the chat
  the platform filed it under; what comes back from that person comes from it.
- `POST /dispatch` (contract 1) takes the same body, finding the session by
  `record.organization_address`.

### Watch it first

A `message` or `status` dispatch into a chat the session's rule refuses answers
`409 outside_filter`, and nothing is sent: the consumer watches the chat (writes
a rule that admits it), then sends. Starting a new direct chat is the same two
steps. A `contact` dispatch writes the address book, not a chat, and passes.
With no rule, nothing is refused.

The rule judges the chat as written, or as the platform resolves it (a
respelled number, an `@handle`); either admitted is enough.

### Idempotency

`Idempotency-Key`, at most 128 bytes, is kept per session for 24 hours:

| A call with a key that | Answers |
|---|---|
| has not been seen | Sends, and keeps the answer |
| is still running | `409 in_flight`, `Retry-After: 1` |
| was answered `2xx` | The same answer, with `Idempotent-Replayed: true`; nothing is sent |
| was answered `422` | The same answer, with `Idempotent-Replayed: true`: the same send fails the same way |
| was answered anything else (`409 outside_filter`, `429`, `503`, …) | Sends again: nothing went out the first time |
| comes with another body | `422 key_reused` |

Another `media_url` is not another body: a link signed anew for each try names
the same file.

The platform's own send id is derived from the key: Telegram's `random_id`,
WhatsApp's message id. A resend after a crash between the send and its answer
carries the same id: Telegram discards a repeated `random_id`, and on both the
answer and the echo carry one external id.

### Errors

`400 bad_request` (a body or a key that cannot be read); `404
unknown_session`; `409 outside_filter`, `in_flight` or, for a session named by
its number alone, `ambiguous_session`; `422 invalid`, `refused` or
`key_reused`; `429 rate_limited`; `503 not_connected`, `keys_unavailable`,
`filter_unavailable` or `unavailable` (a medium that could not be fetched or
uploaded). Every `409`, `422`, `429` and `503` means this call sent nothing.
Without `Bridge-Contract: 2`, a rate limit is `503`, as in contract 1.

## Media

A file part's `uri`, and a profile's `picture`, is `media/<id>`, `<id>` 16
lowercase hex digits: a URL relative to the one the consumer pulls from, which
resolves to `GET /sessions/{session}/media/{id}` with the same bearer.

- The bytes are there until the item naming them is acknowledged; then
  `404 gone`. A pull consumer fetches what it wants before it acknowledges.
- `media.fetch: "eager"`: the bridge downloads at intake (admitted chats only)
  and keeps the bytes with the item. A medium over `max_bytes` arrives as
  `media_placeholder`, the reason in `status`.
- `media.fetch: "lazy"`: the bridge downloads on the `GET`. `?max_bytes=N`
  answers `413 too_large` with `{size}` before downloading anything larger. An
  expired platform reference is renewed by the bridge. A flood answers `429`.
- History media: a bridge that cannot fetch them (WhatsApp's are often gone from
  its CDN) sends `media_placeholder`.
- A `GET` may wait for other reads, WhatsApp's bridge holding a file in memory
  as it answers it: a file up to 4 MB for others as small, a larger one for the
  larger ones asked before it. A reader that takes nothing of its file for 10
  seconds, or takes 10 minutes over it, is cut off. So give the `GET` of a large
  file minutes, and ask again for one that failed before acknowledging its item:
  the file is there until then, and gone after.
- A push session's media are posted to its receiver before the batch, as in
  contract 1. The WhatsApp bridge posts files up to 100 MB; a larger one arrives
  as `media_placeholder`.

## Intake and delivery guarantees

**At least once, from intake to acknowledgement, for messages and history.**
Intake is the moment the platform hands the bridge an event. The bridge tells
the platform it has the event only after the item is written; until the
consumer acknowledges it, or the window evicts it with a `gap`, it is owed.

What the platform takes as delivered on receipt, before the bridge has written
it, is not owed again: WhatsApp's receipts, a group's notifications (its
change, the account joining it, its picture), calls, the account's own view of
its chats (app state) and its blocklist. A write of one that fails is
tried again in the bridge, briefly; one still not written is reported by an
`intake` gap naming its chat and how many lines were lost, never lost in
silence.

| | WhatsApp (whatsmeow) | Telegram (gotd) |
|---|---|---|
| Where intake is | A message decrypted | An update applied |
| What holds it until it is written | whatsmeow's decrypted-event buffer: the plaintext waits in the store, for seconds, until the bridge's handler reports it written. A failed write leaves it there, and the platform's redelivery replays it: the session reconnects once the store takes writes again, so it comes then. | The update state (pts, qts, seq, a channel's pts), stored only after the handler. The handler retries its write until it lands, and never fails. |
| Acknowledged on receipt | Receipts, a group's notifications, calls, app state, the blocklist: retried, then an `intake` gap | Nothing |
| Held in memory only | Nothing: a reconnect's offline queue is held in the store | Nothing |
| Plaintext at rest | Seconds, in the buffer, on the bridge's disk | None outside the stream |

One event that can never be written (its conversion fails every time) is
dropped after five tries, with an `intake` gap naming its chat, so it never
holds up the events behind it. A history sync let go the same way names the
chats it held and how many messages when it was fetched; one never fetched
names only when, in any chat.

A consumer deduplicates:

- **Messages, edits, revokes, statuses** by external id. A crash between a
  consumer's read and its next `after` delivers them again; so does a history
  read that overlaps live traffic.
- **Room lines, `chat_seen`, words**: they state a fact, so applying one twice
  changes nothing.
- **Its own sends**: the echo arrives on the stream under the external id the
  dispatch answered.

## Driving a session

What a consumer such as Sonar runs per session, and the call each loop makes:

| Loop | When | Call |
|---|---|---|
| Stream | Long poll, `wait` about 25 s | `POST …/pull` |
| Rule | When its scope changes or the echoed `filter_revision` differs; at its start; on `connected`; on a group's upgrade; before a history request | `PUT …/filter` |
| Candidates | Each `chat_seen` entry; the full list on the user's command | none (the feed); `GET …/chats` |
| Members | Periodically, per group | `GET …/chats/{chat}/members` |
| People | A new person, a changed picture | `GET …/people/{peer}`, `…/picture` |
| Own profile | On the `profile` word | `GET …/people/self` |
| History | A chat newly watched; a `gap` | `GET …/messages` or `POST …/history` |
| Health | Hourly | `GET /sessions/{session}` |
| Sends | Its outbox | `POST …/dispatch` with `Idempotency-Key` |

A `429` tells a periodic pass to skip and a send or a history read to wait.

## Operations a consumer sees

### Sealing

A bridge seals each session's long-term keys with a pluggable sealer. The
operator chooses it:

| Env | |
|---|---|
| `SEALER` | `kms`, `file`, or unset for none |
| `SEALER_KMS_KEY` | `kms`: the key's resource name, `projects/<p>/locations/<l>/keyRings/<r>/cryptoKeys/<k>`. The process needs an identity allowed to encrypt and decrypt with it. |
| `SEALER_KEY_FILE` | `file`: a file holding a 32-byte key |

- **What is sealed.** WhatsApp: the device's noise key, identity key, signed
  pre-key and its secret. Telegram: the auth key. Each is bound to its session,
  `<owner>/<address>`.
- **What is not.** Signal sessions, pre-keys, app-state keys, update state and
  the stream's content. These rely on the disk's own encryption.
- **Configured on an existing store**, the bridge seals the keys it finds on
  its next start. Before a sealer is removed, `bridge unseal` writes them back
  in the clear.
- **Keys that do not open are never used.** A session whose keys the sealer
  cannot open (a key file missing, the KMS refusing) is not connected: its state
  is `locked`, its consumer hears `disconnected` with `cause:
  "keys_unavailable"` once, its calls that need the keys (sends, reads, a
  logout) answer `503 keys_unavailable`, and the bridge tries again every 5
  minutes. Its stream, rule and window are read and written as ever. It is
  never logged out, its keys never replaced: connecting without them would
  cost the session. Only its owner pairing the number again ends it, as any
  pairing again does, and the bridge then forgets its device, which cannot be
  logged out without its keys.

### One process per store

A Telegram session used by two processes at once is revoked for good
(`AUTH_KEY_DUPLICATED`). So open-bsp-gotd takes an exclusive lock on its store
before it opens any session, and holds it for its life: a Postgres advisory
lock, or a lock file beside SQLite. A second process waits, answering
`503 standby` to everything until it holds the lock. A deploy therefore stops
the old process before the new one serves; the consumer sees `disconnected`,
a few seconds of `503`, then `connected`.

open-bsp-whatsmeow tolerates the overlap: the old process hears WhatsApp's
`StreamReplaced`, and `replaced` is said only if it outlives a two-minute grace.

Sessions start with a few seconds of jitter each, so a restart does not burst
the platform.

### Moving a session: import, start, release

Where `sessions.import` and `sessions.release` are declared, a live session
moves between holders without pairing again.

`POST /sessions/import`, enabled only while the operator sets
`ALLOW_IMPORT=1` (else `403 import_disabled`):

```json
{
  "owner": "acme",
  "address": "5491155550100",
  "agent_id": "",
  "delivery": "pull",
  "window_hours": 72,
  "filter": {"revision": "9f2c41d0", "mode": "none", "watch": ["-4123456789"], "ignore": []},
  "auth": {"dc": 2, "auth_key_sealed": "<base64>"},
  "state": {"pts": 18231, "qts": 0, "date": 1765965000, "seq": 412,
            "channels": [{"id": 1234567890, "pts": 99120, "access_hash": "-6417323312212361234"}]}
}
```

→ `201 {"session": "5491155550100@acme", "state": "stopped"}`

- `auth_key_sealed` is encrypted to the bridge's own sealer, bound to
  `<owner>/<address>`, so the key never crosses the network in the clear. A
  bridge with no sealer takes `auth_key` instead.
- An imported session starts `stopped`. The consumer stops its own copy first,
  then calls `POST /sessions/{session}/start`; `connected` follows, and the
  platform's catch-up runs from `state`.
- A session that exists answers `409 session_exists`.

`DELETE /sessions/{session}?logout=false` releases the session: the bridge
closes its client, waits until it is closed, and forgets the session without
logging it out. It answers `200` only then, so another holder may open it. What
the session owes stays readable, as at a logout. Where `sessions.release` is
not declared, it answers `501`.

## Lifecycle words

Each word is a stream item of `type: "event"`, in its place among the batches;
for push it is posted to the receiver ([Push](#push)).

| Word | `extra` | WhatsApp | Telegram |
|---|---|---|---|
| `connected` | `device` on a pairing, none on a reconnect | yes (`device_jid` too, contract 1) | yes |
| `disconnected` | `cause` when it is not a dropped link: `keys_unavailable` | The socket dropped; whatsmeow redials | The connection dropped; gotd redials |
| `logged_out` | `cause`; `reason`, the platform's own code | `unlinked` (from the phone), `replaced` (the owner paired the number again, delivered elsewhere) | `revoked` (`AUTH_KEY_UNREGISTERED`, `SESSION_REVOKED`), `expired` (`SESSION_EXPIRED`), `duplicated` (`AUTH_KEY_DUPLICATED`), `deleted` (`USER_DEACTIVATED`) |
| `temporary_ban` | `code`, `expire` (seconds) | yes | none |
| `banned` | | none | `USER_DEACTIVATED_BAN` |
| `restricted` | | none | `FROZEN_METHOD_INVALID`: reads work, sends do not |
| `replaced` | | Another connection took the session over, said after a two-minute grace | none: [one process per store](#one-process-per-store) |
| `client_outdated` | | WhatsApp refuses this client, once a process | none |
| `profile` | `profile`, the account's own | yes | yes |
| `gap` | `cause`, `from`, `to`, `count`, `chats` | yes | yes |
| `history_done` | `request`, `chat`, `messages`, `reason` | yes | yes |

A consumer ignores a word it does not know. Telegram pushes nothing when a
session is ended elsewhere: the bridge says `logged_out` when its next call is
refused.

## Contract 1

A bridge that served contract 1 keeps serving it, so a consumer moves to
contract 2 when it chooses:

- **Its routes stay:** `POST /sessions`, `GET /sessions/pending/{id}`,
  `POST /dispatch`, `GET /sessions/{address}`, `DELETE /sessions/{address}`,
  `POST /sessions/{address}/pull`, `GET /sessions/{address}/media/{id}`,
  `GET /contacts/{address}`, `GET /profiles/{address}/{peer}`, and
  `/groups/{address}`. They name a session by address while one owner holds it
  ([Naming a session](#naming-a-session)).
- **Without `Bridge-Contract: 2`** their errors are plain text, and a rate limit
  is `503`; `/groups` passes WhatsApp's own refusal through, as v0.3.0 did.
- **Its fields stay:** `organization_id` beside `owner`, `session_id` beside
  `pairing`, `device_jid` on `connected`, `connected` and `logged_in` on a
  session.
- **What contract 2 adds rides along unasked.** `chat_seen`, `gap`,
  `history_done`, `filter_revision` and `session` reach a contract 1 consumer,
  which ignores what it does not know.

A bridge born on contract 2 serves only contract 2.

## Provisional choices

Choices this draft makes that no decision settled, each with why.

1. **The filter's revision** is an opaque string the writer chooses, echoed
   verbatim, with an optional `if_revision` for a writer that may race another:
   a monotonic integer would need the consumer to store a counter.
2. **A path names a session as `<address>@<owner>`**, which the consumer builds
   from what it holds: an id the bridge mints would need storing, and would
   change at each pairing again.
3. **A Telegram code sent by email** to the account's existing login email is an
   ordinary `needs_code`, `type: "email"`; only setting up a login email fails
   (`email_setup_required`): the person types the code either way.
4. **Telegram serves `history.request` too**, as `since`, besides its page
   reads: a consumer can use one history path on both bridges, for one pacing
   loop in the bridge.
5. **`chat_seen` comes daily only while the chat has traffic**; a silent chat is
   not announced again: its `last_activity` has not moved.
6. **The window's ceiling is 168 hours by default**, set by the operator: at 72
   hours for a consumer such as Sonar, the media kept are the cost to watch.
7. **`watch_only.broadcast` on WhatsApp applies to channels the account runs**,
   the only ones that arrive (followed channels are dropped as no
   conversation): one rule means the same on both bridges.
8. **open-bsp-gotd pulls only** in its first release. Push, for OpenBSP,
   follows in a later release, and its `delivery` capability says so when it
   does.
