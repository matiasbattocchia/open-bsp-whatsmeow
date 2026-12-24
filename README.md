# open-bsp-whatsmeow

Self-hosted WhatsApp Web bridge for [OpenBSP](https://github.com/matiasbattocchia/open-bsp-api)
(`whatsapp-web` service). A thin, stateless wrapper around
[whatsmeow](https://github.com/tulir/whatsmeow) that adapts to OpenBSP's
native connector contract — the bridge speaks OpenBSP's own message format,
not the other way around.

> **Unofficial WhatsApp.** This uses the WhatsApp Web multidevice protocol,
> not the Cloud API: pairing via QR/code, ban risk applies, no templates and
> no business features. See open-bsp-api's `MIGRATING_FROM_WHATSAPP_WEB_JS.md`
> for the trade-offs.

## Architecture

```
                    ┌────────────── OpenBSP (Supabase) ──────────────┐
open-bsp-whatsmeow ─►  whatsapp-web-webhook     (inbound messages)   │
   (this, Go)      ◄─  whatsapp-web-dispatcher  (outbound, /dispatch)│
                   ◄─► whatsapp-web-management  (pairing, lifecycle) │
                    │  Postgres: lends the `whatsmeow` schema        │
                    └────────────────────────────────────────────────┘
```

- **Stateless container** — sessions (Signal keys, device state) live in the
  database `DATABASE_URL` points at: the `whatsmeow` schema of a Postgres
  (OpenBSP never reads that schema), or an embedded SQLite file when there is
  no database to lend. Either way the container is disposable —
  kill/update/restart it freely; the state is not in it.
- **Inbound traffic outlives a failed post** — WhatsApp has the message acked
  before the bridge sees it, so every batch for `whatsapp-web-webhook` is
  written to `bridge_outbox` (same database) first. A lane per session posts
  them oldest first, retrying an outage on a 1 s → 1 min ladder for the
  session's window (12 hours unless it or `WINDOW_HOURS` says otherwise) and a
  500 for 5 minutes; a 4xx is the receiver's final answer and is dropped. What
  the window drops, a `gap` word says. A restart resumes every lane.
- **Files fit in memory** — a file is held whole while it is handled, so the
  ones handled at once, over every session, have room for 364 MB, each counted
  twice, and one that does not fit waits. The files carried (downloaded, sent, a
  profile's picture) and the ones a consumer reads (`GET /media`) have their
  own, and in either the files up to 4 MB and the larger ones do: a file waits
  for its own kind alone, in the order they came. Under a memory limit, give the
  bridge 1 GB: with all of it taken the process peaks under 900 MB.
- **A file has a limit** — 50 MB for a pull session, 100 MB for a push one. One
  its sender declares over it is not downloaded, and none is read past it
  whatever it declared: its message arrives as a `media_placeholder` with the
  reason, as does one whose file stopped the process three times.
- **A file that stops moving is let go** — a server of WhatsApp's that sends
  nothing for 20 seconds is left for the next one, and a download that stalls
  is tried five times, then its message arrives as a `media_placeholder`; a slow
  one that comes has all the time it takes. A push receiver that takes nothing
  for 30 seconds is let go, and so is a consumer that reads nothing for 10. A
  receiver that is slow and takes the file has up to 5 minutes for it. One
  receiver has half the room at most, so beside a slow one the others' files up
  to 50 MB go on, until one over 50 MB is next: it may not fit before the slow
  receiver is through, and every session's files over 4 MB wait behind it, as
  they do behind two slow receivers with 100 MB each. Messages and smaller files
  go on.
- **No Supabase credentials** — the bridge only holds the shared
  `BRIDGE_TOKEN` and talks to the three edge functions over HTTP.
- **One replica by design** — a WhatsApp session is a single WebSocket.
- **Posts everything** — own sends echo back and are deduped by
  `external_id` upsert; phone-sent messages become outgoing rows.

## Configuration

| Env             | Required | Description                                             |
| --------------- | -------- | ------------------------------------------------------- |
| `DATABASE_URL`  | yes      | Database DSN; the engine follows the scheme. `postgres://…` — `search_path=whatsmeow` and `default_query_exec_mode=simple_protocol` appended if absent (the latter is required behind transaction-mode poolers like Supavisor 6543). `file:…` / `sqlite:…` — embedded SQLite, no server to run; `foreign_keys`, `journal_mode=WAL` and `busy_timeout` pragmas appended if absent. Put the file on a persistent volume: it holds the session |
| `OPENBSP_URL`   | no       | Where a session delivers when its pairing named no `webhook_url`, e.g. `http://kong:8000/functions/v1`. Unset ⇒ every push pairing must name one; a pull pairing names none |
| `BRIDGE_TOKEN`  | yes      | Shared bearer token (must match `WHATSAPP_WEB_TOKEN` in OpenBSP), both ways: the bridge posts with it, and every call to the bridge, a pull consumer's reads included, carries it |
| `LISTEN_ADDR`   | no       | Default `:$PORT` (PaaS convention) or `127.0.0.1:8081`. `unix:<path>` listens on a Unix socket that only the bridge's own user may open; a live bridge already on the path is refused |
| `EXIT_WITH_STDIN` | no     | Set: the bridge exits when its stdin closes, so a parent that holds the other end takes it along when it goes, however it goes |
| `LOG_LEVEL`     | no       | Default `INFO`. Levels are colored on a terminal unless `NO_COLOR` is set |
| `HISTORY_DAYS`  | no       | How many days of history a pairing that names no range asks the phone for, as a full sync. Default `60`. The request rides the pairing, so a number already paired keeps what it got |
| `HISTORY_MAX_MB` | no      | The largest history sync the bridge imports, in MB as it inflates. Default `128`. What one takes in memory is many times that. See [History and memory](#history-and-memory) |
| `WINDOW_HOURS`  | no       | How long an item stays owed (unread in a pull session's stream, undelivered in a push session's outbox) for a session that asks no `window_hours` of its own. Default `12`, v0.3.0's. Past it the item is dropped and a `gap` word says so |
| `WINDOW_MAX_HOURS` | no    | The longest window a session may ask; more is `422 invalid`. Default `168` (a week), and never shorter than `WINDOW_HOURS`. A pull session's unread media are kept with their items, so a longer window costs disk |
| `DEVICE_NAME`   | no       | The name the phone lists the bridge under in Linked devices. Default `OpenBSP`. Fixed at pairing: a device already linked keeps its name |
| `SEALER`        | no       | What seals each session's long-term keys: `kms`, `file`, or unset for none, as before. See [Sealing](#sealing) |
| `SEALER_KMS_KEY` | with `kms` | The Cloud KMS key's resource name, `projects/<p>/locations/<l>/keyRings/<r>/cryptoKeys/<k>`. The process calls it with its application default credentials, which must be allowed to encrypt and decrypt with it |
| `SEALER_KEY_FILE` | with `file` | A file holding a 32-byte key: raw, 64 hex digits or base64 (`openssl rand -base64 32`). Keep it off the disk the store is on |

OpenBSP side (`supabase/functions/.env`): set `WHATSAPP_WEB_URL` to this
service's base URL and `WHATSAPP_WEB_TOKEN` to the same token.

### History and memory

The phone sends the history a pairing asks for in syncs, compressed, and the
bridge reads each of them whole. For each MB a sync inflates to, that takes the
process some 45 MB when its messages are a few words long, 25 when they are a
hundred characters and 7 when they are a thousand. The syncs imported at once,
over every session, add up to 32 MB or to `HISTORY_MAX_MB` when that is less, and
a larger one is imported alone. So the default asks for 6 GB at the very worst,
on top of what files take.

- **Under a memory limit, set `GOMEMLIMIT`** to about 85% of it (`850MiB` for
  1 GB). Go reads it itself, and gives memory back sooner as it nears: under 1 GB
  a sync of 24 MB of short messages stops the process without it, and one of 32
  is imported with it, more slowly.
- **`HISTORY_MAX_MB` refuses what does not fit**: under 1 GB, 16 is imported when
  no files are being handled, with or without `GOMEMLIMIT`. With every file the
  bridge has room for, 8 is, and only with it.
- **A sync that is refused, or that stops the process, is let go after five
  tries** with a `gap` of cause `intake`, and the bridge goes on with the next.
  Its messages are lost: the gap says from when to when, in any chat, and
  `POST …/history` asks the phone for a chat's again, as far as it answers. So is
  what else the sync carried: people's names, which phone number is behind which
  LID, and the secrets that open later votes and edits of its messages.

### Sealing

A session is its device's long-term keys: the noise key, the identity key, the
signed pre-key and the adv secret. With `SEALER` set, the bridge seals them,
each bound to its session, `<owner>/<address>`, and keeps the sealed copy in
`bridge_sealed_keys`; the device's row in `whatsmeow_device` holds zeros in their
place. Signal sessions, pre-keys, app-state keys and the stream are not sealed:
they rely on the disk's own encryption.

- `kms`: Cloud KMS encrypts and decrypts, with the session as additional
  authenticated data. The pod needs a Google identity allowed to use the key
  (`roles/cloudkms.cryptoKeyEncrypterDecrypter` on it), on GKE through workload
  identity.
- `file`: AES-256-GCM under the key in `SEALER_KEY_FILE`.
- **Turned on for a store that has sessions,** the next start seals the keys it
  finds.
- **Keys that do not open are never used.** A session whose keys the sealer
  cannot open (the key file missing, the KMS refusing, `SEALER` removed while
  keys are sealed) is not connected: its state is `locked`, its consumer hears
  `disconnected` with `cause: "keys_unavailable"` once, its calls that need
  the keys answer `503 keys_unavailable` (its stream, rule and window work as
  ever), and the bridge tries again every 5 minutes. It is never logged out,
  and its keys are never replaced.
- **To remove a sealer,** stop the bridge, run `bridge unseal` (the binary's
  one subcommand) with the same `DATABASE_URL` and `SEALER*`, which writes the
  keys back in the clear, then start without `SEALER`. It exits 1, and keeps
  sealed, any device whose keys do not open.
- **A locked session paired again** by its owner is replaced as any pairing
  again is. Its device cannot be logged out without its keys, so the bridge
  forgets it alone, and the phone lists it until WhatsApp retires it or the
  person removes it.

## Upgrading from v0.3.0

- **The store migrates on its first open.** v0.4.0 moves each session's rows
  under its new key, `<address>@<owner>` (the owner being the
  `organization_id` it was paired with), and adds its own tables; there is no
  step to run, and a consumer reads on from the cursor it holds. The move runs
  once. v0.3.0 does not read the moved rows back, and what it writes after a
  rollback stays under the bare number, where a later v0.4.0 only logs it, so
  rolling back needs the copy of the store taken before the upgrade.
- **Contract 1 consumers are unaffected.** A consumer that sends no
  `Bridge-Contract: 2`, such as OpenBSP or a v0.3.0 pull client, gets v0.3.0's
  routes, fields, plain-text errors and `503` for a rate limit, and the
  12-hour window unless `WINDOW_HOURS` says otherwise. What contract 2 adds
  (`session`, `chat_seen`, `gap`, `history_done`) rides along, and it ignores
  what it does not know.
- **Move to contract 2 before a second owner pairs a number.** Contract 1 names
  a session by its number alone. Once two owners pair one number, those routes
  answer `409 ambiguous_session` for it; contract 2's `<address>@<owner>` names
  either.
- **To seal an existing store,** set `SEALER` and its key and restart: the
  start seals the keys of every session it finds, and dials them as before. A
  seal that fails leaves those keys in the clear, working, until the next
  start. From then on the sessions need the key: keep it, off the store's
  disk. Without it they are locked, never lost ([Sealing](#sealing)).

## Going back from v0.4.1 to v0.4.0

The store is v0.4.0's either way, sealed or not: stop one and start the other. A
file sent with an `Idempotency-Key` through v0.4.1 is known to v0.4.0 as another
body: sent again under the same key it answers `422 key_reused`, for 24 hours
after it was sent. So ask again for a file whose answer never came, or was a `503`,
before going back. Texts, and the files v0.4.0 sent itself, are known to both.

## Deployment

The reference deployment runs on Zeabur (project *OpenBSP*) at
`https://whatsmeow.openbsp.dev`, built from this repo's Dockerfile; the
OpenBSP edge functions reach it via the `WHATSAPP_WEB_URL` /
`WHATSAPP_WEB_TOKEN` secrets. On hosted Supabase, point `DATABASE_URL` at
Supavisor (transaction mode, port 6543).

Each release carries a static binary per platform, `bridge-<os>-<arch>` for
`linux` and `darwin` on `amd64` and `arm64`, with `SHA256SUMS` beside them. It
needs nothing installed, and with `DATABASE_URL=file:…` its whole store is one
file:

```bash
base=https://github.com/matiasbattocchia/open-bsp-whatsmeow/releases/latest/download
curl -fL -O "$base/bridge-linux-amd64" -O "$base/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
chmod +x bridge-linux-amd64
DATABASE_URL=file:whatsmeow.db BRIDGE_TOKEN=change-me ./bridge-linux-amd64
```

Each release is also an image, `ghcr.io/matiasbattocchia/open-bsp-whatsmeow:<tag>`
(for example `:v0.4.0`), built from the Dockerfile for `linux/amd64` and
`linux/arm64`; pin it by its digest to run exactly what was released.

Self-hosters can use docker-compose, building from source as below, or with
`image:` set to a release's image in place of `build:`:

```yaml
services:
  whatsmeow-bridge:
    build: https://github.com/matiasbattocchia/open-bsp-whatsmeow.git
    environment:
      DATABASE_URL: postgres://postgres:postgres@db:5432/postgres
      # …or, with no Postgres to lend — the file is the session, so it must
      # outlive the container:
      # DATABASE_URL: file:/data/whatsmeow.db
      OPENBSP_URL: http://kong:8000/functions/v1
      BRIDGE_TOKEN: change-me
    # volumes: ["whatsmeow-data:/data"]
    ports: ["8081:8081"]
```

## HTTP API (server-to-server only, bearer `BRIDGE_TOKEN`)

The bridge's HTTP API is [API.md](API.md), bridge contract 2, which it shares
with open-bsp-gotd, its Telegram twin: sessions keyed by owner and number, the
stream filter, `chat_seen`, the read family, gaps, idempotent sends and the
capabilities (`GET /capabilities`) that say where the two platforms differ.
It also serves contract 1, what v0.3.0 served, unchanged for a consumer that
does not send `Bridge-Contract: 2`: the routes below. They name a session by
its number, `{address}`, which keeps working while one owner holds the number
and answers `409` once two do; contract 2's `<address>@<owner>` names either.
What follows is what is WhatsApp's own in them.

- `POST /dispatch` — called by `whatsapp-web-dispatcher`;
  `{type: "message"|"status", record, media_url?}` → `{external_id, status,
  conversation_address?}`. 4xx = permanent failure, 5xx = transient (retried
  by OpenBSP's cron). A message goes to the user as WhatsApp files them: a
  number written another way (a Brazilian mobile with the 9 an older user goes
  without) is asked once, and the answer's `conversation_address` names
  WhatsApp's number, which everything the user sends later comes from. A read
  or typing goes there too.
  `{type: "contact", record, contact: {name, remove}}` writes the address
  book: the record's `conversation_address` is the person, `name` what they
  are saved as (empty ⇒ the name the wire knows them by), `remove` takes the
  entry out. Answers `{status: "sent", name}` once WhatsApp has the patch —
  the name it carried, so a nameless save says what it settled on. The book
  itself stays WhatsApp's: what the consumer sees of it is `sender_saved` on
  every later message from that person.
- `POST /sessions` — `{organization_id, phone_number?, agent_id?, webhook_url?,
  delivery?, history_since?, no_history?}` (`owner`, contract 2's name for
  `organization_id`, wins when both come) →
  `{session_id, status: "pending", qr_code?}` or `{..., pairing_code?}`.
  `webhook_url` is where THIS session's traffic (webhook batches, media
  uploads, session events, relative `media_url` fetches) goes, kept with its
  mapping; absent ⇒ `OPENBSP_URL`. One bridge can serve many consumers.
  `delivery: "pull"` posts nothing: the traffic waits in the bridge for its
  consumer to read (below), and the pairing names no `webhook_url`. Absent or
  `"push"`, it is posted. The choice is kept with the mapping.
  `history_since` (RFC 3339) asks the phone for the history from then on, the
  whole days back to it, and no message older is posted: a consumer that
  already holds the number up to some moment asks for what it is missing.
  `no_history` asks for none, and nothing of the history sync is posted, its
  contact names included. Neither ⇒ a full sync of `HISTORY_DAYS`. The phone
  hears the ask at pairing only; a session a restart brings back posts
  whatever history still comes.
  An owner pairing a number it already holds replaces that session once the
  new device is paired, as [API.md](API.md#pairing-a-number-again) says; what
  the bridge keeps for the session goes, as at a logout, and the old
  session's outbox batches still go to its own receiver. Another owner's
  pairing of the number is a session of its own, with its own linked device
  and stream, and touches nothing of the first.
- `GET /sessions/pending/{session_id}` — poll during pairing (QR codes
  rotate ~20s): `{session_id, status: pending|paired|error, qr_code?,
  pairing_code?, address?, reason?, error?}`; a failed pairing's `reason` is
  API.md's (`timeout`, `phone_invalid`, `banned`, `rejected`), WhatsApp's own
  words in `error`.
- `GET /sessions/{address}` — `{address, connected, logged_in}`, in contract
  2's shape, which carries them.
- `POST /sessions/{address}/pull`, `GET /sessions/{address}/media/{id}` — a
  pull session's stream and its media: [Pull delivery](#pull-delivery).
- `GET /contacts/{address}?q=…` — the address book's read side:
  `{contacts: [{address, extra: {name}}]}`, the entries matching `q`. A name
  matches case-insensitively on a substring and digits match the address, so
  `+54 9 261 610-4507` finds whoever wears that number. Only entries the
  ACCOUNT named are answered — the same ones `sender_saved` marks a message
  with — so somebody known to the wire by pushname alone is not in the book.
  `q` is required (422 without it) and 25 entries is the most one lookup
  answers: this is a lookup, not a dump.
- `GET /profiles/{address}/{peer}` — who a number reaches, before anyone
  writes to it: `{on_whatsapp, name?, profile?}`, `name` a business's verified
  name else the pushname the session holds. `profile` is read afresh and
  posted on the contacts feed too (below).
- `DELETE /sessions/{address}` — logout + delete device; 404 for a session
  the bridge does not hold (WhatsApp logged it out already, or it never paired).
  A logout, asked for or WhatsApp's, drops what the bridge keeps for the
  account (polls, choices, votes, profiles read) but what it still owes the
  consumer: the outbox's batches, a pull session's stream.
- The groups, on the session `{address}`; `{group}` is the group's JID, the
  `conversation_address` its messages carry. Members are canonical phone
  digits both ways. Each call answers when WhatsApp has; the group stays
  WhatsApp's, and what the consumer sees of a change afterwards is the
  group's own line about it. WhatsApp's own refusals pass through as 4xx:
  403 when the account is no admin of the group, 404 for a group it is not
  in, 406 for a subject it will not take.
  - `GET /groups/{address}` — `{groups: [{address, name?, members?, admin?,
    community?}]}`, every group the account is in, by name, as WhatsApp holds
    them now: what a consumer offers to choose among. `members`, `admin` and
    `community` are what the group's messages carry as
    `conversation_members`, `conversation_admin` and
    `conversation_community`. A community itself is no chat and is left out;
    its announcements group is listed. Direct chats are not: the bridge keeps
    no list of them.
  - `POST /groups/{address}` — `{name, members}` makes a group and answers
    it: `{address, name, members: [{address, name?, admin?}], not_added?}`.
    The group exists even when a seat could not be filled; `not_added`
    names each such person with WhatsApp's code (403: their settings keep
    strangers from adding them, an invite is the way in; 409: already in).
  - `GET /groups/{address}/{group}` — `{address, name, members}`, the group
    as WhatsApp holds it.
  - `PATCH /groups/{address}/{group}` — `{name}` sets the subject.
  - `DELETE /groups/{address}/{group}` — the account leaves.
  - `POST /groups/{address}/{group}/members` — `{members}` seats them; a
    seat the server would not fill fails the call (422) naming each.
  - `DELETE /groups/{address}/{group}/members` — `{members}` takes them
    out; somebody not in the group is a 404 before anything is sent.

## Pull delivery

A consumer that accepts no connections (a pod in a cluster, an agent in a
sandbox) pairs with `delivery: "pull"` and reads its session instead of being
posted to. Everything a push session posts is kept for it, in the bridge's
database beside the outbox: one stream per session, in the order it happened —
webhook batches, the media they name, profile pictures, session events.
`type: "batch"`'s `body` is what `POST /whatsapp-web-webhook` carries;
`type: "event"`'s is what `POST /whatsapp-web-management/sessions/events`
carries.

How the stream is read and acknowledged (`POST /sessions/{session}/pull`), and
how a medium's `uri` resolves (`GET /sessions/{session}/media/<id>`), is
[API.md](API.md#pull)'s Pull and Media. What is WhatsApp's own:

- A medium over 50 MB is a `media_placeholder` with the reason. A picture goes
  with the profile that carries it, so a pull session's profile carries its
  picture every time, where a push session's reuses what the receiver kept.
- An item unread past its session's window is dropped, as a push session's
  undelivered batch is, and a `gap` word in its place says so.
- Pairing, `/dispatch` and the rest are the same for either delivery; a pull
  session's `media_url` must be absolute, having no receiver to resolve a
  relative one against.

## Status / TODO (v0)

What the bridge posts, and what each consumer does with it, is in
[CONTRACT.md](CONTRACT.md).

Working end to end:

- Text messages in/out (echoes included: phone-sent messages become
  outgoing rows, bridge-sent ones dedupe on `external_id`)
- Media in/out (image, audio, video, document, sticker; a video note in is a
  video, an instant photo or video an image or a video). Inbound:
  `Download()` (fetch+decrypt) → webhook `/media` → FilePart with the
  returned `internal://` URI; on failure the message is preserved with an
  error status. Outbound: GET the signed `media_url` from the dispatcher →
  `Upload()` (encrypt+push to WhatsApp CDN) → per-kind protobuf, enforcing
  WhatsApp's per-type size caps (oversize = permanent 422). An audio whose
  bytes are Ogg Opus goes out as a voice note, with its length.
- Reactions, locations, and contact cards (vCard) in/out — same DataPart
  shapes as the Cloud API service
- Polls and votes in — DataPart kind `poll` (`question`, `options`,
  `selectable_count`, 0 = any number) and `poll_vote` (`question`, `selected`,
  `re_message_id` the poll; each replaces the voter's last, empty =
  withdrawn). A vote reads only on a poll the bridge saw since the account
  paired: its choices are hashes, matched against the options kept in
  `bridge_polls`, which also keep an option added later. A vote on a poll it
  never saw is `unsupported` `pollUpdate`, its `re_message_id` the poll
- Orders in — DataPart kind `order`, the Cloud API's shape (`catalog_id`,
  `product_items` with `product_retailer_id`, `name`, `quantity`,
  `item_price`, `currency`; `text`, the buyer's note), its items fetched with
  the order's token
- Group invitations in — DataPart kind `group_invite` (`group`, `name`,
  `code`, `expires`), the caption as its text
- A bot's choices in, and presses out — reply buttons, lists, native-flow
  buttons and template quick replies read as DataPart kind `interactive` (the
  body as its text; `form`, `header`, `footer`, `button`, `options` each with
  `id` and `title`, and `links` for URL and call buttons), kept in
  `bridge_interactive`. A text whose `re_message_id` is one of them and that
  names an option by title or id goes out as the response that form expects
  (buttons, list, native-flow or template reply); naming none of its options
  is a 422 that lists them
- A message the bridge cannot read arrives as DataPart kind `unsupported`,
  `data.type` its kind (`placeholder`, `richResponse`, …) instead of being
  dropped. Whatever wraps a message — a spoiler, a status mention, a group's
  status — is taken off, and the message reads as what it wraps. A change to
  an earlier message the bridge cannot read is `unsupported` with
  `re_message_id` that message: `edit` for an edit (as the Cloud API sends
  one), `secretEncrypted` for anything else. A message that does not decrypt
  is asked again, of the sender and of the account's phone; one that has not
  come back after a minute is `unsupported` `undecryptable` under its own id,
  which its content replaces if it comes later (`viewOnce` at once for a
  view-once medium, and `senderDrop` for a message in a group whose chat is
  restricted: linked devices never get either)
- Replies (`re_message_id` ↔ quoted message) in/out; edits and revokes in
- Delivery/read/played receipts in; read receipts + typing indicators out
  (`MarkRead`, `SendChatPresence`)
- Typing in: each chat state the session hears is a `typing` entry of the
  batch (`conversation_address`, `sender_address`, `state` composing or
  paused, `media` audio while recording, `timestamp`), and a log line.
  WhatsApp tells only an online session who is typing: a message dispatch
  carrying `engaged_until` (RFC 3339) shows the session online until the
  latest such moment, then offline again. While online, the account's phone
  stops notifying new messages
- Contact pushnames, and profiles: the first time an account meets somebody
  (their message, or its own to them) it reads their profile — `about`,
  `verified_name`, `verified_level`, `picture_id`, `picture` (the thumbnail,
  stored through `/media` with `folder=pictures`, and fetched again only when
  `picture_id` changes), `lid`, `devices` (how many), `read_at`, each
  present, empty when WhatsApp says nothing — and posts
  it on the contacts feed as `extra.profile`; again when WhatsApp says the
  picture or the about of somebody it read changed, and whenever
  `GET /profiles` asks. Reads go out 20 people every 10 seconds, so a
  pairing's history does not burst. The account's own profile, in the same
  shape, goes to management as the `profile` session event: read when the
  session connects, daily since, and when WhatsApp says its picture or about
  changed
- QR + phone-code pairing with rotation polling, logout, session-death
  (`logged_out`, `cause: "unlinked"` with WhatsApp's `reason` code when it
  gives one) notification to management, and `temporary_ban`,
  `client_outdated` (WhatsApp refuses this whatsmeow) and `replaced` (another
  connection took the session over, said two minutes later so a deploy's
  overlap is not taken for one); and link state: `disconnected` when a
  socket drops, `connected` when whatsmeow has it back — a pairing's
  `connected` carries `extra.device` (and `device_jid`, contract 1's name for
  it), a reconnect's none
- An app-state collection that fails its checksum — the account's archive,
  mute, pin and label changes stop syncing — is fetched whole again, at most
  once an hour, and syncs from there

Parity notes vs the `whatsapp` (Cloud API) service:

- Templates are a Cloud API concept with no WhatsApp Web equivalent —
  template sends fail permanently (422) with an explicit error.
- External ids are `wmw.<own>.<chat>.<sender>.<id>`: the sender segment
  encodes direction (sender == own) and the group participant, so
  reactions and quotes reconstruct the full WhatsApp MessageKey with no
  OpenBSP lookup — including quotes in groups.
- WhatsApp Status (stories) is dropped: it is no conversation.
- A channel (newsletter, `<id>@newsletter`) the account owns or administers
  is a conversation at its JID, by the role whatsmeow reads off the channel's
  metadata. Its posts are the account's own, stamped with the session's
  number and an explicit `sent` status, and carry no reactions: followers are
  anonymous. A channel the account only follows is dropped, in live
  traffic, history and the rooms feed.
- A broadcast list is a conversation at its JID, `<id>@broadcast`, live and
  in history. A message somebody sent the account through their list keeps
  the list's address, with the author as `sender_address`; the phone shows it
  in the direct chat with them, and its `muted`/`archived` are that chat's.
- A group's message carries the group's facts: `conversation_members`, how
  many are in it; `conversation_admin`, true when the account is an admin or
  super-admin there; `conversation_community`, the name of the community it
  belongs to. They are read with the group's info, kept, and read again when
  WhatsApp announces a change to the group. Edits carry them too, and a
  group's line on the rooms feed carries them as `members`, `admin` and
  `community`.
- History media is imported as metadata only (old media is frequently gone
  from WhatsApp's CDN): FileParts without a URI render as unavailable
  attachments. History rows always carry explicit final statuses — never
  `pending`, which is OpenBSP's automation gate. A message's reactions come
  with it, each its own row as live.
- A LID-only peer — one the store has no phone mapping for — is addressed as
  its full JID, `<lid>@lid`, wherever an address is canonical digits otherwise
  (conversation_address, sender_address, mentions, members, external id
  segments). Bare digits are always a phone number; a dispatch to `<lid>@lid`
  goes to the LID. Once the mapping is known the same person reads as their
  phone number, which is a different address.

Also working: group subjects → conversation names (on first sight and on
renames), history sync import (messages + pushnames, chunked; a pairing asks
for the range its consumer names, else a full sync of `HISTORY_DAYS`), LID →
phone canonicalization for contact
addresses.

What a chat says about itself rather than in it rides the batch's `rooms`
feed, a group's or a direct chat's: `{address, name}` alone for the subject a
group is first seen with, and otherwise a line, with `timestamp`, `by` who did
it (canonical digits; absent when WhatsApp itself did, and on the account's own
`view`), and `name`, the room's name now. People are `[{address, name?}]`.

- A group's change, every field WhatsApp announced: `renamed: true` with the
  new `name` and `was`, the subject before, when the bridge knew it;
  `created: true` with the founding roster `joined`; `joined`/`left`
  (`reason: "invite"` for a join by the group's link, with no `by`);
  `promoted`/`demoted`; `description` (`""` deleted); `announce` (only admins
  send), `locked` (only admins edit the info), `disappearing` (seconds, 0 off),
  `approval` (joining needs an admin), `invite_link` (the link, reset);
  `deleted`, `suspended`, `unsuspended`; `linked`/`unlinked:
  [{address, name, type}]` (`parent_group`, `sub_group`, `sibling_group`);
  `picture: "set" | "removed"`; `unknown: [tag]`, a change whatsmeow could not
  read. The account's own arrival is one too: added to a group, it alone
  joined; a group made with it in, created, `by` its creator.
- A direct chat's `disappearing` timer, by whoever set it.
- `pinned`: a message pinned for everyone in the chat (`false`, unpinned),
  `message` its external id, `until` when the pin lapses, `by` who pinned it.
- `call: {state, kind, seconds}`: a call offered to the account is one line
  when it is over, `ended` (seconds from its answer), `missed` or `rejected`;
  a group call is `started` when it is offered.
- `view`, how the account's own app shows the chat, from app state:
  `archived`, `muted` (`until`, RFC 3339, unless it is for always), `pinned`,
  `read`, `cleared`, `deleted`, `blocked` (in the contact's direct chat),
  `locked`, `favorite`, `labels: {added, removed}` (a label's name once an edit
  has named it this process lifetime, else its id), `starred` (a message the
  account bookmarked, or no longer, `message` its external id). A chat's view at linking
  comes with the history import, one line per chat that has one.

Every line carries the chat's `muted`/`archived` marks, as a message does,
except the one that archives or mutes the chat or lifts it: that line is the
news of the silence.

## Development

```bash
go build ./...   # or: docker build .
go test ./...    # TEST_POSTGRES_URL=postgres://… runs the sealing tests on Postgres too
./dist.sh        # a release's binaries and SHA256SUMS, in dist/
```

A release is a tag: pushing `v<version>` runs the tests and publishes
`dist.sh`'s files as the GitHub release of that tag, then pushes the
Dockerfile's image of that tag to GHCR. The version a build says it is
(`GET /capabilities`' `bridge`) is `bridgeVersion` in `contract.go`, the same
in a binary, an image or a `go build`: set it before tagging, and a tag that
names another version publishes nothing.

## Credits

**Supported by Turtle.** open-bsp-whatsmeow is developed with the support of
[Turtle](https://turtle.xyz), which builds the WhatsApp sensor of its Sonar
product on it.
