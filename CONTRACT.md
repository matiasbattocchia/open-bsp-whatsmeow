# Contract

What the bridge posts to its consumers, and what each consumer does with it.
Two consumers read it: OpenBSP (`generic-webhook` and `whatsapp-web-management`
in open-bsp-api) and liquen (`src/connect/whatsapp/ingest.ts`). What the bridge
takes from them (`/dispatch`, `/sessions`, `/groups`, `/contacts`) is in the
README's HTTP API.

The tables below are the reference. A change to what the bridge posts, or to
what a consumer does with it, changes its row in the same commit. A cell marked
**gap** breaks one of the rules below; [PLAN.md](PLAN.md) says how each one
closes, by the item in parentheses.

## The wire

- `POST /whatsapp-web-webhook`: a batch of `messages`, `statuses`, `contacts`,
  `rooms`, `edits`, `revokes` and `typing`; `history` marks the pairing's
  import. Delivered through the outbox, oldest first per session.
- `POST /whatsapp-web-webhook/media`: a medium's bytes, posted before the batch
  that names them; answers the `uri` its file part carries.
- `POST /whatsapp-web-management/sessions/events`: a session's lifecycle word,
  posted directly.

## Two kinds: content and room lines

**Content** is something someone says in the chat. It has an author, its own
WhatsApp id and a time, and it can be quoted, reacted to, edited and deleted. It
is a message (`messages`), or an action on one (`edits`, `revokes`,
`statuses`).

**A room line** is a change to the chat itself: who is in it, its name, its
settings, a call, a pin, how the account's own app shows it. It may say who made
it (`by`), but nobody wrote it. Room lines ride `rooms`.

The meaning decides the kind, not the way it arrives: a pin and a direct chat's
disappearing timer arrive as messages and are room lines; a group invite is
content. What the bridge cannot read has no known meaning, so there the way it
arrives decides: an unread message field is content (`unsupported`), an unread
group notification is a room line (`unknown`).

The kind matters downstream: content from somebody else can wake an agent or
arm automation, while a room line informs and wakes nobody.

## The bridge: sends or drops

- **Sends** includes what the bridge cannot read: it sends its name,
  `unsupported` with a `type` for content, `unknown` with a tag for a room line.
  Nothing it receives passes unnamed.
- **Drops** only for one of two reasons, named in the row: **no content** (a
  sender key, an album's announcement) or **not a conversation** (Status, a
  channel the account only follows). Every drop is logged.

## A consumer: used, ignored or stored

- **Stored**: kept as a row, a message or an event.
- **Used**: not kept as a row of its own, but applied to state: a
  conversation's name, a contact's name, a connection's state, another row's
  status.
- **Ignored**: neither. Ignoring is deliberate and listed here. An item or word
  the consumer does not know is ignored too: answered 2xx and logged, never
  refused with a 4xx and never failing the batch around it.
- **No partial**: every field of a stored or used item is stored, used, or
  listed as ignored. None is lost on the way.

## Messages (content)

| Item | Bridge | OpenBSP | liquen |
|---|---|---|---|
| Text (`conversation`, `extendedTextMessage`; a press on a bot's button reads as its option) | sends `text` | stored | stored |
| Image, audio, video, document, sticker | sends `file`, bytes through `/media` | stored | stored |
| A medium whose bytes did not land (failed download or upload; every medium in history) | sends `media_placeholder`, the reason in `status` | stored | stored |
| Reaction (`reactionMessage`, `encReactionMessage`) | sends `reaction`, `re_message_id` its target | stored | stored |
| Location | sends `location` | stored | stored |
| Contact cards | sends `contacts` | stored | stored |
| Poll (V1–V3, V5, V6) | sends `poll` | stored | stored |
| Vote on a poll the bridge saw | sends `poll_vote` with the tally | stored | stored |
| A bot's buttons or list | sends `interactive` | stored | stored |
| Post in a channel the account runs | sends, as the account's own | stored | stored |
| Message through a broadcast list | sends, at the list's address | stored | stored, in the direct chat with its author |
| Status (`status@broadcast`) | drops: not a conversation | – | – |
| Post in a channel the account only follows | drops: not a conversation | – | – |
| Sender key distribution, alone | drops: no content | – | – |
| Album announcement (`albumMessage`) | drops: no content | – | – |
| Protocol messages other than edit, revoke and timer (key shares, sync notices) | drops: no content | – | – |
| Any other message field | sends `unsupported` `{fields}`, **gap**: names fields, not the kind (B1) | stored | stored |
| … `pinInChatMessage` | as above, **gap**: a room line (B4) | | |
| … `keepInChatMessage`, `messageHistoryNotice`, `messageHistoryBundle` | as above, **gap**: no content (B3) | | |
| … `groupStatusMessageV2`, `groupStatusMentionMessage`, `associatedChildMessage`, `botForwardedMessage` | as above, **gap**: wrappers (B2) | | |
| … `ptvMessage` | as above, **gap**: a video (B2) | | |
| … `orderMessage` | as above, **gap**: an `order` (B2) | | |
| … `groupInviteMessage` | as above, **gap**: a `group_invite` (B2) | | |
| A message that does not decrypt (`UndecryptableMessage`) | **gap**: not taken (B6) | – | – |
| Vote on a poll the bridge never saw | drops, **gap**: unreadable is no reason (B9) | – | – |
| History: a message the bridge cannot read | drops, **gap**: live sends `unsupported` (B1) | – | – |
| History: edits and revokes | drops: no content, the copy is already edited or deleted | – | – |
| History: votes | used: seed the tally a later vote reports | – | – |
| History: reactions | drops, **gap**: `WebMessageInfo.Reactions` unread (B9) | – | – |

## Message fields

The bridge sends each field when it knows it.

| Field | OpenBSP | liquen |
|---|---|---|
| `sender_name` | used: `contacts_addresses.extra.name` | stored on the line's sender |
| `sender_saved` | ignored | stored (`SENDER_SAVED`) |
| `conversation_name` | used: `conversations.name` | used (name cache), stored on the conversation |
| `conversation_members`, `conversation_admin`, `conversation_community` | ignored | stored, the conversation's facts |
| `muted`, `archived` | used: `conversations.extra` | stored, the line's marks |
| `status`: absent live, explicit on echoes and history | stored: absence arms automation | stored |
| `content.mentions` | stored | stored (`payload.mentions`), tokens named |
| `content.forwarded` | stored | stored (`payload.action: forward`) |
| `content.re_message_id` | stored | stored (`payload.ref_external_id`) |
| Batch `history` | ignored: the explicit `status` keeps history inert | used: lines marked backfill; a self-only number's history lands nothing |

## Actions on messages (content)

| Item | Bridge | OpenBSP | liquen |
|---|---|---|---|
| Edit (`MESSAGE_EDIT`, plain or secret-encrypted) | sends `edits` | used: the original's `content.text` and `status.edited`, a row of its own when the original never arrived; `external_id`, marks and facts ignored; **gap**: `mentions` lost (O4) | stored, its own line |
| Edit whose new content has no text | drops, **gap** (B9) | – | – |
| Revoke | sends `revokes` | used: the original's `status.deleted`; `external_id`, chat and sender ignored | stored, its own line |
| Receipt: delivered, read, read-self | sends `statuses` | used: merged into the row's `status` | used: merged into the line's status |
| Receipt: played and the rest | drops, **gap** (B9) | – | – |
| Secret-encrypted edit of an event or a poll, a poll's added option, a scheduled message | drops, **gap** (B9) | – | – |

## Room lines

The bridge sends every field below on `rooms`.

| Field | From | OpenBSP | liquen |
|---|---|---|---|
| `name` alone: a group's subject first seen | `GroupInfo`, history | ignored, **gap**: read as `groups` until 2026-11-11 (O1) | used: name cache, the conversation's name |
| `renamed`, `was` | `GroupInfo` | ignored, **gap** (O1) | stored |
| `created`, `joined`, `left`, `promoted`, `demoted`, `by`, `reason` | `GroupInfo`, `JoinedGroup` | ignored | stored |
| `description`, `announce`, `locked`, `disappearing`, `approval` | `GroupInfo`; a direct chat's timer from its protocol message | ignored | stored (`settings`) |
| `invite_link` | `GroupInfo` | ignored | **gap**: stored as `"reset"`, the link lost (L4) |
| `deleted`, `suspended`, `unsuspended` | `GroupInfo` | ignored | stored (`state`) |
| `linked`, `unlinked` | `GroupInfo` | ignored | stored |
| `picture` | `Picture` | ignored | stored |
| `unknown` | `GroupInfo`'s unread changes, by tag | ignored | stored (`changed`) |
| `call` | `CallOffer`, `CallAccept`, `CallTerminate`, `CallReject`, `CallOfferNotice` | ignored | stored |
| `view.archived`, `view.muted`, `view.until` | `Archive`, `Mute`; history | ignored, **gap** (O1) | stored |
| `view.pinned`, `read`, `cleared`, `deleted`, `blocked`, `locked`, `favorite`, `labels` | `Pin`, `MarkChatAsRead`, `ClearChat`, `DeleteChat`, `Blocklist`, `AppState` (lock, favorites), `LabelAssociationChat` | ignored | stored |
| `muted`, `archived`: the chat's marks on any other line | | ignored, **gap** (O1) | stored, the line's marks |
| `members`, `admin`, `community` | the group's cached facts | ignored | stored with a change; **gap** on a line with none (L5) |
| `timestamp` | | ignored | the line's time |
| A pinned message | `pinInChatMessage` | **gap**: sent as content (B4) | |

What the bridge takes from these events and does not send:

| Item | Bridge |
|---|---|
| A label's name (`LabelEdit`) | used: names `labels` on later lines |
| The first favorites list a process sees | drops: no content, it is the baseline |
| A blocklist change that does not say how | drops: no content |
| The full app-state sync at pairing | drops: no content; the history import posts one `view` line per chat instead |

## Other feeds

| Item | Bridge | OpenBSP | liquen |
|---|---|---|---|
| `contacts`: a pushname heard live or in history | sends | used: `contacts_addresses.extra` | used: name cache; the account's own name onto its connection |
| `typing` (`ChatPresence`) | sends | ignored | used: `status.typing` on the chat's newest lines |
| Media bytes | sends to `/media` | stored | stored |

## Session events

| Word | Bridge | OpenBSP | liquen |
|---|---|---|---|
| `connected` on pairing | sends | used: the account connected | used: `connected` |
| `connected` on a reconnect | sends with `LINK_EVENTS` | used: the same upsert | used: `connected` |
| `disconnected` | sends with `LINK_EVENTS` | **gap**: refused with a 400 (O2) | used: `unavailable` |
| `logged_out` | sends | used: disconnected, with an issue | used: `signed_out` |
| `temporary_ban` | sends | used: disconnected, with an issue | used: `suspended` |
| `replaced` (`StreamReplaced`) | **gap**: not sent (B6) | – | – |
| `client_outdated` (`ClientOutdated`) | **gap**: not sent (B6) | – | – |
| A word the consumer does not know | | **gap**: refused with a 400 (O2) | **gap**: refused with a 400 (L2) |

## whatsmeow events the bridge does not take

| Event | What it is | |
|---|---|---|
| `UndecryptableMessage` | a message that did not decrypt | **gap** (B6) |
| `StreamReplaced`, `ClientOutdated` | the session taken over; whatsmeow too old for WhatsApp | **gap** (B6) |
| `AppStateSyncError` | a collection failed its checksum; no wire item, the bridge recovers | **gap** (B5) |
| `MediaRetry` | a sender's phone uploaded an expired medium again | later (B7) |
| `PushName`, `BusinessName`, `UserAbout` | names and about text; pushnames already ride messages | later (B7) |
| `Presence` | online and last seen; needs a subscription per contact | open |
| `Star`, `DeleteForMe` | the account's own view of a message | open |
| `IdentityChange` | a contact's keys changed | open |
| Pairing, QR, keep-alive, offline sync | the bridge's own work | no wire item |
