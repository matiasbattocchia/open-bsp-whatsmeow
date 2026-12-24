# Contract

What the bridge posts to its consumers, and what each consumer does with it.
Two consumers read it: OpenBSP (`generic-webhook` and `whatsapp-web-management`
in open-bsp-api) and liquen (`src/connect/whatsapp/ingest.ts`). What the bridge
takes from them (`/dispatch`, `/sessions`, the reads) is [API.md](API.md),
bridge contract 2, and what is WhatsApp's own in it the README's HTTP API.

The tables below are the reference. A change to what the bridge posts, or to
what a consumer does with it, changes its row in the same commit. A cell marked
**gap** breaks one of the rules below.

## The wire

- `POST /whatsapp-web-webhook`: a batch of `messages`, `statuses`, `contacts`,
  `rooms`, `edits`, `revokes`, `typing` and `chat_seen`; `history` marks the
  pairing's import. Delivered through the outbox, oldest first per session.
- `POST /whatsapp-web-webhook/media`: a medium's bytes, posted before the batch
  that names them; answers the `uri` its file part carries. A profile picture
  goes with `folder=pictures`: a message holds a medium, a profile its picture,
  and the receiver keeps each while its holder does.
- `POST /whatsapp-web-management/sessions/events`: a session's lifecycle word,
  posted directly; `gap` and `history_done` go through the outbox, in their
  place among the batches.

That is push, how the wire travels to a consumer that takes connections. The
other way is pull: a session paired with `delivery: "pull"` posts nothing, and
the same three wait in the bridge as one stream, in the order they happened,
the lifecycle words among the batches, until its consumer reads them
(`POST /sessions/{session}/pull`, API.md's Pull). An item is a batch or a
lifecycle word, its body what push would have posted; a medium's `uri` is a URL
the consumer fetches from the bridge with its bearer, there until the item
naming it is read. Everything below holds the same either way.

Every batch carries `session`, the session it is of as `<address>@<owner>`,
and every word `session` and `owner` beside `organization_id` and `address`:
two owners may pair one number, each a session of its own (API.md). OpenBSP
and liquen pass over both.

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
- **Drops** only for one of three reasons, named in the row: **no content** (a
  sender key, an album's announcement), **not a conversation** (Status, a
  channel the account only follows), or **refused**: the session's rule
  refuses the item's chat (API.md, The filter), which then yields nothing but
  its `chat_seen`. Every drop but a refusal is logged.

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
| Image, audio, video, video note (`ptvMessage`, a video), an instant photo or video (`instantImageMessage`, `instantVideoMessage`), document, sticker | sends `file`, bytes through `/media` | stored | stored |
| A medium whose bytes did not land (failed download or upload, one gone from the CDN, one too large; every medium in a pairing's history) | sends `media_placeholder`, the reason in `status` | stored | stored |
| Reaction (`reactionMessage`, `encReactionMessage`) | sends `reaction`, `re_message_id` its target | stored | stored |
| Location | sends `location` | stored | stored |
| Contact cards | sends `contacts` | stored | stored |
| Poll (V1–V3, V5, V6) | sends `poll` | stored | stored |
| Vote on a poll the bridge saw | sends `poll_vote` with the tally | stored | stored |
| Vote on a poll the bridge never saw | sends `unsupported` `pollUpdate`, `re_message_id` the poll | stored | stored |
| Option added to a poll (`pollAddOptionMessage`, plain or secret-encrypted) | used: kept on the poll; the next vote's tally lists it | – | – |
| Order (`orderMessage`) | sends `order`, its items fetched with the order's token; `unsupported` `order` when they cannot be | stored | stored |
| Group invitation (`groupInviteMessage`) | sends `group_invite`, the caption as text | stored | stored |
| A bot's buttons or list | sends `interactive` | stored | stored |
| A wrapped message (`spoilerMessage`, `groupStatusMessageV2`, `groupStatusMentionMessage`, `botForwardedMessage`, any `FutureProofMessage` it is all of) | sends what it wraps | as that | as that |
| Pin (`pinInChatMessage`) | sends a room line (below) | – | – |
| Post in a channel the account runs | sends, as the account's own | stored | stored |
| Message through a broadcast list | sends, at the list's address | stored | stored, in the direct chat with its author |
| Status (`status@broadcast`) | drops: not a conversation | – | – |
| A reply to a status, in the direct chat | sends it, **gap**: `re_message_id` names a status never posted, and the status it answers (in the quote's `contextInfo`) is lost | stored | stored |
| Post in a channel the account only follows | drops: not a conversation | – | – |
| Sender key distribution, alone; an empty envelope | drops: no content | – | – |
| Album announcement (`albumMessage`) | drops: no content, its photos are the messages | – | – |
| `keepInChatMessage`, `messageHistoryNotice`, `messageHistoryBundle` | drops: no content | – | – |
| A copy of a message already posted (HD upload, motion photo's video), a piece of another (`eventCoverImage`, `pollCreationOptionImageMessage`) | drops: no content of its own | – | – |
| Protocol messages other than edit, revoke and timer (key shares, sync notices) | drops: no content | – | – |
| Any other message field | sends `unsupported`, `type` its kind (`placeholder`, `richResponse`, …) | stored | stored |
| A message that does not decrypt (`UndecryptableMessage`) | asked again of the sender and the phone; after a minute sends `unsupported` `undecryptable` under its id, which its content replaces (`data: null`) if it comes | stored | stored |
| … a view-once medium, never sent to linked devices | sends `unsupported` `viewOnce` at once | stored | stored |
| … a message in a group whose chat is restricted (`sender_drop`), never sent to linked devices | sends `unsupported` `senderDrop` at once | stored | stored |
| … a failure WhatsApp's apps hide (`DecryptFailHide`) | drops: no content of its own | – | – |
| A line in any chat but its own, on a number liquen keeps to its chat with itself | sends | as above | ignored, before it is read; its history wholly |
| History: everything above | as live, but no medium's bytes in a pairing's history; a history request's are fetched | | |
| History: edits, revokes, votes, reactions, added options, sent on their own | drops: no content, the history's copy of their message already holds them | – | – |
| History: the reactions a message carries (`WebMessageInfo.Reactions`) | sends each as a `reaction` row, as live | stored | stored |
| History: the votes a poll carries | used: seed the tally a later vote reports | – | – |
| History: system lines (`WebMessageInfo` stubs: joins, renames, number and security-code changes) | drops, **gap**: read as an empty envelope; each kind logged with a few of its parameters, for the mapping to come | – | – |

## Message fields

The bridge sends each field when it knows it.

| Field | OpenBSP | liquen |
|---|---|---|
| `sender_name` | used: `contacts_addresses.extra.name` | stored on the line's sender |
| `sender_saved` | ignored | stored (`SENDER_SAVED`) |
| `conversation_name` | used: `conversations.name` | used (name cache), stored on the conversation |
| `conversation_members`, `conversation_admin`, `conversation_community`, `conversation_broadcast` (a channel's post) | ignored | stored, the conversation's facts |
| `muted`, `archived` | used: `conversations.extra` | stored, the line's marks |
| `status`: absent live, explicit on echoes and history | stored: absence arms automation | stored |
| `content.mentions` | stored | stored (`payload.mentions`), tokens named |
| `content.forwarded` | stored | stored (`payload.action: forward`) |
| `content.re_message_id` | stored | stored (`payload.ref_external_id`) |
| Batch `history` | ignored: the explicit `status` keeps history inert | used: lines marked backfill; a self-only number's history lands nothing |
| Batch `session`, the session it is of, `<address>@<owner>` | ignored: an unknown field | ignored: an unknown field |
| Batch `request`: the history request a history batch answers (API.md, History) | ignored: an unknown field; the batch is history like any other | ignored: an unknown field; its lines are backfill like any history's |

## Actions on messages (content)

| Item | Bridge | OpenBSP | liquen |
|---|---|---|---|
| Edit (`MESSAGE_EDIT`, plain or secret-encrypted) | sends `edits` | used: the original's `content.text`, `content.mentions` and `status.edited`; before the original, the row the original lands on, keeping the edited text; `external_id`, marks and facts ignored | stored, its own line |
| Edit the bridge cannot read: new content with no text, or a secret it cannot open | sends `unsupported` `edit` under its own id, `re_message_id` the original, as the Cloud API does | stored | stored |
| Secret-encrypted edit of an event or a poll | sends `unsupported` `edit`, `re_message_id` the original | stored | stored |
| Any other secret-encrypted change (a scheduled message, …) | sends `unsupported` `secretEncrypted`, `re_message_id` the original | stored | stored |
| Revoke | sends `revokes` | used: the original's `status.deleted`; before the original, an empty row in its chat the original lands on, which stays deleted; `external_id` ignored | stored, its own line |
| Receipt: delivered, read, read-self | sends `statuses` | used: merged into the row's `status` | used: merged into the line's status |
| Receipt: played, played-self (a voice note heard, a view-once medium opened) | sends `statuses`, `played` | used: merged into the row's `status`, shown as read | used: the `played` stage past `read`, stamped `played_at` |
| Receipt: retry, sender, server-error, inactive, peer_msg, hist_sync | drops: no content, the devices' own bookkeeping | – | – |

## Room lines

The bridge sends every field below on `rooms`.

| Field | From | OpenBSP | liquen |
|---|---|---|---|
| `name`: the room's name now; alone, a group's subject first seen | `GroupInfo`, history, every line | used: `conversations.name` | used: name cache, the conversation's name |
| `renamed`, `was` | `GroupInfo` | ignored: `name` says the new one | stored |
| `created`, `joined`, `left`, `promoted`, `demoted`, `by`, `reason` | `GroupInfo`, `JoinedGroup` | ignored | stored |
| `description`, `announce`, `locked`, `disappearing`, `approval` | `GroupInfo`; a direct chat's timer from its protocol message | ignored | stored (`settings`) |
| `invite_link` | `GroupInfo` | ignored | stored: `invite_link: "reset"`, the link as `link` |
| `deleted`, `suspended`, `unsuspended` | `GroupInfo` | ignored | stored (`state`) |
| `linked`, `unlinked` | `GroupInfo` | ignored | stored |
| `picture` | `Picture` | ignored | stored |
| `unknown` | `GroupInfo`'s unread changes, by tag | ignored | stored (`changed`) |
| `call` | `CallOffer`, `CallAccept`, `CallTerminate`, `CallReject`, `CallOfferNotice` | ignored | stored |
| `view.archived`, `view.muted` | `Archive`, `Mute`; history | used: `conversations.extra` | stored |
| `view.until` | `Mute` | ignored | stored |
| `view.pinned`, `read`, `cleared`, `deleted`, `blocked`, `locked`, `favorite`, `labels` | `Pin`, `MarkChatAsRead`, `ClearChat`, `DeleteChat`, `Blocklist`, `AppState` (lock, favorites), `LabelAssociationChat` | ignored | stored |
| `view.starred`, `message`: a message the account starred, or unstarred | `Star` | ignored | stored; the line's `ref` is the message |
| `muted`, `archived`: the chat's marks on any other line | | ignored: the line that moves them is a `view`, and messages carry them | stored, the line's marks |
| `members`, `admin`, `community`; `broadcast` on a channel's line | the group's cached facts | ignored | stored with a change; ignored on a line with none, as messages carry them |
| `timestamp` | | ignored | the line's time |
| `pinned`, `message`, `until`: a message pinned for everyone, or unpinned | `pinInChatMessage` | ignored | stored: `pinned`, `until`; the line's `ref` is the message |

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
| `contacts`: a person's profile, `extra.profile` (`about`, `verified_name`, `verified_level`, `picture_id`, `picture`, `lid`, `devices`, `read_at`), read the first time the account meets them, again when WhatsApp says their picture or about changed (`Picture`, `UserAbout`) if the account read them before, and whenever `GET /profiles` asks | sends, the picture's thumbnail through `/media` | used: `contacts_addresses.extra.profile`, the picture in storage | ignored: the feed is a name cache there; the picture is stored |
| `typing` (`ChatPresence`) | sends | ignored | used: `status.typing` on the chat's newest lines |
| `chat_seen`: a chat the session's rule refuses, content-free (`address`, `kind`, `name`, `members`, `last_activity`, `ignored`, `reason`), on first sight, on a rename and daily while it has traffic, a chat on `ignore` on first sight and a rename only (API.md, Seen chats) | sends, only under a rule: with none nothing is refused | ignored: an unknown feed | ignored: an unknown feed |
| Media bytes | sends to `/media`; a profile picture with `folder=pictures` | stored, a picture with the pictures | stored |

## Session events

| Word | Bridge | OpenBSP | liquen |
|---|---|---|---|
| `connected` on pairing, also of a number its owner held, whose old session it replaces; `extra.device` and `device_jid` name the device linked | sends | used: the account connected; `device` ignored | used: `connected`; `device` ignored |
| `connected` on a reconnect (no `device_jid`) | sends | used: lifts a `replaced` or `outdated` issue, nothing else, and not while another organization has the number connected | used: `connected` |
| `disconnected` | sends | ignored: whatsmeow reconnects by itself | used: `unavailable` |
| `disconnected` with `cause: "keys_unavailable"`, once, for a session whose keys do not open (locked, API.md, Sealing) | sends | ignored, as any `disconnected` | used: `unavailable`; `cause` ignored |
| `logged_out`: `cause: "unlinked"` when the phone or WhatsApp unlinked the device, with WhatsApp's `reason` code when it gives one; `cause: "replaced"` to the consumer of a session its owner paired again to deliver elsewhere, before that pairing's `connected` | sends | used: disconnected, with an issue; `cause` ignored | used: `signed_out`; `cause` ignored |
| `temporary_ban` | sends | used: disconnected, with an issue | used: `suspended` |
| `replaced` (`StreamReplaced`), two minutes later, unless the process ended or reconnected | sends | used: disconnected, with the issue `replaced` | used: `unavailable` |
| `client_outdated` (`ClientOutdated`), once a process | sends | used: disconnected, with the issue `outdated` | used: `failing` |
| `profile`: the account's own, `extra.profile` in a person's profile's shape, read when the session connects, daily since, and when WhatsApp says its picture or about changed (`Picture`, `UserAbout`) | sends, the picture's thumbnail through `/media` | used: `organizations_addresses.extra.profile`, the picture in storage | ignored |
| `gap`: items lost, `extra` `cause` (`window`, `intake`), `from`, `to`, `count`, `chats` (API.md, Gaps), in its place among the batches, through the outbox for push | sends | ignored: an unknown word | ignored: an unknown word |
| `history_done`: a history request ended, `extra` `request`, `chat`, `messages`, `reason` (API.md, History), after the request's batches | sends | ignored: an unknown word | ignored: an unknown word |
| `session` and `owner` on every word | sends | ignored: unknown fields; `organization_id` and `address` name the session | ignored: unknown fields |
| A word the consumer does not know | | ignored | ignored |

## whatsmeow events the bridge takes with nothing to post

| Event | What the bridge does |
|---|---|
| `AppStateSyncError` | fetches the collection whole, at most once an hour; the snapshot posts no line |
| `LabelEdit` | keeps the label's name for later `labels` |
| `NewsletterJoin`, `NewsletterLeave` | keeps which channels the account runs |
| `OfflineSyncPreview`, `OfflineSyncCompleted` | holds the offline queue and posts it as one batch |

## whatsmeow events the bridge does not take

| Event | What it is | |
|---|---|---|
| `MediaRetry` | a sender's phone uploaded an expired medium again; asked with `SendMediaRetryReceipt` | **gap**: an expired medium stays a placeholder |
| `PushName`, `BusinessName` | a name that changed, seen on a message | **gap**: the change is not posted; the new name rides the message |
| `UserStatusMute` | the account muted a contact's statuses | none: Status is no conversation |
| `Presence` | online and last seen; needs a subscription per contact | **gap** |
| `DeleteForMe` | the account deleted a message from its own devices only | **gap** |
| `IdentityChange` | a contact's security code changed: a reinstall or a new phone, same number | **gap** |
| Pairing, QR, keep-alive | the bridge's own work | no wire item |
