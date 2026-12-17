package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// History import batch size: syncs can carry thousands of messages, so they
// are flushed to the connector webhook in chunks.
const historyBatchSize = 200

// handleHistorySync imports the on-phone history WhatsApp pushes after
// pairing. Every imported row carries an explicit FINAL status (never
// status.pending): the pending default is OpenBSP's automation gate, and a
// backfill must not trigger agent replies, media preprocessing, or webhook
// fan-out for months-old messages. Media bytes are not imported (old media
// is frequently gone from the CDN) — FileParts keep their metadata but no
// URI, which the UI renders as an unavailable attachment. What is posted is
// what the pairing asked for (ask, kept with the sync: keepHistorySync): nothing
// when it asked for none, and no message older than the start it named. An
// on-demand sync is no pairing's: it answers a history request, and is posted to
// it (historyrequest.go). It stops at the first batch not written and answers its
// error: the sync is kept, and imported again.
func (m *Manager) handleHistorySync(session *Session, evt *events.HistorySync, ask HistoryAsk) error {
	if session.Address == "" {
		return nil
	}

	// the phone's answer to a history request, which the pairing's ask has no say in
	if evt.Data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND ||
		evt.Notification.GetSyncType() == waE2E.HistorySyncType_ON_DEMAND {
		return m.answerHistory(session, evt.Notification, evt.Data)
	}

	syncType := evt.Data.GetSyncType().String()
	if ask.None {
		m.log.Infof("History sync (%s) for %s: none asked, %d conversations seen and left",
			syncType, session.Address, len(evt.Data.GetConversations()))
		return m.seeHistory(session, evt.Data)
	}
	m.log.Infof("History sync (%s) for %s: %d conversations, %d pushnames",
		syncType, session.Address,
		len(evt.Data.GetConversations()), len(evt.Data.GetPushnames()))

	// PUSH_NAME syncs: contact names, each judged as the contacts feed is.
	if pushnames := evt.Data.GetPushnames(); len(pushnames) > 0 {
		batch := WebhookBatch{OrganizationAddress: session.Address, History: true}
		for _, pushname := range pushnames {
			jid, err := types.ParseJID(pushname.GetID())
			if err != nil || pushname.GetPushname() == "" {
				continue
			}
			if admitted, err := m.admitsPerson(session, jid, types.JID{}); err != nil {
				return err
			} else if !admitted {
				continue
			}
			batch.Contacts = append(batch.Contacts, WebhookContact{
				Address: canonicalUser(session, jid, types.JID{}),
				Extra:   map[string]any{"name": pushname.GetPushname()},
			})
		}
		if len(batch.Contacts) > 0 {
			if err := m.outbox.Deliver(session, batch); err != nil {
				return fmt.Errorf("post history pushnames: %w", err)
			}
		}
	}

	pending := WebhookBatch{OrganizationAddress: session.Address, History: true}
	flush := func() error {
		if len(pending.Messages) == 0 && len(pending.Rooms) == 0 {
			return nil
		}
		if err := m.outbox.Deliver(session, pending); err != nil {
			return fmt.Errorf("post history batch: %w", err)
		}
		pending = WebhookBatch{OrganizationAddress: session.Address, History: true}
		return nil
	}

	// The groups' facts ride every imported message as they ride live ones,
	// read whole once a process: a history sync names hundreds of groups.
	for _, conversation := range evt.Data.GetConversations() {
		if chat, err := types.ParseJID(conversation.GetID()); err == nil && chat.Server == types.GroupServer {
			m.readGroups(session)
			break
		}
	}

	imported, skipped := 0, 0
	stubs := historyStubs{}
	for _, conversation := range evt.Data.GetConversations() {
		chat, err := types.ParseJID(conversation.GetID())
		if err != nil || chat == types.StatusBroadcastJID {
			continue
		}
		// each conversation is judged by its chat, before a channel's role is read,
		// and seen: its record, its anchor, a refused one announced
		verdict, err := m.admit(session, historySighting(conversation, chat))
		if err != nil {
			return err
		}
		if !verdict.admits() {
			skipped += len(conversation.GetMessages())
			continue
		}
		if isChannel(chat) && !runsChannel(session, chat) {
			continue
		}

		for _, historyMsg := range conversation.GetMessages() {
			webMsg := historyMsg.GetMessage()
			stubs.note(chat, webMsg)
			if !ask.posts(time.Unix(int64(webMsg.GetMessageTimestamp()), 0)) {
				skipped++
				continue
			}
			rows, room := m.historyLine(session, conversation, chat, webMsg, false)
			if room != nil {
				pending.Rooms = append(pending.Rooms, *room)
				continue
			}
			if len(rows) == 0 {
				skipped++
				continue
			}
			pending.Messages = append(pending.Messages, rows...)
			imported++
			if len(pending.Messages) >= historyBatchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}

		// The view the chat had at linking, after its messages: the full app-state
		// sync that holds it announces nothing (rooms.go).
		address, ok := chatAddress(session, chat)
		if !ok {
			continue
		}
		if view, ok := historyView(address, conversation, time.Now()); ok {
			if chat.Server == types.GroupServer {
				view.Name = conversation.GetName()
				if facts, ok := session.cachedGroup(chat.String()); ok {
					stampRoom(session, &view, facts)
				}
			} else if chatByJID(types.MessageSource{Chat: chat}) {
				view.Name = conversation.GetName()
			} else if session.Client != nil && session.Client.Store != nil {
				view.Name, _ = contactName(session, address, "")
			}
			pending.Rooms = append(pending.Rooms, view)
		}
	}
	if err := flush(); err != nil {
		return err
	}

	m.log.Infof("History sync (%s) for %s done: %d imported, %d skipped",
		syncType, session.Address, imported, skipped)
	stubs.log(m.log, session.Address)
	return nil
}

// seeHistory is a history sync whose messages the pairing did not ask for: each
// conversation is judged and seen all the same, so the session's records hold
// the chats the pairing's history names, their anchors with them, and its
// consumer hears of those the rule refuses.
func (m *Manager) seeHistory(session *Session, data *waHistorySync.HistorySync) error {
	for _, conversation := range data.GetConversations() {
		chat, err := types.ParseJID(conversation.GetID())
		if err != nil || chat == types.StatusBroadcastJID {
			continue
		}
		if _, err := m.admit(session, historySighting(conversation, chat)); err != nil {
			return err
		}
	}
	return nil
}

// historyLine is what one message of a history conversation posts: the message
// with the reactions on it after it (rows), or a pin's room line, or nothing for
// what is no line of its own. fetch has its medium downloaded, as a live one's
// is: a history request's media are fetched, and one gone from the CDN arrives
// as a media_placeholder saying why; a pairing's are never fetched (buildContent).
func (m *Manager) historyLine(
	session *Session, conversation *waHistorySync.Conversation, chat types.JID,
	webMsg *waWeb.WebMessageInfo, fetch bool,
) (rows []WebhookMessage, room *WebhookRoom) {
	parsed, err := session.Client.ParseWebMessage(chat, webMsg)
	if err != nil {
		return nil, nil
	}
	if isChannel(chat) {
		// a channel the account runs speaks with its voice
		parsed.Info.IsFromMe = true
	}

	parsed.Message, _ = unwrap(parsed.Message)

	// Changes to other messages are already in the history's copy of them:
	// edits and revokes in their content, votes and reactions on the message
	// they land on (seedVotes, historyReactions), an added option in its poll.
	if parsed.Message.GetProtocolMessage() != nil ||
		parsed.Message.GetSecretEncryptedMessage() != nil ||
		parsed.Message.GetReactionMessage() != nil ||
		parsed.Message.GetEncReactionMessage() != nil ||
		parsed.Message.GetPollUpdateMessage() != nil ||
		parsed.Message.GetPollAddOptionMessage() != nil {
		return nil, nil
	}

	if pin := parsed.Message.GetPinInChatMessage(); pin != nil {
		if change, ok := pinChange(session, parsed, pin); ok {
			return nil, &change
		}
		return nil, nil
	}

	if saysNothing(parsed.Message) != "" {
		return nil, nil
	}

	content, mediaErr := m.buildContent(session, parsed, fetch)
	if content == nil {
		content = unsupportedPart(kindOf(parsed.Message))
	}

	senderSegment := authorSegment(session, parsed.Info)

	if content.ReMessageID == "" {
		if stanza, participant := quotedRef(parsed.Message); stanza != "" {
			content.ReMessageID = externalID(
				session.Address, chatSegment(session, parsed.Info.MessageSource),
				keySender(session, parsed.Info.MessageSource, senderSegment, false, participant), stanza,
			)
		}
	}
	content.Forwarded = isForwarded(parsed.Message)

	message := WebhookMessage{
		ExternalID: externalID(
			session.Address, chatSegment(session, parsed.Info.MessageSource),
			senderSegment, parsed.Info.ID,
		),
		ConversationAddress: conversationAddressFor(session, parsed.Info.MessageSource),
		SenderAddress:       senderAddressFor(session, parsed.Info.MessageSource),
		Content:             *content,
		Status:              historyStatus(webMsg, parsed, mediaErr),
		Timestamp:           parsed.Info.Timestamp.Format(time.RFC3339),
	}
	// The import carries names too — the contact store is already
	// synced when history arrives, and a year of rows that name
	// nobody is a year the consumer can only search by number.
	if parsed.Info.IsFromMe {
		message.SenderName = ownName(session)
	} else {
		message.SenderName, message.SenderSaved = contactName(session, message.SenderAddress, parsed.Info.PushName)
	}
	switch {
	case chatByJID(parsed.Info.MessageSource):
		message.ConversationName = conversation.GetName()
		if chat.Server == types.GroupServer {
			if facts, ok := session.cachedGroup(chat.String()); ok {
				stampGroup(session, &message, facts)
			}
			if message.ConversationName == "" {
				message.ConversationName = session.groupName(chat.String())
			}
		} else if isChannel(chat) {
			message.ConversationBroadcast = true
			if message.ConversationName == "" {
				message.ConversationName = session.channelName(chat.String())
			}
		}
	default:
		message.ConversationName, _ = contactName(session, message.ConversationAddress, "")
	}

	if poll := m.rememberPoll(message.ExternalID, content); poll != nil {
		m.seedVotes(session, parsed.Info.MessageSource, message.ExternalID, poll, webMsg.GetPollUpdates())
	}

	meetAuthor(m, session, parsed.Info)
	return append([]WebhookMessage{message}, historyReactions(session, parsed, webMsg, message)...), nil
}

// conversationAlt is the other JID a history conversation names its direct chat
// by: its number beside a LID, its LID beside a number.
func conversationAlt(conversation *waHistorySync.Conversation, chat types.JID) types.JID {
	var other string
	switch chat.Server {
	case types.HiddenUserServer:
		other = conversation.GetPnJID()
	case types.DefaultUserServer:
		other = conversation.GetLidJID()
	}
	if other == "" {
		return types.JID{}
	}
	jid, err := types.ParseJID(other)
	if err != nil {
		return types.JID{}
	}
	return jid
}

// STUB_SAMPLES is how many of one kind of system line the import log shows.
const STUB_SAMPLES = 3

// historyStubs tallies the system lines a history sync carries — a member added,
// a subject changed, a missed call, a security code or a number changed — which
// WhatsApp sends as a stub type and a list of parameters, documented nowhere.
// The bridge posts none of them yet; the log shows each kind it met, how often,
// and a few of its parameters, so the mapping can be written against real ones.
type historyStubs map[waWeb.WebMessageInfo_StubType]*stubTally

type stubTally struct {
	count   int
	samples []string
}

func (h historyStubs) note(chat types.JID, webMsg *waWeb.WebMessageInfo) {
	stub := webMsg.GetMessageStubType()
	if stub == waWeb.WebMessageInfo_UNKNOWN {
		return
	}
	tally := h[stub]
	if tally == nil {
		tally = &stubTally{}
		h[stub] = tally
	}
	tally.count++
	if len(tally.samples) < STUB_SAMPLES {
		tally.samples = append(tally.samples, fmt.Sprintf("%s %q", chat.Server, webMsg.GetMessageStubParameters()))
	}
}

func (h historyStubs) log(log waLog.Logger, address string) {
	for stub, tally := range h {
		log.Infof("History stub %s for %s: %d, e.g. %s",
			stub, address, tally.count, strings.Join(tally.samples, "; "))
	}
}

// historyReactions are the reactions the import carries on a message, each the row
// a live one is: its own id from its own key, read in the account's frame, as
// votes are (seedVotes), and target the message they land on.
func historyReactions(
	session *Session, parsed *events.Message, webMsg *waWeb.WebMessageInfo, target WebhookMessage,
) []WebhookMessage {
	source := parsed.Info.MessageSource
	var rows []WebhookMessage
	for _, reaction := range webMsg.GetReactions() {
		emoji := reaction.GetText()
		key := reaction.GetKey()
		if emoji == "" || key.GetID() == "" {
			continue
		}
		var reactor string
		switch {
		case key.GetFromMe():
			reactor = session.Address
		case key.GetParticipant() != "":
			jid, err := types.ParseJID(key.GetParticipant())
			if err != nil {
				continue
			}
			reactor = canonicalUser(session, jid, types.JID{})
		case !source.IsGroup:
			reactor = chatSegment(session, source)
		default:
			continue
		}
		data, err := json.Marshal(map[string]any{"action": "added", "name": emoji, "unicode": emoji})
		if err != nil {
			continue
		}
		at := parsed.Info.Timestamp
		if sent := reaction.GetSenderTimestampMS(); sent > 0 {
			at = time.UnixMilli(sent)
		}
		timestamp := at.UTC().Format(time.RFC3339)
		row := WebhookMessage{
			ExternalID:          externalID(session.Address, chatSegment(session, source), reactor, key.GetID()),
			ConversationAddress: target.ConversationAddress,
			SenderAddress:       reactor,
			ConversationName:    target.ConversationName,
			Content: MessageContent{
				Version: "1", Type: "data", Kind: "reaction", Data: data,
				ReMessageID: target.ExternalID,
			},
			Status:                map[string]any{"read": timestamp},
			Timestamp:             timestamp,
			ConversationMembers:   target.ConversationMembers,
			ConversationAdmin:     target.ConversationAdmin,
			ConversationCommunity: target.ConversationCommunity,
		}
		if key.GetFromMe() {
			row.Status = map[string]any{"sent": timestamp}
			row.SenderName = ownName(session)
		} else if session.Client != nil && session.Client.Store != nil {
			row.SenderName, row.SenderSaved = contactName(session, reactor, "")
		}
		rows = append(rows, row)
	}
	return rows
}

// historyStatus maps a history message to its explicit final status.
// Incoming history is stamped read (it predates the pairing); outgoing
// follows the ack recorded by the phone. A mediaErr rides along so a
// placeholder row says why it holds no file.
func historyStatus(
	webMsg *waWeb.WebMessageInfo, parsed *events.Message, mediaErr error,
) map[string]any {
	status := deliveryStatus(webMsg, parsed)
	if mediaErr != nil {
		status["errors"] = []string{mediaErr.Error()}
	}
	return status
}

func deliveryStatus(
	webMsg *waWeb.WebMessageInfo, parsed *events.Message,
) map[string]any {
	timestamp := parsed.Info.Timestamp.Format(time.RFC3339)

	if !parsed.Info.IsFromMe {
		return map[string]any{"read": timestamp}
	}

	switch webMsg.GetStatus() {
	case waWeb.WebMessageInfo_READ, waWeb.WebMessageInfo_PLAYED:
		return map[string]any{"read": timestamp}
	case waWeb.WebMessageInfo_DELIVERY_ACK:
		return map[string]any{"delivered": timestamp}
	default:
		return map[string]any{"sent": timestamp}
	}
}
