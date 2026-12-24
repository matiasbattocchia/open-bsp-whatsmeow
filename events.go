package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// handle translates whatsmeow's typed events into connector-webhook batches. The
// bridge deliberately posts EVERYTHING, including its own sends echoed back
// (IsFromMe): the webhook upserts on external_id, so bridge-sent messages dedupe
// against the row the dispatcher committed, and phone-sent messages land as
// outgoing rows — the smb_message_echoes equivalent. It answers the error of the
// write that failed, nil once every one it made is durable: a message is reported
// handled only then (handleEvent, intake.go).
func (m *Manager) handle(session *Session, evt any) error {
	if session.retired.Load() {
		return nil // its number was paired again: the new session speaks for the account
	}
	if session.locked.Load() {
		return nil // nothing it hears without its keys is the account's word, a logout least of all
	}
	switch v := evt.(type) {
	case *events.PairSuccess:
		if session.Address == "" {
			m.completePairing(session, v.ID)
		}

	case *events.Connected:
		if session.Address != "" {
			// first, so that what is judged from here on waits for the sizes of the
			// account's groups, read whole now (groups.go)
			m.watchGroups(session)
			m.postLinkState(session, "connected")
			session.online.reassert(time.Now())
		} else if session.Client.Store.ID != nil {
			m.completePairing(session, *session.Client.Store.ID)
			m.watchGroups(session)
		}
		if session.Address != "" {
			m.watchOwnProfile(session)
			m.importHistory(session)
		}

	case *events.Disconnected:
		// Fires only on an unexpected drop — whatsmeow reconnects by itself
		// and a logout expects its own disconnect, so a paired session's
		// `disconnected` is always answered by a `connected`.
		if session.Address != "" {
			m.postLinkState(session, "disconnected")
			return nil
		}
		// A pairing socket that drops is DEAD, not slow: WhatsApp ends the
		// stream ~3 minutes after issuing a phone code, and the code dies with
		// it. Fail the pending session now — otherwise the poll keeps
		// answering "pending" until the 10-minute TTL, promising a code the
		// server has already forgotten.
		m.failPending(session, pairTimeout, "pairing window closed — request a new code")

	case *events.StreamError:
		m.failPending(session, pairRejected, "pairing stream error: "+v.Code)

	case *events.PairError:
		m.failPending(session, pairRejected, fmt.Sprintf("pairing failed: %v", v.Error))

	case *events.LoggedOut:
		if session.Address == "" {
			// a pairing WhatsApp logs out before it paired is a pairing refused;
			// 406 is what WhatsApp's own client calls BANNED
			reason := pairRejected
			if v.Reason == events.ConnectFailureUnknownLogout {
				reason = pairBanned
			}
			m.failPending(session, reason, fmt.Sprintf("logged out: %v", v.Reason))
			return nil
		}
		// The word and what it ends are one step for a pairing of the number again:
		// it comes after both, or it replaced the session and neither is said.
		defer m.turn(session.key())()
		if session.retired.Load() {
			return nil
		}
		m.log.Warnf("Session %s logged out (reason %d)", session.Address, v.Reason)
		// what it held of a queue still draining is owed, before the word that ends it
		if err := m.flushOffline(session); err != nil {
			m.log.Errorf("Release the queue held for %s failed: %v", session.key(), err)
		}
		// the phone unlinked the device, or WhatsApp did; the code is WhatsApp's
		// when the logout came as a connect failure
		extra := map[string]any{"cause": "unlinked"}
		if v.OnConnect {
			extra["reason"] = int(v.Reason)
		}
		if err := session.receiver.PostSessionEvent(session.word("logged_out", extra)); err != nil {
			m.log.Errorf("Notify logged_out for %s failed: %v", session.Address, err)
		}
		// The phone unlinked us: whatsmeow has already deleted the device, so
		// our mapping goes with it. Nothing short of a new pairing brings this
		// session back.
		if err := m.forgetHeld(context.Background(), session); err != nil {
			m.log.Errorf("Forget %s failed: %v", session.Address, err)
		}

	case *events.TemporaryBan:
		if session.Address == "" {
			m.failPending(session, pairBanned, v.String())
			return nil
		}
		// WhatsApp barred the number for a while: nothing goes in or out until it
		// lifts, and the receiver should say so rather than call it a drop.
		m.log.Warnf("Session %s temporarily banned: %v", session.Address, v)
		extra := map[string]any{"code": int(v.Code)}
		if v.Expire > 0 {
			extra["expire"] = int(v.Expire.Seconds())
		}
		if err := session.receiver.PostSessionEvent(session.word("temporary_ban", extra)); err != nil {
			m.log.Errorf("Notify temporary_ban for %s failed: %v", session.Address, err)
		}

	case *events.ClientOutdated:
		// WhatsApp refuses this whatsmeow: no dial takes until the bridge is upgraded.
		m.failPending(session, pairRejected, "WhatsApp refuses this client: it is outdated")
		m.log.Errorf("WhatsApp refused %s: the client is outdated", session.Address)
		if session.Address != "" && session.outdated.CompareAndSwap(false, true) {
			m.postSessionEvent(session, "client_outdated", nil)
		}

	case *events.StreamReplaced:
		// Another connection took the session over, and whatsmeow leaves it to it. A
		// deploy does this too — the new container connects before the old one stops,
		// and the old one hears this after the new one said the account was up — so
		// it is said only once the process has outlived the overlap.
		m.log.Warnf("Session %s was taken over by another connection", session.Address)
		if session.Address != "" {
			time.AfterFunc(REPLACED_GRACE, func() {
				if session.Client.IsConnected() {
					return
				}
				m.postSessionEvent(session, "replaced", nil)
			})
		}

	case *events.UndecryptableMessage:
		return m.handleUndecryptable(session, v)

	case *events.AppStateSyncError:
		m.recoverAppState(session, v)

	case *events.OfflineSyncPreview:
		if v.Messages > 0 {
			m.log.Infof("Draining %d queued message(s) for %s", v.Messages, session.Address)
			session.beginDrain()
			// The queue must never strand the backlog: if the server stops mid-drain, or
			// never says it finished, what is held still has to reach the consumer.
			go m.drainDeadline(session, v.Messages)
		}

	case *events.OfflineSyncCompleted:
		return m.flushOffline(session)

	case *events.Message:
		return m.handleMessage(session, v)

	case *events.Receipt:
		return m.handleReceipt(session, v)

	case *events.ChatPresence:
		return m.handleChatPresence(session, v)

	case *events.GroupInfo:
		return m.handleGroupInfo(session, v)

	case *events.JoinedGroup:
		// the account's own arrival is a membership line, judged by mode and lists
		group := v.JID.ToNonAD()
		verdict, err := m.admit(session, sighting{chat: group, line: lineMembership, at: m.now(),
			name: v.Name, members: max(v.ParticipantCount, len(v.Participants))})
		if err != nil {
			return err
		}
		// its facts are read afresh by its next line, but its size is the event's
		session.forgetGroup(group.String())
		session.noteGroupSize(group.String(), max(v.ParticipantCount, len(v.Participants)))
		if verdict.admits() {
			return m.postRoom(session, joinedGroup(session, v))
		}

	case *events.NewsletterJoin:
		session.noteChannel(v.ID.ToNonAD().String(), &v.NewsletterMetadata)

	case *events.NewsletterLeave:
		session.forgetChannel(v.ID.ToNonAD().String())

	case *events.Picture:
		if v.JID.Server != types.GroupServer {
			return m.personChanged(session, v.JID)
		}
		if verdict, err := m.admit(session, sighting{chat: v.JID, line: lineTraffic, at: changedAt(v.Timestamp)}); err != nil || !verdict.admits() {
			return err
		}
		if change, ok := pictureChange(session, v); ok {
			return m.postRoom(session, change)
		}

	case *events.UserAbout:
		return m.personChanged(session, v.JID)

	case *events.Archive, *events.Mute, *events.Pin, *events.MarkChatAsRead,
		*events.ClearChat, *events.DeleteChat, *events.LabelAssociationChat, *events.Star:
		return m.postView(session, v)

	case *events.LabelEdit:
		session.rooms.noteLabel(v.LabelID, v.Action.GetName(), v.Action.GetDeleted())

	case *events.AppState:
		// the bare mutation, which every typed one above also arrives as: only the
		// lock and the favorites have nothing else to arrive as
		if err := m.postView(session, v); err != nil {
			return err
		}
		// the whole list is the baseline, refused chats in it too; only the lines
		// are judged, and the list is kept once they are written
		rooms, list := favoriteChanges(session, v)
		if err := m.postAdmitted(session, false, rooms...); err != nil {
			return err
		}
		session.rooms.keepFavorites(list)

	case *events.Blocklist:
		if v.Action == events.BlocklistActionModify {
			m.log.Warnf("Blocklist for %s changed without saying how — no line", session.Address)
		}
		return m.postAdmitted(session, false, blockChanges(session, v)...)

	case *events.CallOffer, *events.CallAccept, *events.CallTerminate,
		*events.CallReject, *events.CallOfferNotice:
		// a call rings and ends in different events, so each is followed whatever
		// the rule says of its chat; only its line is judged, and the call is hung
		// up once its line is written
		if change, ok := callChange(session, v); ok {
			if err := m.postAdmitted(session, true, change); err != nil {
				return err
			}
		}
		if id := callEnded(v); id != "" {
			session.rooms.hangUp(id)
		}
	}
	return nil
}

// handleGroupInfo posts a group's change as its room's line, judged by the facts
// the session held of the group when the change came: the change makes them
// forgotten, all but the group's size, which watch_only judges by. A change the
// rule refuses as the group's traffic may still say who came or went, which a
// membership line says under the rule's mode and lists alone.
func (m *Manager) handleGroupInfo(session *Session, v *events.GroupInfo) error {
	group := v.JID.ToNonAD()
	seen := sighting{chat: group, line: lineTraffic, at: changedAt(v.Timestamp)}
	if v.Name != nil {
		seen.name = v.Name.Name
	}
	verdict, err := m.admit(session, seen)
	if err != nil {
		return err
	}
	// whatever moved, the group's facts are read afresh by its next line; its size
	// is kept as last known until then
	session.forgetGroup(group.String())
	change, ok := groupChange(session, v)
	if !ok {
		return nil
	}
	if !verdict.admits() {
		if len(change.Joined) == 0 && len(change.Left) == 0 {
			return nil
		}
		seen.line = lineMembership
		if verdict, err = m.admit(session, seen); err != nil || !verdict.admits() {
			return err
		}
		change = membershipOf(change)
	}
	return m.postRoom(session, change)
}

// membershipOf is the part of a group's change that says who came in or went
// out, and who did it.
func membershipOf(change WebhookRoom) WebhookRoom {
	return WebhookRoom{
		Address:   change.Address,
		Joined:    change.Joined,
		Left:      change.Left,
		By:        change.By,
		Reason:    change.Reason,
		Timestamp: change.Timestamp,
	}
}

// postView posts the account's own view of a chat changing, when the rule admits
// the chat: judged on the chat the event names, before the line is shaped, which
// for a channel reads whether the account runs it.
func (m *Manager) postView(session *Session, evt any) error {
	chat, ok := viewChat(evt)
	if !ok {
		return nil
	}
	// the account's own view of the chat is no traffic in it
	if verdict, err := m.admit(session, sighting{chat: chat, line: lineTraffic}); err != nil || !verdict.admits() {
		return err
	}
	if change, ok := viewChange(session, evt); ok {
		return m.postRoom(session, change)
	}
	return nil
}

// postAdmitted posts each room's line whose chat the rule admits, judged by the
// line's address. traffic says the lines are the chat's traffic (a call), not the
// account's own view of it (a favorite, a block).
func (m *Manager) postAdmitted(session *Session, traffic bool, rooms ...WebhookRoom) error {
	for _, room := range rooms {
		seen := sighting{chat: addressJID(room.Address), line: lineTraffic}
		if traffic {
			seen.at, _ = time.Parse(time.RFC3339, room.Timestamp)
		}
		verdict, err := m.admit(session, seen)
		if err != nil {
			return err
		}
		if !verdict.admits() {
			continue
		}
		if err := m.postRoom(session, room); err != nil {
			return err
		}
	}
	return nil
}

// meetAuthor is the account meeting whoever it exchanged a message with: the
// author of somebody else's, the peer of its own in a direct chat.
func meetAuthor(m *Manager, session *Session, info types.MessageInfo) {
	switch {
	case !info.IsFromMe:
		m.meet(session, info.Sender, info.SenderAlt)
	case !chatByJID(info.MessageSource):
		m.meet(session, info.Chat, info.RecipientAlt)
	}
}

// REPLACED_GRACE is how long a process that lost its session to another
// connection waits before saying so: longer than a deploy keeps the old container
// beside the new one.
const REPLACED_GRACE = 2 * time.Minute

// postSessionEvent tells the receiver's management function of a session's state.
func (m *Manager) postSessionEvent(session *Session, event string, extra map[string]any) {
	if err := session.receiver.PostSessionEvent(session.word(event, extra)); err != nil {
		m.log.Errorf("Notify %s for %s failed: %v", event, session.Address, err)
	}
}

// canonicalUser resolves a JID to the canonical address used as
// contact_address: bare phone digits. LID (hidden user) JIDs are mapped back
// to the phone number via the alt JID the event carries, falling back to the
// store's LID map. A LID-only peer the store has never seen a mapping for keeps
// its server — `<lid>@lid` — because bare digits are a phone number to every
// reader, this bridge's sends included, and a LID read as one addresses a
// number that does not exist. addressJID reverses it.
func canonicalUser(session *Session, jid, alt types.JID) string {
	if jid.Server != types.HiddenUserServer {
		return jid.User
	}
	if alt.Server == types.DefaultUserServer && alt.User != "" {
		return alt.User
	}
	pn, err := session.Client.Store.LIDs.GetPNForLID(context.Background(), jid.ToNonAD())
	if err == nil && !pn.IsEmpty() {
		return pn.User
	}
	return jid.ToNonAD().String()
}

// addressJID is the JID a canonical address names: bare digits are a phone
// number, and an address that carries its server — a LID-only peer, a group —
// is parsed as written.
func addressJID(address string) types.JID {
	if strings.Contains(address, "@") {
		if jid, err := types.ParseJID(address); err == nil {
			return jid
		}
	}
	return types.NewJID(address, types.DefaultUserServer)
}

// chatByJID is whether a chat is addressed by its own JID rather than by a
// person: a group, a broadcast list and a channel. A list's message names its
// author as a participant, as a group's does; the live wire flags a list as a
// group, and the history import does not.
func chatByJID(source types.MessageSource) bool {
	switch source.Chat.Server {
	case types.GroupServer, types.BroadcastServer, types.NewsletterServer:
		return true
	}
	return source.IsGroup
}

// conversationAddressFor is the chat's address: the JID for a group, a
// broadcast list and a channel, the peer's canonical bare number for direct
// chats — the value of messages.conversation_address. senderAddressFor is the
// message author — the participant, the DM peer, or the session's own number
// when the account itself spoke (IsFromMe): we know our address, so we stamp
// it. A list's message from somebody else keeps the list's address; that it
// shows in the direct chat with its author is the consumer's to place.
func conversationAddressFor(session *Session, source types.MessageSource) string {
	if chatByJID(source) {
		return source.Chat.String()
	}
	if source.IsFromMe {
		return canonicalUser(session, source.Chat, source.RecipientAlt)
	}
	return canonicalUser(session, source.Chat, source.SenderAlt)
}

// chatSegment is the CHAT half of an external id, in the same canonical namespace as
// conversationAddressFor (bare, since ids carry users not JIDs). A LID-addressed chat
// speaks lids on the wire, and an id minted from one matches nothing the consumer stored
// from the other side: our own sends address the peer by phone number, so a reply-to, a
// reaction and a receipt all came back naming a chat that did not exist here (live,
// 2026-08-18 — the quoted approval that answered nothing).
func chatSegment(session *Session, source types.MessageSource) string {
	if chatByJID(source) {
		return source.Chat.User
	}
	if source.IsFromMe {
		return canonicalUser(session, source.Chat, source.RecipientAlt)
	}
	return canonicalUser(session, source.Chat, source.SenderAlt)
}

func senderAddressFor(session *Session, source types.MessageSource) string {
	if source.IsFromMe {
		return session.Address
	}
	if source.IsGroup || source.Chat.Server == types.BroadcastServer {
		return canonicalUser(session, source.Sender, source.SenderAlt)
	}
	return canonicalUser(session, source.Chat, source.SenderAlt)
}

// pickName chooses what to call somebody, address book first: FullName and
// FirstName are what the ACCOUNT named this contact, PushName only what the
// contact calls itself, and BusinessName the storefront it trades under. The
// live event's own pushname (`live`) beats the stored one — same fact, fresher
// — but never the account's own naming. `saved` says the pick was the
// account's word: the consumer renders whose word a name is.
func pickName(contact types.ContactInfo, live string) (name string, saved bool) {
	for _, candidate := range []string{contact.FullName, contact.FirstName} {
		if name := strings.TrimSpace(candidate); name != "" {
			return name, true
		}
	}
	for _, candidate := range []string{live, contact.PushName, contact.BusinessName} {
		if name := strings.TrimSpace(candidate); name != "" {
			return name, false
		}
	}
	return "", false
}

// wireName is what somebody calls themselves as far as the wire knows: the
// pushname, else the storefront. What a contact is saved under when the
// consumer names nobody.
func wireName(contact types.ContactInfo) string {
	for _, candidate := range []string{contact.PushName, contact.BusinessName} {
		if name := strings.TrimSpace(candidate); name != "" {
			return name
		}
	}
	return ""
}

// ownName is what the account calls itself: the push name it set, else the
// storefront a business trades under. It is the wire's word for our own side
// and nothing more — whose hands typed it (a companion device, a consumer's
// own send) is the consumer's question, and the address already says which
// account it was.
func ownName(session *Session) string {
	if session.Client == nil || session.Client.Store == nil {
		return ""
	}
	if name := strings.TrimSpace(session.Client.Store.PushName); name != "" {
		return name
	}
	return strings.TrimSpace(session.Client.Store.BusinessName)
}

// contactName is pickName over the contact store, keyed by canonical digits.
// A miss is not an error: plenty of numbers are in no address book, and the
// consumer's fallback is the address itself.
func contactName(session *Session, user, live string) (name string, saved bool) {
	if user == "" {
		return strings.TrimSpace(live), false
	}
	contact, err := session.Client.Store.Contacts.GetContact(
		context.Background(), addressJID(user),
	)
	if err != nil {
		return strings.TrimSpace(live), false
	}
	return pickName(contact, live)
}

// marksOf reads a chat's mute/archive off the settings whatsmeow's app state
// sync keeps phone-synced. Muted is a deadline, not a flag: "8 hours" stores a
// timestamp, "always" stores the far-future sentinel, an unmute zeroes it — so
// the question is simply whether the deadline is still ahead of this message.
func marksOf(settings types.LocalChatSettings, now time.Time) (muted, archived bool) {
	if !settings.Found {
		return false, false
	}
	return settings.MutedUntil.After(now), settings.Archived
}

// chatMarks is marksOf against the session's settings store. A miss is an
// unmarked chat, never an error: most chats have no settings row at all.
func chatMarks(session *Session, chat types.JID, now time.Time) (muted, archived bool) {
	store := session.Client.Store.ChatSettings
	if store == nil {
		return false, false
	}
	settings, err := store.GetChatSettings(context.Background(), chat)
	if err != nil {
		return false, false
	}
	return marksOf(settings, now)
}

// mediaKinds maps a detected media message to the FilePart metadata OpenBSP
// expects; the bytes are fetched separately, from source.
type inboundMedia struct {
	kind    string
	mime    string
	name    string
	caption string
	size    uint64 // as its sender declares it
	source  whatsmeow.DownloadableMessage
}

func inboundMediaInfo(msg *waE2E.Message) *inboundMedia {
	switch {
	case msg.GetImageMessage() != nil:
		img := msg.GetImageMessage()
		return &inboundMedia{kind: "image", mime: img.GetMimetype(), caption: img.GetCaption(), size: img.GetFileLength(), source: img}
	case msg.GetInstantImageMessage() != nil:
		// an instant photo: a photo to every reader
		img := msg.GetInstantImageMessage()
		return &inboundMedia{kind: "image", mime: img.GetMimetype(), caption: img.GetCaption(), size: img.GetFileLength(), source: img}
	case msg.GetAudioMessage() != nil:
		aud := msg.GetAudioMessage()
		return &inboundMedia{kind: "audio", mime: aud.GetMimetype(), size: aud.GetFileLength(), source: aud}
	case msg.GetVideoMessage() != nil:
		vid := msg.GetVideoMessage()
		return &inboundMedia{kind: "video", mime: vid.GetMimetype(), caption: vid.GetCaption(), size: vid.GetFileLength(), source: vid}
	case msg.GetPtvMessage() != nil:
		// a video note, the round video recorded in the chat: a video to every reader
		ptv := msg.GetPtvMessage()
		return &inboundMedia{kind: "video", mime: ptv.GetMimetype(), caption: ptv.GetCaption(), size: ptv.GetFileLength(), source: ptv}
	case msg.GetInstantVideoMessage() != nil:
		// an instant video: a video to every reader
		vid := msg.GetInstantVideoMessage()
		return &inboundMedia{kind: "video", mime: vid.GetMimetype(), caption: vid.GetCaption(), size: vid.GetFileLength(), source: vid}
	case msg.GetDocumentMessage() != nil:
		doc := msg.GetDocumentMessage()
		return &inboundMedia{kind: "document", mime: doc.GetMimetype(), name: doc.GetFileName(), caption: doc.GetCaption(), size: doc.GetFileLength(), source: doc}
	case msg.GetStickerMessage() != nil:
		stk := msg.GetStickerMessage()
		return &inboundMedia{kind: "sticker", mime: stk.GetMimetype(), size: stk.GetFileLength(), source: stk}
	}
	return nil
}

// mentionsIn collects ContextInfo.MentionedJID — the participants an inbound
// message tags — as canonical digits, AND puts the message text in the same
// namespace: WhatsApp writes the mention inline as "@digits", which in a
// lid-addressed chat are the LID's, so the token is rewritten to the
// canonical digits the Mention carries. Namespace is the bridge's business
// end to end (outbound, encodeMentions maps back); no name resolution
// happens here — the directory side of a mention is OpenBSP's to enrich.
func mentionsIn(session *Session, msg *waE2E.Message, text string) (string, []Mention) {
	for _, ctx := range []*waE2E.ContextInfo{
		msg.GetExtendedTextMessage().GetContextInfo(),
		msg.GetImageMessage().GetContextInfo(),
		msg.GetInstantImageMessage().GetContextInfo(),
		msg.GetVideoMessage().GetContextInfo(),
		msg.GetInstantVideoMessage().GetContextInfo(),
		msg.GetDocumentMessage().GetContextInfo(),
	} {
		jids := ctx.GetMentionedJID()
		if len(jids) == 0 {
			continue
		}
		mentions := make([]Mention, 0, len(jids))
		for _, raw := range jids {
			jid, err := types.ParseJID(raw)
			if err != nil {
				continue
			}
			address := canonicalUser(session, jid, types.JID{})
			// The inline token is digits; a LID-only address has no other
			// digits to put there, so the wire's stay.
			if address != jid.User && !strings.Contains(address, "@") {
				text = strings.ReplaceAll(text, "@"+jid.User, "@"+address)
			}
			mentions = append(mentions, Mention{Address: address})
		}
		return text, mentions
	}
	return text, nil
}

// contextInfos is every ContextInfo a message can carry, one per message type;
// the type the message is carries the one that is set.
func contextInfos(msg *waE2E.Message) []*waE2E.ContextInfo {
	return []*waE2E.ContextInfo{
		msg.GetExtendedTextMessage().GetContextInfo(),
		msg.GetImageMessage().GetContextInfo(),
		msg.GetInstantImageMessage().GetContextInfo(),
		msg.GetAudioMessage().GetContextInfo(),
		msg.GetVideoMessage().GetContextInfo(),
		msg.GetPtvMessage().GetContextInfo(),
		msg.GetInstantVideoMessage().GetContextInfo(),
		msg.GetDocumentMessage().GetContextInfo(),
		msg.GetStickerMessage().GetContextInfo(),
		msg.GetLocationMessage().GetContextInfo(),
		msg.GetContactMessage().GetContextInfo(),
		msg.GetContactsArrayMessage().GetContextInfo(),
		pollCreation(msg).GetContextInfo(),
		msg.GetButtonsResponseMessage().GetContextInfo(),
		msg.GetListResponseMessage().GetContextInfo(),
		msg.GetInteractiveResponseMessage().GetContextInfo(),
		msg.GetTemplateButtonReplyMessage().GetContextInfo(),
		msg.GetOrderMessage().GetContextInfo(),
		msg.GetGroupInviteMessage().GetContextInfo(),
	}
}

// quotedRef pulls the reply target (quoted message id + its sender JID) out
// of whichever message type carries the ContextInfo.
func quotedRef(msg *waE2E.Message) (stanzaID, participant string) {
	for _, ctx := range contextInfos(msg) {
		if ctx.GetStanzaID() != "" {
			return ctx.GetStanzaID(), ctx.GetParticipant()
		}
	}
	return "", ""
}

// isForwarded says whether the sender forwarded the message from elsewhere,
// as WhatsApp marks it under the message's words.
func isForwarded(msg *waE2E.Message) bool {
	for _, ctx := range contextInfos(msg) {
		if ctx.GetIsForwarded() {
			return true
		}
	}
	return false
}

// pollCreation is the poll msg carries, whichever generation of the message
// carries it: WhatsApp moved polls to a new field more than once (V3 is the
// single-choice poll), each holding the same PollCreationMessage.
func pollCreation(msg *waE2E.Message) *waE2E.PollCreationMessage {
	for _, poll := range []*waE2E.PollCreationMessage{
		msg.GetPollCreationMessage(),
		msg.GetPollCreationMessageV2(),
		msg.GetPollCreationMessageV3(),
		msg.GetPollCreationMessageV5(),
		msg.GetPollCreationMessageV6(),
	} {
		if poll != nil {
			return poll
		}
	}
	return nil
}

// authorSegment is who WROTE an event, as an external id's sender segment: the
// account when the event is ours, the canonical sender otherwise.
func authorSegment(session *Session, info types.MessageInfo) string {
	if info.IsFromMe {
		return session.Address
	}
	return canonicalUser(session, info.Sender, info.SenderAlt)
}

// keySender resolves the sender segment of an external id from
// MessageKey-style references (fromMe + participant). `source` is the message
// carrying the key.
//
// `author` is who wrote the message CARRYING the key, because `fromMe` is written
// in their frame: an edit or a reaction from somebody else says "mine" about THEIR
// message, and reading it as ours would name a message the referent never was.
//
// A DM key names no participant: the chat has two parties, so a message that is not
// the author's is the other one's — ours when the peer carries the key, the peer's
// when we do, named the way chatSegment names the peer.
func keySender(session *Session, source types.MessageSource, author string, fromMe bool, participant string) string {
	// every post in a channel the account runs is the account's
	if fromMe || isChannel(source.Chat) {
		return author
	}
	if participant != "" {
		if jid, err := types.ParseJID(participant); err == nil {
			return canonicalUser(session, jid, types.JID{})
		}
	}
	if source.IsGroup {
		return canonicalUser(session, source.Chat, types.JID{})
	}
	if author != session.Address {
		return session.Address
	}
	return chatSegment(session, source)
}

// parseVcard extracts the fields OpenBSP's ContactData carries from a vCard
// blob: FN, and every TEL with its number, its `waid` parameter and its first
// `type`. A property name may carry a group prefix (`item1.TEL`, the shape an
// iPhone gives a labelled line); the group names nothing and is dropped. Values
// are unescaped as vcardText escapes them, so "Pérez\, Juan" reads "Pérez, Juan".
func parseVcard(displayName, vcard string) ContactData {
	var contact ContactData
	contact.Name.FormattedName = displayName

	for line := range strings.Lines(vcard) {
		line = strings.TrimRight(line, "\r\n")
		key, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		name, params, _ := strings.Cut(key, ";")
		if _, property, grouped := strings.Cut(name, "."); grouped {
			name = property
		}
		value = vcardUnescape(value)
		switch strings.ToUpper(name) {
		case "FN":
			if contact.Name.FormattedName == "" {
				contact.Name.FormattedName = value
			}
		case "TEL":
			var phone struct {
				Phone string `json:"phone"`
				WaID  string `json:"wa_id,omitempty"`
				Type  string `json:"type,omitempty"`
			}
			phone.Phone = value
			for param := range strings.SplitSeq(params, ";") {
				k, v, _ := strings.Cut(param, "=")
				switch strings.ToUpper(k) {
				case "WAID":
					phone.WaID = v
				case "TYPE":
					if phone.Type == "" {
						phone.Type = v
					}
				}
			}
			contact.Phones = append(contact.Phones, phone)
		}
	}
	return contact
}

func dataPart(kind string, data any) (*MessageContent, error) {
	payload, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	return &MessageContent{Version: "1", Type: "data", Kind: kind, Data: payload}, nil
}

// errMediaNotImported is why a history row carries a placeholder: not a
// failure to report to the org as one, but the import's standing policy.
var errMediaNotImported = errors.New(
	"media not imported: history sync does not fetch media",
)

// buildContent extracts a v1 content Part from the event. A media message
// becomes a FilePart only when downloadMedia is set AND the bytes reach
// storage; every other path returns a media_placeholder and the reason in
// mediaErr, for the caller to put in the message's status.
func (m *Manager) buildContent(session *Session, evt *events.Message, downloadMedia bool) (content *MessageContent, mediaErr error) {
	text := evt.Message.GetConversation()
	if text == "" {
		text = evt.Message.GetExtendedTextMessage().GetText()
	}
	if text == "" {
		// a press on a bot's buttons reads as the option it names
		text, _ = responseText(evt.Message)
	}
	if text != "" {
		body, mentions := mentionsIn(session, evt.Message, whatsappToMarkdown(text))
		return &MessageContent{
			Version:  "1",
			Type:     "text",
			Kind:     "text",
			Text:     body,
			Mentions: mentions,
		}, nil
	}

	if reaction := evt.Message.GetReactionMessage(); reaction != nil {
		key := reaction.GetKey()
		emoji := reaction.GetText()
		// Cross-service ReactionPart, data-only (rendering is the UI's job):
		// {action, name, unicode}, name = the emoji itself for WhatsApp;
		// removals carry no emoji on this service.
		reactionData := map[string]any{"action": "removed"}
		if emoji != "" {
			reactionData = map[string]any{
				"action":  "added",
				"name":    emoji,
				"unicode": emoji,
			}
		}
		payload, err := json.Marshal(reactionData)
		if err != nil {
			return nil, err
		}
		return &MessageContent{
			Version: "1",
			Type:    "data",
			Kind:    "reaction",
			Data:    payload,
			ReMessageID: externalID(
				session.Address, chatSegment(session, evt.Info.MessageSource),
				keySender(
					session, evt.Info.MessageSource, authorSegment(session, evt.Info),
					key.GetFromMe(), key.GetParticipant(),
				),
				key.GetID(),
			),
		}, nil
	}

	if loc := evt.Message.GetLocationMessage(); loc != nil {
		return dataPart("location", LocationData{
			Latitude:  loc.GetDegreesLatitude(),
			Longitude: loc.GetDegreesLongitude(),
			Name:      loc.GetName(),
			Address:   loc.GetAddress(),
		})
	}

	if contact := evt.Message.GetContactMessage(); contact != nil {
		return dataPart("contacts", []ContactData{
			parseVcard(contact.GetDisplayName(), contact.GetVcard()),
		})
	}

	if contactsArray := evt.Message.GetContactsArrayMessage(); contactsArray != nil {
		contacts := make([]ContactData, 0, len(contactsArray.GetContacts()))
		for _, c := range contactsArray.GetContacts() {
			contacts = append(contacts, parseVcard(c.GetDisplayName(), c.GetVcard()))
		}
		return dataPart("contacts", contacts)
	}

	if update := evt.Message.GetPollUpdateMessage(); update != nil {
		return m.pollVote(session, evt, update), nil
	}

	if poll := pollCreation(evt.Message); poll != nil {
		options := make([]string, 0, len(poll.GetOptions()))
		for _, option := range poll.GetOptions() {
			options = append(options, option.GetOptionName())
		}
		return dataPart("poll", PollData{
			Question:        poll.GetName(),
			Options:         options,
			SelectableCount: poll.GetSelectableOptionsCount(),
		})
	}

	if body, choices := interactiveOf(evt.Message); choices != nil {
		part, err := dataPart("interactive", choices)
		if err != nil {
			return nil, err
		}
		part.Text = whatsappToMarkdown(body)
		return part, nil
	}

	if order := evt.Message.GetOrderMessage(); order != nil {
		return m.orderPart(session, order), nil
	}

	if invite := evt.Message.GetGroupInviteMessage(); invite != nil {
		return groupInvitePart(invite)
	}

	media := inboundMediaInfo(evt.Message)
	if media == nil {
		return nil, nil
	}

	captionText, captionMentions := mentionsIn(
		session, evt.Message, whatsappToMarkdown(media.caption),
	)
	// A FilePart is a promise of bytes, and a consumer takes it as one: it
	// renders an attachment and offers to open it. With no URI to open there
	// is nothing to render, so an unstored medium is a media_placeholder
	// instead — what the Cloud API sends when it cannot hand the media over,
	// so consumers already know the shape.
	//
	// Data stays empty, as the Cloud API leaves it; what whatsmeow knows that
	// the Cloud API does not — the type and name of the medium — rides in
	// File, minus the URI. The caption survives either way; it is the part
	// the peer actually wrote.
	placeholder := &MessageContent{
		Version:  "1",
		Type:     "data",
		Kind:     "media_placeholder",
		Text:     captionText,
		Data:     json.RawMessage("{}"),
		File:     &FilePayload{MimeType: media.mime, Name: media.name},
		Mentions: captionMentions,
	}

	// Media in history is usually already gone from the CDN, and re-fetching
	// a year of it would spend the org's whole storage quota on one sweep.
	if !downloadMedia {
		return placeholder, errMediaNotImported
	}

	uri, size, err := m.carryMedium(session, evt.Info.ID, media)
	if err != nil {
		return placeholder, err
	}

	return &MessageContent{
		Version: "1",
		Type:    "file",
		Kind:    media.kind,
		Text:    captionText,
		File: &FilePayload{
			MimeType: media.mime,
			Name:     media.name,
			URI:      uri,
			Size:     size,
		},
		Mentions: captionMentions,
	}, nil
}

// editBody reads the new content in the original's part types, carrying its mentions so
// an edit that adds an @name says who. No readable text means nothing to publish.
func editBody(session *Session, edited *waE2E.Message) (body string, mentions []Mention, ok bool) {
	text := edited.GetConversation()
	if text == "" {
		text = edited.GetExtendedTextMessage().GetText()
	}
	if text == "" {
		text = edited.GetImageMessage().GetCaption()
	}
	if text == "" {
		text = edited.GetVideoMessage().GetCaption()
	}
	if text == "" {
		text = edited.GetDocumentMessage().GetCaption()
	}
	if text == "" {
		return "", nil, false
	}
	body, mentions = mentionsIn(session, edited, whatsappToMarkdown(text))
	return body, mentions, true
}

// DRAIN_GRACE bounds the hold. A queue the server never finishes sending must not keep
// the consumer from hearing what did arrive, so the hold gives up after this and posts.
const DRAIN_GRACE = 90 * time.Second

// drainDeadline is the hold's backstop — see DRAIN_GRACE.
func (m *Manager) drainDeadline(session *Session, expected int) {
	time.Sleep(DRAIN_GRACE)
	session.offlineMu.Lock()
	stranded := session.draining
	session.offlineMu.Unlock()
	if !stranded {
		return
	}
	m.log.Warnf("Queue for %s never finished (%d announced) — posting what arrived",
		session.Address, expected)
	_ = m.flushOffline(session)
}

// fieldsOf names the fields a message carries, values omitted — enough to say what a
// shape we cannot read is made of, without putting anyone's words in the log.
func fieldsOf(msg *waE2E.Message) string {
	var names []string
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		names = append(names, string(fd.Name()))
		return true
	})
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

// editFor builds the webhook edit both wire shapes agree on, stamped with the chat's
// state like any other event that can wake the consumer.
func (m *Manager) editFor(
	session *Session, evt *events.Message, edited *waE2E.Message,
	ownID, original, conversation, sender string,
) *WebhookEdit {
	body, mentions, ok := editBody(session, edited)
	if !ok {
		// Loud, and specific about the shape: a correction the consumer never hears is
		// the same loss as a message it never hears, and the field names say what to read.
		m.log.Warnf("Unreadable edit on %s (fields: %s)", original, fieldsOf(edited))
		return nil
	}
	muted, archived := chatMarks(session, evt.Info.Chat, evt.Info.Timestamp)
	edit := &WebhookEdit{
		ExternalID:          ownID,
		OriginalMessageID:   original,
		ConversationAddress: conversation,
		SenderAddress:       sender,
		Text:                body,
		Mentions:            mentions,
		Timestamp:           evt.Info.Timestamp.Format(time.RFC3339),
		Muted:               muted,
		Archived:            archived,
	}
	if evt.Info.Chat.Server == types.GroupServer {
		if facts, ok := groupOf(session, evt.Info.Chat); ok {
			stampEdit(session, edit, facts)
		}
	}
	edit.ConversationBroadcast = isChannel(evt.Info.Chat)
	return edit
}

// handleSecretEncrypted translates the message-secret envelope — the shape WhatsApp
// wraps a change to an earlier message in, keyed to that message and encrypted under
// its secret. Only the client holding the original's secret can read it: an edit
// reads as one, an option added to a poll is kept for the votes that pick it, and
// any other change — an event's or a poll's edit — reaches the consumer as an
// unsupported row pointing at the message it changes.
func (m *Manager) handleSecretEncrypted(
	session *Session, evt *events.Message, enc *waE2E.SecretEncryptedMessage,
) error {
	key := enc.GetTargetMessageKey()
	switch enc.GetSecretEncType() {
	case waE2E.SecretEncryptedMessage_MESSAGE_EDIT:
	case waE2E.SecretEncryptedMessage_POLL_ADD_OPTION:
		opened, err := session.Client.DecryptSecretEncryptedMessage(context.Background(), evt)
		if err != nil {
			m.log.Errorf("Decrypt option added to a poll %s failed: %v", evt.Info.ID, err)
			return nil
		}
		if add := opened.GetPollAddOptionMessage(); add != nil {
			if add.GetPollCreationMessageKey().GetID() != "" {
				key = add.GetPollCreationMessageKey()
			}
			return m.addPollOption(session, evt, key, add.GetAddOption().GetOptionName())
		}
		return m.postUnreadChange(session, evt, key, "secretEncrypted")
	case waE2E.SecretEncryptedMessage_EVENT_EDIT, waE2E.SecretEncryptedMessage_POLL_EDIT:
		return m.postUnreadChange(session, evt, key, "edit")
	default:
		m.log.Warnf("Secret-encrypted %s is a %s", evt.Info.ID, enc.GetSecretEncType())
		return m.postUnreadChange(session, evt, key, "secretEncrypted")
	}
	edited, err := session.Client.DecryptSecretEncryptedMessage(context.Background(), evt)
	if err != nil {
		m.log.Errorf("Decrypt edit %s failed: %v", evt.Info.ID, err)
		return m.postUnreadChange(session, evt, key, "edit")
	}
	m.log.Debugf("Decrypted edit envelope on %s", evt.Info.ID)

	// The envelope holds the edit proper: the protocol message the old wire shape sent
	// in the clear, now sealed under the target's secret. Its editedMessage is the new
	// content, and its key names the message being replaced.
	if pm := edited.GetProtocolMessage(); pm.GetType() == waE2E.ProtocolMessage_MESSAGE_EDIT {
		edited = pm.GetEditedMessage()
		if pm.GetKey().GetID() != "" {
			key = pm.GetKey()
		}
	}
	ownSegment := authorSegment(session, evt.Info)
	original := externalID(
		session.Address, chatSegment(session, evt.Info.MessageSource),
		keySender(session, evt.Info.MessageSource, ownSegment, key.GetFromMe(), key.GetParticipant()),
		key.GetID(),
	)
	ownID := externalID(
		session.Address, chatSegment(session, evt.Info.MessageSource), ownSegment, evt.Info.ID,
	)

	edit := m.editFor(
		session, evt, edited, ownID, original,
		conversationAddressFor(session, evt.Info.MessageSource),
		senderAddressFor(session, evt.Info.MessageSource),
	)
	if edit == nil {
		return m.postUnreadChange(session, evt, key, "edit")
	}
	batch := WebhookBatch{OrganizationAddress: session.Address, Edits: []WebhookEdit{*edit}}
	if err := m.outbox.Deliver(session, batch); err != nil {
		return fmt.Errorf("post edit for %s: %w", original, err)
	}
	m.log.Infof("Queued edit of %s (%d mentions)", original, len(edit.Mentions))
	return nil
}

// postUnreadChange posts a change to an earlier message that the bridge cannot
// read as its own row: unsupported, of the kind given, pointing at the message it
// changes — what the Cloud API does with an edit it cannot deliver. key names that
// message in the changer's frame.
func (m *Manager) postUnreadChange(session *Session, evt *events.Message, key *waCommon.MessageKey, kind string) error {
	m.log.Warnf("Unreadable %s %s on %s", kind, evt.Info.ID, key.GetID())
	content := unsupportedPart(kind)
	content.ReMessageID = externalID(
		session.Address, chatSegment(session, evt.Info.MessageSource),
		keySender(
			session, evt.Info.MessageSource, authorSegment(session, evt.Info),
			key.GetFromMe(), key.GetParticipant(),
		),
		key.GetID(),
	)
	return m.postMessage(session, evt, content, nil)
}

// openReaction reads a reaction sealed under the secret of the message it lands on — the
// shape WhatsApp sends a reaction in wherever the target carries a secret — and returns the
// event with the reaction in the clear, so it takes the path every reaction takes. The
// sealed payload names no target; the envelope's key does.
func (m *Manager) openReaction(
	session *Session, evt *events.Message, enc *waE2E.EncReactionMessage,
) *events.Message {
	reaction, err := session.Client.DecryptReaction(context.Background(), evt)
	if err != nil {
		m.log.Errorf("Decrypt reaction %s failed: %v", evt.Info.ID, err)
		return nil
	}
	if reaction.GetKey() == nil {
		reaction.Key = enc.GetTargetMessageKey()
	}
	open := *evt
	open.Message = &waE2E.Message{ReactionMessage: reaction}
	return &open
}

// handleProtocolMessage translates edits and revokes into the webhook's
// edits/revokes arrays (keyed by the ORIGINAL external id, and carrying its chat
// and sender, so the consumer can keep one that comes before its original), and
// a direct chat's disappearing timer into its room's line.
func (m *Manager) handleProtocolMessage(session *Session, evt *events.Message, pm *waE2E.ProtocolMessage) error {
	batch := WebhookBatch{OrganizationAddress: session.Address}
	key := pm.GetKey()
	// the edit/revoke's OWN identity: the carrier protocol message, addressed like any
	// message — so the consumer can log it as a first-class event beside the original,
	// and so the key it carries is read in its author's frame
	ownSegment := authorSegment(session, evt.Info)
	original := externalID(
		session.Address, chatSegment(session, evt.Info.MessageSource),
		keySender(session, evt.Info.MessageSource, ownSegment, key.GetFromMe(), key.GetParticipant()),
		key.GetID(),
	)
	timestamp := evt.Info.Timestamp.Format(time.RFC3339)

	ownID := externalID(
		session.Address, chatSegment(session, evt.Info.MessageSource), ownSegment, evt.Info.ID,
	)
	conversation := conversationAddressFor(session, evt.Info.MessageSource)
	sender := senderAddressFor(session, evt.Info.MessageSource)

	switch pm.GetType() {
	case waE2E.ProtocolMessage_REVOKE:
		batch.Revokes = append(batch.Revokes, WebhookRevoke{
			ExternalID:          ownID,
			OriginalMessageID:   original,
			ConversationAddress: conversation,
			SenderAddress:       sender,
			Timestamp:           timestamp,
		})
	case waE2E.ProtocolMessage_MESSAGE_EDIT:
		edit := m.editFor(session, evt, pm.GetEditedMessage(), ownID, original, conversation, sender)
		if edit == nil {
			return m.postUnreadChange(session, evt, key, "edit")
		}
		batch.Edits = append(batch.Edits, *edit)
	case waE2E.ProtocolMessage_EPHEMERAL_SETTING:
		if change, ok := disappearingChange(session, evt, pm); ok {
			return m.postRoom(session, change)
		}
		return nil
	default:
		m.log.Debugf("Protocol message %s (%s) has no content of its own", evt.Info.ID, pm.GetType())
		return nil
	}

	if err := m.outbox.Deliver(session, batch); err != nil {
		return fmt.Errorf("post edit/revoke for %s: %w", original, err)
	}
	return nil
}

// chatProtocol is whether a protocol message is something said in its chat: an
// edit, a revoke, a direct chat's disappearing timer. The rest (a history sync,
// app-state keys, key distribution, …) are the devices' own bookkeeping, no
// traffic of any chat, and are neither judged nor posted.
func chatProtocol(pm *waE2E.ProtocolMessage) bool {
	switch pm.GetType() {
	case waE2E.ProtocolMessage_REVOKE, waE2E.ProtocolMessage_MESSAGE_EDIT, waE2E.ProtocolMessage_EPHEMERAL_SETTING:
		return true
	}
	return false
}

func (m *Manager) handleMessage(session *Session, evt *events.Message) error {
	if session.Address == "" {
		return nil // still pairing
	}
	// a message that failed to decrypt has come back: its placeholder is not needed
	session.decrypted(evt.Info.ID)

	// WhatsApp Status (stories) is no conversation — drop it. status@broadcast
	// notably is NOT a group: GetGroupInfo on it times out and would stall the
	// event loop. A channel's post is the account's when it runs the channel,
	// and dropped when it only follows it (channels.go).
	if evt.Info.Chat == types.StatusBroadcastJID {
		return nil
	}

	// Whatever wraps the message — a spoiler, a status mention, a group's status —
	// it is read as what it wraps.
	message, wrappers := unwrap(evt.Message)
	if len(wrappers) > 0 {
		m.log.Debugf("Message %s unwrapped from %s", evt.Info.ID, strings.Join(wrappers, " > "))
		evt.Message = message
	}

	pm := evt.Message.GetProtocolMessage()
	// A history sync rides a message in the account's own chat, from its phone; it
	// is kept for import, where each of its conversations is judged by its chat.
	if notif := pm.GetHistorySyncNotification(); notif != nil && evt.Info.IsFromMe {
		return m.keepHistorySync(session, notif)
	}
	if pm != nil && !chatProtocol(pm) {
		m.log.Debugf("Protocol message %s (%s) has no content of its own", evt.Info.ID, pm.GetType())
		return nil
	}
	// nor is a message with nothing to say (a group's sender key alone, a copy)
	if reason := saysNothing(evt.Message); reason != "" {
		m.log.Debugf("Message %s has no content of its own: %s", evt.Info.ID, reason)
		return nil
	}

	// The rule judges the message by its chat before anything costs: a channel's
	// role, a medium, a group's facts, a poll kept, a person met.
	chat, alt := messageChat(evt.Info.MessageSource)
	seen := sighting{chat: chat, alt: alt, line: lineTraffic, at: evt.Info.Timestamp}
	if chat == evt.Info.Chat {
		// a list's message is in the list on the phone, not in the chat judged
		seen.anchor = messageAnchor(evt)
	}
	verdict, err := m.admit(session, seen)
	if err != nil {
		return err
	}
	if !verdict.admits() {
		return nil
	}

	if isChannel(evt.Info.Chat) {
		if evt = m.channelPost(session, evt); evt == nil {
			return nil
		}
	}

	if pm != nil {
		return m.handleProtocolMessage(session, evt, pm)
	}

	if enc := evt.Message.GetSecretEncryptedMessage(); enc != nil {
		return m.handleSecretEncrypted(session, evt, enc)
	}

	if enc := evt.Message.GetEncReactionMessage(); enc != nil {
		if evt = m.openReaction(session, evt, enc); evt == nil {
			return nil
		}
	}

	// A pin changes the chat rather than saying something in it: the room's line.
	if pin := evt.Message.GetPinInChatMessage(); pin != nil {
		if room, ok := pinChange(session, evt, pin); ok {
			return m.postRoom(session, room)
		}
		return nil
	}

	if add := evt.Message.GetPollAddOptionMessage(); add != nil {
		return m.addPollOption(session, evt, add.GetPollCreationMessageKey(), add.GetAddOption().GetOptionName())
	}

	content, mediaErr := m.buildContent(session, evt, true)
	if errors.Is(mediaErr, errUncounted) {
		return mediaErr
	}
	if content == nil {
		// Something was said that the bridge cannot read: the consumer hears that,
		// and what kind of thing it was, instead of silence.
		kind := kindOf(evt.Message)
		m.log.Warnf("Unreadable message %s (type %s, kind %s)", evt.Info.ID, evt.Info.Type, kind)
		content = unsupportedPart(kind)
	}
	return m.postMessage(session, evt, content, mediaErr)
}

// postMessage posts what a message says as the chat's row: addressed, named and
// marked as the chat stands, its quote and forward read off the envelope.
func (m *Manager) postMessage(session *Session, evt *events.Message, content *MessageContent, mediaErr error) error {
	if session.replacesPlaceholder(evt.Info.ID) && len(content.Data) == 0 {
		// the row holds the undecryptable placeholder's data, and a merge would keep it
		content.Data = json.RawMessage("null")
	}

	chat := evt.Info.Chat
	// Free knowledge: the namespace this chat speaks, for outbound mentions.
	session.noteAddressingMode(chat.String(), evt.Info.AddressingMode)

	senderSegment := authorSegment(session, evt.Info)

	// Replies: surface the quoted message as re_message_id (reactions
	// already carry their target there).
	if content.ReMessageID == "" {
		if stanza, participant := quotedRef(evt.Message); stanza != "" {
			content.ReMessageID = externalID(
				session.Address, chatSegment(session, evt.Info.MessageSource),
				keySender(session, evt.Info.MessageSource, senderSegment, false, participant), stanza,
			)
		}
	}
	content.Forwarded = isForwarded(evt.Message)

	// a list's message from somebody else shows in the direct chat with them,
	// under that chat's marks
	marked := chat
	if evt.Info.IsIncomingBroadcast() && !evt.Info.Sender.IsEmpty() {
		marked = evt.Info.Sender.ToNonAD()
	}
	muted, archived := chatMarks(session, marked, evt.Info.Timestamp)
	message := WebhookMessage{
		ExternalID: externalID(
			session.Address, chatSegment(session, evt.Info.MessageSource),
			senderSegment, evt.Info.ID,
		),
		ConversationAddress: conversationAddressFor(session, evt.Info.MessageSource),
		SenderAddress:       senderAddressFor(session, evt.Info.MessageSource),
		Content:             *content,
		Timestamp:           evt.Info.Timestamp.Format(time.RFC3339),
		Muted:               muted,
		Archived:            archived,
	}
	m.rememberPoll(message.ExternalID, content)
	m.rememberInteractive(message.ExternalID, content)

	// The event's pushname is the AUTHOR's, so it only speaks for the author:
	// on an echo it is our own name, and lending it to the peer (`live` names
	// the DM below) would name the chat after ourselves. Our own side is named
	// off the device store instead, so an echo says who sent it like any row.
	live := ""
	if evt.Info.IsFromMe {
		message.SenderName = ownName(session)
	} else {
		live = evt.Info.PushName
		message.SenderName, message.SenderSaved = contactName(session, message.SenderAddress, live)
	}
	switch {
	case chat.Server == types.GroupServer:
		// Every message of a group says how many are in it, whether the account
		// is an admin there, and the community it sits in; the first one this
		// process sees of the group waits for the read that tells.
		if facts, ok := groupOf(session, chat); ok {
			stampGroup(session, &message, facts)
		}
		message.ConversationName = session.groupName(chat.String())
	case isChannel(chat):
		message.ConversationName = session.channelName(chat.String())
		message.ConversationBroadcast = true
	case evt.Info.IsGroup:
		message.ConversationName = session.groupName(chat.String())
	default:
		// A direct chat IS its peer, so the peer's name names the room — the
		// only name a DM will ever have (WhatsApp has no subject for one).
		message.ConversationName, _ = contactName(session, message.ConversationAddress, live)
	}

	if mediaErr != nil {
		// Keep the message (metadata + caption) but mark it errored; the
		// explicit status also keeps automation from processing a FilePart
		// that has no stored bytes.
		m.log.Errorf("Media handling failed for %s: %v", message.ExternalID, mediaErr)
		message.Status = map[string]any{
			"errors": []string{mediaErr.Error()},
		}
	}

	batch := WebhookBatch{OrganizationAddress: session.Address}

	// First message from this group this process lifetime: send the subject on
	// the rooms feed too, for a consumer that names conversations from it.
	if name := message.ConversationName; chat.Server == types.GroupServer && name != "" &&
		session.markGroupSent(chat.String()) {
		if err := m.outbox.Deliver(session, WebhookBatch{
			OrganizationAddress: session.Address,
			Rooms:               []WebhookRoom{{Address: chat.String(), Name: name}},
		}); err != nil {
			m.log.Errorf("Post group subject for %s failed: %v", chat, err)
			session.forgetGroupSent(chat.String()) // sent with the message's replay
		}
	}

	if evt.Info.IsFromMe {
		// Echo (bridge- or phone-sent): explicit status keeps it inert.
		if message.Status == nil {
			message.Status = map[string]any{}
		}
		message.Status["sent"] = evt.Info.Timestamp.Format(time.RFC3339)
	} else {
		// Live incoming: no status, so the pending default arms automation.
		if evt.Info.PushName != "" {
			batch.Contacts = append(batch.Contacts, WebhookContact{
				Address: message.SenderAddress,
				Extra:   map[string]any{"name": evt.Info.PushName},
			})
		}
	}

	batch.Messages = append(batch.Messages, message)
	meetAuthor(m, session, evt.Info)

	// An offline queue is ONE arrival, however many messages it holds: everything said
	// while the host slept lands at once, and posted one by one it reads to the consumer
	// as a conversation happening now — a wake per message, each turn answering the
	// backlog as it grows. Held until the sync completes, it is a single batch: one
	// commit, one wake, one window with all of it.
	if held, err := m.holdOffline(session, batch); held {
		if err != nil {
			return fmt.Errorf("hold message %s: %w", message.ExternalID, err)
		}
		return nil
	}

	if err := m.outbox.Deliver(session, batch); err != nil {
		return fmt.Errorf("post message %s: %w", message.ExternalID, err)
	}
	return nil
}

// handleChatPresence forwards a typing state. Each one is logged: WhatsApp sends
// chat states only to clients it deems present, and the log is what says which
// reach a session that never declared itself available.
func (m *Manager) handleChatPresence(session *Session, evt *events.ChatPresence) error {
	if session.Address == "" {
		return nil
	}
	m.log.Infof("Typing %s%s in %s from %s", evt.State, mediaNote(evt.Media), evt.Chat, evt.Sender)
	typing, ok := typingOf(session, evt, time.Now())
	if !ok {
		return nil
	}
	chat, alt := messageChat(evt.MessageSource)
	if verdict, err := m.admit(session, sighting{chat: chat, alt: alt, line: lineTraffic, at: m.now()}); err != nil || !verdict.admits() {
		return err
	}
	batch := WebhookBatch{OrganizationAddress: session.Address, Typing: []WebhookTyping{typing}}
	if err := m.outbox.Deliver(session, batch); err != nil {
		return fmt.Errorf("post typing for %s: %w", evt.Chat, err)
	}
	return nil
}

func mediaNote(media types.ChatPresenceMedia) string {
	if media == "" {
		return ""
	}
	return " (" + string(media) + ")"
}

// typingOf is the webhook's line for a chat state, addressed like a message from
// the same writer; a status broadcast and a channel have no typing to tell.
func typingOf(session *Session, evt *events.ChatPresence, at time.Time) (WebhookTyping, bool) {
	if evt.Chat == types.StatusBroadcastJID || isChannel(evt.Chat) {
		return WebhookTyping{}, false
	}
	switch evt.State {
	case types.ChatPresenceComposing, types.ChatPresencePaused:
	default:
		return WebhookTyping{}, false
	}
	typing := WebhookTyping{
		ConversationAddress: conversationAddressFor(session, evt.MessageSource),
		SenderAddress:       senderAddressFor(session, evt.MessageSource),
		State:               string(evt.State),
		Timestamp:           at.UTC().Format(time.RFC3339),
	}
	if evt.State == types.ChatPresenceComposing {
		typing.Media = string(evt.Media)
	}
	return typing, true
}

func (m *Manager) handleReceipt(session *Session, evt *events.Receipt) error {
	if session.Address == "" {
		return nil
	}

	// a channel's followers are anonymous: a receipt there names nobody
	if evt.Chat == types.StatusBroadcastJID || isChannel(evt.Chat) {
		return nil
	}

	var key string
	switch evt.Type {
	case types.ReceiptTypeDelivered:
		key = "delivered"
	case types.ReceiptTypeRead, types.ReceiptTypeReadSelf:
		key = "read"
	case types.ReceiptTypePlayed, types.ReceiptTypePlayedSelf:
		// a voice note listened to, a view-once medium opened
		key = "played"
	default:
		// the devices' own bookkeeping: retries, the sender's other devices, errors
		m.log.Debugf("Receipt %s for %v says nothing of the message", evt.Type, evt.MessageIDs)
		return nil
	}

	chat, alt := messageChat(evt.MessageSource)
	if verdict, err := m.admit(session, sighting{chat: chat, alt: alt, line: lineTraffic, at: evt.Timestamp}); err != nil || !verdict.admits() {
		return err
	}

	// The message AUTHOR segment of the external ID. Receipts from others are
	// always about our own sends — but our own devices echo receipts too (the
	// phone read the peer's message), and those are about the OTHER side's
	// messages: MessageSender names the author in groups, and in a direct chat
	// the author is the peer. Hardcoding session.Address here minted IDs no
	// message row carries, so no self receipt ever merged.
	author := session.Address
	if evt.IsFromMe {
		if evt.IsGroup {
			if evt.MessageSender.IsEmpty() {
				return nil // unattributable: don't mint IDs no row can match
			}
			author = canonicalUser(session, evt.MessageSender, types.JID{})
		} else {
			author = conversationAddressFor(session, evt.MessageSource)
		}
	}

	batch := WebhookBatch{OrganizationAddress: session.Address}

	// Group receipts are per participant, so the value is a map keyed by the
	// reader's canonical digits — OpenBSP's status merge is recursive, so
	// readers accumulate key by key. Direct chats keep the scalar: one peer,
	// one fact.
	var value any = evt.Timestamp.Format(time.RFC3339)
	if evt.IsGroup {
		value = map[string]any{
			canonicalUser(session, evt.Sender, evt.SenderAlt): evt.Timestamp.Format(time.RFC3339),
		}
	}

	for _, id := range evt.MessageIDs {
		status := WebhookStatus{
			ExternalID:          externalID(session.Address, chatSegment(session, evt.MessageSource), author, id),
			ConversationAddress: conversationAddressFor(session, evt.MessageSource),
			Status:              map[string]any{key: value},
		}
		batch.Statuses = append(batch.Statuses, status)
	}

	if err := m.outbox.Deliver(session, batch); err != nil {
		return fmt.Errorf("post receipts for %s: %w", evt.Chat, err)
	}
	return nil
}
