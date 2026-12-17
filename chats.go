package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// Seen chats (API.md). The bridge keeps a record of each chat a session has
// seen, admitted or refused, for the session's life: its kind, its name and
// member count as far as the bridge knows them without a read, when it last saw
// traffic in it, and its anchor, the newest message's key and time, which a
// history request asks the phone from. Nothing of what was said is kept.
//
// A chat the rule refuses is announced on the batch's chat_seen feed, so its
// consumer can offer it to be watched: the first time it is refused, when its
// name changes, and then once a day while it has traffic. A chat on ignore is
// announced on first sight and on a rename alone, and its record keeps no trace
// of its activity: no last activity and no anchor while it is ignored, and those
// recorded before are cleared when a rule puts it on ignore.
//
// The records are held in memory, loaded at a session's first sighting, and
// written behind every CHATS_WRITE_BEHIND; an announcement is written at once,
// so a restart does not announce again. They are forgotten with the session.

// CHATS_WRITE_BEHIND is how often the records a session changed are written.
const CHATS_WRITE_BEHIND = time.Minute

// CHAT_SEEN_DAILY is how long a refused chat goes unannounced while it has
// traffic.
const CHAT_SEEN_DAILY = 24 * time.Hour

// The reasons a chat_seen entry is sent.
const (
	seenFirst   = "first"
	seenRenamed = "renamed"
	seenDaily   = "daily"
)

// ChatSeen is a refused chat's announcement on the chat_seen feed: content-free,
// never a message, a sender or a count of messages.
type ChatSeen struct {
	Address      string `json:"address"`
	Kind         string `json:"kind"`
	Name         string `json:"name,omitempty"`
	Members      int    `json:"members,omitempty"`
	LastActivity string `json:"last_activity,omitempty"`
	Ignored      bool   `json:"ignored"`
	Reason       string `json:"reason"`
}

// chatAnchor is a chat's newest message as WhatsApp keys it, and its time: what
// a history request asks the phone for the messages before.
type chatAnchor struct {
	id     string
	chat   string // the chat's JID, as the message named it
	sender string // its author's JID; "" when the account wrote it
	fromMe bool
	at     time.Time
}

// seenChat is the record of one chat.
type seenChat struct {
	kind          chatKind
	name          string
	members       int
	lastActivity  time.Time
	anchor        chatAnchor
	announcedAt   time.Time
	announcedName string
	dirty         bool
}

// chatRecords are a session's records, by the chat's address as its items name
// it.
type chatRecords struct {
	mu     sync.Mutex
	loaded bool
	gone   bool // the session ended: nothing is written any more
	chats  map[string]*seenChat
}

func (k chatKind) String() string {
	return [...]string{"direct", "group", "channel", "list"}[k]
}

func chatKindOf(word string) chatKind {
	switch word {
	case "group":
		return chatGroup
	case "channel":
		return chatChannel
	case "list":
		return chatList
	}
	return chatDirect
}

// sighting is what intake knows of an item's chat as it judges it: the chat and
// the other JID the event names it by, the kind of line, and what the record
// takes from it without a read.
type sighting struct {
	chat, alt types.JID
	line      itemLine
	// When the traffic happened; zero is no traffic of the chat's (the account's
	// own view of it), which moves no last activity.
	at time.Time
	// The chat's name and member count where the event says them.
	name    string
	members int
	// The message that moves the chat's anchor, if the item is one.
	anchor *chatAnchor
}

// seenAddress is a chat's address as its items name it, and its kind; ok is
// false for what is no chat (Status).
func seenAddress(session *Session, chat, alt types.JID) (address string, kind chatKind, ok bool) {
	chat = chat.ToNonAD()
	switch chat.Server {
	case types.GroupServer:
		return chat.String(), chatGroup, true
	case types.NewsletterServer:
		return chat.String(), chatChannel, true
	case types.BroadcastServer:
		if chat == types.StatusBroadcastJID {
			return "", chatList, false
		}
		return chat.String(), chatList, true
	case types.DefaultUserServer, types.HiddenUserServer:
		if session.Client == nil || session.Client.Store == nil || session.Client.Store.LIDs == nil {
			if chat.Server == types.DefaultUserServer {
				return chat.User, chatDirect, true
			}
			if alt.Server == types.DefaultUserServer {
				return alt.User, chatDirect, true
			}
			return chat.String(), chatDirect, true
		}
		return canonicalUser(session, chat, alt), chatDirect, true
	}
	return "", chatDirect, false
}

// knownName is the chat's name as the session holds it without a read: a
// group's subject and a channel's name as last read, a person's in the address
// book or as they call themselves.
func knownName(session *Session, address string, kind chatKind, live string) string {
	switch kind {
	case chatGroup:
		return session.groupName(address)
	case chatChannel:
		return session.channelName(address)
	case chatDirect:
		if session.Client == nil || session.Client.Store == nil || session.Client.Store.Contacts == nil {
			return live
		}
		name, _ := contactName(session, address, live)
		return name
	}
	return ""
}

// sawChat keeps what an item says of its chat in the session's record, and
// announces a refused chat when it is due. An error is the record or the
// announcement not written: the item is not handled, and comes again.
func (m *Manager) sawChat(session *Session, s sighting, verdict filterVerdict) error {
	if session.Address == "" {
		return nil
	}
	address, kind, ok := seenAddress(session, s.chat, s.alt)
	if !ok {
		return nil
	}
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return nil
	}
	if err := m.loadChats(session); err != nil {
		return err
	}
	rec := records.chats[address]
	if rec == nil {
		rec = &seenChat{}
		records.chats[address] = rec
	}
	rec.kind = kind
	if name := s.name; name != "" {
		rec.name = name
	} else if name := knownName(session, address, kind, ""); name != "" {
		rec.name = name
	}
	if s.members > 0 {
		rec.members = s.members
	} else if kind == chatGroup {
		if facts, ok := session.cachedGroup(address); ok && facts.members > 0 {
			rec.members = facts.members
		}
	}
	ignored := verdict == refuseIgnored
	if ignored {
		// a chat its consumer turned away keeps no trace of its activity
		rec.lastActivity, rec.anchor = time.Time{}, chatAnchor{}
	} else {
		if s.at.After(rec.lastActivity) {
			rec.lastActivity = s.at
		}
		if a := s.anchor; a != nil && a.id != "" && !a.at.Before(rec.anchor.at) {
			rec.anchor = *a
		}
	}
	rec.dirty = true
	if verdict.admits() {
		return nil
	}

	now := m.now()
	reason := ""
	switch {
	case rec.announcedAt.IsZero():
		reason = seenFirst
	case rec.name != "" && rec.name != rec.announcedName:
		reason = seenRenamed
	case !ignored && !s.at.IsZero() && now.Sub(rec.announcedAt) >= CHAT_SEEN_DAILY && rec.lastActivity.After(rec.announcedAt):
		reason = seenDaily
	}
	if reason == "" {
		return nil
	}
	entry := ChatSeen{Address: address, Kind: kind.String(), Name: rec.name, Members: rec.members, Ignored: ignored, Reason: reason}
	if kind != chatGroup {
		entry.Members = 0
	}
	if !rec.lastActivity.IsZero() {
		entry.LastActivity = rec.lastActivity.UTC().Format(time.RFC3339)
	}
	if err := m.outbox.Deliver(session, WebhookBatch{OrganizationAddress: session.Address, ChatSeen: []ChatSeen{entry}}); err != nil {
		return fmt.Errorf("announce %s: %w", address, err)
	}
	rec.announcedAt, rec.announcedName = now, rec.name
	// written now, so a restart does not announce it again; one that does not
	// write is written behind
	if err := m.writeChat(context.Background(), session.key().String(), address, rec); err != nil {
		m.log.Warnf("Keep the record of %s for %s failed, written behind: %v", address, session.key(), err)
	} else {
		rec.dirty = false
	}
	return nil
}

// now is the manager's clock.
func (m *Manager) now() time.Time {
	if m.clock != nil {
		return m.clock()
	}
	return time.Now()
}

// messageAnchor is the anchor a message is, nil for one that is no message of
// its chat's own (an edit, a reaction, a vote, a pin), which the phone keeps on
// the message it lands on.
func messageAnchor(evt *events.Message) *chatAnchor {
	if !anchors(evt.Message) {
		return nil
	}
	anchor := &chatAnchor{id: evt.Info.ID, chat: evt.Info.Chat.ToNonAD().String(), fromMe: evt.Info.IsFromMe, at: evt.Info.Timestamp}
	if !evt.Info.IsFromMe && !evt.Info.Sender.IsEmpty() {
		anchor.sender = evt.Info.Sender.ToNonAD().String()
	}
	return anchor
}

// anchors is whether a message is one of its chat's own.
func anchors(msg *waE2E.Message) bool {
	switch {
	case msg == nil,
		msg.GetProtocolMessage() != nil,
		msg.GetSecretEncryptedMessage() != nil,
		msg.GetReactionMessage() != nil,
		msg.GetEncReactionMessage() != nil,
		msg.GetPollUpdateMessage() != nil,
		msg.GetPollAddOptionMessage() != nil,
		msg.GetPinInChatMessage() != nil:
		return false
	}
	return saysNothing(msg) == ""
}

// historySighting is what a history sync's conversation says of its chat: its
// name, its member count, when its last message was sent, and its newest
// message's key, which a history request asks the phone from.
func historySighting(conversation *waHistorySync.Conversation, chat types.JID) sighting {
	s := sighting{
		chat:    chat,
		alt:     conversationAlt(conversation, chat),
		line:    lineTraffic,
		name:    conversation.GetName(),
		members: len(conversation.GetParticipant()),
	}
	if ts := conversation.GetLastMsgTimestamp(); ts > 0 {
		s.at = time.Unix(int64(ts), 0)
	} else if ts := conversation.GetConversationTimestamp(); ts > 0 {
		s.at = time.Unix(int64(ts), 0)
	}
	for _, msg := range conversation.GetMessages() {
		web := msg.GetMessage()
		key := web.GetKey()
		if key.GetID() == "" || !anchors(web.GetMessage()) {
			continue
		}
		at := time.Unix(int64(web.GetMessageTimestamp()), 0)
		if s.anchor != nil && at.Before(s.anchor.at) {
			continue
		}
		s.anchor = &chatAnchor{id: key.GetID(), chat: chat.ToNonAD().String(), fromMe: key.GetFromMe(), at: at}
		switch {
		case key.GetFromMe():
		case key.GetParticipant() != "":
			s.anchor.sender = key.GetParticipant()
		case !chatByJID(types.MessageSource{Chat: chat}):
			// a direct chat's message not the account's is its peer's
			s.anchor.sender = chat.ToNonAD().String()
		}
		if at.After(s.at) {
			s.at = at
		}
	}
	return s
}

// createChats makes the table the records are kept in, under the session's key
// and the chat's address. It has no column for anything said in a chat.
func createChats(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		create table if not exists bridge_chats (
			session        text not null,
			chat           text not null,
			kind           text not null,
			name           text not null default '',
			members        integer not null default 0,
			last_activity  bigint not null default 0,
			announced_at   bigint not null default 0,
			announced_name text not null default '',
			anchor_id      text not null default '',
			anchor_chat    text not null default '',
			anchor_sender  text not null default '',
			anchor_from_me integer not null default 0,
			anchor_at      bigint not null default 0,
			primary key (session, chat)
		)`)
	return err
}

func millis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func fromMillis(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// loadChats reads the session's records once, its lock held.
func (m *Manager) loadChats(session *Session) error {
	records := &session.chats
	if records.loaded {
		return nil
	}
	rows, err := m.store.DB.Query(`
		select chat, kind, name, members, last_activity, announced_at, announced_name,
			anchor_id, anchor_chat, anchor_sender, anchor_from_me, anchor_at
		from bridge_chats where session = $1`, session.key().String())
	if err != nil {
		return fmt.Errorf("read the chats of %s: %w", session.key(), err)
	}
	defer rows.Close()
	chats := map[string]*seenChat{}
	for rows.Next() {
		var (
			address, kind             string
			rec                       seenChat
			last, announced, anchorAt int64
			fromMe                    int
		)
		if err := rows.Scan(&address, &kind, &rec.name, &rec.members, &last, &announced, &rec.announcedName,
			&rec.anchor.id, &rec.anchor.chat, &rec.anchor.sender, &fromMe, &anchorAt); err != nil {
			return err
		}
		rec.kind = chatKindOf(kind)
		rec.lastActivity, rec.announcedAt = fromMillis(last), fromMillis(announced)
		rec.anchor.fromMe, rec.anchor.at = fromMe != 0, fromMillis(anchorAt)
		chats[address] = &rec
	}
	if err := rows.Err(); err != nil {
		return err
	}
	records.chats, records.loaded = chats, true
	return nil
}

// writeChat keeps one record as it stands.
func (m *Manager) writeChat(ctx context.Context, key, address string, rec *seenChat) error {
	return writeChatOn(ctx, m.store.DB, key, address, rec)
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func writeChatOn(ctx context.Context, db execer, key, address string, rec *seenChat) error {
	fromMe := 0
	if rec.anchor.fromMe {
		fromMe = 1
	}
	_, err := db.ExecContext(ctx, `
		insert into bridge_chats (session, chat, kind, name, members, last_activity, announced_at, announced_name,
			anchor_id, anchor_chat, anchor_sender, anchor_from_me, anchor_at)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		on conflict (session, chat) do update set
			kind = excluded.kind, name = excluded.name, members = excluded.members,
			last_activity = excluded.last_activity, announced_at = excluded.announced_at,
			announced_name = excluded.announced_name, anchor_id = excluded.anchor_id,
			anchor_chat = excluded.anchor_chat, anchor_sender = excluded.anchor_sender,
			anchor_from_me = excluded.anchor_from_me, anchor_at = excluded.anchor_at`,
		key, address, rec.kind.String(), rec.name, rec.members, millis(rec.lastActivity), millis(rec.announcedAt),
		rec.announcedName, rec.anchor.id, rec.anchor.chat, rec.anchor.sender, fromMe, millis(rec.anchor.at))
	return err
}

// writeChats writes the records the session changed since they were last
// written, in one transaction; what does not write stays to be written.
func (m *Manager) writeChats(session *Session) error {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone || !records.loaded {
		return nil
	}
	ctx := context.Background()
	tx, err := m.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	key := session.key().String()
	var written []*seenChat
	for address, rec := range records.chats {
		if !rec.dirty {
			continue
		}
		if err := writeChatOn(ctx, tx, key, address, rec); err != nil {
			return err
		}
		written = append(written, rec)
	}
	if len(written) == 0 {
		return nil
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, rec := range written {
		rec.dirty = false
	}
	return nil
}

// writeChatsBehind writes every held session's changed records each
// CHATS_WRITE_BEHIND, for the process's life.
func (m *Manager) writeChatsBehind() {
	ticker := time.NewTicker(CHATS_WRITE_BEHIND)
	defer ticker.Stop()
	for range ticker.C {
		for _, session := range m.Sessions("") {
			if err := m.writeChats(session); err != nil {
				m.log.Warnf("Write the chats of %s failed, again in %s: %v", session.key(), CHATS_WRITE_BEHIND, err)
			}
		}
	}
}

// forgetChats drops a session's records, which end with it.
func (m *Manager) forgetChats(ctx context.Context, session *Session) error {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	records.gone, records.chats = true, nil
	_, err := m.store.DB.ExecContext(ctx, `delete from bridge_chats where session = $1`, session.key().String())
	return err
}

// forgetIgnored clears what the records hold of the activity of each chat the
// rule puts on ignore, its last activity and its anchor, at once: nothing
// recorded before the chat was turned away survives it. A chat is matched under
// its number and its LID, whichever the rule names.
func (m *Manager) forgetIgnored(ctx context.Context, session *Session, rule *filterRule) error {
	if rule == nil || len(rule.ignore) == 0 {
		return nil
	}
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return nil
	}
	if err := m.loadChats(session); err != nil {
		return err
	}
	key := session.key().String()
	for address, rec := range records.chats {
		if rec.lastActivity.IsZero() && rec.anchor == (chatAnchor{}) {
			continue
		}
		item, err := session.filterChat(addressJID(address), types.JID{}, lineTraffic)
		if err != nil {
			item.refs = []string{address}
		}
		if !names(rule.ignore, item.refs) {
			continue
		}
		rec.lastActivity, rec.anchor = time.Time{}, chatAnchor{}
		if _, err := m.store.DB.ExecContext(ctx, `
			update bridge_chats set last_activity = 0, anchor_id = '', anchor_chat = '', anchor_sender = '',
				anchor_from_me = 0, anchor_at = 0
			where session = $1 and chat = $2`, key, address); err != nil {
			rec.dirty = true
			return fmt.Errorf("clear the activity of %s: %w", address, err)
		}
	}
	return nil
}

// errNoAnchor is a chat the session has no anchor for.
var errNoAnchor = errors.New("no anchor")

// chatAnchorOf is the anchor of the chat an address names, for a history
// request: errNoAnchor when the session never saw one there, or keeps none.
func (m *Manager) chatAnchorOf(session *Session, address string) (chatAnchor, error) {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return chatAnchor{}, errNoAnchor
	}
	if err := m.loadChats(session); err != nil {
		return chatAnchor{}, err
	}
	rec := records.chats[address]
	if rec == nil || rec.anchor.id == "" {
		return chatAnchor{}, errNoAnchor
	}
	return rec.anchor, nil
}
