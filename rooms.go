package main

import (
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// A room's line is what a chat says about itself rather than in it: a group's
// change (groups.go), a call, a message pinned for everyone in it, the
// disappearing timer of a direct chat, a group's picture, and how the account's
// own app shows the chat — archived, muted, pinned, read, cleared, deleted,
// labelled, locked, a favorite, its peer blocked. Each rides the batch's rooms
// feed (WebhookRoom).
//
// The account's own view comes from app state: the phone changes a chat, and
// the change syncs to this device as a mutation. A pairing's first full sync is
// not announced as events (whatsmeow keeps the settings and says nothing), so
// the view a chat already had at linking comes with the history instead, one
// line per chat that has one (historyView).

// roomMemory is what a line needs from events before it, kept for the process
// lifetime: a call rings in one event and ends in another; a label is named in
// one mutation and put on a chat in the next; favorites arrive as the whole
// list, and only the last one says which chat moved.
type roomMemory struct {
	mu        sync.Mutex
	calls     map[string]ringing
	labels    map[string]string
	favorites map[string]bool
}

// ringing is a call offered to the account and not yet over.
type ringing struct {
	chat     string
	caller   groupMember
	kind     string
	offered  time.Time
	answered time.Time
}

// CALL_MEMORY bounds how long a call that never ended is remembered: WhatsApp
// ends every call it offers, so one still ringing after this lost its end.
const CALL_MEMORY = 24 * time.Hour

// chatAddress is a chat as the feeds address it: the JID of a group, a
// broadcast list or a channel, a person's canonical digits. ok is false for
// what is no conversation here — Status, and a channel the account only
// follows, are dropped wherever they appear.
func chatAddress(session *Session, jid types.JID) (address string, ok bool) {
	jid = jid.ToNonAD()
	if jid.IsEmpty() || jid == types.StatusBroadcastJID {
		return "", false
	}
	if isChannel(jid) && !runsChannel(session, jid) {
		return "", false
	}
	if chatByJID(types.MessageSource{Chat: jid}) {
		return jid.String(), true
	}
	return canonicalUser(session, jid, types.JID{}), true
}

// viewChange shapes a change the account made to its own view of a chat, from
// the app-state event that announced it. ok is false for any other event, and
// for a lock mutation that names no chat.
func viewChange(session *Session, evt any) (room WebhookRoom, ok bool) {
	view := &roomView{}
	var chat types.JID
	var at time.Time
	var message string
	switch v := evt.(type) {
	case *events.Star:
		chat, at = v.ChatJID, v.Timestamp
		view.Starred = new(v.Action.GetStarred())
		source := types.MessageSource{
			Chat: v.ChatJID, Sender: v.SenderJID, IsFromMe: v.IsFromMe,
			IsGroup: v.ChatJID.Server == types.GroupServer,
		}
		author := session.Address
		if !v.IsFromMe {
			author = senderAddressFor(session, source)
		}
		message = externalID(session.Address, chatSegment(session, source), author, v.MessageID)
	case *events.Archive:
		chat, at = v.JID, v.Timestamp
		view.Archived = new(v.Action.GetArchived())
	case *events.Mute:
		chat, at = v.JID, v.Timestamp
		view.Muted = new(v.Action.GetMuted())
		// a mute "always" ends at -1
		if end := v.Action.GetMuteEndTimestamp(); v.Action.GetMuted() && end > 0 {
			view.Until = time.UnixMilli(end).UTC().Format(time.RFC3339)
		}
	case *events.Pin:
		chat, at = v.JID, v.Timestamp
		view.Pinned = new(v.Action.GetPinned())
	case *events.MarkChatAsRead:
		chat, at = v.JID, v.Timestamp
		view.Read = new(v.Action.GetRead())
	case *events.ClearChat:
		chat, at = v.JID, v.Timestamp
		view.Cleared = true
	case *events.DeleteChat:
		chat, at = v.JID, v.Timestamp
		view.Deleted = true
	case *events.LabelAssociationChat:
		chat, at = v.JID, v.Timestamp
		label := session.rooms.labelName(v.LabelID)
		if v.Action.GetLabeled() {
			view.Labels = &roomLabels{Added: []string{label}}
		} else {
			view.Labels = &roomLabels{Removed: []string{label}}
		}
	case *events.AppState:
		// The chat lock has no event of its own: it reaches us as the bare mutation,
		// indexed [lock, chat].
		if len(v.Index) < 2 || v.Index[0] != appstate.IndexLock || v.GetLockChatAction() == nil {
			return room, false
		}
		chat, _ = types.ParseJID(v.Index[1])
		at = time.UnixMilli(v.GetTimestamp())
		view.Locked = new(v.GetLockChatAction().GetLocked())
	default:
		return room, false
	}
	address, ok := chatAddress(session, chat)
	if !ok {
		return room, false
	}
	return WebhookRoom{
		Address:   address,
		View:      view,
		Message:   message,
		Timestamp: changedAt(at).Format(time.RFC3339),
	}, true
}

// viewChat is the chat a change to the account's view of a chat names, read off
// the event alone, for the rule to judge before the line is shaped: ok is false
// for an event that is no such change.
func viewChat(evt any) (types.JID, bool) {
	var chat types.JID
	switch v := evt.(type) {
	case *events.Star:
		chat = v.ChatJID
	case *events.Archive:
		chat = v.JID
	case *events.Mute:
		chat = v.JID
	case *events.Pin:
		chat = v.JID
	case *events.MarkChatAsRead:
		chat = v.JID
	case *events.ClearChat:
		chat = v.JID
	case *events.DeleteChat:
		chat = v.JID
	case *events.LabelAssociationChat:
		chat = v.JID
	case *events.AppState:
		if len(v.Index) < 2 || v.Index[0] != appstate.IndexLock || v.GetLockChatAction() == nil {
			return chat, false
		}
		chat, _ = types.ParseJID(v.Index[1])
	default:
		return chat, false
	}
	chat = chat.ToNonAD()
	return chat, !chat.IsEmpty() && chat != types.StatusBroadcastJID
}

// favoriteChanges reads the favorites mutation, which carries the whole list:
// each chat that came onto it or left it since the last one kept is a line. The
// first list a process sees has nothing to compare with and only sets the
// baseline. It answers the list too, which the handler keeps (keepFavorites) once
// the lines are written: lines that do not write are said again by the mutation
// tried again.
func favoriteChanges(session *Session, v *events.AppState) (rooms []WebhookRoom, list map[string]bool) {
	if len(v.Index) < 1 || v.Index[0] != appstate.IndexFavorites || v.GetFavoritesAction() == nil {
		return nil, nil
	}
	now := map[string]bool{}
	for _, favorite := range v.GetFavoritesAction().GetFavorites() {
		jid, err := types.ParseJID(favorite.GetID())
		if err != nil {
			continue
		}
		if address, ok := chatAddress(session, jid); ok {
			now[address] = true
		}
	}
	before, known := session.rooms.keptFavorites()
	if !known {
		return nil, now
	}
	at := changedAt(time.UnixMilli(v.GetTimestamp())).Format(time.RFC3339)
	for address := range now {
		if !before[address] {
			rooms = append(rooms, WebhookRoom{Address: address, View: &roomView{Favorite: new(true)}, Timestamp: at})
		}
	}
	for address := range before {
		if !now[address] {
			rooms = append(rooms, WebhookRoom{Address: address, View: &roomView{Favorite: new(false)}, Timestamp: at})
		}
	}
	return rooms, now
}

// blockChanges is a line in the direct chat of each contact the account blocked
// or unblocked. A blocklist that only says it changed, without the changes, names
// no chat and is no line.
func blockChanges(session *Session, v *events.Blocklist) []WebhookRoom {
	at := changedAt(time.Time{}).Format(time.RFC3339)
	var rooms []WebhookRoom
	for _, change := range v.Changes {
		address, ok := chatAddress(session, change.JID)
		if !ok {
			continue
		}
		blocked := change.Action == events.BlocklistChangeActionBlock
		rooms = append(rooms, WebhookRoom{Address: address, View: &roomView{Blocked: &blocked}, Timestamp: at})
	}
	return rooms
}

// pictureChange is a group's photo set or removed, by whoever did it. A person's
// own photo is no line: it is about them, not about a room.
func pictureChange(session *Session, v *events.Picture) (room WebhookRoom, ok bool) {
	if v.JID.Server != types.GroupServer {
		return room, false
	}
	room = WebhookRoom{
		Address:   v.JID.String(),
		Picture:   "set",
		Timestamp: changedAt(v.Timestamp).Format(time.RFC3339),
	}
	if v.Remove {
		room.Picture = "removed"
	}
	if !v.Author.IsEmpty() {
		by := personOf(session, v.Author, types.JID{}, "")
		room.By = &by
	}
	return room, true
}

// disappearingChange is a direct chat's message timer turned on or off, by
// whoever set it. A group's timer is the group's own change (GroupInfo) and its
// protocol message would only say it twice.
func disappearingChange(session *Session, evt *events.Message, pm *waE2E.ProtocolMessage) (room WebhookRoom, ok bool) {
	if pm.GetType() != waE2E.ProtocolMessage_EPHEMERAL_SETTING || evt.Info.IsGroup {
		return room, false
	}
	timer := pm.GetEphemeralExpiration()
	by := groupMember{Address: senderAddressFor(session, evt.Info.MessageSource)}
	return WebhookRoom{
		Address:      conversationAddressFor(session, evt.Info.MessageSource),
		By:           &by,
		Disappearing: &timer,
		Timestamp:    changedAt(evt.Info.Timestamp).Format(time.RFC3339),
	}, true
}

// pinChange is a message pinned in the chat for everyone in it, or unpinned, by
// whoever did it. The pin names its message in the pinner's frame, as a reaction
// does, and lasts as long as the pinner chose, said in the envelope's context.
func pinChange(session *Session, evt *events.Message, pin *waE2E.PinInChatMessage) (room WebhookRoom, ok bool) {
	var pinned bool
	switch pin.GetType() {
	case waE2E.PinInChatMessage_PIN_FOR_ALL:
		pinned = true
	case waE2E.PinInChatMessage_UNPIN_FOR_ALL:
	default:
		return room, false
	}
	key := pin.GetKey()
	by := personOf(session, evt.Info.Sender, evt.Info.SenderAlt, evt.Info.PushName)
	if evt.Info.IsFromMe {
		by = groupMember{Address: session.Address}
	}
	room = WebhookRoom{
		Address: conversationAddressFor(session, evt.Info.MessageSource),
		By:      &by,
		Pinned:  &pinned,
		Message: externalID(
			session.Address, chatSegment(session, evt.Info.MessageSource),
			keySender(
				session, evt.Info.MessageSource, authorSegment(session, evt.Info),
				key.GetFromMe(), key.GetParticipant(),
			),
			key.GetID(),
		),
		Timestamp: changedAt(evt.Info.Timestamp).Format(time.RFC3339),
	}
	if seconds := evt.Message.GetMessageContextInfo().GetMessageAddOnDurationInSecs(); pinned && seconds > 0 {
		room.Until = changedAt(evt.Info.Timestamp).Add(time.Duration(seconds) * time.Second).Format(time.RFC3339)
	}
	return room, true
}

// callKind reads an offer's media: a video call offers a video stream beside
// the audio.
func callKind(offer *events.CallOffer) string {
	if offer.Data != nil {
		if _, ok := offer.Data.GetOptionalChildByTag("video"); ok {
			return "video"
		}
	}
	return "audio"
}

// callChat is where a call is said: the group it rings in, else the direct chat
// with whoever placed it.
func callChat(session *Session, meta types.BasicCallMeta) string {
	if !meta.GroupJID.IsEmpty() {
		return meta.GroupJID.ToNonAD().String()
	}
	return canonicalUser(session, meta.CallCreator.ToNonAD(), meta.CallCreatorAlt)
}

// callChange follows a call from its offer to its end, and answers the line
// when it has one: ended, with how long it lasted from its answer; missed, when
// nobody answered; rejected; or a group call started, which rings nobody here
// and is said when it is offered. ok is false while a call is still ringing,
// and for the end of a call this process never saw offered. A call that ended is
// remembered until the handler hangs it up (callEnded), once its line is
// written, so a line tried again finds it.
func callChange(session *Session, evt any) (room WebhookRoom, ok bool) {
	memory := &session.rooms
	switch v := evt.(type) {
	case *events.CallOffer:
		memory.ring(v.CallID, ringing{
			chat:    callChat(session, v.BasicCallMeta),
			caller:  personOf(session, v.CallCreator.ToNonAD(), v.CallCreatorAlt, ""),
			kind:    callKind(v),
			offered: v.Timestamp,
		})
		return room, false
	case *events.CallAccept:
		memory.answer(v.CallID, v.Timestamp)
		return room, false
	case *events.CallTerminate:
		call, known := memory.call(v.CallID)
		if !known {
			return room, false
		}
		line := roomCall{State: "missed", Kind: call.kind}
		if !call.answered.IsZero() {
			line.State = "ended"
			line.Seconds = int(v.Timestamp.Sub(call.answered).Round(time.Second) / time.Second)
		}
		return WebhookRoom{
			Address:   call.chat,
			By:        &call.caller,
			Call:      &line,
			Timestamp: changedAt(v.Timestamp).Format(time.RFC3339),
		}, true
	case *events.CallReject:
		call, known := memory.call(v.CallID)
		if !known {
			call.chat = callChat(session, v.BasicCallMeta)
		}
		by := personOf(session, v.From.ToNonAD(), types.JID{}, "")
		return WebhookRoom{
			Address:   call.chat,
			By:        &by,
			Call:      &roomCall{State: "rejected", Kind: call.kind},
			Timestamp: changedAt(v.Timestamp).Format(time.RFC3339),
		}, true
	case *events.CallOfferNotice:
		by := personOf(session, v.CallCreator.ToNonAD(), v.CallCreatorAlt, "")
		return WebhookRoom{
			Address:   callChat(session, v.BasicCallMeta),
			By:        &by,
			Call:      &roomCall{State: "started", Kind: v.Media},
			Timestamp: changedAt(v.Timestamp).Format(time.RFC3339),
		}, true
	}
	return room, false
}

// callEnded is the id of the call an event ends, "" for one that ends none.
func callEnded(evt any) string {
	switch v := evt.(type) {
	case *events.CallTerminate:
		return v.CallID
	case *events.CallReject:
		return v.CallID
	}
	return ""
}

// roomLines is the room lines a call, a change to the account's view of a chat
// or a block says, as the handler shapes them before it judges them, changing
// nothing: what is lost when they do not write.
func roomLines(session *Session, evt any) []WebhookRoom {
	switch v := evt.(type) {
	case *events.Blocklist:
		return blockChanges(session, v)
	case *events.CallOffer, *events.CallAccept:
		return nil // a call ringing is no line, and ringing it again changes nothing
	case *events.CallTerminate, *events.CallReject, *events.CallOfferNotice:
		if room, ok := callChange(session, v); ok {
			return []WebhookRoom{room}
		}
		return nil
	}
	var rooms []WebhookRoom
	if room, ok := viewChange(session, evt); ok {
		rooms = append(rooms, room)
	}
	if v, ok := evt.(*events.AppState); ok {
		favorites, _ := favoriteChanges(session, v)
		rooms = append(rooms, favorites...)
	}
	return rooms
}

// historyView is the view a chat already had when the account was linked, read
// off the history sync: archived, muted while its mute lasts, pinned. ok is
// false for a chat with none of them, which says nothing.
func historyView(address string, conversation *waHistorySync.Conversation, now time.Time) (room WebhookRoom, ok bool) {
	view := &roomView{}
	if conversation.GetArchived() {
		view.Archived = new(true)
	}
	// seconds; a mute "always" ends past any date a clock reads
	if end := conversation.GetMuteEndTime(); end > uint64(now.Unix()) {
		view.Muted = new(true)
		if end < uint64(store.MutedForever.Unix()) {
			view.Until = time.Unix(int64(end), 0).UTC().Format(time.RFC3339)
		}
	}
	if conversation.GetPinned() > 0 {
		view.Pinned = new(true)
	}
	if view.Archived == nil && view.Muted == nil && view.Pinned == nil {
		return room, false
	}
	at := now
	if ts := conversation.GetConversationTimestamp(); ts > 0 {
		at = time.Unix(int64(ts), 0)
	}
	return WebhookRoom{Address: address, View: view, Timestamp: at.UTC().Format(time.RFC3339)}, true
}

// silences is whether a line is the news that the chat was archived or muted,
// or no longer is. Such a line carries no marks: it would hide itself.
func silences(room WebhookRoom) bool {
	return room.View != nil && (room.View.Archived != nil || room.View.Muted != nil)
}

// postRoom posts a room's line on the rooms feed, named as the room is named
// now. A rename keeps the subject it replaces as Was before the new one is
// noted, so the messages after it carry the name it now has. It answers the
// error of a line not written.
func (m *Manager) postRoom(session *Session, room WebhookRoom) error {
	if session.Address == "" {
		return nil // still pairing
	}
	chat, err := types.ParseJID(room.Address)
	group := err == nil && chat.Server == types.GroupServer
	switch {
	case room.Renamed:
		if was := session.groupName(room.Address); was != room.Name {
			room.Was = was
		}
	case room.Name == "" && group:
		room.Name = session.groupName(room.Address)
	case room.Name == "" && err == nil && isChannel(chat):
		room.Name = session.channelName(room.Address)
	case room.Name == "" && session.Client != nil && session.Client.Store != nil:
		// a direct chat is its peer, and the peer's name names it
		room.Name, _ = contactName(session, room.Address, "")
	}
	room.Broadcast = err == nil && isChannel(chat)
	if group {
		session.noteGroupName(room.Address, room.Name)
		// read after the rename has kept the subject it replaces
		if facts, ok := groupOf(session, chat); ok {
			stampRoom(session, &room, facts)
			if room.Name == "" {
				room.Name = session.groupName(room.Address)
			}
		}
	}
	if !silences(room) {
		room.Muted, room.Archived = chatMarks(session, addressJID(room.Address), time.Now())
	}
	batch := WebhookBatch{OrganizationAddress: session.Address, Rooms: []WebhookRoom{room}}
	if err := m.outbox.Deliver(session, batch); err != nil {
		return fmt.Errorf("post room line for %s: %w", room.Address, err)
	}
	return nil
}

func (r *roomMemory) ring(id string, call ringing) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.calls == nil {
		r.calls = make(map[string]ringing)
	}
	for old, c := range r.calls {
		if call.offered.Sub(c.offered) > CALL_MEMORY {
			delete(r.calls, old)
		}
	}
	r.calls[id] = call
}

func (r *roomMemory) answer(id string, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if call, ok := r.calls[id]; ok && call.answered.IsZero() {
		call.answered = at
		r.calls[id] = call
	}
}

// call is a call offered and not yet hung up.
func (r *roomMemory) call(id string) (ringing, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	call, ok := r.calls[id]
	return call, ok
}

func (r *roomMemory) hangUp(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.calls, id)
}

// noteLabel keeps a label's name, or forgets a deleted one; labelName answers
// it, or the label's id when no edit has named it this process lifetime — the
// labels a chat had at linking are named by the full sync, which says nothing.
func (r *roomMemory) noteLabel(id, name string, deleted bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.labels == nil {
		r.labels = make(map[string]string)
	}
	if deleted || name == "" {
		delete(r.labels, id)
		return
	}
	r.labels[id] = name
}

func (r *roomMemory) labelName(id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if name, ok := r.labels[id]; ok {
		return name
	}
	return id
}

// keptFavorites is the favorites list last kept; known is false when there was
// none. keepFavorites keeps a list, nil keeping none.
func (r *roomMemory) keptFavorites() (list map[string]bool, known bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.favorites, r.favorites != nil
}

func (r *roomMemory) keepFavorites(list map[string]bool) {
	if list == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.favorites = list
}
