package main

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// History requests (API.md, History). WhatsApp keeps a chat's history on the
// account's phone, so a consumer's request for it is served through the phone,
// best effort (history.request: "before_message"): the bridge asks the phone for
// the messages before the chat's anchor (chats.go), the newest message it has
// seen there, and then before the oldest message each answer brought, until the
// request reaches its since, its count, or the chat's start. The phone answers
// with an on-demand history sync, kept and imported as every sync is (intake.go)
// and routed here by its chat: what the rule admits is posted as history batches
// that name the request, and a history_done word ends it. An ask the phone leaves
// unanswered for HISTORY_NO_ANSWER ends it with no_answer.
//
// One request runs in a chat at a time. The requests running live in memory; each
// is also kept in bridge_history_requests, so that one a process stopped in the
// middle of ends at the next start with no_answer, saying how many of its messages
// came: the ask it was waiting on was the stopped process's, and the consumer asks
// again from what it holds.

// HISTORY_ASK is how many messages one ask asks the phone for: whatsmeow's advice.
const HISTORY_ASK = 50

// HISTORY_NO_ANSWER is how long an ask goes unanswered before its request ends
// with no_answer: the phone is offline, or will not say.
const HISTORY_NO_ANSWER = 2 * time.Minute

// HISTORY_SWEEP is how often the requests running are looked at for an ask the
// phone left unanswered.
const HISTORY_SWEEP = 10 * time.Second

// The reasons a request ends for, history_done's reason.
const (
	doneSince    = "since"     // its since was reached
	doneStart    = "start"     // the chat's first message was
	doneCount    = "count"     // its count was
	doneNoAnswer = "no_answer" // the phone did not answer an ask in time
	// WhatsApp refused an ask, or the rule refuses the chat by the time an answer
	// comes: nothing of it is posted.
	doneRefused = "refused"
)

// errInFlight is a request on a chat that already has one running.
var errInFlight = errors.New("a history request is running on this chat")

// historyRequest is one request running: what it asks for, what came of it, and
// the ask the phone has yet to answer.
type historyRequest struct {
	id      string
	session *Session
	chat    string // the chat's address, as its record names it
	since   time.Time
	count   int // 0: no count
	// Guarded by historyRequests.mu from here on.
	messages int        // messages posted
	before   chatAnchor // the message the next ask asks before
	// The messages of before's second already taken: an answer's messages
	// newer than before are never taken, so these are all it could repeat.
	seen    map[string]bool
	askID   string    // the ask's message id, once it went
	askedAt time.Time // when the ask out went; zero while none is
	ended   string    // the reason it ended for, once it has
	owed    bool      // its history_done failed to write, and the sweep writes it
}

// historyRequests are the requests running, by session and chat.
type historyRequests struct {
	mu      sync.Mutex
	running map[string]*historyRequest
}

func requestKey(session *Session, chat string) string {
	return session.key().String() + " " + chat
}

// createHistoryRequests makes the table each request running is kept in, so that
// a restart ends it.
func createHistoryRequests(ctx context.Context, db *sql.DB) error {
	for _, statement := range []string{
		`create table if not exists bridge_history_requests (
			id         text primary key,
			session    text not null,
			chat       text not null,
			messages   integer not null default 0,
			started_at bigint not null
		)`,
		`create index if not exists bridge_history_requests_session on bridge_history_requests (session)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

// historyRoutes registers the history family on the session's routes.
func (s *Server) historyRoutes(session *http.ServeMux) {
	session.HandleFunc("POST /sessions/{session}/chats/{chat}/history", s.auth(s.handleHistoryRequest))
	session.HandleFunc("GET /sessions/{session}/chats/{chat}/messages", s.auth(s.handleChatMessages))
}

// handleChatMessages is GET /sessions/{session}/chats/{chat}/messages: WhatsApp
// keeps no history to read a page of, so it is unsupported, naming the capability
// that says so.
func (s *Server) handleChatMessages(w http.ResponseWriter, r *http.Request) {
	contract2Route(r)
	apiError(w, r, http.StatusNotImplemented, "unsupported",
		"WhatsApp keeps a chat's history on the phone: ask for it with POST …/history", map[string]any{"capability": "history.read"})
}

// handleHistoryRequest is POST /sessions/{session}/chats/{chat}/history
// {since, count}: it asks the phone for the chat's history before its anchor and
// answers 202 {request} at once; the messages and the history_done word follow on
// the stream. A chat the rule refuses is 409 outside_filter, one with no anchor
// 409 no_anchor, one with a request running 409 in_flight.
func (s *Server) handleHistoryRequest(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, true)
	if session == nil {
		return
	}
	var body struct {
		Since *time.Time `json:"since"`
		Count *int       `json:"count"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, r, http.StatusBadRequest, "bad_request", "the request cannot be read: "+err.Error(), nil)
		return
	}
	var (
		since time.Time
		count int
	)
	if body.Since != nil {
		since = *body.Since
	}
	if body.Count != nil {
		count = *body.Count
		if count <= 0 {
			apiError(w, r, http.StatusUnprocessableEntity, "invalid", "count is a number of messages, at least 1", nil)
			return
		}
	}
	if since.IsZero() && count == 0 {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", "a history request names since, count or both", nil)
		return
	}

	raw := r.PathValue("chat")
	chat, ok := pathChat(raw)
	if !ok {
		apiError(w, r, http.StatusBadRequest, "bad_request",
			fmt.Sprintf("%q is no chat: digits, <lid>@lid, or a group's, a list's or a channel's JID", raw), nil)
		return
	}
	verdict, err := s.manager.judgeChat(session, chat, types.JID{}, lineTraffic)
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", "the session's rule cannot be read: "+err.Error(), nil)
		return
	}
	if !verdict.admits() {
		apiError(w, r, http.StatusConflict, "outside_filter",
			fmt.Sprintf("%s is outside session %s's filter: watch it first", raw, session.key()), nil)
		return
	}
	address, anchor, err := s.manager.anchorOf(session, chat)
	if errors.Is(err, errNoAnchor) {
		apiError(w, r, http.StatusConflict, "no_anchor",
			"the bridge has seen no message in "+raw+" to ask the phone from: ask again after its next message", nil)
		return
	}
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}

	req, err := s.manager.startRequest(r.Context(), session, address, anchor, since, count)
	if errors.Is(err, errInFlight) {
		apiError(w, r, http.StatusConflict, "in_flight", "a history request is running on "+raw, nil)
		return
	}
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	if !since.IsZero() && anchor.at.Before(since) {
		// every message before the anchor is older than since: nothing to ask for
		s.manager.endRequest(req, doneSince)
	} else if err := s.manager.ask(r.Context(), req); err != nil {
		s.manager.dropRequest(req)
		sendError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"request": req.id})
}

// pathChat reads {chat}: a chat as its items name it (a number's digits,
// `<lid>@lid`, a group's, a list's or a channel's JID), or a person's JID; ok is
// false for what names no chat.
func pathChat(raw string) (types.JID, bool) {
	if number := strings.TrimPrefix(raw, "+"); number != "" && digitsOf(number) == number {
		return types.NewJID(number, types.DefaultUserServer), true
	}
	jid, err := types.ParseJID(raw)
	if err != nil || jid.User == "" {
		return types.JID{}, false
	}
	jid = jid.ToNonAD()
	switch jid.Server {
	case types.DefaultUserServer, types.HiddenUserServer, types.GroupServer, types.NewsletterServer:
		return jid, true
	case types.BroadcastServer:
		return jid, jid != types.StatusBroadcastJID
	}
	return types.JID{}, false
}

// anchorOf is a chat's anchor, and the address its record is kept under: the
// chat's address as its items name it, else a direct chat's other spelling, its
// number or its LID, which the record may have been made under before the bridge
// knew both.
func (m *Manager) anchorOf(session *Session, chat types.JID) (string, chatAnchor, error) {
	var addresses []string
	if address, _, ok := seenAddress(session, chat, types.JID{}); ok {
		addresses = append(addresses, address)
	}
	if item, err := session.filterChat(chat, types.JID{}, lineTraffic); err == nil {
		addresses = append(addresses, item.refs...)
	}
	for _, address := range addresses {
		anchor, err := m.chatAnchorOf(session, address)
		if errors.Is(err, errNoAnchor) {
			continue
		}
		return address, anchor, err
	}
	return "", chatAnchor{}, errNoAnchor
}

// startRequest makes a request on a chat, kept so that a restart ends it, or
// answers errInFlight when the chat has one running. A request whose session the
// bridge no longer holds is not running: it ends with no_answer, and a pairing
// again of the number makes its own.
func (m *Manager) startRequest(
	ctx context.Context, session *Session, chat string, anchor chatAnchor, since time.Time, count int,
) (*historyRequest, error) {
	req := &historyRequest{
		id: randomID(), session: session, chat: chat, since: since, count: count,
		before: anchor, seen: map[string]bool{anchor.id: true},
	}
	key := requestKey(session, chat)
	m.requests.mu.Lock()
	stale := m.requests.running[key]
	if stale != nil && m.holds(stale.session) {
		m.requests.mu.Unlock()
		return nil, errInFlight
	}
	if m.requests.running == nil {
		m.requests.running = make(map[string]*historyRequest)
	}
	m.requests.running[key] = req
	m.requests.mu.Unlock()
	if stale != nil {
		m.endRequest(stale, doneNoAnswer)
	}

	if _, err := m.store.DB.ExecContext(ctx, `
		insert into bridge_history_requests (id, session, chat, messages, started_at) values ($1, $2, $3, 0, $4)`,
		req.id, session.key().String(), chat, m.now().UnixMilli()); err != nil {
		m.dropRequest(req)
		return nil, fmt.Errorf("keep the request: %w", err)
	}
	return req, nil
}

// ask sends the request's next ask to the account's phone: the HISTORY_ASK
// messages before the one it holds. Its clock runs from before the ask goes.
func (m *Manager) ask(ctx context.Context, req *historyRequest) error {
	m.requests.mu.Lock()
	before := req.before
	req.askID, req.askedAt = "", m.now()
	m.requests.mu.Unlock()

	if req.session.Client == nil {
		return whatsmeow.ErrNotConnected
	}
	chat, err := types.ParseJID(before.chat)
	if err != nil {
		return fmt.Errorf("the anchor's chat %q: %w", before.chat, err)
	}
	message := req.session.Client.BuildHistorySyncRequest(&types.MessageInfo{
		MessageSource: types.MessageSource{Chat: chat, IsFromMe: before.fromMe},
		ID:            before.id,
		Timestamp:     before.at,
	}, HISTORY_ASK)
	// a peer message, to the account's own phone (Client.SendPeerMessage)
	own := types.NewJID(req.session.Address, types.DefaultUserServer)
	sent, err := m.wireOf(req.session).SendMessage(ctx, own, message, whatsmeow.SendRequestExtra{Peer: true})
	if err != nil {
		return err
	}
	m.requests.mu.Lock()
	req.askID = sent.ID
	m.requests.mu.Unlock()
	return nil
}

// endRequest ends a request for reason with its history_done word, once: a
// request another end got to first keeps that one's reason. A word not written is
// owed, and the sweep writes it.
func (m *Manager) endRequest(req *historyRequest, reason string) {
	m.requests.mu.Lock()
	if req.ended != "" {
		m.requests.mu.Unlock()
		return
	}
	req.ended, req.askedAt = reason, time.Time{}
	m.requests.mu.Unlock()
	m.writeDone(req)
}

// writeDone writes an ended request's history_done word, and lets the request go;
// a word not written is owed.
func (m *Manager) writeDone(req *historyRequest) {
	m.requests.mu.Lock()
	extra := map[string]any{"request": req.id, "chat": req.chat, "messages": req.messages, "reason": req.ended}
	m.requests.mu.Unlock()
	if err := m.writeWord(req.session, req.session.word("history_done", extra)); err != nil {
		m.log.Errorf("History request %s of %s ended (%s), and its history_done not written, again in %s: %v",
			req.id, req.session.key(), extra["reason"], HISTORY_SWEEP, err)
		m.requests.mu.Lock()
		req.owed = true
		m.requests.mu.Unlock()
		return
	}
	m.log.Infof("History request %s of %s in %s ended (%s): %d message(s)",
		req.id, req.session.key(), req.chat, extra["reason"], extra["messages"])
	m.dropRequest(req)
}

// dropRequest lets a request go: its chat takes another.
func (m *Manager) dropRequest(req *historyRequest) {
	m.requests.mu.Lock()
	req.owed = false
	if key := requestKey(req.session, req.chat); m.requests.running[key] == req {
		delete(m.requests.running, key)
	}
	m.requests.mu.Unlock()
	if _, err := m.store.DB.Exec(`delete from bridge_history_requests where id = $1`, req.id); err != nil {
		m.log.Warnf("Drop history request %s of %s failed, ended again at the next start: %v", req.id, req.session.key(), err)
	}
}

// requestState is a request as the sweep reads it.
type requestState struct {
	req     *historyRequest
	askedAt time.Time
	ended   string
	owed    bool
}

// sweepRequests ends with no_answer each request whose ask the phone left
// unanswered for HISTORY_NO_ANSWER, or whose session ended, and writes the
// history_done each ended one still owes. An answer kept and not yet imported is
// an answer: a request waits for it, whatever the clock says.
func (m *Manager) sweepRequests() {
	now := m.now()
	m.requests.mu.Lock()
	states := make([]requestState, 0, len(m.requests.running))
	for _, req := range m.requests.running {
		states = append(states, requestState{req: req, askedAt: req.askedAt, ended: req.ended, owed: req.owed})
	}
	m.requests.mu.Unlock()

	waiting := map[*Session]bool{}
	for _, state := range states {
		req := state.req
		switch {
		case state.owed:
			m.requests.mu.Lock()
			owed := req.owed
			req.owed = false // one writer at a time
			m.requests.mu.Unlock()
			if owed {
				m.writeDone(req)
			}
		case state.ended != "":
		case !m.holds(req.session):
			// its session ended or was paired again: nothing answers its asks now
			m.endRequest(req, doneNoAnswer)
		case state.askedAt.IsZero() || now.Sub(state.askedAt) < HISTORY_NO_ANSWER:
		default:
			pending, known := waiting[req.session]
			if !known {
				var err error
				if pending, err = m.answerPending(req.session); err != nil {
					m.log.Warnf("Read the history kept for %s failed, its requests wait: %v", req.session.key(), err)
					pending = true
				}
				waiting[req.session] = pending
			}
			if !pending {
				m.endRequest(req, doneNoAnswer)
			}
		}
	}
}

// sweepRequestsBehind sweeps the requests every HISTORY_SWEEP, for the process's
// life.
func (m *Manager) sweepRequestsBehind() {
	ticker := time.NewTicker(HISTORY_SWEEP)
	defer ticker.Stop()
	for range ticker.C {
		m.sweepRequests()
	}
}

// answerPending is whether an on-demand sync, the phone's answer to an ask, is
// kept for the session and not imported yet.
func (m *Manager) answerPending(session *Session) (bool, error) {
	rows, err := m.store.DB.Query(`select notification from bridge_history_pending where address = $1`, session.key().String())
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			data  []byte
			notif waE2E.HistorySyncNotification
		)
		if err := rows.Scan(&data); err != nil {
			return false, err
		}
		if proto.Unmarshal(data, &notif) == nil && notif.GetSyncType() == waE2E.HistorySyncType_ON_DEMAND {
			return true, nil
		}
	}
	return false, rows.Err()
}

// endRequestsLeft ends the requests a previous process left running with
// no_answer: their asks were its, and nothing here waits on them. A session the
// bridge no longer holds hears nothing of its own.
func (m *Manager) endRequestsLeft(ctx context.Context) error {
	type leftRequest struct {
		id, session, chat string
		messages          int
	}
	rows, err := m.store.DB.QueryContext(ctx, `select id, session, chat, messages from bridge_history_requests`)
	if err != nil {
		return err
	}
	var left []leftRequest
	for rows.Next() {
		var req leftRequest
		if err := rows.Scan(&req.id, &req.session, &req.chat, &req.messages); err != nil {
			rows.Close()
			return err
		}
		left = append(left, req)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, req := range left {
		key, _ := parseSessionKey(req.session)
		if session := m.Get(key); session != nil {
			extra := map[string]any{"request": req.id, "chat": req.chat, "messages": req.messages, "reason": doneNoAnswer}
			if err := m.writeWord(session, session.word("history_done", extra)); err != nil {
				m.log.Errorf("History request %s left running by the last process not ended, again at the next start: %v", req.id, err)
				continue
			}
		}
		if _, err := m.store.DB.ExecContext(ctx, `delete from bridge_history_requests where id = $1`, req.id); err != nil {
			m.log.Warnf("Drop history request %s failed: %v", req.id, err)
		}
	}
	return nil
}

// answerHistory posts an on-demand history sync, the phone's answer to an ask,
// to the requests it answers: each conversation is judged by its chat, as every
// history is, and seen; one with a request running there is posted to it. One
// with none (an answer that came too late, or to the last process) is seen and
// left. An answer that names its ask and holds nothing of the request's chat
// says the chat starts there.
func (m *Manager) answerHistory(session *Session, notif *waE2E.HistorySyncNotification, data *waHistorySync.HistorySync) error {
	answered := map[*historyRequest]bool{}
	for _, conversation := range data.GetConversations() {
		chat, err := types.ParseJID(conversation.GetID())
		if err != nil || chat == types.StatusBroadcastJID {
			continue
		}
		verdict, err := m.admit(session, historySighting(conversation, chat))
		if err != nil {
			return err
		}
		req := m.requestOf(session, conversation, chat)
		if req == nil {
			m.log.Infof("History of %s in %s came with no request running there: %d message(s) left",
				session.key(), conversation.GetID(), len(conversation.GetMessages()))
			continue
		}
		answered[req] = true
		if !verdict.admits() || (isChannel(chat) && !runsChannel(session, chat)) {
			m.endRequest(req, doneRefused)
			continue
		}
		if err := m.postAnswer(session, req, conversation, chat); err != nil {
			return err
		}
	}
	if id := notif.GetPeerDataRequestSessionID(); id != "" {
		m.requests.mu.Lock()
		var named *historyRequest
		for _, req := range m.requests.running {
			if req.session == session && req.askID == id && req.ended == "" {
				named = req
			}
		}
		m.requests.mu.Unlock()
		if named != nil && !answered[named] {
			m.endRequest(named, doneStart)
		}
	}
	return nil
}

// requestOf is the request running in a conversation's chat: by the chat's
// address, as its record names it, or by the chat its asks name.
func (m *Manager) requestOf(session *Session, conversation *waHistorySync.Conversation, chat types.JID) *historyRequest {
	address, _, _ := seenAddress(session, chat, conversationAlt(conversation, chat))
	asked := chat.ToNonAD().String()
	m.requests.mu.Lock()
	defer m.requests.mu.Unlock()
	if req := m.requests.running[requestKey(session, address)]; req != nil && req.ended == "" {
		return req
	}
	for _, req := range m.requests.running {
		if req.session == session && req.ended == "" && req.before.chat == asked {
			return req
		}
	}
	return nil
}

// postAnswer posts what an answer brings a request, newest first back to its
// since and up to its count, as history batches that name it, oldest first, its
// media fetched as live traffic's are; then asks again before the oldest message
// that came, or ends the request. A batch not written answers its error, the
// request as it was: the sync is imported again, and what was posted is posted
// again, which the consumer deduplicates by external id.
func (m *Manager) postAnswer(session *Session, req *historyRequest, conversation *waHistorySync.Conversation, chat types.JID) error {
	m.requests.mu.Lock()
	before, posted, seen := req.before, req.messages, maps.Clone(req.seen)
	m.requests.mu.Unlock()

	// what came before the message asked from, newest first
	var older []*waWeb.WebMessageInfo
	for _, msg := range conversation.GetMessages() {
		web := msg.GetMessage()
		id := web.GetKey().GetID()
		at := time.Unix(int64(web.GetMessageTimestamp()), 0)
		if id == "" || seen[id] || at.After(before.at) {
			continue
		}
		seen[id] = true
		older = append(older, web)
	}
	slices.SortStableFunc(older, func(a, b *waWeb.WebMessageInfo) int {
		return cmp.Compare(b.GetMessageTimestamp(), a.GetMessageTimestamp())
	})

	if chat.Server == types.GroupServer && len(older) > 0 {
		m.readGroups(session)
	}
	reason := ""
	if len(older) == 0 {
		reason = doneStart
	}
	var (
		lines [][]WebhookMessage
		rooms []WebhookRoom
		came  int
	)
	for _, web := range older {
		if !req.since.IsZero() && time.Unix(int64(web.GetMessageTimestamp()), 0).Before(req.since) {
			reason = doneSince
			break
		}
		if req.count > 0 && posted+came >= req.count {
			reason = doneCount
			break
		}
		rows, room := m.historyLine(session, conversation, chat, web, true)
		switch {
		case room != nil:
			rooms = append(rooms, *room)
		case len(rows) > 0:
			lines = append(lines, rows)
			came++
		}
	}
	if reason == "" && req.count > 0 && posted+came >= req.count {
		reason = doneCount
	}

	batch := WebhookBatch{OrganizationAddress: session.Address, History: true, Request: req.id, Rooms: rooms}
	for i := len(lines) - 1; i >= 0; i-- {
		batch.Messages = append(batch.Messages, lines[i]...)
		if len(batch.Messages) >= historyBatchSize {
			if err := m.outbox.Deliver(session, batch); err != nil {
				return fmt.Errorf("post request %s's history: %w", req.id, err)
			}
			batch = WebhookBatch{OrganizationAddress: session.Address, History: true, Request: req.id}
		}
	}
	if len(batch.Messages) > 0 || len(batch.Rooms) > 0 {
		if err := m.outbox.Deliver(session, batch); err != nil {
			return fmt.Errorf("post request %s's history: %w", req.id, err)
		}
	}

	m.requests.mu.Lock()
	req.messages += came
	if reason == "" {
		oldest := older[len(older)-1]
		req.before = chatAnchor{
			id: oldest.GetKey().GetID(), chat: before.chat, fromMe: oldest.GetKey().GetFromMe(),
			at: time.Unix(int64(oldest.GetMessageTimestamp()), 0),
		}
		req.seen = map[string]bool{}
		for _, web := range older {
			if web.GetMessageTimestamp() == oldest.GetMessageTimestamp() {
				req.seen[web.GetKey().GetID()] = true
			}
		}
	}
	messages := req.messages
	m.requests.mu.Unlock()
	if _, err := m.store.DB.Exec(`update bridge_history_requests set messages = $2 where id = $1`, req.id, messages); err != nil {
		m.log.Warnf("Count the messages of history request %s failed: %v", req.id, err)
	}

	if reason != "" {
		m.endRequest(req, reason)
		return nil
	}
	if err := m.ask(context.Background(), req); err != nil {
		m.log.Warnf("Ask again for history request %s of %s failed: %v", req.id, session.key(), err)
		if transientSendError(err) {
			m.endRequest(req, doneNoAnswer)
		} else {
			m.endRequest(req, doneRefused)
		}
	}
	return nil
}
