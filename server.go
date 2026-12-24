package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"golang.org/x/text/unicode/norm"
	"google.golang.org/protobuf/proto"
)

// Server accepts server-to-server calls from whatsapp-web-dispatcher
// (/dispatch) and whatsapp-web-management (/sessions...). The UI never talks
// to the bridge directly.
type Server struct {
	cfg     *Config
	manager *Manager
	log     waLog.Logger

	// The idempotency keys of the dispatches this process is sending
	// (dispatches.go).
	keys dispatchKeys
}

func NewServer(cfg *Config, manager *Manager, log waLog.Logger) *Server {
	return &Server{cfg: cfg, manager: manager, log: log}
}

// routes is the whole HTTP surface. A route under a session,
// /sessions/{session}/<leaf>, overlaps /sessions/pending/{id} on the path
// "/sessions/pending/<leaf>", and the mux refuses to register two patterns
// neither of which is the more specific. So the session's routes are one family
// with a mux of their own, reached through a single pattern that every pairing
// route is more specific than; within it no pairing route competes.
func (s *Server) routes() http.Handler {
	session := http.NewServeMux()
	session.HandleFunc("POST /sessions/{session}/pull", s.auth(s.handlePull))
	session.HandleFunc("GET /sessions/{session}/media/{id}", s.auth(s.handleMedium))
	session.HandleFunc("GET /sessions/{session}/filter", s.auth2(s.handleFilter))
	session.HandleFunc("PUT /sessions/{session}/filter", s.auth2(s.handleWriteFilter))
	s.readRoutes(session)
	s.chatRoutes(session)
	s.historyRoutes(session)
	session.HandleFunc("POST /sessions/{session}/dispatch", s.auth2(s.handleSessionDispatch))
	session.HandleFunc("POST /sessions/{session}/start", s.auth2(s.handleStart))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /capabilities", s.auth2(s.handleCapabilities))
	mux.HandleFunc("POST /dispatch", s.auth(s.handleDispatch))
	mux.HandleFunc("POST /sessions", s.auth(s.handleCreateSession))
	mux.HandleFunc("GET /sessions", s.auth2(s.handleSessions))
	mux.HandleFunc("POST /sessions/import", s.auth2(s.handleImport))
	mux.HandleFunc("GET /sessions/pending/{id}", s.auth(s.handlePendingState))
	mux.HandleFunc("POST /sessions/pending/{id}", s.auth2(s.handlePairingStep))
	mux.HandleFunc("GET /sessions/{session}", s.auth(s.handleSessionStatus))
	mux.HandleFunc("PATCH /sessions/{session}", s.auth2(s.handleSessionUpdate))
	mux.HandleFunc("DELETE /sessions/{session}", s.auth(s.handleLogout))
	mux.Handle("/sessions/{session}/{leaf...}", session)
	mux.HandleFunc("GET /contacts/{address}", s.auth(s.handleContacts))
	mux.HandleFunc("GET /profiles/{address}/{peer}", s.auth(s.handleProfile))
	mux.HandleFunc("GET /groups/{address}", s.auth(s.handleGroups))
	mux.HandleFunc("POST /groups/{address}", s.auth(s.handleCreateGroup))
	mux.HandleFunc("GET /groups/{address}/{group}", s.auth(s.handleGroup))
	mux.HandleFunc("PATCH /groups/{address}/{group}", s.auth(s.handleRenameGroup))
	mux.HandleFunc("DELETE /groups/{address}/{group}", s.auth(s.handleLeaveGroup))
	mux.HandleFunc("POST /groups/{address}/{group}/members", s.auth(s.handleAddMembers))
	mux.HandleFunc("DELETE /groups/{address}/{group}/members", s.auth(s.handleRemoveMembers))
	return withContract(mux)
}

func (s *Server) ListenAndServe() error {
	ln, err := listen(s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.log.Infof("Listening on %s", s.cfg.ListenAddr)
	return http.Serve(ln, s.routes())
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// A panic would otherwise kill the connection with no response —
		// the dispatcher reads that as a network (transient) error. Answer
		// 500 instead: still transient, but logged and well-formed.
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Errorf("panic in %s %s: %v\n%s", r.Method, r.URL.Path, rec, debug.Stack())
				apiError(w, r, http.StatusInternalServerError, "", fmt.Sprintf("panic: %v", rec), nil)
			}
		}()

		if _, keyed := parseSessionKey(r.PathValue("session")); keyed {
			contract2Route(r) // contract 1 names a session by its number alone
		}
		if !bearerMatches(r.Header.Get("Authorization"), s.cfg.BridgeToken) {
			apiError(w, r, http.StatusUnauthorized, "unauthorized", "unauthorized", nil)
			return
		}
		next(w, r)
	}
}

// auth2 is auth for a route of contract 2's own, which answers in contract 2's
// words whatever the request says: a bearer it refuses too, in JSON.
func (s *Server) auth2(next http.HandlerFunc) http.HandlerFunc {
	authed := s.auth(next)
	return func(w http.ResponseWriter, r *http.Request) {
		contract2Route(r)
		authed(w, r)
	}
}

// bearerMatches compares the Authorization header with the bridge's token in
// constant time: both are hashed first, so neither the length nor any prefix of
// the token shows in how long a refusal takes.
func bearerMatches(header, token string) bool {
	got := sha256.Sum256([]byte(header))
	want := sha256.Sum256([]byte("Bearer " + token))
	return subtle.ConstantTimeCompare(got[:], want[:]) == 1
}

// session answers the session a route names (resolve), one whose keys open: a
// locked session's calls answer 503 keys_unavailable, since nothing it does runs
// without them. Its stream and its state are read through resolve.
func (s *Server) session(w http.ResponseWriter, r *http.Request, ref string) (*Session, bool) {
	session, ok := s.resolve(w, r, ref)
	if ok && session != nil && session.locked.Load() {
		apiError(w, r, http.StatusServiceUnavailable, "keys_unavailable",
			"session "+ref+" is locked: its keys do not open, and the bridge tries them again every 5 minutes", nil)
		return nil, false
	}
	return session, ok
}

// resolve answers the session a route names (Manager.Resolve): by its key, a
// route of contract 2's own, or by its number alone, contract 1's. ok is false
// once the refusal is written, for a number two owners hold. An unknown session
// is nil and ok, for the route to refuse in its own words.
func (s *Server) resolve(w http.ResponseWriter, r *http.Request, ref string) (*Session, bool) {
	if _, keyed := parseSessionKey(ref); keyed {
		contract2Route(r)
	}
	session, err := s.manager.Resolve(ref)
	if err != nil {
		apiError(w, r, http.StatusConflict, "ambiguous_session", err.Error(), nil)
		return nil, false
	}
	return session, true
}

// streamOf answers the stream a pull or a medium names, by the session's key,
// and the session that feeds it, nil when none does any more. Named by its number
// alone, the stream is the one session's of the number; with no session left,
// it is what one left: one owner's, or what a bridge before keys kept under the
// number. ok is false once the refusal is written, for a number two owners hold
// or left a stream in.
func (s *Server) streamOf(w http.ResponseWriter, r *http.Request) (string, *Session, bool) {
	ref := r.PathValue("session")
	session, ok := s.resolve(w, r, ref)
	if !ok {
		return "", nil, false
	}
	if session != nil {
		return session.key().String(), session, true
	}
	if _, keyed := parseSessionKey(ref); keyed {
		return ref, nil, true
	}
	keys, err := s.manager.stream.Keys(r.Context(), ref)
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return "", nil, false
	}
	switch len(keys) {
	case 0:
		return ref, nil, true
	case 1:
		return keys[0], nil, true
	}
	apiError(w, r, http.StatusConflict, "ambiguous_session",
		fmt.Sprintf("%s: %d sessions of %s left a stream, name one as %s@<owner>", errAmbiguousSession, len(keys), ref, ref), nil)
	return "", nil, false
}

// sendErrorStatus maps a failed WhatsApp request onto the dispatcher's
// transient/permanent split. Only what clears on its own is 503 — the
// connection, a timeout, WhatsApp saying it is busy — and the dispatch cron
// retries it; everything else is 422 and the dispatcher stamps the row failed,
// since the same request fails the same way again (mirrors whatsapp-dispatcher,
// where unknown Meta codes default to permanent). 503 rather than 502: a proxy
// in front of the bridge can swap an origin 502 for its own error page, and the
// row would record that page instead of the reason.
func sendErrorStatus(err error) int {
	if transientSendError(err) {
		return http.StatusServiceUnavailable
	}
	return http.StatusUnprocessableEntity
}

func transientSendError(err error) bool {
	for _, transient := range []error{
		whatsmeow.ErrNotConnected,
		whatsmeow.ErrIQTimedOut,
		whatsmeow.ErrMessageTimedOut,
		socket.ErrSocketClosed,
		context.DeadlineExceeded,
		context.Canceled,
	} {
		if errors.Is(err, transient) {
			return true
		}
	}
	var disconnected *whatsmeow.DisconnectedError
	if errors.As(err, &disconnected) {
		return true
	}
	var iq *whatsmeow.IQError
	if errors.As(err, &iq) {
		switch iq.Code {
		case 419, 429, 500, 503, 530: // resource-limit, rate-overlimit, server errors
			return true
		}
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// dispatchRequest mirrors the connector dispatcher contract (see
// supabase/functions/_shared/connector_dispatcher.ts in open-bsp-api):
// a "message" forwards an outgoing MessageRow verbatim; a "status" forwards
// an incoming row whose read/typing status changed.
type dispatchRequest struct {
	Type   string `json:"type"` // message | status | contact
	Record struct {
		ID                  string         `json:"id"`
		ExternalID          string         `json:"external_id"`
		OrganizationAddress string         `json:"organization_address"`
		ConversationAddress string         `json:"conversation_address"`
		Content             MessageContent `json:"content"`
		Status              map[string]any `json:"status"`
	} `json:"record"`
	// Where the bytes are fetched from for a file part: a signed download URL
	// for content.file.uri. May be RELATIVE ("ingest/media/<signed>"), in which
	// case it resolves against the session's receiver — the consumer's own address,
	// the one this bridge already delivers to, so it never has to state its
	// host to us twice.
	MediaURL string `json:"media_url"`
	// The address-book write, for type "contact": the chat is the person
	// (conversation_address, a direct chat), Name what they are saved as —
	// empty saves them under the name the wire knows them by, or under none
	// — and Remove takes the entry out instead.
	Contact *struct {
		Name   string `json:"name"`
		Remove bool   `json:"remove"`
	} `json:"contact"`
	// For type "message": until when the conversation stays engaged after this
	// send (RFC 3339). The session shows online until the latest such moment,
	// the state in which WhatsApp tells it who is typing.
	EngagedUntil string `json:"engaged_until"`
}

// Response codes follow the dispatcher's transient/permanent split:
// 4xx marks the message failed (no retry), 5xx keeps it pending for the
// dispatch cron.
// answerWriter keeps the status and an error's text as they are written.
type answerWriter struct {
	http.ResponseWriter
	status int
	body   strings.Builder
}

func (w *answerWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *answerWriter) Write(b []byte) (int, error) {
	if w.status >= http.StatusBadRequest {
		w.body.Write(b)
	}
	return w.ResponseWriter.Write(b)
}

// handleDispatch is contract 1's POST /dispatch, which finds the session by the
// record's organization_address.
func (s *Server) handleDispatch(rw http.ResponseWriter, r *http.Request) {
	s.serveDispatch(rw, r, func(w http.ResponseWriter, req dispatchRequest) *Session {
		session, ok := s.session(w, r, req.Record.OrganizationAddress)
		if !ok {
			return nil
		}
		if session == nil {
			// Unknown session is permanent from this bridge's point of view.
			apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session "+req.Record.OrganizationAddress, nil)
		}
		return session
	})
}

// serveDispatch reads a dispatch, finds its session (find writes the refusal of
// one it does not), and sends it, once per idempotency key (dispatches.go).
func (s *Server) serveDispatch(rw http.ResponseWriter, r *http.Request, find func(http.ResponseWriter, dispatchRequest) *Session) {
	contractOf(r).sends = true
	var req dispatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(rw, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	// The dispatcher keeps the answer on its row; the log keeps it beside the
	// session's traffic, and also when the caller hung up before it came.
	w := &answerWriter{ResponseWriter: rw}
	defer func() {
		if w.status < http.StatusBadRequest {
			return
		}
		logf := s.log.Errorf
		if w.status == http.StatusServiceUnavailable {
			logf = s.log.Warnf
		}
		logf("Dispatch %s %s to %s: %d %s", req.Type, req.Record.ID,
			req.Record.ConversationAddress, w.status, strings.TrimSpace(w.body.String()))
	}()

	session := find(w, req)
	if session == nil {
		return
	}
	s.dispatchOnce(w, r, session, req)
}

// send sends a dispatch for the session and answers it. messageID is the
// message's id on WhatsApp, derived from the dispatch's idempotency key; empty,
// WhatsApp's client makes one up.
func (s *Server) send(w http.ResponseWriter, r *http.Request, session *Session, req dispatchRequest, messageID types.MessageID) {
	if req.MediaURL != "" {
		resolved, err := resolveMediaURL(session.receiver.Base(), req.MediaURL)
		if err != nil {
			apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
			return
		}
		req.MediaURL = resolved
	}
	wire := s.manager.wireOf(session)
	if !wire.IsConnected() {
		apiError(w, r, http.StatusServiceUnavailable, "not_connected", "session not connected", nil)
		return
	}

	chat, err := dispatchChatJID(req)
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	// every call to WhatsApp within the account's limits (limits.go)
	limited := func(family callFamily, call func() error) error {
		return s.manager.limited(r.Context(), session, family, 0, call)
	}

	switch req.Type {
	case "message":
		written := chat
		named, known, err := resolveChatBy(r.Context(), session, chat, s.manager.askOnWhatsApp(session))
		if err != nil {
			callFailed(w, r, err)
			return
		}
		if !known {
			apiError(w, r, http.StatusUnprocessableEntity, "refused", "+"+chat.User+" is not on WhatsApp", nil)
			return
		}
		if !s.watchedFirst(w, r, session, written, named) {
			return
		}
		chat = named
		message, status, err := buildOutgoingMessage(r, s.manager.store, session, chat, req)
		if err != nil {
			apiError(w, r, status, "", err.Error(), nil)
			return
		}

		var resp whatsmeow.SendResponse
		err = limited(familySend, func() (err error) {
			resp, err = wire.SendMessage(r.Context(), chat, message, whatsmeow.SendRequestExtra{ID: messageID})
			return err
		})
		if err != nil {
			callFailed(w, r, err)
			return
		}
		if until, err := time.Parse(time.RFC3339, req.EngagedUntil); err == nil {
			s.manager.holdOnline(session, until)
		}

		answer := map[string]any{
			"external_id": externalID(session.Address, canonicalUser(session, chat, types.JID{}), session.Address, resp.ID),
			"status":      "sent",
		}
		// The number WhatsApp files the user under, where the dispatch wrote
		// another: what they say comes from it, and the consumer files it with
		// the written one.
		if chat.User != written.User {
			answer["conversation_address"] = chat.User
		}
		writeJSON(w, answer)

	case "status":
		// A read or typing goes to the user as WhatsApp files them, as the
		// message did.
		written := chat
		if named, known, err := resolveChatBy(r.Context(), session, chat, s.manager.askOnWhatsApp(session)); err == nil && known {
			chat = named
		}
		if !s.watchedFirst(w, r, session, written, chat) {
			return
		}
		// Read receipt and/or typing indicator for an incoming message; the
		// dispatcher forwards the row when either status key changed
		// recently, mirroring whatsapp-dispatcher.
		recent := func(key string) bool {
			value, _ := req.Record.Status[key].(string)
			if value == "" {
				return false
			}
			ts, err := time.Parse(time.RFC3339, value)
			return err == nil && time.Since(ts) <= time.Minute
		}

		if recent("typing") {
			if err := limited(familySend, func() error {
				return session.Client.SendChatPresence(
					r.Context(), chat, types.ChatPresenceComposing, types.ChatPresenceMediaText)
			}); err != nil {
				callFailed(w, r, err)
				return
			}
		}

		if recent("read") {
			_, _, senderSegment, id, err := parseExternalID(req.Record.ExternalID)
			if err != nil {
				apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
				return
			}

			sender := chat
			if senderSegment != "" && senderSegment != session.Address {
				sender = addressJID(senderSegment)
			}

			if err := limited(familySend, func() error {
				return session.Client.MarkRead(r.Context(), []types.MessageID{id}, time.Now(), chat, sender)
			}); err != nil {
				callFailed(w, r, err)
				return
			}
		}

		writeJSON(w, map[string]any{})

	case "contact":
		// The address book's write side: one app-state patch, the same one a
		// linked WhatsApp Web writes. The answer is that WhatsApp took the
		// patch, carrying the name it went out under; the entry itself lives
		// in the account's book, which GET /contacts/{address} reads
		// and every later message carries the name of.
		name, status, err := buildContact(session, chat, req)
		if err != nil {
			apiError(w, r, status, "", err.Error(), nil)
			return
		}
		patch := appstate.BuildContact(chat.ToNonAD(), name, !req.Contact.Remove)
		if err := limited(familySend, func() error {
			return session.Client.SendAppState(r.Context(), patch)
		}); err != nil {
			callFailed(w, r, err)
			return
		}
		writeJSON(w, map[string]any{"status": "sent", "name": name})

	default:
		apiError(w, r, http.StatusUnprocessableEntity, "", "unknown dispatch type "+req.Type, nil)
	}
}

// buildContact settles what a contact write says before it is sent: the
// target must be a person (a group has no entry), and a save with no name
// takes the wire's own word for them — pushname, else storefront — so the
// entry is never an anonymous number when the wire knows better. The
// answered name is the one the patch carries.
func buildContact(session *Session, chat types.JID, req dispatchRequest) (string, int, error) {
	if req.Contact == nil {
		return "", http.StatusUnprocessableEntity, fmt.Errorf("contact dispatch carries no contact")
	}
	if chat.Server != types.DefaultUserServer && chat.Server != types.HiddenUserServer {
		return "", http.StatusUnprocessableEntity, fmt.Errorf("%s is not a person — only a direct chat has an address-book entry", chat)
	}
	if req.Contact.Remove {
		return "", 0, nil
	}
	name := strings.TrimSpace(req.Contact.Name)
	if name == "" && session.Client != nil && session.Client.Store != nil && session.Client.Store.Contacts != nil {
		if contact, err := session.Client.Store.Contacts.GetContact(context.Background(), chat.ToNonAD()); err == nil {
			name = wireName(contact)
		}
	}
	return name, 0, nil
}

// referencedKey reconstructs the WhatsApp MessageKey pieces of a referenced
// message from its external id: the sender segment yields both direction
// (sender == own) and the participant JID.
func referencedKey(session *Session, content MessageContent) (id string, sender types.JID, ok bool) {
	_, _, senderSegment, id, err := parseExternalID(content.ReMessageID)
	if err != nil || senderSegment == "" {
		return "", types.JID{}, false
	}

	if senderSegment == session.Address {
		if session.Client.Store.ID == nil {
			return "", types.JID{}, false
		}
		return id, session.Client.Store.ID.ToNonAD(), true
	}
	return id, addressJID(senderSegment), true
}

// messageContext is the ContextInfo an outgoing message wears: a forward is
// marked forwarded and quotes nothing, and re_message_id becomes a quote.
// WhatsApp counts forwarding hops in ForwardingScore; a forward we send is
// one hop from the message it copies.
func messageContext(session *Session, content MessageContent) *waE2E.ContextInfo {
	if content.Forwarded {
		return &waE2E.ContextInfo{IsForwarded: proto.Bool(true), ForwardingScore: proto.Uint32(1)}
	}
	if content.ReMessageID == "" {
		return nil
	}
	id, sender, ok := referencedKey(session, content)
	if !ok {
		return nil
	}
	return &waE2E.ContextInfo{
		StanzaID:      proto.String(id),
		Participant:   proto.String(sender.String()),
		QuotedMessage: &waE2E.Message{Conversation: proto.String("")},
	}
}

func optString(value string) *string {
	if value == "" {
		return nil
	}
	return proto.String(value)
}

// encodeMentions rewrites @Name tokens to WhatsApp's inline @digits form and
// returns the full JIDs for ContextInfo.MentionedJID. Entries without an
// address are skipped; without a name the text is left as the composer wrote
// it (it may already carry @digits).
//
// The digits are the CHAT's namespace, not ours: a lid-addressed group knows
// its members by LID, so a phone-number mention neither binds nor belongs —
// it would publish a number into a chat whose addressing exists to hide it.
// Callers pass the canonical (phone) address; wireMention maps it across.
func encodeMentions(session *Session, chat types.JID, content MessageContent, text string) (string, []string) {
	if len(content.Mentions) == 0 {
		return text, nil
	}

	// Longest name first, so "@Ana María" is not half-claimed by "@Ana".
	mentions := append([]Mention(nil), content.Mentions...)
	sort.Slice(mentions, func(i, j int) bool {
		return len(mentions[i].Name) > len(mentions[j].Name)
	})

	lidChat := session.chatSpeaksLID(chat)
	jids := make([]string, 0, len(mentions))
	for _, m := range mentions {
		if m.Address == "" {
			continue
		}
		jid := wireMention(session, m.Address, lidChat)
		jids = append(jids, jid.String())
		if m.Name != "" {
			text = strings.ReplaceAll(text, "@"+m.Name, "@"+jid.User)
		}
	}
	return text, jids
}

// wireMention is a canonical address in the namespace the chat speaks: the
// LID when the chat is lid-addressed and the mapping is known, the phone
// number otherwise (including the honest fallback — an unmapped peer keeps
// the form we have rather than inventing one, and a LID-only peer is its LID).
func wireMention(session *Session, address string, lidChat bool) types.JID {
	pn := addressJID(address)
	if !lidChat || pn.Server != types.DefaultUserServer {
		return pn
	}
	lid, err := session.Client.Store.LIDs.GetLIDForPN(context.Background(), pn)
	if err != nil || lid.IsEmpty() {
		return pn
	}
	return lid.ToNonAD()
}

// chatSpeaksLID reports whether the chat addresses people by LID. Inbound
// traffic teaches this for free (Session.noteAddressingMode); for a group we
// have never received from, GetGroupInfo answers — a round trip paid only on
// a mention-bearing send to an unseen group.
func (s *Session) chatSpeaksLID(chat types.JID) bool {
	if mode := s.addressingMode(chat.String()); mode != "" {
		return mode == types.AddressingModeLID
	}
	if chat.Server == types.HiddenUserServer {
		return true
	}
	if chat.Server != types.GroupServer {
		return false
	}
	info, err := s.Client.GetGroupInfo(context.Background(), chat)
	if err != nil {
		return false
	}
	s.noteAddressingMode(chat.String(), info.AddressingMode)
	return info.AddressingMode == types.AddressingModeLID
}

// buildOutgoingMessage converts an OpenBSP content Part into a WhatsApp
// message. Feature parity with the 'whatsapp' (Cloud API) dispatcher: text,
// reaction, media kinds, location, contacts. Templates are the one
// protocol-level impossibility on WhatsApp Web and fail permanently.
// Returns an HTTP status alongside the error: 4xx = permanent, 5xx =
// transient.
func buildOutgoingMessage(
	r *http.Request, store *Store, session *Session, chat types.JID, req dispatchRequest,
) (*waE2E.Message, int, error) {
	content := req.Record.Content

	switch content.Type {
	case "text":
		if strings.TrimSpace(content.Text) == "" {
			return nil, http.StatusUnprocessableEntity, fmt.Errorf("text message with empty text")
		}
		// a reply to a bot's buttons that names one of them presses it
		if press, status, err := pressFor(store, session, content); err != nil || press != nil {
			return press, status, err
		}

		text := markdownToWhatsApp(content.Text)
		text, mentioned := encodeMentions(session, chat, content, text)
		ctx := messageContext(session, content)
		if ctx != nil || len(mentioned) > 0 {
			if ctx == nil {
				ctx = &waE2E.ContextInfo{}
			}
			ctx.MentionedJID = mentioned
			return &waE2E.Message{
				ExtendedTextMessage: &waE2E.ExtendedTextMessage{
					Text:        proto.String(text),
					ContextInfo: ctx,
				},
			}, 0, nil
		}
		return &waE2E.Message{Conversation: proto.String(text)}, 0, nil

	case "file":
		return buildMediaMessage(r, session, chat, req)

	case "data":
		switch content.Kind {
		case "reaction":
			return buildReaction(session, chat, content)
		case "edit":
			return buildEdit(session, chat, content)
		case "revoke":
			return buildRevoke(session, chat, content)
		case "location":
			var location LocationData
			if err := json.Unmarshal(content.Data, &location); err != nil {
				return nil, http.StatusUnprocessableEntity, fmt.Errorf("invalid location data: %w", err)
			}
			return &waE2E.Message{
				LocationMessage: &waE2E.LocationMessage{
					DegreesLatitude:  &location.Latitude,
					DegreesLongitude: &location.Longitude,
					Name:             optString(location.Name),
					Address:          optString(location.Address),
					ContextInfo:      messageContext(session, content),
				},
			}, 0, nil

		case "contacts":
			var contacts []ContactData
			if err := json.Unmarshal(content.Data, &contacts); err != nil {
				return nil, http.StatusUnprocessableEntity, fmt.Errorf("invalid contacts data: %w", err)
			}
			if len(contacts) == 0 {
				return nil, http.StatusUnprocessableEntity, fmt.Errorf("empty contacts data")
			}

			cards := make([]*waE2E.ContactMessage, 0, len(contacts))
			for _, contact := range contacts {
				cards = append(cards, contactToVcard(contact))
			}
			if len(cards) == 1 {
				cards[0].ContextInfo = messageContext(session, content)
				return &waE2E.Message{ContactMessage: cards[0]}, 0, nil
			}
			return &waE2E.Message{
				ContactsArrayMessage: &waE2E.ContactsArrayMessage{
					DisplayName: proto.String(fmt.Sprintf("%d contacts", len(cards))),
					Contacts:    cards,
					ContextInfo: messageContext(session, content),
				},
			}, 0, nil

		case "template":
			return nil, http.StatusUnprocessableEntity,
				fmt.Errorf("templates are not supported on the whatsapp-web service")

		default:
			return nil, http.StatusUnprocessableEntity,
				fmt.Errorf("unsupported data kind %s", content.Kind)
		}

	default:
		return nil, http.StatusUnprocessableEntity,
			fmt.Errorf("unsupported content type %s", content.Type)
	}
}

func contactToVcard(contact ContactData) *waE2E.ContactMessage {
	name, vcard := buildVcard(contact)
	return &waE2E.ContactMessage{
		DisplayName: proto.String(name),
		Vcard:       proto.String(vcard),
	}
}

// buildVcard writes a contact as a vCard 3.0 and returns it with the name the
// card displays. N carries the structured fields when the contact gives any;
// otherwise the whole name is the given name, so every address book shows it
// exactly as written, in any name order, and a multi-word surname or a business
// name is never split.
func buildVcard(contact ContactData) (name, vcard string) {
	n := contact.Name
	name = n.FormattedName
	if name == "" {
		name = strings.Join(slices.DeleteFunc(
			[]string{n.Prefix, n.FirstName, n.MiddleName, n.LastName, n.Suffix},
			func(part string) bool { return part == "" },
		), " ")
	}
	family, given := n.LastName, n.FirstName
	if family == "" && given == "" && n.MiddleName == "" && n.Prefix == "" && n.Suffix == "" {
		given = name
	}

	var b strings.Builder
	b.WriteString("BEGIN:VCARD\nVERSION:3.0\n")
	fmt.Fprintf(&b, "N:%s;%s;%s;%s;%s\n", vcardText(family), vcardText(given),
		vcardText(n.MiddleName), vcardText(n.Prefix), vcardText(n.Suffix))
	b.WriteString("FN:" + vcardText(name) + "\n")
	for _, phone := range contact.Phones {
		number := strings.Map(dropLineBreak, phone.Phone)
		waID := strings.Map(keepDigit, phone.WaID)
		if waID != "" {
			fmt.Fprintf(&b, "TEL;type=CELL;waid=%s:%s\n", waID, number)
		} else {
			fmt.Fprintf(&b, "TEL;type=CELL:%s\n", number)
		}
	}
	b.WriteString("END:VCARD")
	return name, b.String()
}

// vcardText escapes a vCard text value: a backslash, comma or semicolon is
// prefixed with a backslash, and a line break is the two characters `\n`.
var vcardText = strings.NewReplacer(
	`\`, `\\`, `,`, `\,`, `;`, `\;`, "\r\n", `\n`, "\n", `\n`, "\r", `\n`,
).Replace

// vcardUnescape reads a vCard text value back: each backslash pair is one
// character, read left to right, so `\\,` is a backslash and a comma.
var vcardUnescape = strings.NewReplacer(
	`\\`, `\`, `\,`, `,`, `\;`, `;`, `\n`, "\n", `\N`, "\n",
).Replace

// dropLineBreak keeps a TEL value on its line; a number needs no other escaping.
func dropLineBreak(r rune) rune {
	if r == '\r' || r == '\n' {
		return -1
	}
	return r
}

// keepDigit reduces a waid parameter to the digits a WhatsApp ID is made of.
func keepDigit(r rune) rune {
	if r < '0' || r > '9' {
		return -1
	}
	return r
}

// WhatsApp per-type upload limits, mirroring whatsapp-dispatcher's table.
// Exceeding them is a permanent (4xx) failure.
var whatsappMaxFileSize = map[string]int64{
	"audio":    16 * 1000 * 1000,
	"document": 100 * 1000 * 1000,
	"image":    5 * 1000 * 1000,
	"sticker":  500 * 1000,
	"video":    16 * 1000 * 1000,
}

var kindToMediaType = map[string]whatsmeow.MediaType{
	"image":    whatsmeow.MediaImage,
	"sticker":  whatsmeow.MediaImage,
	"audio":    whatsmeow.MediaAudio,
	"video":    whatsmeow.MediaVideo,
	"document": whatsmeow.MediaDocument,
}

// resolveMediaURL makes a media_url absolute. An absolute one is taken as it
// stands (open-bsp-api sends signed storage links); a relative one is resolved
// against the session's receiver, which is where this bridge already posts its
// webhooks — so a consumer serving its own media states its address once. A
// session that pulls has no receiver, and its consumer sends absolute links.
func resolveMediaURL(base, media string) (string, error) {
	ref, err := url.Parse(media)
	if err != nil {
		return "", fmt.Errorf("media_url: %w", err)
	}
	if ref.IsAbs() {
		return media, nil
	}
	if base == "" {
		return "", fmt.Errorf("media_url %s is relative, and a session that pulls has no receiver to resolve it against", media)
	}
	b, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("receiver base: %w", err)
	}
	return b.ResolveReference(ref).String(), nil
}

// buildMediaMessage turns an outgoing FilePart into a WhatsApp media
// message: fetch the bytes from the signed media_url the dispatcher
// embedded, Upload() (encrypts + pushes to WhatsApp's CDN), and copy the
// resulting keys/hashes into the per-kind protobuf. Returns an HTTP status
// alongside the error: 4xx = permanent, 5xx = transient.
func buildMediaMessage(r *http.Request, session *Session, chat types.JID, req dispatchRequest) (*waE2E.Message, int, error) {
	file := req.Record.Content.File
	kind := req.Record.Content.Kind
	caption := req.Record.Content.Text

	if file == nil {
		return nil, http.StatusUnprocessableEntity, fmt.Errorf("file part without file payload")
	}
	if req.MediaURL == "" {
		return nil, http.StatusUnprocessableEntity, fmt.Errorf("file part without media_url")
	}

	mediaType, ok := kindToMediaType[kind]
	if !ok {
		return nil, http.StatusUnprocessableEntity, fmt.Errorf("unsupported file kind %s", kind)
	}

	maxSize := whatsappMaxFileSize[kind]
	if file.Size > maxSize {
		return nil, http.StatusUnprocessableEntity,
			fmt.Errorf("file too large for WhatsApp: %d bytes (limit %d for %s)", file.Size, maxSize, kind)
	}

	resp, err := http.Get(req.MediaURL)
	if err != nil {
		return nil, http.StatusServiceUnavailable, fmt.Errorf("fetch media: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		// A file storage no longer has, or never had, stays missing.
		status := http.StatusUnprocessableEntity
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			status = http.StatusServiceUnavailable
		}
		return nil, status, fmt.Errorf("fetch media: storage responded %d", resp.StatusCode)
	}

	size := resp.ContentLength
	if size < 0 || size > maxSize {
		size = maxSize
	}
	release, err := holdMedia(r.Context(), size)
	if err != nil {
		return nil, http.StatusServiceUnavailable, fmt.Errorf("read media: %w", err)
	}
	defer release()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return nil, http.StatusServiceUnavailable, fmt.Errorf("read media: %w", err)
	}
	if int64(len(data)) > maxSize {
		return nil, http.StatusUnprocessableEntity,
			fmt.Errorf("file too large for WhatsApp: >%d bytes for %s", maxSize, kind)
	}

	upload, err := session.Client.Upload(r.Context(), data, mediaType)
	if err != nil {
		// The media CDN's refusals are not typed; an upload that failed is
		// worth another go.
		return nil, http.StatusServiceUnavailable, fmt.Errorf("upload to WhatsApp: %w", err)
	}

	mimetype := proto.String(file.MimeType)
	// captions carry mentions the same way text messages do: @Name → @digits inline,
	// the JIDs on the media message's ContextInfo
	captionText, captionMentioned := encodeMentions(
		session, chat, req.Record.Content, markdownToWhatsApp(caption),
	)
	captionPtr := optString(captionText)
	contextInfo := messageContext(session, req.Record.Content)
	if len(captionMentioned) > 0 {
		if contextInfo == nil {
			contextInfo = &waE2E.ContextInfo{}
		}
		contextInfo.MentionedJID = captionMentioned
	}

	message := &waE2E.Message{}
	switch kind {
	case "image":
		message.ImageMessage = &waE2E.ImageMessage{
			ContextInfo:   contextInfo,
			Caption:       captionPtr,
			Mimetype:      mimetype,
			URL:           &upload.URL,
			DirectPath:    &upload.DirectPath,
			MediaKey:      upload.MediaKey,
			FileEncSHA256: upload.FileEncSHA256,
			FileSHA256:    upload.FileSHA256,
			FileLength:    &upload.FileLength,
		}
	case "sticker":
		message.StickerMessage = &waE2E.StickerMessage{
			ContextInfo:   contextInfo,
			Mimetype:      mimetype,
			URL:           &upload.URL,
			DirectPath:    &upload.DirectPath,
			MediaKey:      upload.MediaKey,
			FileEncSHA256: upload.FileEncSHA256,
			FileSHA256:    upload.FileSHA256,
			FileLength:    &upload.FileLength,
		}
	case "audio":
		message.AudioMessage = &waE2E.AudioMessage{
			ContextInfo:   contextInfo,
			Mimetype:      mimetype,
			URL:           &upload.URL,
			DirectPath:    &upload.DirectPath,
			MediaKey:      upload.MediaKey,
			FileEncSHA256: upload.FileEncSHA256,
			FileSHA256:    upload.FileSHA256,
			FileLength:    &upload.FileLength,
		}
		asVoiceNote(message.AudioMessage, data)
	case "video":
		message.VideoMessage = &waE2E.VideoMessage{
			ContextInfo:   contextInfo,
			Caption:       captionPtr,
			Mimetype:      mimetype,
			URL:           &upload.URL,
			DirectPath:    &upload.DirectPath,
			MediaKey:      upload.MediaKey,
			FileEncSHA256: upload.FileEncSHA256,
			FileSHA256:    upload.FileSHA256,
			FileLength:    &upload.FileLength,
		}
	case "document":
		var namePtr *string
		if file.Name != "" {
			namePtr = proto.String(file.Name)
		}
		message.DocumentMessage = &waE2E.DocumentMessage{
			ContextInfo:   contextInfo,
			Caption:       captionPtr,
			FileName:      namePtr,
			Mimetype:      mimetype,
			URL:           &upload.URL,
			DirectPath:    &upload.DirectPath,
			MediaKey:      upload.MediaKey,
			FileEncSHA256: upload.FileEncSHA256,
			FileSHA256:    upload.FileSHA256,
			FileLength:    &upload.FileLength,
		}
	}

	return message, 0, nil
}

// buildReaction sends a cross-service ReactionPart (type data, data-only:
// {action, unicode}). The emoji sent to WhatsApp is the Unicode form; empty
// removes (the wire convention on this service).
func buildReaction(
	session *Session, chat types.JID, content MessageContent,
) (*waE2E.Message, int, error) {
	id, sender, ok := referencedKey(session, content)
	if !ok {
		return nil, http.StatusUnprocessableEntity,
			fmt.Errorf("reaction without a valid re_message_id: %s", content.ReMessageID)
	}

	var data struct {
		Action  string `json:"action"`
		Unicode string `json:"unicode"`
	}
	if err := json.Unmarshal(content.Data, &data); err != nil {
		return nil, http.StatusUnprocessableEntity,
			fmt.Errorf("invalid reaction data: %w", err)
	}

	emoji := data.Unicode
	if data.Action == "removed" {
		emoji = ""
	}

	return session.Client.BuildReaction(chat, sender, id, emoji), 0, nil
}

// buildEdit replaces the text of a message we sent: the referent by id, the new body
// through the same markdown and mention encoders a fresh send goes through, so an edit
// reads on the wire exactly like the message it replaces. WhatsApp only honours an edit
// within EditWindow (20 minutes) — past it the stanza is accepted and ignored, which is
// the one failure this path cannot report.
func buildEdit(
	session *Session, chat types.JID, content MessageContent,
) (*waE2E.Message, int, error) {
	id, _, ok := referencedKey(session, content)
	if !ok {
		return nil, http.StatusUnprocessableEntity,
			fmt.Errorf("edit without a valid re_message_id: %s", content.ReMessageID)
	}
	if strings.TrimSpace(content.Text) == "" {
		return nil, http.StatusUnprocessableEntity, fmt.Errorf("edit with empty text")
	}

	text := markdownToWhatsApp(content.Text)
	text, mentioned := encodeMentions(session, chat, content, text)
	newContent := &waE2E.Message{Conversation: proto.String(text)}
	if len(mentioned) > 0 {
		newContent = &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String(text),
				ContextInfo: &waE2E.ContextInfo{MentionedJID: mentioned},
			},
		}
	}
	return session.Client.BuildEdit(chat, id, newContent), 0, nil
}

// buildRevoke takes a message back for everyone. referencedKey yields our own JID for a
// message we sent — which is what whatsmeow wants for the ordinary case; a group admin
// revoking someone else's passes that participant, and the server decides.
func buildRevoke(
	session *Session, chat types.JID, content MessageContent,
) (*waE2E.Message, int, error) {
	id, sender, ok := referencedKey(session, content)
	if !ok {
		return nil, http.StatusUnprocessableEntity,
			fmt.Errorf("revoke without a valid re_message_id: %s", content.ReMessageID)
	}
	return session.Client.BuildRevoke(chat, sender, id), 0, nil
}

func dispatchChatJID(req dispatchRequest) (types.JID, error) {
	// conversation_address is the chat: a full JID for groups and LID-only
	// peers (contains "@"), the peer's bare number for every other direct chat.
	if addr := req.Record.ConversationAddress; addr != "" {
		if strings.Contains(addr, "@") {
			return types.ParseJID(addr)
		}
		// WhatsApp leaves a query for a JID it cannot read unanswered, so a
		// number in any other spelling would hold the send until it times out
		if strings.Trim(addr, "0123456789") != "" {
			return types.JID{}, fmt.Errorf("conversation_address %q is not a phone number: digits only, no + or separators", addr)
		}
		return addressJID(addr), nil
	}
	return types.JID{}, fmt.Errorf("record has no conversation_address")
}

// resolveChat answers the chat a direct dispatch by phone number reaches, as
// WhatsApp files its user, and whether the number has an account behind it.
// The two numbers differ where the dispatch wrote the number another way: a
// Brazilian mobile with the 9 an older user goes without. A number WhatsApp has
// answered for has its LID on file; any other is asked, the answer files the
// LID under WhatsApp's number, and the session keeps that number beside the
// written one, so each number is asked once. Groups and LID chats are
// WhatsApp's own addresses and pass.
func resolveChat(ctx context.Context, session *Session, chat types.JID) (types.JID, bool, error) {
	return resolveChatBy(ctx, session, chat, session.Client.IsOnWhatsApp)
}

// resolveChatBy is resolveChat asking WhatsApp through ask.
func resolveChatBy(
	ctx context.Context, session *Session, chat types.JID,
	ask func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error),
) (types.JID, bool, error) {
	if chat.Server != types.DefaultUserServer {
		return chat, true, nil
	}
	if named, ok := session.spellings.Load(chat.User); ok {
		return named.(types.JID), true, nil
	}
	if session.Client != nil {
		if lid, err := session.Client.Store.LIDs.GetLIDForPN(ctx, chat); err == nil && !lid.IsEmpty() {
			return chat, true, nil
		}
	}
	found, err := ask(ctx, []string{"+" + chat.User})
	if err != nil {
		return chat, false, err
	}
	if len(found) == 0 || !found[0].IsIn {
		return chat, false, nil
	}
	named := namedChat(chat, found[0])
	if named.User != chat.User {
		session.spellings.Store(chat.User, named)
	}
	return named, true, nil
}

// namedChat is the phone number WhatsApp's answer files a user under: the
// answer's phone number, which a LID-addressed answer carries beside the LID,
// else its JID when that is a phone number, else the number as asked.
func namedChat(asked types.JID, found types.IsOnWhatsAppResponse) types.JID {
	if pn := found.PhoneNumber; pn.Server == types.DefaultUserServer && pn.User != "" {
		return pn.ToNonAD()
	}
	if jid := found.JID; jid.Server == types.DefaultUserServer && jid.User != "" {
		return jid.ToNonAD()
	}
	return asked
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var req struct {
		// Whose session the pairing makes: with the number, what names it.
		// organization_id, contract 1's name for it, is taken when owner is
		// absent.
		Owner          string `json:"owner"`
		OrganizationID string `json:"organization_id"`
		PhoneNumber    string `json:"phone_number"`
		// Optional: pairs a personal session for this member instead of the
		// org's shared inbox. Authorization happened in the management
		// function; the bridge just carries it through to the mapping and
		// the connected event.
		AgentID string `json:"agent_id"`
		// Optional: where THIS session delivers (webhook, media, lifecycle),
		// kept with its mapping. A consumer that runs its own receiver per
		// tenant names it here; one receiver for the whole bridge is
		// OPENBSP_URL, the fallback.
		WebhookURL string `json:"webhook_url"`
		// Optional: "pull" keeps the session's traffic in the bridge for a
		// consumer that accepts no connections to read (Stream); it names no
		// webhook_url. Absent, or "push", the traffic is posted.
		Delivery string `json:"delivery"`
		// Optional: the history the pairing asks the phone for, from this
		// moment on (RFC 3339): what the consumer holds of the number ends
		// there. Absent, a full sync of HISTORY_DAYS.
		HistorySince string `json:"history_since"`
		// Optional: no history at all.
		NoHistory bool `json:"no_history"`
		// Optional: how long the session's items are owed, in hours, up to
		// WINDOW_MAX. Absent or 0, the bridge's window, or the one of the
		// session this pairing replaces.
		WindowHours int `json:"window_hours"`
		// Optional: the session's first rule, judging from its first event
		// (filter.go). Absent, a first pairing has none and a pairing again
		// keeps the one its owner's session had.
		Filter *filterRule `json:"filter"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	if err := checkWindow(req.WindowHours); err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
		return
	}
	if req.Filter != nil {
		if err := req.Filter.compile(); err != nil {
			apiError(w, r, http.StatusUnprocessableEntity, "invalid", "filter: "+err.Error(), nil)
			return
		}
	}
	history := HistoryAsk{None: req.NoHistory}
	if req.HistorySince != "" {
		if req.NoHistory {
			apiError(w, r, http.StatusBadRequest, "", "history_since and no_history: one or the other", nil)
			return
		}
		since, err := time.Parse(time.RFC3339, req.HistorySince)
		if err != nil {
			apiError(w, r, http.StatusBadRequest, "", "history_since must be an RFC 3339 time", nil)
			return
		}
		history.Since = since
	}
	owner := req.Owner
	if owner == "" {
		owner = req.OrganizationID
	}
	if owner == "" {
		message := "organization_id is required"
		if speaks2(r) {
			message = "owner is required"
		}
		apiError(w, r, http.StatusBadRequest, "", message, nil)
		return
	}
	switch req.Delivery {
	case "", deliveryPush:
		req.Delivery = deliveryPush
		if req.WebhookURL == "" && s.cfg.OpenBSPURL == "" {
			apiError(w, r, http.StatusBadRequest, "", "webhook_url is required — this bridge has no OPENBSP_URL to fall back to", nil)
			return
		}
	case deliveryPull:
		if req.WebhookURL != "" {
			apiError(w, r, http.StatusBadRequest, "", "a session that pulls names no webhook_url: nobody is posted to", nil)
			return
		}
	default:
		apiError(w, r, http.StatusBadRequest, "", `delivery must be "push" or "pull"`, nil)
		return
	}
	if req.WebhookURL != "" {
		if u, err := url.Parse(req.WebhookURL); err != nil || !u.IsAbs() {
			apiError(w, r, http.StatusBadRequest, "", "webhook_url must be an absolute http(s) URL", nil)
			return
		}
	}

	result, err := s.manager.CreateSession(
		r.Context(), owner, req.PhoneNumber, req.AgentID, req.WebhookURL, req.Delivery, history, req.WindowHours, req.Filter,
	)
	if err != nil {
		if result != nil && speaks2(r) {
			// the pairing failed at once: its error state says why (API.md,
			// When pairing fails), where contract 1 answered 500
			writeJSON(w, result)
			return
		}
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}

	writeJSON(w, result)
}

// Polled by the UI (through whatsapp-web-management) during pairing: QR
// codes rotate every ~20s, so the latest one is always available here, and
// status flips to paired/error on completion.
func (s *Server) handlePendingState(w http.ResponseWriter, r *http.Request) {
	state := s.manager.PendingState(r.PathValue("id"))
	if state == nil {
		apiError(w, r, http.StatusNotFound, "unknown_pairing", "unknown pairing session", nil)
		return
	}
	writeJSON(w, state)
}

// pullRequest is a read of a session's stream. After is the cursor the last read
// answered, which acknowledges everything through it; empty, nothing, and the
// read starts at the oldest item still owed. Wait is how many seconds to wait
// for an item when none is owed: absent, STREAM_WAIT, which is also the most; 0
// answers at once. Limit is how many items to answer at most.
type pullRequest struct {
	After string   `json:"after"`
	Wait  *float64 `json:"wait"`
	Limit int      `json:"limit"`
}

// pullAnswer is what a read answers: the items, oldest first, and the cursor
// to send as the next read's after — the last item's, or after itself when
// there was none. FilterRevision is the session's rule's revision as stored
// now, null with no rule.
type pullAnswer struct {
	Items          []StreamItem `json:"items"`
	Cursor         string       `json:"cursor"`
	FilterRevision *string      `json:"filter_revision"`
}

// handlePull is a pull session's consumer reading its stream: it acknowledges
// what the consumer got through, which leaves the bridge, and answers what
// follows. A session the bridge no longer holds is still read for what it owes
// (its logout's word, the batches before it); one that owes nothing is a 404,
// the end of that stream. A push session has no stream to read, once what a pull
// pairing of it before left is read.
func (s *Server) handlePull(w http.ResponseWriter, r *http.Request) {
	ref := r.PathValue("session")
	var req pullRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	after, err := streamCursor(req.After)
	if err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	limit := req.Limit
	if limit <= 0 {
		limit = STREAM_LIMIT
	}
	limit = min(limit, STREAM_LIMIT_MAX)
	wait := STREAM_WAIT
	if req.Wait != nil {
		wait = min(max(time.Duration(*req.Wait*float64(time.Second)), 0), STREAM_WAIT)
	}

	key, session, ok := s.streamOf(w, r)
	if !ok {
		return
	}
	stream := s.manager.stream
	pulls := false
	if session != nil {
		_, pulls = session.receiver.(*Stream)
	}
	if !pulls {
		// The session does not pull: one that did, logged out or paired again to
		// push, is still read for what it owes, and then the session is what it is now.
		holds, err := stream.Holds(r.Context(), key)
		if err != nil {
			apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
		switch {
		case holds:
			// Nothing lands in a stream no session feeds: there is nothing to wait for.
			wait = 0
		case session != nil:
			apiError(w, r, http.StatusConflict, "push_session", "session "+ref+" delivers by push: its traffic is posted, not kept", nil)
			return
		default:
			apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session "+ref, nil)
			return
		}
	}

	items, err := stream.Read(r.Context(), key, after, limit, wait)
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	answer := pullAnswer{Items: items, Cursor: req.After}
	if len(items) > 0 {
		answer.Cursor = items[len(items)-1].Cursor
	} else {
		answer.Items = []StreamItem{}
	}
	if answer.FilterRevision, err = s.manager.store.FilterRevision(r.Context(), key); err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, answer)
}

// handleMedium answers a medium a pull session's item names, by the uri its file
// part (or a profile's picture) carries. It is there until that item is
// acknowledged; after, a 404.
func (s *Server) handleMedium(w http.ResponseWriter, r *http.Request) {
	key, _, ok := s.streamOf(w, r)
	if !ok {
		return
	}
	size, err := s.manager.stream.MediumSize(r.Context(), key, r.PathValue("id"))
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	release, err := holdMedia(r.Context(), size)
	if err != nil {
		return // the reader is gone
	}
	defer release()
	medium, err := s.manager.stream.Medium(r.Context(), key, r.PathValue("id"))
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	if medium == nil {
		apiError(w, r, http.StatusNotFound, "gone", "no such medium: its item was read, or dropped past its window", nil)
		return
	}
	w.Header().Set("Content-Type", medium.MimeType)
	if medium.Name != "" {
		w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": medium.Name}))
	}
	defer boundReader(w)()
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(medium.Data))
}

// FILE_READ_TIMEOUT is how long a reader may take over one file.
const FILE_READ_TIMEOUT = 10 * time.Minute

// boundReader gives w's reader FILE_READ_TIMEOUT for the file it is answered: its
// bytes are held until the reader has them, so one that stops reading is let go,
// and the file is there for its next try. It answers what lifts the bound.
func boundReader(w http.ResponseWriter) (lift func()) {
	answer := http.NewResponseController(w)
	_ = answer.SetWriteDeadline(time.Now().Add(FILE_READ_TIMEOUT))
	return func() { _ = answer.SetWriteDeadline(time.Time{}) }
}

// handleSessionStatus answers a session in contract 2's shape, which carries
// contract 1's fields too, by either name.
func (s *Server) handleSessionStatus(w http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(w, r, r.PathValue("session"))
	if !ok {
		return
	}
	if session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session", nil)
		return
	}
	status, err := s.manager.statusOf(r.Context(), session)
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, status)
}

// checkWindow refuses a window no session may ask: past WINDOW_MAX, or less than
// none. 0 asks none.
func checkWindow(hours int) error {
	most := int(WINDOW_MAX.Hours())
	if hours < 0 || hours > most {
		return fmt.Errorf("window_hours must be from 1 to %d, or 0 for the bridge's %d", most, int(DELIVERY_WINDOW.Hours()))
	}
	return nil
}

// handleSessionUpdate changes what a session asks of the bridge: its window,
// from now on, the items it already owes included. It answers the session. A
// locked session's window changes too: it needs no keys.
func (s *Server) handleSessionUpdate(w http.ResponseWriter, r *http.Request) {
	contract2Route(r)
	var req struct {
		WindowHours *int `json:"window_hours"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	session, ok := s.resolve(w, r, r.PathValue("session"))
	if !ok {
		return
	}
	if session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session", nil)
		return
	}
	if req.WindowHours != nil {
		if err := checkWindow(*req.WindowHours); err != nil {
			apiError(w, r, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
			return
		}
		if err := s.manager.SetWindow(r.Context(), session, *req.WindowHours); err != nil {
			apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
	}
	status, err := s.manager.statusOf(r.Context(), session)
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, status)
}

// handleSessions answers every session the bridge holds, or the owner's.
func (s *Server) handleSessions(w http.ResponseWriter, r *http.Request) {
	contract2Route(r)
	sessions := s.manager.Sessions(r.URL.Query().Get("owner"))
	answer := make([]SessionStatus, len(sessions))
	for i, session := range sessions {
		status, err := s.manager.statusOf(r.Context(), session)
		if err != nil {
			apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
		answer[i] = status
	}
	writeJSON(w, map[string]any{"sessions": answer})
}

// handleProfile answers what WhatsApp shows of a number before anyone writes
// to it: whether an account answers there, and the name it goes by — a
// business's verified name, else the push name the session holds for it. A
// person's push name reaches a session only once they have written, so a
// stranger's answer may carry no name. It reads the number's profile afresh
// (profiles.go), answered as `profile` and posted on the contacts feed.
func (s *Server) handleProfile(w http.ResponseWriter, r *http.Request) {
	session, ok := s.session(w, r, r.PathValue("address"))
	if !ok {
		return
	}
	if session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session", nil)
		return
	}
	peer := r.PathValue("peer")
	if peer == "" || strings.Trim(peer, "0123456789") != "" {
		apiError(w, r, http.StatusUnprocessableEntity, "", fmt.Sprintf("%q is not a phone number: digits only", peer), nil)
		return
	}
	wire := s.manager.wireOf(session)
	if !wire.IsConnected() {
		apiError(w, r, http.StatusServiceUnavailable, "not_connected", "session not connected", nil)
		return
	}
	// a read of a profile, within the account's limit for them (limits.go)
	var found []types.IsOnWhatsAppResponse
	err := s.manager.limited(r.Context(), session, familyPeople, 1, func() (err error) {
		found, err = wire.IsOnWhatsApp(r.Context(), []string{"+" + peer})
		return err
	})
	if err != nil {
		if !limitedAnswer(w, r, err) {
			sendError(w, r, err)
		}
		return
	}
	if len(found) == 0 || !found[0].IsIn {
		writeJSON(w, map[string]any{"on_whatsapp": false})
		return
	}
	name := ""
	if verified := found[0].VerifiedName; verified != nil && verified.Details != nil {
		name = strings.TrimSpace(verified.Details.GetVerifiedName())
	}
	if name == "" && session.Client != nil && session.Client.Store.Contacts != nil {
		for _, jid := range []types.JID{found[0].JID, types.NewJID(peer, types.DefaultUserServer)} {
			if contact, err := session.Client.Store.Contacts.GetContact(r.Context(), jid.ToNonAD()); err == nil {
				if name = wireName(contact); name != "" {
					break
				}
			}
		}
	}
	out := map[string]any{"on_whatsapp": true}
	if name != "" {
		out["name"] = name
	}
	// Asked about, the profile is read afresh, and posted on the contacts feed too.
	profiles, err := s.manager.postProfiles(r.Context(), session, []queuedPerson{{address: peer, jid: found[0].JID}})
	if err != nil {
		s.log.Warnf("Read profile of %s for %s failed: %v", peer, session.Address, err)
	} else if profile, ok := profiles[peer]; ok {
		out["profile"] = profile
	}
	writeJSON(w, out)
}

// handleContacts reads the account's address book — the read side of the
// same book "contact" dispatch writes. A query is required and the answer is
// the entries that match it: this is a lookup, never a dump of everybody the
// account has ever heard from.
//
// What counts as an entry is what the consumer sees as `sender_saved`: a name
// the ACCOUNT gave (FullName, FirstName), which is what app state carries
// between a person's devices. Somebody who only ever supplied a pushname is
// known to the wire, not saved in the book, and stays out of the answer.
//
// A query matches a name by the consumer's own name rule (liquen's
// `store/names.ts`, the same three lines): case and accents folded, and every
// word of the query found somewhere in the name, in any order — so the
// calendar's `REVECO EDGARDO` finds the phone's `Edgardo Reveco`, and one word
// still matches on a substring, the way a person searches their own phone.
// Digits match the address, so a number nobody has written to still finds
// whoever it is saved as.
//
// The store keys an entry by whichever JID app state carried it under, phone
// or LID; the address answered is the canonical one every other address the
// bridge emits is in, so a caller can write to it. One person saved under
// both keys is one entry.
func (s *Server) handleContacts(w http.ResponseWriter, r *http.Request) {
	session, ok := s.session(w, r, r.PathValue("address"))
	if !ok {
		return
	}
	if session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session", nil)
		return
	}
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	if query == "" {
		apiError(w, r, http.StatusUnprocessableEntity, "", "a contact lookup needs a query", nil)
		return
	}
	found, err := lookupContacts(r.Context(), session, query)
	if errors.Is(err, errNoAddressBook) {
		apiError(w, r, http.StatusServiceUnavailable, "", err.Error(), nil)
		return
	}
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, map[string]any{"contacts": found})
}

// errNoAddressBook is a session whose client keeps no address book.
var errNoAddressBook = errors.New("session keeps no address book")

// lookupContacts answers the address book's entries a query matches, by
// handleContacts's rule, at most contactLimit of them, ordered by name.
func lookupContacts(ctx context.Context, session *Session, query string) ([]WebhookContact, error) {
	if session.Client == nil || session.Client.Store == nil || session.Client.Store.Contacts == nil {
		return nil, errNoAddressBook
	}
	book, err := session.Client.Store.Contacts.GetAllContacts(ctx)
	if err != nil {
		return nil, err
	}
	digits := digitsOf(query)
	words := nameWords(query)
	entries := map[string]WebhookContact{}
	for jid, info := range book {
		name, saved := pickName(info, "")
		if !saved {
			continue
		}
		address := canonicalUser(session, jid.ToNonAD(), types.JID{})
		if !namesMatch(words, name) &&
			!(digits != "" && strings.Contains(address, digits)) {
			continue
		}
		if _, dup := entries[address]; !dup {
			entries[address] = WebhookContact{
				Address: address,
				Extra:   map[string]any{"name": name},
			}
		}
	}
	found := make([]WebhookContact, 0, len(entries))
	for _, entry := range entries {
		found = append(found, entry)
	}
	// a map ranges in no order, and a truncated page has to be the same one
	// twice: the name is what a reader is scanning, so it is what orders them
	sort.Slice(found, func(i, j int) bool {
		if a, b := nameOf(found[i]), nameOf(found[j]); a != b {
			return a < b
		}
		return found[i].Address < found[j].Address
	})
	return found[:min(len(found), contactLimit)], nil
}

// nameOf reads the name back off an entry the lookup just built.
func nameOf(entry WebhookContact) string {
	name, _ := entry.Extra["name"].(string)
	return name
}

// foldName is the comparable form of a name: accents stripped (NFD, marks
// dropped), lower case, whitespace collapsed — `Álvaro` and `ALVARO` are one
// needle.
func foldName(s string) string {
	var out strings.Builder
	for _, r := range norm.NFD.String(s) {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		out.WriteRune(unicode.ToLower(r))
	}
	return strings.Join(strings.Fields(out.String()), " ")
}

// nameWords splits a query into its folded words, punctuation aside: what each
// has to be found in a name.
func nameWords(query string) []string {
	return strings.FieldsFunc(foldName(query), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}

// namesMatch: every word of the query, in any order, as a substring of the
// folded name. No word names nobody.
func namesMatch(words []string, name string) bool {
	if len(words) == 0 {
		return false
	}
	folded := foldName(name)
	for _, w := range words {
		if !strings.Contains(folded, w) {
			return false
		}
	}
	return true
}

// digitsOf keeps only the digits of a query, so `+54 9 261 610-4507` and the
// address `5492616104507` are the same needle. A query with no digits yields
// "", which never matches an address.
func digitsOf(query string) string {
	var out strings.Builder
	for _, r := range query {
		if r >= '0' && r <= '9' {
			out.WriteRune(r)
		}
	}
	return out.String()
}

// contactLimit is the most entries one lookup answers. A person's book runs to
// thousands; what a reader can use is the first handful of matches, and a
// query that names nobody in particular is meant to come back short.
const contactLimit = 25

// handleLogout logs a session out, by either name; a session the bridge does
// not hold (WhatsApp logged it out already, or it never paired) is a 404. A
// release (?logout=false) is not WhatsApp's: it is refused before anything is
// read, and the session stays as it was, linked.
func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("logout") == "false" {
		unsupported(w, r, "sessions.release", "releasing a session without its logout is not this bridge's")
		return
	}
	ref := r.PathValue("session")
	session, ok := s.session(w, r, ref)
	if !ok {
		return
	}
	if session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session "+ref, nil)
		return
	}
	if err := s.manager.Logout(r.Context(), session); err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, map[string]any{})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
