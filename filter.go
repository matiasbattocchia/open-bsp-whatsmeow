package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types"
)

// A session's filter decides what the bridge takes in (API.md, The filter). Its
// consumer writes the rule, the bridge keeps it beside the session, and each item
// is judged by its chat. This file holds the rule, where it is kept, the routes that
// write and read it, and the judge. The judge is pure: it sees what an event handler
// already holds of an item's chat (filterItem), reads nothing, and answers a
// verdict. Intake judges each event first, before it downloads, reads or keeps
// anything of it (events.go, history.go), and a dispatch into a chat the rule
// refuses is not sent (server.go).

// A rule's two modes.
const (
	modeNone = "none" // only what is watched passes
	modeAll  = "all"  // everything not refused passes
)

// REVISION_MAX is the longest revision a writer may name, in bytes.
const REVISION_MAX = 128

// filterRule is a session's rule as its consumer wrote it, and the index the judge
// reads it by: watch and ignore, each chat under its one spelling (chatKey).
type filterRule struct {
	Revision  string          `json:"revision"`
	Mode      string          `json:"mode"`
	Watch     []string        `json:"watch"`
	Ignore    []string        `json:"ignore"`
	WatchOnly filterWatchOnly `json:"watch_only"`

	watch, ignore map[string]bool
}

// filterWatchOnly is what passes under mode all only when watched: a channel, with
// Broadcast; a group of at least MinMembers members, with MinMembers above 0.
type filterWatchOnly struct {
	Broadcast  bool `json:"broadcast"`
	MinMembers int  `json:"min_members"`
}

var errInvalidRule = errors.New("invalid rule")

// compile checks that the rule is one the judge can read, and indexes its lists. A
// mode the judge does not know would admit or refuse by accident, so it is refused
// at the door, as is an empty chat or a revision the echo could not carry back.
func (r *filterRule) compile() error {
	switch {
	case r.Revision == "":
		return fmt.Errorf("%w: revision is required", errInvalidRule)
	case len(r.Revision) > REVISION_MAX:
		return fmt.Errorf("%w: revision is %d bytes, at most %d", errInvalidRule, len(r.Revision), REVISION_MAX)
	case r.Mode != modeNone && r.Mode != modeAll:
		return fmt.Errorf(`%w: mode must be "none" or "all", not %q`, errInvalidRule, r.Mode)
	case r.WatchOnly.MinMembers < 0:
		return fmt.Errorf("%w: watch_only.min_members must be 0 or more", errInvalidRule)
	}
	index := func(list string, refs []string) (map[string]bool, error) {
		keys := make(map[string]bool, len(refs))
		for _, ref := range refs {
			key := chatKey(ref)
			if key == "" {
				return nil, fmt.Errorf("%w: an empty chat in %s", errInvalidRule, list)
			}
			keys[key] = true
		}
		return keys, nil
	}
	var err error
	if r.watch, err = index("watch", r.Watch); err != nil {
		return err
	}
	if r.ignore, err = index("ignore", r.Ignore); err != nil {
		return err
	}
	if r.Watch == nil {
		r.Watch = []string{}
	}
	if r.Ignore == nil {
		r.Ignore = []string{}
	}
	return nil
}

// chatKey is the one spelling a chat reference is matched under, however it was
// written: a number as bare digits (`+5491166660200` and
// `5491166660200@s.whatsapp.net` are the same chat), any other chat as its JID
// without a device (`<lid>@lid`, `<id>@g.us`, `<id>@newsletter`, `<id>@broadcast`).
func chatKey(ref string) string {
	ref = strings.TrimSpace(ref)
	if !strings.Contains(ref, "@") {
		return strings.TrimPrefix(ref, "+")
	}
	jid, err := types.ParseJID(ref)
	if err != nil {
		return ref
	}
	return jidKey(jid)
}

func jidKey(jid types.JID) string {
	jid = jid.ToNonAD()
	switch jid.Server {
	case types.DefaultUserServer, types.LegacyUserServer:
		return jid.User
	}
	return jid.String()
}

// chatKind is what a chat is, which decides what of watch_only applies to it.
type chatKind uint8

const (
	chatDirect chatKind = iota
	chatGroup
	chatChannel
	chatList // a broadcast list
)

// itemLine is the kind of item judged, which decides how much of the rule it meets.
type itemLine uint8

const (
	// A chat's traffic: a message, edit, revoke, reaction, receipt, typing, a room
	// line, a call, a contact met. The whole rule judges it.
	lineTraffic itemLine = iota
	// A room's joined or left line: judged by mode and lists alone, never watch_only,
	// so a consumer that watches a group's people hears them come and go anywhere.
	lineMembership
	// A lifecycle word, a gap: no rule refuses it.
	lineAlways
)

// filterItem is what the judge sees of an item: its kind, and its chat as the
// handler holds it before any read (Session.filterChat).
type filterItem struct {
	line itemLine
	kind chatKind
	// Every spelling the bridge knows the chat by, any of which a list may name: a
	// group's, a channel's or a list's JID; a direct chat's number and its LID
	// (`<lid>@lid`), each when known.
	refs []string
	// A group's member count as last known; 0 when the bridge does not know it.
	members int
}

// filterVerdict is what the judge answers: whether the item passes, and which
// step of the rule said so (API.md, How a rule judges). A refusal for ignore is
// told apart, since a seen chat says whether it is ignored.
type filterVerdict uint8

const (
	admitNoRule filterVerdict = iota // no rule: everything passes
	admitAlways                      // a word, a gap
	admitWatched
	admitMode // mode all, and watch_only did not refuse it
	refuseIgnored
	refuseMode      // mode none, and not watched
	refuseWatchOnly // mode all, a channel or a group too large, not watched
)

func (v filterVerdict) admits() bool {
	return v < refuseIgnored
}

func (v filterVerdict) String() string {
	return [...]string{"no rule", "always", "watched", "mode", "ignored", "unwatched", "watch_only"}[v]
}

// admit judges an item by the rule, in API.md's order, the first step that applies
// deciding: what always passes; ignore, even over watch; watch; mode none; mode
// all, unless watch_only refuses, which a membership line skips and a group of
// unknown size passes (judgeChat reads its size first). A nil rule admits
// everything.
func (r *filterRule) admit(item filterItem) filterVerdict {
	switch {
	case r == nil:
		return admitNoRule
	case item.line == lineAlways:
		return admitAlways
	case names(r.ignore, item.refs):
		return refuseIgnored
	case names(r.watch, item.refs):
		return admitWatched
	case r.Mode != modeAll:
		return refuseMode
	case item.line == lineMembership:
		return admitMode
	case item.kind == chatChannel && r.WatchOnly.Broadcast:
		return refuseWatchOnly
	case item.kind == chatGroup && r.WatchOnly.MinMembers > 0 && item.members >= r.WatchOnly.MinMembers:
		return refuseWatchOnly
	}
	return admitMode
}

// names answers whether a list names the chat under any of its spellings.
func names(list map[string]bool, refs []string) bool {
	for _, ref := range refs {
		if list[chatKey(ref)] {
			return true
		}
	}
	return false
}

// filterChat is what the judge sees of an item of chat, from what the session holds
// without a read of the network: the chat's kind, by its JID's server; a group's
// member count as last known (groupSize: unknown when never read or said); a
// direct chat's number and LID, from the other JID the event names (alt:
// SenderAlt, RecipientAlt) or else the store's LID map, which whatsmeow keeps in
// memory. An error is the LID map's: judged without it, a watch on the chat's other
// spelling would miss.
func (s *Session) filterChat(chat, alt types.JID, line itemLine) (filterItem, error) {
	chat = chat.ToNonAD()
	item := filterItem{line: line}
	switch chat.Server {
	case types.GroupServer:
		item.kind = chatGroup
		item.members = s.groupSize(chat.String())
	case types.NewsletterServer:
		item.kind = chatChannel
	case types.BroadcastServer:
		item.kind = chatList
	case types.DefaultUserServer, types.HiddenUserServer:
		return s.directChat(item, chat, alt.ToNonAD())
	}
	item.refs = []string{jidKey(chat)}
	return item, nil
}

// directChat fills a direct chat's spellings: its number and its LID, whichever
// the event and the LID map know.
func (s *Session) directChat(item filterItem, chat, alt types.JID) (filterItem, error) {
	var pn, lid types.JID
	for _, jid := range []types.JID{chat, alt} {
		switch {
		case jid.Server == types.DefaultUserServer && pn.IsEmpty():
			pn = jid
		case jid.Server == types.HiddenUserServer && lid.IsEmpty():
			lid = jid
		}
	}
	if (pn.IsEmpty() || lid.IsEmpty()) && s.Client != nil && s.Client.Store != nil && s.Client.Store.LIDs != nil {
		var err error
		if pn.IsEmpty() {
			pn, err = s.Client.Store.LIDs.GetPNForLID(context.Background(), lid)
		} else {
			lid, err = s.Client.Store.LIDs.GetLIDForPN(context.Background(), pn)
		}
		if err != nil {
			return item, fmt.Errorf("read the LID map for %s: %w", chat, err)
		}
	}
	item.kind = chatDirect
	for _, jid := range []types.JID{pn, lid} {
		if !jid.IsEmpty() {
			item.refs = append(item.refs, jidKey(jid))
		}
	}
	return item, nil
}

// errUnjudged is an item intake could not judge: the rule did not read, or the
// LID map. It is held back, never dropped, and no try of its message is counted
// for it (intake.go): nothing is wrong with the message, and it is judged once
// the rule reads (API.md: a rule that cannot be read stops intake until it can
// be, and nothing is lost for it).
var errUnjudged = errors.New("not judged")

// admit judges an item of a chat at intake, before anything that costs, and
// keeps what it says of the chat in the session's record, announcing a refused
// chat when it is due (chats.go). It answers the verdict, or errUnjudged, or the
// error of a record or an announcement not written.
func (m *Manager) admit(session *Session, s sighting) (filterVerdict, error) {
	verdict, err := m.judgeChat(session, s.chat, s.alt, s.line)
	if err != nil {
		return verdict, fmt.Errorf("%w: %w", errUnjudged, err)
	}
	return verdict, m.sawChat(session, s, verdict)
}

// messageChat is the chat a message (or its receipt, its typing) is judged by,
// with the other JID the event names for it: its chat, except a message through
// a broadcast list from somebody else, which is judged by the direct chat with its
// author (API.md, What decides for each item). The account's own message to a
// list is the list's.
func messageChat(source types.MessageSource) (chat, alt types.JID) {
	switch {
	case source.Chat.Server == types.BroadcastServer && !source.IsFromMe && !source.Sender.IsEmpty():
		return source.Sender.ToNonAD(), source.SenderAlt
	case source.IsFromMe:
		return source.Chat, source.RecipientAlt
	}
	return source.Chat, source.SenderAlt
}

// admitsPerson judges a person's line on the contacts feed, a name or a profile,
// by the chat the person was met in (API.md): somebody whose direct chat is on
// ignore never passes; else somebody the account met in a chat the rule admitted,
// in this process or read since, passes, and anybody else passes as the direct
// chat with them does. The account's own profile is no line of the feed: it is
// the profile word, which always passes.
func (m *Manager) admitsPerson(session *Session, jid, alt types.JID) (bool, error) {
	rule, err := m.store.Filter(context.Background(), session.key().String())
	if err != nil {
		return false, fmt.Errorf("%w: %w", errUnjudged, err)
	}
	if rule == nil {
		return true, nil
	}
	verdict, err := m.judgeChat(session, jid.ToNonAD(), alt, lineTraffic)
	switch {
	case err != nil:
		return false, fmt.Errorf("%w: %w", errUnjudged, err)
	case verdict == refuseIgnored:
		return false, nil
	case verdict.admits():
		return true, nil
	}
	address := canonicalUser(session, jid.ToNonAD(), alt)
	if session.profiles.metHere(address) {
		return true, nil
	}
	read, err := m.store.ProfileRead(context.Background(), session.key().String(), address)
	if err != nil {
		return false, fmt.Errorf("%w: %w", errUnjudged, err)
	}
	return read, nil
}

// watchedFirst answers whether the session's rule admits a send into a chat, as
// the dispatch wrote it or as WhatsApp files it: either admitted is enough
// (API.md, Watch it first). Refused, it writes 409 outside_filter, and nothing is
// sent: the consumer watches the chat, then sends.
func (s *Server) watchedFirst(w http.ResponseWriter, r *http.Request, session *Session, written, filed types.JID) bool {
	for _, chat := range []types.JID{written, filed} {
		verdict, err := s.manager.judgeChat(session, chat, types.JID{}, lineTraffic)
		if err != nil {
			ruleUnavailable(w, r, err)
			return false
		}
		if verdict.admits() {
			return true
		}
	}
	apiError(w, r, http.StatusConflict, "outside_filter",
		fmt.Sprintf("%s is outside session %s's filter: watch it first", chatKey(written.String()), session.key()), nil)
	return false
}

// ruleUnavailable answers a call the session's rule must judge first while the
// judge cannot read it: 503 filter_unavailable, and nothing is done, as intake
// waits for the rule rather than judge without it. It clears once the rule
// reads, so a consumer tries again; a 500 would say the bridge failed.
func ruleUnavailable(w http.ResponseWriter, r *http.Request, err error) {
	apiError(w, r, http.StatusServiceUnavailable, "filter_unavailable",
		"the session's rule cannot be read: "+err.Error(), nil)
}

// judgeChat judges an item of a session's chat by the session's rule, as intake
// does. With no rule it answers at once, reading nothing of the chat. An error
// means it could not judge, the verdict meaningless: the rule cannot be read, or
// the LID map. Intake holds the event back then rather than judge without them
// (API.md: a rule that cannot be read stops intake until it can be).
func (m *Manager) judgeChat(session *Session, chat, alt types.JID, line itemLine) (filterVerdict, error) {
	rule, err := m.store.Filter(context.Background(), session.key().String())
	if err != nil {
		return refuseMode, err
	}
	if rule == nil {
		return admitNoRule, nil
	}
	item, err := session.filterChat(chat, alt, line)
	if err != nil {
		return refuseMode, err
	}
	verdict := rule.admit(item)
	// a group of unknown size, passed for it, is judged by its size once the
	// account's groups read whole in flight have it (groups.go), or else once a
	// read of the group alone has; it passes only when neither tells
	if verdict == admitMode && item.kind == chatGroup && item.line != lineMembership && item.members == 0 &&
		rule.WatchOnly.MinMembers > 0 {
		group := chat.ToNonAD()
		facts, known := groupFacts{}, false
		if m.awaitGroups(session) {
			facts, known = session.cachedGroup(group.String())
		}
		if !known {
			facts, known = m.readGroupSize(session, group)
		}
		if known {
			item.members = facts.members
			verdict = rule.admit(item)
		}
	}
	return verdict, nil
}

// createFilters makes the table each session's rule is kept in, under the session's
// key: the revision its writer named, the rule as JSON, and when it was written.
func createFilters(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		create table if not exists bridge_filters (
			session    text primary key,
			revision   text not null,
			rule       text not null,
			updated_at bigint not null
		)`)
	return err
}

// filterCache holds each session's rule as the store has it, read once: the judge
// runs on every event, and a rule changes only when its consumer writes it. A key
// is present once read, nil for a session with no rule.
type filterCache struct {
	// One writer at a time, so the rule cached is the store's last write.
	write sync.Mutex

	mu    sync.RWMutex
	rules map[string]*filterRule
}

func (c *filterCache) set(key string, rule *filterRule) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rules == nil {
		c.rules = make(map[string]*filterRule)
	}
	c.rules[key] = rule
}

// settle caches a rule read from the store, and answers the rule cached: the one
// read, unless a write cached another while the read was out, which is newer than
// what the read saw.
func (c *filterCache) settle(key string, read *filterRule) *filterRule {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rule, ok := c.rules[key]; ok {
		return rule
	}
	if c.rules == nil {
		c.rules = make(map[string]*filterRule)
	}
	c.rules[key] = read
	return read
}

// Filter is the rule kept for the session key names, nil when there is none. An
// error says it cannot be read: the store does not answer, or what it holds is not
// a rule the judge can read.
func (s *Store) Filter(ctx context.Context, key string) (*filterRule, error) {
	s.filters.mu.RLock()
	rule, ok := s.filters.rules[key]
	s.filters.mu.RUnlock()
	if ok {
		return rule, nil
	}
	read, err := s.loadFilter(ctx, key)
	if err != nil {
		return nil, err
	}
	return s.filters.settle(key, read), nil
}

func (s *Store) loadFilter(ctx context.Context, key string) (*filterRule, error) {
	var revision, raw string
	err := s.DB.QueryRowContext(ctx, `
		select revision, rule from bridge_filters where session = $1`, key).Scan(&revision, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the rule of %s: %w", key, err)
	}
	var rule filterRule
	if err := json.Unmarshal([]byte(raw), &rule); err != nil {
		return nil, fmt.Errorf("the rule of %s does not parse: %w", key, err)
	}
	rule.Revision = revision
	if err := rule.compile(); err != nil {
		return nil, fmt.Errorf("the rule of %s: %w", key, err)
	}
	return &rule, nil
}

// FilterRevision is the revision of the rule kept for the session key names, nil
// when there is none: what pull and GET /sessions/{session} echo.
func (s *Store) FilterRevision(ctx context.Context, key string) (*string, error) {
	rule, err := s.Filter(ctx, key)
	if err != nil || rule == nil {
		return nil, err
	}
	revision := rule.Revision
	return &revision, nil
}

var errRevisionConflict = errors.New("revision conflict")

// SaveFilter keeps a compiled rule as the session's, in place of any it had. With
// ifRevision, only while the rule kept is that revision: else nothing changes, and
// the answer is errRevisionConflict, also when no rule is kept.
func (s *Store) SaveFilter(ctx context.Context, key string, rule *filterRule, ifRevision *string) error {
	raw, err := json.Marshal(rule)
	if err != nil {
		return err
	}
	s.filters.write.Lock()
	defer s.filters.write.Unlock()
	now := time.Now().UnixMilli()
	if ifRevision != nil {
		result, err := s.DB.ExecContext(ctx, `
			update bridge_filters set revision = $2, rule = $3, updated_at = $4
			where session = $1 and revision = $5`,
			key, rule.Revision, string(raw), now, *ifRevision)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return errRevisionConflict
		}
	} else if _, err := s.DB.ExecContext(ctx, `
		insert into bridge_filters (session, revision, rule, updated_at) values ($1, $2, $3, $4)
		on conflict (session) do update
		set revision = excluded.revision, rule = excluded.rule, updated_at = excluded.updated_at`,
		key, rule.Revision, string(raw), now); err != nil {
		return err
	}
	s.filters.set(key, rule)
	return nil
}

// ForgetFilter drops the session's rule: after it, everything passes.
func (s *Store) ForgetFilter(ctx context.Context, key string) error {
	s.filters.write.Lock()
	defer s.filters.write.Unlock()
	if _, err := s.DB.ExecContext(ctx, `delete from bridge_filters where session = $1`, key); err != nil {
		return err
	}
	s.filters.set(key, nil)
	return nil
}

// holdFilter makes rule the session's for this process alone, when the store would
// not keep it: a pairing still judges by the rule it named. A restart forgets it,
// and its consumer, hearing connected, writes it again.
func (s *Store) holdFilter(key string, rule *filterRule) {
	s.filters.write.Lock()
	defer s.filters.write.Unlock()
	s.filters.set(key, rule)
}

// pairedRule settles the rule of a session its pairing completed (API.md, Pairing a
// number again): the one the pairing named, when it named one; else the one kept,
// when the pairing took the place of a session its owner held; else none, so a rule
// left under the key does not judge a pairing that named none.
func (m *Manager) pairedRule(ctx context.Context, session *Session, replaced bool) {
	key := session.key().String()
	switch {
	case session.firstRule != nil:
		if err := m.store.SaveFilter(ctx, key, session.firstRule, nil); err != nil {
			m.log.Errorf("Keep %s's rule %q failed, holding it in memory: %v", key, session.firstRule.Revision, err)
			m.store.holdFilter(key, session.firstRule)
		}
		if err := m.forgetIgnored(ctx, session, session.firstRule); err != nil {
			m.log.Errorf("Clear the activity of the chats %s's rule ignores failed: %v", key, err)
		}
	case !replaced:
		if err := m.store.ForgetFilter(ctx, key); err != nil {
			m.log.Errorf("Drop the rule left under %s failed, judging without it: %v", key, err)
			m.store.holdFilter(key, nil)
		}
	}
}

// statusOf is a session's status with the revision of its rule.
func (m *Manager) statusOf(ctx context.Context, session *Session) (SessionStatus, error) {
	status := session.status()
	revision, err := m.store.FilterRevision(ctx, session.key().String())
	status.FilterRevision = revision
	return status, err
}

// filterSession answers the session a filter route names, which must be one the
// bridge holds; ok is false once the refusal is written. A locked session's rule
// is written and read all the same: it needs no keys, and its consumer writes it
// at its own start, whatever the session's state.
func (s *Server) filterSession(w http.ResponseWriter, r *http.Request) (*Session, bool) {
	contract2Route(r)
	ref := r.PathValue("session")
	session, ok := s.resolve(w, r, ref)
	if ok && session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session "+ref, nil)
		return nil, false
	}
	return session, ok
}

// handleFilter is GET /sessions/{session}/filter: the rule as stored, or
// {"revision": null} when the session has none.
func (s *Server) handleFilter(w http.ResponseWriter, r *http.Request) {
	session, ok := s.filterSession(w, r)
	if !ok {
		return
	}
	rule, err := s.manager.store.Filter(r.Context(), session.key().String())
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	if rule == nil {
		writeJSON(w, map[string]any{"revision": nil})
		return
	}
	writeJSON(w, rule)
}

// handleWriteFilter is PUT /sessions/{session}/filter: the consumer writes the
// session's rule, which judges what arrives after it. With if_revision, the write
// lands only while the stored rule is that revision.
func (s *Server) handleWriteFilter(w http.ResponseWriter, r *http.Request) {
	session, ok := s.filterSession(w, r)
	if !ok {
		return
	}
	var req struct {
		filterRule
		IfRevision *string `json:"if_revision"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		if errors.Is(err, io.EOF) {
			err = errors.New("the rule is required")
		}
		apiError(w, r, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	rule := &req.filterRule
	if err := rule.compile(); err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
		return
	}
	err := s.manager.store.SaveFilter(r.Context(), session.key().String(), rule, req.IfRevision)
	switch {
	case errors.Is(err, errRevisionConflict):
		apiError(w, r, http.StatusConflict, "revision_conflict",
			fmt.Sprintf("the stored rule is not revision %q", *req.IfRevision), nil)
		return
	case err != nil:
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	// a chat the rule turns away keeps no trace of its activity from now on, nor
	// what was recorded before (chats.go); the rule is kept either way, and a
	// write again clears what this one could not
	if err := s.manager.forgetIgnored(r.Context(), session, rule); err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, map[string]string{"revision": rule.Revision})
}
