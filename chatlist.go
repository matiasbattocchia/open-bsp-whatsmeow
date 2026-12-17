package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// The chats of a session's account (API.md: Chats, Rooms), under
// /sessions/{session}/chats. WhatsApp keeps no chat list on the server, so the
// list is chats.list "seen": every group the account is in, as last read whole
// (groups.go), and every other chat the bridge has seen since pairing, from its
// records (chats.go). A read keeps nothing. The writes are contract 1's
// /groups/{address} routes' on the session's path, within the account's limit
// for groups (limits.go), each answered in contract 2's words: WhatsApp's
// refusals pass through, as 403 when the account is no admin, 404 for a group it
// is not in, and 422 naming each seat it would not fill.

// A page of the list: CHATS_PAGE chats unless the consumer asks for fewer, or
// more, up to CHATS_PAGE_MAX.
const (
	CHATS_PAGE     = 100
	CHATS_PAGE_MAX = 200
)

// chatRoutes registers the chats on the session's routes.
func (s *Server) chatRoutes(session *http.ServeMux) {
	session.HandleFunc("GET /sessions/{session}/chats", s.auth2(s.handleChatList))
	session.HandleFunc("POST /sessions/{session}/chats", s.auth2(s.handleChatCreate))
	session.HandleFunc("POST /sessions/{session}/chats/join", s.auth2(s.handleChatJoin))
	session.HandleFunc("GET /sessions/{session}/chats/{chat}", s.auth2(s.handleChat))
	session.HandleFunc("PATCH /sessions/{session}/chats/{chat}", s.auth2(s.handleChatRename))
	session.HandleFunc("DELETE /sessions/{session}/chats/{chat}", s.auth2(s.handleChatLeave))
	session.HandleFunc("POST /sessions/{session}/chats/{chat}/members", s.auth2(s.handleChatAdd))
	session.HandleFunc("DELETE /sessions/{session}/chats/{chat}/members", s.auth2(s.handleChatRemove))
}

// chatListing is one chat of the list. A chat on ignore has no last activity:
// the bridge keeps none for it.
type chatListing struct {
	Address      string `json:"address"`
	Kind         string `json:"kind"`
	Name         string `json:"name,omitempty"`
	Members      int    `json:"members,omitempty"`
	Admin        bool   `json:"admin"`
	Muted        bool   `json:"muted"`
	Archived     bool   `json:"archived"`
	LastActivity string `json:"last_activity,omitempty"`
}

// The list is ordered by address, which no traffic moves: a chat active between
// two pages' reads is neither skipped nor answered twice. A page ends at its last
// chat's address, which a consumer holds as an opaque cursor.

func chatCursor(address string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(address))
}

func parseChatCursor(raw string) (string, error) {
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || len(data) == 0 {
		return "", errors.New("a cursor is the next_cursor a page answered")
	}
	return string(data), nil
}

// pageLimit reads ?limit=, CHATS_PAGE when absent and CHATS_PAGE_MAX at most.
func pageLimit(raw string) (int, error) {
	if raw == "" {
		return CHATS_PAGE, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("limit %q is a count of chats, 1 or more", raw)
	}
	return min(n, CHATS_PAGE_MAX), nil
}

// chatList is every chat of the list, in its order: the groups the account is
// in, and every chat the session's records hold. A channel the account only
// follows is no chat here, and is left out.
func (m *Manager) chatList(session *Session, joined []string) ([]chatListing, error) {
	byAddress := map[string]*chatListing{}
	records := &session.chats
	records.mu.Lock()
	if !records.gone {
		if err := m.loadChats(session); err != nil {
			records.mu.Unlock()
			return nil, err
		}
	}
	for address, rec := range records.chats {
		entry := &chatListing{Address: address, Kind: rec.kind.String(), Name: rec.name, Members: rec.members}
		if !rec.lastActivity.IsZero() {
			entry.LastActivity = rec.lastActivity.UTC().Format(time.RFC3339)
		}
		byAddress[address] = entry
	}
	records.mu.Unlock()
	for _, address := range joined {
		if byAddress[address] == nil {
			byAddress[address] = &chatListing{Address: address, Kind: chatGroup.String()}
		}
	}

	list := make([]chatListing, 0, len(byAddress))
	for address, entry := range byAddress {
		kind := chatKindOf(entry.Kind)
		switch kind {
		case chatGroup:
			if facts, ok := session.cachedGroup(address); ok {
				entry.Members, entry.Admin = facts.members, facts.admin
			}
		case chatChannel:
			if c, ok := session.cachedChannel(address); ok {
				if !c.runs {
					continue
				}
				entry.Admin = true
			}
		default:
			entry.Members = 0
		}
		if name := knownName(session, address, kind, ""); name != "" {
			entry.Name = name
		}
		list = append(list, *entry)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Address < list[j].Address })
	return list, nil
}

// chatSettings is whether the account muted a chat and archived it, as its app
// state says, which the device keeps: no read. A direct chat is looked up under
// its number and its LID, whichever the app state names it by.
func chatSettings(ctx context.Context, session *Session, address string, kind chatKind, now time.Time) (muted, archived bool) {
	if session.Client == nil || session.Client.Store == nil || session.Client.Store.ChatSettings == nil {
		return false, false
	}
	jid := addressJID(address)
	jids := []types.JID{jid}
	if lids := session.Client.Store.LIDs; kind == chatDirect && lids != nil {
		var other types.JID
		if jid.Server == types.HiddenUserServer {
			other, _ = lids.GetPNForLID(ctx, jid)
		} else {
			other, _ = lids.GetLIDForPN(ctx, jid)
		}
		if !other.IsEmpty() {
			jids = append(jids, other)
		}
	}
	for _, jid := range jids {
		if settings, err := session.Client.Store.ChatSettings.GetChatSettings(ctx, jid); err == nil && settings.Found {
			return settings.MutedUntil.After(now), settings.Archived
		}
	}
	return false, false
}

// handleChatList is GET /sessions/{session}/chats: every group the account is
// in, and every other chat the bridge has seen since pairing, by address, a page
// at a time.
// The groups are those last read whole; with none read in this process, they are
// read now, which needs the session's link.
func (s *Server) handleChatList(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, false)
	if session == nil {
		return
	}
	query := r.URL.Query()
	limit, err := pageLimit(query.Get("limit"))
	if err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	after := ""
	if raw := query.Get("cursor"); raw != "" {
		if after, err = parseChatCursor(raw); err != nil {
			apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
			return
		}
	}
	joined, err := s.manager.joinedOf(r.Context(), session)
	if errors.Is(err, errNotLinked) {
		apiError(w, r, http.StatusServiceUnavailable, "not_connected", "session not connected, and its groups not read yet", nil)
		return
	}
	if err != nil {
		callFailed(w, r, err)
		return
	}
	list, err := s.manager.chatList(session, joined)
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	start := sort.Search(len(list), func(i int) bool { return list[i].Address > after })
	page := list[start:min(start+limit, len(list))]
	now := time.Now()
	for i := range page {
		page[i].Muted, page[i].Archived = chatSettings(r.Context(), session, page[i].Address, chatKindOf(page[i].Kind), now)
	}
	var next *string
	if end := start + len(page); end < len(list) {
		cursor := chatCursor(page[len(page)-1].Address)
		next = &cursor
	}
	writeJSON(w, map[string]any{"chats": page, "next_cursor": next})
}

// chatFacts is one chat's facts, each where WhatsApp has it: a group's member
// count, whether the account is an admin there and the community it sits in; a
// channel is a broadcast, which the account runs.
type chatFacts struct {
	Address   string `json:"address"`
	Kind      string `json:"kind"`
	Name      string `json:"name,omitempty"`
	Members   int    `json:"members,omitempty"`
	Admin     *bool  `json:"admin,omitempty"`
	Broadcast bool   `json:"broadcast,omitempty"`
	Community string `json:"community,omitempty"`
}

// groupFactsOf is a group's facts as the bridge holds them.
func groupFactsOf(session *Session, address string, facts groupFacts) chatFacts {
	return chatFacts{
		Address:   address,
		Kind:      chatGroup.String(),
		Name:      session.groupName(address),
		Members:   facts.members,
		Admin:     new(facts.admin),
		Community: session.groupName(facts.parent),
	}
}

// chatOf reads {chat}: digits, or +E.164, are a number's direct chat; any other
// chat is named by its JID. It answers the chat's address as its items name it,
// its JID and its kind, or writes the refusal.
func chatOf(w http.ResponseWriter, r *http.Request, session *Session) (string, types.JID, chatKind, bool) {
	raw := strings.TrimSpace(r.PathValue("chat"))
	var jid types.JID
	if !strings.Contains(raw, "@") {
		if number := strings.TrimPrefix(raw, "+"); number != "" && digitsOf(number) == number {
			jid = types.NewJID(number, types.DefaultUserServer)
		}
	} else if parsed, err := types.ParseJID(raw); err == nil && parsed.User != "" {
		jid = parsed.ToNonAD()
	}
	if jid.IsEmpty() {
		apiError(w, r, http.StatusBadRequest, "", fmt.Sprintf("%q is no chat: digits, <lid>@lid, <id>@g.us, <id>@newsletter or <id>@broadcast", raw), nil)
		return "", jid, 0, false
	}
	address, kind, ok := seenAddress(session, jid, types.JID{})
	if !ok {
		apiError(w, r, http.StatusNotFound, "unknown_chat", raw+" is no chat of the account's", nil)
		return "", jid, 0, false
	}
	return address, jid, kind, true
}

// seenRecord is a copy of the session's record of a chat; ok is false when the
// bridge has seen nothing of it.
func (m *Manager) seenRecord(session *Session, address string) (seenChat, bool, error) {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return seenChat{}, false, nil
	}
	if err := m.loadChats(session); err != nil {
		return seenChat{}, false, err
	}
	rec := records.chats[address]
	if rec == nil {
		return seenChat{}, false, nil
	}
	return *rec, true, nil
}

// groupInfoOf reads a group's info, within the account's limit for groups.
func (m *Manager) groupInfoOf(ctx context.Context, session *Session, jid types.JID) (*types.GroupInfo, error) {
	var info *types.GroupInfo
	err := m.limited(ctx, session, familyGroups, 0, func() (err error) {
		info, err = m.wireOf(session).GetGroupInfo(ctx, jid)
		return err
	})
	return info, err
}

// notInGroup is WhatsApp saying the account is in no such group.
func notInGroup(err error) bool {
	var iq *whatsmeow.IQError
	return errors.Is(err, whatsmeow.ErrGroupNotFound) || errors.Is(err, whatsmeow.ErrNotInGroup) ||
		(errors.As(err, &iq) && iq.Code == http.StatusNotFound)
}

// handleChat is GET /sessions/{session}/chats/{chat}: one chat's facts. A
// group's are those the bridge keeps, or read now; a group the account is not
// in, and any other chat, is answered from the bridge's record of it, and is
// unknown when the bridge has seen none of it.
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, false)
	if session == nil {
		return
	}
	address, jid, kind, ok := chatOf(w, r, session)
	if !ok {
		return
	}
	rec, seen, err := s.manager.seenRecord(session, address)
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	unknown := func() {
		apiError(w, r, http.StatusNotFound, "unknown_chat", "the account is in no chat "+address+", and the bridge has seen none", nil)
	}
	facts := chatFacts{Address: address, Kind: kind.String(), Name: rec.name}
	switch kind {
	case chatGroup:
		if cached, known := session.cachedGroup(address); known {
			writeJSON(w, groupFactsOf(session, address, cached))
			return
		}
		if s.manager.linked(session) {
			info, err := s.manager.groupInfoOf(r.Context(), session, jid)
			switch {
			case err == nil:
				writeJSON(w, groupFactsOf(session, address, session.noteGroup(info, ownUsers(session)...)))
				return
			case !notInGroup(err):
				callFailed(w, r, err)
				return
			}
		} else if !seen {
			apiError(w, r, http.StatusServiceUnavailable, "not_connected", "session not connected", nil)
			return
		}
		// a group the account left, or one whose facts the link cannot read now
		if !seen {
			unknown()
			return
		}
		facts.Members = rec.members
	case chatChannel:
		c, known := session.cachedChannel(address)
		if (known && !c.runs) || (!known && !seen) {
			unknown()
			return
		}
		facts.Broadcast = true
		if known {
			facts.Admin = new(true)
			if c.name != "" {
				facts.Name = c.name
			}
		}
	default:
		if !seen {
			unknown()
			return
		}
	}
	if name := knownName(session, address, kind, ""); name != "" {
		facts.Name = name
	}
	writeJSON(w, facts)
}

// handleChatJoin is POST /sessions/{session}/chats/join: WhatsApp's invite links
// are not joined through the bridge.
func (s *Server) handleChatJoin(w http.ResponseWriter, r *http.Request) {
	if session := s.readSession(w, r, false); session == nil {
		return
	}
	apiError(w, r, http.StatusNotImplemented, "unsupported", "joining a chat is not this bridge's",
		map[string]any{"capability": "chats.join"})
}

// roomFailed answers a write on a group WhatsApp did not make: its rate; no such
// group; the account no admin there, or the group forbidding it; any other
// refusal of WhatsApp's for good; else the link's.
func roomFailed(w http.ResponseWriter, r *http.Request, chat string, err error) {
	var iq *whatsmeow.IQError
	switch {
	case limitedAnswer(w, r, err):
	case notInGroup(err):
		apiError(w, r, http.StatusNotFound, "unknown_chat", "the account is in no group "+chat+": "+err.Error(), nil)
	case errors.As(err, &iq) && (iq.Code == http.StatusUnauthorized || iq.Code == http.StatusForbidden):
		apiError(w, r, http.StatusForbidden, "", groupErrorText(err), nil)
	case errors.As(err, &iq) && iq.Code >= 400 && iq.Code < 500:
		apiError(w, r, http.StatusUnprocessableEntity, "refused", err.Error(), nil)
	default:
		sendError(w, r, err)
	}
}

// roomRequest reads a write's body.
func roomRequest(w http.ResponseWriter, r *http.Request) (groupRequest, bool) {
	var req groupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, r, http.StatusBadRequest, "", "the body is no JSON: "+err.Error(), nil)
		return req, false
	}
	return req, true
}

// roomMembers reads the people a write names, or writes the refusal.
func roomMembers(w http.ResponseWriter, r *http.Request, req groupRequest) ([]types.JID, bool) {
	members, err := memberJIDs(req.Members)
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
		return nil, false
	}
	return members, true
}

// roomName reads the name a write gives a group, or writes the refusal.
func roomName(w http.ResponseWriter, r *http.Request, req groupRequest) (string, bool) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", "a group needs a name", nil)
	}
	return name, name != ""
}

// roomOf answers the session and the group a write on {chat} names: it needs the
// session's link, and only a group's members and name are written on WhatsApp.
func (s *Server) roomOf(w http.ResponseWriter, r *http.Request) (*Session, types.JID, bool) {
	session := s.readSession(w, r, true)
	if session == nil {
		return nil, types.JID{}, false
	}
	jid, err := groupJID(r.PathValue("chat"))
	if err != nil || jid.User == "" {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid",
			r.PathValue("chat")+" is not a group: only a group's name and members are written on WhatsApp", nil)
		return nil, types.JID{}, false
	}
	return session, jid.ToNonAD(), true
}

// handleChatCreate is POST /sessions/{session}/chats {name, members}: a group
// made under the name, with these people in it and the account. The answer is
// the group, with not_added naming each seat WhatsApp would not fill; the group
// exists either way.
func (s *Server) handleChatCreate(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, true)
	if session == nil {
		return
	}
	req, ok := roomRequest(w, r)
	if !ok {
		return
	}
	name, ok := roomName(w, r, req)
	if !ok {
		return
	}
	members, ok := roomMembers(w, r, req)
	if !ok {
		return
	}
	var info *types.GroupInfo
	err := s.manager.limited(r.Context(), session, familyGroups, 0, func() (err error) {
		info, err = s.manager.wireOf(session).CreateGroup(r.Context(), whatsmeow.ReqCreateGroup{Name: name, Participants: members})
		return err
	})
	if err != nil {
		roomFailed(w, r, "", err)
		return
	}
	refused := seatRefusals(session, info.Participants)
	seated := make([]types.GroupParticipant, 0, len(info.Participants))
	for _, p := range info.Participants {
		if p.Error == 0 {
			seated = append(seated, p)
		}
	}
	made := *info
	made.Participants, made.ParticipantCount = seated, 0
	address := made.JID.ToNonAD().String()
	facts := session.noteGroup(&made, ownUsers(session)...)
	session.joined.note(address, true)
	if refused == nil {
		refused = []seatRefusal{}
	}
	writeJSON(w, struct {
		chatFacts
		NotAdded []seatRefusal `json:"not_added"`
	}{groupFactsOf(session, address, facts), refused})
}

// handleChatRename is PATCH /sessions/{session}/chats/{chat} {name}.
func (s *Server) handleChatRename(w http.ResponseWriter, r *http.Request) {
	session, jid, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	req, ok := roomRequest(w, r)
	if !ok {
		return
	}
	name, ok := roomName(w, r, req)
	if !ok {
		return
	}
	err := s.manager.limited(r.Context(), session, familyGroups, 0, func() error {
		return s.manager.wireOf(session).SetGroupName(r.Context(), jid, name)
	})
	if err != nil {
		roomFailed(w, r, jid.String(), err)
		return
	}
	session.noteGroupName(jid.String(), name)
	writeJSON(w, map[string]any{})
}

// handleChatLeave is DELETE /sessions/{session}/chats/{chat}: the account
// leaves the group.
func (s *Server) handleChatLeave(w http.ResponseWriter, r *http.Request) {
	session, jid, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	err := s.manager.limited(r.Context(), session, familyGroups, 0, func() error {
		return s.manager.wireOf(session).LeaveGroup(r.Context(), jid)
	})
	if err != nil {
		roomFailed(w, r, jid.String(), err)
		return
	}
	session.joined.note(jid.String(), false)
	writeJSON(w, map[string]any{})
}

// handleChatAdd is POST /sessions/{session}/chats/{chat}/members {members}. A
// seat WhatsApp would not fill fails the call, 422 naming each in not_added: the
// consumer asked for all of them, and the ones that made it are in the group.
func (s *Server) handleChatAdd(w http.ResponseWriter, r *http.Request) {
	session, jid, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	req, ok := roomRequest(w, r)
	if !ok {
		return
	}
	members, ok := roomMembers(w, r, req)
	if !ok {
		return
	}
	var seats []types.GroupParticipant
	err := s.manager.limited(r.Context(), session, familyGroups, 0, func() (err error) {
		seats, err = s.manager.wireOf(session).UpdateGroupParticipants(r.Context(), jid, members, whatsmeow.ParticipantChangeAdd)
		return err
	})
	if err != nil {
		roomFailed(w, r, jid.String(), err)
		return
	}
	if refused := seatRefusals(session, seats); len(refused) > 0 {
		apiError(w, r, http.StatusUnprocessableEntity, "refused", fmt.Sprintf("%d of %d not added", len(refused), len(members)),
			map[string]any{"not_added": refused})
		return
	}
	writeJSON(w, map[string]any{})
}

// handleChatRemove is DELETE /sessions/{session}/chats/{chat}/members
// {members}. Each is found among the group's members first, so the removal names
// them the way the group does (a LID-addressed group does not know its people by
// number); somebody not in the group fails the call, 422 naming each in
// not_removed, before anything is sent.
func (s *Server) handleChatRemove(w http.ResponseWriter, r *http.Request) {
	session, jid, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	req, ok := roomRequest(w, r)
	if !ok {
		return
	}
	wanted, ok := roomMembers(w, r, req)
	if !ok {
		return
	}
	info, err := s.manager.groupInfoOf(r.Context(), session, jid)
	if err != nil {
		roomFailed(w, r, jid.String(), err)
		return
	}
	session.noteAddressingMode(info.JID.String(), info.AddressingMode)
	seats, missing := seatsOf(session, info, wanted)
	if len(missing) > 0 {
		refused := make([]seatRefusal, len(missing))
		for i, address := range missing {
			refused[i] = seatRefusal{Address: address, Message: "not in the group"}
		}
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", strings.Join(missing, ", ")+" not in the group",
			map[string]any{"not_removed": refused})
		return
	}
	var gone []types.GroupParticipant
	err = s.manager.limited(r.Context(), session, familyGroups, 0, func() (err error) {
		gone, err = s.manager.wireOf(session).UpdateGroupParticipants(r.Context(), jid, seats, whatsmeow.ParticipantChangeRemove)
		return err
	})
	if err != nil {
		roomFailed(w, r, jid.String(), err)
		return
	}
	if refused := seatRefusals(session, gone); len(refused) > 0 {
		apiError(w, r, http.StatusUnprocessableEntity, "refused", fmt.Sprintf("%d of %d not removed", len(refused), len(seats)),
			map[string]any{"not_removed": refused})
		return
	}
	writeJSON(w, map[string]any{})
}
