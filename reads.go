package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// The read family (API.md): what a consumer reads of a session's account, under
// /sessions/{session}. A read answers what the consumer asked for and keeps
// nothing in the stream, beyond a person's profile, which is posted on the
// contacts feed as every read of it is. Each read of WhatsApp goes through the
// account's limits (limits.go).

// readRoutes registers the read family on the session's routes.
func (s *Server) readRoutes(session *http.ServeMux) {
	session.HandleFunc("GET /sessions/{session}/people/{peer}", s.auth2(s.handlePerson))
	session.HandleFunc("GET /sessions/{session}/people/{peer}/picture", s.auth2(s.handlePersonPicture))
	session.HandleFunc("GET /sessions/{session}/chats/{chat}/members", s.auth2(s.handleMembers))
	session.HandleFunc("GET /sessions/{session}/contacts", s.auth2(s.handleSessionContacts))
}

// readSession answers the session a read names, or writes the refusal. A read
// that asks WhatsApp needs the session's link.
func (s *Server) readSession(w http.ResponseWriter, r *http.Request, linked bool) *Session {
	contract2Route(r)
	ref := r.PathValue("session")
	session, ok := s.session(w, r, ref)
	if !ok {
		return nil
	}
	if session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session "+ref, nil)
		return nil
	}
	if linked && !s.manager.wireOf(session).IsConnected() {
		apiError(w, r, http.StatusServiceUnavailable, "not_connected", "session not connected", nil)
		return nil
	}
	return session
}

// callFailed answers a call WhatsApp did not answer: its rate, or its refusal.
func callFailed(w http.ResponseWriter, r *http.Request, err error) {
	if !limitedAnswer(w, r, err) {
		sendError(w, r, err)
	}
}

// errUnknownPeer is a person the bridge cannot address.
var errUnknownPeer = errors.New("unknown peer")

// peerRef is a person as a path names them: the account itself, a phone number
// (+E.164 or its digits), or a LID.
type peerRef struct {
	self bool
	jid  types.JID
}

// parsePeer reads {peer}. A kind WhatsApp has not (an @handle) is unsupported,
// and the error names the capability that says so.
func parsePeer(raw string) (peerRef, string, error) {
	switch {
	case raw == "self":
		return peerRef{self: true}, "", nil
	case strings.HasPrefix(raw, "@"):
		return peerRef{}, "people.kinds", fmt.Errorf("%s: WhatsApp has no handles, name a person by number or LID", raw)
	}
	number := strings.TrimPrefix(raw, "+")
	if number != "" && digitsOf(number) == number {
		return peerRef{jid: types.NewJID(number, types.DefaultUserServer)}, "", nil
	}
	if jid, err := types.ParseJID(raw); err == nil && jid.User != "" &&
		(jid.Server == types.HiddenUserServer || jid.Server == types.DefaultUserServer) {
		return peerRef{jid: jid.ToNonAD()}, "", nil
	}
	return peerRef{}, "", fmt.Errorf("%q is no person: +<E.164>, digits, <lid>@lid or self", raw)
}

// peerOf reads {peer}, or writes the refusal.
func peerOf(w http.ResponseWriter, r *http.Request) (peerRef, bool) {
	peer, capability, err := parsePeer(r.PathValue("peer"))
	switch {
	case capability != "":
		apiError(w, r, http.StatusNotImplemented, "unsupported", err.Error(), map[string]any{"capability": capability})
	case err != nil:
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
	}
	return peer, err == nil
}

// resolvePeer is the person a peer names: their canonical address, the JID
// WhatsApp knows them by, and whether an account answers there. A number is
// filed under the one WhatsApp files its user under (resolveChat), asking ask.
func (m *Manager) resolvePeer(
	ctx context.Context, session *Session, peer peerRef,
	ask func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error),
) (string, types.JID, bool, error) {
	switch {
	case peer.self:
		return session.Address, types.NewJID(session.Address, types.DefaultUserServer), true, nil
	case peer.jid.Server == types.HiddenUserServer:
		address := peer.jid.String()
		if session.Client != nil {
			address = canonicalUser(session, peer.jid, types.JID{})
		}
		return address, peer.jid, true, nil
	}
	named, known, err := resolveChatBy(ctx, session, peer.jid, ask)
	if err != nil {
		return "", types.JID{}, false, err
	}
	return named.User, named, known, nil
}

// personAnswer is GET …/people/{peer}. WhatsApp has no usernames.
type personAnswer struct {
	Address    string       `json:"address"`
	OnPlatform bool         `json:"on_platform"`
	Name       *string      `json:"name"`
	Username   *string      `json:"username"`
	Profile    *ProfileData `json:"profile"`
}

// readPerson resolves a person and reads their profile afresh. Somebody else's
// is posted on the contacts feed, as every read of a profile is; the account's
// own is its `profile` word's, which a consumer reads on hearing that word, so
// reading it posts nothing. A number with no account behind it answers so; a
// LID WhatsApp says nothing of is unknown.
func (m *Manager) readPerson(ctx context.Context, session *Session, peer peerRef) (personAnswer, error) {
	// the read as a whole is within the account's limit for people (handlePerson)
	address, jid, known, err := m.resolvePeer(ctx, session, peer, m.wireOf(session).IsOnWhatsApp)
	if err != nil {
		return personAnswer{}, err
	}
	answer := personAnswer{Address: address, OnPlatform: known}
	if !known {
		return answer, nil
	}
	person := queuedPerson{address: address, jid: jid}
	var (
		profile ProfileData
		read    bool
	)
	if peer.self {
		infos, err := m.readUserInfo(ctx, session, []types.JID{jid})
		if err != nil {
			return personAnswer{}, err
		}
		var info types.UserInfo
		if info, read = infos[jid]; read {
			profile = profileOf(info, time.Now())
			profile.Picture = m.pictureOf(ctx, session, person, info.PictureID)
		}
	} else {
		profiles, err := m.postProfiles(ctx, session, []queuedPerson{person})
		if err != nil {
			return personAnswer{}, err
		}
		profile, read = profiles[address]
	}
	if !read && peer.jid.Server == types.HiddenUserServer {
		return personAnswer{}, errUnknownPeer
	}
	if read {
		answer.Profile = &profile
	}
	name := ""
	if peer.self {
		name = ownName(session)
	} else if name = strings.TrimSpace(profile.VerifiedName); name == "" {
		name = wireNameOf(ctx, session, jid, addressJID(address))
	}
	if name != "" {
		answer.Name = &name
	}
	return answer, nil
}

// wireNameOf is the name the wire gives a person under any of their JIDs, ""
// when the session keeps no book or it names none.
func wireNameOf(ctx context.Context, session *Session, jids ...types.JID) string {
	if session.Client == nil || session.Client.Store == nil || session.Client.Store.Contacts == nil {
		return ""
	}
	for _, jid := range jids {
		if contact, err := session.Client.Store.Contacts.GetContact(ctx, jid.ToNonAD()); err == nil {
			if name := wireName(contact); name != "" {
				return name
			}
		}
	}
	return ""
}

// handlePerson is GET /sessions/{session}/people/{peer}: who answers at a
// number, a LID or the account itself, and their profile read afresh. It is one
// of the account's reads of people (limits.go).
func (s *Server) handlePerson(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, true)
	if session == nil {
		return
	}
	peer, ok := peerOf(w, r)
	if !ok {
		return
	}
	var answer personAnswer
	err := s.manager.limited(r.Context(), session, familyPeople, 1, func() (err error) {
		answer, err = s.manager.readPerson(r.Context(), session, peer)
		return err
	})
	if errors.Is(err, errUnknownPeer) {
		apiError(w, r, http.StatusNotFound, "unknown_peer", "WhatsApp says nothing of "+r.PathValue("peer"), nil)
		return
	}
	if err != nil {
		callFailed(w, r, err)
		return
	}
	writeJSON(w, answer)
}

// handlePersonPicture is GET /sessions/{session}/people/{peer}/picture: the
// picture's bytes, ?size=small (the thumbnail, the default) or large, with its
// id. A picture the person has none of, or hides from the account, is none.
func (s *Server) handlePersonPicture(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, true)
	if session == nil {
		return
	}
	peer, ok := peerOf(w, r)
	if !ok {
		return
	}
	preview := true
	switch size := r.URL.Query().Get("size"); size {
	case "", "small":
	case "large":
		preview = false
	default:
		apiError(w, r, http.StatusBadRequest, "", fmt.Sprintf("size %q is small or large", size), nil)
		return
	}
	_, jid, known, err := s.manager.resolvePeer(r.Context(), session, peer, s.manager.askOnWhatsApp(session))
	if err != nil {
		callFailed(w, r, err)
		return
	}
	if !known {
		apiError(w, r, http.StatusNotFound, "unknown_peer", r.PathValue("peer")+" is not on WhatsApp", nil)
		return
	}
	var info *types.ProfilePictureInfo
	err = s.manager.limited(r.Context(), session, familyPicture, 0, func() (err error) {
		info, err = s.manager.wireOf(session).GetProfilePictureInfo(r.Context(), jid,
			&whatsmeow.GetProfilePictureParams{Preview: preview})
		return err
	})
	if errors.Is(err, whatsmeow.ErrProfilePictureNotSet) || errors.Is(err, whatsmeow.ErrProfilePictureUnauthorized) ||
		(err == nil && (info == nil || info.URL == "")) {
		apiError(w, r, http.StatusNotFound, "no_picture", "no picture the account may see", nil)
		return
	}
	if err != nil {
		callFailed(w, r, err)
		return
	}
	release, err := holdMedia(r.Context(), PICTURE_MAX)
	if err != nil {
		return // the reader is gone
	}
	defer release()
	data, mimeType, err := downloadPicture(r.Context(), info.URL)
	if err != nil {
		apiError(w, r, http.StatusServiceUnavailable, "", "picture: "+err.Error(), nil)
		return
	}
	w.Header().Set("Content-Type", mimeType)
	w.Header().Set("Picture-Id", info.ID)
	defer boundReader(w)()
	_, _ = w.Write(data)
}

// memberAnswer is one seat of a group: the person, the name the account has for
// them, and their role. WhatsApp says neither when they joined nor who asked
// them in.
type memberAnswer struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
	Role    string `json:"role"`
}

// roleOf is a seat's role: a group's super-admin is its creator.
func roleOf(p types.GroupParticipant) string {
	switch {
	case p.IsSuperAdmin:
		return "creator"
	case p.IsAdmin:
		return "admin"
	}
	return "member"
}

// handleMembers is GET /sessions/{session}/chats/{chat}/members: a group's
// roster, read afresh, in one page. WhatsApp may list only some of a big
// group's members, which complete says. Only a group has a roster here.
func (s *Server) handleMembers(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, true)
	if session == nil {
		return
	}
	chat := r.PathValue("chat")
	jid, err := types.ParseJID(chat)
	if err != nil || jid.Server != types.GroupServer || jid.User == "" {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", chat+" is not a group: only a group has members on WhatsApp", nil)
		return
	}
	var info *types.GroupInfo
	err = s.manager.limited(r.Context(), session, familyGroups, 0, func() (err error) {
		info, err = s.manager.wireOf(session).GetGroupInfo(r.Context(), jid)
		return err
	})
	if errors.Is(err, whatsmeow.ErrGroupNotFound) || errors.Is(err, whatsmeow.ErrNotInGroup) {
		apiError(w, r, http.StatusNotFound, "unknown_chat", "the account is in no group "+chat, nil)
		return
	}
	if err != nil {
		callFailed(w, r, err)
		return
	}
	session.noteGroup(info, ownUsers(session)...)
	members := make([]memberAnswer, 0, len(info.Participants))
	for _, p := range info.Participants {
		person := personOf(session, p.JID, p.PhoneNumber, p.DisplayName)
		members = append(members, memberAnswer{Address: person.Address, Name: person.Name, Role: roleOf(p)})
	}
	writeJSON(w, map[string]any{
		"members":     members,
		"next_cursor": nil,
		"complete":    info.ParticipantCount <= len(info.Participants),
		"hidden":      false,
	})
}

// bookEntry is one entry of the address book as contract 2 answers it.
type bookEntry struct {
	Address string `json:"address"`
	Name    string `json:"name"`
}

// handleSessionContacts is GET /sessions/{session}/contacts?q=: the address
// book's entries a query matches, by GET /contacts/{address}'s rule.
func (s *Server) handleSessionContacts(w http.ResponseWriter, r *http.Request) {
	session := s.readSession(w, r, false)
	if session == nil {
		return
	}
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	if query == "" {
		apiError(w, r, http.StatusUnprocessableEntity, "invalid", "a contact lookup needs a query, q", nil)
		return
	}
	found, err := lookupContacts(r.Context(), session, query)
	if errors.Is(err, errNoAddressBook) {
		apiError(w, r, http.StatusServiceUnavailable, "not_connected", err.Error(), nil)
		return
	}
	if err != nil {
		apiError(w, r, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	entries := make([]bookEntry, len(found))
	for i, entry := range found {
		entries[i] = bookEntry{Address: entry.Address, Name: nameOf(entry)}
	}
	writeJSON(w, map[string]any{"contacts": entries})
}
