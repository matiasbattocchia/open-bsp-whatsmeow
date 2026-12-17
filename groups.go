package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// The group routes: a consumer opens and changes the account's groups through
// the same session its messages ride. Each call answers when WhatsApp has, and
// keeps nothing — the group is WhatsApp's, and what the consumer sees of a change
// afterwards is the group's own line about it.
//
// The routes sit at their own root, beside /contacts, for the reason that one
// does: a pattern under /sessions/{address}/ collides with /sessions/pending/{id}.
// {address} is the session, the way every other route names it; {group} is the
// group's JID, the conversation_address every message in it carries.
//
// Members are canonical phone digits both ways, the namespace every other
// address the bridge emits is in. A LID-addressed group knows its people by LID,
// so a removal is resolved against the roster and sent under the JID the group
// itself uses; an addition goes by number, which the server maps.

// groupRequest is the body of a create, a rename, an add and a removal: the
// fields each takes, the rest ignored.
type groupRequest struct {
	Name    string   `json:"name"`
	Members []string `json:"members"`
}

// groupMember is one seat on the roster as the consumer reads it: the canonical
// address, the name the wire gives the person when it has one, and whether the
// seat is an admin's.
type groupMember struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
	Admin   bool   `json:"admin,omitempty"`
}

// groupView is what a group looks like from outside: its address, its subject,
// and who is in it.
type groupView struct {
	Address string        `json:"address"`
	Name    string        `json:"name,omitempty"`
	Members []groupMember `json:"members"`
}

// groupFacts is what every line of a group says of it: how many are in it,
// whether the account is an admin or super-admin there, and the JID of the
// community it belongs to ("" when none).
type groupFacts struct {
	members int
	admin   bool
	parent  string
}

// factsOf reads a group's facts off its info. own names the account by the user
// part of each JID it goes by, number and LID. WhatsApp counts a big group's
// members in its size and may list only some of them, its admins among them.
func factsOf(info *types.GroupInfo, own ...string) groupFacts {
	facts := groupFacts{members: max(info.ParticipantCount, len(info.Participants))}
	for _, p := range info.Participants {
		if (p.IsAdmin || p.IsSuperAdmin) && isOwn(p, own) {
			facts.admin = true
		}
	}
	if !info.LinkedParentJID.IsEmpty() {
		facts.parent = info.LinkedParentJID.ToNonAD().String()
	}
	return facts
}

// isOwn is whether a seat is the account's, under any JID it goes by.
func isOwn(p types.GroupParticipant, own []string) bool {
	for _, user := range own {
		if user != "" && (p.JID.User == user || p.PhoneNumber.User == user || p.LID.User == user) {
			return true
		}
	}
	return false
}

// ownUsers is the user part of each JID the account goes by: its number, and
// its LID once the device knows it.
func ownUsers(session *Session) []string {
	own := []string{session.Address}
	if session.Client != nil && session.Client.Store != nil {
		if id := session.Client.Store.ID; id != nil {
			own = append(own, id.User)
		}
		own = append(own, session.Client.Store.LID.User)
	}
	return own
}

// GROUP_READ bounds a read of a group's info. A line waits for it, since every
// line of a group carries the group's facts, and a line whose group cannot be
// read in time goes without them.
const GROUP_READ = 10 * time.Second

// groupReader reads a group's info off the wire: Client.GetGroupInfo.
type groupReader func(ctx context.Context, jid types.JID) (*types.GroupInfo, error)

// readGroup answers a group's facts: kept from the last read, else read now and
// kept. The read names the group and, when it sits in a community the bridge
// has not named yet, reads the community's subject too; so does the first call
// after a read that sized the group alone (readGroupSize). ok is false when the
// group cannot be read.
func readGroup(session *Session, jid types.JID, read groupReader) (groupFacts, bool) {
	address := jid.ToNonAD().String()
	ctx, cancel := context.WithTimeout(context.Background(), GROUP_READ)
	defer cancel()
	if facts, ok := session.cachedGroup(address); ok {
		if session.takeCommunityDue(address) {
			nameCommunity(ctx, session, facts, read)
		}
		return facts, true
	}
	info, err := read(ctx, jid.ToNonAD())
	if err != nil || info == nil {
		return groupFacts{}, false
	}
	facts := session.noteGroup(info, ownUsers(session)...)
	nameCommunity(ctx, session, facts, read)
	return facts, true
}

// nameCommunity reads the subject of the community a group sits in, unless it
// sits in none or the bridge has named it already.
func nameCommunity(ctx context.Context, session *Session, facts groupFacts, read groupReader) {
	if facts.parent == "" || session.groupName(facts.parent) != "" {
		return
	}
	if parent, err := types.ParseJID(facts.parent); err == nil {
		if community, err := read(ctx, parent); err == nil && community != nil {
			session.noteGroupName(facts.parent, community.Name)
		}
	}
}

// readGroupSize reads the facts of a group whose size the judge needs and the
// session does not know, kept as any read is: one read, over the session's wire,
// while it is linked, within the account's limit for groups (limits.go). The
// community the group sits in is left for its first admitted line to name
// (readGroup), so a group the judge refuses costs the one read. ok is false when
// it is not read.
func (m *Manager) readGroupSize(session *Session, group types.JID) (groupFacts, bool) {
	if !m.linked(session) {
		return groupFacts{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), GROUP_READ)
	defer cancel()
	var info *types.GroupInfo
	err := m.limited(ctx, session, familyGroups, 0, func() (err error) {
		info, err = m.wireOf(session).GetGroupInfo(ctx, group)
		return err
	})
	if err != nil || info == nil {
		return groupFacts{}, false
	}
	facts := session.noteGroup(info, ownUsers(session)...)
	if facts.parent != "" && session.groupName(facts.parent) == "" {
		session.markCommunityDue(group.String())
	}
	return facts, true
}

// groupOf is readGroup over the session's own connection.
func groupOf(session *Session, jid types.JID) (groupFacts, bool) {
	address := jid.ToNonAD().String()
	if facts, ok := session.cachedGroup(address); session.Client == nil || (ok && !session.communityDue(address)) {
		return facts, ok
	}
	return readGroup(session, jid, session.Client.GetGroupInfo)
}

// readAllGroups reads every group the account is in at once, for the history
// import and the list of them: one query, where a group at a time would be
// hundreds. A community the list does not name is read on its own. It answers
// what it read.
func readAllGroups(session *Session, list func(context.Context) ([]*types.GroupInfo, error), read groupReader) ([]*types.GroupInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*GROUP_READ)
	defer cancel()
	infos, err := list(ctx)
	if err != nil {
		return nil, err
	}
	own := ownUsers(session)
	parents := map[string]bool{}
	for _, info := range infos {
		if info == nil {
			continue
		}
		if facts := session.noteGroup(info, own...); facts.parent != "" {
			parents[facts.parent] = true
		}
	}
	for parent := range parents {
		if session.groupName(parent) != "" {
			continue
		}
		if jid, err := types.ParseJID(parent); err == nil {
			if community, err := read(ctx, jid); err == nil && community != nil {
				session.noteGroupName(parent, community.Name)
			}
		}
	}
	return infos, nil
}

// groupListing is a group as the list of the account's groups names it: what
// every line of the group says of it, beside its address and subject.
type groupListing struct {
	Address   string `json:"address"`
	Name      string `json:"name,omitempty"`
	Members   int    `json:"members,omitempty"`
	Admin     bool   `json:"admin,omitempty"`
	Community string `json:"community,omitempty"`
}

// listGroups lists the groups the account is in, by name. A community itself is
// left out: it is no chat, and what it announces arrives in a group of its own,
// which is listed with the community's name.
func listGroups(session *Session, list func(context.Context) ([]*types.GroupInfo, error), read groupReader) ([]groupListing, error) {
	infos, err := readAllGroups(session, list, read)
	if err != nil {
		return nil, err
	}
	own := ownUsers(session)
	groups := make([]groupListing, 0, len(infos))
	for _, info := range infos {
		if info == nil || info.IsParent {
			continue
		}
		facts := factsOf(info, own...)
		groups = append(groups, groupListing{
			Address:   info.JID.ToNonAD().String(),
			Name:      info.Name,
			Members:   facts.members,
			Admin:     facts.admin,
			Community: session.groupName(facts.parent),
		})
	}
	sort.SliceStable(groups, func(i, j int) bool {
		if a, b := foldName(groups[i].Name), foldName(groups[j].Name); a != b {
			return a < b
		}
		return groups[i].Address < groups[j].Address
	})
	return groups, nil
}

// The account's groups are read whole as its session connects, and again once a
// GROUPS_EVERY at most, so that every group's facts are known from the start:
// watch_only judges a group by its member count, and a group of unknown size is
// read on its own first (readGroupSize). What is judged while the read is in
// flight waits for it (awaitGroups). The read is one of the account's calls
// for groups (limits.go); one that fails, or is refused for a flood, leaves the
// facts to be read a group at a time, as each group's first line does, and is
// tried again on the next connect, or within GROUPS_TICK. A group joined since
// is sized by WhatsApp's word that the account joined it, and read on its own by
// its first line.
const (
	GROUPS_EVERY = 24 * time.Hour
	GROUPS_TICK  = time.Hour
)

// joinedGroups is the account's groups as last read whole: when, which, and
// the read in flight.
type joinedGroups struct {
	mu sync.Mutex
	// When the last read that answered was made; zero when none has in this
	// process.
	readAt time.Time
	// The groups it named, by address, and those made since, less those left
	// through the bridge; a community itself is no chat, and is left out.
	groups map[string]bool
	// Why the last read failed, and when; nil once one answers.
	err      error
	failedAt time.Time
	// Closed as the read in flight ends; nil when none runs.
	running chan struct{}
	// The session is read daily (watchGroups).
	watching atomic.Bool
}

// note keeps that the account is in a group, or no longer is, as a write
// through the bridge says.
func (j *joinedGroups) note(address string, in bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if in {
		if j.groups == nil {
			j.groups = map[string]bool{}
		}
		j.groups[address] = true
	} else {
		delete(j.groups, address)
	}
}

// watchGroups reads the account's groups as its session connects, unless they
// were read within GROUPS_EVERY, and from then on whenever they are due, for as
// long as the session is the manager's. A session is watched once, however
// often it reconnects. Nothing here waits for the read: a connect is never held
// up by it.
func (m *Manager) watchGroups(session *Session) {
	if session.Address == "" {
		return
	}
	m.beginGroupsRead(session)
	if !session.joined.watching.CompareAndSwap(false, true) {
		return
	}
	go func() {
		ticker := time.NewTicker(GROUPS_TICK)
		defer ticker.Stop()
		for range ticker.C {
			if !m.holds(session) {
				return
			}
			if m.linked(session) {
				m.beginGroupsRead(session)
			}
		}
	}()
}

// beginGroupsRead starts a read of the account's groups whole, unless one is in
// flight or one answered within GROUPS_EVERY, and answers the end of the read in
// flight, nil when none runs. The read is in flight as this returns, so that
// what is judged after waits for it.
func (m *Manager) beginGroupsRead(session *Session) <-chan struct{} {
	j := &session.joined
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.running != nil {
		return j.running
	}
	if !m.hasWire(session) || (!j.readAt.IsZero() && m.now().Sub(j.readAt) < GROUPS_EVERY) {
		return nil
	}
	done := make(chan struct{})
	j.running = done
	go func() {
		infos, err := m.readJoinedGroups(session)
		j.mu.Lock()
		defer j.mu.Unlock()
		j.running, j.err = nil, err
		if err != nil {
			j.failedAt = m.now()
		} else {
			j.readAt, j.failedAt = m.now(), time.Time{}
			j.groups = make(map[string]bool, len(infos))
			for _, info := range infos {
				if info != nil && !info.IsParent {
					j.groups[info.JID.ToNonAD().String()] = true
				}
			}
		}
		close(done)
	}()
	return done
}

// readJoinedGroups is readAllGroups over the session's wire, within the
// account's limit for groups.
func (m *Manager) readJoinedGroups(session *Session) ([]*types.GroupInfo, error) {
	wire := m.wireOf(session)
	var infos []*types.GroupInfo
	err := m.limited(context.Background(), session, familyGroups, 0, func() (err error) {
		infos, err = readAllGroups(session, wire.GetJoinedGroups, wire.GetGroupInfo)
		return err
	})
	if err != nil {
		m.log.Warnf("Reading the groups of %s failed: %v — their facts are read a group at a time", session.key(), err)
	}
	return infos, err
}

// awaitGroups waits for a read of the account's groups in flight, at most
// GROUP_READ, and answers whether one ended: a group whose size is on its way is
// judged by it, rather than passed for being of unknown size.
func (m *Manager) awaitGroups(session *Session) bool {
	j := &session.joined
	j.mu.Lock()
	running := j.running
	j.mu.Unlock()
	if running == nil {
		return false
	}
	timer := time.NewTimer(GROUP_READ)
	defer timer.Stop()
	select {
	case <-running:
		return true
	case <-timer.C:
		return false
	}
}

// joinedOf is the groups the account is in, as last read whole. When no read
// has answered in this process, one is made now, or the one in flight waited
// for, which needs the session's link; its failure is the answer's.
func (m *Manager) joinedOf(ctx context.Context, session *Session) ([]string, error) {
	j := &session.joined
	for tried := false; ; tried = true {
		j.mu.Lock()
		if !j.readAt.IsZero() {
			groups := make([]string, 0, len(j.groups))
			for address := range j.groups {
				groups = append(groups, address)
			}
			j.mu.Unlock()
			return groups, nil
		}
		err := j.err
		j.mu.Unlock()
		switch {
		case tried && err != nil:
			return nil, err
		case tried:
			return nil, errors.New("the account's groups were not read")
		case !m.linked(session):
			return nil, errNotLinked
		}
		if done := m.beginGroupsRead(session); done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
}

// errNotLinked is a session with no link to WhatsApp right now.
var errNotLinked = errors.New("session not connected")

// readGroups has the account's groups read whole before the history import,
// which stamps their facts on every message it imports: the read in flight is
// waited for, or one made now unless one answered within GROUPS_EVERY, or one
// failed within GROUPS_TICK. A pairing's history comes in many syncs, and a read
// that failed for one would only fail again for the next.
func (m *Manager) readGroups(session *Session) {
	j := &session.joined
	j.mu.Lock()
	failed := j.running == nil && !j.failedAt.IsZero() && m.now().Sub(j.failedAt) < GROUPS_TICK
	j.mu.Unlock()
	if failed {
		return
	}
	if done := m.beginGroupsRead(session); done != nil {
		<-done
	}
}

// stampGroup puts a group's facts on a message bound for the feed.
func stampGroup(session *Session, message *WebhookMessage, facts groupFacts) {
	message.ConversationMembers = facts.members
	message.ConversationAdmin = facts.admin
	message.ConversationCommunity = session.groupName(facts.parent)
}

// stampEdit puts a group's facts on an edit.
func stampEdit(session *Session, edit *WebhookEdit, facts groupFacts) {
	edit.ConversationMembers = facts.members
	edit.ConversationAdmin = facts.admin
	edit.ConversationCommunity = session.groupName(facts.parent)
}

// stampRoom puts a group's facts on a room's line.
func stampRoom(session *Session, room *WebhookRoom, facts groupFacts) {
	room.Members = facts.members
	room.Admin = facts.admin
	room.Community = session.groupName(facts.parent)
}

// groupSession answers the session a group route acts on, or writes the
// refusal: an unknown session is permanent, a disconnected one transient.
func (s *Server) groupSession(w http.ResponseWriter, r *http.Request) *Session {
	session, ok := s.session(w, r, r.PathValue("address"))
	if !ok {
		return nil
	}
	if session == nil {
		apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session "+r.PathValue("address"), nil)
		return nil
	}
	if !session.Client.IsConnected() {
		apiError(w, r, http.StatusServiceUnavailable, "not_connected", "session not connected", nil)
		return nil
	}
	return session
}

// groupJID parses the {group} segment: it must be a group's JID, since every
// other chat has no roster to change.
func groupJID(raw string) (types.JID, error) {
	jid, err := types.ParseJID(raw)
	if err != nil {
		return types.JID{}, fmt.Errorf("%s is not a JID: %w", raw, err)
	}
	if jid.Server != types.GroupServer {
		return types.JID{}, fmt.Errorf("%s is not a group", raw)
	}
	return jid, nil
}

// memberJIDs turns the consumer's addresses into the JIDs the wire takes:
// digits are a phone number; a full JID passes as it is.
func memberJIDs(addresses []string) ([]types.JID, error) {
	jids := make([]types.JID, 0, len(addresses))
	for _, address := range addresses {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}
		if strings.Contains(address, "@") {
			jid, err := types.ParseJID(address)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", address, err)
			}
			jids = append(jids, jid)
			continue
		}
		if digitsOf(address) != address {
			return nil, fmt.Errorf("%s is not a phone number", address)
		}
		jids = append(jids, types.NewJID(address, types.DefaultUserServer))
	}
	if len(jids) == 0 {
		return nil, errors.New("no members named")
	}
	return jids, nil
}

// groupErrorStatus maps a group query's failure onto the transient/permanent
// split the dispatch uses. WhatsApp answers a group IQ it will not honour with
// a code of its own — 401 when the account is no admin of the group, 403 when
// the group forbids it, 404 when there is no such group, 406 when the subject is
// unacceptable — and that is a permanent answer for these bytes, so the code
// rides through as a 4xx. Its 401 becomes a 403 here: a 401 from this server
// means the bearer, not the group. Everything else is the network, and 502.
func groupErrorStatus(err error) int {
	var iq *whatsmeow.IQError
	if errors.As(err, &iq) && iq.Code >= 400 && iq.Code < 500 {
		if iq.Code == http.StatusUnauthorized {
			return http.StatusForbidden
		}
		return iq.Code
	}
	return http.StatusBadGateway
}

// groupErrorText says what the code means in the group's terms, where WhatsApp's
// own word (`not-authorized`) does not.
func groupErrorText(err error) string {
	var iq *whatsmeow.IQError
	if errors.As(err, &iq) {
		switch iq.Code {
		case http.StatusUnauthorized:
			return fmt.Sprintf("%v — the account is not an admin of the group", err)
		case http.StatusNotFound:
			return fmt.Sprintf("%v — the account is in no such group", err)
		}
	}
	return err.Error()
}

// participantFailures reads the seats the server would not fill off the answer to
// a create or an add: each names its address and WhatsApp's code for it — 403 for
// somebody whose settings keep strangers from adding them (an invite is the way
// in), 409 for somebody already in — so the consumer can say who did not make it.
func participantFailures(session *Session, seats []types.GroupParticipant) []string {
	var failed []string
	for _, refusal := range seatRefusals(session, seats) {
		failed = append(failed, refusal.Address+": "+refusal.Message)
	}
	return failed
}

// seatRefusal is a seat WhatsApp would not fill, or empty: the person, and why,
// WhatsApp's code first.
type seatRefusal struct {
	Address string `json:"address"`
	Message string `json:"message"`
}

// seatRefusals reads the seats WhatsApp refused off its answer to a create, an
// add or a removal.
func seatRefusals(session *Session, seats []types.GroupParticipant) []seatRefusal {
	var refused []seatRefusal
	for _, p := range seats {
		if p.Error == 0 {
			continue
		}
		why := fmt.Sprintf("%d", p.Error)
		switch p.Error {
		case http.StatusForbidden:
			why += " (their settings keep strangers from adding them — they join by invite)"
		case http.StatusConflict:
			why += " (already in the group)"
		}
		refused = append(refused, seatRefusal{Address: canonicalUser(session, p.JID, p.PhoneNumber), Message: why})
	}
	return refused
}

// rosterOf shapes a group's participants the way the consumer reads people:
// canonical digits, the name the wire has for them, the admin seats marked.
func rosterOf(session *Session, info *types.GroupInfo) []groupMember {
	members := make([]groupMember, 0, len(info.Participants))
	for _, p := range info.Participants {
		member := personOf(session, p.JID, p.PhoneNumber, p.DisplayName)
		member.Admin = p.IsAdmin || p.IsSuperAdmin
		members = append(members, member)
	}
	return members
}

// personOf is one person as the consumer reads people: canonical digits and
// the name the account has for them, none when the session keeps no book.
func personOf(session *Session, jid, alt types.JID, live string) groupMember {
	address := canonicalUser(session, jid, alt)
	name := ""
	if session.Client != nil && session.Client.Store != nil && session.Client.Store.Contacts != nil {
		name, _ = contactName(session, address, live)
	}
	return groupMember{Address: address, Name: name}
}

// groupChange shapes a change WhatsApp announced for a group, every field it
// moved. ok is false when the notification moved nothing the room's line says,
// which is a notification about participant versions alone.
func groupChange(session *Session, v *events.GroupInfo) (change WebhookRoom, ok bool) {
	change = WebhookRoom{Address: v.JID.String()}
	if v.Name != nil && v.Name.Name != "" {
		change.Name = v.Name.Name
		change.Renamed = true
	}
	people := func(jids []types.JID) []groupMember {
		var out []groupMember
		for _, jid := range jids {
			out = append(out, personOf(session, jid, types.JID{}, ""))
		}
		return out
	}
	change.Joined = people(v.Join)
	change.Left = people(v.Leave)
	change.Promoted = people(v.Promote)
	change.Demoted = people(v.Demote)
	if v.Topic != nil {
		about := v.Topic.Topic
		if v.Topic.TopicDeleted {
			about = ""
		}
		change.Description = &about
	}
	if v.Announce != nil {
		change.Announce = new(v.Announce.IsAnnounce)
	}
	if v.Locked != nil {
		change.Locked = new(v.Locked.IsLocked)
	}
	if v.Ephemeral != nil {
		timer := uint32(0)
		if v.Ephemeral.IsEphemeral {
			timer = v.Ephemeral.DisappearingTimer
		}
		change.Disappearing = &timer
	}
	if v.MembershipApprovalMode != nil {
		change.Approval = new(v.MembershipApprovalMode.IsJoinApprovalRequired)
	}
	change.InviteLink = v.NewInviteLink
	change.Deleted = v.Delete != nil && v.Delete.Deleted
	change.Suspended = v.Suspended
	change.Unsuspended = v.Unsuspended
	if v.Link != nil {
		change.Linked = []roomLink{linkOf(v.Link)}
	}
	if v.Unlink != nil {
		change.Unlinked = []roomLink{linkOf(v.Unlink)}
	}
	for _, node := range v.UnknownChanges {
		if node != nil {
			change.Unknown = append(change.Unknown, node.Tag)
		}
	}
	if !saysSomething(change) {
		return change, false
	}
	change.By = changedBy(session, v.Sender, v.SenderPN)
	if len(change.Joined) > 0 && v.JoinReason == "invite" {
		change.Reason = "invite"
	}
	change.Timestamp = changedAt(v.Timestamp).Format(time.RFC3339)
	return change, true
}

// saysSomething is whether a group's change moved anything its line would say.
func saysSomething(c WebhookRoom) bool {
	return c.Renamed || len(c.Joined) > 0 || len(c.Left) > 0 || len(c.Promoted) > 0 ||
		len(c.Demoted) > 0 || c.Description != nil || c.Announce != nil || c.Locked != nil ||
		c.Disappearing != nil || c.Approval != nil || c.InviteLink != nil || c.Deleted ||
		c.Suspended || c.Unsuspended || len(c.Linked) > 0 || len(c.Unlinked) > 0 ||
		len(c.Unknown) > 0
}

// linkOf is the group a community change names, and how it stands to this one.
func linkOf(change *types.GroupLinkChange) roomLink {
	return roomLink{
		Address: change.Group.JID.String(),
		Name:    change.Group.Name,
		Type:    string(change.Type),
	}
}

// joinedGroup shapes the account's own arrival in a group. A group made with
// the account in it arrives whole — created, its founding roster joined, its
// creator the one who did it; otherwise the account alone joined, added by the
// sender, or by nobody when it came in by the group's link.
func joinedGroup(session *Session, v *events.JoinedGroup) WebhookRoom {
	change := WebhookRoom{Address: v.JID.String(), Name: v.Name}
	at := time.Time{}
	if v.Type == "new" {
		change.Created = true
		change.Joined = rosterOf(session, &v.GroupInfo)
		at = v.GroupCreated
	}
	if len(change.Joined) == 0 {
		change.Joined = []groupMember{{Address: session.Address}}
	}
	change.By = changedBy(session, v.Sender, v.SenderPN)
	if v.Reason == "invite" {
		change.Reason = "invite"
	}
	change.Timestamp = changedAt(at).Format(time.RFC3339)
	return change
}

// changedBy is whoever made a change, when WhatsApp says.
func changedBy(session *Session, sender, senderPN *types.JID) *groupMember {
	if sender == nil || sender.IsEmpty() {
		return nil
	}
	alt := types.JID{}
	if senderPN != nil {
		alt = *senderPN
	}
	by := personOf(session, *sender, alt, "")
	return &by
}

// changedAt is when a change happened; a notification that carries no time
// happened as it arrived.
func changedAt(at time.Time) time.Time {
	if at.IsZero() {
		return time.Now().UTC()
	}
	return at.UTC()
}

func viewOf(session *Session, info *types.GroupInfo) groupView {
	return groupView{
		Address: info.JID.String(),
		Name:    info.Name,
		Members: rosterOf(session, info),
	}
}

// handleCreateGroup makes a group under a subject with these people in it; the
// account is in it by the wire's own rule. The answer is the group as it stands:
// a seat the server would not fill is left out of the roster, and named in
// `not_added` with the code — the group exists either way, and the caller can
// see who is in it.
func (s *Server) handleCreateGroup(w http.ResponseWriter, r *http.Request) {
	session := s.groupSession(w, r)
	if session == nil {
		return
	}
	var req groupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		apiError(w, r, http.StatusUnprocessableEntity, "", "a group needs a name", nil)
		return
	}
	members, err := memberJIDs(req.Members)
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	info, err := session.Client.CreateGroup(r.Context(), whatsmeow.ReqCreateGroup{
		Name:         name,
		Participants: members,
	})
	if err != nil {
		apiError(w, r, groupErrorStatus(err), "", "create group: "+groupErrorText(err), nil)
		return
	}
	session.noteGroupName(info.JID.String(), info.Name)
	failed := participantFailures(session, info.Participants)
	seated := make([]types.GroupParticipant, 0, len(info.Participants))
	for _, p := range info.Participants {
		if p.Error == 0 {
			seated = append(seated, p)
		}
	}
	info.Participants = seated
	out := map[string]any{
		"address": info.JID.String(),
		"name":    info.Name,
		"members": rosterOf(session, info),
	}
	if len(failed) > 0 {
		out["not_added"] = failed
	}
	writeJSON(w, out)
}

// handleGroups lists the groups the account is in, as WhatsApp holds them now:
// what a consumer offers to choose among when it asks which of the account's
// chats to read. Direct chats are not listed; the bridge keeps no list of them.
func (s *Server) handleGroups(w http.ResponseWriter, r *http.Request) {
	session := s.groupSession(w, r)
	if session == nil {
		return
	}
	groups, err := listGroups(session, session.Client.GetJoinedGroups, session.Client.GetGroupInfo)
	if err != nil {
		apiError(w, r, groupErrorStatus(err), "", "joined groups: "+groupErrorText(err), nil)
		return
	}
	writeJSON(w, map[string]any{"groups": groups})
}

// handleGroup reads a group as WhatsApp holds it: subject and roster.
func (s *Server) handleGroup(w http.ResponseWriter, r *http.Request) {
	session := s.groupSession(w, r)
	if session == nil {
		return
	}
	jid, err := groupJID(r.PathValue("group"))
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	info, err := session.Client.GetGroupInfo(r.Context(), jid)
	if err != nil {
		apiError(w, r, groupErrorStatus(err), "", "group info: "+groupErrorText(err), nil)
		return
	}
	session.noteGroupName(info.JID.String(), info.Name)
	session.noteAddressingMode(info.JID.String(), info.AddressingMode)
	writeJSON(w, viewOf(session, info))
}

// handleRenameGroup sets the subject. WhatsApp's own ceiling on a subject comes
// back as its 406, passed through.
func (s *Server) handleRenameGroup(w http.ResponseWriter, r *http.Request) {
	session := s.groupSession(w, r)
	if session == nil {
		return
	}
	jid, err := groupJID(r.PathValue("group"))
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	var req groupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		apiError(w, r, http.StatusUnprocessableEntity, "", "a group needs a name", nil)
		return
	}
	if err := session.Client.SetGroupName(r.Context(), jid, name); err != nil {
		apiError(w, r, groupErrorStatus(err), "", "rename group: "+groupErrorText(err), nil)
		return
	}
	session.noteGroupName(jid.String(), name)
	writeJSON(w, map[string]any{})
}

// handleLeaveGroup takes the account out of the group.
func (s *Server) handleLeaveGroup(w http.ResponseWriter, r *http.Request) {
	session := s.groupSession(w, r)
	if session == nil {
		return
	}
	jid, err := groupJID(r.PathValue("group"))
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	if err := session.Client.LeaveGroup(r.Context(), jid); err != nil {
		apiError(w, r, groupErrorStatus(err), "", "leave group: "+groupErrorText(err), nil)
		return
	}
	writeJSON(w, map[string]any{})
}

// handleAddMembers seats these people in the group. A seat the server would not
// fill fails the call as a whole (422), naming each with WhatsApp's code: the
// caller asked for all of them, and the ones that made it are on the roster.
func (s *Server) handleAddMembers(w http.ResponseWriter, r *http.Request) {
	session := s.groupSession(w, r)
	if session == nil {
		return
	}
	jid, err := groupJID(r.PathValue("group"))
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	var req groupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	members, err := memberJIDs(req.Members)
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	seats, err := session.Client.UpdateGroupParticipants(
		r.Context(), jid, members, whatsmeow.ParticipantChangeAdd,
	)
	if err != nil {
		apiError(w, r, groupErrorStatus(err), "", "add members: "+groupErrorText(err), nil)
		return
	}
	if failed := participantFailures(session, seats); len(failed) > 0 {
		apiError(w, r, http.StatusUnprocessableEntity, "", "not added — "+strings.Join(failed, "; "), nil)
		return
	}
	writeJSON(w, map[string]any{})
}

// handleRemoveMembers takes these people out. Each is found on the roster
// first, so the removal names them the way the group does — a LID-addressed
// group does not know its people by number — and somebody not in the group is
// a 404 before anything is sent.
func (s *Server) handleRemoveMembers(w http.ResponseWriter, r *http.Request) {
	session := s.groupSession(w, r)
	if session == nil {
		return
	}
	jid, err := groupJID(r.PathValue("group"))
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	var req groupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	wanted, err := memberJIDs(req.Members)
	if err != nil {
		apiError(w, r, http.StatusUnprocessableEntity, "", err.Error(), nil)
		return
	}
	info, err := session.Client.GetGroupInfo(r.Context(), jid)
	if err != nil {
		apiError(w, r, groupErrorStatus(err), "", "group info: "+groupErrorText(err), nil)
		return
	}
	session.noteAddressingMode(info.JID.String(), info.AddressingMode)
	seats, missing := seatsOf(session, info, wanted)
	if len(missing) > 0 {
		apiError(w, r, http.StatusNotFound, "", strings.Join(missing, ", ")+" not in the group", nil)
		return
	}
	if _, err := session.Client.UpdateGroupParticipants(
		r.Context(), jid, seats, whatsmeow.ParticipantChangeRemove,
	); err != nil {
		apiError(w, r, groupErrorStatus(err), "", "remove members: "+groupErrorText(err), nil)
		return
	}
	writeJSON(w, map[string]any{})
}

// seatsOf finds each wanted person on the roster and answers the JID the group
// holds them under, plus whoever is not there. A person is matched by canonical
// digits, or by either of their JIDs when the caller gave one.
func seatsOf(session *Session, info *types.GroupInfo, wanted []types.JID) (seats []types.JID, missing []string) {
	for _, want := range wanted {
		found := false
		for _, p := range info.Participants {
			if p.JID.ToNonAD() == want.ToNonAD() || p.PhoneNumber.ToNonAD() == want.ToNonAD() ||
				p.LID.ToNonAD() == want.ToNonAD() ||
				(want.Server == types.DefaultUserServer &&
					canonicalUser(session, p.JID, p.PhoneNumber) == want.User) {
				seats = append(seats, p.JID)
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, want.User)
		}
	}
	return seats, missing
}
