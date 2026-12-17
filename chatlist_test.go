package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func (f *fakeWire) CreateGroup(_ context.Context, req whatsmeow.ReqCreateGroup) (*types.GroupInfo, error) {
	f.count("CreateGroup")
	return f.create(req)
}

func (f *fakeWire) SetGroupName(_ context.Context, jid types.JID, _ string) error {
	f.count("SetGroupName")
	return f.write("SetGroupName", jid)
}

func (f *fakeWire) LeaveGroup(_ context.Context, jid types.JID) error {
	f.count("LeaveGroup")
	return f.write("LeaveGroup", jid)
}

func (f *fakeWire) UpdateGroupParticipants(_ context.Context, jid types.JID, changes []types.JID, action whatsmeow.ParticipantChange) ([]types.GroupParticipant, error) {
	f.count("UpdateGroupParticipants")
	return f.seats(jid, changes, action)
}

var (
	ownJID   = types.NewJID(ownNumber, types.DefaultUserServer)
	quietJID = types.NewJID("120363000000000070", types.GroupServer)
)

// chatServer is judgedHarness's bridge, served. A group's info is read of no
// group, and no profile reads.
func chatServer(t *testing.T, rule string) (*Manager, *Session, *fakeWire, *httptest.Server) {
	t.Helper()
	m, session, wire := judgedHarness(t, rule)
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return nil, errors.New("no profile reads here")
	}
	wire.groupInfo = func(types.JID) (*types.GroupInfo, error) {
		return nil, fmt.Errorf("%w: %w", whatsmeow.ErrGroupNotFound, whatsmeow.ErrIQNotFound)
	}
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	t.Cleanup(server.Close)
	return m, session, wire, server
}

func textIn(group, sender types.JID, id string, at time.Time) *events.Message {
	evt := textAt(group, id, "hola", at)
	evt.Info.Sender, evt.Info.IsGroup = sender, true
	return evt
}

// listing is GET …/chats as a consumer reads it, keeping which keys each chat says.
type listing struct {
	Chats      []map[string]any `json:"chats"`
	NextCursor *string          `json:"next_cursor"`
}

func listChats(t *testing.T, server *httptest.Server, session *Session, query string) listing {
	t.Helper()
	resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/chats"+query, "", "")
	var page listing
	if err := json.Unmarshal(data, &page); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET chats%s: %d %s", query, resp.StatusCode, data)
	}
	return page
}

// The list is every group the account is in, one never seen among them, and
// every chat seen, one seen only as traffic the rule refused among them; by
// address, a page at a time, the last page saying so with a null cursor. Catches
// a list of what was admitted alone, which a consumer offering chats to watch
// would never see the refused ones in, and a cursor that skips a chat whose
// traffic moved it between two pages' reads, as an order by activity did.
func TestTheChatListPagesEveryGroupAndEverySeenChat(t *testing.T) {
	m, session, wire, server := chatServer(t,
		`{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`", "`+groupID.String()+`"]}`)
	wire.joined = func() ([]*types.GroupInfo, error) {
		return []*types.GroupInfo{
			{JID: groupID, GroupName: types.GroupName{Name: "Suppliers"}, ParticipantCount: 14},
			{JID: quietJID, GroupName: types.GroupName{Name: "Quiet"}, ParticipantCount: 3},
		}, nil
	}
	handled(t, m, session,
		textAt(bobJID, "B1", "hola", roomAt),
		textIn(groupID, anaJID, "G1", roomAt.Add(time.Minute)),
		textAt(anaJID, "A1", "hola", roomAt.Add(2*time.Minute)),
	)

	first := listChats(t, server, session, "?limit=2")
	if len(first.Chats) != 2 || first.NextCursor == nil {
		t.Fatalf("the first page: %+v", first)
	}
	// Bob's chat, the least recently active, comes alive between the two reads
	handled(t, m, session, textAt(bobJID, "B2", "hola", roomAt.Add(5*time.Minute)))
	second := listChats(t, server, session, "?limit=2&cursor="+url.QueryEscape(*first.NextCursor))
	if second.NextCursor != nil {
		t.Errorf("the last page's cursor is %q, want null", *second.NextCursor)
	}
	var order []string
	byAddress := map[string]map[string]any{}
	for _, chat := range append(first.Chats, second.Chats...) {
		address, _ := chat["address"].(string)
		order = append(order, address)
		byAddress[address] = chat
	}
	want := []string{quietJID.String(), groupID.String(), anaJID.User, bobJID.User}
	if strings.Join(order, " ") != strings.Join(want, " ") {
		t.Errorf("the list is %v, want %v", order, want)
	}
	if bob := byAddress[bobJID.User]; bob["kind"] != "direct" || bob["last_activity"] != roomAt.Add(5*time.Minute).Format(time.RFC3339) {
		t.Errorf("Bob, seen only as refused traffic: %v", bob)
	}
	if group := byAddress[groupID.String()]; group["kind"] != "group" || group["name"] != "Suppliers" ||
		group["members"] != float64(14) || group["admin"] != false || group["muted"] != false || group["archived"] != false {
		t.Errorf("the group: %v", group)
	}
	if quiet := byAddress[quietJID.String()]; quiet["name"] != "Quiet" || quiet["members"] != float64(3) {
		t.Errorf("the group never seen: %v", quiet)
	}
	if _, says := byAddress[quietJID.String()]["last_activity"]; says {
		t.Errorf("the group never seen says when it was last active: %v", byAddress[quietJID.String()])
	}

	everything := listChats(t, server, session, "")
	if len(everything.Chats) != 4 || everything.NextCursor != nil {
		t.Errorf("a page of the default size: %d chat(s), cursor %v", len(everything.Chats), everything.NextCursor)
	}
	if n := wire.asked("GetJoinedGroups"); n != 1 {
		t.Errorf("three pages read the groups %d time(s), want once", n)
	}
}

// A chat on ignore is listed, as a chat the account has, but with no last
// activity: the bridge keeps no trace of an ignored chat's activity, and the list
// must not be where it shows.
func TestAnIgnoredChatIsListedWithNoLastActivity(t *testing.T) {
	m, session, wire, server := chatServer(t, `{"revision": "a", "mode": "all", "ignore": ["`+bobJID.User+`"]}`)
	wire.joined = func() ([]*types.GroupInfo, error) { return nil, nil }
	handled(t, m, session, textAt(bobJID, "B1", "hola", roomAt), textAt(anaJID, "A1", "hola", roomAt))

	byAddress := map[string]map[string]any{}
	for _, chat := range listChats(t, server, session, "").Chats {
		byAddress[chat["address"].(string)] = chat
	}
	bob, listed := byAddress[bobJID.User]
	if _, says := bob["last_activity"]; !listed || says {
		t.Errorf("the ignored chat: listed %v, %v", listed, bob)
	}
	if byAddress[anaJID.User]["last_activity"] != roomAt.Format(time.RFC3339) {
		t.Errorf("the admitted chat: %v", byAddress[anaJID.User])
	}
}

// One chat's facts: a group the account is in, read once and kept; a chat seen
// only as refused traffic; and unknown_chat, not unknown_session, only for a
// chat the account is not in and the bridge never saw.
func TestAChatIsUnknownOnlyWhenTheAccountIsNotInItAndNeverSawIt(t *testing.T) {
	m, session, wire, server := chatServer(t, `{"revision": "a", "mode": "none"}`)
	wire.groupInfo = func(jid types.JID) (*types.GroupInfo, error) {
		if jid != groupID {
			return nil, fmt.Errorf("%w: %w", whatsmeow.ErrGroupNotFound, whatsmeow.ErrIQNotFound)
		}
		return &types.GroupInfo{JID: groupID, GroupName: types.GroupName{Name: "Suppliers"}, ParticipantCount: 14,
			Participants: []types.GroupParticipant{{JID: ownJID, IsAdmin: true}}}, nil
	}
	handled(t, m, session, textAt(bobJID, "B1", "hola", roomAt))
	base := "/sessions/" + session.key().String() + "/chats/"

	for range 2 {
		resp, data := contractCall(t, server, http.MethodGet, base+groupID.String(), "", "")
		var group chatFacts
		if err := json.Unmarshal(data, &group); err != nil || resp.StatusCode != http.StatusOK || group.Kind != "group" ||
			group.Name != "Suppliers" || group.Members != 14 || group.Admin == nil || !*group.Admin {
			t.Errorf("a group the account is in: %d %s", resp.StatusCode, data)
		}
	}
	if n := wire.asked("GetGroupInfo"); n != 1 {
		t.Errorf("the group was read %d time(s) for two reads of its facts, want once", n)
	}
	resp, data := contractCall(t, server, http.MethodGet, base+"+"+bobJID.User, "", "")
	var bob chatFacts
	if err := json.Unmarshal(data, &bob); err != nil || resp.StatusCode != http.StatusOK || bob.Address != bobJID.User ||
		bob.Kind != "direct" || bob.Admin != nil {
		t.Errorf("a chat seen only as refused traffic: %d %s", resp.StatusCode, data)
	}
	for _, chat := range []string{"5491100000077", "120363000000000099@g.us"} {
		resp, data := contractCall(t, server, http.MethodGet, base+chat, "", "")
		if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "unknown_chat" {
			t.Errorf("%s, neither in nor seen: %d %s", chat, resp.StatusCode, data)
		}
	}
}

// What WhatsApp refuses of a write on a group passes through in its meaning: a
// seat not filled is named, a made group's included; the account no admin is 403,
// never the bearer's 401; a group it is not in is 404 unknown_chat; and a removal
// of somebody not in the group is refused before anything is sent.
func TestWhatsAppsRefusalsOfAGroupWritePassThrough(t *testing.T) {
	_, session, wire, server := chatServer(t, "")
	made := types.NewJID("120363000000000080", types.GroupServer)
	wire.create = func(req whatsmeow.ReqCreateGroup) (*types.GroupInfo, error) {
		info := &types.GroupInfo{JID: made, GroupName: types.GroupName{Name: req.Name},
			Participants: []types.GroupParticipant{{JID: ownJID, IsAdmin: true, IsSuperAdmin: true}}}
		for _, jid := range req.Participants {
			seat := types.GroupParticipant{JID: jid}
			if jid == bobJID {
				seat.Error = http.StatusForbidden
			}
			info.Participants = append(info.Participants, seat)
		}
		return info, nil
	}
	wire.seats = func(_ types.JID, changes []types.JID, _ whatsmeow.ParticipantChange) ([]types.GroupParticipant, error) {
		return []types.GroupParticipant{{JID: changes[0], Error: http.StatusConflict}}, nil
	}
	wire.groupInfo = func(jid types.JID) (*types.GroupInfo, error) {
		return &types.GroupInfo{JID: jid, Participants: []types.GroupParticipant{{JID: anaJID}}}, nil
	}
	wire.write = func(call string, _ types.JID) error {
		if call == "SetGroupName" {
			return whatsmeow.ErrIQNotAuthorized
		}
		return whatsmeow.ErrIQNotFound
	}
	base := "/sessions/" + session.key().String() + "/chats"
	group := base + "/" + made.String()

	resp, data := contractCall(t, server, http.MethodPost, base, "",
		`{"name": "Ops", "members": ["`+anaJID.User+`", "`+bobJID.User+`"]}`)
	var created struct {
		chatFacts
		NotAdded []seatRefusal `json:"not_added"`
	}
	if err := json.Unmarshal(data, &created); err != nil || resp.StatusCode != http.StatusOK || created.Address != made.String() ||
		created.Members != 2 || created.Admin == nil || !*created.Admin || len(created.NotAdded) != 1 ||
		created.NotAdded[0].Address != bobJID.User || !strings.HasPrefix(created.NotAdded[0].Message, "403") {
		t.Errorf("a group made with a seat not filled: %d %s", resp.StatusCode, data)
	}

	resp, data = contractCall(t, server, http.MethodPost, group+"/members", "", `{"members": ["`+bobJID.User+`"]}`)
	var refusal struct {
		Code     string        `json:"code"`
		NotAdded []seatRefusal `json:"not_added"`
	}
	if err := json.Unmarshal(data, &refusal); err != nil || resp.StatusCode != http.StatusUnprocessableEntity ||
		len(refusal.NotAdded) != 1 || refusal.NotAdded[0].Address != bobJID.User {
		t.Errorf("an add WhatsApp refused a seat of: %d %s", resp.StatusCode, data)
	}

	resp, data = contractCall(t, server, http.MethodDelete, group+"/members", "", `{"members": ["`+bobJID.User+`"]}`)
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusUnprocessableEntity || code != "invalid" ||
		!strings.Contains(string(data), bobJID.User) {
		t.Errorf("a removal of somebody not in the group: %d %s", resp.StatusCode, data)
	}
	if n := wire.asked("UpdateGroupParticipants"); n != 1 {
		t.Errorf("WhatsApp was asked to change seats %d time(s), want only the add", n)
	}

	resp, data = contractCall(t, server, http.MethodPatch, group, "", `{"name": "Ops 2"}`)
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusForbidden || code == "unauthorized" {
		t.Errorf("a rename by no admin: %d %s", resp.StatusCode, data)
	}
	resp, data = contractCall(t, server, http.MethodDelete, group, "", "")
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "unknown_chat" {
		t.Errorf("leaving a group the account is not in: %d %s", resp.StatusCode, data)
	}
	resp, data = contractCall(t, server, http.MethodPatch, base+"/"+anaJID.User, "", `{"name": "Ana"}`)
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusUnprocessableEntity || code != "invalid" {
		t.Errorf("a rename of a direct chat: %d %s", resp.StatusCode, data)
	}
}

// The chats are declared, and what they declare WhatsApp has not answers 501
// naming it: a join by invite link, which a 404 would have a consumer read as
// its session gone.
func TestJoiningAChatIsUnsupportedAndSaysSo(t *testing.T) {
	_, session, _, server := chatServer(t, "")
	resp, data := contractCall(t, server, http.MethodGet, "/capabilities", "", "")
	var declared struct {
		Chats struct {
			List string   `json:"list"`
			Join []string `json:"join"`
		} `json:"chats"`
	}
	if err := json.Unmarshal(data, &declared); err != nil || resp.StatusCode != http.StatusOK ||
		declared.Chats.List != "seen" || declared.Chats.Join == nil || len(declared.Chats.Join) != 0 {
		t.Errorf("capabilities: %s", data)
	}
	resp, data = contractCall(t, server, http.MethodPost, "/sessions/"+session.key().String()+"/chats/join", "",
		`{"link": "https://chat.whatsapp.com/AbCdEf"}`)
	var unsupported struct{ Code, Capability string }
	if _ = json.Unmarshal(data, &unsupported); resp.StatusCode != http.StatusNotImplemented ||
		unsupported.Code != "unsupported" || unsupported.Capability != "chats.join" {
		t.Errorf("a join: %d %s", resp.StatusCode, data)
	}
}

// A session whose keys do not open answers its chats 503 keys_unavailable, as
// every other route of it does: the list it keeps in memory is not the account's
// word while it cannot connect, and no write reaches WhatsApp.
func TestALockedSessionsChatsAnswerKeysUnavailable(t *testing.T) {
	_, session, wire, server := chatServer(t, "")
	session.locked.Store(true)
	base := "/sessions/" + session.key().String() + "/chats"
	for _, call := range [][3]string{
		{http.MethodGet, base, ""},
		{http.MethodGet, base + "/" + groupID.String(), ""},
		{http.MethodPost, base, `{"name": "Ops", "members": ["` + anaJID.User + `"]}`},
		{http.MethodDelete, base + "/" + groupID.String(), ""},
	} {
		resp, data := contractCall(t, server, call[0], call[1], "", call[2])
		if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != "keys_unavailable" {
			t.Errorf("%s %s on a locked session: %d %s", call[0], call[1], resp.StatusCode, data)
		}
	}
	if n := wire.asked("GetJoinedGroups") + wire.asked("CreateGroup") + wire.asked("LeaveGroup"); n != 0 {
		t.Errorf("a locked session reached WhatsApp %d time(s)", n)
	}
}

// While WhatsApp floods the account's calls for groups, the list's read of them
// is refused at once, 429 with the seconds left, and never reaches WhatsApp.
func TestAGroupsReadDuringAFloodIsRefusedAndNeverSent(t *testing.T) {
	m, session, wire, server := chatServer(t, "")
	wire.joined = func() ([]*types.GroupInfo, error) { return nil, nil }
	m.limits.flood(session.Address, familyGroups)
	m.limits.flood(session.Address, familyGroups) // the second rung, 10 s, past what a read sits out

	resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/chats", "", "")
	if code, after := refusalOf(t, data); resp.StatusCode != http.StatusTooManyRequests || code != "rate_limited" ||
		after < 1 || resp.Header.Get("Retry-After") == "" {
		t.Errorf("the list during a flood: %d %s", resp.StatusCode, data)
	}
	if n := wire.asked("GetJoinedGroups"); n != 0 {
		t.Errorf("the groups were read %d time(s) during a flood", n)
	}
}
