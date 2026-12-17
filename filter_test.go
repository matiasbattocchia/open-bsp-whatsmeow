package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// ruleOf is a rule as a consumer writes it, compiled.
func ruleOf(t *testing.T, raw string) *filterRule {
	t.Helper()
	var rule filterRule
	if err := json.Unmarshal([]byte(raw), &rule); err != nil {
		t.Fatalf("rule %s: %v", raw, err)
	}
	if err := rule.compile(); err != nil {
		t.Fatalf("rule %s: %v", raw, err)
	}
	return &rule
}

// storedRevision is the revision of the rule kept under key, "" for none, read
// through st's cache and through a store that never cached it: a rule kept in
// memory alone answers the first and not the second.
func storedRevision(t *testing.T, st *Store, key string) string {
	t.Helper()
	revisions := [2]string{}
	for i, store := range []*Store{st, {DB: st.DB}} {
		rule, err := store.Filter(context.Background(), key)
		if err != nil {
			t.Fatalf("Filter(%s): %v", key, err)
		}
		if rule != nil {
			revisions[i] = rule.Revision
		}
	}
	if revisions[0] != revisions[1] {
		t.Fatalf("the rule of %s is %q in the cache and %q in the store", key, revisions[0], revisions[1])
	}
	return revisions[0]
}

// The judge, step by step, in API.md's order. Each row is a way a rule can let
// through what it should refuse, or refuse what it should let through.
func TestTheJudgeFollowsTheRuleInOrder(t *testing.T) {
	const (
		group   = "120363000000000001@g.us"
		channel = "120363000000000009@newsletter"
		list    = "1765965000@broadcast"
		person  = "5491166660200"
		lid     = "102030405060708@lid"
	)
	all50 := `{"revision": "a", "mode": "all", "watch_only": {"broadcast": true, "min_members": 50}}`
	traffic := func(kind chatKind, members int, refs ...string) filterItem {
		return filterItem{kind: kind, members: members, refs: refs}
	}
	membership := func(item filterItem) filterItem {
		item.line = lineMembership
		return item
	}
	for _, tc := range []struct {
		name string
		rule string // "" for none
		item filterItem
		want filterVerdict
	}{
		{"with no rule a large group passes", "",
			traffic(chatGroup, 600, group), admitNoRule},
		{"a gap passes a rule that refuses everything", `{"revision": "a", "mode": "none", "ignore": ["` + group + `"]}`,
			filterItem{line: lineAlways, kind: chatGroup, refs: []string{group}}, admitAlways},
		{"ignore beats watch", `{"revision": "a", "mode": "all", "watch": ["` + person + `"], "ignore": ["` + person + `"]}`,
			traffic(chatDirect, 0, person), refuseIgnored},
		{"ignore beats watch on a membership line", `{"revision": "a", "mode": "all", "watch": ["` + group + `"], "ignore": ["` + group + `"]}`,
			membership(traffic(chatGroup, 3, group)), refuseIgnored},
		{"a watched chat passes mode none", `{"revision": "a", "mode": "none", "watch": ["` + person + `"]}`,
			traffic(chatDirect, 0, person), admitWatched},
		{"mode none refuses what it does not watch", `{"revision": "a", "mode": "none", "watch": ["` + group + `"]}`,
			traffic(chatDirect, 0, person), refuseMode},
		{"mode all admits an unwatched person", all50,
			traffic(chatDirect, 0, person), admitMode},
		{"a group past min_members under mode all is refused unless watched", all50,
			traffic(chatGroup, 60, group), refuseWatchOnly},
		{"a group of exactly min_members is refused", all50,
			traffic(chatGroup, 50, group), refuseWatchOnly},
		{"a group under min_members passes", all50,
			traffic(chatGroup, 49, group), admitMode},
		{"a large group watched passes", `{"revision": "a", "mode": "all", "watch": ["` + group + `"], "watch_only": {"min_members": 50}}`,
			traffic(chatGroup, 60, group), admitWatched},
		{"a join in that large group still passes", all50,
			membership(traffic(chatGroup, 60, group)), admitMode},
		{"a join under mode none is judged by the lists", `{"revision": "a", "mode": "none"}`,
			membership(traffic(chatGroup, 3, group)), refuseMode},
		{"a group whose size is unknown passes", all50,
			traffic(chatGroup, 0, group), admitMode},
		{"min_members 0 is no limit", `{"revision": "a", "mode": "all", "watch_only": {"min_members": 0}}`,
			traffic(chatGroup, 5000, group), admitMode},
		{"a channel under broadcast is refused unless watched", all50,
			traffic(chatChannel, 0, channel), refuseWatchOnly},
		{"a watched channel passes broadcast", `{"revision": "a", "mode": "all", "watch": ["` + channel + `"], "watch_only": {"broadcast": true}}`,
			traffic(chatChannel, 0, channel), admitWatched},
		{"a channel passes while broadcast is off", `{"revision": "a", "mode": "all", "watch_only": {"min_members": 50}}`,
			traffic(chatChannel, 0, channel), admitMode},
		{"broadcast refuses no broadcast list", all50,
			traffic(chatList, 0, list), admitMode},
		{"a LID-addressed DM matches a watch by number", `{"revision": "a", "mode": "none", "watch": ["` + person + `"]}`,
			traffic(chatDirect, 0, person, lid), admitWatched},
		{"a DM by number matches a watch by LID", `{"revision": "a", "mode": "none", "watch": ["` + lid + `"]}`,
			traffic(chatDirect, 0, person, lid), admitWatched},
		{"an ignored person writing from their LID is refused", `{"revision": "a", "mode": "all", "ignore": ["` + person + `"]}`,
			traffic(chatDirect, 0, lid, person), refuseIgnored},
		{"a number watched with its + matches", `{"revision": "a", "mode": "none", "watch": ["+` + person + `"]}`,
			traffic(chatDirect, 0, person), admitWatched},
		{"a number watched as a JID matches", `{"revision": "a", "mode": "none", "watch": ["` + person + `@s.whatsapp.net"]}`,
			traffic(chatDirect, 0, person), admitWatched},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rule *filterRule
			if tc.rule != "" {
				rule = ruleOf(t, tc.rule)
			}
			if got := rule.admit(tc.item); got != tc.want {
				t.Errorf("admit = %s, want %s", got, tc.want)
			}
		})
	}
}

// What intake knows of a direct chat is the JID the event names it by, a number
// or a LID, and sometimes the other one beside it. A watch names the person
// either way, so the judge must see both spellings: the store's LID map fills
// the one the event left out.
func TestADirectChatIsJudgedUnderItsNumberAndItsLID(t *testing.T) {
	ctx := context.Background()
	st := openStore(t, filepath.Join(t.TempDir(), "bridge.db"))
	device := linkedDevice(t, st, "5491155550100", 1)
	mapped := types.NewJID("102030405060708", types.HiddenUserServer)
	phone := types.NewJID("5491166660200", types.DefaultUserServer)
	if err := device.LIDs.PutLIDMapping(ctx, mapped, phone); err != nil {
		t.Fatalf("PutLIDMapping: %v", err)
	}
	session := &Session{Client: newClient(device, waLog.Noop), OrganizationID: "acme", Address: "5491155550100"}
	m := &Manager{store: st, log: waLog.Noop}
	unmapped := types.NewJID("120460981321756", types.HiddenUserServer)
	stranger := types.NewJID("5491177770300", types.DefaultUserServer)

	for _, tc := range []struct {
		name      string
		rule      string
		chat, alt types.JID
		want      filterVerdict
	}{
		{"a LID-addressed DM matches a watch by number", `{"revision": "a", "mode": "none", "watch": ["5491166660200"]}`,
			mapped, types.JID{}, admitWatched},
		{"a DM by number matches a watch by LID", `{"revision": "a", "mode": "none", "watch": ["102030405060708@lid"]}`,
			phone, types.JID{}, admitWatched},
		{"an ignored person writing from their LID is refused", `{"revision": "a", "mode": "all", "ignore": ["5491166660200"]}`,
			mapped, types.JID{}, refuseIgnored},
		{"the number the event carries beside a LID the map lacks matches", `{"revision": "a", "mode": "none", "watch": ["5491177770300"]}`,
			unmapped, stranger, admitWatched},
		{"a device's JID is its person's", `{"revision": "a", "mode": "none", "watch": ["5491166660200"]}`,
			types.JID{User: "102030405060708", Device: 7, Server: types.HiddenUserServer}, types.JID{}, admitWatched},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := st.SaveFilter(ctx, session.key().String(), ruleOf(t, tc.rule), nil); err != nil {
				t.Fatalf("SaveFilter: %v", err)
			}
			got, err := m.judgeChat(session, tc.chat, tc.alt, lineTraffic)
			if err != nil || got != tc.want {
				t.Errorf("judgeChat(%s, %s) = %s, %v; want %s", tc.chat, tc.alt, got, err, tc.want)
			}
		})
	}
}

// watch_only's min_members judges a group by the facts the session keeps of it,
// which intake holds without a read: once read, a large group is refused; before
// it is read its size is unknown and it passes. WhatsApp saying it changed makes
// its facts forgotten but not its size, by which it is still refused.
func TestAGroupIsSizedByItsKeptFacts(t *testing.T) {
	rule := ruleOf(t, `{"revision": "a", "mode": "all", "watch_only": {"min_members": 50}}`)
	group := types.NewJID("120363000000000001", types.GroupServer)
	session := &Session{}
	judge := func() filterVerdict {
		t.Helper()
		item, err := session.filterChat(group, types.JID{}, lineTraffic)
		if err != nil {
			t.Fatalf("filterChat: %v", err)
		}
		return rule.admit(item)
	}

	if got := judge(); got != admitMode {
		t.Errorf("never read: %s, want it admitted", got)
	}
	session.noteGroup(&types.GroupInfo{JID: group, ParticipantCount: 60})
	if got := judge(); got != refuseWatchOnly {
		t.Errorf("read as 60 members: %s, want refused by watch_only", got)
	}
	session.forgetGroup(group.String())
	if got := judge(); got != refuseWatchOnly {
		t.Errorf("its facts forgotten: %s, want it still refused by its size", got)
	}
}

// filterServer is a bridge holding one pull session, on the routes.
func filterServer(t *testing.T) (*Manager, *Session, *httptest.Server) {
	t.Helper()
	m, session := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	t.Cleanup(server.Close)
	return m, session, server
}

// A rule written is kept in the store, not in the process alone, answered as
// written, and its revision echoed where a consumer looks for it: on every pull
// and on the session.
func TestARuleWrittenIsKeptAndEchoed(t *testing.T) {
	m, session, server := filterServer(t)
	path := "/sessions/" + session.key().String()

	if resp, data := contractCall(t, server, http.MethodGet, path+"/filter", "", ""); resp.StatusCode != http.StatusOK ||
		strings.TrimSpace(string(data)) != `{"revision":null}` {
		t.Fatalf("no rule yet: %d %s", resp.StatusCode, data)
	}

	rule := `{"revision": "9f2c41d0", "mode": "all", "watch": ["120363000000000001@g.us"], "ignore": ["5491166660200"],
		"watch_only": {"broadcast": true, "min_members": 50}}`
	resp, data := contractCall(t, server, http.MethodPut, path+"/filter", "", rule)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(data)) != `{"revision":"9f2c41d0"}` {
		t.Fatalf("PUT: %d %s", resp.StatusCode, data)
	}
	if got := storedRevision(t, m.store, session.key().String()); got != "9f2c41d0" {
		t.Errorf("the store keeps revision %q", got)
	}

	_, data = contractCall(t, server, http.MethodGet, path+"/filter", "", "")
	var got filterRule
	if _ = json.Unmarshal(data, &got); got.Revision != "9f2c41d0" || got.Mode != modeAll ||
		len(got.Watch) != 1 || len(got.Ignore) != 1 || !got.WatchOnly.Broadcast || got.WatchOnly.MinMembers != 50 {
		t.Errorf("GET answers %s", data)
	}

	_, data = contractCall(t, server, http.MethodPost, path+"/pull", "", `{"wait": 0}`)
	var answer pullAnswer
	if _ = json.Unmarshal(data, &answer); answer.FilterRevision == nil || *answer.FilterRevision != "9f2c41d0" {
		t.Errorf("the pull echoes %s", data)
	}
	_, data = contractCall(t, server, http.MethodGet, path, "", "")
	var status SessionStatus
	if _ = json.Unmarshal(data, &status); status.FilterRevision == nil || *status.FilterRevision != "9f2c41d0" {
		t.Errorf("the session echoes %s", data)
	}
}

// Two writers racing: the one that names the revision it read is refused once the
// other wrote, and nothing it sent is kept. Without if_revision the last write wins.
func TestIfRevisionRefusesAStaleWriter(t *testing.T) {
	m, session, server := filterServer(t)
	path := "/sessions/" + session.key().String() + "/filter"
	put := func(body string) (int, string) {
		t.Helper()
		resp, data := contractCall(t, server, http.MethodPut, path, "", body)
		var refusal struct{ Code string }
		_ = json.Unmarshal(data, &refusal)
		return resp.StatusCode, refusal.Code
	}

	if status, code := put(`{"revision": "b", "mode": "all", "if_revision": "a"}`); status != http.StatusConflict || code != "revision_conflict" {
		t.Errorf("if_revision with no rule kept: %d %s", status, code)
	}
	if status, _ := put(`{"revision": "a", "mode": "none"}`); status != http.StatusOK {
		t.Fatalf("an unconditioned write: %d", status)
	}
	if status, _ := put(`{"revision": "b", "mode": "all", "if_revision": "a"}`); status != http.StatusOK {
		t.Fatalf("the first writer: %d", status)
	}
	if status, code := put(`{"revision": "c", "mode": "none", "if_revision": "a"}`); status != http.StatusConflict || code != "revision_conflict" {
		t.Errorf("the stale writer: %d %s", status, code)
	}
	if got := storedRevision(t, m.store, session.key().String()); got != "b" {
		t.Errorf("after the stale write the store keeps %q, want b", got)
	}
}

// A rule the judge could not read is refused at the door, in JSON whether or not
// the request asked for contract 2: a misspelled mode kept would judge every item
// by accident.
func TestARuleTheJudgeCannotReadIsRefused(t *testing.T) {
	m, session, server := filterServer(t)
	path := "/sessions/" + session.key().String() + "/filter"
	for _, tc := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"an unknown mode", `{"revision": "a", "mode": "some"}`, http.StatusUnprocessableEntity, "invalid"},
		{"no revision", `{"mode": "all"}`, http.StatusUnprocessableEntity, "invalid"},
		{"a revision past 128 bytes", `{"revision": "` + strings.Repeat("r", 129) + `", "mode": "all"}`, http.StatusUnprocessableEntity, "invalid"},
		{"an empty chat", `{"revision": "a", "mode": "none", "watch": [""]}`, http.StatusUnprocessableEntity, "invalid"},
		{"a negative min_members", `{"revision": "a", "mode": "all", "watch_only": {"min_members": -1}}`, http.StatusUnprocessableEntity, "invalid"},
		{"no JSON", `mode=all`, http.StatusBadRequest, "bad_request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, data := contractCall(t, server, http.MethodPut, path, "", tc.body)
			var refusal struct{ Code string }
			if err := json.Unmarshal(data, &refusal); err != nil || resp.StatusCode != tc.status || refusal.Code != tc.code {
				t.Errorf("%d %s, want %d %s in JSON", resp.StatusCode, data, tc.status, tc.code)
			}
		})
	}
	if got := storedRevision(t, m.store, session.key().String()); got != "" {
		t.Errorf("a refused rule was kept as %q", got)
	}
	resp, data := contractCall(t, server, http.MethodPut, "/sessions/5491100000000@nobody/filter", "", `{"revision": "a", "mode": "all"}`)
	var refusal struct{ Code string }
	if _ = json.Unmarshal(data, &refusal); resp.StatusCode != http.StatusNotFound || refusal.Code != "unknown_session" {
		t.Errorf("a session the bridge does not hold: %d %s", resp.StatusCode, data)
	}
}

// The first rule rides the pairing, so the session is judged from its first event,
// the pairing's history included: it is kept as the pairing completes, before the
// connected word its consumer would otherwise write it on. A rule the judge could
// not read refuses the pairing.
func TestThePairingsRuleIsTheSessionsOnceItPairs(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	number := "5491155550100"

	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2",
		`{"owner": "acme", "delivery": "pull", "filter": {"revision": "r1", "mode": "kinda"}}`)
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Errorf("a pairing with a rule the judge cannot read: %d %s", resp.StatusCode, data)
	}

	resp, data = contractCall(t, server, http.MethodPost, "/sessions", "2",
		`{"owner": "acme", "delivery": "pull", "filter": {"revision": "r1", "mode": "none", "watch": ["5491166660200"]}}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pairing: %d %s", resp.StatusCode, data)
	}
	key := sessionKey{owner: "acme", address: number}.String()
	if got := storedRevision(t, m.store, key); got != "" {
		t.Fatalf("the rule was kept as %q before the pairing completed", got)
	}
	pairNow(t, m, data, number)
	if got := storedRevision(t, m.store, key); got != "r1" {
		t.Errorf("paired, the session's rule is %q, want r1", got)
	}
	session := m.Get(sessionKey{owner: "acme", address: number})
	if got, err := m.judgeChat(session, types.NewJID("5491177770300", types.DefaultUserServer), types.JID{}, lineTraffic); err != nil || got != refuseMode {
		t.Errorf("an unwatched person under the pairing's rule: %s %v", got, err)
	}
}

// pairsWithRule completes owner's pairing of number on device n, naming rule.
func pairsWithRule(t *testing.T, m *Manager, owner, number string, n uint16, rule *filterRule) *Session {
	t.Helper()
	device := linkedDevice(t, m.store, number, n)
	paired := &Session{
		Client:         newClient(device, waLog.Noop),
		OrganizationID: owner,
		Delivery:       deliveryPull,
		receiver:       m.stream,
		firstRule:      rule,
	}
	m.handleEvent(paired, &events.PairSuccess{ID: *device.ID})
	return paired
}

// Pairing a number again keeps the session's rule unless the pairing names one;
// another owner's pairing of the number is a session with a rule of its own; a
// logout forgets the rule; and a rule left under a key does not judge a first
// pairing that named none.
func TestARuleOutlivesAPairingAgainAndNotALogout(t *testing.T) {
	ctx := context.Background()
	m, held := pullHarness(t)
	number := held.Address
	acme := sessionKey{owner: "acme", address: number}.String()

	heldSession(t, m, "acme", number, 1)
	if err := m.store.SaveFilter(ctx, acme, ruleOf(t, `{"revision": "r1", "mode": "none"}`), nil); err != nil {
		t.Fatalf("SaveFilter: %v", err)
	}

	pairsWithRule(t, m, "acme", number, 2, nil)
	if got := storedRevision(t, m.store, acme); got != "r1" {
		t.Errorf("paired again naming no rule: %q, want r1 kept", got)
	}
	again := pairsWithRule(t, m, "acme", number, 3, ruleOf(t, `{"revision": "r2", "mode": "all"}`))
	if got := storedRevision(t, m.store, acme); got != "r2" {
		t.Errorf("paired again naming r2: %q", got)
	}

	other := pairsWithRule(t, m, "other", number, 4, nil)
	if got := storedRevision(t, m.store, other.key().String()); got != "" {
		t.Errorf("another owner's session of the number has rule %q, want none", got)
	}
	if got := storedRevision(t, m.store, acme); got != "r2" {
		t.Errorf("another owner's pairing touched acme's rule: %q", got)
	}

	m.handleEvent(again, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	if got := storedRevision(t, m.store, acme); got != "" {
		t.Errorf("logged out, acme's rule is still %q", got)
	}

	if err := m.store.SaveFilter(ctx, acme, ruleOf(t, `{"revision": "left", "mode": "none"}`), nil); err != nil {
		t.Fatalf("SaveFilter: %v", err)
	}
	pairsWithRule(t, m, "acme", number, 5, nil)
	if got := storedRevision(t, m.store, acme); got != "" {
		t.Errorf("a first pairing naming no rule is judged by the rule %q left under its key", got)
	}
}

// Intake reads the rule into the cache while its consumer may be writing it. A read
// that went to the store before a write landed, and comes back after, must not
// leave the older rule cached: the session would be judged by it until the bridge
// restarted. Played in that order, step by step.
func TestARuleReadWhileItIsWrittenIsNotLeftStale(t *testing.T) {
	ctx := context.Background()
	st := openStore(t, filepath.Join(t.TempDir(), "bridge.db"))
	key := "5491155550100@acme"
	if err := st.SaveFilter(ctx, key, ruleOf(t, `{"revision": "old", "mode": "none"}`), nil); err != nil {
		t.Fatalf("SaveFilter: %v", err)
	}
	cold := &Store{DB: st.DB} // as after a restart

	read, err := cold.loadFilter(ctx, key) // the read reaches the store first
	if err != nil || read.Revision != "old" {
		t.Fatalf("loadFilter: %+v %v", read, err)
	}
	if err := cold.SaveFilter(ctx, key, ruleOf(t, `{"revision": "new", "mode": "all"}`), nil); err != nil {
		t.Fatalf("SaveFilter: %v", err)
	}
	if got := cold.filters.settle(key, read); got.Revision != "new" {
		t.Errorf("the read came back after the write, and the cache judges by %q", got.Revision)
	}
	if got := storedRevision(t, cold, key); got != "new" {
		t.Errorf("stored %q, want new", got)
	}

	// and concurrently, for the race detector
	var wg sync.WaitGroup
	for i := range 8 {
		rule := ruleOf(t, `{"revision": "r`+string(rune('0'+i))+`", "mode": "all"}`)
		wg.Go(func() {
			if err := cold.SaveFilter(ctx, key, rule, nil); err != nil {
				t.Errorf("SaveFilter: %v", err)
			}
		})
		wg.Go(func() {
			if _, err := cold.Filter(ctx, key); err != nil {
				t.Errorf("Filter: %v", err)
			}
		})
	}
	wg.Wait()
	storedRevision(t, cold, key)
}

// judgedHarness is intakeHarness under rule, its WhatsApp a counting fake.
func judgedHarness(t *testing.T, rule string) (*Manager, *Session, *fakeWire) {
	t.Helper()
	m, session, _ := intakeHarness(t)
	wire := &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) { return []byte("jpeg"), nil }}
	m.wire = func(*Session) waWire { return wire }
	if rule != "" {
		if err := m.store.SaveFilter(context.Background(), session.key().String(), ruleOf(t, rule), nil); err != nil {
			t.Fatal(err)
		}
	}
	return m, session, wire
}

// handled feeds the session events, each of which must be reported handled.
func handled(t *testing.T, m *Manager, session *Session, evts ...any) {
	t.Helper()
	for _, evt := range evts {
		if !m.handleEvent(session, evt) {
			t.Fatalf("%T was reported unhandled", evt)
		}
	}
}

var (
	bobJID   = types.NewJID("5491100000002", types.DefaultUserServer)
	largeJID = types.NewJID("120363000000000060", types.GroupServer)
)

func imageIn(chat, sender types.JID, id string) *events.Message {
	evt := messageFrom(sender, id, &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg")}})
	evt.Info.Chat, evt.Info.IsGroup = chat, chat.Server == types.GroupServer
	return evt
}

// An image in a group the rule refuses (mode all, but too large to pass
// unwatched) is never downloaded and leaves nothing in the stream, while one in
// an admitted chat is fetched as before. Catches the judge running after
// buildContent, which spends the download on what is thrown away, and large
// groups passing under mode all.
func TestARefusedChatsImageIsNeverDownloaded(t *testing.T) {
	m, session, wire := judgedHarness(t, `{"revision": "a", "mode": "all", "watch_only": {"min_members": 50}}`)
	session.noteGroup(&types.GroupInfo{JID: largeJID, ParticipantCount: 60})

	handled(t, m, session, imageIn(largeJID, anaJID, "G1"))
	if n := wire.asked("Download"); n != 0 {
		t.Fatalf("a refused group's image was downloaded %d time(s)", n)
	}
	if items := traffic(t, readStream(t, m.stream, session.key().String(), "", 0)); len(items) != 0 {
		t.Fatalf("a refused group's image left %s", items[0].Body)
	}

	handled(t, m, session, imageIn(anaJID, anaJID, "D1"))
	if n := wire.asked("Download"); n != 1 {
		t.Errorf("an admitted chat's image was downloaded %d time(s), want 1", n)
	}
	if ids := streamIDs(t, m.stream, session.key().String()); len(ids) != 1 || !strings.HasSuffix(ids[0], ".D1") {
		t.Errorf("the stream holds %v, want D1", ids)
	}
}

// traffic is the items of a stream but the announcements of refused chats: what a
// refused chat yields is its chat_seen alone.
func traffic(t *testing.T, items []StreamItem) []StreamItem {
	t.Helper()
	var kept []StreamItem
	for _, item := range items {
		var b WebhookBatch
		if item.Type == itemBatch && json.Unmarshal(item.Body, &b) == nil && len(b.ChatSeen) > 0 &&
			len(b.Messages)+len(b.Statuses)+len(b.Contacts)+len(b.Rooms)+len(b.Edits)+len(b.Revokes)+len(b.Typing) == 0 {
			continue
		}
		kept = append(kept, item)
	}
	return kept
}

// chatTraffic is every kind of line a direct chat's traffic is, other than a
// message: a receipt, typing, an edit, a revoke, a reaction, a view of the chat.
func chatTraffic(chat types.JID) []any {
	key := &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(true), ID: proto.String("M0")}
	return []any{
		&events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: chat}, MessageIDs: []types.MessageID{"M0"},
			Timestamp: roomAt, Type: types.ReceiptTypeRead},
		&events.ChatPresence{MessageSource: types.MessageSource{Chat: chat, Sender: chat}, State: types.ChatPresenceComposing},
		messageFrom(chat, "E1", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: key, EditedMessage: &waE2E.Message{Conversation: proto.String("nuevo")}}}),
		messageFrom(chat, "R1", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key}}),
		messageFrom(chat, "X1", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: key, Text: proto.String("👍")}}),
		&events.Archive{JID: chat, Timestamp: roomAt, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}},
	}
}

// A receipt, typing, an edit, a revoke, a reaction and a view of a chat the rule
// refuses leave nothing; the same in a watched chat each leave their line.
// Catches a kind of item the judge was never put in front of.
func TestEveryKindOfARefusedChatsTrafficLeavesNoItem(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`"]}`)
	key := session.key().String()

	handled(t, m, session, chatTraffic(bobJID)...)
	if items := traffic(t, readStream(t, m.stream, key, "", 0)); len(items) != 0 {
		t.Fatalf("a refused chat's traffic left %d item(s): %s", len(items), items[0].Body)
	}
	handled(t, m, session, chatTraffic(anaJID)...)
	if items := traffic(t, readStream(t, m.stream, key, "", 0)); len(items) != len(chatTraffic(anaJID)) {
		t.Errorf("a watched chat's traffic left %d item(s), want %d", len(items), len(chatTraffic(anaJID)))
	}
}

// historyOf is a history sync of these chats, each holding one text.
func historyOf(chats ...types.JID) *waHistorySync.HistorySync {
	sync := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum()}
	for i, chat := range chats {
		sync.Conversations = append(sync.Conversations, &waHistorySync.Conversation{
			ID:   proto.String(chat.String()),
			Name: proto.String("chat " + chat.User),
			Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
				Key: &waCommon.MessageKey{
					RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(false),
					ID: proto.String(fmt.Sprintf("H%d", i+1)),
				},
				MessageTimestamp: proto.Uint64(uint64(roomAt.Add(-time.Hour).Unix())),
				Message:          &waE2E.Message{Conversation: proto.String("antes")},
			}}},
			Pinned: proto.Uint32(1),
		})
	}
	return sync
}

// A history sync is judged a conversation at a time: the admitted one is
// posted, with its view line, and the refused one leaves neither. Catches
// history imported whole, past a rule the live traffic obeys.
func TestARefusedChatsHistoryConversationYieldsNoItem(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`"]}`)
	if err := m.handleHistorySync(session, &events.HistorySync{Data: historyOf(anaJID, bobJID)}, HistoryAsk{}); err != nil {
		t.Fatal(err)
	}
	var chats []string
	for _, item := range traffic(t, readStream(t, m.stream, session.key().String(), "", 0)) {
		chats = append(chats, batchChats(item.Body)...)
	}
	if len(chats) != 2 || chats[0] != anaJID.User || chats[1] != anaJID.User {
		t.Errorf("the import posted lines in %v, want Ana's message and view alone", chats)
	}
}

// Somebody the account met only in a refused chat is nobody it reads: their
// picture changing queues no profile read, while one met in a watched group is
// read again. Catches the contacts feed judged by nothing.
func TestAPictureChangeOfSomebodyMetOnlyInARefusedChatQueuesNoRead(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "none", "watch": ["`+largeJID.String()+`"]}`)
	session.noteGroup(&types.GroupInfo{JID: largeJID, ParticipantCount: 3})
	carol := types.NewJID("5491100000003", types.DefaultUserServer)
	inGroup := textFrom("G1", "hola")
	inGroup.Info.Chat, inGroup.Info.Sender, inGroup.Info.IsGroup = largeJID, carol, true

	handled(t, m, session, messageFrom(bobJID, "D1", &waE2E.Message{Conversation: proto.String("hola")}), inGroup,
		&events.Picture{JID: bobJID, Timestamp: roomAt}, &events.Picture{JID: carol, Timestamp: roomAt})
	queue := &session.profiles
	queue.mu.Lock()
	defer queue.mu.Unlock()
	var waiting []string
	for _, person := range queue.waiting {
		waiting = append(waiting, person.address)
		if person.address == bobJID.User {
			t.Errorf("a read of %s is queued (again %v): met only in a refused chat", person.address, person.again)
		}
	}
	if len(waiting) != 2 || waiting[0] != carol.User || waiting[1] != carol.User {
		t.Errorf("queued %v, want Carol met and Carol again", waiting)
	}
}

// A person whose direct chat the rule puts on ignore passes the contacts feed no
// more, however the account knows them: queued for a read before the ignore, they
// are not read when the line reaches them, and read before, their picture
// changing queues no read. Catches a person met or read before passing ahead of
// ignore.
func TestAnIgnoredPersonsProfileIsNotRead(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "all"}`)
	key := session.key().String()
	var (
		mu    sync.Mutex
		asked []types.JID
	)
	m.userInfo = func(_ context.Context, _ *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, jids...)
		return map[types.JID]types.UserInfo{}, nil
	}

	handled(t, m, session, messageFrom(bobJID, "D1", &waE2E.Message{Conversation: proto.String("hola")}))
	if err := m.store.SaveFilter(context.Background(), key,
		ruleOf(t, `{"revision": "b", "mode": "all", "ignore": ["`+bobJID.User+`"]}`), nil); err != nil {
		t.Fatal(err)
	}
	m.readWaiting(session)
	mu.Lock()
	if len(asked) != 0 {
		t.Errorf("Bob, queued before the ignore, was read after it: %v", asked)
	}
	mu.Unlock()

	if err := m.store.SaveProfileRead(context.Background(), key, bobJID.User, roomAt, "", ""); err != nil {
		t.Fatal(err)
	}
	handled(t, m, session, &events.Picture{JID: bobJID, Timestamp: roomAt})
	session.profiles.mu.Lock()
	defer session.profiles.mu.Unlock()
	if len(session.profiles.waiting) != 0 {
		t.Errorf("Bob's picture changing queued %+v, his chat ignored", session.profiles.waiting)
	}
}

// A rule kept that does not read holds intake back without counting a try: the
// message is reported unhandled for as long as it does not read, however often
// it comes back, and is written once it does. Catches an unreadable rule counted
// as five failed writes, which lets the message go.
func TestAnUnreadableRuleStallsIntakeAndNeverDrops(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	key := session.key().String()
	if _, err := m.store.DB.Exec(`insert into bridge_filters (session, revision, rule, updated_at) values ($1, 'r1', 'not a rule', 0)`, key); err != nil {
		t.Fatal(err)
	}
	for try := 1; try <= INTAKE_TRIES+1; try++ {
		if m.handleEvent(session, textFrom("M1", "hola")) {
			t.Fatalf("try %d was reported handled, its rule unread", try)
		}
	}
	var tries int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_intake_tries`).Scan(&tries); err != nil || tries != 0 {
		t.Errorf("an unjudged message counted %d tries (%v)", tries, err)
	}
	if items := readStream(t, m.stream, key, "", 0); len(items) != 0 {
		t.Fatalf("an unjudged message left %+v: no gap, no item, no chat seen", items)
	}

	if err := m.store.SaveFilter(context.Background(), key, ruleOf(t, `{"revision": "r2", "mode": "none", "watch": ["`+anaJID.User+`"]}`), nil); err != nil {
		t.Fatal(err)
	}
	handled(t, m, session, textFrom("M1", "hola"))
	if ids := streamIDs(t, m.stream, key); len(ids) != 1 || !strings.HasSuffix(ids[0], ".M1") {
		t.Errorf("once its rule reads the stream holds %v, want M1", ids)
	}
}

// A send into a chat the rule refuses is 409 outside_filter and reaches no
// WhatsApp, in JSON with the header and in plain text without; watched, it goes
// out; a contact write is no chat's, and passes. Catches a send the stream would
// never echo back.
func TestASendIntoARefusedChatIs409AndNothingGoesOut(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []types.MessageID
	)
	wire := &fakeWire{}
	wire.send = sentBy(&ids, &mu)
	m, session, server, _ := readServer(t, wire)
	session.Client = newClient(linkedDevice(t, m.store, session.Address, 1), waLog.Noop)
	ctx, key := context.Background(), session.key().String()
	path := "/sessions/" + key + "/dispatch"
	group := "120363000000000001@g.us"
	rule := func(raw string) {
		t.Helper()
		if err := m.store.SaveFilter(ctx, key, ruleOf(t, raw), nil); err != nil {
			t.Fatal(err)
		}
	}

	rule(`{"revision": "a", "mode": "none"}`)
	resp, data := dispatchCall(t, server, path, "2", "k-1", textTo("hola"))
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusConflict || code != "outside_filter" ||
		!strings.Contains(string(data), `"sent":false`) {
		t.Errorf("a send into a refused group: %d %s", resp.StatusCode, data)
	}
	read := `{"type": "status", "record": {"conversation_address": "` + group + `", "status": {"typing": "` +
		time.Now().UTC().Format(time.RFC3339) + `"}}}`
	if resp, data := dispatchCall(t, server, "/dispatch", "", "", strings.Replace(read, `"record": {`,
		`"record": {"organization_address": "`+session.Address+`", `, 1)); resp.StatusCode != http.StatusConflict ||
		!strings.HasSuffix(string(data), "watch it first\n") {
		t.Errorf("a typing by contract 1: %d %q", resp.StatusCode, data)
	}
	contact := `{"type": "contact", "record": {"conversation_address": "5491166660200"}, "contact": {"name": "Ana"}}`
	if resp, data := dispatchCall(t, server, path, "2", "", contact); resp.StatusCode == http.StatusConflict {
		t.Errorf("a contact write was refused by the rule: %s", data)
	}
	if len(ids) != 0 {
		t.Fatalf("%d message(s) went out into a refused chat", len(ids))
	}

	rule(`{"revision": "b", "mode": "none", "watch": ["` + group + `"]}`)
	if resp, data := dispatchCall(t, server, path, "2", "k-1", textTo("hola")); resp.StatusCode != http.StatusOK {
		t.Errorf("the same send, its chat watched: %d %s", resp.StatusCode, data)
	}
	if err := m.store.ForgetFilter(ctx, key); err != nil {
		t.Fatal(err)
	}
	if resp, data := dispatchCall(t, server, path, "", "", textTo("hola")); resp.StatusCode != http.StatusOK {
		t.Errorf("a send with no rule: %d %s", resp.StatusCode, data)
	}
	if len(ids) != 2 {
		t.Errorf("%d message(s) went out, want 2", len(ids))
	}
}

// A send or a history request while the session's rule is kept and does not read
// is 503 filter_unavailable, and nothing goes out: it clears once the rule reads,
// so the consumer tries again, as contract 1's dispatcher does any 503. Catches
// the 500 it was, which says the bridge failed and names no code; and a refusal
// kept under its key, which would refuse the send again once the rule reads.
func TestASendWhileTheRuleDoesNotReadIs503AndNothingGoesOut(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []types.MessageID
	)
	wire := &fakeWire{}
	wire.send = sentBy(&ids, &mu)
	m, session, server, _ := readServer(t, wire)
	session.Client = newClient(linkedDevice(t, m.store, session.Address, 1), waLog.Noop)
	key := session.key().String()
	if _, err := m.store.DB.Exec(`insert into bridge_filters (session, revision, rule, updated_at) values ($1, 'r1', 'not a rule', 0)`, key); err != nil {
		t.Fatal(err)
	}
	path := "/sessions/" + key + "/dispatch"

	resp, data := dispatchCall(t, server, path, "2", "k-1", textTo("hola"))
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != "filter_unavailable" ||
		!strings.Contains(string(data), `"sent":false`) {
		t.Errorf("a send: %d %s, want 503 filter_unavailable", resp.StatusCode, data)
	}
	contract1 := strings.Replace(textTo("hola"), `"record": {`, `"record": {"organization_address": "`+session.Address+`", `, 1)
	if resp, data := dispatchCall(t, server, "/dispatch", "", "", contract1); resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("a contract 1 send: %d %q, want 503, which OpenBSP retries", resp.StatusCode, data)
	}
	resp, data = contractCall(t, server, http.MethodPost, "/sessions/"+key+"/chats/120363000000000001@g.us/history", "", `{"count": 10}`)
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != "filter_unavailable" {
		t.Errorf("a history request: %d %s, want 503 filter_unavailable", resp.StatusCode, data)
	}
	if len(ids) != 0 {
		t.Fatalf("%d message(s) went out with the rule unread", len(ids))
	}

	if err := m.store.SaveFilter(context.Background(), key, ruleOf(t, `{"revision": "r2", "mode": "all"}`), nil); err != nil {
		t.Fatal(err)
	}
	if resp, data := dispatchCall(t, server, path, "2", "k-1", textTo("hola")); resp.StatusCode != http.StatusOK {
		t.Errorf("the same send once the rule reads: %d %s", resp.StatusCode, data)
	}
	if len(ids) != 1 {
		t.Errorf("%d message(s) went out, want 1", len(ids))
	}
}
