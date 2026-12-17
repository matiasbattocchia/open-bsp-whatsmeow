package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func (f *fakeWire) GetJoinedGroups(context.Context) ([]*types.GroupInfo, error) {
	f.count("GetJoinedGroups")
	if f.joined == nil {
		return nil, errors.New("no groups to read")
	}
	return f.joined()
}

// messagesIn counts the messages the stream's batches carry.
func messagesIn(t *testing.T, items []StreamItem) int {
	t.Helper()
	n := 0
	for _, item := range items {
		var batch WebhookBatch
		if item.Type == itemBatch && json.Unmarshal(item.Body, &batch) == nil {
			n += len(batch.Messages)
		}
	}
	return n
}

// connect has the session hear that it connected, as whatsmeow says it, and fails
// the test if hearing it waits.
func connect(t *testing.T, m *Manager, session *Session) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- m.handle(session, &events.Connected{}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Connected: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the connect waited for the account's groups to be read")
	}
}

// Under no_history no pairing sync names the account's groups, and a 60-member
// group the rule's min_members refuses unwatched used to pass on its first
// message after a connect, its size unknown until that message had it read.
// The groups are read whole as the session connects, without the connect waiting
// for it, and the first message waits for the read instead: it is refused, and
// nothing of it is downloaded or kept.
func TestALargeGroupIsRefusedOnItsFirstMessageAfterConnect(t *testing.T) {
	m, session, wire := judgedHarness(t, `{"revision": "a", "mode": "all", "watch_only": {"min_members": 50}}`)
	session.history = HistoryAsk{None: true}
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return nil, errors.New("no profile reads here")
	}
	wire.groupInfo = func(types.JID) (*types.GroupInfo, error) { return nil, errors.New("read a group at a time") }
	release := make(chan struct{})
	wire.joined = func() ([]*types.GroupInfo, error) {
		<-release
		return []*types.GroupInfo{{JID: largeJID, ParticipantCount: 60}}, nil
	}

	connect(t, m, session)
	// WhatsApp answers the read only once the first message is being judged
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(release)
	}()
	handled(t, m, session, imageIn(largeJID, anaJID, "G1"))

	if n := wire.asked("Download"); n != 0 {
		t.Errorf("the large group's first image was downloaded %d time(s)", n)
	}
	if n := messagesIn(t, readStream(t, m.stream, session.key().String(), "", 0)); n != 0 {
		t.Errorf("the large group's first message left %d message(s) in the stream", n)
	}
	if n := wire.asked("GetGroupInfo"); n != 0 {
		t.Errorf("the group was read on its own %d time(s), its size known from the connect", n)
	}
	if n := wire.asked("GetJoinedGroups"); n != 1 {
		t.Errorf("the groups were read whole %d time(s), want once for the connect", n)
	}
}

// A reconnect within the day reads the groups no more, but a restart always
// does: when they were last read lives with the facts the read filled, and a new
// process holds neither. Catches the last read outliving the facts it describes,
// which would leave a restarted bridge passing large groups until a day had
// passed.
func TestARestartReadsTheGroupsAgainAndAReconnectDoesNot(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	wire := &fakeWire{joined: func() ([]*types.GroupInfo, error) {
		return []*types.GroupInfo{{JID: largeJID, ParticipantCount: 60}}, nil
	}}
	noProfiles := func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return nil, errors.New("no profile reads here")
	}
	m.wire, m.userInfo = func(*Session) waWire { return wire }, noProfiles

	connect(t, m, session)
	m.readGroups(session) // the read in flight, waited for
	connect(t, m, session)
	m.readGroups(session)
	if n := wire.asked("GetJoinedGroups"); n != 1 {
		t.Errorf("a connect and a reconnect within the day read the groups %d time(s), want once", n)
	}

	next, again := restarted(t, m, mapping)
	next.wire, next.userInfo = m.wire, noProfiles
	if _, known := again.cachedGroup(largeJID.String()); known {
		t.Fatal("a new process knows a group's facts it never read")
	}
	connect(t, next, again)
	next.readGroups(again)
	if n := wire.asked("GetJoinedGroups"); n != 2 {
		t.Errorf("the groups were read %d time(s) after a restart's connect, want again", n)
	}
	if facts, known := again.cachedGroup(largeJID.String()); !known || facts.members != 60 {
		t.Errorf("after the restart's read the group's facts are %+v (%v)", facts, known)
	}
}

// A read of the groups that fails holds up neither the connect nor what is
// judged after it, which is judged as it was before the read existed: a group of
// unknown size passes. The failure is not remembered as a read: the next connect
// reads again.
func TestAFailedGroupsReadStillConnects(t *testing.T) {
	m, session, wire := judgedHarness(t, `{"revision": "a", "mode": "all", "watch_only": {"min_members": 50}}`)
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return nil, errors.New("no profile reads here")
	}
	wire.groupInfo = func(types.JID) (*types.GroupInfo, error) { return nil, errors.New("no group reads here") }
	release := make(chan struct{})
	wire.joined = func() ([]*types.GroupInfo, error) {
		<-release
		return nil, errors.New("the read timed out")
	}

	connect(t, m, session)
	close(release)
	handled(t, m, session, imageIn(largeJID, anaJID, "G1"))

	items := readStream(t, m.stream, session.key().String(), "", 0)
	if len(items) == 0 || items[0].Type != itemEvent || !strings.Contains(string(items[0].Body), `"connected"`) {
		t.Fatalf("the stream after a failed read starts with %+v, want the connected word", items)
	}
	if n := messagesIn(t, items); n != 1 {
		t.Errorf("the group of unknown size left %d message(s), want 1: a failed read refuses nothing", n)
	}
	connect(t, m, session)
	handled(t, m, session, imageIn(largeJID, anaJID, "G2")) // waits for the second read to end
	if n := wire.asked("GetJoinedGroups"); n != 2 {
		t.Errorf("the groups were read %d time(s) over two connects, want a read again after the failure", n)
	}
}
