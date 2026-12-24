package main

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waVnameCert"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// A profile carries every field WhatsApp answered, empty where it said nothing.
func TestProfileOf(t *testing.T) {
	lid := types.NewJID("123456789", types.HiddenUserServer)
	got := profileOf(types.UserInfo{
		Status:    "en el gimnasio",
		PictureID: "171",
		LID:       lid,
		Devices:   []types.JID{anaJID, anaJID},
		VerifiedName: &types.VerifiedName{
			Details:       &waVnameCert.VerifiedNameCertificate_Details{VerifiedName: proto.String("Panadería Ana")},
			VerifiedLevel: "high",
		},
	}, roomAt)
	want := ProfileData{
		About: "en el gimnasio", VerifiedName: "Panadería Ana", VerifiedLevel: "high",
		PictureID: "171", LID: "123456789@lid", Devices: 2, ReadAt: "2026-11-11T12:00:00Z",
	}
	if got != want {
		t.Fatalf("profileOf = %+v, want %+v", got, want)
	}
	if empty := profileOf(types.UserInfo{}, roomAt); empty != (ProfileData{ReadAt: "2026-11-11T12:00:00Z"}) {
		t.Errorf("an empty answer = %+v", empty)
	}
}

// The account reads a person's profile once, the first time it meets them, and
// posts it on the contacts feed; a person met again, or by a process that comes
// later, is not read again. A read that fails is tried again.
func TestAProfileIsReadTheFirstTimeTheAccountMeetsSomebody(t *testing.T) {
	m, session, r := readingHarness(t)
	m.profileTick = time.Millisecond
	m.sessions = map[sessionKey]*Session{session.key(): session}

	var (
		mu    sync.Mutex
		asked [][]types.JID
	)
	reads := func() [][]types.JID {
		mu.Lock()
		defer mu.Unlock()
		return append([][]types.JID(nil), asked...)
	}
	failing := true
	m.userInfo = func(_ context.Context, _ *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, jids)
		if failing {
			failing = false
			return nil, errors.New("rate limited")
		}
		infos := map[types.JID]types.UserInfo{}
		for _, jid := range jids {
			infos[jid] = types.UserInfo{Status: "hola " + jid.User}
		}
		return infos, nil
	}

	for range 2 {
		m.handleMessage(session, messageFrom(anaJID, "M"+time.Now().String(), &waE2E.Message{Conversation: proto.String("hola")}))
	}
	deadline := time.Now().Add(5 * time.Second)
	var profile map[string]any
	for profile == nil && time.Now().Before(deadline) {
		batches, _ := r.seen()
		for _, batch := range batches {
			for _, contact := range batch.Contacts {
				if p, ok := contact.Extra["profile"]; ok && contact.Address == anaJID.User {
					raw, _ := json.Marshal(p)
					_ = json.Unmarshal(raw, &profile)
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if profile == nil || profile["about"] != "hola "+anaJID.User {
		t.Fatalf("profile = %v", profile)
	}
	if asked := reads(); len(asked) != 2 || len(asked[1]) != 1 {
		t.Fatalf("asked = %v, want the failed read and one more", asked)
	}
	if read, _ := m.store.ProfileRead(context.Background(), session.key().String(), anaJID.User); !read {
		t.Error("the read was not noted")
	}

	later := &Session{Client: session.Client, Address: session.Address, WebhookURL: session.WebhookURL, receiver: session.receiver}
	m.mu.Lock()
	m.sessions[later.key()] = later
	m.mu.Unlock()
	m.meet(later, anaJID, types.JID{})
	time.Sleep(50 * time.Millisecond)
	if asked := reads(); len(asked) != 2 {
		t.Errorf("a person read before was read again: %v", asked)
	}

	m.meet(later, groupID, types.JID{})
	m.meet(later, types.NewJID(session.Address, types.DefaultUserServer), types.JID{})
	later.profiles.mu.Lock()
	defer later.profiles.mu.Unlock()
	if len(later.profiles.met) > 1 {
		t.Errorf("a group or the account itself was met: %v", later.profiles.met)
	}
}

// A profile's picture is fetched and kept through /media, and kept as it is while
// WhatsApp names the same picture; a picture nobody set is no picture.
func TestAProfilePictureIsKeptThroughMedia(t *testing.T) {
	m, session, _ := readingHarness(t)
	var fetched []string
	m.fetchPicture = func(_ context.Context, _ *Session, jid types.JID) ([]byte, string, *room, error) {
		fetched = append(fetched, jid.User)
		return []byte("jpeg"), "image/jpeg", nil, nil
	}
	ctx := context.Background()
	ana := queuedPerson{address: anaJID.User, jid: anaJID}
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return map[types.JID]types.UserInfo{anaJID: {PictureID: "p1"}}, nil
	}
	first, err := m.postProfiles(ctx, session, []queuedPerson{ana})
	if err != nil || first[ana.address].Picture != "internal://media/1" {
		t.Fatalf("first read = %+v, %v", first, err)
	}
	again, _ := m.postProfiles(ctx, session, []queuedPerson{ana})
	if again[ana.address].Picture != "internal://media/1" || len(fetched) != 1 {
		t.Errorf("the same picture was fetched again: %+v %v", again, fetched)
	}
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return map[types.JID]types.UserInfo{anaJID: {PictureID: "p2"}}, nil
	}
	changed, _ := m.postProfiles(ctx, session, []queuedPerson{ana})
	if changed[ana.address].Picture != "internal://media/2" || len(fetched) != 2 {
		t.Errorf("a new picture = %+v %v", changed, fetched)
	}
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return map[types.JID]types.UserInfo{anaJID: {}}, nil
	}
	none, _ := m.postProfiles(ctx, session, []queuedPerson{ana})
	if none[ana.address].Picture != "" || len(fetched) != 2 {
		t.Errorf("no picture = %+v %v", none, fetched)
	}
}

// sessionEvents is every session event the receiver had, by its word.
func (r *batchReceiver) sessionEvents(event string) []SessionEvent {
	_, bodies := r.seen()
	var heard []SessionEvent
	for _, body := range bodies {
		var evt SessionEvent
		if json.Unmarshal([]byte(body), &evt) == nil && evt.Event == event {
			heard = append(heard, evt)
		}
	}
	return heard
}

// The account's own profile is posted as the `profile` session event, its
// picture kept through /media: read when due, not again within the day unless
// WhatsApp said it changed.
func TestTheAccountsOwnProfileIsASessionEvent(t *testing.T) {
	m, session, r := readingHarness(t)
	self := types.NewJID(session.Address, types.DefaultUserServer)
	var asked int
	m.userInfo = func(_ context.Context, _ *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		asked++
		if len(jids) != 1 || jids[0] != self {
			t.Errorf("asked about %v, want the account", jids)
		}
		return map[types.JID]types.UserInfo{self: {Status: "abierto de 9 a 18", PictureID: "o1"}}, nil
	}
	var fetched int
	m.fetchPicture = func(context.Context, *Session, types.JID) ([]byte, string, *room, error) {
		fetched++
		return []byte("jpeg"), "image/jpeg", nil, nil
	}

	m.readOwnProfile(session, false)
	heard := r.sessionEvents("profile")
	if len(heard) != 1 || heard[0].Address != session.Address {
		t.Fatalf("profile events = %+v", heard)
	}
	raw, _ := json.Marshal(heard[0].Extra["profile"])
	var profile ProfileData
	_ = json.Unmarshal(raw, &profile)
	if profile.About != "abierto de 9 a 18" || profile.Picture != "internal://media/1" || profile.ReadAt == "" {
		t.Errorf("profile = %+v", profile)
	}

	m.readOwnProfile(session, false)
	if asked != 1 {
		t.Errorf("a profile read within the day was read again: %d reads", asked)
	}
	m.readOwnProfile(session, true)
	if asked != 2 || len(r.sessionEvents("profile")) != 2 || fetched != 1 {
		t.Errorf("a change: %d reads, %d events, %d fetches", asked, len(r.sessionEvents("profile")), fetched)
	}
}

// WhatsApp saying a picture or an about changed reads it again: the account's
// own at once, a person's the account read before in the queue, a person it
// never read not at all.
func TestAChangeSaidOfAProfileReadsItAgain(t *testing.T) {
	m, session, r := readingHarness(t)
	m.profileTick = 30 * time.Millisecond
	m.sessions = map[sessionKey]*Session{session.key(): session}
	self := types.NewJID(session.Address, types.DefaultUserServer)
	stranger := types.NewJID("5491100000077", types.DefaultUserServer)

	var (
		mu    sync.Mutex
		asked []types.JID
	)
	m.userInfo = func(_ context.Context, _ *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, jids...)
		infos := map[types.JID]types.UserInfo{}
		for _, jid := range jids {
			infos[jid] = types.UserInfo{Status: "nuevo " + jid.User}
		}
		return infos, nil
	}
	if err := m.store.SaveProfileRead(context.Background(), session.key().String(), anaJID.User, roomAt, "", ""); err != nil {
		t.Fatal(err)
	}

	m.handleEvent(session, &events.UserAbout{JID: stranger, Status: "hola"})
	m.handleEvent(session, &events.Picture{JID: anaJID, PictureID: "p9"})
	m.handleEvent(session, &events.UserAbout{JID: anaJID, Status: "otra"})
	m.handleEvent(session, &events.Picture{JID: self})

	deadline := time.Now().Add(5 * time.Second)
	var reread bool
	for !reread && time.Now().Before(deadline) {
		batches, _ := r.seen()
		for _, batch := range batches {
			for _, contact := range batch.Contacts {
				reread = reread || contact.Address == anaJID.User
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	for len(r.sessionEvents("profile")) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !reread {
		t.Error("a person read before was not read again")
	}
	if len(r.sessionEvents("profile")) != 1 {
		t.Error("the account's own change did not read its profile")
	}
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	var anas int
	for _, jid := range asked {
		if jid == stranger {
			t.Errorf("a person never read was read: %v", asked)
		}
		if jid == anaJID {
			anas++
		}
	}
	if anas != 1 {
		t.Errorf("two changes said of one person read them %d times: %v", anas, asked)
	}
}
