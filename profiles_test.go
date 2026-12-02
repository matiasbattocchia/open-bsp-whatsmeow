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
	m.sessions = map[string]*Session{session.Address: session}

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
	if read, _ := m.store.ProfileRead(context.Background(), session.Address, anaJID.User); !read {
		t.Error("the read was not noted")
	}

	later := &Session{Client: session.Client, Address: session.Address, WebhookURL: session.WebhookURL, receiver: session.receiver}
	m.mu.Lock()
	m.sessions[later.Address] = later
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
	m.fetchPicture = func(_ context.Context, _ *Session, jid types.JID) ([]byte, string, error) {
		fetched = append(fetched, jid.User)
		return []byte("jpeg"), "image/jpeg", nil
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
