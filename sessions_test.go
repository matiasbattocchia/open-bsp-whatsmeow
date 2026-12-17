package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// linkedDevice is device number n of the account user, in the session store as a
// pairing leaves it.
func linkedDevice(t *testing.T, st *Store, user string, n uint16) *store.Device {
	t.Helper()
	device := st.Container.NewDevice()
	id := types.JID{User: user, Device: n, Server: types.DefaultUserServer}
	device.ID = &id
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{0x01}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := st.Container.PutDevice(context.Background(), device); err != nil {
		t.Fatalf("PutDevice: %v", err)
	}
	return device
}

// heldSession is owner's session of number on device n, paired before and held
// by the manager, as a restart brings it back: in the store, mapped, registered.
func heldSession(t *testing.T, m *Manager, owner, number string, n uint16) *Session {
	t.Helper()
	device := linkedDevice(t, m.store, number, n)
	mapping := SessionMapping{DeviceJID: device.ID.String(), OrganizationID: owner, Address: number, Delivery: deliveryPull}
	if err := m.store.SaveMapping(context.Background(), mapping); err != nil {
		t.Fatalf("SaveMapping: %v", err)
	}
	return m.register(device, &mapping)
}

// pairs completes owner's pairing of number on device n, as WhatsApp's word that
// the device paired does.
func pairs(t *testing.T, m *Manager, owner, number string, n uint16, delivery string, receiver Receiver) *Session {
	t.Helper()
	device := linkedDevice(t, m.store, number, n)
	paired := &Session{
		Client:         newClient(device, waLog.Noop),
		OrganizationID: owner,
		Delivery:       delivery,
		receiver:       receiver,
	}
	m.handleEvent(paired, &events.PairSuccess{ID: *device.ID})
	return paired
}

// wordsOf reads a stream as what each item is: a batch, or a word with its owner
// and, when it says one, its cause.
func wordsOf(t *testing.T, s *Stream, session string) []string {
	t.Helper()
	var got []string
	for _, item := range readStream(t, s, session, "", 0) {
		if item.Type == itemBatch {
			got = append(got, item.Type)
			continue
		}
		var word SessionEvent
		_ = json.Unmarshal(item.Body, &word)
		said := word.Event + "/" + word.Owner
		if cause, ok := word.Extra["cause"].(string); ok {
			said += "/" + cause
		}
		got = append(got, said)
	}
	return got
}

// An owner pairing a number it already holds replaces the session it held: the old
// device is logged out and leaves the session store, so a restart does not bring it
// back, only the new session is held, and what the old client still hears is not the
// account's word. What the old session left unread stays in its stream, before the
// new pairing's word; its consumer hears logged_out first when the new pairing
// delivers elsewhere.
func TestPairingANumberAgainReplacesItsSession(t *testing.T) {
	for _, tc := range []struct {
		name     string
		delivery string   // the new pairing's; the old one pulls
		want     []string // the stream after the pairing
	}{
		{"for the same consumer", deliveryPull, []string{"batch", "connected/org"}},
		{"delivered elsewhere", deliveryPush, []string{"batch", "logged_out/org/replaced"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			m, held := pullHarness(t)
			number := held.Address
			key := sessionKey{owner: "org", address: number}

			old := heldSession(t, m, "org", number, 1)
			oldID := *old.Client.Store.ID
			if err := m.outbox.Deliver(old, batchOf("unread")); err != nil {
				t.Fatalf("Deliver: %v", err)
			}

			receiver := Receiver(m.stream)
			if tc.delivery == deliveryPush {
				receiver = m.openbsp.at("http://127.0.0.1:1")
			}
			paired := pairs(t, m, "org", number, 2, tc.delivery, receiver)

			if m.Get(key) != paired {
				t.Fatal("the bridge does not hold the new pairing")
			}
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				device, err := m.store.Container.GetDevice(ctx, oldID)
				if err != nil {
					t.Fatalf("GetDevice: %v", err)
				}
				if device == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the replaced device is still in the session store: it runs beside the new one, linked")
				}
			}
			if got, err := m.store.GetMapping(ctx, oldID.String()); err != nil || got != nil {
				t.Errorf("the replaced device's mapping = %+v (%v), want none", got, err)
			}
			if got, err := m.store.GetMapping(ctx, paired.DeviceJID); err != nil || got == nil || got.OrganizationID != "org" {
				t.Errorf("the new device's mapping = %+v (%v)", got, err)
			}

			// WhatsApp's word that the old device is out reaches its client: the
			// session stays the new pairing's.
			m.handleEvent(old, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
			if m.Get(key) != paired {
				t.Fatal("the old device's logout took the new session with it")
			}

			if got := wordsOf(t, m.stream, key.String()); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("stream = %v, want %v", got, tc.want)
			}
		})
	}
}

// Two owners pairing one number are two sessions, each with its own device and its
// own stream: the second pairing logs nothing out and replaces nothing, and one
// consumer's reads acknowledge its own items and none of the other's.
func TestTwoOwnersPairingANumberAreTwoSessions(t *testing.T) {
	ctx := context.Background()
	m, held := pullHarness(t)
	number := held.Address

	acme := heldSession(t, m, "acme", number, 1)
	if err := m.outbox.Deliver(acme, batchOf("acme-1")); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	other := pairs(t, m, "other", number, 2, deliveryPull, m.stream)

	if m.Get(acme.key()) != acme || m.Get(other.key()) != other {
		t.Fatal("the bridge does not hold both owners' sessions")
	}
	if acme.retired.Load() {
		t.Fatal("another owner's pairing retired the first owner's session")
	}
	if got, err := m.store.GetMapping(ctx, acme.DeviceJID); err != nil || got == nil || got.OrganizationID != "acme" {
		t.Fatalf("the first owner's mapping = %+v (%v): its device was taken for replaced", got, err)
	}
	if acme.DeviceJID == other.DeviceJID {
		t.Fatal("two owners share one linked device")
	}

	_ = m.outbox.Deliver(other, batchOf("other-1"))
	_ = m.outbox.Deliver(acme, batchOf("acme-2"))

	if got := wordsOf(t, m.stream, acme.key().String()); !reflect.DeepEqual(got, []string{"batch", "batch"}) {
		t.Errorf("acme's stream = %v, want its two batches and no word of the other's pairing", got)
	}
	read := readStream(t, m.stream, acme.key().String(), "", 0)
	readStream(t, m.stream, acme.key().String(), read[len(read)-1].Cursor, 0)

	if got := wordsOf(t, m.stream, other.key().String()); !reflect.DeepEqual(got, []string{"connected/other", "batch"}) {
		t.Errorf("after acme read through its last, the other's stream = %v, want it unread", got)
	}
}

// Contract 1 names a session by its number alone, which keeps working while one
// owner holds it; once two do, the number names neither, and the key names each.
func TestANumberAloneNamesItsOneSession(t *testing.T) {
	m, held := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()
	_ = m.outbox.Deliver(held, batchOf("one"))
	byNumber := "/sessions/" + held.Address + "/pull"

	if resp, data := contractCall(t, server, http.MethodPost, byNumber, "", `{"wait": 0}`); resp.StatusCode != http.StatusOK {
		t.Fatalf("one owner, by number: %d %s", resp.StatusCode, data)
	}

	second := &Session{Address: held.Address, OrganizationID: "second", Delivery: deliveryPull, receiver: m.stream}
	m.sessions[second.key()] = second
	resp, data := contractCall(t, server, http.MethodPost, byNumber, "", `{"wait": 0}`)
	if resp.StatusCode != http.StatusConflict || resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Errorf("two owners, by number: %d %q %s", resp.StatusCode, resp.Header.Get("Content-Type"), data)
	}
	resp, data = contractCall(t, server, http.MethodGet, "/sessions/"+held.Address, "2", "")
	var refusal struct{ Code string }
	if _ = json.Unmarshal(data, &refusal); resp.StatusCode != http.StatusConflict || refusal.Code != "ambiguous_session" {
		t.Errorf("two owners, the session by number under contract 2: %d %s", resp.StatusCode, data)
	}

	var answer pullAnswer
	resp, data = contractCall(t, server, http.MethodPost, "/sessions/"+held.key().String()+"/pull", "", `{"wait": 0}`)
	if _ = json.Unmarshal(data, &answer); resp.StatusCode != http.StatusOK || len(answer.Items) != 1 {
		t.Errorf("by key: %d %s", resp.StatusCode, data)
	}

	// an owner's list is its own sessions, not every session of its numbers
	var listed struct{ Sessions []SessionStatus }
	_, data = contractCall(t, server, http.MethodGet, "/sessions?owner=second", "", "")
	if _ = json.Unmarshal(data, &listed); len(listed.Sessions) != 1 || listed.Sessions[0].Session != second.key().String() {
		t.Errorf("second's sessions: %s", data)
	}
}
