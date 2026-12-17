package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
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

// A pairing again keeps the history syncs the old pairing acknowledged and had yet
// to import: for the same consumer the new pairing imports them into the stream
// they share; to a consumer it does not reach each is said with a gap before
// logged_out. A message the old device failed to write, which never comes back, is
// an intake gap in the shared stream, and the old consumer's too. Catches the
// replace dropping acknowledged history, and the tries of unwritten messages, in
// silence.
func TestAPairingAgainKeepsTheHistoryTheOldOneHadYetToImport(t *testing.T) {
	for _, tc := range []struct {
		name     string
		delivery string   // the new pairing's; the old one pulls
		want     []string // the stream after the import
	}{
		{"for the same consumer", deliveryPull, []string{"gap/acme/intake", "connected/acme", "batch"}},
		{"delivered elsewhere", deliveryPush, []string{"gap/acme/intake", "gap/acme/intake", "logged_out/acme/replaced"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := pullHarness(t)
			old := heldSession(t, m, "acme", ownNumber, 1)
			old.importing.Store(true) // its importer busy: the sync stays kept
			handled(t, m, old, inlineHistory(t, "HS1", historyOf(anaJID)))
			restore := failInserts(t, m.store, "hola")
			if m.handleEvent(old, textFrom("M1", "hola")) {
				t.Fatal("a message the stream refused was reported handled")
			}
			restore()

			receiver := Receiver(m.stream)
			if tc.delivery == deliveryPush {
				receiver = m.openbsp.at("http://127.0.0.1:1")
			}
			paired := pairs(t, m, "acme", ownNumber, 2, tc.delivery, receiver)
			m.importHistory(paired) // what its connection does
			awaitImport(t, m.store)
			key := paired.key().String()
			if got := wordsOf(t, m.stream, key); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("stream = %v, want %v", got, tc.want)
			}
			unwritten := 0
			for _, item := range readStream(t, m.stream, key, "", 0) {
				if item.Type == itemEvent && strings.Contains(string(item.Body), `"gap"`) {
					if gap := gapOf(t, item); gap["count"] == float64(1) && gap["chats"] == nil {
						unwritten++
					}
				}
			}
			if unwritten != 1 {
				t.Errorf("the old device's unwritten message is said by %d gap(s) in the stream, want 1", unwritten)
			}
			if tc.delivery == deliveryPush {
				var owed int
				if err := m.store.DB.QueryRow(`select count(*) from bridge_outbox where address = $1 and payload like '%"gap"%'`,
					key).Scan(&owed); err != nil || owed != 1 {
					t.Errorf("the new consumer is owed %d gap(s) (%v), want the unwritten message's", owed, err)
				}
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

// pendingOf is the pairing a POST /sessions answer names.
func pendingOf(t *testing.T, m *Manager, answer []byte) *PendingSession {
	t.Helper()
	var state PairingState
	if err := json.Unmarshal(answer, &state); err != nil || state.Pairing == "" {
		t.Fatalf("the pairing answered %s", answer)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.pending[state.Pairing]
}

// A pairing that fails says why, in API.md's words: the socket WhatsApp closes or
// 10 minutes passing is a timeout, a ban is banned, anything else WhatsApp
// refuses is rejected, its own words in error. Catches a failed pairing whose
// consumer can tell a typo from a ban only by parsing the error's text.
func TestAFailedPairingSaysWhy(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	pair := func(t *testing.T) *PendingSession {
		t.Helper()
		resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2", `{"owner": "acme", "delivery": "pull"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("pairing: %d %s", resp.StatusCode, data)
		}
		return pendingOf(t, m, data)
	}
	stateOf := func(t *testing.T, pending *PendingSession) PairingState {
		t.Helper()
		_, data := contractCall(t, server, http.MethodGet, "/sessions/pending/"+pending.ID, "2", "")
		var state PairingState
		if err := json.Unmarshal(data, &state); err != nil {
			t.Fatalf("the pairing's state: %s", data)
		}
		return state
	}

	for _, tc := range []struct {
		name   string
		event  any
		reason string
		words  string
	}{
		{"WhatsApp closes the pairing's socket", &events.Disconnected{}, pairTimeout, "pairing window closed"},
		{"a stream error", &events.StreamError{Code: "515"}, pairRejected, "515"},
		{"a ban", &events.TemporaryBan{Code: events.TempBanSentToTooManyPeople}, pairBanned, "banned"},
		{"a logout WhatsApp's client calls BANNED", &events.LoggedOut{OnConnect: true, Reason: events.ConnectFailureUnknownLogout},
			pairBanned, "logged out"},
		{"a pairing that does not finish", &events.PairError{Error: errors.New("invalid device identity HMAC")},
			pairRejected, "invalid device identity HMAC"},
		{"an outdated client", &events.ClientOutdated{}, pairRejected, "outdated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pending := pair(t)
			m.handleEvent(pending.Session, tc.event)
			if state := stateOf(t, pending); state.Status != "error" || state.Reason != tc.reason || !strings.Contains(state.Error, tc.words) {
				t.Errorf("the pairing is %+v, want error %s with %q", state, tc.reason, tc.words)
			}
			if words := wordsOf(t, m.stream, sessionKey{owner: "acme"}.String()); len(words) != 0 {
				t.Errorf("a failed pairing said %v to a stream", words)
			}
		})
	}

	t.Run("10 minutes pass", func(t *testing.T) {
		pending := pair(t)
		pending.mu.Lock()
		pending.createdAt = time.Now().Add(-pendingTTL - time.Minute)
		pending.mu.Unlock()
		if state := stateOf(t, pending); state.Status != "error" || state.Reason != pairTimeout {
			t.Errorf("the pairing is %+v, want error timeout", state)
		}
	})

	// WhatsApp refuses the number at once: contract 2 hears the failed pairing,
	// contract 1 the 500 it always heard
	m.dial = func(_ context.Context, pending *PendingSession, phone string) (*PairingState, error) {
		return failedPhone(pending, whatsmeow.ErrPhoneNumberIsNotInternational)
	}
	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2", `{"owner": "acme", "delivery": "pull", "phone_number": "01155550100"}`)
	var state PairingState
	if _ = json.Unmarshal(data, &state); resp.StatusCode != http.StatusOK || state.Status != "error" || state.Reason != pairPhoneInvalid {
		t.Errorf("a number WhatsApp will not pair by: %d %s", resp.StatusCode, data)
	}
	resp, data = contractCall(t, server, http.MethodPost, "/sessions", "", `{"organization_id": "acme", "delivery": "pull", "phone_number": "01155550100"}`)
	if resp.StatusCode != http.StatusInternalServerError || !strings.HasPrefix(string(data), "pair phone: ") {
		t.Errorf("the same by contract 1: %d %q, want v0.3.0's 500", resp.StatusCode, data)
	}
	if got := phoneReason(&whatsmeow.IQError{Code: 400}); got != pairRejected {
		t.Errorf("WhatsApp refusing a number it could be is %s, want rejected", got)
	}
}

// A pairing's connected names the device it linked, as device and, for contract 1,
// device_jid; a reconnect's names none. A logout from the phone says it was
// unlinked, with WhatsApp's code when the logout came as one. Catches a consumer
// left to tell a new device from a reconnect, and a logout from the phone from a
// pairing again, by which fields happen to be there.
func TestAPairingsConnectedNamesItsDeviceAndAnUnlinkSaysSo(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	number := "5491155550100"
	_, data := contractCall(t, server, http.MethodPost, "/sessions", "2", `{"owner": "acme", "delivery": "pull"}`)
	pairNow(t, m, data, number)
	session := m.Get(sessionKey{owner: "acme", address: number})
	if session == nil {
		t.Fatal("the pairing did not complete")
	}
	m.postLinkState(session, "connected") // what a reconnect says
	m.handleEvent(session, &events.LoggedOut{OnConnect: true, Reason: events.ConnectFailureLoggedOut})

	var extras []map[string]any
	for _, item := range readStream(t, m.stream, session.key().String(), "", 0) {
		var word SessionEvent
		if err := json.Unmarshal(item.Body, &word); err == nil && item.Type == itemEvent {
			extras = append(extras, word.Extra)
		}
	}
	device := types.JID{User: number, Device: 3, Server: types.DefaultUserServer}.String()
	if len(extras) != 3 {
		t.Fatalf("the stream holds %d word(s), want connected, connected, logged_out", len(extras))
	}
	if extras[0]["device"] != device || extras[0]["device_jid"] != device {
		t.Errorf("the pairing's connected says %v, want device and device_jid %s", extras[0], device)
	}
	if len(extras[1]) != 0 {
		t.Errorf("a reconnect's connected says %v, want nothing", extras[1])
	}
	if extras[2]["cause"] != "unlinked" || extras[2]["reason"] != float64(events.ConnectFailureLoggedOut) {
		t.Errorf("the logout says %v, want cause unlinked and reason 401", extras[2])
	}

	// a logout by a stream error carries no code of WhatsApp's
	m2, session2, _ := intakeHarness(t)
	m2.handleEvent(session2, &events.LoggedOut{})
	items := readStream(t, m2.stream, session2.key().String(), "", 0)
	var word SessionEvent
	if len(items) != 1 || json.Unmarshal(items[0].Body, &word) != nil || word.Event != "logged_out" ||
		!reflect.DeepEqual(word.Extra, map[string]any{"cause": "unlinked"}) {
		t.Errorf("a logout by a stream error: %+v", items)
	}
}
