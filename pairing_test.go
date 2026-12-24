package main

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// sealedPairing is owner's pairing of sealedNumber as device n on a running bridge,
// up to WhatsApp's word that it paired, which is the test's to give: its device in
// the session store, sealed as the bridge seals.
func sealedPairing(t *testing.T, m *Manager, owner string, n uint16, rule *filterRule) *Session {
	t.Helper()
	device := m.store.NewDevice(owner)
	pairedAs(device, n)
	if err := device.Save(context.Background()); err != nil {
		t.Fatalf("Save: %v", err)
	}
	session := &Session{
		Client:         newClient(device, waLog.Noop),
		OrganizationID: owner,
		Delivery:       deliveryPull,
		receiver:       m.stream,
		firstRule:      rule,
	}
	session.Pending = &PendingSession{ID: "p", Session: session, createdAt: time.Now(), status: "pending"}
	return session
}

// A pairing the store will not take fails, and says so: nobody hears connected, and
// the session its owner had goes on as it was, its mapping, its rule and its device
// with it, now and after a restart. Once the store takes it, a pairing replaces that
// one. Catches the old session's mapping dropped before the new one's was written,
// and the failure only logged: the consumer heard connected, and the next start had
// neither session.
func TestAPairingTheStoreRefusesLeavesTheSessionItsOwnerHad(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "bridge.db")
	sealer := &fileSealer{path: writeKey(t, dir, "a")}
	keys := pairedSealed(t, path, sealer, "org")
	m, _ := startedBridge(t, path, sealer, time.Hour)
	m.ackedRetry = []time.Duration{time.Millisecond}
	key := sessionKey{owner: "org", address: sealedNumber}
	old := m.Get(key)
	if err := m.store.SaveFilter(ctx, key.String(), ruleOf(t, `{"revision": "r1", "mode": "none"}`), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_sessions
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}

	refused := sealedPairing(t, m, "org", 2, ruleOf(t, `{"revision": "r2", "mode": "all"}`))
	m.handleEvent(refused, &events.PairSuccess{ID: *refused.Client.Store.ID})
	m.handleEvent(refused, &events.Connected{}) // its device's own connection comes all the same
	if state := refused.Pending.state(); state.Status != "error" || state.Reason != pairRejected || state.Error == "" {
		t.Errorf("a pairing the store refused is %+v", state)
	}
	if m.Get(key) != old || old.retired.Load() {
		t.Error("a pairing that was not saved took the session's place")
	}
	if got := wordsOf(t, m.stream, key.String()); len(got) != 0 {
		t.Errorf("the consumer heard %v of a pairing that was not saved", got)
	}
	if got := storedRevision(t, m.store, key.String()); got != "r1" {
		t.Errorf("the session's rule is %q, want r1", got)
	}

	again, dials := startedBridge(t, path, sealer, time.Hour)
	if held := again.Get(key); held == nil || held.DeviceJID != old.DeviceJID || dials.Load() != 1 {
		t.Fatalf("a restart holds %+v, want the session of before", held)
	} else if !reflect.DeepEqual(keysOf(held.Client.Store), keys) {
		t.Error("the session came back with other keys")
	}

	if _, err := m.store.DB.Exec(`drop trigger refuse`); err != nil {
		t.Fatal(err)
	}
	taken := sealedPairing(t, m, "org", 3, nil)
	m.handleEvent(taken, &events.PairSuccess{ID: *taken.Client.Store.ID})
	if m.Get(key) != taken || taken.Pending.state().Status != "paired" {
		t.Error("the store takes pairings again and this one did not replace the session")
	}
	if mapped := rows(t, m, "bridge_sessions"); len(mapped) != 1 || mapped[0][0] != taken.DeviceJID {
		t.Errorf("the mappings are %v, want the new pairing's alone", mapped)
	}
}

// A store that refuses a pairing for a moment is asked again. Nothing is said while
// it does; connected is said once, when the session is saved, and a message that came
// meanwhile waits for it and is the session's. Catches connected said of a session the
// next start would not find, and the message dropped as heard by one still pairing.
func TestAPairingIsConnectedOnceItIsSaved(t *testing.T) {
	m, held := pullHarness(t)
	m.ackedRetry = []time.Duration{200 * time.Millisecond, 200 * time.Millisecond, 200 * time.Millisecond}
	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_sessions
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	device := linkedDevice(t, m.store, held.Address, 2)
	id := *device.ID
	session := &Session{Client: newClient(device, waLog.Noop), OrganizationID: "acme", Delivery: deliveryPull, receiver: m.stream}
	key := sessionKey{owner: "acme", address: held.Address}.String()

	paired, heard := make(chan struct{}), make(chan bool)
	go func() {
		defer close(paired)
		m.handleEvent(session, &events.PairSuccess{ID: id})
	}()
	time.Sleep(50 * time.Millisecond)
	go func() { heard <- m.handleEvent(session, textFrom("M1", "hola")) }()
	time.Sleep(50 * time.Millisecond)
	if got := wordsOf(t, m.stream, key); len(got) != 0 {
		t.Errorf("the consumer heard %v of a pairing the store does not hold", got)
	}
	if _, err := m.store.DB.Exec(`drop trigger refuse`); err != nil {
		t.Fatal(err)
	}
	<-paired
	if !<-heard {
		t.Error("the message heard while the pairing was being saved was not handled")
	}
	m.completePairing(session, id) // the connection after it asks the same
	if got := wordsOf(t, m.stream, key); !reflect.DeepEqual(got, []string{"connected/acme", "batch"}) {
		t.Errorf("the stream holds %v, want connected once and the message heard while pairing", got)
	}
	if mapping, err := m.store.GetMapping(context.Background(), id.String()); err != nil || mapping == nil {
		t.Errorf("connected was said of a session the store does not hold (%v)", err)
	}
}
