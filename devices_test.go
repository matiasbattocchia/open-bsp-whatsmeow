package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const sealedNumber = "5491155550100"

// TEST_POSTGRES_URL names a Postgres server the store-backed sealing tests run on
// as well as SQLite, a database of their own made on it for each store and
// dropped after, e.g. postgres://postgres:postgres@localhost:55432/postgres.
// Unset, their Postgres runs are skipped.
const testPostgresEnv = "TEST_POSTGRES_URL"

// eachEngine runs test on each engine a store runs on: SQLite, then Postgres
// where TEST_POSTGRES_URL names a server. newStore answers a fresh store's
// location, for openStore, as often as the test asks for one.
func eachEngine(t *testing.T, test func(t *testing.T, newStore func() string)) {
	t.Run("sqlite", func(t *testing.T) {
		test(t, func() string { return filepath.Join(t.TempDir(), "bridge.db") })
	})
	t.Run("postgres", func(t *testing.T) {
		server := os.Getenv(testPostgresEnv)
		if server == "" {
			t.Skip(testPostgresEnv + " is unset")
		}
		test(t, func() string { return freshDatabase(t, server) })
	})
}

// freshDatabase makes a database on the Postgres server at server for one store,
// dropped once the test ends, and answers its URL.
func freshDatabase(t *testing.T, server string) string {
	t.Helper()
	admin, err := sql.Open("pgx", server)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	name := "bridge_test_" + hex.EncodeToString(suffix)
	if _, err := admin.Exec("create database " + name); err != nil {
		t.Fatalf("create database on %s: %v", testPostgresEnv, err)
	}
	// registered after the admin's close and before any store's, so it runs once
	// every store on it is closed, and before the admin goes
	t.Cleanup(func() {
		if _, err := admin.Exec("drop database if exists " + name + " with (force)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})
	u, err := url.Parse(server)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

// startedBridge is a bridge on the store at path, sealing with sealer, started as
// a process starts: what it dials is counted, never sent to WhatsApp.
func startedBridge(t *testing.T, path string, sealer Sealer, retry time.Duration) (*Manager, *atomic.Int32) {
	t.Helper()
	st := openStore(t, path)
	st.UseSealer(sealer)
	m := NewManager(st, NewOpenBSP(&Config{BridgeToken: "t"}), waLog.Noop)
	t.Cleanup(m.outbox.Close)
	var dials atomic.Int32
	m.connect = func(*Session) error { dials.Add(1); return nil }
	m.keysRetry = retry
	m.jitter = func() time.Duration { return 0 } // dialled as Start runs, to be counted
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return m, &dials
}

// pairedSealed is owner's pairing of sealedNumber as device n under sealer, as
// whatsmeow saves it at pairing, with Signal rows of its own and its mapping: the
// store a bridge leaves behind. It answers the device's keys.
func pairedSealed(t *testing.T, path string, sealer Sealer, owner string) sealedKeys {
	t.Helper()
	ctx := context.Background()
	st := openStore(t, path)
	defer st.DB.Close()
	st.UseSealer(sealer)
	device := st.NewDevice(owner)
	pairedAs(device, 1)
	if err := device.Save(ctx); err != nil {
		t.Fatalf("Save: %v", err)
	}
	withSignalRows(t, device)
	if err := st.SaveMapping(ctx, SessionMapping{DeviceJID: device.ID.String(), OrganizationID: owner,
		Address: sealedNumber, Delivery: deliveryPull}); err != nil {
		t.Fatalf("SaveMapping: %v", err)
	}
	return keysOf(device)
}

// pairedAs gives device what a pairing gives it before whatsmeow saves it.
func pairedAs(device *store.Device, n uint16) {
	id := types.JID{User: sealedNumber, Device: n, Server: types.DefaultUserServer}
	device.ID = &id
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{0x01}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
}

// withSignalRows gives the device what its first hours on WhatsApp do: a
// contact's identity, a session with them, a pre-key.
func withSignalRows(t *testing.T, device *store.Device) {
	t.Helper()
	ctx := context.Background()
	if err := device.Identities.PutIdentity(ctx, "5491199990000.0:1", [32]byte{7}); err != nil {
		t.Fatalf("PutIdentity: %v", err)
	}
	if err := device.Sessions.PutSession(ctx, "5491199990000.0:1", []byte("a signal session")); err != nil {
		t.Fatalf("PutSession: %v", err)
	}
	if _, err := device.PreKeys.GenOnePreKey(ctx); err != nil {
		t.Fatalf("GenOnePreKey: %v", err)
	}
}

// rows is every row of table, each column as the driver gave it, in a stable order.
func rows(t *testing.T, m *Manager, table string) [][]any {
	t.Helper()
	result, err := m.store.DB.Query(`select * from ` + table + ` order by 1, 2`)
	if err != nil {
		t.Fatalf("read %s: %v", table, err)
	}
	defer result.Close()
	columns, _ := result.Columns()
	var all [][]any
	for result.Next() {
		row := make([]any, len(columns))
		targets := make([]any, len(columns))
		for i := range row {
			targets[i] = &row[i]
		}
		if err := result.Scan(targets...); err != nil {
			t.Fatalf("scan %s: %v", table, err)
		}
		all = append(all, row)
	}
	return all
}

// deviceState is everything the store keeps for a device: its row, the Signal
// rows hanging off it, its sealed copy and its mapping.
func deviceState(t *testing.T, m *Manager) map[string][][]any {
	t.Helper()
	state := map[string][][]any{}
	for _, table := range []string{"whatsmeow_device", "whatsmeow_identity_keys", "whatsmeow_sessions",
		"whatsmeow_pre_keys", "bridge_sealed_keys", "bridge_sessions"} {
		state[table] = rows(t, m, table)
	}
	return state
}

// stateAt is deviceState of the store at path, read with no bridge running.
func stateAt(t *testing.T, path string) map[string][][]any {
	t.Helper()
	st := openStore(t, path)
	defer st.DB.Close()
	return deviceState(t, &Manager{store: st})
}

// The trap. A session whose keys do not open, dialled with the placeholders its
// row holds, would be logged out by WhatsApp, and whatsmeow would then delete its
// device and every Signal row with it, and the bridge forget its mapping: the
// session gone for a key file that was only missing. So whatever keeps the keys
// shut (another key, the file gone, the KMS refusing, no sealer at all) the
// session is held locked: never dialled, its consumer told once, its calls
// answered 503 keys_unavailable, and the logout whatsmeow would hand over, its
// save and its delete change nothing. Every row is byte for byte what it was.
// Its rule and its window, which need no keys, are written all the same.
func TestASessionWhoseKeysDoNotOpenIsLockedAndKeptIntact(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) { testLockedAndKeptIntact(t, newStore) })
}

func testLockedAndKeptIntact(t *testing.T, newStore func() string) {
	for _, tc := range []struct {
		name string
		// the sealer the session was paired under, and the one the bridge starts with
		paired, started func(dir string, kms *fakeKMS) Sealer
	}{
		{"under another key",
			func(dir string, _ *fakeKMS) Sealer { return &fileSealer{path: filepath.Join(dir, "a")} },
			func(dir string, _ *fakeKMS) Sealer { return &fileSealer{path: filepath.Join(dir, "b")} }},
		{"with the key file missing",
			func(dir string, _ *fakeKMS) Sealer { return &fileSealer{path: filepath.Join(dir, "a")} },
			func(dir string, _ *fakeKMS) Sealer { return &fileSealer{path: filepath.Join(dir, "gone")} }},
		{"with the KMS refusing",
			func(_ string, kms *fakeKMS) Sealer { return fakeKMSSealer(kms) },
			func(_ string, kms *fakeKMS) Sealer { kms.refuse.Store(true); return fakeKMSSealer(kms) }},
		{"with the sealer removed",
			func(dir string, _ *fakeKMS) Sealer { return &fileSealer{path: filepath.Join(dir, "a")} },
			func(string, *fakeKMS) Sealer { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			writeKey(t, dir, "a")
			writeKey(t, dir, "b")
			kms := newFakeKMS()
			path := newStore()
			pairedSealed(t, path, tc.paired(dir, kms), "org")
			before := stateAt(t, path)

			m, dials := startedBridge(t, path, tc.started(dir, kms), time.Hour)
			key := sessionKey{owner: "org", address: sealedNumber}
			session := m.Get(key)
			if session == nil {
				t.Fatal("the locked session is not held")
			}
			if !session.locked.Load() || session.status().State != "locked" {
				t.Fatalf("the session is not locked: %+v", session.status())
			}

			// a try that fails again tells nobody again
			if err := m.unlockKeys(ctx, session); err == nil {
				t.Fatal("the keys opened")
			}
			// what whatsmeow does on a logout: the event, then the device's delete
			m.handleEvent(session, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
			if err := session.Client.Store.Delete(ctx); err == nil {
				t.Error("the locked device was deleted")
			}
			if err := session.Client.Store.Save(ctx); err == nil {
				t.Error("the locked device was saved")
			}
			if err := m.Logout(ctx, session); err == nil {
				t.Error("the locked session was logged out")
			}
			if err := m.connectSession(session); err == nil {
				t.Error("the locked session was dialled")
			}

			server := httptest.NewServer(NewServer(&Config{BridgeToken: "t"}, m, waLog.Noop).routes())
			defer server.Close()
			send := `{"type": "message", "record": {"organization_address": "` + sealedNumber + `",
				"conversation_address": "5491199990000", "content": {"type": "text", "text": "hola"}}}`
			if resp, data := contractCall(t, server, http.MethodPost, "/dispatch", "2", send); resp.StatusCode != http.StatusServiceUnavailable ||
				!bytes.Contains(data, []byte(`"code":"keys_unavailable"`)) {
				t.Errorf("a send: %d %s", resp.StatusCode, data)
			}
			if resp, _ := contractCall(t, server, http.MethodPost, "/dispatch", "", send); resp.StatusCode != http.StatusServiceUnavailable {
				t.Errorf("a contract 1 send: %d, want 503, which OpenBSP retries", resp.StatusCode)
			}
			if resp, data := contractCall(t, server, http.MethodDelete, "/sessions/"+key.String(), "", ""); resp.StatusCode != http.StatusServiceUnavailable {
				t.Errorf("a logout: %d %s", resp.StatusCode, data)
			}
			// every other call of the session's, contract 2's own routes among them
			for _, call := range []struct{ method, path, body string }{
				{http.MethodPost, "/sessions/" + key.String() + "/dispatch", send},
				{http.MethodGet, "/sessions/" + key.String() + "/people/5491199990000", ""},
				{http.MethodGet, "/sessions/" + key.String() + "/people/5491199990000/picture", ""},
				{http.MethodGet, "/sessions/" + key.String() + "/chats/120363000000000001@g.us/members", ""},
				{http.MethodGet, "/sessions/" + key.String() + "/contacts", ""},
			} {
				if resp, data := contractCall(t, server, call.method, call.path, "", call.body); resp.StatusCode != http.StatusServiceUnavailable ||
					!bytes.Contains(data, []byte(`"code":"keys_unavailable"`)) {
					t.Errorf("%s %s: %d %s", call.method, call.path, resp.StatusCode, data)
				}
			}
			resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+key.String(), "", "")
			var status SessionStatus
			if _ = json.Unmarshal(data, &status); resp.StatusCode != http.StatusOK || status.State != "locked" || status.Connected {
				t.Errorf("the session: %d %s", resp.StatusCode, data)
			}
			resp, data = contractCall(t, server, http.MethodPost, "/sessions/"+key.String()+"/pull", "", `{"wait": 0}`)
			if resp.StatusCode != http.StatusOK || !bytes.Contains(data, []byte(`keys_unavailable`)) {
				t.Errorf("its stream, where its consumer hears why: %d %s", resp.StatusCode, data)
			}

			if got := wordsOf(t, m.stream, key.String()); !reflect.DeepEqual(got, []string{"disconnected/org/keys_unavailable"}) {
				t.Errorf("the consumer heard %v, want disconnected with cause keys_unavailable, once", got)
			}
			if n := dials.Load(); n != 0 {
				t.Errorf("the locked session was dialled %d time(s)", n)
			}
			if after := deviceState(t, m); !reflect.DeepEqual(after, before) {
				t.Errorf("the store changed:\nbefore %v\nafter  %v", before, after)
			}
			if len(before["whatsmeow_device"]) != 1 || len(before["whatsmeow_sessions"]) != 1 ||
				len(before["bridge_sealed_keys"]) != 1 || len(before["bridge_sessions"]) != 1 {
				t.Errorf("the store is not what the pairing left: %v", before)
			}

			// what needs no keys works: its consumer writes its rule and its window
			// at its own start, whatever the session's state
			for _, call := range []struct{ method, path, body string }{
				{http.MethodPut, "/sessions/" + key.String() + "/filter", `{"revision": "r1", "mode": "all"}`},
				{http.MethodGet, "/sessions/" + key.String() + "/filter", ""},
				{http.MethodPatch, "/sessions/" + key.String(), `{"window_hours": 24}`},
			} {
				if resp, data := contractCall(t, server, call.method, call.path, "", call.body); resp.StatusCode != http.StatusOK {
					t.Errorf("%s %s: %d %s", call.method, call.path, resp.StatusCode, data)
				}
			}
			if got := storedRevision(t, m.store, key.String()); got != "r1" || session.window() != 24*time.Hour {
				t.Errorf("the locked session keeps rule %q and window %s", got, session.window())
			}
		})
	}
}

// A locked session is tried again on the retry's clock: once the key file is
// back, its keys open, and only then is it dialled, holding the keys it was
// paired with.
func TestALockedSessionIsDialledOnceItsKeysOpen(t *testing.T) {
	eachEngine(t, testDialledOnceItsKeysOpen)
}

func testDialledOnceItsKeysOpen(t *testing.T, newStore func() string) {
	dir := t.TempDir()
	keyFile := writeKey(t, dir, "a")
	path := newStore()
	paired := pairedSealed(t, path, &fileSealer{path: keyFile}, "org")
	if err := os.Rename(keyFile, keyFile+".away"); err != nil {
		t.Fatal(err)
	}

	m, dials := startedBridge(t, path, &fileSealer{path: keyFile}, 10*time.Millisecond)
	session := m.Get(sessionKey{owner: "org", address: sealedNumber})
	time.Sleep(50 * time.Millisecond)
	if !session.locked.Load() || dials.Load() != 0 {
		t.Fatal("the session opened with its key file away")
	}
	if err := os.Rename(keyFile+".away", keyFile); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); dials.Load() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the session was never dialled once its key came back")
		}
	}
	if session.locked.Load() || !reflect.DeepEqual(keysOf(session.Client.Store), paired) {
		t.Error("the session was dialled without the keys it was paired with")
	}
	if dials.Load() != 1 {
		t.Errorf("dialled %d times", dials.Load())
	}
}

// An owner who pairs a locked session's number again replaces it, as any pairing
// again does. Its device cannot be logged out of WhatsApp without its keys, so it
// is forgotten here: its row, its Signal rows and its sealed copy go with its
// mapping, and the store holds the new pairing alone. Catches the row the locked
// device's container refuses to delete, left with no mapping to name it and
// skipped at every start from then on.
func TestAPairingAgainForgetsTheLockedDeviceItReplaces(t *testing.T) {
	eachEngine(t, testPairingAgainForgetsLocked)
}

func testPairingAgainForgetsLocked(t *testing.T, newStore func() string) {
	dir := t.TempDir()
	path := newStore()
	pairedSealed(t, path, &fileSealer{path: writeKey(t, dir, "a")}, "org")
	m, _ := startedBridge(t, path, &fileSealer{path: writeKey(t, dir, "b")}, time.Hour)
	key := sessionKey{owner: "org", address: sealedNumber}
	old := m.Get(key)
	if old == nil || !old.locked.Load() {
		t.Fatal("the session is not locked")
	}
	m.dial = func(_ context.Context, pending *PendingSession, _ string) (*PairingState, error) {
		pending.mu.Lock()
		pending.qrCode = "2@made-up"
		pending.mu.Unlock()
		return pending.state(), nil
	}
	server := httptest.NewServer(NewServer(&Config{BridgeToken: "t"}, m, waLog.Noop).routes())
	defer server.Close()

	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2", `{"owner": "org", "delivery": "pull"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pairing: %d %s", resp.StatusCode, data)
	}
	pairNow(t, m, data, sealedNumber)
	session := m.Get(key)
	if session == nil || session == old || session.locked.Load() {
		t.Fatalf("the pairing did not replace the locked session: %+v", session)
	}

	state := deviceState(t, m)
	for table, held := range state {
		if table != "bridge_sessions" && len(held) != 0 {
			t.Errorf("the replaced locked device left %d row(s) in %s", len(held), table)
		}
	}
	if mappings := state["bridge_sessions"]; len(mappings) != 1 || mappings[0][0] != session.DeviceJID {
		t.Errorf("the mappings are %v, want the new pairing's alone", mappings)
	}
}

// A start dials each session it resumes after a wait of its own, drawn for each,
// and answers before any of them: never every session at the same instant. The
// draw stays under START_JITTER and varies. Catches a restart that dials
// WhatsApp for every session of its store at once.
func TestAStartDialsEachSessionAfterItsOwnJitter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	clearStore(t, path)
	st := openStore(t, path)
	other := linkedDevice(t, st, "5491166660200", 1)
	if err := st.SaveMapping(context.Background(), SessionMapping{DeviceJID: other.ID.String(),
		OrganizationID: "org", Address: "5491166660200", Delivery: deliveryPull}); err != nil {
		t.Fatal(err)
	}
	m := NewManager(st, NewOpenBSP(&Config{BridgeToken: "t"}), waLog.Noop)
	t.Cleanup(m.outbox.Close)
	var dials, draws atomic.Int32
	m.connect = func(*Session) error { dials.Add(1); return nil }
	m.jitter = func() time.Duration { return time.Duration(draws.Add(1)) * 20 * time.Millisecond }
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if n := dials.Load(); n != 0 {
		t.Fatalf("%d session(s) dialled as the start ran, before any jitter", n)
	}
	if n := draws.Load(); n != 2 {
		t.Errorf("%d wait(s) drawn for 2 sessions", n)
	}
	for deadline := time.Now().Add(5 * time.Second); dials.Load() < 2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of 2 sessions dialled once their waits passed", dials.Load())
		}
	}

	seen := map[time.Duration]bool{}
	for range 50 {
		wait := (&Manager{}).startJitter()
		if wait < 0 || wait >= START_JITTER {
			t.Fatalf("a wait of %s, want under %s", wait, START_JITTER)
		}
		seen[wait] = true
	}
	if len(seen) < 2 {
		t.Error("every session drew the same wait")
	}
}

// Pairing under a sealer: whatsmeow's save is the only time the keys are
// written. The sealed copy goes first, then a row of placeholders, so the keys
// never reach whatsmeow_device; and the device in hand gets its stores, which
// sqlstore gives only the copy it wrote, or the pairing's next step (storing the
// main device's identity) runs on none. A restart opens the keys it was paired
// with.
func TestAPairingSealsItsKeysAndStartsAgainWithThem(t *testing.T) {
	eachEngine(t, testPairingSealsItsKeys)
}

func testPairingSealsItsKeys(t *testing.T, newStore func() string) {
	dir := t.TempDir()
	sealer := &fileSealer{path: writeKey(t, dir, "a")}
	path := newStore()
	paired := pairedSealed(t, path, sealer, "org") // stores a Signal identity and session after Save

	m, dials := startedBridge(t, path, sealer, time.Hour)
	device := rows(t, m, "whatsmeow_device")[0]
	result, err := m.store.DB.Query(`select * from whatsmeow_device`)
	if err != nil {
		t.Fatal(err)
	}
	columns, _ := result.Columns()
	result.Close()
	for i, column := range columns {
		switch column {
		case "noise_key", "identity_key", "signed_pre_key", "adv_key":
			if !bytes.Equal(device[i].([]byte), make([]byte, 32)) {
				t.Errorf("%s is in the clear", column)
			}
		}
	}
	session := m.Get(sessionKey{owner: "org", address: sealedNumber})
	if session == nil || session.locked.Load() || dials.Load() != 1 {
		t.Fatalf("the sealed session did not start: %v", session)
	}
	if !reflect.DeepEqual(keysOf(session.Client.Store), paired) {
		t.Error("the session started with other keys than it was paired with")
	}
	if err := session.Client.Store.Save(context.Background()); err != nil {
		t.Errorf("a later save of the opened device: %v", err)
	}
}

// A save that fails never leaves a row whose keys are gone. The seal failing
// (its key file missing) writes no row at all, in the clear or of placeholders,
// so the pairing fails and nothing is lost. The row's write failing after the
// sealed copy leaves no row, and the device in hand keeps its keys, so a save
// that goes through after writes them.
func TestAFailedSaveLeavesNoRowWithoutItsKeys(t *testing.T) {
	eachEngine(t, testFailedSave)
}

func testFailedSave(t *testing.T, newStore func() string) {
	ctx := context.Background()
	dir := t.TempDir()
	st := openStore(t, newStore())
	m := &Manager{store: st}
	count := func(table string) int {
		var n int
		if err := st.DB.QueryRow(`select count(*) from ` + table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	t.Run("the seal fails", func(t *testing.T) {
		st.UseSealer(&fileSealer{path: filepath.Join(dir, "missing")})
		device := st.NewDevice("org")
		pairedAs(device, 1)
		if err := device.Save(ctx); err == nil {
			t.Fatal("saved with no key to seal under")
		}
		if count("whatsmeow_device") != 0 || count("bridge_sealed_keys") != 0 {
			t.Errorf("a row was written: %v", deviceState(t, m))
		}
	})

	t.Run("the row's write fails", func(t *testing.T) {
		st.UseSealer(&fileSealer{path: writeKey(t, dir, "a")})
		device := st.NewDevice("org")
		pairedAs(device, 2)
		keys := keysOf(device)
		device.Account.AccountSignature = make([]byte, 10) // the row's CHECK refuses it
		if err := device.Save(ctx); err == nil {
			t.Fatal("the row was written")
		}
		if count("whatsmeow_device") != 0 {
			t.Error("a row was left behind")
		}
		if holdsPlaceholders(device) || !reflect.DeepEqual(keysOf(device), keys) {
			t.Fatal("the device in hand lost its keys")
		}
		device.Account.AccountSignature = make([]byte, 64)
		if err := device.Save(ctx); err != nil {
			t.Fatalf("a save after: %v", err)
		}
		reloaded, err := st.Container.GetDevice(ctx, *device.ID)
		if err != nil || !holdsPlaceholders(reloaded) {
			t.Fatalf("the row holds keys: %v", err)
		}
		if err := st.keys.restore(ctx, reloaded, "org"); err != nil || !reflect.DeepEqual(keysOf(reloaded), keys) {
			t.Errorf("the sealed copy does not hold the device's keys: %v", err)
		}
	})
}

// A store a bridge kept in the clear is sealed on its first start under a
// sealer: the row's keys zeroed, the copy sealed, the session dialled with its
// keys. `bridge unseal` gives them back byte for byte, so the sealer can be
// removed; under a key that does not open them it refuses and changes nothing.
// What is left starts as v0.3.0's store did.
func TestSealingOnStartThenUnsealGivesTheKeysBack(t *testing.T) {
	eachEngine(t, testSealingOnStartThenUnseal)
}

func testSealingOnStartThenUnseal(t *testing.T, newStore func() string) {
	ctx := context.Background()
	dir := t.TempDir()
	sealer := &fileSealer{path: writeKey(t, dir, "a")}
	path := newStore()
	clear := clearStore(t, path)

	m, dials := startedBridge(t, path, sealer, time.Hour)
	sealedState := deviceState(t, m)
	if reflect.DeepEqual(sealedState["whatsmeow_device"], clear["whatsmeow_device"]) || len(sealedState["bridge_sealed_keys"]) != 1 {
		t.Fatalf("the start sealed nothing: %v", sealedState)
	}
	session := m.Get(sessionKey{owner: "org", address: sealedNumber})
	if session == nil || session.locked.Load() || dials.Load() != 1 {
		t.Fatal("the session sealed on start was not dialled")
	}
	m.store.DB.Close()

	wrong := openStore(t, path)
	wrong.UseSealer(&fileSealer{path: writeKey(t, dir, "b")})
	if n, err := unsealStore(ctx, wrong); err == nil || n != 0 {
		t.Errorf("unsealed %d under another key: %v", n, err)
	}
	if got := deviceState(t, &Manager{store: wrong}); !reflect.DeepEqual(got, sealedState) {
		t.Error("an unseal that failed changed the store")
	}
	wrong.DB.Close()

	st := openStore(t, path)
	st.UseSealer(sealer)
	if n, err := unsealStore(ctx, st); err != nil || n != 1 {
		t.Fatalf("unsealed %d: %v", n, err)
	}
	if got := deviceState(t, &Manager{store: st}); !reflect.DeepEqual(got, clear) {
		t.Errorf("unsealed, the store is not what it was:\nbefore %v\nafter  %v", clear, got)
	}
	st.DB.Close()

	m, dials = startedBridge(t, path, nil, time.Hour)
	if session := m.Get(sessionKey{owner: "org", address: sealedNumber}); session == nil || session.locked.Load() || dials.Load() != 1 {
		t.Error("the unsealed store does not start with no sealer")
	}
}

// clearStore is a store v0.3.0 left: a device paired with its keys in its row,
// its Signal rows, its mapping. It answers the store's rows.
func clearStore(t *testing.T, path string) map[string][][]any {
	t.Helper()
	st := openStore(t, path)
	defer st.DB.Close()
	device := linkedDevice(t, st, sealedNumber, 1)
	withSignalRows(t, device)
	if err := st.SaveMapping(context.Background(), SessionMapping{DeviceJID: device.ID.String(),
		OrganizationID: "org", Address: sealedNumber, Delivery: deliveryPull}); err != nil {
		t.Fatalf("SaveMapping: %v", err)
	}
	return deviceState(t, &Manager{store: st})
}

// With no sealer, a v0.3.0 store is what it was: the start writes nothing and
// dials every session, saving its device again changes nothing, and a pairing's
// device writes its keys in the clear, as whatsmeow does alone, and leaves nothing
// when it is deleted.
func TestWithNoSealerAStoreIsV030s(t *testing.T) {
	eachEngine(t, testNoSealer)
}

func testNoSealer(t *testing.T, newStore func() string) {
	path := newStore()
	clear := clearStore(t, path)

	m, dials := startedBridge(t, path, nil, time.Hour)
	if got := deviceState(t, m); !reflect.DeepEqual(got, clear) {
		t.Errorf("the start changed the store:\nbefore %v\nafter  %v", clear, got)
	}
	session := m.Get(sessionKey{owner: "org", address: sealedNumber})
	if session == nil || session.locked.Load() || dials.Load() != 1 {
		t.Fatal("the session was not dialled")
	}
	ctx := context.Background()
	if err := session.Client.Store.Save(ctx); err != nil {
		t.Errorf("Save: %v", err)
	}
	if got := deviceState(t, m); !reflect.DeepEqual(got, clear) {
		t.Errorf("saving the device again changed the store:\nbefore %v\nafter  %v", clear, got)
	}

	device := m.store.NewDevice("org")
	pairedAs(device, 2)
	if err := device.Save(ctx); err != nil {
		t.Fatalf("a pairing's save: %v", err)
	}
	withSignalRows(t, device)
	kept, err := m.store.Container.GetDevice(ctx, *device.ID)
	if err != nil || kept == nil || !reflect.DeepEqual(keysOf(kept), keysOf(device)) {
		t.Errorf("a pairing's row does not hold its keys (%v)", err)
	}
	if err := device.Delete(ctx); err != nil {
		t.Errorf("Delete: %v", err)
	}
	if got := deviceState(t, m); !reflect.DeepEqual(got, clear) {
		t.Errorf("a pairing's device deleted left something:\nbefore %v\nafter  %v", clear, got)
	}
}
