package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func TestIsSQLite(t *testing.T) {
	sqlite := []string{"file:bridge.db", "sqlite:bridge.db", "sqlite3:/data/bridge.db"}
	for _, dsn := range sqlite {
		if !isSQLite(dsn) {
			t.Errorf("isSQLite(%q) = false, want true", dsn)
		}
	}
	postgres := []string{
		"postgres://postgres:postgres@db:5432/postgres",
		"postgresql://user@host/db",
	}
	for _, dsn := range postgres {
		if isSQLite(dsn) {
			t.Errorf("isSQLite(%q) = true, want false", dsn)
		}
	}
}

// The SQLite tier end to end: whatsmeow's own migrations run (Upgrade), and the
// bridge's mapping table round-trips. The mapping queries use `$1` placeholders
// written for pgx — SQLite reads those as NAMED parameters and numbers them in
// order of first appearance, so positional binding still lines up. That is the
// one thing in this file worth proving rather than reasoning about.
func TestSQLiteStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "bridge.db")

	st, err := OpenStore(ctx, dsn, waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.DB.Close()
	if st.Container == nil {
		t.Fatal("OpenStore returned no whatsmeow container")
	}

	// whatsmeow's store is usable, not merely created.
	if _, err := st.Container.GetAllDevices(ctx); err != nil {
		t.Fatalf("GetAllDevices: %v", err)
	}

	m := SessionMapping{
		DeviceJID: "5491100000000.0:1@s.whatsapp.net", OrganizationID: "org", Address: "5491100000000",
		WebhookURL: "http://localhost:8794", Delivery: deliveryPull,
	}
	if err := st.SaveMapping(ctx, m); err != nil {
		t.Fatalf("SaveMapping: %v", err)
	}

	got, err := st.GetMapping(ctx, m.DeviceJID)
	if err != nil {
		t.Fatalf("GetMapping: %v", err)
	}
	if got == nil || *got != m {
		t.Fatalf("GetMapping = %+v, want %+v", got, m)
	}

	// The `on conflict do update` half of the upsert.
	m.Address = "5491199999999"
	if err := st.SaveMapping(ctx, m); err != nil {
		t.Fatalf("SaveMapping (update): %v", err)
	}
	if got, err = st.GetMapping(ctx, m.DeviceJID); err != nil || got == nil || got.Address != m.Address {
		t.Fatalf("GetMapping after update = %+v (err %v), want address %s", got, err, m.Address)
	}

	if err := st.ForgetAccount(ctx, m.DeviceJID, sessionKey{owner: m.OrganizationID, address: m.Address}); err != nil {
		t.Fatalf("ForgetAccount: %v", err)
	}
	if got, err = st.GetMapping(ctx, m.DeviceJID); err != nil {
		t.Fatalf("GetMapping after forget: %v", err)
	} else if got != nil {
		t.Fatalf("GetMapping after forget = %+v, want nil", got)
	}
}

// A logged-out session leaves nothing in the bridge's tables but the batches it
// still owes OpenBSP, and takes nothing of another account's — not even one whose
// number starts with its own. Of another owner's session of the same number it
// takes its own profiles read and nothing else: the polls, choices and votes are
// the number's, and a vote the other owner hears next still reads.
func TestForgetAccountDropsItsRowsAndNoOneElses(t *testing.T) {
	ctx := context.Background()
	st, err := OpenStore(ctx, "file:"+filepath.Join(t.TempDir(), "bridge.db"), waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.DB.Close()

	gone, kept, shared := "5491100000000", "54911000000001", "5491133333333"
	now := time.Now()
	for _, key := range []sessionKey{
		{owner: "org", address: gone}, {owner: "org", address: kept},
		{owner: "org", address: shared}, {owner: "other", address: shared},
	} {
		address := key.address
		if err := st.SaveMapping(ctx, SessionMapping{
			DeviceJID: address + ".0:1@s.whatsapp.net/" + key.owner, OrganizationID: key.owner, Address: address,
		}); err != nil {
			t.Fatalf("SaveMapping: %v", err)
		}
		if err := st.SaveProfileRead(ctx, key.String(), "5491122222222", now, "1", "internal://media/x"); err != nil {
			t.Fatalf("SaveProfileRead: %v", err)
		}
		if _, err := st.DB.ExecContext(ctx, `
			insert into bridge_outbox (address, webhook_url, payload, queued_at)
			values ($1, '', '{}', $2)`, key.String(), now.UnixMilli()); err != nil {
			t.Fatalf("queue a batch: %v", err)
		}
		if key.owner == "other" {
			continue // the number's own rows are the number's, kept once
		}
		poll := externalID(address, "5491122222222", address, "POLL")
		if err := st.SavePoll(ctx, poll, PollData{Question: "¿Sí?", Options: []string{"Sí", "No"}}); err != nil {
			t.Fatalf("SavePoll: %v", err)
		}
		if err := st.SaveVote(ctx, poll, "5491122222222", []string{"Sí"}, now); err != nil {
			t.Fatalf("SaveVote: %v", err)
		}
		interactive := externalID(address, "5491122222222", address, "MENU")
		if err := st.SaveInteractive(ctx, interactive, json.RawMessage(`{"body":"Elegí"}`)); err != nil {
			t.Fatalf("SaveInteractive: %v", err)
		}
	}

	for _, key := range []sessionKey{{owner: "org", address: gone}, {owner: "org", address: shared}} {
		if err := st.ForgetAccount(ctx, key.address+".0:1@s.whatsapp.net/"+key.owner, key); err != nil {
			t.Fatalf("ForgetAccount: %v", err)
		}
	}

	count := func(query, arg string) int {
		t.Helper()
		var n int
		if err := st.DB.QueryRowContext(ctx, query, arg).Scan(&n); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return n
	}
	for _, c := range []struct {
		table, query string
		// rows left for the forgotten account, for the other account, and for
		// the number another owner still holds
		gone, kept, shared int
	}{
		{"bridge_sessions", `select count(*) from bridge_sessions where address = $1`, 0, 1, 1},
		{"bridge_polls", `select count(*) from bridge_polls where external_id like 'wmw.' || $1 || '.%'`, 0, 1, 1},
		{"bridge_poll_votes", `select count(*) from bridge_poll_votes where poll_id like 'wmw.' || $1 || '.%'`, 0, 1, 1},
		{"bridge_interactive", `select count(*) from bridge_interactive where external_id like 'wmw.' || $1 || '.%'`, 0, 1, 1},
		{"bridge_profiles", `select count(*) from bridge_profiles where account like $1 || '@%'`, 0, 1, 1},
		{"bridge_outbox", `select count(*) from bridge_outbox where address like $1 || '@%'`, 1, 1, 2},
	} {
		if n := count(c.query, gone); n != c.gone {
			t.Errorf("%s: %d rows left for the forgotten account, want %d", c.table, n, c.gone)
		}
		if n := count(c.query, kept); n != c.kept {
			t.Errorf("%s: %d rows left for the other account, want %d", c.table, n, c.kept)
		}
		if n := count(c.query, shared); n != c.shared {
			t.Errorf("%s: %d rows left for the number another owner holds, want %d", c.table, n, c.shared)
		}
	}
}

// The lookup behind every message's sender_name/conversation_name: a real
// whatsmeow store, a real contact row, and the JID built from the canonical
// digits the webhook carries. Worth proving against the database rather than
// reasoning about, because a lookup that silently misses looks exactly like a
// contact nobody has named — the message still ships, just anonymous.
func TestContactNameReadsTheStore(t *testing.T) {
	ctx := context.Background()
	st, err := OpenStore(ctx, "file:"+filepath.Join(t.TempDir(), "bridge.db"), waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.DB.Close()

	device := st.Container.NewDevice()
	own := types.JID{User: "5491100000000", Device: 17, Server: types.DefaultUserServer}
	device.ID = &own
	// PutDevice writes the pairing blobs; a test device only needs them non-null
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             []byte{0x01},
		AccountSignature:    make([]byte, 64),
		AccountSignatureKey: make([]byte, 32),
		DeviceSignature:     make([]byte, 64),
	}
	if err := st.Container.PutDevice(ctx, device); err != nil {
		t.Fatalf("PutDevice: %v", err)
	}
	peer := types.NewJID("15613518605", types.DefaultUserServer)
	if err := device.Contacts.PutContactName(ctx, peer, "Gianvito Sobisch", ""); err != nil {
		t.Fatalf("PutContactName: %v", err)
	}

	session := &Session{Client: whatsmeow.NewClient(device, waLog.Noop), Address: own.User}
	if got, saved := contactName(session, peer.User, "gv"); got != "Gianvito Sobisch" || !saved {
		t.Errorf("contactName = %q/%v, want the address-book name, saved", got, saved)
	}
	// nobody by that number: the live pushname is all there is, and a total
	// miss must stay empty so the consumer falls back to the address
	if got, saved := contactName(session, "5490000000000", "sol tru"); got != "sol tru" || saved {
		t.Errorf("contactName(unknown) = %q/%v, want the live pushname, unsaved", got, saved)
	}
	if got, _ := contactName(session, "5490000000000", ""); got != "" {
		t.Errorf("contactName(unknown, no pushname) = %q, want empty", got)
	}
	// a nameless save asks the store for the wire's word — and the address book is
	// not that word, so a saved-only contact is saved under none
	if got := wireName(mustContact(t, session, peer)); got != "" {
		t.Errorf("wireName over an address-book-only entry = %q, want empty", got)
	}
}

func mustContact(t *testing.T, session *Session, jid types.JID) types.ContactInfo {
	t.Helper()
	contact, err := session.Client.Store.Contacts.GetContact(context.Background(), jid)
	if err != nil {
		t.Fatalf("GetContact: %v", err)
	}
	return contact
}

// A mute is a deadline: "8 hours" stores a timestamp, "always" the far-future
// sentinel, an unmute zeroes it — marksOf just asks whether it is still ahead
// of the message. No settings row at all is an unmarked chat, never an error.
func TestMarksOfReadsTheDeadline(t *testing.T) {
	now := time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name     string
		settings types.LocalChatSettings
		muted    bool
		archived bool
	}{
		{"no row: unmarked", types.LocalChatSettings{}, false, false},
		{"timed mute still running", types.LocalChatSettings{Found: true, MutedUntil: now.Add(time.Hour)}, true, false},
		{"timed mute expired", types.LocalChatSettings{Found: true, MutedUntil: now.Add(-time.Hour)}, false, false},
		{"muted forever", types.LocalChatSettings{Found: true, MutedUntil: store.MutedForever}, true, false},
		{"unmuted: zero time", types.LocalChatSettings{Found: true}, false, false},
		{"archived, not muted", types.LocalChatSettings{Found: true, Archived: true}, false, true},
	}
	for _, c := range cases {
		muted, archived := marksOf(c.settings, now)
		if muted != c.muted || archived != c.archived {
			t.Errorf("%s: marksOf = (%v, %v), want (%v, %v)", c.name, muted, archived, c.muted, c.archived)
		}
	}
}

// The address book's READ side over HTTP: a lookup answers the entries the
// ACCOUNT named and nobody else, which is the same line `sender_saved` draws
// on every message. Worth an end-to-end test because the filter is the whole
// endpoint — a lookup that leaks pushnames would read to a caller as an
// address book that has people in it who were never saved.
func TestContactsLookupAnswersTheBook(t *testing.T) {
	ctx := context.Background()
	st, err := OpenStore(ctx, "file:"+filepath.Join(t.TempDir(), "bridge.db"), waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.DB.Close()

	device := st.Container.NewDevice()
	own := types.JID{User: "5491100000000", Device: 17, Server: types.DefaultUserServer}
	device.ID = &own
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             []byte{0x01},
		AccountSignature:    make([]byte, 64),
		AccountSignatureKey: make([]byte, 32),
		DeviceSignature:     make([]byte, 64),
	}
	if err := st.Container.PutDevice(ctx, device); err != nil {
		t.Fatalf("PutDevice: %v", err)
	}
	saved := types.NewJID("5492616104507", types.DefaultUserServer)
	if err := device.Contacts.PutContactName(ctx, saved, "Verónica Sesto", ""); err != nil {
		t.Fatalf("PutContactName: %v", err)
	}
	other := types.NewJID("5491155512345", types.DefaultUserServer)
	if err := device.Contacts.PutContactName(ctx, other, "Verónica Paz", ""); err != nil {
		t.Fatalf("PutContactName: %v", err)
	}
	// known to the wire, never saved: the endpoint must not answer with them
	stranger := types.NewJID("15613518605", types.DefaultUserServer)
	if _, _, err := device.Contacts.PutPushName(ctx, stranger, "Verónica the stranger"); err != nil {
		t.Fatalf("PutPushName: %v", err)
	}
	// saved under a LID the store can map: answered by phone, and once — the
	// same person is also saved under that phone
	lid := types.NewJID("102030405060708", types.HiddenUserServer)
	if err := device.LIDs.PutLIDMapping(ctx, lid, saved); err != nil {
		t.Fatalf("PutLIDMapping: %v", err)
	}
	if err := device.Contacts.PutContactName(ctx, lid, "Verónica Sesto", ""); err != nil {
		t.Fatalf("PutContactName(lid): %v", err)
	}

	manager := NewManager(st, nil, waLog.Noop)
	session := &Session{Client: whatsmeow.NewClient(device, waLog.Noop), Address: own.User}
	manager.sessions[session.key()] = session
	server := NewServer(&Config{}, manager, waLog.Noop)

	// through the real route table, so the pattern is exercised along with the
	// handler: a bearer that matches the (empty) token, the path as a caller
	// writes it
	mux := server.routes()
	ask := func(query string) (int, []WebhookContact) {
		req := httptest.NewRequest(http.MethodGet, "/contacts/"+own.User+"?q="+url.QueryEscape(query), nil)
		req.Header.Set("Authorization", "Bearer ")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		var body struct {
			Contacts []WebhookContact `json:"contacts"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return rec.Code, body.Contacts
	}

	code, found := ask("verónica")
	if code != http.StatusOK {
		t.Fatalf("lookup: HTTP %d", code)
	}
	// both saved Verónicas, sorted by name; the pushname-only one stays out
	if len(found) != 2 {
		t.Fatalf("lookup(verónica) = %d entries, want the 2 saved ones: %+v", len(found), found)
	}
	if nameOf(found[0]) != "Verónica Paz" || found[0].Address != other.User {
		t.Errorf("first hit = %q/%s, want Verónica Paz", nameOf(found[0]), found[0].Address)
	}
	if nameOf(found[1]) != "Verónica Sesto" || found[1].Address != saved.User {
		t.Errorf("second hit = %q/%s, want Verónica Sesto", nameOf(found[1]), found[1].Address)
	}

	// the consumer's name rule: case and accents folded, words in any order — the
	// calendar's `APELLIDO NOMBRE` finds the phone's `Nombre Apellido`
	if _, found := ask("SESTO VERONICA"); len(found) != 1 || found[0].Address != saved.User {
		t.Errorf("lookup(SESTO VERONICA) = %+v, want Verónica Sesto alone", found)
	}
	if _, found := ask("veronica paz"); len(found) != 1 || found[0].Address != other.User {
		t.Errorf("lookup(veronica paz) = %+v, want Verónica Paz alone", found)
	}
	if _, found := ask("Verónica Mori"); len(found) != 0 {
		t.Errorf("lookup(Verónica Mori) = %+v, want none: one word of two is a miss", found)
	}

	// a number as written by hand finds whoever wears it
	if _, found := ask("+54 9 261 610-4507"); len(found) != 1 || found[0].Address != saved.User {
		t.Errorf("lookup by number = %+v, want the one entry", found)
	}
	if _, found := ask("nobody at all"); len(found) != 0 {
		t.Errorf("lookup(miss) = %+v, want none", found)
	}

	// a lookup is a lookup: no query, no dump
	req := httptest.NewRequest(http.MethodGet, "/contacts/"+own.User, nil)
	req.Header.Set("Authorization", "Bearer ")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Errorf("queryless lookup = HTTP %d, want 422", rec.Code)
	}

	// a profile is asked of WhatsApp, so what can be refused is refused first:
	// a number in any spelling but digits, a session nobody holds, and a
	// session that is not connected (this client never dialled)
	for path, want := range map[string]int{
		"/profiles/" + own.User + "/" + url.PathEscape("+5492617078202"): http.StatusUnprocessableEntity,
		"/profiles/5490000000000/5492617078202":                          http.StatusNotFound,
		"/profiles/" + own.User + "/5492617078202":                       http.StatusServiceUnavailable,
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer ")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Errorf("GET %s = HTTP %d, want %d", path, rec.Code, want)
		}
	}
}
