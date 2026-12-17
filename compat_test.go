package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// v0.3.0's consumers call the bridge without Bridge-Contract, naming sessions by
// number: Sonar's sensor pulls, OpenBSP is pushed to. These replay their calls and
// hold the answers to what v0.3.0 gave. A slice that changes what a call answers
// adds its case here: nothing changes without the header or the rule.

// compatServer is a bridge on st whose pairings complete without a network: the
// first QR code is made up, and WhatsApp's word that the device paired is the
// test's to give (pairNow).
func compatServer(t *testing.T, st *Store, cfg *Config) (*Manager, *httptest.Server) {
	t.Helper()
	cfg.BridgeToken = "t"
	m := NewManager(st, NewOpenBSP(cfg), waLog.Noop)
	t.Cleanup(m.outbox.Close)
	m.redelivery = 0 // what it leaves unhandled never dials WhatsApp to be delivered again
	m.dial = func(_ context.Context, pending *PendingSession, _ string) (*PairingState, error) {
		pending.mu.Lock()
		pending.qrCode = "2@made-up"
		pending.mu.Unlock()
		return pending.state(), nil
	}
	server := httptest.NewServer(NewServer(cfg, m, waLog.Noop).routes())
	t.Cleanup(server.Close)
	return m, server
}

// pairNow completes the pairing POST /sessions answered, as number's device n.
func pairNow(t *testing.T, m *Manager, answer []byte, number string) {
	t.Helper()
	var state PairingState
	if err := json.Unmarshal(answer, &state); err != nil || state.SessionID == "" || state.Status != "pending" {
		t.Fatalf("the pairing answered %s", answer)
	}
	m.mu.RLock()
	pending := m.pending[state.SessionID]
	m.mu.RUnlock()
	m.handleEvent(pending.Session, &events.PairSuccess{ID: types.JID{User: number, Device: 3, Server: types.DefaultUserServer}})
}

func openStore(t *testing.T, path string) *Store {
	t.Helper()
	dsn := "file:" + path
	if strings.HasPrefix(path, "postgres://") || strings.HasPrefix(path, "postgresql://") {
		dsn = path // a database of TEST_POSTGRES_URL's (eachEngine)
	}
	st, err := OpenStore(context.Background(), dsn, waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { st.DB.Close() })
	return st
}

// Sonar's sensor, a v0.3.0 client: it pairs to pull with no history, reads the
// stream and its media by number, and sends by organization_address.
func TestSonarsV030CallsAnswerAsV030Did(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	number := "5491155550100"

	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "",
		`{"organization_id": "acme", "delivery": "pull", "no_history": true}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pairing: %d %s", resp.StatusCode, data)
	}
	var pairing map[string]any
	if _ = json.Unmarshal(data, &pairing); pairing["qr_code"] == "" || pairing["qr_code"] == nil {
		t.Fatalf("pairing answered no qr_code: %s", data)
	}
	pairingID, _ := pairing["session_id"].(string)
	pairNow(t, m, data, number)
	session := m.Get(sessionKey{owner: "acme", address: number})
	if session == nil || session.Delivery != deliveryPull || !session.history.None {
		t.Fatalf("the pairing made %+v, want acme's pull session with no history", session)
	}

	_, data = contractCall(t, server, http.MethodGet, "/sessions/pending/"+pairingID, "", "")
	var paired map[string]any
	if _ = json.Unmarshal(data, &paired); paired["status"] != "paired" || paired["address"] != number ||
		paired["session_id"] != pairingID {
		t.Errorf("the pairing's state: %s", data)
	}

	pull := func(body string) pullAnswer {
		t.Helper()
		resp, data := contractCall(t, server, http.MethodPost, "/sessions/"+number+"/pull", "", body)
		var answer pullAnswer
		if err := json.Unmarshal(data, &answer); err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("pull %s: %d %s", body, resp.StatusCode, data)
		}
		return answer
	}
	first := pull(`{"wait": 0}`)
	var word SessionEvent
	if len(first.Items) != 1 || json.Unmarshal(first.Items[0].Body, &word) != nil || word.Event != "connected" ||
		word.OrganizationID != "acme" || word.Address != number || word.Extra["device_jid"] == nil {
		t.Fatalf("the first read: %+v", first)
	}

	uri, _ := session.receiver.UploadMedia(session, "foto.jpg", "image/jpeg", []byte("jpeg"))
	batch := WebhookBatch{OrganizationAddress: number, Messages: []WebhookMessage{{ExternalID: "x",
		Content: MessageContent{Version: "1", Type: "file", Kind: "image", File: &FilePayload{MimeType: "image/jpeg", URI: uri}}}}}
	_ = m.outbox.Deliver(session, batch)
	second := pull(`{"after": "` + first.Cursor + `", "wait": 0}`)
	var got WebhookBatch
	if len(second.Items) != 1 || json.Unmarshal(second.Items[0].Body, &got) != nil || got.OrganizationAddress != number {
		t.Fatalf("the batch: %+v", second)
	}
	fileURI := got.Messages[0].Content.File.URI
	if !strings.HasPrefix(fileURI, "media/") || len(strings.TrimPrefix(fileURI, "media/")) != 16 {
		t.Errorf("a medium's uri %q is not media/<16 hex>", fileURI)
	}
	base, _ := url.Parse(server.URL + "/sessions/" + number + "/pull")
	ref, _ := url.Parse(fileURI)
	medium := strings.TrimPrefix(base.ResolveReference(ref).String(), server.URL)
	if resp, data := contractCall(t, server, http.MethodGet, medium, "", ""); resp.StatusCode != http.StatusOK || string(data) != "jpeg" {
		t.Errorf("the medium by number: %d %q", resp.StatusCode, data)
	}
	pull(`{"after": "` + second.Cursor + `", "wait": 0}`)
	if resp, data := contractCall(t, server, http.MethodGet, medium, "", ""); resp.StatusCode != http.StatusNotFound ||
		string(data) != "no such medium: its item was read, or dropped past its window\n" {
		t.Errorf("a read medium: %d %q", resp.StatusCode, data)
	}

	// this client never dialled: a send is refused as v0.3.0 refused it
	resp, data = contractCall(t, server, http.MethodPost, "/dispatch", "", `{"type": "message", "record": {
		"organization_address": "`+number+`", "conversation_address": "5491199990000", "content": {"type": "text", "text": "hola"}}}`)
	if resp.StatusCode != http.StatusServiceUnavailable || string(data) != "session not connected\n" {
		t.Errorf("a send by organization_address: %d %q", resp.StatusCode, data)
	}

	_, data = contractCall(t, server, http.MethodGet, "/sessions/"+number, "", "")
	var status map[string]any
	if _ = json.Unmarshal(data, &status); status["address"] != number || status["connected"] != false || status["logged_in"] != false {
		t.Errorf("the session by number: %s", data)
	}
}

// OpenBSP: it pairs by organization_id alone, onto the bridge's own receiver, and
// hears the pairing's connected and the batches at that receiver.
func TestOpenBSPsV030CallsAnswerAsV030Did(t *testing.T) {
	var (
		mu    sync.Mutex
		heard []string
	)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		heard = append(heard, r.URL.Path+" "+string(body))
		mu.Unlock()
	}))
	defer receiver.Close()
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{OpenBSPURL: receiver.URL})
	number := "5491166660200"

	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "", `{"organization_id": "org-1"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pairing: %d %s", resp.StatusCode, data)
	}
	pairNow(t, m, data, number)
	session := m.Get(sessionKey{owner: "org-1", address: number})
	if session == nil || session.Delivery != deliveryPush {
		t.Fatalf("the pairing made %+v, want org-1's push session", session)
	}
	_ = m.outbox.Deliver(session, batchOf("posted"))

	var posts []string
	for deadline := time.Now().Add(5 * time.Second); len(posts) < 2 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		posts = append([]string(nil), heard...)
		mu.Unlock()
	}
	if len(posts) != 2 {
		t.Fatalf("the receiver heard %q", posts)
	}
	path, body, _ := strings.Cut(posts[0], " ")
	var word SessionEvent
	if _ = json.Unmarshal([]byte(body), &word); path != "/whatsapp-web-management/sessions/events" ||
		word.Event != "connected" || word.OrganizationID != "org-1" || word.Address != number || word.Extra["device_jid"] == nil {
		t.Errorf("the pairing's word: %s", posts[0])
	}
	path, body, _ = strings.Cut(posts[1], " ")
	var batch WebhookBatch
	if _ = json.Unmarshal([]byte(body), &batch); path != "/whatsapp-web-webhook" || len(batch.Messages) != 1 ||
		batch.Messages[0].ExternalID != "posted" || batch.OrganizationAddress == "" {
		t.Errorf("the batch: %s", posts[1])
	}

	resp, data = contractCall(t, server, http.MethodPost, "/dispatch", "", `{"type": "message", "record": {
		"organization_address": "5491100000001", "conversation_address": "5491199990000", "content": {"type": "text", "text": "hola"}}}`)
	if resp.StatusCode != http.StatusNotFound || string(data) != "unknown session 5491100000001\n" {
		t.Errorf("a send for a number the bridge does not hold: %d %q", resp.StatusCode, data)
	}
}

// A v0.3.0 consumer never writes a rule, and a session with none takes in
// everything: no item is refused, whatever its chat, and the revision echoed on the
// pull and on the session is null, which such a consumer ignores.
func TestWithNoRuleNothingIsRefused(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	number := "5491155550100"
	_, data := contractCall(t, server, http.MethodPost, "/sessions", "",
		`{"organization_id": "acme", "delivery": "pull", "no_history": true}`)
	pairNow(t, m, data, number)
	session := m.Get(sessionKey{owner: "acme", address: number})
	if session == nil {
		t.Fatal("the pairing made no session")
	}
	if rule, err := m.store.Filter(context.Background(), session.key().String()); err != nil || rule != nil {
		t.Fatalf("a pairing naming no rule keeps %+v (%v)", rule, err)
	}

	large := types.NewJID("120363000000000001", types.GroupServer)
	session.noteGroup(&types.GroupInfo{JID: large, ParticipantCount: 600})
	for _, chat := range []types.JID{
		large,
		types.NewJID("120363000000000009", types.NewsletterServer),
		types.NewJID("102030405060708", types.HiddenUserServer),
		types.NewJID("5491166660200", types.DefaultUserServer),
	} {
		for _, line := range []itemLine{lineTraffic, lineMembership} {
			if got, err := m.judgeChat(session, chat, types.JID{}, line); err != nil || !got.admits() {
				t.Errorf("with no rule, %s (line %d) is %s (%v)", chat, line, got, err)
			}
		}
	}

	for _, call := range []struct{ method, path, body string }{
		{http.MethodPost, "/sessions/" + number + "/pull", `{"wait": 0}`},
		{http.MethodGet, "/sessions/" + number, ""},
	} {
		resp, data := contractCall(t, server, call.method, call.path, "", call.body)
		var answer map[string]any
		if err := json.Unmarshal(data, &answer); err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: %d %s", call.method, call.path, resp.StatusCode, data)
		}
		if revision, ok := answer["filter_revision"]; !ok || revision != nil {
			t.Errorf("%s %s echoes filter_revision %v (present %v), want null", call.method, call.path, revision, ok)
		}
	}
}

// A rate limit on contract 1's routes is the 503 v0.3.0 answered when WhatsApp
// throttled it, in plain text: OpenBSP's dispatcher retries a 503 and reads any
// 4xx, 429 among them, as for good. Retry-After rides along, which it ignores.
func TestARateLimitOnContract1IsStillAPlainText503(t *testing.T) {
	wire := &fakeWire{onWhatsApp: func([]string) ([]types.IsOnWhatsAppResponse, error) {
		return nil, whatsmeow.ErrIQRateOverLimit
	}}
	m, session, server, clock := readServer(t, wire)
	m.limits.reserve(session.Address, familyPeople, PROFILE_BATCH)
	clock.advance(3 * time.Second)

	resp, data := contractCall(t, server, http.MethodGet, "/profiles/"+session.Address+"/5491166660200", "", "")
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" ||
		string(data) != "rate limited on people, retry in 7s\n" || resp.Header.Get("Retry-After") != "7" {
		t.Errorf("a read past the budget: %d %q %q", resp.StatusCode, resp.Header.Get("Content-Type"), data)
	}

	// WhatsApp's own flood, past what the bridge sits out
	clock.advance(time.Minute)
	resp, data = contractCall(t, server, http.MethodGet, "/profiles/"+session.Address+"/5491166660200", "", "")
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" ||
		!strings.HasPrefix(string(data), "rate limited on people, retry in 10s") {
		t.Errorf("a read WhatsApp floods: %d %q %q", resp.StatusCode, resp.Header.Get("Content-Type"), data)
	}

	// a send WhatsApp floods, by organization_address
	wire.send = func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		return whatsmeow.SendResponse{}, whatsmeow.ErrIQRateOverLimit
	}
	resp, data = contractCall(t, server, http.MethodPost, "/dispatch", "", `{"type": "message", "record": {
		"organization_address": "`+session.Address+`", "conversation_address": "120363000000000001@g.us",
		"content": {"type": "text", "text": "hola"}}}`)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" ||
		!strings.HasPrefix(string(data), "rate limited on send, retry in 10s") || resp.Header.Get("Retry-After") != "10" {
		t.Errorf("a send WhatsApp floods: %d %q %q", resp.StatusCode, resp.Header.Get("Content-Type"), data)
	}
}

// A v0.3.0 store opens with no step of the operator's: each session's rows move
// under its key, its owner the organization it was paired with, and its consumer
// reads on from the cursor it holds, the medium of an unread item still there. A
// stream with no session left is read by its number alone, as before. Opening the
// store again moves nothing.
func TestAV030StoreOpensAndItsConsumerReadsOn(t *testing.T) {
	ctx := context.Background()
	fixture, err := os.ReadFile(filepath.Join("testdata", "v0.3.0.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "session.db")
	if err := os.WriteFile(path, fixture, 0o600); err != nil {
		t.Fatal(err)
	}
	st := openStore(t, path)
	m, server := compatServer(t, st, &Config{})

	// what Start does, short of dialling
	devices, err := st.Container.GetAllDevices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, device := range devices {
		mapping, err := st.GetMapping(ctx, device.ID.String())
		if err != nil || mapping == nil {
			t.Fatalf("the mapping of %s: %+v %v", device.ID, mapping, err)
		}
		m.register(device, mapping)
	}
	acme := m.Get(sessionKey{owner: "acme", address: "5491155550100"})
	if acme == nil || m.Get(sessionKey{owner: "openbsp", address: "5491166660200"}) == nil {
		t.Fatalf("the sessions came back as %v", m.Sessions(""))
	}

	// the consumer had items 1 and 2 in hand: reading after 2 answers 3 and 4
	resp, data := contractCall(t, server, http.MethodPost, "/sessions/5491155550100/pull", "", `{"after": "2", "wait": 0}`)
	var answer pullAnswer
	if _ = json.Unmarshal(data, &answer); resp.StatusCode != http.StatusOK || len(answer.Items) != 2 ||
		answer.Items[0].Cursor != "3" || answer.Items[1].Cursor != "4" {
		t.Fatalf("reading on: %d %s", resp.StatusCode, data)
	}
	var photo WebhookBatch
	_ = json.Unmarshal(answer.Items[0].Body, &photo)
	medium := "/sessions/5491155550100/" + photo.Messages[0].Content.File.URI
	if resp, data := contractCall(t, server, http.MethodGet, medium, "", ""); resp.StatusCode != http.StatusOK || string(data) != "jpeg" {
		t.Errorf("an unread item's medium: %d %q", resp.StatusCode, data)
	}
	if read, err := st.ProfileRead(ctx, acme.key().String(), "5491199990000"); err != nil || !read {
		t.Errorf("a profile acme read is to be read again: %v %v", read, err)
	}
	if got, err := m.judgeChat(acme, types.NewJID("120363000000000001", types.GroupServer), types.JID{}, lineTraffic); err != nil || got != admitNoRule {
		t.Errorf("a v0.3.0 session, which has no rule, judges a group %s (%v)", got, err)
	}
	var owed string
	if err := st.DB.QueryRowContext(ctx, `select address from bridge_outbox`).Scan(&owed); err != nil || owed != "5491166660200@openbsp" {
		t.Errorf("the batch owed to OpenBSP is kept under %q (%v)", owed, err)
	}

	// the stream a logged-out session left, read by its number alone
	resp, data = contractCall(t, server, http.MethodPost, "/sessions/5491177770300/pull", "", `{"wait": 0}`)
	if _ = json.Unmarshal(data, &answer); resp.StatusCode != http.StatusOK || len(answer.Items) != 2 || answer.Items[1].Type != itemEvent {
		t.Errorf("a stream no session holds: %d %s", resp.StatusCode, data)
	}

	if err := st.DB.Close(); err != nil {
		t.Fatal(err)
	}
	again := openStore(t, path)
	var bare int
	if err := again.DB.QueryRowContext(ctx, `
		select count(*) from bridge_stream where address = '5491155550100'`).Scan(&bare); err != nil || bare != 0 {
		t.Errorf("reopened, %d of acme's items are under its number again (%v)", bare, err)
	}
	var keyed int
	if err := again.DB.QueryRowContext(ctx, `
		select count(*) from bridge_stream where address = '5491155550100@acme'`).Scan(&keyed); err != nil || keyed != 2 {
		t.Errorf("reopened, acme's stream holds %d items, want its 2 unread (%v)", keyed, err)
	}
}

// A store upgraded, rolled back to v0.3.0 and upgraded again opens. Its rows are
// keyed on the first open alone, a profile already under the key keeping that
// row; what the rolled-back binary wrote under the number stays there, said once
// in the log. Catches the rows keyed again on every start, whose profiles collide
// with the keyed ones and keep the bridge from starting.
func TestAStoreRolledBackToV030AndUpgradedAgainOpens(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		ctx := context.Background()
		path := newStore()
		dsn := path
		if !strings.HasPrefix(path, "postgres") {
			dsn = "file:" + path
		}
		number, peer := "5491155550100", "5491199990000"
		rolledBack := func(st *Store) { // what v0.3.0 writes, under the number
			t.Helper()
			for _, statement := range []string{
				`insert into bridge_profiles (account, peer, read_at) values ('` + number + `', '` + peer + `', 1)`,
				`insert into bridge_stream (address, kind, payload, queued_at) values ('` + number + `', 'batch', '{}', 1)`,
			} {
				if _, err := st.DB.ExecContext(ctx, statement); err != nil {
					t.Fatal(err)
				}
			}
			st.DB.Close()
		}
		count := func(st *Store, table, column, address string) int {
			t.Helper()
			var n int
			if err := st.DB.QueryRowContext(ctx, `select count(*) from `+table+` where `+column+` = $1`, address).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}

		// a store a v0.4.0 without the marker keyed, then rolled back
		st := openStore(t, path)
		if err := st.SaveMapping(ctx, SessionMapping{DeviceJID: number + ".0:1@s.whatsapp.net", OrganizationID: "acme", Address: number}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.DB.ExecContext(ctx, `insert into bridge_profiles (account, peer, read_at) values ($1, $2, 2)`, number+"@acme", peer); err != nil {
			t.Fatal(err)
		}
		if _, err := st.DB.ExecContext(ctx, `drop table if exists bridge_migrations`); err != nil {
			t.Fatal(err)
		}
		rolledBack(st)

		st = openStore(t, path) // upgraded
		if n := count(st, "bridge_profiles", "account", number+"@acme"); n != 1 || count(st, "bridge_profiles", "account", number) != 0 {
			t.Errorf("upgraded, the profile is under the key %d time(s) and left under the number", n)
		}
		if n := count(st, "bridge_stream", "address", number+"@acme"); n != 1 {
			t.Errorf("upgraded, %d item(s) are under the key, want 1", n)
		}
		rolledBack(st)

		var warned []string
		again, err := OpenStore(ctx, dsn, warnHook{Logger: waLog.Noop, warned: func(line string) {
			if strings.Contains(line, number) {
				warned = append(warned, line)
			}
		}})
		if err != nil {
			t.Fatalf("upgraded again after a rollback, the store does not open: %v", err)
		}
		defer again.DB.Close()
		if count(again, "bridge_profiles", "account", number) != 1 || count(again, "bridge_stream", "address", number) != 1 ||
			count(again, "bridge_stream", "address", number+"@acme") != 1 {
			t.Errorf("upgraded again, what the rollback wrote under the number was filed under the session")
		}
		if len(warned) != 1 {
			t.Errorf("what the rollback left was said %d time(s), want once: %q", len(warned), warned)
		}
	})
}

// S3: a pairing that asks no window, from a consumer of contract 1, keeps the 12
// hours v0.3.0 gave every session: an item 11 hours old is still read, one 13
// hours old is gone as before. What it adds rides along unasked: a gap word in
// the dropped item's place, which a contract 1 reader passes over.
func TestAV030SessionKeepsTheTwelveHourWindow(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	number := "5491155550100"
	_, data := contractCall(t, server, http.MethodPost, "/sessions", "",
		`{"organization_id": "acme", "delivery": "pull", "no_history": true}`)
	pairNow(t, m, data, number)
	session := m.Get(sessionKey{owner: "acme", address: number})
	key := session.key().String()
	if _, err := m.store.DB.Exec(`delete from bridge_stream where address = $1`, key); err != nil {
		t.Fatal(err) // the pairing's connected word, read before
	}

	_ = m.outbox.Deliver(session, chatBatch("old", "5491166660200"))
	backdate(t, m.store, "bridge_stream", key, 13*time.Hour)
	_ = m.outbox.Deliver(session, chatBatch("recent", "5491166660200"))
	if _, err := m.store.DB.Exec(`update bridge_stream set queued_at = $1 where address = $2 and queued_at > $3`,
		time.Now().Add(-11*time.Hour).UnixMilli(), key, time.Now().Add(-time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	m.stream.sweep()

	resp, data := contractCall(t, server, http.MethodPost, "/sessions/"+number+"/pull", "", `{"wait": 0}`)
	var answer pullAnswer
	if _ = json.Unmarshal(data, &answer); resp.StatusCode != http.StatusOK || len(answer.Items) != 2 {
		t.Fatalf("the read: %d %s", resp.StatusCode, data)
	}
	var kept WebhookBatch
	if _ = json.Unmarshal(answer.Items[0].Body, &kept); len(kept.Messages) != 1 || kept.Messages[0].ExternalID != "recent" {
		t.Errorf("the item 11 hours old: %s", answer.Items[0].Body)
	}
	if gap := gapOf(t, answer.Items[1]); gap["count"] != float64(1) {
		t.Errorf("the gap: %v", gap)
	}
	_, data = contractCall(t, server, http.MethodGet, "/sessions/"+number, "", "")
	var status map[string]any
	if _ = json.Unmarshal(data, &status); status["window_hours"] != float64(12) || status["address"] != number {
		t.Errorf("the session by number: %s", data)
	}
}

// S4: what a contract 1 consumer hears of a pairing's history is what it heard
// from v0.3.0, now imported from a sync kept before its message was acknowledged:
// OpenBSP is posted the messages as a history batch, read, at its webhook, and
// Sonar's pairing with no_history hears none of them.
func TestAV030ConsumersHearAPairingsHistoryAsBefore(t *testing.T) {
	var (
		mu    sync.Mutex
		heard []string
	)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		heard = append(heard, r.URL.Path+" "+string(body))
		mu.Unlock()
	}))
	defer receiver.Close()

	m, _ := pullHarness(t)
	device := linkedDevice(t, m.store, ownNumber, 1)
	mapping := SessionMapping{DeviceJID: device.ID.String(), OrganizationID: "org-1", Address: ownNumber, WebhookURL: receiver.URL}
	if err := m.store.SaveMapping(context.Background(), mapping); err != nil {
		t.Fatal(err)
	}
	openbsp := m.register(device, &mapping)
	if !m.handleEvent(openbsp, historySyncEvent(t, "HS1", roomAt.Add(-time.Hour))) {
		t.Fatal("the history sync was reported unhandled")
	}
	awaitImport(t, m.store)
	var posts []string
	for deadline := time.Now().Add(5 * time.Second); len(posts) == 0 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		mu.Lock()
		posts = append([]string(nil), heard...)
		mu.Unlock()
	}
	if len(posts) != 1 {
		t.Fatalf("OpenBSP heard %q, want the history batch", posts)
	}
	path, body, _ := strings.Cut(posts[0], " ")
	var batch WebhookBatch
	if _ = json.Unmarshal([]byte(body), &batch); path != "/whatsapp-web-webhook" || !batch.History ||
		batch.OrganizationAddress != ownNumber || len(batch.Messages) != 1 ||
		!strings.HasSuffix(batch.Messages[0].ExternalID, ".H1") || batch.Messages[0].Status["read"] == nil {
		t.Errorf("OpenBSP heard %s", posts[0])
	}

	sonar, _ := pullHarness(t)
	device = linkedDevice(t, sonar.store, ownNumber, 1)
	mapping = SessionMapping{DeviceJID: device.ID.String(), OrganizationID: "acme", Address: ownNumber, Delivery: deliveryPull}
	session := sonar.register(device, &mapping)
	session.history = HistoryAsk{None: true}
	if !sonar.handleEvent(session, historySyncEvent(t, "HS1", roomAt.Add(-time.Hour))) {
		t.Fatal("the history sync was reported unhandled")
	}
	awaitImport(t, sonar.store)
	if items := readStream(t, sonar.stream, session.key().String(), "", 0); len(items) != 0 {
		t.Errorf("a pairing with no_history heard %+v", items)
	}
}

// S5b: a v0.3.0 consumer writes no rule, and intake keeps what v0.3.0 kept: a
// 600-member group's message, its medium downloaded, its typing and a receipt in
// it. Catches the judge refusing what no rule refuses.
func TestWithNoRuleIntakeKeepsWhatV030Kept(t *testing.T) {
	m, session, wire := judgedHarness(t, "")
	session.noteGroup(&types.GroupInfo{JID: largeJID, ParticipantCount: 600})
	inGroup := types.MessageSource{Chat: largeJID, Sender: anaJID, IsGroup: true}
	handled(t, m, session,
		imageIn(largeJID, anaJID, "G1"),
		&events.ChatPresence{MessageSource: inGroup, State: types.ChatPresenceComposing},
		&events.Receipt{MessageSource: inGroup, MessageIDs: []types.MessageID{"G0"}, Timestamp: roomAt, Type: types.ReceiptTypeRead},
	)
	if items := readStream(t, m.stream, session.key().String(), "", 0); len(items) != 3 {
		t.Errorf("with no rule, the large group's traffic left %d item(s), want 3", len(items))
	}
	if n := wire.asked("Download"); n != 1 {
		t.Errorf("with no rule, the group's image was downloaded %d time(s), want 1", n)
	}
}

// S6: with no rule nothing is refused, so chat_seen never comes, live or from a
// pairing's history; the records are kept all the same, for the anchors a
// history request needs. Catches a v0.3.0 consumer handed a feed it never asked
// for.
func TestWithNoRuleNoChatIsEverAnnounced(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	handled(t, m, session, textAt(bobJID, "B1", "hola", roomAt))
	if err := m.handleHistorySync(session, &events.HistorySync{Data: historyOf(anaJID, bobJID)}, HistoryAsk{None: true}); err != nil {
		t.Fatal(err)
	}
	items := readStream(t, m.stream, session.key().String(), "", 0)
	if len(items) != 1 || strings.Contains(string(items[0].Body), "chat_seen") {
		t.Errorf("with no rule the stream holds %d item(s): %s", len(items), items[0].Body)
	}
	if got, err := m.chatAnchorOf(session, anaJID.User); err != nil || got.id != "H1" {
		t.Errorf("with no rule Ana's anchor is %+v (%v)", got, err)
	}
}

// S8: a v0.3.0 consumer never asks for history, so it hears none but its
// pairing's, whose batches name no request: an on-demand sync that answers no
// request is seen and left, and no history_done comes. Catches history a consumer
// of contract 1 never asked for posted to it.
func TestWithNoRequestNoOnDemandHistoryIsPosted(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	answers(t, m, session, "ASK1", answerOf(anaJID, "P", roomAt.Add(-time.Hour)))
	if err := m.handleHistorySync(session, &events.HistorySync{Data: historyOf(bobJID)}, HistoryAsk{}); err != nil {
		t.Fatal(err)
	}
	items := readStream(t, m.stream, session.key().String(), "", 0)
	if len(items) != 1 || strings.Contains(string(items[0].Body), `"request"`) || !strings.Contains(string(items[0].Body), ".H1") {
		t.Errorf("with no request the stream holds %d item(s), want the pairing's batch alone: %s", len(items), items)
	}
}

// S7b: a v0.3.0 consumer writes no rule, and the read of the account's groups
// as its session connects holds up none of its intake: with no rule no group is
// judged by its size, so nothing waits for one. Catches the judge waiting for
// the read under no rule, which would hold OpenBSP's group messages for as long
// as WhatsApp takes to answer it.
func TestWithNoRuleIntakeNeverWaitsForTheGroupsRead(t *testing.T) {
	m, session, wire := judgedHarness(t, "")
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return nil, errors.New("no profile reads here")
	}
	release := make(chan struct{})
	defer close(release)
	wire.joined = func() ([]*types.GroupInfo, error) {
		<-release
		return []*types.GroupInfo{{JID: largeJID, ParticipantCount: 600}}, nil
	}
	connect(t, m, session)

	handledNow := make(chan bool, 1)
	go func() { handledNow <- m.handleEvent(session, imageIn(largeJID, anaJID, "G1")) }()
	select {
	case ok := <-handledNow:
		if !ok {
			t.Fatal("the group's message was reported unhandled")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("with no rule, a group's message waited for the account's groups to be read")
	}
	if n := messagesIn(t, readStream(t, m.stream, session.key().String(), "", 0)); n != 1 {
		t.Errorf("with no rule the group's message left %d message(s), want 1", n)
	}
}
