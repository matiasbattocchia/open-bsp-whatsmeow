package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// mapWindow keeps owner's session of number mapped, as its pairing leaves it,
// asking a window of hours.
func mapWindow(t *testing.T, st *Store, owner, number string, hours int) {
	t.Helper()
	if err := st.SaveMapping(context.Background(), SessionMapping{
		DeviceJID: number + ":1@s.whatsapp.net", OrganizationID: owner, Address: number,
		Delivery: deliveryPull, WindowHours: hours,
	}); err != nil {
		t.Fatalf("SaveMapping: %v", err)
	}
}

// backdate makes every row a session holds in table as old as age.
func backdate(t *testing.T, st *Store, table, session string, age time.Duration) {
	t.Helper()
	if _, err := st.DB.Exec(`update `+table+` set queued_at = $1 where address = $2`,
		time.Now().Add(-age).UnixMilli(), session); err != nil {
		t.Fatalf("backdate %s: %v", table, err)
	}
}

// owes queues batch in session's outbox as if it were queued age ago, and wakes
// its lane only then.
func owes(t *testing.T, o *Outbox, session *Session, batch WebhookBatch, age time.Duration) {
	t.Helper()
	batch.Session = session.key().String()
	payload, _ := json.Marshal(batch)
	if _, err := o.db.Exec(`
		insert into bridge_outbox (address, webhook_url, payload, queued_at) values ($1, $2, $3, $4)`,
		session.key().String(), session.WebhookURL, string(payload), time.Now().Add(-age).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	o.wake(session.key().String())
}

// chatBatch is a batch of one message in chat.
func chatBatch(id, chat string) WebhookBatch {
	batch := batchOf(id)
	batch.Messages[0].ConversationAddress = chat
	return batch
}

// gapOf reads a stream item as the gap it is.
func gapOf(t *testing.T, item StreamItem) map[string]any {
	t.Helper()
	var word SessionEvent
	if err := json.Unmarshal(item.Body, &word); err != nil || item.Type != itemEvent || word.Event != "gap" {
		t.Fatalf("item %s is no gap (%v)", item.Body, err)
	}
	return word.Extra
}

// Each session's items are owed for its own window: in a 72-hour session an item
// 20 hours old is still there, while in a 1-hour session an item 2 hours old is
// dropped, and its stream answers a gap in its place that names its chat and
// counts it. Catches the bridge-wide 12 hours deciding for every session, and an
// item dropped without a word.
func TestEachSessionKeepsItsItemsForItsOwnWindow(t *testing.T) {
	m, _ := pullHarness(t)
	long := &Session{Address: "5491100000001", OrganizationID: "org", Delivery: deliveryPull, receiver: m.stream}
	short := &Session{Address: "5491100000002", OrganizationID: "org", Delivery: deliveryPull, receiver: m.stream}
	mapWindow(t, m.store, "org", long.Address, 72)
	mapWindow(t, m.store, "org", short.Address, 1)

	_ = m.outbox.Deliver(long, chatBatch("kept", "5491166660200"))
	_ = m.outbox.Deliver(short, chatBatch("lost", "120363000000000001@g.us"))
	backdate(t, m.store, "bridge_stream", long.key().String(), 20*time.Hour)
	backdate(t, m.store, "bridge_stream", short.key().String(), 2*time.Hour)

	m.stream.sweep()

	if kept := readStream(t, m.stream, long.key().String(), "", 0); len(kept) != 1 || kept[0].Type != itemBatch {
		t.Errorf("the 72-hour session's 20-hour-old item: %+v", kept)
	}
	left := readStream(t, m.stream, short.key().String(), "", 0)
	if len(left) != 1 {
		t.Fatalf("the 1-hour session's stream: %+v, want the gap alone", left)
	}
	gap := gapOf(t, left[0])
	if gap["cause"] != gapWindow || gap["count"] != float64(1) ||
		!reflect.DeepEqual(gap["chats"], []any{"120363000000000001@g.us"}) || gap["from"] == nil || gap["to"] == nil {
		t.Errorf("the gap says %v", gap)
	}

	// Unread past its own window, the gap is said again with what it stood for.
	backdate(t, m.store, "bridge_stream", short.key().String(), 2*time.Hour)
	m.stream.sweep()
	if again := readStream(t, m.stream, short.key().String(), "", 0); len(again) != 1 ||
		gapOf(t, again[0])["count"] != float64(1) || !reflect.DeepEqual(gapOf(t, again[0])["chats"], gap["chats"]) {
		t.Errorf("a gap past its window: %+v", again)
	}
}

// A push session's batch past its window is dropped once it cannot be posted, and
// the receiver hears a gap where it hears every word, posted from the outbox as
// the batch was, naming the chat. A session with a longer window posts its own
// again instead. Catches the outbox dropping a batch with only a log line, and
// its global cutoff.
func TestAPushSessionsReceiverHearsTheGap(t *testing.T) {
	// The ladder as it ships: lanes other tests left behind read it, so it is
	// not this test's to change. The 72-hour batch waits its first rung, a second.
	st := openStore(t, filepath.Join(t.TempDir(), "bridge.db"))
	o := NewOutbox(st.DB, NewOpenBSP(&Config{BridgeToken: "t"}), waLog.Noop)
	t.Cleanup(o.Close)
	var (
		mu    sync.Mutex
		posts []string
		// the first post of each batch finds no receiver
		down = map[string]bool{`"long"`: true, `"short"`: true}
	)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		posts = append(posts, r.URL.Path+" "+string(body))
		for id, failing := range down {
			if failing && strings.Contains(string(body), id) {
				down[id] = false
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}
	}))
	defer receiver.Close()

	for number, hours := range map[string]int{"5491100000001": 72, "5491100000002": 1} {
		if err := st.SaveMapping(context.Background(), SessionMapping{
			DeviceJID: number + ":1@s.whatsapp.net", OrganizationID: "org", Address: number,
			WebhookURL: receiver.URL, WindowHours: hours,
		}); err != nil {
			t.Fatal(err)
		}
	}
	long := &Session{Address: "5491100000001", OrganizationID: "org", WebhookURL: receiver.URL, receiver: o.openbsp.at(receiver.URL)}
	short := &Session{Address: "5491100000002", OrganizationID: "org", WebhookURL: receiver.URL, receiver: o.openbsp.at(receiver.URL)}
	owes(t, o, long, chatBatch("long", "5491166660200"), 20*time.Hour)
	owes(t, o, short, chatBatch("short", "5491177770300"), 2*time.Hour)

	heard := func() (gaps []SessionEvent, longs, shorts int) {
		mu.Lock()
		defer mu.Unlock()
		for _, post := range posts {
			path, body, _ := strings.Cut(post, " ")
			switch {
			case path == sessionEventsPath:
				var word SessionEvent
				_ = json.Unmarshal([]byte(body), &word)
				gaps = append(gaps, word)
			case strings.Contains(body, `"long"`):
				longs++
			case strings.Contains(body, `"short"`):
				shorts++
			}
		}
		return
	}
	// until every lane is done, so none outlives the test
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		var owed int
		_ = st.DB.QueryRow(`select count(*) from bridge_outbox`).Scan(&owed)
		if gaps, longs, _ := heard(); owed == 0 && len(gaps) > 0 && longs > 1 {
			break
		}
	}

	gaps, longs, shorts := heard()
	if len(gaps) != 1 {
		t.Fatalf("the receiver heard gaps %+v, want the short session's alone", gaps)
	}
	if word := gaps[0]; word.Event != "gap" || word.Session != short.key().String() || word.Extra["cause"] != gapWindow ||
		word.Extra["count"] != float64(1) || !reflect.DeepEqual(word.Extra["chats"], []any{"5491177770300"}) {
		t.Errorf("the gap: %+v", word)
	}
	if shorts != 1 {
		t.Errorf("the dropped batch was posted %d times, want the one that found no receiver", shorts)
	}
	if longs != 2 {
		t.Errorf("the 72-hour session's batch 20 hours old was posted %d times, want again after it failed", longs)
	}
}

// A window is asked within the bridge's bounds, at pairing or later, and kept in
// the session's mapping, which is what survives a restart. Catches a window past
// WINDOW_MAX taken, and one changed only in memory.
func TestAWindowIsAskedWithinTheBridgesBounds(t *testing.T) {
	ctx := context.Background()
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	number := "5491155550100"

	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2",
		`{"owner": "acme", "delivery": "pull", "window_hours": 169}`)
	if resp.StatusCode != http.StatusUnprocessableEntity || !strings.Contains(string(data), `"invalid"`) {
		t.Errorf("a window past WINDOW_MAX at pairing: %d %s", resp.StatusCode, data)
	}

	resp, data = contractCall(t, server, http.MethodPost, "/sessions", "2",
		`{"owner": "acme", "delivery": "pull", "window_hours": 72}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pairing: %d %s", resp.StatusCode, data)
	}
	pairNow(t, m, data, number)
	session := m.Get(sessionKey{owner: "acme", address: number})
	status := func(method, body string) (int, SessionStatus) {
		t.Helper()
		resp, data := contractCall(t, server, method, "/sessions/"+session.key().String(), "2", body)
		var answer SessionStatus
		_ = json.Unmarshal(data, &answer)
		return resp.StatusCode, answer
	}
	if code, answer := status(http.MethodGet, ""); code != http.StatusOK || answer.WindowHours != 72 {
		t.Errorf("the paired session: %d %+v", code, answer)
	}

	if code, answer := status(http.MethodPatch, `{"window_hours": 24}`); code != http.StatusOK || answer.WindowHours != 24 {
		t.Errorf("PATCH 24: %d %+v", code, answer)
	}
	if mapping, err := m.store.GetMapping(ctx, session.DeviceJID); err != nil || mapping.WindowHours != 24 {
		t.Errorf("the mapping a restart reads: %+v (%v)", mapping, err)
	}
	if code, _ := status(http.MethodPatch, `{"window_hours": 169}`); code != http.StatusUnprocessableEntity {
		t.Errorf("PATCH past WINDOW_MAX: %d", code)
	}
	if code, answer := status(http.MethodPatch, `{"window_hours": 0}`); code != http.StatusOK || answer.WindowHours != 12 {
		t.Errorf("PATCH 0, the bridge's: %d %+v", code, answer)
	}
}

// An owner pairing its number again keeps the session's window unless the
// pairing asks another. Catches a pairing again that quietly shortens what the
// consumer is owed.
func TestPairingAgainKeepsTheWindow(t *testing.T) {
	m, held := pullHarness(t)
	old := heldSession(t, m, "org", held.Address, 1)
	if err := m.SetWindow(context.Background(), old, 72); err != nil {
		t.Fatal(err)
	}
	paired := pairs(t, m, "org", held.Address, 2, deliveryPull, m.stream)
	if paired.window() != 72*time.Hour {
		t.Errorf("the new pairing's window = %s, want the session's 72h", paired.window())
	}
	if mapping, err := m.store.GetMapping(context.Background(), paired.DeviceJID); err != nil || mapping.WindowHours != 72 {
		t.Errorf("the new pairing's mapping: %+v (%v)", mapping, err)
	}
}

// WINDOW_HOURS and WINDOW_MAX_HOURS are whole hours, 12 and 168 unset, and the
// default no longer than the most: a value that is none stops the bridge at start.
func TestWindowHours(t *testing.T) {
	if def, most, err := windowHours("", ""); err != nil || def != 12 || most != 168 {
		t.Errorf("unset: %d %d %v", def, most, err)
	}
	if def, most, err := windowHours("200", ""); err != nil || def != 200 || most != 200 {
		t.Errorf("a default past 168 with no maximum: %d %d %v", def, most, err)
	}
	for _, raw := range [][2]string{{"0", ""}, {"twelve", ""}, {"", "-1"}, {"48", "24"}} {
		if _, _, err := windowHours(raw[0], raw[1]); err == nil {
			t.Errorf("%q should be refused", raw)
		}
	}
}
