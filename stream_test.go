package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// pullHarness is a manager whose one session pulls: what it would post is kept in
// the stream.
func pullHarness(t *testing.T) (*Manager, *Session) {
	t.Helper()
	st, err := OpenStore(context.Background(), "file:"+filepath.Join(t.TempDir(), "bridge.db"), waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { st.DB.Close() })
	openbsp := NewOpenBSP(&Config{BridgeToken: "t"})
	m := &Manager{
		store:    st,
		openbsp:  openbsp,
		outbox:   NewOutbox(st.DB, openbsp, waLog.Noop),
		stream:   NewStream(st.DB, waLog.Noop),
		log:      waLog.Noop,
		sessions: map[sessionKey]*Session{},
	}
	t.Cleanup(m.outbox.Close)
	session := &Session{Address: "5491100000000", OrganizationID: "org", Delivery: deliveryPull, receiver: m.stream}
	m.sessions[session.key()] = session
	return m, session
}

func readStream(t *testing.T, s *Stream, address string, after string, wait time.Duration) []StreamItem {
	t.Helper()
	cursor, err := streamCursor(after)
	if err != nil {
		t.Fatal(err)
	}
	items, err := s.Read(context.Background(), address, cursor, STREAM_LIMIT, wait)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return items
}

// A pull session's batches and its lifecycle words are one stream, in the order
// they happened: the consumer hears the logout after the last batch before it.
// Each body is what a push session would have posted.
func TestAPullSessionKeepsItsBatchesAndWordsInOneStream(t *testing.T) {
	m, session := pullHarness(t)

	if err := m.outbox.Deliver(session, batchOf("before")); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	m.postSessionEvent(session, "logged_out", map[string]any{"reason": 401})

	var owed int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_outbox`).Scan(&owed); err != nil || owed != 0 {
		t.Fatalf("outbox holds %d (%v): nothing of a pull session is posted", owed, err)
	}

	items := readStream(t, m.stream, session.key().String(), "", 0)
	if len(items) != 2 || items[0].Type != itemBatch || items[1].Type != itemEvent {
		t.Fatalf("items = %+v, want the batch and then the word", items)
	}
	stamped := batchOf("before")
	stamped.Session = session.key().String()
	want, _ := json.Marshal(stamped)
	if !bytes.Equal(items[0].Body, want) {
		t.Errorf("batch body = %s, want %s", items[0].Body, want)
	}
	var word SessionEvent
	if err := json.Unmarshal(items[1].Body, &word); err != nil || word.Event != "logged_out" ||
		word.Address != session.Address || word.OrganizationID != "org" ||
		word.Session != session.key().String() || word.Owner != "org" {
		t.Errorf("word = %s (%v)", items[1].Body, err)
	}
}

// A read answers what follows its cursor, oldest first, and deletes what the
// cursor passed: until then an item is answered again, to the next process too.
func TestAReadAcknowledgesThroughItsCursor(t *testing.T) {
	m, session := pullHarness(t)
	for _, id := range []string{"a", "b", "c"} {
		_ = m.outbox.Deliver(session, batchOf(id))
	}
	_ = m.outbox.Deliver(&Session{Address: "5491199999999", OrganizationID: "org", receiver: m.stream}, batchOf("theirs"))

	first := readStream(t, m.stream, session.key().String(), "", 0)
	if len(first) != 3 {
		t.Fatalf("first read = %d items, want the session's 3", len(first))
	}
	again := readStream(t, m.stream, session.key().String(), "", 0)
	if len(again) != 3 || again[0].Cursor != first[0].Cursor {
		t.Fatalf("an unacknowledged read is answered again: %+v", again)
	}

	restarted := NewStream(m.store.DB, waLog.Noop)
	rest := readStream(t, restarted, session.key().String(), first[0].Cursor, 0)
	if len(rest) != 2 || rest[0].Cursor != first[1].Cursor || rest[1].Cursor != first[2].Cursor {
		t.Fatalf("after the first: %+v", rest)
	}
	if left := readStream(t, restarted, session.key().String(), "", 0); len(left) != 2 {
		t.Fatalf("what the cursor passed is gone, the rest stays: %d left", len(left))
	}
	if done := readStream(t, restarted, session.key().String(), first[2].Cursor, 0); len(done) != 0 {
		t.Fatalf("read through the last: %+v", done)
	}
	if theirs := readStream(t, restarted, "5491199999999@org", "", 0); len(theirs) != 1 {
		t.Errorf("another session's stream was touched: %+v", theirs)
	}
}

// With nothing owed a read waits, and answers the moment an item lands; with
// nothing landing it answers empty once its wait is over.
func TestAReadWaitsForTheNextItem(t *testing.T) {
	m, session := pullHarness(t)

	start := time.Now()
	if items := readStream(t, m.stream, session.key().String(), "", 30*time.Millisecond); len(items) != 0 ||
		time.Since(start) < 30*time.Millisecond {
		t.Fatalf("an empty wait answered %+v after %s", items, time.Since(start))
	}

	got := make(chan []StreamItem)
	go func() {
		items, _ := m.stream.Read(context.Background(), session.key().String(), 0, STREAM_LIMIT, 10*time.Second)
		got <- items
	}()
	time.Sleep(50 * time.Millisecond)
	start = time.Now()
	_ = m.outbox.Deliver(session, batchOf("landed"))
	select {
	case items := <-got:
		if len(items) != 1 || time.Since(start) > time.Second {
			t.Fatalf("woke with %+v after %s", items, time.Since(start))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read never woke")
	}
}

// A medium is kept until the item naming it is acknowledged, and is its session's
// alone; one no item named, and anything owed past the window, is dropped.
func TestAMediumGoesWithTheItemNamingIt(t *testing.T) {
	m, session := pullHarness(t)
	ctx := context.Background()

	uri, err := session.receiver.UploadMedia(session, "nota.ogg", "audio/ogg; codecs=opus", []byte("OggS"))
	if err != nil || !strings.HasPrefix(uri, "media/") {
		t.Fatalf("UploadMedia = %q, %v", uri, err)
	}
	id := strings.TrimPrefix(uri, "media/")
	batch := batchOf("voice")
	batch.Messages[0].Content = MessageContent{Version: "1", Type: "file", Kind: "audio",
		File: &FilePayload{MimeType: "audio/ogg; codecs=opus", URI: uri, Size: 4}}
	if err := m.outbox.Deliver(session, batch); err != nil {
		t.Fatalf("Deliver: %v", err)
	}

	if other, _ := m.stream.Medium(ctx, "5491199999999@org", id); other != nil {
		t.Error("another session's address reads the medium")
	}
	items := readStream(t, m.stream, session.key().String(), "", 0)
	if medium, err := m.stream.Medium(ctx, session.key().String(), id); err != nil || medium == nil ||
		string(medium.Data) != "OggS" || medium.MimeType != "audio/ogg; codecs=opus" || medium.Name != "nota.ogg" {
		t.Fatalf("medium before its item is acknowledged = %+v, %v", medium, err)
	}
	readStream(t, m.stream, session.key().String(), items[0].Cursor, 0)
	if medium, _ := m.stream.Medium(ctx, session.key().String(), id); medium != nil {
		t.Fatal("the medium outlived its item")
	}

	window := DELIVERY_WINDOW
	t.Cleanup(func() { DELIVERY_WINDOW = window })
	stray, _ := session.receiver.UploadPicture(session, "ana.jpg", "image/jpeg", []byte("jpeg"))
	_ = m.outbox.Deliver(session, batchOf("late"))
	DELIVERY_WINDOW = -time.Second
	m.stream.sweep()
	if left := wordsOf(t, m.stream, session.key().String()); !reflect.DeepEqual(left, []string{"gap/org/window"}) {
		t.Errorf("past its window the stream holds %v, want only the gap in the item's place", left)
	}
	if medium, _ := m.stream.Medium(ctx, session.key().String(), strings.TrimPrefix(stray, "media/")); medium != nil {
		t.Error("a medium no item named stayed past its window")
	}
}

// A medium larger than the stream keeps is refused, which makes it a placeholder.
func TestTheStreamRefusesAMediumOverItsCap(t *testing.T) {
	m, session := pullHarness(t)
	if _, err := m.stream.UploadMedia(session, "", "video/mp4", make([]byte, STREAM_MEDIA_MAX+1)); err == nil {
		t.Fatal("an oversize medium was kept")
	}
}

// A pull session's profile picture goes with the profile carrying it, so every
// profile hands it over again: the one before is gone from the bridge.
func TestAPullSessionsPictureComesWithEveryProfile(t *testing.T) {
	m, session, _ := readingHarness(t)
	m.stream = NewStream(m.store.DB, waLog.Noop)
	session.receiver = m.stream
	fetched := 0
	m.fetchPicture = func(context.Context, *Session, types.JID) ([]byte, string, error) {
		fetched++
		return []byte("jpeg"), "image/jpeg", nil
	}
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		return map[types.JID]types.UserInfo{anaJID: {PictureID: "p1"}}, nil
	}
	ana := queuedPerson{address: anaJID.User, jid: anaJID}
	first, _ := m.postProfiles(context.Background(), session, []queuedPerson{ana})
	again, _ := m.postProfiles(context.Background(), session, []queuedPerson{ana})
	if fetched != 2 || !strings.HasPrefix(first[ana.address].Picture, "media/") ||
		again[ana.address].Picture == first[ana.address].Picture {
		t.Fatalf("pictures %q then %q, fetched %d", first[ana.address].Picture, again[ana.address].Picture, fetched)
	}
	items := readStream(t, m.stream, session.key().String(), "", 0)
	if len(items) != 2 || !bytes.Contains(items[1].Body, []byte(again[ana.address].Picture)) {
		t.Fatalf("items = %+v", items)
	}
}

// The stream over HTTP: the bearer, the read, a medium fetched at the URL its uri
// makes against the one the consumer pulled from, and the end of a stream whose
// session is gone.
func TestPullOverHTTP(t *testing.T) {
	m, session := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()
	pullURL := server.URL + "/sessions/" + session.Address + "/pull"

	call := func(method, target, token, body string) (*http.Response, []byte) {
		t.Helper()
		req, _ := http.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		return resp, data
	}
	pullFrom := func(target, body string) pullAnswer {
		t.Helper()
		resp, data := call(http.MethodPost, target, "t", body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("pull %s: %d %s", body, resp.StatusCode, data)
		}
		var answer pullAnswer
		if err := json.Unmarshal(data, &answer); err != nil {
			t.Fatal(err)
		}
		return answer
	}
	pull := func(body string) pullAnswer {
		t.Helper()
		return pullFrom(pullURL, body)
	}

	if resp, _ := call(http.MethodPost, pullURL, "wrong", `{}`); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("a wrong bearer: %d", resp.StatusCode)
	}
	if empty := pull(`{"wait": 0}`); len(empty.Items) != 0 || empty.Cursor != "" {
		t.Errorf("an empty stream: %+v", empty)
	}
	if resp, _ := call(http.MethodPost, pullURL, "t", `{"after": "the beginning"}`); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("a cursor the stream never handed out: %d", resp.StatusCode)
	}

	uri, _ := session.receiver.UploadMedia(session, "foto.jpg", "image/jpeg", []byte("jpeg"))
	batch := batchOf("photo")
	batch.Messages[0].Content = MessageContent{Version: "1", Type: "file", Kind: "image",
		File: &FilePayload{MimeType: "image/jpeg", URI: uri}}
	_ = m.outbox.Deliver(session, batch)
	m.postSessionEvent(session, "disconnected", nil)

	answer := pull(``)
	if len(answer.Items) != 2 || answer.Cursor != answer.Items[1].Cursor {
		t.Fatalf("answer = %+v", answer)
	}
	var got WebhookBatch
	_ = json.Unmarshal(answer.Items[0].Body, &got)
	base, _ := url.Parse(pullURL)
	ref, _ := url.Parse(got.Messages[0].Content.File.URI)
	mediumURL := base.ResolveReference(ref).String()
	if want := server.URL + "/sessions/" + session.Address + "/" + uri; mediumURL != want {
		t.Fatalf("the uri resolves to %s, want %s", mediumURL, want)
	}
	resp, data := call(http.MethodGet, mediumURL, "t", "")
	if resp.StatusCode != http.StatusOK || string(data) != "jpeg" || resp.Header.Get("Content-Type") != "image/jpeg" ||
		!strings.Contains(resp.Header.Get("Content-Disposition"), "foto.jpg") {
		t.Fatalf("medium: %d %q %v", resp.StatusCode, data, resp.Header)
	}

	if one := pull(`{"after": "` + answer.Items[0].Cursor + `", "limit": 5}`); len(one.Items) != 1 || one.Items[0].Type != itemEvent {
		t.Fatalf("after the batch: %+v", one)
	}
	if resp, _ := call(http.MethodGet, mediumURL, "t", ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("a medium whose item was read: %d", resp.StatusCode)
	}

	// The session goes; what it owes is still read, and then its stream is done.
	m.mu.Lock()
	delete(m.sessions, session.key())
	m.mu.Unlock()
	if last := pull(`{"after": "` + answer.Items[0].Cursor + `"}`); len(last.Items) != 1 {
		t.Fatalf("a gone session's owed word: %+v", last)
	}
	if done := pull(`{"after": "` + answer.Cursor + `"}`); len(done.Items) != 0 || done.Cursor != answer.Cursor {
		t.Fatalf("acknowledging the last: %+v", done)
	}
	if resp, _ := call(http.MethodPost, pullURL, "t", `{}`); resp.StatusCode != http.StatusNotFound {
		t.Errorf("a gone session that owes nothing: %d", resp.StatusCode)
	}

	// A number paired again to push: what its pull session left is read first.
	pushed := "5491122222222"
	pushedURL := server.URL + "/sessions/" + pushed + "/pull"
	pushedKey := sessionKey{owner: "org", address: pushed}
	_ = m.stream.PostSessionEvent(SessionEvent{Event: "disconnected", Session: pushedKey.String(), OrganizationID: "org", Address: pushed})
	m.sessions[pushedKey] = &Session{Address: pushed, OrganizationID: "org", Delivery: deliveryPush, receiver: m.openbsp}
	if left := pullFrom(pushedURL, `{}`); len(left.Items) != 1 {
		t.Fatalf("what a pull pairing left before a push one: %+v", left)
	} else if done := pullFrom(pushedURL, `{"after": "`+left.Cursor+`"}`); len(done.Items) != 0 {
		t.Fatalf("acknowledging it: %+v", done)
	}
	if resp, _ := call(http.MethodPost, pushedURL, "t", `{}`); resp.StatusCode != http.StatusConflict {
		t.Errorf("a push session read: %d", resp.StatusCode)
	}
}

// A pairing chooses how its traffic travels: pull names no webhook_url, and needs
// no OPENBSP_URL to fall back to; push needs one or the other.
func TestPairingChoosesItsDelivery(t *testing.T) {
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, log: waLog.Noop}).routes())
	defer server.Close()
	for body, want := range map[string]string{
		`{"organization_id": "org", "delivery": "pull", "webhook_url": "http://x"}`: "names no webhook_url",
		`{"organization_id": "org", "delivery": "pigeon"}`:                          `"push" or "pull"`,
		`{"organization_id": "org"}`:                                                "webhook_url is required",
		`{"organization_id": "org", "delivery": "push"}`:                            "webhook_url is required",
	} {
		req, _ := http.NewRequest(http.MethodPost, server.URL+"/sessions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer t")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(data), want) {
			t.Errorf("%s: %d %s, want 400 saying %s", body, resp.StatusCode, data, want)
		}
	}
}

// A pull session's consumer is reached by nobody, so a relative media_url it
// sends has nothing to resolve against.
func TestARelativeMediaURLNeedsAReceiver(t *testing.T) {
	if _, err := resolveMediaURL(NewStream(nil, waLog.Noop).Base(), "/m/x"); err == nil {
		t.Error("a relative media_url resolved against no receiver")
	}
	if got, err := resolveMediaURL("", "https://cdn.example/x"); err != nil || got != "https://cdn.example/x" {
		t.Errorf("an absolute media_url = %q, %v", got, err)
	}
}
