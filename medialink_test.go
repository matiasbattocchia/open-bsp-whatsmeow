package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// fileTo is a file dispatch into a group, its bytes at link.
func fileTo(uri, link string) string {
	return `{"type": "message", "media_url": "` + link + `", "record": {"id": "msg_82", "conversation_address": "120363000000000001@g.us",
		"content": {"type": "file", "kind": "document", "file": {"uri": "` + uri + `", "mime_type": "application/pdf", "name": "a.pdf", "size": 3}}}}`
}

// A caller that sends a file again signs a new link to it: under the same key it is
// the same send, fetched from the new link. Another file is another body. Catches the
// link taken for part of what is sent: a try that never went out could not be made
// again, refused as another body's key.
func TestAFileSentAgainWithANewLinkIsTheSameSend(t *testing.T) {
	var fetched []string
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetched = append(fetched, r.URL.RawQuery)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer storage.Close()
	_, session, server, _ := readServer(t, &fakeWire{})
	path := "/sessions/" + session.key().String() + "/dispatch"

	for _, signature := range []string{"sig=1", "sig=2"} {
		resp, data := dispatchCall(t, server, path, "2", "k-1", fileTo("files/a", storage.URL+"/a?"+signature))
		if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != "unavailable" {
			t.Errorf("the file at %s: %d %s", signature, resp.StatusCode, data)
		}
	}
	if fmt.Sprint(fetched) != "[sig=1 sig=2]" {
		t.Errorf("fetched %v, want the link of each try", fetched)
	}
	resp, data := dispatchCall(t, server, path, "2", "k-1", fileTo("files/b", storage.URL+"/b?sig=3"))
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusUnprocessableEntity || code != "key_reused" {
		t.Errorf("another file under the key: %d %s", resp.StatusCode, data)
	}
}

// v0.4.0 kept the hash of the whole body, its link with it. A key it answered is
// answered still, a text's and a file's, and nothing is sent twice for the upgrade;
// and a text's hash is what it was, so v0.4.0 put back knows the keys kept since. The
// hashes here are v0.4.0's own, of these bodies. Catches every key of the last 24
// hours refused as another body's, by the link left out of the hash or by a field
// added to what is hashed.
func TestAKeyV040AnsweredIsAnsweredStill(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []types.MessageID
	)
	wire := &fakeWire{}
	wire.send = sentBy(&ids, &mu)
	m, session, server, _ := readServer(t, wire)
	path := "/sessions/" + session.key().String() + "/dispatch"
	kept := func(key string) (hash string) {
		if err := m.store.DB.QueryRow(`select body_hash from bridge_dispatches where idem_key = $1`, key).Scan(&hash); err != nil {
			t.Fatal(err)
		}
		return hash
	}
	for key, sent := range map[string]struct{ body, byV040 string }{
		"text": {textTo("See you at 5"), "6abce2e431bae57f9a1b9de12cfe93597c3977b4d801583310a757440f76eaca"},
		"file": {fileTo("files/a", "https://storage.example/a?sig=1"), "d12ec8425ca99cb2966f20d0609351bf2a55c92592aeccdc9623af63ca391c00"},
	} {
		if _, err := m.store.DB.Exec(`
			insert into bridge_dispatches (session, idem_key, body_hash, state, status, content_type, answer, at)
			values ($1, $2, $3, $4, 200, 'application/json', '{"status":"sent"}', $5)`,
			session.key().String(), key, sent.byV040, keyAnswered, time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
		resp, data := dispatchCall(t, server, path, "2", key, sent.body)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Idempotent-Replayed") != "true" {
			t.Errorf("the %s v0.4.0 sent, sent again: %d %s", key, resp.StatusCode, data)
		}
	}
	if n := wire.asked("SendMessage"); n != 0 {
		t.Errorf("%d message(s) sent twice", n)
	}

	if resp, data := dispatchCall(t, server, path, "2", "since", textTo("See you at 6")); resp.StatusCode != http.StatusOK {
		t.Fatalf("a text: %d %s", resp.StatusCode, data)
	}
	if kept("since") != "99bfcdeded30497eabba20166d4c9705ea3bed5e1d1029d1a26efec998292e40" {
		t.Error("a text's key is kept under a hash v0.4.0 does not know")
	}
}

// A storage that takes the request and says nothing, or stops halfway, gives the
// dispatch back, and so does a caller that hangs up. Catches a fetch with no end: its
// key answered 409 in_flight to every try until the process ended.
func TestAStorageThatHangsDoesNotHoldTheDispatch(t *testing.T) {
	let := make(chan struct{})
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/halfway" {
			w.Header().Set("Content-Length", "1000")
			_, _ = w.Write([]byte("some"))
			w.(http.Flusher).Flush()
		}
		select {
		case <-let:
		case <-r.Context().Done():
		}
	}))
	defer storage.Close()
	defer close(let)
	for _, path := range []string{"/silent", "/halfway"} {
		start := time.Now()
		_, _, status, err := fetchMedia(context.Background(), storage.URL+path, 1000, 100*time.Millisecond)
		if err == nil || status != http.StatusServiceUnavailable || !strings.Contains(err.Error(), "took over") {
			t.Errorf("%s: %d %v", path, status, err)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("%s held the dispatch %s", path, took)
		}
	}
}

// The caller that hangs up ends the fetch its dispatch was waiting for.
func TestACallerThatHangsUpEndsTheFetch(t *testing.T) {
	asked, ended := make(chan struct{}), make(chan struct{})
	storage := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(asked)
		select {
		case <-r.Context().Done():
			close(ended)
		case <-time.After(3 * time.Second):
		}
	}))
	defer storage.Close()
	_, session, server, _ := readServer(t, &fakeWire{})
	ctx, hangUp := context.WithCancel(context.Background())
	defer hangUp()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/sessions/"+session.key().String()+"/dispatch",
		strings.NewReader(fileTo("files/a", storage.URL+"/a")))
	req.Header.Set("Authorization", "Bearer t")
	go func() {
		<-asked
		hangUp()
	}()
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Error("the caller is gone and its file is still being fetched")
	}
}

// saidLog keeps what a log is told, whatever its level.
type saidLog struct {
	waLog.Logger
	mu   *sync.Mutex
	said *strings.Builder
}

func (l saidLog) say(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(l.said, msg+"\n", args...)
}
func (l saidLog) Errorf(msg string, args ...any) { l.say(msg, args...) }
func (l saidLog) Warnf(msg string, args ...any)  { l.say(msg, args...) }

// A signed link opens the file to whoever reads it: a dispatch that could not fetch it
// says why, and the link neither in its answer nor in the log nor in what its key
// keeps. Catches net/http's errors, which quote the address they failed on.
func TestAFetchThatFailsDoesNotSayTheLink(t *testing.T) {
	m, session := pullHarness(t)
	m.wire = func(*Session) waWire { return &fakeWire{} }
	log := saidLog{Logger: waLog.Noop, mu: &sync.Mutex{}, said: &strings.Builder{}}
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: log}).routes())
	defer server.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "/%zz?token=SECRET")
		w.WriteHeader(http.StatusFound)
	}))
	defer bad.Close()
	gone := httptest.NewServer(nil)
	gone.Close()

	for name, tc := range map[string]struct {
		link   string
		status int
	}{
		"nothing listens":        {gone.URL + "/ingest/media/SECRET?token=SECRET", http.StatusServiceUnavailable},
		"a scheme of its own":    {"gopher://storage/SECRET", http.StatusServiceUnavailable},
		"redirected to nonsense": {bad.URL + "/SECRET", http.StatusServiceUnavailable},
		"relative":               {"ingest/media/SECRET", http.StatusUnprocessableEntity},
		"no address":             {"http://storage:SECRET%zz/SECRET", http.StatusUnprocessableEntity},
	} {
		resp, data := dispatchCall(t, server, "/sessions/"+session.key().String()+"/dispatch", "2", name, fileTo("files/a", tc.link))
		if resp.StatusCode != tc.status {
			t.Errorf("%s: %d %s, want %d", name, resp.StatusCode, data, tc.status)
		}
		if strings.Contains(string(data), "SECRET") {
			t.Errorf("%s: the answer says the link: %s", name, data)
		}
	}
	if said := log.said.String(); strings.Contains(said, "SECRET") || !strings.Contains(said, "fetch media") {
		t.Errorf("the log says:\n%s", said)
	}
	if kept := fmt.Sprintf("%s", rows(t, m, "bridge_dispatches")); strings.Contains(kept, "SECRET") {
		t.Errorf("the keys keep the link: %s", kept)
	}
}
