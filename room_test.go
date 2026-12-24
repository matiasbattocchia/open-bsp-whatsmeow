package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// TestMain checks that every test gave back the room its files had: what one path keeps
// by mistake, a bridge runs out of.
func TestMain(m *testing.M) {
	code := m.Run()
	for name, l := range map[string]*lane{
		"small files carried": carryBudget.small, "large files carried": carryBudget.large,
		"small files read": readBudget.small, "large files read": readBudget.large, "history syncs": historyLane,
	} {
		if held := used(l); held != 0 {
			fmt.Printf("%d bytes of room for %s were never given back\n", held, name)
			code = 1
		}
	}
	os.Exit(code)
}

// setFor sets a variable for one test.
func setFor[T any](t *testing.T, variable *T, value T) {
	t.Helper()
	before := *variable
	*variable = value
	t.Cleanup(func() { *variable = before })
}

// filled takes all of a lane, as other sessions' files do, and answers what lets them
// go, once.
func filled(t *testing.T, l *lane) (empty func()) {
	t.Helper()
	held, err := l.hold(context.Background(), l.size, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(held.leave)
	return held.leave
}

// used answers how much of a lane is held.
func used(l *lane) int64 {
	free := int64(0)
	for step := l.size; step > 0; step /= 2 {
		for l.memory.TryAcquire(step) {
			free += step
		}
	}
	l.memory.Release(free)
	return l.size - free
}

// waits answers whether done stays open for a moment, and then, once empty is called,
// closes.
func waits(t *testing.T, what string, done <-chan struct{}, empty func()) {
	t.Helper()
	select {
	case <-done:
		t.Errorf("%s did not wait for room", what)
	case <-time.After(100 * time.Millisecond):
	}
	empty()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s still waits, and there is room", what)
	}
}

// doing runs f and answers a channel closed once it is done.
func doing(f func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	return done
}

// cdnClient is a wire that downloads each file, whatever it is, from url with the
// session's own client, as far as whatsmeow does.
type cdnClient struct {
	*fakeWire
	client *whatsmeow.Client
	url    string
}

func (w *cdnClient) Download(ctx context.Context, _ whatsmeow.DownloadableMessage) ([]byte, error) {
	data, _, err := w.client.DangerousInternals().DownloadPossiblyEncryptedMediaWithRetries(ctx, w.url, nil)
	return data, err
}

// stallingCDN sends the first stalls requests a little of the file and nothing more,
// until the test ends, and the ones after it the whole.
func stallingCDN(t *testing.T, stalls int32, file []byte) (url string, asked *atomic.Int32) {
	t.Helper()
	asked = &atomic.Int32{}
	over := make(chan struct{})
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(file)))
		if asked.Add(1) > stalls {
			_, _ = w.Write(file)
			return
		}
		_, _ = w.Write(file[:1])
		w.(http.Flusher).Flush()
		select {
		case <-over:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(cdn.Close)
	t.Cleanup(func() { close(over) })
	return cdn.URL, asked
}

// A lane is served in the order it is asked, so a large file is not passed over by the
// ones that would fit before it; and a small file has a lane of its own, where no large
// one is waited for. Catches the two starving each other: a photo behind a video that
// does not fit yet, or a video that photos never let in.
func TestAFileWaitsForItsOwnKindAlone(t *testing.T) {
	ctx := context.Background()
	files := &budget{small: newLane(CARRY_SMALL), large: newLane(CARRY_LARGE)}
	first, err := files.hold(ctx, 60<<20, "")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var order []string
	take := func(name string, size int64) <-chan struct{} {
		return doing(func() {
			held, err := files.hold(ctx, size, "")
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			held.leave()
		})
	}
	large := take("large", 90<<20) // does not fit beside the first
	time.Sleep(50 * time.Millisecond)
	fits := take("fits", 20<<20) // would, and came after
	time.Sleep(50 * time.Millisecond)
	select {
	case <-take("small", SMALL_FILE):
	case <-time.After(5 * time.Second):
		t.Fatal("a small file waits for a large one to fit")
	}
	waits(t, "a large file", large, first.leave)
	<-fits
	if got := strings.Join(order, " "); got != "small large fits" {
		t.Errorf("the files were let in as %q", got)
	}
	if used(files.small) != 0 || used(files.large) != 0 {
		t.Errorf("%d and %d bytes are held by nobody", used(files.small), used(files.large))
	}
}

// Every way a file comes into memory waits for its budget, and gives it back: a file
// downloaded, one sent, a profile's picture, a picture read through the bridge, a file
// read off the stream and a history sync. Catches any one of them left out: enough of
// it at once takes the process down.
func TestEveryFileHasItsRoom(t *testing.T) {
	file := []byte("%PDF")
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(file)))
		_, _ = w.Write(file)
	}))
	defer cdn.Close()
	wire := &fakeWire{
		onWhatsApp: func(phones []string) ([]types.IsOnWhatsAppResponse, error) {
			return []types.IsOnWhatsAppResponse{{Query: phones[0], IsIn: true, JID: types.NewJID(phones[0][1:], types.DefaultUserServer)}}, nil
		},
		picture: func(types.JID, *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
			return &types.ProfilePictureInfo{URL: cdn.URL, ID: "1"}, nil
		},
		download: func(whatsmeow.DownloadableMessage) ([]byte, error) { return file, nil },
	}
	m, session, server, _ := readServer(t, wire)
	linked := linkedDevice(t, m.store, session.Address, 1)
	session.Client = newClient(linked, waLog.Noop)
	uri, err := m.stream.UploadMedia(session, "a.pdf", "application/pdf", file)
	if err != nil {
		t.Fatal(err)
	}
	base := "/sessions/" + session.key().String()
	read := func(path string) func(*testing.T) {
		return func(t *testing.T) {
			if resp, data := contractCall(t, server, http.MethodGet, base+path, "", ""); resp.StatusCode != http.StatusOK || !bytes.Equal(data, file) {
				t.Errorf("%s: %d %q", path, resp.StatusCode, data)
			}
		}
	}
	for name, test := range map[string]struct {
		lane *lane
		take func(t *testing.T)
	}{
		"a file downloaded": {carryBudget.small, func(t *testing.T) {
			if !m.handleEvent(session, documentFrom("D1", 4)) {
				t.Error("the message was reported unhandled")
			}
		}},
		"a large file downloaded": {carryBudget.large, func(t *testing.T) {
			if !m.handleEvent(session, documentFrom("D2", SMALL_FILE+1)) {
				t.Error("the message was reported unhandled")
			}
		}},
		"a file sent": {carryBudget.small, func(t *testing.T) {
			data, held, _, err := fetchMedia(context.Background(), cdn.URL, 1000, time.Minute)
			if err != nil || !bytes.Equal(data, file) || used(carryBudget.small) == 0 {
				t.Errorf("%q, holding %d bytes (%v)", data, used(carryBudget.small), err)
			}
			held.leave()
		}},
		"a profile's picture": {carryBudget.small, func(t *testing.T) {
			person := queuedPerson{address: anaJID.User, jid: anaJID}
			if uri := m.pictureOf(context.Background(), session, person, "1"); uri == "" {
				t.Error("no picture")
			}
		}},
		"a picture read through the bridge": {readBudget.small, read("/people/5491166660200/picture")},
		"a file read off the stream":        {readBudget.small, read("/" + uri)},
		"a history sync": {historyLane, func(t *testing.T) {
			row := &pendingHistory{}
			proto.Merge(&row.notif, historySyncEvent(t, "HS1", roomAt).Message.ProtocolMessage.HistorySyncNotification)
			data, held, err := m.fetchHistory(context.Background(), session, row)
			if err != nil || len(data.GetConversations()) != 1 || used(historyLane) == 0 {
				t.Errorf("%v, holding %d bytes (%v)", data, used(historyLane), err)
			}
			held.leave()
		}},
	} {
		t.Run(name, func(t *testing.T) {
			empty := filled(t, test.lane)
			waits(t, name, doing(func() { test.take(t) }), empty)
			if held := used(test.lane); held != 0 {
				t.Errorf("%d bytes of room are still held", held)
			}
		})
	}
}

// What handles a file may panic, on a file made to: its room is given back all the
// same. Catches a few of them, each let go in its turn, and no room left for anybody.
func TestAFileThatPanicsGivesItsRoomBack(t *testing.T) {
	m, session, _ := intakeHarness(t)
	m.wire = func(*Session) waWire {
		return &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) { panic("made to") }}
	}
	if m.handleEvent(session, documentFrom("D1", 4)) {
		t.Error("a message that panicked was reported handled")
	}
	func() {
		defer func() { _ = recover() }()
		row := &pendingHistory{}
		proto.Merge(&row.notif, historySyncEvent(t, "HS1", roomAt).Message.ProtocolMessage.HistorySyncNotification)
		_, _, err := m.fetchHistory(context.Background(), &Session{Address: ownNumber}, row)
		t.Errorf("a session with no client read a history sync: %v", err)
	}()
	if used(carryBudget.small) != 0 || used(historyLane) != 0 {
		t.Errorf("%d bytes of files and %d of history are held by nobody", used(carryBudget.small), used(historyLane))
	}
}

// What a reader asks off the stream never waits behind the files being downloaded.
// Catches the one queue for both: a download that stalls held every session's reads
// until their clients gave up, and what they gave up on is gone once acknowledged.
func TestAReadNeverWaitsBehindDownloads(t *testing.T) {
	m, session, server, _ := readServer(t, &fakeWire{})
	filled(t, carryBudget.small)
	filled(t, carryBudget.large)
	filled(t, historyLane)
	uri, err := m.stream.UploadMedia(session, "a.pdf", "application/pdf", make([]byte, SMALL_FILE+1))
	if err != nil {
		t.Fatal(err)
	}
	done := doing(func() {
		resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/"+uri, "", "")
		if resp.StatusCode != http.StatusOK || len(data) != SMALL_FILE+1 {
			t.Errorf("the file: %d, %d bytes", resp.StatusCode, len(data))
		}
	})
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a file read off the stream waits for the ones being downloaded")
	}
}

// A download whose bytes stop coming gives its room back and is asked for again, and
// its message arrives with the file; one that never comes back arrives without it, as
// one that fails does. Catches a connection that stays open and says nothing holding
// its room, and its session, for good.
func TestADownloadThatStallsIsAskedForAgain(t *testing.T) {
	setFor(t, &DOWNLOAD_STALL, 50*time.Millisecond)
	setFor(t, &DOWNLOAD_RETRY, []time.Duration{time.Millisecond, time.Millisecond})
	for name, test := range map[string]struct {
		stalls  int32
		asked   int32
		carried bool
	}{
		"once":     {stalls: 1, asked: 2, carried: true},
		"for good": {stalls: 100, asked: 3},
	} {
		t.Run(name, func(t *testing.T) {
			m, session, _ := intakeHarness(t)
			url, asked := stallingCDN(t, test.stalls, []byte("%PDF"))
			m.wire = func(*Session) waWire { return &cdnClient{&fakeWire{}, session.Client, url} }
			if !m.handleEvent(session, documentFrom("D1", 4)) {
				t.Fatal("the message was reported unhandled")
			}
			if asked.Load() != test.asked {
				t.Errorf("asked for %d times, want %d", asked.Load(), test.asked)
			}
			if message := onlyMessage(t, m, session); !test.carried {
				wantPlaceholder(t, message, "download media: the transfer stalled: nothing moved for 50ms")
			} else if file := message.Content.File; file == nil || file.Size != 4 {
				t.Errorf("the file asked for again arrived as %+v, %v", message.Content, message.Status)
			}
			if used(carryBudget.small) != 0 || len(rows(t, m, "bridge_intake_tries")) != 0 {
				t.Errorf("%d bytes and the tries %v are left", used(carryBudget.small), rows(t, m, "bridge_intake_tries"))
			}
		})
	}
}

// Between two tries a download that stalled holds no room: the files that wait go
// first.
func TestADownloadThatStalledLetsTheOthersGoFirst(t *testing.T) {
	setFor(t, &DOWNLOAD_STALL, 50*time.Millisecond)
	setFor(t, &DOWNLOAD_RETRY, []time.Duration{500 * time.Millisecond})
	m, session, _ := intakeHarness(t)
	setFor(t, &carryBudget, &budget{small: newLane(8), large: newLane(8)}) // one of them at once
	url, _ := stallingCDN(t, 1, []byte("%PDF"))
	m.wire = func(*Session) waWire { return &cdnClient{&fakeWire{}, session.Client, url} }
	stalled := doing(func() { m.handleEvent(session, documentFrom("D1", 4)) })
	for deadline := time.Now().Add(5 * time.Second); used(carryBudget.small) == 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	select {
	case <-stalled:
		t.Error("the one that stalled went first")
	case <-doing(func() {
		if held, err := carryBudget.hold(context.Background(), 4, ""); err == nil {
			held.leave()
		}
	}):
	case <-time.After(5 * time.Second):
		t.Error("a file waits for a download that stalled")
	}
	<-stalled
	if file := onlyMessage(t, m, session).Content.File; file == nil || file.Size != 4 {
		t.Errorf("the file that stalled arrived as %+v", file)
	}
}

// A download that is slow, and comes, is carried however long it takes. Catches a time
// for the whole of a file, which a large one on a slow link does not make.
func TestASlowDownloadIsCarried(t *testing.T) {
	setFor(t, &DOWNLOAD_STALL, 200*time.Millisecond)
	setFor(t, &DOWNLOAD_PATIENCE, 300*time.Millisecond)
	setFor(t, &DOWNLOAD_RETRY, nil)
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range 20 {
			_, _ = w.Write([]byte("%"))
			w.(http.Flusher).Flush()
			time.Sleep(40 * time.Millisecond)
		}
	}))
	defer cdn.Close()
	m, session, _ := intakeHarness(t)
	m.wire = func(*Session) waWire { return &cdnClient{&fakeWire{}, session.Client, cdn.URL} }
	m.handleEvent(session, documentFrom("D1", 20))
	if message := onlyMessage(t, m, session); message.Content.File == nil || message.Content.File.Size != 20 {
		t.Errorf("a slow file arrived as %+v, %v", message.Content, message.Status)
	}
}

// A server that takes the request and sends nothing, before its answer or in the middle
// of it, is asked once and not again: the client goes on to the next one. And a
// download that waits for something else, the servers' names or a server that asked to
// come back later, ends as well. Catches five tries at a server that is gone, the room
// held through them all.
func TestAStalledServerIsAskedOnce(t *testing.T) {
	setFor(t, &DOWNLOAD_STALL, 50*time.Millisecond)
	var asked atomic.Int32
	over := make(chan struct{})
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		switch r.URL.Path {
		case "/later":
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case "/halfway":
			_, _ = w.Write([]byte("%P"))
			w.(http.Flusher).Flush()
		}
		select {
		case <-over:
		case <-r.Context().Done():
		}
	}))
	defer cdn.Close()
	defer close(over)
	client := newClient(openStore(t, t.TempDir()+"/bridge.db").NewDevice("org"), waLog.Noop)
	for path, patience := range map[string]time.Duration{
		"/silent": 5 * time.Second, "/halfway": 5 * time.Second, // the client's own next try comes after one
		"/later": 300 * time.Millisecond,
	} {
		setFor(t, &DOWNLOAD_PATIENCE, patience)
		asked.Store(0)
		start := time.Now()
		_, err := download{read: func(ctx context.Context) ([]byte, error) {
			data, _, err := client.DangerousInternals().DownloadPossiblyEncryptedMediaWithRetries(ctx, cdn.URL+path, nil)
			return data, err
		}}.within(context.Background(), 1000)
		if !errors.Is(err, errStalled) || asked.Load() != 1 {
			t.Errorf("%s: asked %d times, %v", path, asked.Load(), err)
		}
		if took := time.Since(start); took > 3*time.Second {
			t.Errorf("%s took %s", path, took)
		}
	}
}

// Pictures whose answer WhatsApp has yet to give, or whose server has, hold no room.
// Catches the room of the largest picture held for each while WhatsApp is asked: a
// dozen of them, and nothing else goes.
func TestAPictureTakesItsRoomOnceItIsAnswered(t *testing.T) {
	m, session, _ := intakeHarness(t)
	asked, answer := make(chan struct{}, 2), make(chan struct{})
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked <- struct{}{}
		<-answer
		_, _ = w.Write([]byte("jpeg"))
	}))
	defer cdn.Close()
	m.wire = func(*Session) waWire {
		return &fakeWire{picture: func(types.JID, *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
			asked <- struct{}{}
			<-answer
			return &types.ProfilePictureInfo{URL: cdn.URL, ID: "1"}, nil
		}}
	}
	uri := ""
	done := doing(func() {
		uri = m.pictureOf(context.Background(), session, queuedPerson{address: anaJID.User, jid: anaJID}, "1")
	})
	for _, whom := range []string{"WhatsApp", "the picture's server"} {
		<-asked
		if used(carryBudget.small) != 0 || used(carryBudget.large) != 0 {
			t.Errorf("a picture holds room while %s is asked", whom)
		}
		answer <- struct{}{}
	}
	<-done
	if uri == "" {
		t.Error("the picture was not kept")
	}
}

// A picture's server has its time to answer and to send, and the wait for room between
// the two is not its. Catches a server that says nothing asked for ever, and a picture
// given up on because other files had the room.
func TestAPictureIsGivenUpOnWhenItsServerIsLate(t *testing.T) {
	setFor(t, &PICTURE_TIMEOUT, 50*time.Millisecond)
	files := &budget{small: newLane(CARRY_SMALL), large: newLane(CARRY_LARGE)}
	over := make(chan struct{})
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "4")
		switch r.URL.Path {
		case "/halfway":
			_, _ = w.Write([]byte("jp"))
			w.(http.Flusher).Flush()
		case "/sent":
			_, _ = w.Write([]byte("jpeg"))
			return
		}
		<-over
	}))
	defer cdn.Close()
	defer close(over)
	for _, path := range []string{"/silent", "/halfway"} {
		var err error
		select {
		case <-doing(func() { _, _, _, err = downloadPicture(context.Background(), cdn.URL+path, files) }):
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: still waited for", path)
		}
		if err == nil || !strings.Contains(err.Error(), "a picture took over") {
			t.Errorf("%s: %v", path, err)
		}
	}

	empty := filled(t, files.small)
	var data []byte
	var held *room
	var err error
	waits(t, "a picture", doing(func() { data, _, held, err = downloadPicture(context.Background(), cdn.URL+"/sent", files) }), empty)
	if err != nil || string(data) != "jpeg" {
		t.Errorf("a picture that waited for its room: %q %v", data, err)
	}
	held.leave()
	if used(files.small) != 0 {
		t.Errorf("%d bytes are held by nobody", used(files.small))
	}
}

// One receiver's files take half of a lane at most, whatever it does with them, and
// half of their room while it is handed them. Catches a receiver that takes minutes
// over each file holding all the room there is, for every other session's.
func TestAReceiverHoldsHalfOfALane(t *testing.T) {
	ctx := context.Background()
	files := &budget{small: newLane(CARRY_SMALL), large: newLane(CARRY_LARGE)}
	var slow []*room
	for range 2 {
		held, err := files.hold(ctx, 50<<20, "https://slow.example")
		if err != nil {
			t.Fatal(err)
		}
		held.keep(50 << 20)
		slow = append(slow, held)
	}
	third := doing(func() {
		if held, err := files.hold(ctx, 50<<20, "https://slow.example"); err == nil {
			held.leave()
		}
	})
	select {
	case <-doing(func() {
		if held, err := files.hold(ctx, 50<<20, "https://other.example"); err == nil {
			held.leave()
		}
	}):
	case <-time.After(5 * time.Second):
		t.Fatal("a file for one receiver waits for another's")
	}
	waits(t, "a slow receiver's third file", third, slow[0].leave)
	slow[1].leave()
	if used(files.large) != 0 {
		t.Errorf("%d bytes are held by nobody", used(files.large))
	}

	// a wait given up on keeps nothing of the receiver's half
	empty := filled(t, files.large)
	gone, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if _, err := files.hold(gone, 50<<20, "https://slow.example"); err == nil {
		t.Error("a file has room in a lane that is full")
	}
	empty()
	if !files.large.shares["https://slow.example"].TryAcquire(files.large.size / 2) {
		t.Error("a file that waits no more holds its receiver's share")
	}
}

// A push session's file holds the room of its bytes alone while its receiver takes
// them, and the receiver is known by its address.
func TestAFilePostedIsThereOnce(t *testing.T) {
	var held, shares int64
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			t.Error(err)
		}
		held, shares = used(carryBudget.small), int64(len(carryBudget.small.shares))
		_, _ = w.Write([]byte(`{"uri": "internal://media/1"}`))
	}))
	defer receiver.Close()
	setFor(t, &carryBudget, &budget{small: newLane(CARRY_SMALL), large: newLane(CARRY_LARGE)})
	m, session, _ := intakeHarness(t)
	session.receiver, session.Delivery = m.openbsp.at(receiver.URL), deliveryPush
	m.wire = func(*Session) waWire {
		return &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) { return []byte("%PDF"), nil }}
	}
	media := &inboundMedia{source: documentFrom("D1", 1000).Message.DocumentMessage, kind: "document", mime: "application/pdf", size: 1000}
	uri, size, err := m.carryMedium(session, "D1", media)
	if err != nil || uri != "internal://media/1" || size != 4 {
		t.Fatalf("carried as %q, %d bytes: %v", uri, size, err)
	}
	if held != 4 || shares != 1 {
		t.Errorf("%d bytes held of a file of 4 while it was posted, for %d receivers", held, shares)
	}
	if used(carryBudget.small) != 0 {
		t.Errorf("%d bytes are still held", used(carryBudget.small))
	}
}

// stuckListener is a receiver that takes a connection and reads nothing of it.
func stuckListener(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
		}
	}()
	return "http://" + listener.Addr().String()
}

// A receiver that takes nothing of a file is let go, and so is WhatsApp when a file is
// sent; one that is slow, and takes it, has its time. Catches a receiver's five minutes
// held by one that is gone.
func TestAnUploadNobodyTakesEnds(t *testing.T) {
	setFor(t, &UPLOAD_STALL, 200*time.Millisecond)
	file := make([]byte, 16<<20) // more than the connection's buffers hold
	ended := func(whom string, start time.Time, err error) {
		t.Helper()
		if !errors.Is(err, errStalled) || time.Since(start) > 10*time.Second {
			t.Errorf("%s: %v, after %s", whom, err, time.Since(start))
		}
	}
	session := &Session{Address: ownNumber}
	start := time.Now()
	_, err := NewOpenBSP(&Config{OpenBSPURL: stuckListener(t)}).UploadMedia(session, "a.pdf", "application/pdf", file)
	ended("a receiver", start, err)
	start = time.Now()
	resp, err := newMediaHTTP().Post(stuckListener(t), "application/pdf", bytes.NewReader(file))
	if err == nil {
		resp.Body.Close()
	}
	ended("WhatsApp", start, err)

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for buf := make([]byte, 1<<20); ; time.Sleep(30 * time.Millisecond) {
			if _, err := io.ReadFull(r.Body, buf); err != nil {
				break
			}
		}
		time.Sleep(300 * time.Millisecond) // it stores the file before it answers
		_, _ = w.Write([]byte(`{"uri": "internal://media/1"}`))
	}))
	defer slow.Close()
	if uri, err := NewOpenBSP(&Config{OpenBSPURL: slow.URL}).UploadMedia(session, "a.pdf", "application/pdf", file); err != nil || uri == "" {
		t.Errorf("a slow receiver: %q %v", uri, err)
	}
}

// A reader that stops reading its file, or takes too long over the whole of it, is let
// go, and the room with it; one that reads slowly has the file, there once while it
// does. Catches a reader's connection holding the room of its file for as long as it
// stays open.
func TestAReaderThatStopsIsLetGo(t *testing.T) {
	m, session, server, _ := readServer(t, &fakeWire{})
	uri, err := m.stream.UploadMedia(session, "a.pdf", "application/pdf", make([]byte, 16<<20))
	if err != nil {
		t.Fatal(err)
	}
	ask := func(t *testing.T) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, server.URL+"/sessions/"+session.key().String()+"/"+uri, nil)
		req.Header.Set("Authorization", "Bearer t")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}
	let := func(t *testing.T) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); used(readBudget.large) != 0; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the room is held by a reader that is not reading")
			}
		}
	}
	slowly := func(resp *http.Response) (read int64) {
		for {
			n, err := io.CopyN(io.Discard, resp.Body, 1<<20)
			if read += n; err != nil {
				return read
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	t.Run("one that stops", func(t *testing.T) {
		setFor(t, &READ_STALL, 200*time.Millisecond)
		ask(t)
		if held := used(readBudget.large); held > 16<<20 {
			t.Errorf("%d bytes are held for a file of %d that is being read", held, 16<<20)
		}
		let(t)
	})
	t.Run("one that is slow", func(t *testing.T) {
		setFor(t, &READ_STALL, 200*time.Millisecond)
		if read := slowly(ask(t)); read != 16<<20 {
			t.Errorf("it read %d bytes of %d", read, 16<<20)
		}
		let(t)
	})
	t.Run("one that never ends", func(t *testing.T) {
		setFor(t, &FILE_READ_TIMEOUT, 200*time.Millisecond)
		if read := slowly(ask(t)); read == 16<<20 {
			t.Error("it has the whole file, past its time")
		}
		let(t)
	})
}
