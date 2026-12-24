package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// cdnWire downloads size bytes for every file, whatever it declared, as far as
// the caller reads: what a session's client does behind mediaTransport.
type cdnWire struct {
	*fakeWire
	size  int64
	rooms []int64 // what each download was to read at most
}

func (w *cdnWire) Download(ctx context.Context, _ whatsmeow.DownloadableMessage) ([]byte, error) {
	read, ok := ctx.Value(mediaReadKey{}).(mediaRead)
	if !ok {
		return nil, errors.New("a download that says nothing of how much it reads")
	}
	room := read.most
	w.rooms = append(w.rooms, room)
	if w.size > room {
		return nil, fmt.Errorf("failed to download media from last host: %w", errOverLimit)
	}
	return make([]byte, w.size), nil
}

func documentFrom(id string, declared uint64) *events.Message {
	return messageFrom(anaJID, id, &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
		Mimetype: proto.String("application/pdf"), FileName: proto.String("contrato.pdf"),
		Caption: proto.String("firmado"), FileLength: proto.Uint64(declared),
	}})
}

// streamMessages are the messages in a stream's batches, in order.
func streamMessages(t *testing.T, s *Stream, session string) []WebhookMessage {
	t.Helper()
	var messages []WebhookMessage
	for after := ""; ; {
		items := readStream(t, s, session, after, 0)
		if len(items) == 0 {
			return messages
		}
		for _, item := range items {
			var batch WebhookBatch
			if item.Type == itemBatch && json.Unmarshal(item.Body, &batch) == nil {
				messages = append(messages, batch.Messages...)
			}
			after = item.Cursor
		}
	}
}

// onlyMessage is the one message the session's stream holds.
func onlyMessage(t *testing.T, m *Manager, session *Session) WebhookMessage {
	t.Helper()
	messages := streamMessages(t, m.stream, session.key().String())
	if len(messages) != 1 {
		t.Fatalf("the stream holds %d messages, want 1", len(messages))
	}
	return messages[0]
}

// wantPlaceholder checks that message arrived without its file: its name and
// caption kept, and why in its status.
func wantPlaceholder(t *testing.T, message WebhookMessage, why string) {
	t.Helper()
	content := message.Content
	if content.Kind != "media_placeholder" || content.Text != "firmado" || content.File == nil ||
		content.File.Name != "contrato.pdf" || content.File.URI != "" {
		t.Errorf("a file not carried arrived as %+v", content)
	}
	if status := fmt.Sprint(message.Status["errors"]); !strings.Contains(status, why) {
		t.Errorf("the placeholder's status says %s, want %q", status, why)
	}
}

// A file its sender declares over the limit is refused before a byte of it is
// read, and the message arrives as a media_placeholder with the reason. Catches a
// document of gigabytes read whole into memory to find that it is too large: a
// message from anybody that takes the process down.
func TestAFileOverTheLimitIsRefusedByTheSizeItDeclares(t *testing.T) {
	m, session, _ := intakeHarness(t)
	wire := &cdnWire{fakeWire: &fakeWire{}}
	m.wire = func(*Session) waWire { return wire }

	if !m.handleEvent(session, documentFrom("D1", 2<<30)) {
		t.Fatal("a message whose file is too large was reported unhandled")
	}
	if len(wire.rooms) != 0 {
		t.Errorf("a file declared over the limit was downloaded %d times", len(wire.rooms))
	}
	wantPlaceholder(t, onlyMessage(t, m, session),
		"store media: a medium of 2147483648 bytes is over the 52428800 the stream keeps")
}

// A file's size is its sender's word: one larger than it declared is still
// carried when it is within the limit, and never read past the limit when it is
// not. Catches the declared size trusted either way: a file of gigabytes that says
// it is small read to its end, or a photo refused because its sender counted it
// wrong.
func TestAFileIsReadToItsLimitWhateverItDeclares(t *testing.T) {
	for name, test := range map[string]struct {
		declared uint64
		size     int64
		rooms    []int64
		carried  bool
	}{
		"as declared":        {declared: 400, size: 400, rooms: []int64{400}, carried: true},
		"declared too small": {declared: 10, size: 400, rooms: []int64{10, STREAM_MEDIA_MAX}, carried: true},
		"undeclared":         {declared: 0, size: 400, rooms: []int64{STREAM_MEDIA_MAX}, carried: true},
		"over the limit":     {declared: 10, size: 2 << 30, rooms: []int64{10, STREAM_MEDIA_MAX}},
	} {
		t.Run(name, func(t *testing.T) {
			m, session, _ := intakeHarness(t)
			wire := &cdnWire{fakeWire: &fakeWire{}, size: test.size}
			m.wire = func(*Session) waWire { return wire }
			if !m.handleEvent(session, documentFrom("D1", test.declared)) {
				t.Fatal("the message was reported unhandled")
			}
			if fmt.Sprint(wire.rooms) != fmt.Sprint(test.rooms) {
				t.Errorf("read at most %v bytes, want %v", wire.rooms, test.rooms)
			}
			message := onlyMessage(t, m, session)
			if !test.carried {
				wantPlaceholder(t, message, "store media: a medium declared as 10 bytes is over the 52428800 the stream keeps")
				return
			}
			if file := message.Content.File; file == nil || file.URI == "" || file.Size != test.size {
				t.Errorf("a file within the limit arrived as %+v, %v", message.Content, message.Status)
			}
		})
	}

	// the client reads a little more than it is to, a seal's length, which a file without one fills
	_, err := download{read: func(context.Context) ([]byte, error) { return make([]byte, 11), nil }}.within(context.Background(), 10)
	if !errors.Is(err, errOverLimit) {
		t.Errorf("a file one byte past its limit: %v", err)
	}
}

// A session's own client reads no more of a file than it is to, whatever the
// server says or does not say of its length, and asks for it once: too large is
// not a failure of the network. Catches the client's reads, which run to the end
// of the answer in memory, left without a limit.
func TestASessionsClientStopsReadingAtTheLimit(t *testing.T) {
	const limit = 1 << 20
	var asked atomic.Int32
	var length atomic.Int64 // what the server sends, -1 without end
	var says atomic.Bool    // and whether it says so first
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		left := length.Load()
		if says.Load() {
			w.Header().Set("Content-Length", fmt.Sprint(left))
		}
		chunk := make([]byte, 64<<10)
		for left != 0 {
			n := int64(len(chunk))
			if left > 0 {
				n = min(n, left)
				left -= n
			}
			if _, err := w.Write(chunk[:n]); err != nil {
				return
			}
		}
	}))
	defer cdn.Close()
	st := openStore(t, t.TempDir()+"/bridge.db")
	client := newClient(st.NewDevice("org"), waLog.Noop)

	for name, test := range map[string]struct {
		length int64
		says   bool
		fits   bool
	}{
		"exactly the limit":          {length: limit + MEDIA_SEAL, says: true, fits: true},
		"exactly the limit, unsaid":  {length: limit + MEDIA_SEAL, fits: true},
		"one past the limit":         {length: limit + MEDIA_SEAL + 1, says: true},
		"one past the limit, unsaid": {length: limit + MEDIA_SEAL + 1},
		"without end":                {length: -1},
	} {
		t.Run(name, func(t *testing.T) {
			asked.Store(0)
			length.Store(test.length)
			says.Store(test.says)
			data, _, err := client.DangerousInternals().DownloadPossiblyEncryptedMediaWithRetries(
				context.WithValue(context.Background(), mediaReadKey{}, mediaRead{most: limit}), cdn.URL, nil)
			if test.fits {
				if err != nil || int64(len(data)) != test.length {
					t.Fatalf("a file of the limit: %d bytes, %v", len(data), err)
				}
				return
			}
			if !errors.Is(err, errOverLimit) {
				t.Errorf("a file past the limit: %d bytes, %v", len(data), err)
			}
			if test.says && len(data) != 0 {
				t.Errorf("%d bytes were read of a file whose server said it is too long", len(data))
			}
			if asked.Load() != 1 {
				t.Errorf("asked for %d times, want once", asked.Load())
			}
		})
	}
}

// A message whose file stops the process (out of memory, killed) is tried again,
// and arrives without the file once it has done so MEDIA_TRIES times: each try is
// in the store before the file is touched. Catches a poison file that stops every
// process that takes its message, for as long as WhatsApp delivers it.
func TestAMessageWhoseFileStopsTheProcessArrivesWithoutIt(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	downloads := 0
	stops := &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) {
		downloads++
		runtime.Goexit() // the process is gone here: nothing after it runs
		return nil, nil
	}}
	poison := documentFrom("D1", 400)

	// one more try than are let through
	handled := false
	for range MEDIA_TRIES + 1 {
		m.wire = func(*Session) waWire { return stops }
		done := make(chan struct{})
		go func() {
			defer close(done)
			handled = m.handleEvent(session, poison)
		}()
		<-done
		if handled {
			break
		}
		m, session = restarted(t, m, mapping)
	}
	if !handled {
		t.Fatalf("the message still stops the process after %d downloads", downloads)
	}
	if downloads != MEDIA_TRIES {
		t.Errorf("the file was touched %d times, want %d", downloads, MEDIA_TRIES)
	}
	wantPlaceholder(t, onlyMessage(t, m, session), "the bridge stopped 3 times while it handled this file")
	if left := rows(t, m, "bridge_intake_tries"); len(left) != 0 {
		t.Errorf("a message written keeps its tries: %v", left)
	}
}

// A file that fails, or is stored, leaves no try behind, so an ordinary failure is
// never taken for a stopped process; and a file whose try cannot be counted is not
// touched, its message left for WhatsApp to deliver again.
func TestOnlyAStoppedProcessLeavesATry(t *testing.T) {
	m, session, _ := intakeHarness(t)
	downloads := 0
	m.wire = func(*Session) waWire {
		return &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) {
			if downloads++; downloads == 1 {
				return nil, whatsmeow.ErrMediaDownloadFailedWith410
			}
			return []byte("%PDF"), nil
		}}
	}
	for _, id := range []string{"D1", "D2"} {
		if !m.handleEvent(session, documentFrom(id, 4)) {
			t.Fatalf("%s was reported unhandled", id)
		}
		if left := rows(t, m, "bridge_intake_tries"); len(left) != 0 {
			t.Errorf("after %s the tries kept are %v", id, left)
		}
	}

	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_intake_tries
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	downloads = 0
	if m.handleEvent(session, documentFrom("D3", 4)) || downloads != 0 {
		t.Errorf("a file whose try could not be counted was downloaded %d times, its message handled", downloads)
	}
}

// A file that waits for its room, before its first try or between two, was not touched:
// a process that stops meanwhile did not stop over it, and the message arrives with it
// however often that happens. Catches the try counted before the wait: three restarts
// of a busy bridge, and a file nobody read was given up on.
func TestAFileThatWaitsIsNotTried(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	setFor(t, &carryBudget, carryBudget)
	wire := &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) { return []byte("%PDF"), nil }}
	for range MEDIA_TRIES + 1 {
		carryBudget = &budget{small: newLane(CARRY_SMALL), large: newLane(CARRY_LARGE)} // the next process's
		empty := filled(t, carryBudget.small)
		m.wire = func(*Session) waWire { return wire }
		waiting := doing(func() { m.handleEvent(session, documentFrom("D1", 4)) })
		time.Sleep(50 * time.Millisecond)
		if tried := rows(t, m, "bridge_intake_tries"); len(tried) != 0 {
			t.Errorf("a file that waits has the tries %v", tried)
		}
		stopped := m
		m, session = restarted(t, m, mapping)
		_, _ = stopped.store.DB.Exec(`create trigger stopped before insert on bridge_stream begin select raise(abort, 'stopped'); end`)
		empty()
		<-waiting
		_, _ = stopped.store.DB.Exec(`drop trigger stopped`)
		_, _ = stopped.store.DB.Exec(`delete from bridge_intake_tries`) // the message's own, that the trigger failed
	}
	m.wire = func(*Session) waWire { return wire }
	m.handleEvent(session, documentFrom("D1", 4))
	if file := onlyMessage(t, m, session).Content.File; file == nil || file.Size != 4 {
		t.Errorf("the file arrived as %+v", file)
	}
}

// A file that stalls is not touched between its tries, and the times the process
// stopped over it are remembered through them. Catches a file that stalls first and
// then stops the process, each time as if it were the first.
func TestAFileThatStallsKeepsItsTries(t *testing.T) {
	m, session, _ := intakeHarness(t)
	setFor(t, &DOWNLOAD_RETRY, []time.Duration{time.Millisecond, time.Millisecond})
	key := session.key().String()
	if _, err := m.countTry(key, mediaTry("D1")); err != nil { // the process stopped over it once
		t.Fatal(err)
	}
	var held []string // the tries counted, each time it is read
	m.wire = func(*Session) waWire {
		return &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) {
			held = append(held, fmt.Sprint(rows(t, m, "bridge_intake_tries")))
			return nil, errStalled
		}}
	}
	handled(t, m, session, documentFrom("D1", 4))
	if len(held) != 3 || held[0] != held[1] || held[1] != held[2] || !strings.Contains(held[0], "media D1 2 ") {
		t.Errorf("read with %v counted, want the second try each time", held)
	}
	if left := rows(t, m, "bridge_intake_tries"); len(left) != 0 {
		t.Errorf("%v is left of a message that arrived", left)
	}
}

// A message is lost once when its device is replaced, whether the process stopped
// over its file, the store refused it, or both.
func TestAMessageLeftWithItsFilesTryIsLostOnce(t *testing.T) {
	m, session, _ := intakeHarness(t)
	key := session.key().String()
	for _, id := range []string{"D1", mediaTry("D1"), mediaTry("D2"), "D3"} {
		if _, err := m.countTry(key, id); err != nil {
			t.Fatal(err)
		}
	}
	if lost, err := m.unwrittenLoss(context.Background(), key); err != nil || lost.count != 3 {
		t.Errorf("D1, D2 and D3 are %d messages lost (%v)", lost.count, err)
	}
}

// Files handled at once, over any number of sessions, never add up to more than
// the bridge holds in memory: the ones that do not fit wait, and all are carried.
func TestFilesHandledAtOnceFitInMemory(t *testing.T) {
	m, session, _ := intakeHarness(t)
	var mu sync.Mutex
	var now, most int64
	m.wire = func(*Session) waWire {
		return &fakeWire{download: func(source whatsmeow.DownloadableMessage) ([]byte, error) {
			size := int64(source.(*waE2E.DocumentMessage).GetFileLength())
			mu.Lock()
			now += size
			most = max(most, now)
			mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			mu.Lock()
			now -= size
			mu.Unlock()
			return []byte("%PDF"), nil
		}}
	}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			if !m.handleEvent(session, documentFrom(fmt.Sprintf("D%d", i), STREAM_MEDIA_MAX)) {
				t.Errorf("D%d was reported unhandled", i)
			}
		})
	}
	wg.Wait()
	if most*FILE_COPIES > CARRY_LARGE {
		t.Errorf("%d bytes of files were handled at once, over the %d that fit", most, CARRY_LARGE/FILE_COPIES)
	}
	if got := len(streamMessages(t, m.stream, session.key().String())); got != 20 {
		t.Errorf("%d of 20 messages arrived", got)
	}
}

// A history sync's try is in the store before it is fetched, so one that stops the
// process as it is imported is let go with a gap after INTAKE_TRIES, without being
// fetched again. Catches the try counted only once the import came back.
func TestAHistorySyncThatStopsTheProcessIsLetGo(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	for _, statement := range []string{
		`create table seen (tries integer)`,
		`create trigger seen after insert on bridge_stream begin
			insert into seen select tries from bridge_history_pending; end`,
	} {
		if _, err := m.store.DB.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	if !m.handleEvent(session, historySyncEvent(t, "HS1", roomAt)) {
		t.Fatal("the history sync was reported unhandled")
	}
	awaitImport(t, m.store)
	var counted int
	if err := m.store.DB.QueryRow(`select min(tries) from seen`).Scan(&counted); err != nil || counted != 1 {
		t.Errorf("a history sync was imported with %d tries counted (%v), want 1", counted, err)
	}

	// the process stopped in its last try at another
	m.mu.Lock()
	delete(m.sessions, session.key())
	m.mu.Unlock()
	m.handleEvent(session, historySyncEvent(t, "HS2", roomAt, roomAt.Add(time.Minute)))
	if _, err := m.store.DB.Exec(`update bridge_history_pending set tries = $1`, INTAKE_TRIES); err != nil {
		t.Fatal(err)
	}
	before := len(readStream(t, m.stream, session.key().String(), "", 0))
	next, again := restarted(t, m, mapping)
	next.importHistory(again)
	awaitImport(t, m.store)
	items := readStream(t, next.stream, again.key().String(), "", 0)[before:]
	if len(items) != 1 {
		t.Fatalf("a history sync that stops the process posted %d items, want its gap alone", len(items))
	}
	if gap := gapOf(t, items[0]); gap["cause"] != gapIntake {
		t.Errorf("the gap says %v", gap)
	}
}

// A history sync that waits for its room was not tried either, and is imported however
// often the process stops meanwhile. Catches the try counted before the wait: a sync of
// another session's that stops the process took the ones behind it along.
func TestAHistorySyncThatWaitsIsNotTried(t *testing.T) {
	m, session, _ := intakeHarness(t)
	empty := filled(t, historyLane)
	m.handleEvent(session, historySyncEvent(t, "HS1", roomAt))
	time.Sleep(50 * time.Millisecond)
	var tries int
	if err := m.store.DB.QueryRow(`select tries from bridge_history_pending`).Scan(&tries); err != nil || tries != 0 {
		t.Errorf("a history sync that waits has %d tries (%v)", tries, err)
	}
	empty()
	awaitImport(t, m.store)
	if got := len(streamMessages(t, m.stream, session.key().String())); got != 1 {
		t.Errorf("%d messages imported, want 1", got)
	}
}

// A history sync that fails before there is room for it was tried all the same: it is
// let go with a gap after INTAKE_TRIES. Catches one tried for ever, and every sync
// behind it with it.
func TestAHistorySyncThatFailsBeforeItsRoomIsLetGo(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	m.mu.Lock()
	delete(m.sessions, session.key()) // kept, and not imported yet
	m.mu.Unlock()
	m.handleEvent(session, historySyncEvent(t, "HS1", roomAt))
	if _, err := m.store.DB.Exec(`update bridge_history_pending set notification = $1`, []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	next, again := restarted(t, m, mapping)
	next.intakeBackoff = []time.Duration{time.Millisecond}
	next.importHistory(again)
	awaitImport(t, m.store)
	if words := wordsOf(t, next.stream, again.key().String()); fmt.Sprint(words) != "[gap/org/intake]" {
		t.Errorf("the stream says %v, want the gap", words)
	}
}

// A history sync whose try the store will not count is left as it was, for the next
// connection. Catches one tried uncounted, which could stop the process without end,
// or the try it never had taken back from it.
func TestAHistorySyncWhoseTryIsNotCountedIsLeft(t *testing.T) {
	m, session, _ := intakeHarness(t)
	m.mu.Lock()
	delete(m.sessions, session.key()) // kept, and not imported yet
	m.mu.Unlock()
	m.handleEvent(session, historySyncEvent(t, "HS1", roomAt))
	m.mu.Lock()
	m.sessions[session.key()] = session
	m.mu.Unlock()
	for _, statement := range []struct {
		sql  string
		left string
	}{
		{`create trigger refuse before update on bridge_history_pending when new.tries > 0
			begin select raise(abort, 'refused'); end`, "[0]"},
		{`drop trigger refuse`, "[]"},
	} {
		if _, err := m.store.DB.Exec(statement.sql); err != nil {
			t.Fatal(err)
		}
		m.importPending(session)
		var left []int
		for _, row := range rows(t, m, "bridge_history_pending") {
			var tries int
			if err := m.store.DB.QueryRow(`select tries from bridge_history_pending where id = $1`, row[0]).Scan(&tries); err != nil {
				t.Fatal(err)
			}
			left = append(left, tries)
		}
		if posted := len(streamMessages(t, m.stream, session.key().String())); fmt.Sprint(left) != statement.left || (posted > 0) != (len(left) == 0) {
			t.Errorf("%.20s: left with the tries %v, and %d messages posted", statement.sql, left, posted)
		}
	}
}

// HISTORY_MAX_MB is the largest history sync imported and what the ones imported at
// once add up to: what the bridge needs in memory for them follows from it alone.
func TestHistorySyncsAreImportedUpToTheLimit(t *testing.T) {
	setFor(t, &HISTORY_MAX, HISTORY_MAX)
	setFor(t, &historyLane, historyLane)
	importUpTo(1)
	if historyLane.size != 1<<20 {
		t.Errorf("syncs of %d bytes are imported at once, over the limit", historyLane.size)
	}
	m, session, _ := intakeHarness(t)
	sync := waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum()}
	sync.Conversations = []*waHistorySync.Conversation{{ID: proto.String(anaJID.String()), Name: proto.String(strings.Repeat("a", 1<<20))}}
	row := &pendingHistory{}
	proto.Merge(&row.notif, inlineHistory(t, "HS1", &sync).Message.ProtocolMessage.HistorySyncNotification)
	if _, _, err := m.fetchHistory(context.Background(), session, row); err == nil || !strings.Contains(err.Error(), "inflates to more than the 1048576") {
		t.Errorf("a sync past the limit: %v", err)
	}
	importUpTo(DEFAULT_HISTORY_MAX_MB)
	if historyLane.size != HISTORY_MEMORY || HISTORY_MAX != 128<<20 {
		t.Errorf("by default syncs of %d bytes are imported, %d at once", HISTORY_MAX, historyLane.size)
	}
	_, held, err := m.fetchHistory(context.Background(), session, row)
	if err != nil {
		t.Errorf("the same sync, within the limit: %v", err)
	}
	held.leave()
}

// A history sync that inflates past HISTORY_MAX is refused without being kept in
// memory. Catches a few kilobytes of blob inflated to gigabytes.
func TestAHistorySyncIsInflatedToItsLimit(t *testing.T) {
	var blob bytes.Buffer
	w, _ := zlib.NewWriterLevel(&blob, zlib.BestSpeed)
	if _, err := io.CopyN(w, zeros{}, HISTORY_MAX+1); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()

	m, session, _ := intakeHarness(t)
	row := &pendingHistory{}
	row.notif.InitialHistBootstrapInlinePayload = blob.Bytes()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, held, err := m.fetchHistory(context.Background(), session, row)
	held.leave()
	runtime.ReadMemStats(&after)
	if err == nil || !strings.Contains(err.Error(), "inflates to more than") {
		t.Errorf("a history sync past the limit: %v", err)
	}
	if used := after.TotalAlloc - before.TotalAlloc; used > 1<<20 {
		t.Errorf("refusing it took %d bytes", used)
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// A profile picture is read to its limit, whoever serves it.
func TestAPictureIsReadToItsLimit(t *testing.T) {
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(w, zeros{})
	}))
	defer cdn.Close()
	wire := &fakeWire{
		onWhatsApp: func(phones []string) ([]types.IsOnWhatsAppResponse, error) {
			return []types.IsOnWhatsAppResponse{{Query: phones[0], IsIn: true, JID: types.NewJID(phones[0][1:], types.DefaultUserServer)}}, nil
		},
		picture: func(types.JID, *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
			return &types.ProfilePictureInfo{URL: cdn.URL, ID: "1"}, nil
		},
	}
	_, session, server, _ := readServer(t, wire)
	resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/people/5491166660200/picture", "", "")
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(data), "a picture of more than") {
		t.Errorf("a picture without end: %d, %d bytes", resp.StatusCode, len(data))
	}
}
