package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

const ownNumber = "5491100000009"

// intakeHarness is a manager holding one pull session on a linked device, as a
// restart brings it back, and the mapping that names it.
func intakeHarness(t *testing.T) (*Manager, *Session, SessionMapping) {
	t.Helper()
	m, _ := pullHarness(t)
	device := linkedDevice(t, m.store, ownNumber, 1)
	mapping := SessionMapping{DeviceJID: device.ID.String(), OrganizationID: "org", Address: ownNumber, Delivery: deliveryPull}
	if err := m.store.SaveMapping(context.Background(), mapping); err != nil {
		t.Fatal(err)
	}
	return m, m.register(device, &mapping), mapping
}

// restarted is the next process on m's store: a manager with nothing in memory,
// holding the session the mapping names again.
func restarted(t *testing.T, m *Manager, mapping SessionMapping) (*Manager, *Session) {
	t.Helper()
	next := &Manager{
		store: m.store, openbsp: m.openbsp, log: waLog.Noop, sessions: map[sessionKey]*Session{},
		outbox: NewOutbox(m.store.DB, m.openbsp, waLog.Noop), stream: NewStream(m.store.DB, waLog.Noop),
	}
	t.Cleanup(next.outbox.Close)
	device, err := m.store.Container.GetDevice(context.Background(), types.NewADJID(ownNumber, 0, 1))
	if err != nil || device == nil {
		t.Fatalf("GetDevice: %v %v", device, err)
	}
	if err := next.loadIntakeTries(context.Background()); err != nil {
		t.Fatal(err)
	}
	return next, next.register(device, &mapping)
}

// failInserts has the store refuse every stream row whose payload holds marker, as
// a full disk or a row the store will never take does.
func failInserts(t *testing.T, st *Store, marker string) func() {
	t.Helper()
	if _, err := st.DB.Exec(`create trigger refuse before insert on bridge_stream
		when new.payload like '%` + marker + `%' begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	return func() {
		if _, err := st.DB.Exec(`drop trigger refuse`); err != nil {
			t.Fatal(err)
		}
	}
}

func textFrom(id, text string) *events.Message {
	return messageFrom(anaJID, id, &waE2E.Message{Conversation: proto.String(text)})
}

// streamIDs are the external ids of the messages in a stream's batches, in order.
func streamIDs(t *testing.T, s *Stream, session string) []string {
	t.Helper()
	var ids []string
	for _, item := range readStream(t, s, session, "", 0) {
		var batch WebhookBatch
		if item.Type == itemBatch && json.Unmarshal(item.Body, &batch) == nil {
			for _, message := range batch.Messages {
				ids = append(ids, message.ExternalID)
			}
		}
	}
	return ids
}

// A message whose write fails is reported unhandled, so WhatsApp is never told it
// arrived and whatsmeow keeps its plaintext to replay; the replay writes it once.
// Catches a failed write logged and the message acknowledged anyway, gone.
func TestAMessageNotWrittenIsLeftForItsReplay(t *testing.T) {
	m, session, _ := intakeHarness(t)
	if !session.Client.EnableDecryptedEventBuffer {
		t.Fatal("the client keeps no decrypted message to replay: a failed write loses it")
	}
	key := session.key().String()

	restore := failInserts(t, m.store, "")
	if m.handleEvent(session, textFrom("M1", "hola")) {
		t.Fatal("a message the stream refused was reported handled")
	}
	restore()
	if ids := streamIDs(t, m.stream, key); len(ids) != 0 {
		t.Fatalf("a failed write left %v", ids)
	}

	if !m.handleEvent(session, textFrom("M1", "hola")) {
		t.Fatal("the replay, written, was reported unhandled")
	}
	if ids := streamIDs(t, m.stream, key); len(ids) != 1 || !strings.HasSuffix(ids[0], ".M1") {
		t.Fatalf("after the replay the stream holds %v, want M1 once", ids)
	}
	var tries int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_intake_tries`).Scan(&tries); err != nil || tries != 0 {
		t.Errorf("a written message's tries are kept: %d (%v)", tries, err)
	}
}

// A message that can never be written is let go on its fifth try, the count kept
// across a restart, with a gap of cause intake that names its chat. Catches a
// poison message owed forever, its plaintext at rest in the buffer, when every
// replay comes with a restart that forgets the count.
func TestAMessageNeverWrittenIsLetGoWithAGap(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	failInserts(t, m.store, "POISON")
	poison := textFrom("P1", "POISON")

	for try := 1; try <= 2; try++ {
		if m.handleEvent(session, poison) {
			t.Fatalf("try %d was reported handled", try)
		}
	}
	m, session = restarted(t, m, mapping)
	for try := 3; try <= 4; try++ {
		if m.handleEvent(session, poison) {
			t.Fatalf("try %d was reported handled", try)
		}
	}
	if !m.handleEvent(session, poison) {
		t.Fatal("the fifth try is let go, and reported handled")
	}

	items := readStream(t, m.stream, session.key().String(), "", 0)
	if len(items) != 1 {
		t.Fatalf("the stream holds %+v, want the gap alone", items)
	}
	gap := gapOf(t, items[0])
	if gap["cause"] != gapIntake || gap["count"] != float64(1) ||
		!strings.Contains(string(items[0].Body), `"chats":["`+anaJID.User+`"]`) {
		t.Errorf("the gap says %v", gap)
	}
	var tries int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_intake_tries`).Scan(&tries); err != nil || tries != 0 {
		t.Errorf("a message let go keeps its tries: %d (%v)", tries, err)
	}
}

// A handler that panics on a message reports it unhandled: whatsmeow takes a
// panic for a success, and would acknowledge a message nothing was written of.
func TestAMessageWhoseHandlingPanicsIsNotAcknowledged(t *testing.T) {
	m, session, _ := intakeHarness(t)
	client := session.Client
	session.Client = nil // postMessage reads the chat's marks through it
	defer func() { session.Client = client }()
	if m.handleEvent(session, textFrom("X1", "hola")) {
		t.Fatal("a message whose handling panicked was reported handled")
	}
}

// The offline queue held while it drains is written as it arrives, so a process
// that stops mid-drain loses none of it: the next one posts it as one batch
// before it connects. Catches the queue held in memory, lost with the process.
func TestARestartMidDrainStillDeliversTheHeldMessages(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	session.beginDrain()
	for _, id := range []string{"Q1", "Q2"} {
		if !m.handleEvent(session, textFrom(id, "en la cola")) {
			t.Fatalf("held message %s reported unhandled", id)
		}
	}
	if ids := streamIDs(t, m.stream, session.key().String()); len(ids) != 0 {
		t.Fatalf("held messages reached the stream mid-drain: %v", ids)
	}

	next, again := restarted(t, m, mapping)
	if err := next.flushOffline(again); err != nil { // what Start does before it connects
		t.Fatal(err)
	}
	items := readStream(t, next.stream, again.key().String(), "", 0)
	var batch WebhookBatch
	if len(items) != 1 || json.Unmarshal(items[0].Body, &batch) != nil || len(batch.Messages) != 2 ||
		!strings.HasSuffix(batch.Messages[0].ExternalID, ".Q1") || !strings.HasSuffix(batch.Messages[1].ExternalID, ".Q2") {
		t.Fatalf("after the restart the stream holds %+v, want Q1 and Q2 as one batch", items)
	}
	var held int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_held`).Scan(&held); err != nil || held != 0 {
		t.Errorf("%d held row(s) stay after their release (%v)", held, err)
	}
}

// historySyncEvent is the message the account's own phone sends a history sync
// in, the sync carried inline, holding messages of Ana's chat at the given times.
func historySyncEvent(t *testing.T, id string, at ...time.Time) *events.Message {
	t.Helper()
	conversation := &waHistorySync.Conversation{ID: proto.String(anaJID.String())}
	for i, when := range at {
		conversation.Messages = append(conversation.Messages, &waHistorySync.HistorySyncMsg{Message: &waWeb.WebMessageInfo{
			Key: &waCommon.MessageKey{
				RemoteJID: proto.String(anaJID.String()), FromMe: proto.Bool(false),
				ID: proto.String("H" + string(rune('1'+i))),
			},
			MessageTimestamp: proto.Uint64(uint64(when.Unix())),
			Message:          &waE2E.Message{Conversation: proto.String("antes")},
		}})
	}
	return inlineHistory(t, id, &waHistorySync.HistorySync{
		SyncType:      waHistorySync.HistorySync_RECENT.Enum(),
		Conversations: []*waHistorySync.Conversation{conversation},
	})
}

// inlineHistory is the message the account's own phone sends sync in, carried
// inline.
func inlineHistory(t *testing.T, id string, sync *waHistorySync.HistorySync) *events.Message {
	t.Helper()
	blob, err := proto.Marshal(sync)
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	w := zlib.NewWriter(&compressed)
	_, _ = w.Write(blob)
	_ = w.Close()

	own := types.NewJID(ownNumber, types.DefaultUserServer)
	return &events.Message{
		Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: own, Sender: own, IsFromMe: true}, ID: id, Timestamp: roomAt},
		Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_HISTORY_SYNC_NOTIFICATION.Enum(),
			HistorySyncNotification: &waE2E.HistorySyncNotification{
				SyncType:                          waE2E.HistorySyncType_RECENT.Enum(),
				InitialHistBootstrapInlinePayload: compressed.Bytes(),
			},
		}},
	}
}

// awaitImport waits until no history sync is kept for import.
func awaitImport(t *testing.T, st *Store) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		var kept int
		if err := st.DB.QueryRow(`select count(*) from bridge_history_pending`).Scan(&kept); err == nil && kept == 0 {
			return
		}
	}
	t.Fatal("the kept history sync was never imported")
}

// A history sync is kept, with the history its pairing asked for, before the
// message carrying it is acknowledged; a process that stops before importing it
// leaves it to the next, which posts what the pairing asked, and no more.
// Catches the import that ran after the receipt with nothing kept, lost to a
// restart, and a restart that forgets the pairing's ask.
func TestAHistorySyncIsKeptBeforeItIsAcknowledged(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	session.history = HistoryAsk{Since: roomAt.Add(-24 * time.Hour)}
	// the first process stops before it imports: it no longer holds the session
	m.mu.Lock()
	delete(m.sessions, session.key())
	m.mu.Unlock()

	if !m.handleEvent(session, historySyncEvent(t, "HS1", roomAt.Add(-48*time.Hour), roomAt.Add(-time.Hour))) {
		t.Fatal("a history sync kept for import was reported unhandled")
	}
	var kept int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_history_pending`).Scan(&kept); err != nil || kept != 1 {
		t.Fatalf("the history sync was acknowledged with %d kept (%v)", kept, err)
	}

	next, again := restarted(t, m, mapping)
	next.importHistory(again) // what its connection does
	awaitImport(t, m.store)
	ids := streamIDs(t, next.stream, again.key().String())
	if len(ids) != 1 || !strings.HasSuffix(ids[0], ".H2") {
		t.Fatalf("the next process posted %v, want H2 alone: H1 predates the pairing's ask", ids)
	}
}

// warnHook is a log that hands each warning to warned.
type warnHook struct {
	waLog.Logger
	warned func(string)
}

func (l warnHook) Warnf(msg string, args ...any) { l.warned(fmt.Sprintf(msg, args...)) }

// After a write fails, the session reconnects once the store takes writes again,
// so WhatsApp delivers what it holds now rather than at some later connection:
// never while the store still refuses, and once for the recovery however many
// writes failed. Catches a message owed until the next reconnect, days away, and
// a reconnect per failure, which would loop.
func TestAFailedWriteReconnectsOnceWhenTheStoreTakesWritesAgain(t *testing.T) {
	m, session, _ := intakeHarness(t)
	var dials atomic.Int32
	m.connect = func(*Session) error { dials.Add(1); return nil }
	m.redelivery = 5 * time.Millisecond

	restore := failInserts(t, m.store, "")
	for _, id := range []string{"M1", "M2", "M1"} {
		if m.handleEvent(session, textFrom(id, "hola")) {
			t.Fatalf("%s was reported handled, the store refusing it", id)
		}
	}
	time.Sleep(20 * m.redelivery)
	if n := dials.Load(); n != 0 {
		t.Fatalf("reconnected %d time(s) while the store still refused", n)
	}

	restore()
	for deadline := time.Now().Add(5 * time.Second); dials.Load() == 0 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
	}
	time.Sleep(20 * m.redelivery)
	if n := dials.Load(); n != 1 {
		t.Fatalf("reconnected %d time(s) for one recovery, want 1", n)
	}
	if !m.handleEvent(session, textFrom("M1", "hola")) {
		t.Fatal("the redelivered message was reported unhandled")
	}
	if items := readStream(t, m.stream, session.key().String(), "", 0); len(items) != 1 {
		t.Errorf("the store's probe left %d item(s), want the message alone", len(items))
	}
}

// A receipt is acknowledged to WhatsApp before the handler runs, so a write
// that fails is tried again in the process: once the store takes it, it is
// written; when it never does, a gap of cause intake names its chat and how many
// lines were lost. Catches a receipt lost in silence.
func TestAReceiptNotWrittenIsTriedAgainThenSaidWithAGap(t *testing.T) {
	m, session, _ := intakeHarness(t)
	m.ackedRetry = []time.Duration{time.Millisecond, time.Millisecond}
	key := session.key().String()
	receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: anaJID, Sender: anaJID},
		MessageIDs: []types.MessageID{"M1", "M2"}, Timestamp: roomAt, Type: types.ReceiptTypeRead}

	restore := failInserts(t, m.store, "")
	m.log = warnHook{Logger: waLog.Noop, warned: func(string) { restore(); restore = func() {} }}
	if !m.handleEvent(session, receipt) {
		t.Fatal("a receipt was reported unhandled: nothing would bring it back")
	}
	items := readStream(t, m.stream, key, "", 0)
	var batch WebhookBatch
	if len(items) != 1 || json.Unmarshal(items[0].Body, &batch) != nil || len(batch.Statuses) != 2 {
		t.Fatalf("a receipt the store took on its second try left %+v", items)
	}

	m.log = waLog.Noop
	failInserts(t, m.store, `"statuses"`)
	if !m.handleEvent(session, receipt) {
		t.Fatal("a lost receipt was reported unhandled")
	}
	items = readStream(t, m.stream, key, items[0].Cursor, 0)
	if len(items) != 1 {
		t.Fatalf("a receipt never written left %+v, want its gap", items)
	}
	if gap := gapOf(t, items[0]); gap["cause"] != gapIntake || gap["count"] != float64(2) ||
		!strings.Contains(string(items[0].Body), `"chats":["`+anaJID.User+`"]`) {
		t.Errorf("the gap says %s", items[0].Body)
	}
}

// A call, a change to the account's view of a chat and a block are acknowledged
// to WhatsApp whatever the handler answers, as a receipt is: a line whose write
// fails is tried again in the process, the ended call still remembered for it,
// and one that never writes is said with a gap naming its chat. Catches these
// lines lost in silence, and a call forgotten before its line is written.
func TestACallViewOrBlockLineNotWrittenIsTriedAgainThenSaidWithAGap(t *testing.T) {
	m, session, _ := intakeHarness(t)
	m.ackedRetry = []time.Duration{time.Millisecond, time.Millisecond}
	key := session.key().String()
	call := func(id string) (offer, end *types.BasicCallMeta) {
		meta := types.BasicCallMeta{From: anaJID, CallCreator: anaJID, CallID: id, Timestamp: roomAt}
		ended := meta
		ended.Timestamp = roomAt.Add(30 * time.Second)
		return &meta, &ended
	}

	offer, end := call("c1")
	handled(t, m, session, &events.CallOffer{BasicCallMeta: *offer})
	restore := failInserts(t, m.store, "")
	m.log = warnHook{Logger: waLog.Noop, warned: func(string) { restore(); restore = func() {} }}
	handled(t, m, session, &events.CallTerminate{BasicCallMeta: *end})
	items := readStream(t, m.stream, key, "", 0)
	var batch WebhookBatch
	if len(items) != 1 || json.Unmarshal(items[0].Body, &batch) != nil || len(batch.Rooms) != 1 ||
		batch.Rooms[0].Call == nil || batch.Rooms[0].Call.State != "missed" {
		t.Fatalf("a call's line the store took on its second try left %+v", items)
	}

	m.log = waLog.Noop
	failInserts(t, m.store, `"rooms"`)
	offer, end = call("c2")
	handled(t, m, session, &events.CallOffer{BasicCallMeta: *offer}, &events.CallTerminate{BasicCallMeta: *end},
		&events.Archive{JID: bobJID, Timestamp: roomAt, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}},
		&events.Blocklist{Changes: []events.BlocklistChange{{JID: bobJID, Action: events.BlocklistChangeActionBlock}}})
	items = readStream(t, m.stream, key, items[0].Cursor, 0)
	if len(items) != 3 {
		t.Fatalf("a call, a view and a block never written left %d item(s), want a gap each", len(items))
	}
	for i, chat := range []string{anaJID.User, bobJID.User, bobJID.User} {
		if gap := gapOf(t, items[i]); gap["cause"] != gapIntake || gap["count"] != float64(1) ||
			!strings.Contains(string(items[i].Body), `"chats":["`+chat+`"]`) {
			t.Errorf("gap %d says %s, want %s's line", i, items[i].Body, chat)
		}
	}
}

// The gap for room lines that never wrote counts and names only the lines the
// rule admits: a block of an ignored chat beside an admitted one is one line lost,
// in the admitted chat. Catches a gap naming a chat its consumer turned away.
func TestAnIntakeGapNamesNoChatTheRuleRefuses(t *testing.T) {
	carol := types.NewJID("5491100000003", types.DefaultUserServer)
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "all", "ignore": ["`+carol.User+`"]}`)
	m.ackedRetry = []time.Duration{time.Millisecond}

	failInserts(t, m.store, `"rooms"`)
	handled(t, m, session, &events.Blocklist{Changes: []events.BlocklistChange{
		{JID: carol, Action: events.BlocklistChangeActionBlock},
		{JID: bobJID, Action: events.BlocklistChangeActionBlock},
	}})
	gaps := 0
	for _, item := range readStream(t, m.stream, session.key().String(), "", 0) {
		if item.Type != itemEvent {
			continue
		}
		gaps++
		if gap := gapOf(t, item); gap["count"] != float64(1) ||
			!strings.Contains(string(item.Body), `"chats":["`+bobJID.User+`"]`) {
			t.Errorf("the gap says %s, want Bob's line alone", item.Body)
		}
	}
	if gaps != 1 {
		t.Errorf("%d gap(s), want 1", gaps)
	}
}

// A history sync let go after its tries says what it held: the chats of the
// conversations the rule admits, how many of their messages, and when they were
// sent; a refused conversation is no loss. Catches a gap naming any chat and no
// count, which sends a consumer re-reading every chat it has.
func TestAHistorySyncLetGoNamesItsChatsAndCount(t *testing.T) {
	m, session, _ := intakeHarness(t)
	m.intakeBackoff = []time.Duration{time.Millisecond}
	if err := m.store.SaveFilter(context.Background(), session.key().String(),
		ruleOf(t, `{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`"]}`), nil); err != nil {
		t.Fatal(err)
	}
	failInserts(t, m.store, "antes")

	if !m.handleEvent(session, inlineHistory(t, "HS1", historyOf(anaJID, bobJID))) {
		t.Fatal("the history sync was reported unhandled")
	}
	awaitImport(t, m.store)
	items := traffic(t, readStream(t, m.stream, session.key().String(), "", 0))
	if len(items) != 1 {
		t.Fatalf("the stream holds %+v, want the gap alone", items)
	}
	gap := gapOf(t, items[0])
	sent := roomAt.Add(-time.Hour).UTC().Format(time.RFC3339)
	if gap["cause"] != gapIntake || gap["count"] != float64(1) || gap["from"] != sent || gap["to"] != sent ||
		!strings.Contains(string(items[0].Body), `"chats":["`+anaJID.User+`"]`) {
		t.Errorf("the gap says %s", items[0].Body)
	}
}
