package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Intake is the moment WhatsApp hands the bridge a message, decrypted. whatsmeow
// keeps the plaintext in its decrypted-event buffer (whatsmeow_event_buffer) and
// tells WhatsApp it has the message only once the handler reports it handled, so
// the handler reports that only once the item is written: to the stream, the
// outbox, the offline hold or the kept history. A write that fails leaves the
// message unacknowledged and its plaintext in the buffer; WhatsApp delivers it
// again, on the next connection, and whatsmeow replays it from the buffer
// without decrypting twice. Nothing waits in memory alone.
//
// A message that is never written, however often it comes back (its conversion
// panics, the store refuses its row), is let go after INTAKE_TRIES, with a gap
// of cause "intake" that names its chat, so it is not owed forever.

// INTAKE_TRIES is how many times one message is tried before it is let go.
const INTAKE_TRIES = 5

// INTAKE_BACKOFF is the wait before a kept history sync is tried again, by tries
// already failed; the last rung repeats.
var INTAKE_BACKOFF = []time.Duration{
	10 * time.Second,
	30 * time.Second,
	time.Minute,
	5 * time.Minute,
}

// historyWait is INTAKE_BACKOFF's rung for a kept history sync that failed this
// many tries, or the manager's own ladder when it has one.
func (m *Manager) historyWait(failed int) time.Duration {
	ladder := INTAKE_BACKOFF
	if len(m.intakeBackoff) > 0 {
		ladder = m.intakeBackoff
	}
	return ladder[min(failed, len(ladder)-1)]
}

// INTAKE_TRIES_KEPT is how long a message's failed tries are remembered: past it
// WhatsApp holds no message for a device, so none comes back.
const INTAKE_TRIES_KEPT = 14 * 24 * time.Hour

// intakeTries is which messages failed and are owed another try, by session key
// and message id: a success then forgets the tries kept in the store. Loaded at
// start, as a replay may come to the next process.
type intakeTries struct {
	mu      sync.Mutex
	failing map[string]bool
}

func triesKey(session, id string) string {
	return session + " " + id
}

func (t *intakeTries) note(session, id string, failing bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failing == nil {
		t.failing = make(map[string]bool)
	}
	if failing {
		t.failing[triesKey(session, id)] = true
	} else {
		delete(t.failing, triesKey(session, id))
	}
}

func (t *intakeTries) failed(session, id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failing[triesKey(session, id)]
}

// loadIntakeTries reads the messages a previous process failed to write, past
// those WhatsApp will not deliver again.
func (m *Manager) loadIntakeTries(ctx context.Context) error {
	if _, err := m.store.DB.ExecContext(ctx, `
		delete from bridge_intake_tries where at < $1`,
		time.Now().Add(-INTAKE_TRIES_KEPT).UnixMilli()); err != nil {
		return err
	}
	rows, err := m.store.DB.QueryContext(ctx, `select address, message_id from bridge_intake_tries`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var session, id string
		if err := rows.Scan(&session, &id); err != nil {
			return err
		}
		m.tries.note(session, id, true)
	}
	return rows.Err()
}

// handleEvent is whatsmeow's handler. It answers whether the event is handled,
// which for a message is whether WhatsApp hears that it was received: only once
// what the message says is written, or once it is let go with a gap. An event
// left unhandled is owed again by WhatsApp on the session's next connection,
// which comes once the store takes writes again (owesRedelivery).
//
// What a device hears while its pairing is being saved waits: until then it is no
// one's, and it would be dropped as heard by a session still pairing.
func (m *Manager) handleEvent(session *Session, evt any) bool {
	session.settled()
	handled := m.handled(session, evt)
	if !handled {
		m.owesRedelivery(session)
	}
	return handled
}

func (m *Manager) handled(session *Session, evt any) bool {
	err := m.handleSafely(session, evt)
	message, ok := evt.(*events.Message)
	if !ok {
		if err == nil {
			return true
		}
		if lost, acked := m.ackedBefore(session, evt); acked {
			return m.retryAcked(session, evt, err, lost)
		}
		m.log.Errorf("Handle %T for %s failed: %v", evt, session.key(), err)
		return false
	}

	key, id := session.key().String(), message.Info.ID
	if errors.Is(err, errUnjudged) {
		// nothing is wrong with the message: it waits for its rule, uncounted
		m.log.Errorf("Message %s for %s held back until its rule reads: %v", id, key, err)
		return false
	}
	if err == nil {
		m.forgetTry(key, id)
		m.forgetTry(key, mediaTry(id))
		return true
	}

	tries, terr := m.countTry(key, id)
	if terr != nil {
		m.log.Errorf("Message %s for %s not written, left for WhatsApp to deliver again: %v (its try not counted: %v)",
			id, key, err, terr)
		return false
	}
	if tries < INTAKE_TRIES {
		m.log.Errorf("Message %s for %s not written (try %d of %d), left for WhatsApp to deliver again: %v",
			id, key, tries, INTAKE_TRIES, err)
		return false
	}

	at := message.Info.Timestamp
	if at.IsZero() {
		at = time.Now()
	}
	lost := loss{from: at, to: at, count: 1}
	if chat := conversationOf(session, message.Info.MessageSource); chat != "" {
		lost.chat(chat)
	} else {
		lost.anyChat = true
	}
	if gerr := m.writeGap(session, lost.extra(gapIntake)); gerr != nil {
		m.log.Errorf("Message %s for %s failed %d times, and its gap with it: %v", id, key, tries, gerr)
		return false
	}
	m.log.Errorf("Message %s for %s failed %d times, let go with a gap: %v", id, key, tries, err)
	m.forgetTry(key, id)
	m.forgetTry(key, mediaTry(id))
	return true
}

// countTry counts one more try at id, a message's or its file's (mediaTry), and
// answers how many there have been.
func (m *Manager) countTry(session, id string) (tries int, err error) {
	if err := m.store.DB.QueryRow(`
		insert into bridge_intake_tries (address, message_id, tries, at) values ($1, $2, 1, $3)
		on conflict (address, message_id) do update set tries = bridge_intake_tries.tries + 1
		returning tries`,
		session, id, time.Now().UnixMilli()).Scan(&tries); err != nil {
		return 0, err
	}
	m.tries.note(session, id, true)
	return tries, nil
}

// forgetTry forgets the tries counted at id, if there were any.
func (m *Manager) forgetTry(session, id string) {
	if !m.tries.failed(session, id) {
		return
	}
	if _, err := m.store.DB.Exec(`
		delete from bridge_intake_tries where address = $1 and message_id = $2`, session, id); err != nil {
		m.log.Warnf("Forget the tries of message %s for %s failed: %v", id, session, err)
		return
	}
	m.tries.note(session, id, false)
}

// uncountTry takes back the last try counted at id, which was none.
func (m *Manager) uncountTry(session, id string) {
	taken, err := m.store.DB.Exec(`
		update bridge_intake_tries set tries = tries - 1
		where address = $1 and message_id = $2 and tries > 1`, session, id)
	if err != nil {
		m.log.Warnf("Take back a try of message %s for %s failed: %v", id, session, err)
		return
	}
	if n, _ := taken.RowsAffected(); n == 0 {
		m.forgetTry(session, id)
	}
}

// ACKED_RETRY is the wait before each try again of an event WhatsApp was told
// of before the handler ran: a receipt, a group's notification (its change, the
// account joining it, its picture), a call, a change to the account's view of a
// chat (app state) and a block. Nothing brings one back once the handler gives
// up, so it is tried again here, briefly, on the event loop.
var ACKED_RETRY = []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second}

// ackedBefore answers whether whatsmeow acknowledges evt to WhatsApp whatever
// the handler answers (a receipt and a notification on arrival, unless
// SynchronousAck; a call on arrival; app state once its patches are fetched, and
// a blocklist, the handler's answer unread), and what its loss would be: when it
// happened, how many lines, in which chats.
func (m *Manager) ackedBefore(session *Session, evt any) (lost loss, acked bool) {
	var (
		at    time.Time
		count = 1
		chat  string
	)
	switch v := evt.(type) {
	case *events.Receipt:
		at, count = v.Timestamp, len(v.MessageIDs)
		chat = conversationOf(session, v.MessageSource)
	case *events.GroupInfo:
		at, chat = v.Timestamp, v.JID.ToNonAD().String()
	case *events.JoinedGroup:
		at, chat = v.GroupCreated, v.JID.ToNonAD().String()
	case *events.Picture:
		if v.JID.Server != types.GroupServer {
			return lost, false // a person's: a profile read again, no line of any chat
		}
		at, chat = v.Timestamp, v.JID.ToNonAD().String()
	case *events.CallOffer, *events.CallAccept, *events.CallTerminate, *events.CallReject, *events.CallOfferNotice,
		*events.Blocklist, *events.AppState, *events.Archive, *events.Mute, *events.Pin, *events.MarkChatAsRead,
		*events.ClearChat, *events.DeleteChat, *events.LabelAssociationChat, *events.Star:
		return m.roomLoss(session, evt), true
	default:
		return lost, false
	}
	at = changedAt(at)
	lost = loss{from: at, to: at, count: count}
	if chat == "" {
		lost.anyChat = true
	}
	lost.chat(chat)
	return lost, true
}

// roomLoss is the loss of the room lines evt says that the rule admits: each in
// its chat, at its time. A line the rule refuses is no item, so no loss, and its
// chat is not named; one it cannot judge is counted. Lines that do not even
// shape may be in any chat.
func (m *Manager) roomLoss(session *Session, evt any) (lost loss) {
	defer func() {
		if recover() != nil {
			now := changedAt(time.Time{})
			lost = loss{from: now, to: now, count: 1, anyChat: true}
		}
	}()
	for _, room := range roomLines(session, evt) {
		if verdict, err := m.judgeChat(session, addressJID(room.Address), types.JID{}, lineTraffic); err == nil && !verdict.admits() {
			continue
		}
		at, _ := time.Parse(time.RFC3339, room.Timestamp)
		at = changedAt(at)
		lost.span(at, at)
		lost.count++
		lost.chat(room.Address)
	}
	if lost.count == 0 {
		now := changedAt(time.Time{})
		lost.span(now, now)
	}
	return lost
}

// conversationOf is the chat a receipt or a message names, "" when even that
// does not read.
func conversationOf(session *Session, source types.MessageSource) (chat string) {
	defer func() {
		if recover() != nil {
			chat = ""
		}
	}()
	return conversationAddressFor(session, source)
}

// retryAcked tries again an event WhatsApp was already told of, whose first try
// failed with err, and when none takes says so with a gap of cause "intake"
// naming its chat: it is lost, but never in silence. It answers true either way,
// since nothing would come back for it.
func (m *Manager) retryAcked(session *Session, evt any, err error, lost loss) bool {
	waits := ACKED_RETRY
	if m.ackedRetry != nil {
		waits = m.ackedRetry
	}
	for _, wait := range waits {
		m.log.Warnf("Handle %T for %s failed, again in %s: %v", evt, session.key(), wait, err)
		time.Sleep(wait)
		if err = m.handleSafely(session, evt); err == nil {
			return true
		}
	}
	if gerr := m.writeGap(session, lost.extra(gapIntake)); gerr != nil {
		m.log.Errorf("%T for %s lost after %d tries, and its gap with it: %v (%v)", evt, session.key(), len(waits)+1, err, gerr)
		return true
	}
	m.log.Errorf("%T for %s lost after %d tries, said with a gap: %v", evt, session.key(), len(waits)+1, err)
	return true
}

// REDELIVER_PROBE is how often a session that left an event unhandled tries
// whether the store takes its writes again (and its rule reads), to reconnect
// once it does.
const REDELIVER_PROBE = 30 * time.Second

// owesRedelivery is an event left unhandled: WhatsApp delivers it again, but only
// on the session's next connection, which may be days away. So once the store
// takes the session's writes again, the session reconnects, once: one reconnect
// for each recovery, never one per failure, and none while the store still
// refuses. A manager with no probe interval (one a test builds by hand) leaves
// it to the next connection.
func (m *Manager) owesRedelivery(session *Session) {
	if m.redelivery <= 0 || !session.redeliver.CompareAndSwap(false, true) {
		return // one prober a session, and what fails meanwhile rides its reconnect
	}
	go m.awaitRecovery(session)
}

func (m *Manager) awaitRecovery(session *Session) {
	for {
		time.Sleep(m.redelivery)
		if !m.holds(session) {
			session.redeliver.Store(false)
			return
		}
		if err := m.intakeTakes(session); err != nil {
			m.log.Warnf("The store still refuses %s's intake: %v", session.key(), err)
			continue
		}
		// a failure from here on is another recovery's
		session.redeliver.Store(false)
		m.log.Infof("The store takes %s's intake again: reconnecting once, for WhatsApp to deliver what it holds", session.key())
		if session.Client != nil {
			session.Client.Disconnect()
		}
		if err := m.connectSession(session); err != nil {
			m.log.Errorf("Reconnect %s failed: %v", session.key(), err)
		}
		return
	}
}

// intakeTakes answers whether the session's intake would be written now: its
// rule reads, and a row goes into the table its items go to, written and taken
// back in one transaction, so that nothing is left and nobody reads it.
func (m *Manager) intakeTakes(session *Session) error {
	ctx := context.Background()
	key := session.key().String()
	if _, err := m.store.Filter(ctx, key); err != nil {
		return err
	}
	table := "bridge_outbox"
	if _, pulls := session.receiver.(*Stream); pulls {
		table = "bridge_stream"
	}
	tx, err := m.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id int64
	if err := tx.QueryRowContext(ctx, `insert into `+table+` (address, kind, payload, queued_at)
		values ($1, 'probe', '{}', $2) returning id`, key, time.Now().UnixMilli()).Scan(&id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `delete from `+table+` where id = $1`, id); err != nil {
		return err
	}
	return tx.Commit()
}

// handleSafely handles evt, a panic being one more way it failed: whatsmeow
// recovers a handler's panic as a success, which would acknowledge a message
// nothing was written of.
func (m *Manager) handleSafely(session *Session, evt any) (err error) {
	defer func() {
		if r := recover(); r != nil {
			m.log.Errorf("Handling %T for %s panicked: %v\n%s", evt, session.key(), r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return m.handle(session, evt)
}

// writeGap writes a gap word where the session's traffic goes (writeWord).
func (m *Manager) writeGap(session *Session, extra map[string]any) error {
	return m.writeWord(session, session.word("gap", extra))
}

// writeWord writes a word where the session's traffic goes, as surely as its
// batches, in its place among them: in its stream, or in the outbox for its
// receiver.
func (m *Manager) writeWord(session *Session, word SessionEvent) error {
	if stream, ok := session.receiver.(*Stream); ok {
		return stream.PostSessionEvent(word)
	}
	return m.outbox.QueueWord(session, word)
}

// holdOffline keeps a queued batch's messages back while WhatsApp drains the
// queue it kept for the session, answering whether it took them. They are
// written to bridge_held as they arrive, so a restart mid-drain loses none (the
// next one releases them). Only messages are held: a receipt or an edit from the
// queue names a row the same batch carries, and both are merges — order between
// them is the consumer's to settle, not ours.
func (m *Manager) holdOffline(session *Session, batch WebhookBatch) (bool, error) {
	session.offlineMu.Lock()
	defer session.offlineMu.Unlock()
	if !session.draining {
		return false, nil
	}
	payload, err := json.Marshal(batch.Messages)
	if err != nil {
		return true, err
	}
	_, err = m.store.DB.Exec(`
		insert into bridge_held (address, payload, queued_at) values ($1, $2, $3)`,
		session.key().String(), string(payload), time.Now().UnixMilli())
	return true, err
}

// flushOffline ends the hold and posts everything held for the session as one
// batch: the whole queue is one arrival. Held rows a previous process left are
// part of it. The rows go only once the batch is written; a release that fails
// keeps holding, and tries again after DRAIN_GRACE.
func (m *Manager) flushOffline(session *Session) error {
	session.offlineMu.Lock()
	defer session.offlineMu.Unlock()
	key := session.key().String()

	rows, err := m.store.DB.Query(`select id, payload from bridge_held where address = $1 order by id`, key)
	if err != nil {
		return m.releaseLater(session, err)
	}
	var (
		held []WebhookMessage
		last int64
	)
	for rows.Next() {
		var (
			payload  string
			messages []WebhookMessage
		)
		if err := rows.Scan(&last, &payload); err != nil {
			rows.Close()
			return m.releaseLater(session, err)
		}
		if err := json.Unmarshal([]byte(payload), &messages); err != nil {
			m.log.Errorf("A held row of %s does not read, dropping it: %v", key, err)
			continue
		}
		held = append(held, messages...)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return m.releaseLater(session, err)
	}

	if len(held) > 0 {
		m.log.Infof("Queue drained for %s — posting %d message(s) as one", key, len(held))
		if err := m.outbox.Deliver(session, WebhookBatch{OrganizationAddress: session.Address, Messages: held}); err != nil {
			return m.releaseLater(session, err)
		}
	}
	if last > 0 {
		if _, err := m.store.DB.Exec(`delete from bridge_held where address = $1 and id <= $2`, key, last); err != nil {
			// posted again on the next release; the consumer upserts, so twice is once
			m.log.Errorf("Drop the held rows of %s failed: %v", key, err)
		}
	}
	session.draining = false
	return nil
}

func (m *Manager) releaseLater(session *Session, err error) error {
	m.log.Errorf("Release the queue held for %s failed, trying again in %s: %v", session.key(), DRAIN_GRACE, err)
	time.AfterFunc(DRAIN_GRACE, func() { _ = m.flushOffline(session) })
	return err
}

// keepHistorySync keeps a history sync's notification (what the blob is and how
// to fetch it) before the message carrying it is acknowledged, with the history
// the pairing asked for, and has it imported from there. Fetched and posted while
// the handler waits, a sync of thousands of messages would hold up every event
// behind it; fetched after the receipt with nothing kept, a restart lost it.
func (m *Manager) keepHistorySync(session *Session, notif *waE2E.HistorySyncNotification) error {
	data, err := proto.Marshal(notif)
	if err != nil {
		return err
	}
	noHistory, since := 0, int64(0)
	if session.history.None {
		noHistory = 1
	}
	if !session.history.Since.IsZero() {
		since = session.history.Since.UnixMilli()
	}
	if _, err := m.store.DB.Exec(`
		insert into bridge_history_pending (address, notification, no_history, since, queued_at)
		values ($1, $2, $3, $4, $5)`,
		session.key().String(), data, noHistory, since, time.Now().UnixMilli()); err != nil {
		return err
	}
	m.importHistory(session)
	return nil
}

// importHistory imports the session's kept history syncs, oldest first, one
// importer at a time; a call while one runs has it look again before it stops.
func (m *Manager) importHistory(session *Session) {
	session.importAgain.Store(true)
	if !session.importing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		for {
			for session.importAgain.Swap(false) {
				m.importPending(session)
			}
			session.importing.Store(false)
			if !session.importAgain.Load() || !session.importing.CompareAndSwap(false, true) {
				return
			}
		}
	}()
}

// pendingHistory is a history sync kept for import.
type pendingHistory struct {
	id       int64
	notif    waE2E.HistorySyncNotification
	ask      HistoryAsk
	tries    int
	queuedAt time.Time
	unread   error
	// what it holds, once fetched
	data *waHistorySync.HistorySync
}

func (m *Manager) nextPendingHistory(key string) (*pendingHistory, error) {
	var (
		row             pendingHistory
		data            []byte
		noHistory       int
		since, queuedAt int64
	)
	err := m.store.DB.QueryRow(`
		select id, notification, no_history, since, tries, queued_at from bridge_history_pending
		where address = $1 order by id limit 1`, key,
	).Scan(&row.id, &data, &noHistory, &since, &row.tries, &queuedAt)
	if err != nil {
		return nil, err
	}
	row.ask.None = noHistory != 0
	if since != 0 {
		row.ask.Since = time.UnixMilli(since)
	}
	row.queuedAt = time.UnixMilli(queuedAt)
	row.unread = proto.Unmarshal(data, &row.notif)
	return &row, nil
}

// importOne fetches a kept history sync and posts what its ask admits, answering
// whether it was fetched. A panic is one more way it failed, counted as a try:
// in the importer's own goroutine it would take the bridge down.
func (m *Manager) importOne(ctx context.Context, session *Session, row *pendingHistory) (fetched bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			m.log.Errorf("Importing history for %s panicked: %v\n%s", session.key(), r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	if row.unread != nil {
		return false, row.unread
	}
	history := &events.HistorySync{Notification: &row.notif}
	data, held, err := m.fetchHistory(ctx, session, row)
	defer held.leave()
	if err != nil {
		return false, err
	}
	history.Data, row.data = data, data
	return true, m.handleHistorySync(session, history, row.ask)
}

// historyLoss is the gap a history sync let go leaves. Fetched, it names what its
// import would have posted: the chats of the conversations the ask and the rule
// admit (one the rule could not judge among them), how many of their messages,
// and when they were sent. Never fetched, what it held is not known: from its
// oldest message, as its notification says, to when it was kept, in any chat,
// with no count.
func (m *Manager) historyLoss(session *Session, row *pendingHistory) map[string]any {
	if row.data == nil {
		from := row.queuedAt
		if oldest := row.notif.GetOldestMsgInChunkTimestampSec(); oldest > 0 {
			from = time.Unix(int64(oldest), 0)
		}
		return map[string]any{
			"cause": gapIntake,
			"from":  from.UTC().Format(time.RFC3339),
			"to":    row.queuedAt.UTC().Format(time.RFC3339),
		}
	}
	var lost loss
	for _, conversation := range row.data.GetConversations() {
		chat, err := types.ParseJID(conversation.GetID())
		if err != nil || chat == types.StatusBroadcastJID {
			continue
		}
		alt := conversationAlt(conversation, chat)
		if verdict, err := m.judgeChat(session, chat, alt, lineTraffic); err == nil && !verdict.admits() {
			continue
		}
		count := 0
		for _, msg := range conversation.GetMessages() {
			at := time.Unix(int64(msg.GetMessage().GetMessageTimestamp()), 0)
			if !row.ask.posts(at) {
				continue
			}
			lost.span(at, at)
			count++
		}
		if count == 0 {
			continue
		}
		lost.count += count
		if chatByJID(types.MessageSource{Chat: chat}) {
			lost.chat(chat.ToNonAD().String())
		} else {
			lost.chat(canonicalUser(session, chat.ToNonAD(), alt))
		}
	}
	if lost.from.IsZero() {
		lost.span(row.queuedAt, row.queuedAt)
	}
	return lost.extra(gapIntake)
}

// letHistoryGo says with a gap of cause "intake" each history sync the session
// kept and had yet to import, and drops it: what a replaced pairing owed a
// consumer the new pairing does not reach. One whose gap does not write is kept,
// for the new pairing to import.
func (m *Manager) letHistoryGo(session *Session) {
	key := session.key().String()
	for {
		row, err := m.nextPendingHistory(key)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				m.log.Errorf("Read the history kept for %s failed: %v", key, err)
			}
			return
		}
		if err := m.writeGap(session, m.historyLoss(session, row)); err != nil {
			m.log.Errorf("History sync for %s not imported, and its gap with it: %v", key, err)
			return
		}
		m.log.Warnf("History sync for %s let go with a gap: its pairing was replaced for another consumer", key)
		if _, err := m.store.DB.Exec(`delete from bridge_history_pending where id = $1`, row.id); err != nil {
			m.log.Errorf("Drop the history kept for %s failed: %v", key, err)
			return
		}
	}
}

// unwrittenLoss is what the tries kept under a session's key stand for: messages
// its device failed to write and left for WhatsApp to deliver again, which a
// device replaced never is. Their chats are not kept, so the loss may be in any
// chat; count is 0 when there are none.
func (m *Manager) unwrittenLoss(ctx context.Context, key string) (loss, error) {
	var (
		count    int
		from, to sql.NullInt64
	)
	// a message whose file the process stopped over may have a row for each
	if err := m.store.DB.QueryRowContext(ctx, `
		select count(*), min(at), max(at) from bridge_intake_tries tried where address = $1
		and not exists (select 1 from bridge_intake_tries other
			where other.address = tried.address and tried.message_id = $2 || other.message_id)`, key, mediaTry(""),
	).Scan(&count, &from, &to); err != nil {
		return loss{}, err
	}
	lost := loss{count: count, anyChat: true}
	if from.Valid && from.Int64 > 0 {
		lost.span(time.UnixMilli(from.Int64), time.UnixMilli(to.Int64))
	}
	return lost, nil
}

// importPending fetches and posts the session's kept history syncs until none is
// left, the session is no longer the bridge's, or one cannot be fetched while the
// session is offline (its next connection resumes). One that fails INTAKE_TRIES
// times is let go with a gap of cause "intake". Its try is counted once there is
// room for it, before it is fetched (fetchHistory), and taken back when it was none,
// so a sync the process stops over is let go as well, and one that waits is not.
func (m *Manager) importPending(session *Session) {
	ctx := context.Background()
	key := session.key().String()
	for m.holds(session) {
		row, err := m.nextPendingHistory(key)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				m.log.Errorf("Read the history kept for %s failed: %v", key, err)
			}
			return
		}

		// one whose last try is counted already never came back from it
		before := row.tries
		tried := before < INTAKE_TRIES
		fetched, err := false, errors.New("the bridge stopped while it imported it")
		if tried {
			fetched, err = m.importOne(ctx, session, row)
			if err != nil && row.tries == before && !errors.Is(err, errUncounted) {
				// it failed before there was room for it
				if cerr := m.countHistoryTries(row, before+1); cerr != nil {
					err = fmt.Errorf("%w: %v", errUncounted, cerr)
				}
			}
			if errors.Is(err, errUncounted) {
				m.log.Errorf("Count the try at a history sync for %s failed, left for the next connection: %v", key, err)
				return
			}
		}
		if err == nil {
			if _, err := m.store.DB.Exec(`delete from bridge_history_pending where id = $1`, row.id); err != nil {
				m.log.Errorf("Drop the history kept for %s failed: %v", key, err)
				return
			}
			if path := row.notif.GetDirectPath(); path != "" {
				if err := session.Client.DeleteMedia(ctx, whatsmeow.MediaHistory, path,
					row.notif.GetFileEncSHA256(), row.notif.GetEncHandle()); err != nil {
					m.log.Warnf("Delete the history sync from WhatsApp's server failed: %v", err)
				}
			}
			continue
		}
		if errors.Is(err, errUnjudged) {
			// nothing is wrong with the sync: it waits for its rule, uncounted
			m.uncountHistory(key, row)
			wait := m.historyWait(0)
			m.log.Errorf("History sync for %s held back until its rule reads, again in %s: %v", key, wait, err)
			time.Sleep(wait)
			continue
		}
		if tried && !fetched && row.unread == nil && !session.Client.IsConnected() {
			m.uncountHistory(key, row)
			m.log.Warnf("History sync for %s not fetched while offline, on the next connection: %v", key, err)
			return
		}
		if row.tries < INTAKE_TRIES {
			wait := m.historyWait(row.tries - 1)
			m.log.Errorf("History sync for %s failed (try %d of %d), again in %s: %v", key, row.tries, INTAKE_TRIES, wait, err)
			time.Sleep(wait)
			continue
		}

		if gerr := m.writeGap(session, m.historyLoss(session, row)); gerr != nil {
			m.log.Errorf("History sync for %s failed %d times, and its gap with it: %v", key, row.tries, gerr)
			m.uncountHistory(key, row) // kept, for another try once the store takes writes
			return
		}
		m.log.Errorf("History sync for %s failed %d times, let go with a gap: %v", key, row.tries, err)
		if _, err := m.store.DB.Exec(`delete from bridge_history_pending where id = $1`, row.id); err != nil {
			m.log.Errorf("Drop the history kept for %s failed: %v", key, err)
			return
		}
	}
}

// countHistoryTries writes how many times a kept history sync was tried.
func (m *Manager) countHistoryTries(row *pendingHistory, tries int) error {
	if _, err := m.store.DB.Exec(`update bridge_history_pending set tries = $2 where id = $1`, row.id, tries); err != nil {
		return err
	}
	row.tries = tries
	return nil
}

// uncountHistory takes back the last try at a kept history sync, which was none:
// one it cannot take back is one try fewer.
func (m *Manager) uncountHistory(key string, row *pendingHistory) {
	if err := m.countHistoryTries(row, row.tries-1); err != nil {
		m.log.Warnf("Take back the try at a history sync for %s failed: %v", key, err)
	}
}
