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
// what the message says is written, or once it is let go with a gap.
func (m *Manager) handleEvent(session *Session, evt any) bool {
	err := m.handleSafely(session, evt)
	message, ok := evt.(*events.Message)
	if !ok {
		if err != nil {
			m.log.Errorf("Handle %T for %s failed: %v", evt, session.key(), err)
		}
		return err == nil
	}

	key, id := session.key().String(), message.Info.ID
	if errors.Is(err, errUnjudged) {
		// nothing is wrong with the message: it waits for its rule, uncounted
		m.log.Errorf("Message %s for %s held back until its rule reads: %v", id, key, err)
		return false
	}
	if err == nil {
		if m.tries.failed(key, id) {
			if _, err := m.store.DB.Exec(`
				delete from bridge_intake_tries where address = $1 and message_id = $2`, key, id); err != nil {
				m.log.Warnf("Forget the tries of message %s for %s failed: %v", id, key, err)
			} else {
				m.tries.note(key, id, false)
			}
		}
		return true
	}

	var tries int
	if terr := m.store.DB.QueryRow(`
		insert into bridge_intake_tries (address, message_id, tries, at) values ($1, $2, 1, $3)
		on conflict (address, message_id) do update set tries = bridge_intake_tries.tries + 1
		returning tries`,
		key, id, time.Now().UnixMilli()).Scan(&tries); terr != nil {
		m.log.Errorf("Message %s for %s not written, left for WhatsApp to deliver again: %v (its try not counted: %v)",
			id, key, err, terr)
		return false
	}
	m.tries.note(key, id, true)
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
	if chat := m.chatOf(session, message); chat != "" {
		lost.chat(chat)
	} else {
		lost.anyChat = true
	}
	if gerr := m.writeGap(session, lost.extra(gapIntake)); gerr != nil {
		m.log.Errorf("Message %s for %s failed %d times, and its gap with it: %v", id, key, tries, gerr)
		return false
	}
	m.log.Errorf("Message %s for %s failed %d times, let go with a gap: %v", id, key, tries, err)
	if _, err := m.store.DB.Exec(`
		delete from bridge_intake_tries where address = $1 and message_id = $2`, key, id); err == nil {
		m.tries.note(key, id, false)
	}
	return true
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

// chatOf is the chat a message was in, "" when even that does not read.
func (m *Manager) chatOf(session *Session, message *events.Message) (chat string) {
	defer func() {
		if recover() != nil {
			chat = ""
		}
	}()
	return conversationAddressFor(session, message.Info.MessageSource)
}

// writeGap writes a gap word where the session's traffic goes, as surely as its
// batches: in its stream, or in the outbox for its receiver.
func (m *Manager) writeGap(session *Session, extra map[string]any) error {
	word := session.word("gap", extra)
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
	if history.Data, err = session.Client.DownloadHistorySync(ctx, &row.notif, true); err != nil {
		return false, err
	}
	return true, m.handleHistorySync(session, history, row.ask)
}

// importPending fetches and posts the session's kept history syncs until none is
// left, the session is no longer the bridge's, or one cannot be fetched while the
// session is offline (its next connection resumes). One that fails INTAKE_TRIES
// times is let go with a gap of cause "intake".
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

		fetched, err := m.importOne(ctx, session, row)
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
			wait := INTAKE_BACKOFF[0]
			m.log.Errorf("History sync for %s held back until its rule reads, again in %s: %v", key, wait, err)
			time.Sleep(wait)
			continue
		}
		if !fetched && row.unread == nil && !session.Client.IsConnected() {
			m.log.Warnf("History sync for %s not fetched while offline, on the next connection: %v", key, err)
			return
		}

		row.tries++
		if _, uerr := m.store.DB.Exec(`update bridge_history_pending set tries = $2 where id = $1`, row.id, row.tries); uerr != nil {
			m.log.Errorf("History sync for %s failed (%v), and counting it: %v", key, err, uerr)
			return
		}
		if row.tries < INTAKE_TRIES {
			wait := INTAKE_BACKOFF[min(row.tries-1, len(INTAKE_BACKOFF)-1)]
			m.log.Errorf("History sync for %s failed (try %d of %d), again in %s: %v", key, row.tries, INTAKE_TRIES, wait, err)
			time.Sleep(wait)
			continue
		}

		from := row.queuedAt
		if oldest := row.notif.GetOldestMsgInChunkTimestampSec(); oldest > 0 {
			from = time.Unix(int64(oldest), 0)
		}
		// what it held is not known: any chat, and no count
		gap := map[string]any{
			"cause": gapIntake,
			"from":  from.UTC().Format(time.RFC3339),
			"to":    row.queuedAt.UTC().Format(time.RFC3339),
		}
		if gerr := m.writeGap(session, gap); gerr != nil {
			m.log.Errorf("History sync for %s failed %d times, and its gap with it: %v", key, row.tries, gerr)
			return
		}
		m.log.Errorf("History sync for %s failed %d times, let go with a gap: %v", key, row.tries, err)
		if _, err := m.store.DB.Exec(`delete from bridge_history_pending where id = $1`, row.id); err != nil {
			m.log.Errorf("Drop the history kept for %s failed: %v", key, err)
			return
		}
	}
}
