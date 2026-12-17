package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// Outbox is how a batch reaches whatsapp-web-webhook. WhatsApp is told a message
// arrived once the handler is done with it (intake.go), and never sends it again
// after: so the batch is written to bridge_outbox first, the handler returns, and
// the post is the outbox's. A lane per session posts its rows oldest first and deletes
// each one the receiver took or refused for good; anything that may clear on its
// own is posted again on DELIVERY_BACKOFF. The rows live in the session store,
// so a restart resumes where the last process stopped.
//
// A lane posts its oldest row that is due. One that failed waits out its own
// backoff while the rows behind it go on, so a batch the receiver cannot take yet
// holds up nothing. Arrival order is not the lane's to keep: each row carries its
// own timestamps, and OpenBSP keeps a change that comes before its message (an
// edit, a revoke, a receipt). The webhook upserts on external_id, so a batch posted
// twice — a timeout the receiver went on to finish — is one batch.
type Outbox struct {
	db      *sql.DB
	openbsp *OpenBSP
	log     waLog.Logger

	mu     sync.Mutex
	lanes  map[string]chan struct{} // by session key
	closed bool

	// Closed by Close: every lane returns at its next look. running counts the
	// lanes still going.
	done    chan struct{}
	running sync.WaitGroup
}

// DELIVERY_BACKOFF is the wait before post number N+1 of a row, by posts already failed;
// the last rung repeats. The dispatch cron's history is the guide: a retry that ever
// succeeded did so within five minutes, so the ladder climbs fast and then stays at a
// minute, which is all an outage costs past its recovery.
var DELIVERY_BACKOFF = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	16 * time.Second,
	32 * time.Second,
	1 * time.Minute,
}

// DELIVERY_WINDOW is how long a row is owed when its session asks no window of its
// own: an outage longer than this costs the messages it held, the same 12 hours
// the dispatch cron gives an outbound row; WINDOW_HOURS sets it. WINDOW_MAX is the
// longest window a session may ask (WINDOW_MAX_HOURS). FAULT_WINDOW is how long a
// row the receiver keeps answering 500 for is owed. A 500 is the webhook throwing:
// a database blip clears in minutes, a batch it cannot read never does.
var (
	DELIVERY_WINDOW = DEFAULT_WINDOW_HOURS * time.Hour
	WINDOW_MAX      = DEFAULT_WINDOW_MAX_HOURS * time.Hour
	FAULT_WINDOW    = 5 * time.Minute
)

// Where a row is posted, by what it is: a batch to the webhook, a word (a gap)
// where every session event goes.
const (
	webhookPath       = "/whatsapp-web-webhook"
	sessionEventsPath = "/whatsapp-web-management/sessions/events"
)

func NewOutbox(db *sql.DB, openbsp *OpenBSP, log waLog.Logger) *Outbox {
	return &Outbox{
		db:      db,
		openbsp: openbsp,
		log:     log,
		lanes:   make(map[string]chan struct{}),
		done:    make(chan struct{}),
	}
}

// Close stops every lane and returns once each has: a post under way finishes
// first, and what is still owed stays in bridge_outbox for the next Start. A batch
// delivered after it is kept, not posted. Without it a lane outlives its outbox,
// retrying against a store and a receiver that may be gone, and reading the
// delivery knobs while whoever made the outbox goes on to change them.
func (o *Outbox) Close() {
	o.mu.Lock()
	if !o.closed {
		o.closed = true
		close(o.done)
	}
	o.mu.Unlock()
	o.running.Wait()
}

// Start resumes every lane a previous process left rows in.
func (o *Outbox) Start(ctx context.Context) error {
	rows, err := o.db.QueryContext(ctx, `select distinct address from bridge_outbox`)
	if err != nil {
		return err
	}
	defer rows.Close()

	var sessions []string
	for rows.Next() {
		var session string
		if err := rows.Scan(&session); err != nil {
			return err
		}
		sessions = append(sessions, session)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, session := range sessions {
		o.wake(session)
	}
	return nil
}

// Deliver queues batch for session's receiver and returns once it is durable, the
// batch stamped with the session it is of. A pull session's batch goes to its
// stream: its consumer reads it there, and nobody is posted to. A push session's
// is kept under the session's key, and its lane is the session's; a store that
// refuses the write gets the batch posted right here instead, on the event loop
// with no retry. An error is the batch neither kept nor sent: the message it came
// from is left for WhatsApp to send again (intake.go).
func (o *Outbox) Deliver(session *Session, batch WebhookBatch) error {
	key := session.key().String()
	batch.Session = key
	payload, err := json.Marshal(batch)
	if err != nil {
		return err
	}

	if stream, ok := session.receiver.(*Stream); ok {
		return stream.Append(key, itemBatch, payload)
	}

	if _, err := o.db.Exec(`
		insert into bridge_outbox (address, webhook_url, payload, queued_at)
		values ($1, $2, $3, $4)`,
		key, session.WebhookURL, string(payload), time.Now().UnixMilli(),
	); err != nil {
		o.log.Errorf("Queue batch for %s failed, posting it now: %v", key, err)
		return o.openbsp.at(session.WebhookURL).postJSON(webhookPath, payload)
	}

	o.wake(key)
	return nil
}

// QueueWord queues a word that must reach session's receiver as surely as its
// batches do (a gap): posted where every session event goes, retried, and owed
// for the session's window like a batch.
func (o *Outbox) QueueWord(session *Session, word SessionEvent) error {
	key := session.key().String()
	payload, err := json.Marshal(word)
	if err != nil {
		return err
	}
	if _, err := o.db.Exec(`
		insert into bridge_outbox (address, webhook_url, kind, payload, queued_at)
		values ($1, $2, $3, $4, $5)`,
		key, session.WebhookURL, itemEvent, string(payload), time.Now().UnixMilli(),
	); err != nil {
		return err
	}
	o.wake(key)
	return nil
}

// wake tells session's lane there is a row, starting the lane if it has none. The
// signal is a one-slot buffer: a lane busy posting finds it on its next look, and
// any number of wakes meanwhile are the one look. A closed outbox starts none.
func (o *Outbox) wake(session string) {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return
	}
	lane, ok := o.lanes[session]
	if !ok {
		lane = make(chan struct{}, 1)
		o.lanes[session] = lane
		o.running.Add(1)
		go o.drain(session, lane)
	}
	o.mu.Unlock()

	select {
	case lane <- struct{}{}:
	default:
	}
}

type outboxRow struct {
	id         int64
	webhookURL string
	kind       string
	payload    []byte
	queuedAt   time.Time
}

// path is where the row is posted under its receiver.
func (r *outboxRow) path() string {
	if r.kind == itemEvent {
		return sessionEventsPath
	}
	return webhookPath
}

// retry is what a lane knows of a row it could not post yet. It lives in the lane:
// a restart posts every owed row again at once, which a receiver that upserts takes.
type retry struct {
	failed     int
	next       time.Time
	faultSince time.Time
}

// due is session's oldest row whose retry is not still waiting, or nil with how long
// until the soonest one is (negative when the lane owes nothing).
func (o *Outbox) due(session string, retries map[int64]*retry) (*outboxRow, time.Duration, error) {
	rows, err := o.db.Query(`select id from bridge_outbox where address = $1 order by id`, session)
	if err != nil {
		return nil, 0, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	owed := make(map[int64]bool, len(ids))
	pick, soonest := int64(-1), time.Duration(-1)
	now := time.Now()
	for _, id := range ids {
		owed[id] = true
		r := retries[id]
		if r == nil || !r.next.After(now) {
			if pick < 0 {
				pick = id
			}
			continue
		}
		if wait := r.next.Sub(now); soonest < 0 || wait < soonest {
			soonest = wait
		}
	}
	for id := range retries {
		if !owed[id] {
			delete(retries, id)
		}
	}
	if pick < 0 {
		return nil, soonest, nil
	}

	var (
		row      = outboxRow{id: pick}
		payload  string
		queuedAt int64
	)
	err = o.db.QueryRow(`
		select webhook_url, kind, payload, queued_at from bridge_outbox where id = $1`,
		pick,
	).Scan(&row.webhookURL, &row.kind, &payload, &queuedAt)
	if err == sql.ErrNoRows {
		return o.due(session, retries)
	}
	if err != nil {
		return nil, 0, err
	}
	row.payload = []byte(payload)
	row.queuedAt = time.UnixMilli(queuedAt)
	return &row, 0, nil
}

// expire drops session's rows queued before cutoff and queues, in the same
// transaction, the gap each receiver they were owed to is owed in their place: a
// drop is never silent, and the gap is posted, retried, and given its own window,
// as the rows were. A session paired again to another receiver owes each its own.
func (o *Outbox) expire(session string, terms owedTerms, cutoff time.Time) error {
	ctx := context.Background()
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		select id, webhook_url, kind, payload, queued_at from bridge_outbox
		where address = $1 and queued_at < $2 order by id`, session, cutoff.UnixMilli())
	if err != nil {
		return err
	}
	var (
		receivers []string
		lost      = map[string]*loss{}
		last      int64
	)
	for rows.Next() {
		var (
			url, kind, payload string
			queuedAt           int64
		)
		if err := rows.Scan(&last, &url, &kind, &payload, &queuedAt); err != nil {
			rows.Close()
			return err
		}
		if lost[url] == nil {
			lost[url] = &loss{}
			receivers = append(receivers, url)
		}
		lost[url].add(kind, []byte(payload), time.UnixMilli(queuedAt))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if last == 0 {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		delete from bridge_outbox where address = $1 and queued_at < $2 and id <= $3`,
		session, cutoff.UnixMilli(), last); err != nil {
		return err
	}
	for _, url := range receivers {
		if !lost[url].reported(terms.mapped) {
			continue
		}
		gap, err := json.Marshal(keyWord(session, terms.agentID, "gap", lost[url].extra(gapWindow)))
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			insert into bridge_outbox (address, webhook_url, kind, payload, queued_at)
			values ($1, $2, $3, $4, $5)`,
			session, url, itemEvent, string(gap), time.Now().UnixMilli()); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (o *Outbox) remove(id int64) error {
	_, err := o.db.Exec(`delete from bridge_outbox where id = $1`, id)
	return err
}

// drain is session's lane: post the oldest due row and settle it, repeat; with none
// due, wait for a wake or the soonest retry. It returns once the outbox closes.
func (o *Outbox) drain(session string, lane <-chan struct{}) {
	defer o.running.Done()
	retries := make(map[int64]*retry)
	readFailed := 0

	for {
		select {
		case <-o.done:
			return
		default:
		}
		row, wait, err := o.due(session, retries)
		if err != nil {
			o.log.Errorf("Read outbox for %s failed: %v", session, err)
			if !awaitWake(o.done, nil, deliveryWait(readFailed)) {
				return
			}
			readFailed++
			continue
		}
		readFailed = 0
		if row == nil {
			if !awaitWake(o.done, lane, wait) {
				return
			}
			continue
		}

		r := retries[row.id]
		if r == nil {
			r = &retry{}
		}

		err = o.openbsp.at(row.webhookURL).postJSON(row.path(), row.payload)
		settled := true
		switch deliveryVerdict(err) {
		case delivered:
		case refused:
			o.log.Errorf("Receiver refused batch %d for %s, dropping it: %v", row.id, session, err)
		case faulted:
			if r.faultSince.IsZero() {
				r.faultSince = time.Now()
			}
			if time.Since(r.faultSince) < FAULT_WINDOW {
				settled = false
			} else {
				o.log.Errorf("Receiver kept failing batch %d for %s since %s, dropping it: %v",
					row.id, session, r.faultSince.Format(time.RFC3339), err)
			}
		case unreachable:
			terms, termsErr := termsOf(context.Background(), o.db, session)
			if termsErr != nil || time.Since(row.queuedAt) < terms.window {
				settled = false
				break
			}
			// Past the session's window: every row of it as old goes now, and
			// the receiver is owed a gap that says so, as surely as the rows were.
			if err := o.expire(session, terms, time.Now().Add(-terms.window)); err != nil {
				o.log.Errorf("Drop batches of %s past their window failed: %v", session, err)
				settled = false
				break
			}
			o.log.Errorf("Batch %d for %s went undelivered since %s, dropped it and every one as old: %v",
				row.id, session, row.queuedAt.Format(time.RFC3339), err)
			delete(retries, row.id)
			continue
		}

		if !settled {
			wait := deliveryWait(r.failed)
			r.failed++
			r.next = time.Now().Add(wait)
			retries[row.id] = r
			o.log.Warnf("Post batch %d for %s failed (attempt %d), retrying in %s: %v",
				row.id, session, r.failed, wait, err)
			continue
		}

		delete(retries, row.id)
		if err := o.remove(row.id); err != nil {
			// Posted again on the next look; the receiver upserts, so twice is once.
			o.log.Errorf("Remove batch %d for %s failed: %v", row.id, session, err)
			retries[row.id] = &retry{failed: 1, next: time.Now().Add(deliveryWait(0))}
		}
	}
}

// awaitWake returns on a wake, or once wait is over; a negative wait is a wake alone.
// It answers false when done closes first.
func awaitWake(done, lane <-chan struct{}, wait time.Duration) bool {
	var over <-chan time.Time
	if wait >= 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		over = timer.C
	}
	select {
	case <-done:
		return false
	case <-lane:
	case <-over:
	}
	return true
}

func deliveryWait(failed int) time.Duration {
	return DELIVERY_BACKOFF[min(failed, len(DELIVERY_BACKOFF)-1)]
}

type verdict int

const (
	delivered verdict = iota
	// The receiver read the batch and said no; the same batch gets the same answer.
	refused
	// The receiver threw on it: a blip, or a batch it will never take.
	faulted
	// The batch never reached a receiver able to answer: the network, a timeout, a
	// gateway with nothing behind it, a rate limit.
	unreachable
)

func deliveryVerdict(err error) verdict {
	if err == nil {
		return delivered
	}
	var response *ResponseError
	if !errors.As(err, &response) {
		return unreachable
	}
	switch response.Status {
	case http.StatusRequestTimeout, http.StatusTooManyRequests,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return unreachable
	case http.StatusInternalServerError:
		return faulted
	}
	return refused
}
