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

// Outbox is how a batch reaches whatsapp-web-webhook. whatsmeow acks a message
// to WhatsApp before our handler sees it, so a post that fails is a message no
// one will ever send again: the batch is written to bridge_outbox first, and the
// handler returns. A lane per session posts its rows oldest first and deletes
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

	mu    sync.Mutex
	lanes map[string]chan struct{} // by session address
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

// DELIVERY_WINDOW is how long a row is owed: an outage longer than this costs the
// messages it held, the same 12 hours the dispatch cron gives an outbound row.
// FAULT_WINDOW is how long a row the receiver keeps answering 500 for is owed. A 500
// is the webhook throwing: a database blip clears in minutes, a batch it cannot read
// never does.
var (
	DELIVERY_WINDOW = 12 * time.Hour
	FAULT_WINDOW    = 5 * time.Minute
)

const webhookPath = "/whatsapp-web-webhook"

func NewOutbox(db *sql.DB, openbsp *OpenBSP, log waLog.Logger) *Outbox {
	return &Outbox{
		db:      db,
		openbsp: openbsp,
		log:     log,
		lanes:   make(map[string]chan struct{}),
	}
}

// Start resumes every lane a previous process left rows in.
func (o *Outbox) Start(ctx context.Context) error {
	rows, err := o.db.QueryContext(ctx, `select distinct address from bridge_outbox`)
	if err != nil {
		return err
	}
	defer rows.Close()

	var addresses []string
	for rows.Next() {
		var address string
		if err := rows.Scan(&address); err != nil {
			return err
		}
		addresses = append(addresses, address)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, address := range addresses {
		o.wake(address)
	}
	return nil
}

// Deliver queues batch for session's receiver and returns once it is durable. A store
// that refuses the write gets the batch posted right here instead — on the event loop,
// with no retry, but still sent. A pull session's batch goes to its stream: its
// consumer reads it there, and nobody is posted to.
func (o *Outbox) Deliver(session *Session, batch WebhookBatch) error {
	payload, err := json.Marshal(batch)
	if err != nil {
		return err
	}

	if stream, ok := session.receiver.(*Stream); ok {
		return stream.Append(session.Address, itemBatch, payload)
	}

	if _, err := o.db.Exec(`
		insert into bridge_outbox (address, webhook_url, payload, queued_at)
		values ($1, $2, $3, $4)`,
		session.Address, session.WebhookURL, string(payload), time.Now().UnixMilli(),
	); err != nil {
		o.log.Errorf("Queue batch for %s failed, posting it now: %v", session.Address, err)
		return o.openbsp.at(session.WebhookURL).postJSON(webhookPath, payload)
	}

	o.wake(session.Address)
	return nil
}

// wake tells address's lane there is a row, starting the lane if it has none. The
// signal is a one-slot buffer: a lane busy posting finds it on its next look, and
// any number of wakes meanwhile are the one look.
func (o *Outbox) wake(address string) {
	o.mu.Lock()
	lane, ok := o.lanes[address]
	if !ok {
		lane = make(chan struct{}, 1)
		o.lanes[address] = lane
		go o.drain(address, lane)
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
	payload    []byte
	queuedAt   time.Time
}

// retry is what a lane knows of a row it could not post yet. It lives in the lane:
// a restart posts every owed row again at once, which a receiver that upserts takes.
type retry struct {
	failed     int
	next       time.Time
	faultSince time.Time
}

// due is address's oldest row whose retry is not still waiting, or nil with how long
// until the soonest one is (negative when the lane owes nothing).
func (o *Outbox) due(address string, retries map[int64]*retry) (*outboxRow, time.Duration, error) {
	rows, err := o.db.Query(`select id from bridge_outbox where address = $1 order by id`, address)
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
		select webhook_url, payload, queued_at from bridge_outbox where id = $1`,
		pick,
	).Scan(&row.webhookURL, &payload, &queuedAt)
	if err == sql.ErrNoRows {
		return o.due(address, retries)
	}
	if err != nil {
		return nil, 0, err
	}
	row.payload = []byte(payload)
	row.queuedAt = time.UnixMilli(queuedAt)
	return &row, 0, nil
}

func (o *Outbox) remove(id int64) error {
	_, err := o.db.Exec(`delete from bridge_outbox where id = $1`, id)
	return err
}

// drain is address's lane: post the oldest due row and settle it, repeat; with none
// due, wait for a wake or the soonest retry.
func (o *Outbox) drain(address string, lane <-chan struct{}) {
	retries := make(map[int64]*retry)
	readFailed := 0

	for {
		row, wait, err := o.due(address, retries)
		if err != nil {
			o.log.Errorf("Read outbox for %s failed: %v", address, err)
			time.Sleep(deliveryWait(readFailed))
			readFailed++
			continue
		}
		readFailed = 0
		if row == nil {
			awaitWake(lane, wait)
			continue
		}

		r := retries[row.id]
		if r == nil {
			r = &retry{}
		}

		err = o.openbsp.at(row.webhookURL).postJSON(webhookPath, row.payload)
		settled := true
		switch deliveryVerdict(err) {
		case delivered:
		case refused:
			o.log.Errorf("Receiver refused batch %d for %s, dropping it: %v", row.id, address, err)
		case faulted:
			if r.faultSince.IsZero() {
				r.faultSince = time.Now()
			}
			if time.Since(r.faultSince) < FAULT_WINDOW {
				settled = false
			} else {
				o.log.Errorf("Receiver kept failing batch %d for %s since %s, dropping it: %v",
					row.id, address, r.faultSince.Format(time.RFC3339), err)
			}
		case unreachable:
			if time.Since(row.queuedAt) < DELIVERY_WINDOW {
				settled = false
			} else {
				o.log.Errorf("Batch %d for %s went undelivered since %s, dropping it: %v",
					row.id, address, row.queuedAt.Format(time.RFC3339), err)
			}
		}

		if !settled {
			wait := deliveryWait(r.failed)
			r.failed++
			r.next = time.Now().Add(wait)
			retries[row.id] = r
			o.log.Warnf("Post batch %d for %s failed (attempt %d), retrying in %s: %v",
				row.id, address, r.failed, wait, err)
			continue
		}

		delete(retries, row.id)
		if err := o.remove(row.id); err != nil {
			// Posted again on the next look; the receiver upserts, so twice is once.
			o.log.Errorf("Remove batch %d for %s failed: %v", row.id, address, err)
			retries[row.id] = &retry{failed: 1, next: time.Now().Add(deliveryWait(0))}
		}
	}
}

// awaitWake returns on a wake, or once wait is over; a negative wait is a wake alone.
func awaitWake(lane <-chan struct{}, wait time.Duration) {
	if wait < 0 {
		<-lane
		return
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-lane:
	case <-timer.C:
	}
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
