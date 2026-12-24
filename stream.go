package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// Receiver is where a session's traffic goes: the batches, the media they name
// and the lifecycle words. A push session's is the consumer it posts to (OpenBSP,
// aimed at the base its pairing named); a pull session's is the Stream, which
// keeps everything for a consumer that accepts no connections and reads instead.
type Receiver interface {
	UploadMedia(session *Session, name, mimeType string, data []byte) (string, error)
	UploadPicture(session *Session, name, mimeType string, data []byte) (string, error)
	PostSessionEvent(event SessionEvent) error
	// Base is what a relative media_url resolves against; "" when there is none.
	Base() string
}

// The two ways a session's traffic travels, chosen at pairing and kept with its
// mapping (SessionMapping.Delivery).
const (
	deliveryPush = "push"
	deliveryPull = "pull"
)

// Stream is how a pull session reaches a consumer that accepts no connections:
// a pod in a cluster, an agent in a sandbox. Everything a push session would post
// is kept here instead, in the order it happened — the webhook batches, the media
// they name, the lifecycle words — and the consumer reads it (POST
// /sessions/{session}/pull), saying with each read how far it got. What it got
// to is deleted then and only then, so delivery is at least once, and a restart
// of either side resumes where the consumer said it was. Lifecycle words share
// the batches' order, so `logged_out` comes after the last batch before it.
//
// What is never read is owed for the session's window, as a push session's
// undelivered batch is, and then dropped, with a gap in its place that says so.
//
// The rows live in the session store beside the outbox, under the session's key,
// `<address>@<owner>` (sessionKey): each owner of a number reads a stream of its
// own. An item's id is its place in the stream: ids grow, and a consumer's cursor
// is the id it read through. A medium is a row of its own, named by the item that
// carries its uri, and goes when that item does.
type Stream struct {
	db  *sql.DB
	log waLog.Logger

	mu    sync.Mutex
	lanes map[string]*streamLane // by session key
}

// streamLane is what one session's stream needs in memory.
type streamLane struct {
	// One write at a time. An item's id is drawn as it is written, and on
	// Postgres two writes at once could commit out of id order: a consumer whose
	// cursor passed the later one would never see the earlier.
	write sync.Mutex
	// Closed when an item lands, and replaced: whoever waits on it wakes.
	landed chan struct{}
	// The last cursor of its reader's that the stream never handed out.
	refused atomic.Int64
}

// What an item is: a webhook batch (the body of POST /whatsapp-web-webhook) or a
// session event (the body of POST /whatsapp-web-management/sessions/events).
const (
	itemBatch = "batch"
	itemEvent = "event"
)

// STREAM_WAIT is the longest a read waits for an item when there is none: short
// enough for every proxy in front of the bridge to keep the request open.
// STREAM_LIMIT is how many items a read answers unless it asks for fewer or
// more, and STREAM_LIMIT_MAX the most it may ask for: a history import's batch
// carries two hundred messages, so items run large.
const (
	STREAM_WAIT      = 30 * time.Second
	STREAM_LIMIT     = 20
	STREAM_LIMIT_MAX = 100
)

// STREAM_SWEEP is how often items past their session's window are looked for.
const STREAM_SWEEP = time.Minute

// STREAM_MEDIA_MAX is the largest medium the stream keeps. Its bytes sit in the
// session store until they are read, which is no place for a video of gigabytes;
// a larger medium is a media_placeholder with the reason, as a medium the
// receiver refused is for a push session. It is the cap OpenBSP's storage puts
// on an upload.
const STREAM_MEDIA_MAX = 50 << 20

func NewStream(db *sql.DB, log waLog.Logger) *Stream {
	return &Stream{db: db, log: log, lanes: make(map[string]*streamLane)}
}

// Start drops what a previous process left past its window, and keeps doing so.
func (s *Stream) Start() {
	s.sweep()
	go func() {
		for range time.Tick(STREAM_SWEEP) {
			s.sweep()
		}
	}()
}

func (s *Stream) lane(session string) *streamLane {
	s.mu.Lock()
	defer s.mu.Unlock()
	lane, ok := s.lanes[session]
	if !ok {
		lane = &streamLane{landed: make(chan struct{})}
		s.lanes[session] = lane
	}
	return lane
}

// landed is what a reader of session's stream waits on: closed by the next item.
// A reader takes it before it looks, so an item landing between the look and the
// wait still wakes it.
func (s *Stream) landed(session string) <-chan struct{} {
	lane := s.lane(session)
	s.mu.Lock()
	defer s.mu.Unlock()
	return lane.landed
}

func (s *Stream) wake(lane *streamLane) {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(lane.landed)
	lane.landed = make(chan struct{})
}

// streamMedium finds the media a payload names: the uri keepMedium answered, as a
// JSON string of its own. A medium is named wherever its uri is — a message's
// file, a profile's picture — so the payload is searched rather than walked by
// shape, and a feed that comes to carry a medium needs nothing here. The id is
// random, so no text a person wrote names one by chance.
var streamMedium = regexp.MustCompile(`"media/([0-9a-f]{16})"`)

// Append adds an item to the stream of session, a session key, and wakes whoever
// waits on it. The media the payload names become the item's, and go when it does.
func (s *Stream) Append(session, kind string, payload []byte) error {
	lane := s.lane(session)
	lane.write.Lock()
	err := s.insert(session, kind, payload)
	lane.write.Unlock()
	if err != nil {
		return err
	}
	s.wake(lane)
	return nil
}

// insert writes the item and names its media in one transaction: a reader never
// sees the item before its media are its own, or acknowledging it would leave
// them behind.
func (s *Stream) insert(session, kind string, payload []byte) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := insertItem(tx, session, kind, payload); err != nil {
		return err
	}
	return tx.Commit()
}

func insertItem(tx *sql.Tx, session, kind string, payload []byte) error {
	var id int64
	if err := tx.QueryRow(`
		insert into bridge_stream (address, kind, payload, queued_at)
		values ($1, $2, $3, $4) returning id`,
		session, kind, string(payload), time.Now().UnixMilli(),
	).Scan(&id); err != nil {
		return err
	}
	for _, match := range streamMedium.FindAllSubmatch(payload, -1) {
		if _, err := tx.Exec(`
			update bridge_stream_media set item = $1
			where id = $2 and address = $3 and item is null`,
			id, string(match[1]), session,
		); err != nil {
			return err
		}
	}
	return nil
}

// UploadMedia keeps a medium's bytes in the stream until the item naming it is
// read, and answers the uri its file part carries: a URL relative to the one the
// consumer pulls from, `media/<id>`, which resolves to GET
// /sessions/{session}/media/<id>.
func (s *Stream) UploadMedia(session *Session, name, mimeType string, data []byte) (string, error) {
	return s.keepMedium(session.key().String(), name, mimeType, data)
}

// UploadPicture keeps a profile picture as UploadMedia keeps a medium: the profile
// carrying its uri is the item it goes with.
func (s *Stream) UploadPicture(session *Session, name, mimeType string, data []byte) (string, error) {
	return s.keepMedium(session.key().String(), name, mimeType, data)
}

func (s *Stream) keepMedium(session, name, mimeType string, data []byte) (string, error) {
	if len(data) > STREAM_MEDIA_MAX {
		return "", fmt.Errorf("a medium of %d bytes is over the %d the stream keeps", len(data), STREAM_MEDIA_MAX)
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	id := randomID()
	if _, err := s.db.Exec(`
		insert into bridge_stream_media (id, address, mime_type, name, data, stored_at)
		values ($1, $2, $3, $4, $5, $6)`,
		id, session, mimeType, name, data, time.Now().UnixMilli(),
	); err != nil {
		return "", err
	}
	return "media/" + id, nil
}

// PostSessionEvent keeps a lifecycle word in the stream, in its place among the
// batches.
func (s *Stream) PostSessionEvent(event SessionEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return s.Append(event.Session, itemEvent, payload)
}

// Base is empty: a pull session's consumer is reached by nobody, so a relative
// media_url it sends has nothing to resolve against.
func (s *Stream) Base() string {
	return ""
}

// StreamItem is one item as a read answers it: Body is what a push session would
// have posted, byte for byte — a webhook batch for Type "batch", a session event
// for "event" — and Cursor acknowledges through it.
type StreamItem struct {
	Cursor string          `json:"cursor"`
	Type   string          `json:"type"`
	Body   json.RawMessage `json:"body"`
}

// streamCursor reads a cursor the stream handed out: an item's id, in decimal.
// The consumer holds it as an opaque string; empty is the start of the stream.
func streamCursor(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("%q is not a cursor this stream handed out", raw)
	}
	return id, nil
}

// Read acknowledges session's items through after, deleting them and their
// media, and answers the oldest that follow, at most limit. With none to answer
// it waits up to wait for one to land, and answers what came; nothing, once the
// wait is over or the reader is gone. A cursor the stream never handed out
// acknowledges nothing, and the read starts at the oldest item still owed: its
// answer carries the cursors to go on from.
func (s *Stream) Read(ctx context.Context, session string, after int64, limit int, wait time.Duration) ([]StreamItem, error) {
	after, err := s.acknowledge(ctx, session, after)
	if err != nil {
		return nil, err
	}

	var expired <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	}
	for {
		landed := s.landed(session)
		items, last, err := s.items(ctx, session, after, limit)
		if err == nil && len(items) > 0 {
			s.handOut(context.WithoutCancel(ctx), session, last)
		}
		if err != nil || len(items) > 0 || expired == nil {
			return items, err
		}
		select {
		case <-landed:
		case <-expired:
			return nil, nil
		case <-ctx.Done():
			return nil, nil
		}
	}
}

// handOut keeps last as the highest cursor session's reader was given, before it
// is given it. One that is not kept is refused when it comes back, and what it
// passed is read again: twice, never lost.
func (s *Stream) handOut(ctx context.Context, session string, last int64) {
	if _, err := s.db.ExecContext(ctx, `
		insert into bridge_stream_read (address, handed) values ($1, $2)
		on conflict (address) do update set handed = excluded.handed
		where bridge_stream_read.handed < excluded.handed`,
		session, last,
	); err != nil {
		s.log.Errorf("Keep the cursor %d handed out for %s failed: %v", last, session, err)
	}
}

// handed is the highest cursor session's reader was given. A stream no bridge kept
// one for (v0.4.0 kept none) says the newest item it holds: ids grow, so a
// cursor past that one was handed out by no stream still holding it.
func handed(ctx context.Context, tx *sql.Tx, session string) (highest int64, err error) {
	err = tx.QueryRowContext(ctx, `
		select handed from bridge_stream_read where address = $1`, session).Scan(&highest)
	if err == sql.ErrNoRows {
		err = tx.QueryRowContext(ctx, `
			select coalesce(max(id), 0) from bridge_stream where address = $1`, session).Scan(&highest)
	}
	return highest, err
}

// acknowledge deletes session's items through after with the media they named, in
// one transaction, and answers where the read starts: after, or the start of the
// stream for a cursor above the highest handed out. Such a cursor is another
// store's (this one was put back to an earlier day, or began again under a reader
// that did not), and what is owed below it was never read.
func (s *Stream) acknowledge(ctx context.Context, session string, after int64) (from int64, err error) {
	if after <= 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	highest, err := handed(ctx, tx, session)
	if err != nil {
		return 0, err
	}
	if after > highest {
		if highest > 0 && s.lane(session).refused.Swap(after) != after { // said once, not at every read
			s.log.Warnf("The cursor %d of %s is above %d, the highest its stream handed out: nothing acknowledged, reading from the oldest item owed",
				after, session, highest)
		}
		return 0, nil
	}
	for _, query := range []string{
		`delete from bridge_stream_media where address = $1 and item <= $2`,
		`delete from bridge_stream where address = $1 and id <= $2`,
	} {
		if _, err := tx.ExecContext(ctx, query, session, after); err != nil {
			return 0, err
		}
	}
	return after, tx.Commit()
}

// items reads session's oldest items after a cursor, and the id of the last.
func (s *Stream) items(ctx context.Context, session string, after int64, limit int) (items []StreamItem, last int64, err error) {
	rows, err := s.db.QueryContext(ctx, `
		select id, kind, payload from bridge_stream
		where address = $1 and id > $2 order by id limit $3`,
		session, after, limit,
	)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			item    StreamItem
			payload string
		)
		if err := rows.Scan(&last, &item.Type, &payload); err != nil {
			return nil, 0, err
		}
		item.Cursor = strconv.FormatInt(last, 10)
		item.Body = json.RawMessage(payload)
		items = append(items, item)
	}
	return items, last, rows.Err()
}

// Holds answers whether session's stream still has anything to read.
func (s *Stream) Holds(ctx context.Context, session string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `
		select 1 from bridge_stream where address = $1 limit 1`, session).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// Keys answers the streams of a number that still have anything to read: one per
// owner whose session of it left items, and the number alone for what a bridge
// before sessions were keyed left with no session to own it.
func (s *Stream) Keys(ctx context.Context, address string) ([]string, error) {
	if address == "" || strings.Trim(address, "0123456789") != "" {
		return nil, nil // not a number: no stream is kept under it
	}
	rows, err := s.db.QueryContext(ctx, `
		select distinct address from bridge_stream
		where address = $1 or address like $2 order by address`,
		address, address+"@%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}

// StreamMedium is a medium's bytes as the stream keeps them.
type StreamMedium struct {
	MimeType string
	Name     string
	Data     []byte
}

// Medium is the medium kept under id for session, or nil once it is gone: its
// item read, or dropped past the window.
func (s *Stream) Medium(ctx context.Context, session, id string) (*StreamMedium, error) {
	var medium StreamMedium
	err := s.db.QueryRowContext(ctx, `
		select mime_type, name, data from bridge_stream_media
		where id = $1 and address = $2`,
		id, session,
	).Scan(&medium.MimeType, &medium.Name, &medium.Data)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &medium, nil
}

// MediumSize is the size of the medium kept under id for session, read without
// its bytes; 0 once it is gone.
func (s *Stream) MediumSize(ctx context.Context, session, id string) (size int64, err error) {
	err = s.db.QueryRowContext(ctx, `
		select length(data) from bridge_stream_media where id = $1 and address = $2`,
		id, session,
	).Scan(&size)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return size, err
}

// sweep drops every item owed past its session's window, and says so in that
// session's stream with a gap; then every medium no item holds any more: one
// whose item went, or one no item came to name within the window.
func (s *Stream) sweep() {
	ctx := context.Background()
	rows, err := s.db.QueryContext(ctx, `
		select address from bridge_stream union select address from bridge_stream_media`)
	if err != nil {
		s.log.Errorf("Look for stream items past their window failed: %v", err)
		return
	}
	var sessions []string
	for rows.Next() {
		var session string
		if err := rows.Scan(&session); err != nil {
			rows.Close()
			s.log.Errorf("Look for stream items past their window failed: %v", err)
			return
		}
		sessions = append(sessions, session)
	}
	rows.Close()

	for _, session := range sessions {
		terms, err := termsOf(ctx, s.db, session)
		if err != nil {
			s.log.Errorf("Read the window of %s failed: %v", session, err)
			continue
		}
		cutoff := time.Now().Add(-terms.window).UnixMilli()
		if err := s.expire(ctx, session, terms, cutoff); err != nil {
			s.log.Errorf("Drop stream items of %s past their window failed: %v", session, err)
		}
		if _, err := s.db.ExecContext(ctx, `
			delete from bridge_stream_media where address = $1 and item is null and stored_at < $2`,
			session, cutoff); err != nil {
			s.log.Errorf("Drop stream media of %s no item named failed: %v", session, err)
		}
	}

	dropped, err := s.db.ExecContext(ctx, `
		delete from bridge_stream_media
		where item is not null and not exists (
		      select 1 from bridge_stream where bridge_stream.id = bridge_stream_media.item)`)
	if err != nil {
		s.log.Errorf("Drop stream media no item holds failed: %v", err)
		return
	}
	if n, _ := dropped.RowsAffected(); n > 0 {
		s.log.Warnf("Dropped %d stream medium(s) no item holds", n)
	}

	// and how far a stream was read, once it is read to its end and its session gone
	if _, err := s.db.ExecContext(ctx, `
		delete from bridge_stream_read
		where not exists (select 1 from bridge_stream where bridge_stream.address = bridge_stream_read.address)
		and not exists (select 1 from bridge_sessions
			where bridge_sessions.address || '@' || bridge_sessions.organization_id = bridge_stream_read.address)`,
	); err != nil {
		s.log.Errorf("Forget the streams read to their end failed: %v", err)
	}
}

// expire drops session's items queued before cutoff and appends the gap that
// says so, in one transaction: a drop is never silent, and a gap never names
// items that are still there. It holds the session's write, so the gap takes
// its place after every item written before it.
func (s *Stream) expire(ctx context.Context, session string, terms owedTerms, cutoff int64) error {
	lane := s.lane(session)
	lane.write.Lock()
	defer lane.write.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Every row is read before anything is written: a connection that streams
	// a result takes no other statement until it is done.
	rows, err := tx.QueryContext(ctx, `
		select id, kind, payload, queued_at from bridge_stream
		where address = $1 and queued_at < $2 order by id`, session, cutoff)
	if err != nil {
		return err
	}
	var (
		lost loss
		last int64
	)
	for rows.Next() {
		var (
			kind, payload string
			queuedAt      int64
		)
		if err := rows.Scan(&last, &kind, &payload, &queuedAt); err != nil {
			rows.Close()
			return err
		}
		lost.add(kind, []byte(payload), time.UnixMilli(queuedAt))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if last == 0 {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		delete from bridge_stream where address = $1 and queued_at < $2 and id <= $3`,
		session, cutoff, last); err != nil {
		return err
	}
	if lost.reported(terms.mapped) {
		gap, err := json.Marshal(keyWord(session, terms.agentID, "gap", lost.extra(gapWindow)))
		if err != nil {
			return err
		}
		if err := insertItem(tx, session, itemEvent, gap); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if lost.fresh > 0 {
		s.log.Errorf("%d item(s) for %s went unread since %s, dropped them",
			lost.fresh, session, lost.from.UTC().Format(time.RFC3339))
	}
	s.wake(lane)
	return nil
}
