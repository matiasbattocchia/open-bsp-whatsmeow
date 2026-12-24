package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// A dispatch that carries an Idempotency-Key is sent once per session and key
// (API.md, Idempotency). Its answer is kept for IDEMPOTENCY_KEEP:
//
//   - a key not seen, or not seen within the keep: sent, and the answer kept;
//   - a key still being sent: 409 in_flight, Retry-After: 1;
//   - a key answered 2xx or 422: the same answer, Idempotent-Replayed, nothing
//     sent;
//   - a key answered anything else (a 429 or a 503 among them): sent again,
//     since nothing went out;
//   - a key sent with another body: 422 key_reused.
//
// WhatsApp's id for the message is derived from the session and the key, so a
// send again after a crash between the send and its answer carries the id the
// first one did, and the answer and the echo name one external id.
const (
	IDEMPOTENCY_KEEP    = 24 * time.Hour
	IDEMPOTENCY_KEY_MAX = 128
	// how often the keys past their keep are dropped
	IDEMPOTENCY_PRUNE = 10 * time.Minute
)

// The states of a key's row: being sent, by this process or by one that ended
// before its answer, or answered for good.
const (
	keySending  = "sending"
	keyAnswered = "answered"
	keyOpen     = "open"
)

// createDispatchesTable makes the kept keys' table.
func createDispatchesTable(ctx context.Context, db *sql.DB) error {
	for _, statement := range []string{
		`create table if not exists bridge_dispatches (
			session      text not null,
			idem_key     text not null,
			body_hash    text not null,
			state        text not null,
			status       integer not null default 0,
			content_type text not null default '',
			answer       text not null default '',
			at           bigint not null,
			primary key (session, idem_key)
		)`,
		`create index if not exists bridge_dispatches_at on bridge_dispatches (at)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create bridge_dispatches: %w", err)
		}
	}
	return nil
}

// dispatchKeys is what this process is sending, by session and key: a row in the
// sending state that is not here was left by a process that ended.
type dispatchKeys struct {
	mu      sync.Mutex
	sending map[string]bool
	pruned  time.Time
}

// keptAnswer is a dispatch's answer as it was written.
type keptAnswer struct {
	status      int
	contentType string
	body        string
}

// claim is what a key says of a dispatch: send it (claimed), or answer what is
// kept, or refuse it.
type claim struct {
	send    bool
	replay  *keptAnswer
	running bool
	reused  bool
}

func keyOf(session, key string) string { return session + "\x00" + key }

// claim looks the key up and, when the dispatch is to be sent, claims it for
// this process.
func (k *dispatchKeys) claim(ctx context.Context, db *sql.DB, session, key string, hash bodyHashes) (claim, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	cutoff := now.Add(-IDEMPOTENCY_KEEP).UnixMilli()
	if now.Sub(k.pruned) > IDEMPOTENCY_PRUNE {
		if _, err := db.ExecContext(ctx, `delete from bridge_dispatches where at < $1`, cutoff); err != nil {
			return claim{}, err
		}
		k.pruned = now
	}

	var (
		kept     keptAnswer
		keptHash string
		state    string
		at       int64
	)
	err := db.QueryRowContext(ctx, `
		select body_hash, state, status, content_type, answer, at from bridge_dispatches
		where session = $1 and idem_key = $2`, session, key,
	).Scan(&keptHash, &state, &kept.status, &kept.contentType, &kept.body, &at)
	switch {
	case errors.Is(err, sql.ErrNoRows) || (err == nil && at < cutoff):
		// not seen, or not within the keep: sent
	case err != nil:
		return claim{}, err
	case keptHash != hash.body && keptHash != hash.linked:
		return claim{reused: true}, nil
	case state == keyAnswered:
		return claim{replay: &kept}, nil
	case k.sending[keyOf(session, key)]:
		return claim{running: true}, nil
	}
	if _, err := db.ExecContext(ctx, `
		insert into bridge_dispatches (session, idem_key, body_hash, state, status, content_type, answer, at)
		values ($1, $2, $3, $4, 0, '', '', $5)
		on conflict (session, idem_key) do update set
			body_hash = excluded.body_hash, state = excluded.state, status = 0,
			content_type = '', answer = '', at = excluded.at`,
		session, key, hash.body, keySending, now.UnixMilli(),
	); err != nil {
		return claim{}, err
	}
	if k.sending == nil {
		k.sending = make(map[string]bool)
	}
	k.sending[keyOf(session, key)] = true
	return claim{send: true}, nil
}

// settle keeps a sent dispatch's answer, when it is one the same send would
// meet again: a 2xx, or a 422. Any other leaves the key to be sent again, and so
// does a send that answered nothing (it panicked).
func (k *dispatchKeys) settle(ctx context.Context, db *sql.DB, session, key string, answer keptAnswer) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.sending, keyOf(session, key))
	state := keyOpen
	if (answer.status >= 200 && answer.status < 300) || answer.status == http.StatusUnprocessableEntity {
		state = keyAnswered
	} else {
		answer = keptAnswer{}
	}
	_, err := db.ExecContext(ctx, `
		update bridge_dispatches set state = $1, status = $2, content_type = $3, answer = $4, at = $5
		where session = $6 and idem_key = $7`,
		state, answer.status, answer.contentType, answer.body, time.Now().UnixMilli(), session, key)
	return err
}

// keepingWriter keeps what a send answers, as it passes it on.
type keepingWriter struct {
	http.ResponseWriter
	answer keptAnswer
	body   strings.Builder
}

func (w *keepingWriter) WriteHeader(status int) {
	if w.answer.status == 0 {
		w.answer.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *keepingWriter) Write(b []byte) (int, error) {
	if w.answer.status == 0 {
		w.answer.status = http.StatusOK
	}
	w.body.Write(b)
	return w.ResponseWriter.Write(b)
}

// bodyHashes is what a dispatch asks for, as the bridge reads it: two bodies that
// differ in their spelling alone ask for the same. So do two that differ in the
// link their file is fetched from: a caller signs a new one for each try, and the
// file is the content's. linked is the hash with the link, which v0.4.0 kept, and
// its keys are still sent again; for a body with no link the two are one.
type bodyHashes struct{ body, linked string }

func hashBody(req dispatchRequest) (hashes bodyHashes, err error) {
	if hashes.linked, err = hashOf(req); err != nil {
		return hashes, err
	}
	req.MediaURL = ""
	hashes.body, err = hashOf(req)
	return hashes, err
}

func hashOf(req dispatchRequest) (string, error) {
	canonical, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// keyedMessageID is the id WhatsApp knows a keyed dispatch's message by: the
// session's and the key's alone, in the shape WhatsApp Web's ids take.
func keyedMessageID(session, key string) types.MessageID {
	sum := sha256.Sum256([]byte("open-bsp-whatsmeow/dispatch\x00" + session + "\x00" + key))
	return types.MessageID(whatsmeow.WebMessageIDPrefix + strings.ToUpper(hex.EncodeToString(sum[:9])))
}

// dispatchOnce sends a dispatch, once per its Idempotency-Key when it has one.
func (s *Server) dispatchOnce(w http.ResponseWriter, r *http.Request, session *Session, req dispatchRequest) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		s.send(w, r, session, req, "")
		return
	}
	if len(key) > IDEMPOTENCY_KEY_MAX {
		apiError(w, r, http.StatusBadRequest, "", fmt.Sprintf("Idempotency-Key is %d bytes, at most %d", len(key), IDEMPOTENCY_KEY_MAX), nil)
		return
	}
	hash, err := hashBody(req)
	if err != nil {
		apiError(w, r, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	db := s.manager.store.DB
	sessionKey := session.key().String()
	claimed, err := s.keys.claim(r.Context(), db, sessionKey, key, hash)
	switch {
	case err != nil:
		apiError(w, r, http.StatusInternalServerError, "", "idempotency key: "+err.Error(), nil)
	case claimed.reused:
		apiError(w, r, http.StatusUnprocessableEntity, "key_reused", "Idempotency-Key "+key+" was sent with another body", nil)
	case claimed.running:
		w.Header().Set("Retry-After", "1")
		apiError(w, r, http.StatusConflict, "in_flight", "a dispatch with Idempotency-Key "+key+" is being sent", nil)
	case claimed.replay != nil:
		if claimed.replay.contentType != "" {
			w.Header().Set("Content-Type", claimed.replay.contentType)
		}
		w.Header().Set("Idempotent-Replayed", "true")
		w.WriteHeader(claimed.replay.status)
		_, _ = w.Write([]byte(claimed.replay.body))
	default:
		keeping := &keepingWriter{ResponseWriter: w}
		defer func() {
			keeping.answer.contentType = keeping.Header().Get("Content-Type")
			keeping.answer.body = keeping.body.String()
			if err := s.keys.settle(context.WithoutCancel(r.Context()), db, sessionKey, key, keeping.answer); err != nil {
				s.log.Errorf("Keep the answer to %s's dispatch %s failed: %v", sessionKey, key, err)
			}
		}()
		s.send(keeping, r, session, req, keyedMessageID(sessionKey, key))
	}
}

// handleSessionDispatch is POST /sessions/{session}/dispatch: contract 1's body,
// the session named by the path. A record naming another number of its own is
// refused: what it asks is the other number's.
func (s *Server) handleSessionDispatch(rw http.ResponseWriter, r *http.Request) {
	contract2Route(r)
	ref := r.PathValue("session")
	s.serveDispatch(rw, r, func(w http.ResponseWriter, req dispatchRequest) *Session {
		session, ok := s.session(w, r, ref)
		if !ok {
			return nil
		}
		if session == nil {
			apiError(w, r, http.StatusNotFound, "unknown_session", "unknown session "+ref, nil)
			return nil
		}
		if from := req.Record.OrganizationAddress; from != "" && from != session.Address {
			apiError(w, r, http.StatusUnprocessableEntity, "invalid",
				fmt.Sprintf("the record's organization_address %s is not session %s's number", from, ref), nil)
			return nil
		}
		return session
	})
}
