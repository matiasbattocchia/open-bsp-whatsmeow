package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
)

// What the bridge asks of WhatsApp on a consumer's behalf is limited per account
// (the number, whichever owner's session asks) and per call family, so that a
// burst of reads never reaches the platform. Two things hold a call back:
//
//   - the bridge's own budget, where a family has one: a person's profile is read
//     at most PROFILE_BATCH times per PROFILE_TICK for consumers, the pace the
//     bridge reads the people it meets at by itself (profiles.go);
//   - a flood: WhatsApp refusing a call for its rate (IQ 419 or 429) starts a
//     ladder, FLOOD_FIRST doubling up to FLOOD_MOST, and while a rung lasts every
//     call of the family is refused at once. A call that goes through starts the
//     ladder over.
//
// A wait of LIMIT_ABSORB or less the bridge sits out itself; a longer one is
// refused, saying how long: 429 with Retry-After under contract 2, and contract
// 1's 503 without it.
const (
	LIMIT_ABSORB = 5 * time.Second
	FLOOD_FIRST  = 5 * time.Second
	FLOOD_MOST   = 5 * time.Minute
)

// callFamily is a kind of call WhatsApp rates on its own.
type callFamily string

const (
	// usync: whether a number is on WhatsApp, and what it says of a person
	familyPeople callFamily = "people"
	// a profile picture's link
	familyPicture callFamily = "picture"
	// a group's info
	familyGroups callFamily = "groups"
	// whatever a dispatch sends
	familySend callFamily = "send"
)

// budgetOf is how many calls of a family the bridge makes per window on a
// consumer's behalf; zero when the family has no budget, only floods.
func budgetOf(family callFamily) (calls int, window time.Duration) {
	if family == familyPeople {
		return PROFILE_BATCH, PROFILE_TICK
	}
	return 0, 0
}

// limits is every account's record, by family. The zero value is ready; now and
// sleep are a test's clock, nil the wall's.
type limits struct {
	mu      sync.Mutex
	records map[limitKey]*limitRecord

	now   func() time.Time
	sleep func(context.Context, time.Duration) error
}

type limitKey struct {
	account string
	family  callFamily
}

// limitRecord is one account's family: the flood it is under, the rung it
// reached, and when each call of its budget's window went.
type limitRecord struct {
	until time.Time
	rung  time.Duration
	calls []time.Time
}

func (l *limits) clock() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

func (l *limits) wait(ctx context.Context, d time.Duration) error {
	if l.sleep != nil {
		return l.sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// record answers the account's family, the lock held.
func (l *limits) record(account string, family callFamily) *limitRecord {
	if l.records == nil {
		l.records = make(map[limitKey]*limitRecord)
	}
	key := limitKey{account, family}
	rec := l.records[key]
	if rec == nil {
		rec = &limitRecord{}
		l.records[key] = rec
	}
	return rec
}

// reserve answers how long a call of n budgeted calls must wait: until the flood
// ends, or until n of the budget's calls are free. Zero is go now, and the calls
// are taken.
func (l *limits) reserve(account string, family callFamily, n int) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock()
	rec := l.record(account, family)
	if rec.until.After(now) {
		return rec.until.Sub(now)
	}
	budget, window := budgetOf(family)
	if budget == 0 || n <= 0 {
		return 0
	}
	n = min(n, budget)
	kept := rec.calls[:0]
	for _, at := range rec.calls {
		if now.Sub(at) < window {
			kept = append(kept, at)
		}
	}
	rec.calls = kept
	if over := len(rec.calls) + n - budget; over > 0 {
		// the over-th oldest call leaving the window frees the last one needed
		return rec.calls[over-1].Add(window).Sub(now)
	}
	for range n {
		rec.calls = append(rec.calls, now)
	}
	return 0
}

// flooded answers how long the account's family is still under a flood, zero
// when it is not.
func (l *limits) flooded(account string, family callFamily) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock()
	if rec := l.record(account, family); rec.until.After(now) {
		return rec.until.Sub(now)
	}
	return 0
}

// flood is WhatsApp refusing a call of the family for its rate: the ladder
// climbs a rung, and the family waits it out. It answers the wait.
func (l *limits) flood(account string, family callFamily) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.record(account, family)
	if rec.rung == 0 {
		rec.rung = FLOOD_FIRST
	} else {
		rec.rung = min(2*rec.rung, FLOOD_MOST)
	}
	rec.until = l.clock().Add(rec.rung)
	return rec.rung
}

// cleared is a call of the family that went through: the next flood starts the
// ladder over.
func (l *limits) cleared(account string, family callFamily) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.record(account, family).rung = 0
}

// isFlood is WhatsApp refusing a call for its rate.
func isFlood(err error) bool {
	var iq *whatsmeow.IQError
	return errors.As(err, &iq) && (iq.Code == 419 || iq.Code == 429)
}

// rateLimited is a call refused for a rate: the bridge's own budget, or a flood
// WhatsApp started. Nothing went out; wait says when to try again.
type rateLimited struct {
	family callFamily
	wait   time.Duration
	cause  error
}

func (e *rateLimited) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("rate limited on %s, retry in %ds: %v", e.family, retryAfter(e.wait), e.cause)
	}
	return fmt.Sprintf("rate limited on %s, retry in %ds", e.family, retryAfter(e.wait))
}

func (e *rateLimited) Unwrap() error { return e.cause }

// retryAfter is a wait in the whole seconds Retry-After says, never less than one.
func retryAfter(wait time.Duration) int {
	return max(1, int(math.Ceil(wait.Seconds())))
}

// limited makes call, n of the family's budget, under the session's account's
// limit. A wait the bridge may sit out it sits out, once a flood that WhatsApp
// starts included; a longer one is *rateLimited, and call is not made.
func (m *Manager) limited(ctx context.Context, session *Session, family callFamily, n int, call func() error) error {
	account := session.Address
	waited, tried := time.Duration(0), false
	for {
		if wait := m.limits.reserve(account, family, n); wait > 0 {
			if waited+wait > LIMIT_ABSORB {
				return &rateLimited{family: family, wait: wait}
			}
			if err := m.limits.wait(ctx, wait); err != nil {
				return err
			}
			waited += wait
			continue
		}
		err := call()
		if !isFlood(err) {
			if err == nil {
				m.limits.cleared(account, family)
			}
			return err
		}
		wait := m.limits.flood(account, family)
		m.log.Warnf("WhatsApp rate-limits %s on %s for %s: %v", account, family, wait, err)
		if tried || waited+wait > LIMIT_ABSORB {
			return &rateLimited{family: family, wait: wait, cause: err}
		}
		tried = true
	}
}

// limitedAnswer refuses a call for a rate: 429 with Retry-After under contract
// 2, and 503 under contract 1, whose consumers retry a 503 and read any 4xx as
// for good. ok is false when err is no rate limit, and nothing was written.
func limitedAnswer(w http.ResponseWriter, r *http.Request, err error) bool {
	var limited *rateLimited
	if !errors.As(err, &limited) {
		return false
	}
	seconds := retryAfter(limited.wait)
	w.Header().Set("Retry-After", strconv.Itoa(seconds))
	status := http.StatusServiceUnavailable
	if speaks2(r) {
		status = http.StatusTooManyRequests
	}
	apiError(w, r, status, "rate_limited", err.Error(), map[string]any{"retry_after": seconds})
	return true
}
