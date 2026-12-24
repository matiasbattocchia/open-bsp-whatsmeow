package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
)

// A file is held in memory whole while it is handled, so what the files handled at
// once may take is a budget, and one that does not fit waits. What waits, waits for
// its own kind alone. The files being carried (downloaded, sent, a profile's picture)
// and the ones being read off the stream have a budget each, and in either the small
// files and the large ones have a lane each: a small file never waits for a large one
// to fit, and a lane is served in the order it is asked, so a large one is not passed
// over by those that would fit before it. History syncs have a lane of their own.

const (
	// SMALL_FILE is the largest file that goes by the small lane.
	SMALL_FILE = 4 << 20

	// FILE_COPIES is how many times a file is counted: as it is read and as it is
	// handed on, it is there twice.
	FILE_COPIES = 2

	// CARRY_SMALL and CARRY_LARGE are the lanes of the files being carried: the
	// large one is what the largest file takes. READ_SMALL and READ_LARGE are the
	// ones of the files read off the stream (GET /media) and of the pictures read
	// through the bridge.
	CARRY_SMALL = 32 << 20
	CARRY_LARGE = FILE_COPIES * MEDIA_MAX
	READ_SMALL  = 32 << 20
	READ_LARGE  = FILE_COPIES * STREAM_MEDIA_MAX

	// HISTORY_MEMORY is what the history syncs imported at once add up to, a larger
	// one being imported alone.
	HISTORY_MEMORY = 32 << 20
)

// The budgets are the process's, whatever sessions it holds. Nothing that has room in a
// lane waits for room in another.
var (
	carryBudget = &budget{small: newLane(CARRY_SMALL), large: newLane(CARRY_LARGE)}
	readBudget  = &budget{small: newLane(READ_SMALL), large: newLane(READ_LARGE)}
	historyLane = newLane(HISTORY_MEMORY)
)

type budget struct{ small, large *lane }

// hold waits until a file of size bytes fits beside the others of its lane. A file for
// a receiver of its own (a push session's) counts against that receiver too, by its
// address.
func (b *budget) hold(ctx context.Context, size int64, receiver string) (*room, error) {
	lane := b.large
	if size <= SMALL_FILE {
		lane = b.small
	}
	return lane.hold(ctx, max(size, 1)*FILE_COPIES, receiver)
}

// lane is memory given in the order it is asked.
type lane struct {
	size   int64
	memory *semaphore.Weighted

	// What one receiver's files may take: half, counted as they are while it takes
	// them, once each. A receiver may take minutes over a file, and its sessions'
	// files are never all that the lane holds meanwhile.
	mu     sync.Mutex
	shares map[string]*semaphore.Weighted
}

func newLane(size int64) *lane {
	return &lane{size: size, memory: semaphore.NewWeighted(size), shares: map[string]*semaphore.Weighted{}}
}

func (l *lane) hold(ctx context.Context, weight int64, receiver string) (*room, error) {
	held := &room{lane: l, weight: min(weight, l.size)}
	if receiver != "" {
		l.mu.Lock()
		if l.shares[receiver] == nil {
			l.shares[receiver] = semaphore.NewWeighted(l.size / 2)
		}
		held.share, held.shared = l.shares[receiver], held.weight/FILE_COPIES
		l.mu.Unlock()
		if err := held.share.Acquire(ctx, held.shared); err != nil {
			return nil, err
		}
	}
	if err := l.memory.Acquire(ctx, held.weight); err != nil {
		if held.share != nil {
			held.share.Release(held.shared)
		}
		return nil, err
	}
	return held, nil
}

// room is what one file has of a lane. A nil one is no room at all.
type room struct {
	lane   *lane
	weight int64
	share  *semaphore.Weighted
	shared int64
}

// keep gives back what the file no longer takes: it is there once by now, in size bytes.
func (r *room) keep(size int64) {
	if r == nil || size >= r.weight {
		return
	}
	r.lane.memory.Release(r.weight - size)
	r.weight = size
}

// leave gives the room back, once the file's bytes are let go.
func (r *room) leave() {
	if r == nil {
		return
	}
	r.keep(0)
	if r.share != nil {
		r.share.Release(r.shared)
		r.share = nil
	}
}

// A file on its way holds its room, and its session's events, for as long as it takes,
// and a connection that stays open and says nothing takes for ever. So a transfer ends
// when nothing of it moved for a while, however long the whole of it takes.
var (
	// DOWNLOAD_STALL is how long a server may send nothing of a file before the
	// next one is asked, and DOWNLOAD_PATIENCE how long nothing may come from any.
	DOWNLOAD_STALL    = 20 * time.Second
	DOWNLOAD_PATIENCE = time.Minute

	// DOWNLOAD_RETRY is the wait before each try again of a download that stalled,
	// its room given back meanwhile: as many tries as one that fails gets.
	DOWNLOAD_RETRY = []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 4 * time.Second}

	// UPLOAD_STALL is how long the other end may take nothing of a file it is sent,
	// and UPLOAD_ANSWER how long WhatsApp has to answer once it was sent whole.
	UPLOAD_STALL  = 30 * time.Second
	UPLOAD_ANSWER = 2 * time.Minute

	// READ_STALL is how long a reader may take nothing of a file it is answered, less
	// than the readers behind it wait for theirs, and FILE_READ_TIMEOUT how long it
	// has for the whole of it.
	READ_STALL        = 10 * time.Second
	FILE_READ_TIMEOUT = 10 * time.Minute
)

// errStalled is a transfer nothing moved in.
var errStalled = errors.New("the transfer stalled")

// stall ends a transfer, by its context, when nothing moves in it. A nil one ends none.
type stall struct {
	after time.Duration
	timer *time.Timer
}

func watchStall(cancel context.CancelCauseFunc, after time.Duration) *stall {
	return &stall{after, time.AfterFunc(after, func() {
		cancel(fmt.Errorf("%w: nothing moved for %s", errStalled, after))
	})}
}

func (s *stall) moved() {
	if s != nil {
		s.timer.Reset(s.after)
	}
}

func (s *stall) stop() {
	if s != nil {
		s.timer.Stop()
	}
}

// ofStall is err, or the stall that ended ctx when that is what err comes from.
func ofStall(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); err != nil && errors.Is(cause, errStalled) {
		return cause
	}
	return err
}

// sending is a body as it is sent, its stall held off by what the other end takes; once
// it took everything it has answer to say so.
type sending struct {
	io.Reader
	stall  *stall
	answer time.Duration
}

func (b sending) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF {
		b.stall.timer.Reset(b.answer)
	} else {
		b.stall.moved()
	}
	return n, err
}

func (b sending) Close() error {
	if closer, ok := b.Reader.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

// boundedAnswer is an answer whose reader has READ_STALL for each piece of it, and
// FILE_READ_TIMEOUT for the whole: a file's bytes are held until its reader has them,
// so one that stops reading is let go, and the file is there for its next try. Once it
// is answered, unbound lifts the bound.
type boundedAnswer struct {
	http.ResponseWriter
	until time.Time
}

func boundReader(w http.ResponseWriter) *boundedAnswer {
	return &boundedAnswer{w, time.Now().Add(FILE_READ_TIMEOUT)}
}

func (a *boundedAnswer) Write(p []byte) (written int, err error) {
	for {
		by := time.Now().Add(READ_STALL)
		if by.After(a.until) {
			by = a.until
		}
		_ = http.NewResponseController(a.ResponseWriter).SetWriteDeadline(by)
		piece := p[written:min(written+64<<10, len(p))]
		n, err := a.ResponseWriter.Write(piece)
		if written += n; err != nil || written == len(p) {
			return written, err
		}
	}
}

func (a *boundedAnswer) unbind() {
	_ = http.NewResponseController(a.ResponseWriter).SetWriteDeadline(time.Time{})
}
