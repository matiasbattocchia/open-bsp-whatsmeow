package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
)

// A file is handled whole: its bytes are read, decrypted or encrypted, and handed
// to the store, a receiver or WhatsApp. What a file weighs is its sender's word,
// and anybody who knows the number sends one. So a file is refused by the size it
// declares before a byte of it is read, no more than its limit is read whatever
// it declared, the files handled at once have to fit in memory (room.go), and a
// message whose file stopped the process is not let stop it without end
// (MEDIA_TRIES).

const (
	// MEDIA_MAX is the largest file the bridge reads for a push session, whose
	// receiver has a cap of its own: the most a send may carry too. A stream
	// keeps smaller ones (STREAM_MEDIA_MAX).
	MEDIA_MAX = 100 << 20

	// PICTURE_MAX is the largest profile picture the bridge reads.
	PICTURE_MAX = 10 << 20

	// HISTORY_INFLATES is how many times larger than its download a history sync
	// is taken to be until it is known.
	HISTORY_INFLATES = 8

	// MEDIA_TRIES is how many times the process may stop while it handles one
	// message's file: past it the message arrives without the file.
	MEDIA_TRIES = 3
)

// HISTORY_MAX is the largest history sync the bridge imports, inflated
// (HISTORY_MAX_MB); one is downloaded up to half of it. Read into its messages a sync
// takes many times its size, some 45 when they are a few words long (README, History
// and memory).
var HISTORY_MAX int64 = DEFAULT_HISTORY_MAX_MB << 20

// importUpTo sets the largest history sync imported, which what the ones imported at
// once add up to is never over.
func importUpTo(mb int) {
	HISTORY_MAX = int64(mb) << 20
	historyLane = newLane(min(HISTORY_MEMORY, HISTORY_MAX))
}

// errOverLimit is a file larger than what was to be read of it.
var errOverLimit = errors.New("the file is larger than what is read of it")

// MEDIA_SEAL is what WhatsApp's encryption adds to a file at most: the padding of
// its last block and the MAC after it.
const MEDIA_SEAL = 16 + 10

type mediaReadKey struct{}

// mediaRead is what a download by the session's client may do: read so many bytes of a
// file, while they come.
type mediaRead struct {
	most  int64
	stall *stall
}

// mediaTransport is how a session's client reaches WhatsApp's media servers. The
// client reads an answer to its end into memory, however long it is and however long it
// takes, so the answer is cut here: reading past the limit is errOverLimit, and a
// server that sends nothing for DOWNLOAD_STALL is errStalled. A file sent ends the same
// way, when WhatsApp takes nothing of it.
type mediaTransport struct {
	inner http.RoundTripper
}

func (t mediaTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	allowed, ok := req.Context().Value(mediaReadKey{}).(mediaRead)
	if !ok {
		allowed.most = MEDIA_MAX
	}
	ctx, cancel := context.WithCancelCause(req.Context())
	bounded, watch := req.WithContext(ctx), watchStall(cancel, DOWNLOAD_STALL)
	if req.Body != nil {
		watch.stop()
		watch = watchStall(cancel, UPLOAD_STALL)
		bounded.Body = sending{req.Body, watch, UPLOAD_ANSWER}
	}
	resp, err := t.inner.RoundTrip(bounded)
	watch.stop()
	if err != nil {
		if err = ofStall(ctx, err); req.Body != nil || !errors.Is(err, errStalled) {
			return nil, err
		}
		// Said at the first read, not here, as is an answer too long: the client
		// takes an error of the transport's for the network's, and asks the same
		// server again before it asks the next one.
		return &http.Response{
			Status: "200 OK", StatusCode: http.StatusOK, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
			Header: http.Header{}, ContentLength: -1, Request: req, Body: failing{err},
		}, nil
	}
	left := allowed.most + MEDIA_SEAL
	if resp.ContentLength > left {
		left = -1
	}
	resp.Body = &mediaBody{ReadCloser: resp.Body, left: left, ctx: ctx,
		stalls: [2]*stall{watchStall(cancel, DOWNLOAD_STALL), allowed.stall}}
	return resp, nil
}

// mediaBody is an answer read up to a limit, while it comes.
type mediaBody struct {
	io.ReadCloser
	left   int64 // -1: nothing of it is read
	ctx    context.Context
	stalls [2]*stall // the server's and the whole download's
}

func (b *mediaBody) Read(p []byte) (int, error) {
	if b.left < 0 {
		return 0, errOverLimit
	}
	if int64(len(p)) > b.left+1 {
		p = p[:b.left+1] // one past the limit tells an answer that ends there from one that goes on
	}
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.stalls[0].moved()
		b.stalls[1].moved()
	}
	if b.left -= int64(n); b.left < 0 {
		return 0, errOverLimit
	}
	return n, ofStall(b.ctx, err)
}

func (b *mediaBody) Close() error {
	b.stalls[0].stop()
	return b.ReadCloser.Close()
}

// failing is an answer whose first read is an error.
type failing struct{ err error }

func (b failing) Read([]byte) (int, error) { return 0, b.err }
func (failing) Close() error               { return nil }

// newMediaHTTP is the HTTP client a session's client downloads and uploads with:
// its own connections, as whatsmeow gives it, behind the limits.
func newMediaHTTP() *http.Client {
	return &http.Client{Transport: mediaTransport{http.DefaultTransport.(*http.Transport).Clone()}}
}

// mediaMax is the largest medium the session's receiver is handed, and whose
// limit it is.
func mediaMax(session *Session) (most int64, whose string) {
	if _, pulls := session.receiver.(*Stream); pulls {
		return STREAM_MEDIA_MAX, "the stream keeps"
	}
	return MEDIA_MAX, "the bridge reads"
}

// download is a file read from WhatsApp's media servers into memory.
type download struct {
	declared, most int64
	hold           func(ctx context.Context, size int64) (*room, error)
	read           func(ctx context.Context) ([]byte, error)

	// touch is called as there is room, before a byte is read, and let when the room
	// is given back for another try: a process that stops in between stopped over
	// the file, one that stops while the file waits did not.
	touch func() error
	let   func()
}

// run downloads the file and answers it with the room its bytes take, which the caller
// leaves once they are let go. It takes the room its sender declared for it. One that
// is larger after all, and there are senders who say it wrong, is read again with the
// most there is, as is one that declares nothing. One that stalls gives its room back,
// for the files that wait, and is asked for again (DOWNLOAD_RETRY).
func (d download) run(ctx context.Context) ([]byte, *room, error) {
	size, stalls := d.declared, 0
	if size <= 0 || size > d.most {
		size = d.most
	}
	for {
		data, held, err := d.once(ctx, size)
		var wait time.Duration
		switch {
		case err == nil:
			return data, held, nil
		case errors.Is(err, errOverLimit) && size < d.most:
			size = d.most
		case errors.Is(err, errStalled) && stalls < len(DOWNLOAD_RETRY):
			wait = DOWNLOAD_RETRY[stalls]
			stalls++
		default:
			return nil, nil, err
		}
		d.let()
		time.Sleep(wait)
	}
}

// once is one try at the file, with the room it has: kept when the file came, and given
// back however else the try ends.
func (d download) once(ctx context.Context, size int64) ([]byte, *room, error) {
	held, err := d.hold(ctx, size)
	if err != nil {
		return nil, nil, err
	}
	came := false
	defer func() {
		if !came {
			held.leave()
		}
	}()
	if err := d.touch(); err != nil {
		return nil, nil, err
	}
	data, err := d.within(ctx, size)
	if err != nil {
		return nil, nil, err
	}
	came = true
	return data, held, nil
}

// within has the client read the file, so many bytes at most: errOverLimit when it has
// more, errStalled when nothing of it came for DOWNLOAD_PATIENCE, whatever the client
// was waiting for.
func (d download) within(ctx context.Context, size int64) ([]byte, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	watch := watchStall(cancel, DOWNLOAD_PATIENCE)
	defer watch.stop()
	data, err := d.read(context.WithValue(ctx, mediaReadKey{}, mediaRead{size, watch}))
	if err != nil {
		return nil, ofStall(ctx, err)
	}
	if int64(len(data)) > size {
		return nil, errOverLimit
	}
	return data, nil
}

// errUncounted is a file, or a history sync, left untouched because the try could not
// be counted: the store refuses its writes, so the message is left for WhatsApp to
// deliver again, and the sync for the next connection.
var errUncounted = errors.New("the try could not be counted")

// mediaTry is what the tries at message id's file are kept under, beside those at
// writing the message (bridge_intake_tries): an id holds no space.
func mediaTry(id string) string {
	return "media " + id
}

// carryMedium hands the medium of message id to the session's receiver, and
// answers its uri and its size. The try is counted in the store once there is room for
// the medium, before a byte is read, and forgotten once the bytes are let go, so what
// is left of it says that the process stopped in between.
func (m *Manager) carryMedium(session *Session, id string, media *inboundMedia) (uri string, size int64, err error) {
	most, whose := mediaMax(session)
	if media.size > uint64(most) {
		return "", 0, fmt.Errorf("store media: a medium of %d bytes is over the %d %s", media.size, most, whose)
	}

	receiver, key, touched := session.receiver.Base(), session.key().String(), false
	data, held, err := download{
		declared: int64(media.size),
		most:     most,
		hold: func(ctx context.Context, size int64) (*room, error) {
			return carryBudget.hold(ctx, size, receiver)
		},
		read: func(ctx context.Context) ([]byte, error) {
			return m.wireOf(session).Download(ctx, media.source)
		},
		touch: func() error {
			tries, err := m.countTry(key, mediaTry(id))
			if err != nil {
				return fmt.Errorf("%w: %v", errUncounted, err)
			}
			if tries > MEDIA_TRIES {
				// kept until the message is written, which may take another delivery
				return fmt.Errorf("the bridge stopped %d times while it handled this file", tries-1)
			}
			touched = true
			return nil
		},
		let: func() {
			m.uncountTry(key, mediaTry(id))
			touched = false
		},
	}.run(context.Background())
	defer held.leave()
	switch {
	case errors.Is(err, errOverLimit):
		err = fmt.Errorf("store media: a medium declared as %d bytes is over the %d %s", media.size, most, whose)
	case err != nil:
		err = fmt.Errorf("download media: %w", err)
	default:
		if receiver != "" {
			held.keep(int64(len(data))) // posted as it is, with no copy (OpenBSP.upload)
		}
		if uri, err = session.receiver.UploadMedia(session, media.name, media.mime, data); err != nil {
			err = fmt.Errorf("store media: %w", err)
		}
	}
	if touched {
		m.forgetTry(key, mediaTry(id))
	}
	return uri, int64(len(data)), err
}

// fetchHistory fetches a kept history sync and reads it, once what it inflates to is
// known to fit; whatsmeow keeps the names, secrets and settings it carries. Its try is
// counted while it has room, and is not while it waits for some. held is its room,
// left once it is imported.
func (m *Manager) fetchHistory(ctx context.Context, session *Session, row *pendingHistory) (*waHistorySync.HistorySync, *room, error) {
	touch := func() error {
		if err := m.countHistoryTries(row, row.tries+1); err != nil {
			return fmt.Errorf("%w: %v", errUncounted, err)
		}
		return nil
	}
	let := func() { m.uncountHistory(session.key().String(), row) }

	var held *room
	blob := row.notif.GetInitialHistBootstrapInlinePayload()
	if blob == nil {
		var err error
		size, most := row.notif.GetFileLength(), HISTORY_MAX/2
		if size > uint64(most) {
			return nil, nil, fmt.Errorf("a history sync of %d bytes is over the %d the bridge reads", size, most)
		}
		if blob, held, err = (download{
			declared: int64(size),
			most:     most,
			hold: func(ctx context.Context, size int64) (*room, error) {
				return historyLane.hold(ctx, size*HISTORY_INFLATES, "")
			},
			read:  func(ctx context.Context) ([]byte, error) { return session.Client.Download(ctx, &row.notif) },
			touch: touch,
			let:   let,
		}).run(ctx); err != nil {
			return nil, nil, fmt.Errorf("failed to download: %w", err)
		}
	}
	read := false
	defer func() {
		if !read {
			held.leave()
		}
	}()

	inflated, err := inflatedSize(blob)
	if err != nil {
		return nil, nil, err
	}
	weight := min(inflated+int64(len(blob)), historyLane.size)
	if held == nil || held.weight < weight {
		if held != nil {
			held.leave()
			let()
		}
		if held, err = historyLane.hold(ctx, weight, ""); err != nil {
			return nil, nil, err
		}
		if err = touch(); err != nil {
			return nil, nil, err
		}
	}
	held.keep(weight)
	// handed the bytes, whatsmeow downloads nothing
	data, err := session.Client.DownloadHistorySync(ctx, &waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob}, true)
	if err != nil {
		return nil, nil, err
	}
	read = true
	return data, held, nil
}

// inflatedSize is what a history sync's blob inflates to, read without keeping it.
func inflatedSize(blob []byte) (int64, error) {
	reader, err := zlib.NewReader(bytes.NewReader(blob))
	if err != nil {
		return 0, fmt.Errorf("failed to prepare to decompress: %w", err)
	}
	size, err := io.Copy(io.Discard, io.LimitReader(reader, HISTORY_MAX+1))
	if err != nil {
		return 0, fmt.Errorf("failed to decompress: %w", err)
	}
	if size > HISTORY_MAX {
		return 0, fmt.Errorf("a history sync of %d bytes inflates to more than the %d the bridge imports", len(blob), HISTORY_MAX)
	}
	return size, nil
}

// fetchMedia reads the file a dispatch names by link, up to one byte past most, so
// that a larger one shows, and answers it with its room. The storage has wait to
// answer, and as much again to give the file over, while it sends some of it every
// DOWNLOAD_STALL: one that hangs would hold the dispatch, its key and the room for
// good. It ends with ctx, its caller's. An error comes
// with the dispatch's status, 422 for a file that stays missing and 503 for the
// rest, and never says the link, which is signed: whoever reads it could take the
// file, and the answer is kept, by the bridge and by its caller, and logged.
func fetchMedia(ctx context.Context, link string, most int64, wait time.Duration) (data []byte, held *room, status int, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	late := time.AfterFunc(wait, func() { cancel(fmt.Errorf("storage took over %s", wait)) })
	defer late.Stop()
	failed := func(doing string, err error) ([]byte, *room, int, error) {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return nil, nil, http.StatusServiceUnavailable, fmt.Errorf("%s media: %w", doing, withoutLink(err))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return failed("fetch", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return failed("fetch", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		// A file storage no longer has, or never had, stays missing.
		status := http.StatusUnprocessableEntity
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			status = http.StatusServiceUnavailable
		}
		return nil, nil, status, fmt.Errorf("fetch media: storage responded %d", resp.StatusCode)
	}

	late.Stop() // the wait for room is not the storage's
	held, err = holdAnswer(ctx, carryBudget, resp, most)
	if err != nil {
		return failed("read", err)
	}
	late.Reset(wait)
	watch := watchStall(cancel, DOWNLOAD_STALL)
	defer watch.stop()
	body := &mediaBody{ReadCloser: resp.Body, left: most + 1, ctx: ctx, stalls: [2]*stall{watch}}
	data, err = io.ReadAll(io.LimitReader(body, most+1))
	if err != nil {
		held.leave()
		return failed("read", err)
	}
	return data, held, http.StatusOK, nil
}

// holdAnswer waits for the room resp's body takes in budget, of which no more than most
// is read, by the size it says.
func holdAnswer(ctx context.Context, budget *budget, resp *http.Response, most int64) (*room, error) {
	size := resp.ContentLength
	if size < 0 || size > most {
		size = most
	}
	return budget.hold(ctx, size, "")
}

// withoutLink is err without the link it is about, which net/url and net/http quote
// in theirs, whole or the piece of it that does not parse.
func withoutLink(err error) error {
	var about *url.Error
	for errors.As(err, &about) {
		if about.Op == "parse" {
			return errors.New("not an address that parses")
		}
		err = about.Err
	}
	if strings.Contains(err.Error(), "Location header") {
		return errors.New("storage redirected to an address that does not parse")
	}
	return err
}
