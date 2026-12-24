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
	"golang.org/x/sync/semaphore"
)

// A file is handled whole: its bytes are read, decrypted or encrypted, and handed
// to the store, a receiver or WhatsApp. What a file weighs is its sender's word,
// and anybody who knows the number sends one. So a file is refused by the size it
// declares before a byte of it is read, no more than its limit is read whatever
// it declared, all the files handled at once fit in MEDIA_MEMORY, and a message
// whose file stopped the process is not let stop it without end (MEDIA_TRIES).

const (
	// MEDIA_MAX is the largest file the bridge reads for a push session, whose
	// receiver has a cap of its own: the most a send may carry too. A stream
	// keeps smaller ones (STREAM_MEDIA_MAX).
	MEDIA_MAX = 100 << 20

	// PICTURE_MAX is the largest profile picture the bridge reads.
	PICTURE_MAX = 10 << 20

	// HISTORY_MAX is the largest history sync the bridge imports, inflated, and
	// HISTORY_BLOB_MAX as it is downloaded. HISTORY_MEMORY is what the ones
	// imported at once add up to, a larger one being imported alone: read into its
	// messages a sync takes several times its size, twenty when they are short.
	HISTORY_MAX      = 128 << 20
	HISTORY_BLOB_MAX = HISTORY_MAX / 2
	HISTORY_MEMORY   = 32 << 20

	// MEDIA_MEMORY is what the files handled at once may take in memory, over
	// every session, and MEDIA_COPIES how many times each is counted: as it is
	// read and as it is handed on, a file is there twice. One that does not fit
	// waits for its turn.
	MEDIA_MEMORY = 256 << 20
	MEDIA_COPIES = 2

	// MEDIA_TRIES is how many times the process may stop while it handles one
	// message's file: past it the message arrives without the file.
	MEDIA_TRIES = 3
)

// mediaMemory and historyMemory are the process's, whatever sessions it holds. An
// import waits for mediaMemory while it holds historyMemory, never the other way
// around.
var (
	mediaMemory   = semaphore.NewWeighted(MEDIA_MEMORY)
	historyMemory = semaphore.NewWeighted(HISTORY_MEMORY)
)

// holdMedia waits until a file of size bytes fits beside those being handled, and
// answers what gives its room back once its bytes are let go.
func holdMedia(ctx context.Context, size int64) (release func(), err error) {
	weight := min(max(size, 1)*MEDIA_COPIES, MEDIA_MEMORY)
	if err := mediaMemory.Acquire(ctx, weight); err != nil {
		return nil, err
	}
	return func() { mediaMemory.Release(weight) }, nil
}

// errOverLimit is a file larger than what was to be read of it.
var errOverLimit = errors.New("the file is larger than what is read of it")

// MEDIA_SEAL is what WhatsApp's encryption adds to a file at most: the padding of
// its last block and the MAC after it.
const MEDIA_SEAL = 16 + 10

type mediaLimitKey struct{}

// readingAtMost has a download by the session's client read a file of size bytes
// at most; one whose context says nothing reads MEDIA_MAX.
func readingAtMost(ctx context.Context, size int64) context.Context {
	return context.WithValue(ctx, mediaLimitKey{}, size)
}

// mediaTransport is how a session's client reaches WhatsApp's media servers. The
// client reads an answer to its end into memory, however long it is, so the
// answer is cut here: reading past the limit is errOverLimit.
type mediaTransport struct {
	inner http.RoundTripper
}

func (t mediaTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.inner.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	limit, ok := req.Context().Value(mediaLimitKey{}).(int64)
	if !ok {
		limit = MEDIA_MAX
	}
	limit += MEDIA_SEAL
	if resp.ContentLength > limit {
		// Refused at the first read, not here: the client takes an error of the
		// transport's for the network's, and asks again.
		limit = -1
	}
	resp.Body = &limitedBody{ReadCloser: resp.Body, left: limit}
	return resp, nil
}

// limitedBody is an answer read up to a limit, and an error past it.
type limitedBody struct {
	io.ReadCloser
	left int64 // -1: nothing of it is read
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.left < 0 {
		return 0, errOverLimit
	}
	if int64(len(p)) > b.left+1 {
		p = p[:b.left+1] // one past the limit tells an answer that ends there from one that goes on
	}
	n, err := b.ReadCloser.Read(p)
	if b.left -= int64(n); b.left < 0 {
		return 0, errOverLimit
	}
	return n, err
}

// newMediaHTTP is the HTTP client a session's client downloads and uploads with:
// its own connections, as whatsmeow gives it, behind the limit.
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

// errUncounted is a file left untouched because the try could not be counted: the
// store refuses its writes, so the message is left for WhatsApp to deliver again.
var errUncounted = errors.New("the try at the file could not be counted")

// mediaTry is what the tries at message id's file are kept under, beside those at
// writing the message (bridge_intake_tries): an id holds no space.
func mediaTry(id string) string {
	return "media " + id
}

// carryMedium hands the medium of message id to the session's receiver, and
// answers its uri and its size. The try is counted in the store before a byte is
// read and forgotten once the bytes are let go, so what is left of it says that
// the process stopped in between.
func (m *Manager) carryMedium(session *Session, id string, media *inboundMedia) (uri string, size int64, err error) {
	most, whose := mediaMax(session)
	if media.size > uint64(most) {
		return "", 0, fmt.Errorf("store media: a medium of %d bytes is over the %d %s", media.size, most, whose)
	}

	key := session.key().String()
	tries, err := m.countTry(key, mediaTry(id))
	if err != nil {
		return "", 0, fmt.Errorf("%w: %v", errUncounted, err)
	}
	if tries > MEDIA_TRIES {
		// kept until the message is written, which may take another delivery
		return "", 0, fmt.Errorf("download media: the bridge stopped %d times while it handled this file", tries-1)
	}

	err = withRoom(int64(media.size), most, func(room int64) (err error) {
		uri, size, err = m.carryWithin(session, media, room)
		return err
	})
	m.forgetTry(key, mediaTry(id))
	if errors.Is(err, errOverLimit) {
		err = fmt.Errorf("store media: a medium declared as %d bytes is over the %d %s", media.size, most, whose)
	}
	return uri, size, err
}

// withRoom has read read a file with the room its sender declared for it. One that
// is larger after all, and there are senders who say it wrong, is read again with
// the most there is, as is one that declares nothing.
func withRoom(declared, most int64, read func(room int64) error) error {
	if declared > 0 && declared < most {
		if err := read(declared); !errors.Is(err, errOverLimit) {
			return err
		}
	}
	return read(most)
}

// carryWithin is carryMedium with room for so many bytes: errOverLimit when the
// medium has more.
func (m *Manager) carryWithin(session *Session, media *inboundMedia, room int64) (uri string, size int64, err error) {
	ctx := context.Background()
	release, err := holdMedia(ctx, room)
	if err != nil {
		return "", 0, err
	}
	defer release()

	data, err := m.wireOf(session).Download(readingAtMost(ctx, room), media.source)
	if err != nil {
		return "", 0, fmt.Errorf("download media: %w", err)
	}
	if int64(len(data)) > room {
		return "", 0, errOverLimit
	}
	if uri, err = session.receiver.UploadMedia(session, media.name, media.mime, data); err != nil {
		return "", 0, fmt.Errorf("store media: %w", err)
	}
	return uri, int64(len(data)), nil
}

// fetchHistory fetches the history sync notif names and reads it, once what it
// inflates to is known to fit; whatsmeow keeps the names, secrets and settings it
// carries. release gives its room back once it is imported, and is never nil.
func fetchHistory(ctx context.Context, session *Session, notif *waE2E.HistorySyncNotification) (data *waHistorySync.HistorySync, release func(), err error) {
	release = func() {}
	blob := notif.GetInitialHistBootstrapInlinePayload()
	if blob == nil {
		if blob, err = downloadHistory(ctx, session, notif); err != nil {
			return nil, release, err
		}
	}
	size, err := inflatedSize(blob)
	if err != nil {
		return nil, release, err
	}
	weight := min(size+int64(len(blob)), HISTORY_MEMORY)
	if err := historyMemory.Acquire(ctx, weight); err != nil {
		return nil, release, err
	}
	release = func() { historyMemory.Release(weight) }
	// handed the bytes, whatsmeow downloads nothing
	data, err = session.Client.DownloadHistorySync(ctx, &waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob}, true)
	return data, release, err
}

func downloadHistory(ctx context.Context, session *Session, notif *waE2E.HistorySyncNotification) (blob []byte, err error) {
	size := notif.GetFileLength()
	if size > HISTORY_BLOB_MAX {
		return nil, fmt.Errorf("a history sync of %d bytes is over the %d the bridge reads", size, HISTORY_BLOB_MAX)
	}
	err = withRoom(int64(size), HISTORY_BLOB_MAX, func(room int64) error {
		release, err := holdMedia(ctx, room)
		if err != nil {
			return err
		}
		defer release()
		if blob, err = session.Client.Download(readingAtMost(ctx, room), notif); err != nil {
			return fmt.Errorf("failed to download: %w", err)
		}
		return nil
	})
	return blob, err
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
// that a larger one shows, and holds the memory it takes (release). The storage has
// wait to answer, and as much again to give the file over: one that hangs would hold
// the dispatch, and its key, for good. It ends with ctx, its caller's. An error comes
// with the dispatch's status, 422 for a file that stays missing and 503 for the
// rest, and never says the link, which is signed: whoever reads it could take the
// file, and the answer is kept, by the bridge and by its caller, and logged.
func fetchMedia(ctx context.Context, link string, most int64, wait time.Duration) (data []byte, release func(), status int, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	late := time.AfterFunc(wait, func() { cancel(fmt.Errorf("storage took over %s", wait)) })
	defer late.Stop()
	failed := func(doing string, err error) ([]byte, func(), int, error) {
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

	size := resp.ContentLength
	if size < 0 || size > most {
		size = most
	}
	late.Stop() // the wait for room is not the storage's
	release, err = holdMedia(ctx, size)
	if err != nil {
		return failed("read", err)
	}
	late.Reset(wait)
	data, err = io.ReadAll(io.LimitReader(resp.Body, most+1))
	if err != nil {
		release()
		return failed("read", err)
	}
	return data, release, http.StatusOK, nil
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
