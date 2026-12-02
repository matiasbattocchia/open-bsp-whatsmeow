package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// A person's profile is what WhatsApp says of them beyond their messages: their
// about text, a business's verified name and its level, their picture — its id,
// and the picture itself, kept through the receiver's /media like any medium —
// their LID and how many devices they use. An account reads it the first time
// it meets someone — their first message, or its own first one to them — and
// again whenever a consumer asks (GET /profiles), and posts it on the contacts
// feed as the person's `extra.profile`. Every field is sent, empty when WhatsApp
// says nothing of it, so a read replaces the one before it whole.

// PROFILE_BATCH is how many people one read asks WhatsApp about, and PROFILE_TICK
// how often a session reads: a pairing's history meets thousands of people, and
// asking about all of them at once is a burst WhatsApp throttles.
const (
	PROFILE_BATCH = 20
	PROFILE_TICK  = 10 * time.Second
)

// PROFILE_TRIES bounds the reads of a batch that keep failing.
const PROFILE_TRIES = 3

// ProfileData is a person's profile as the contacts feed carries it.
type ProfileData struct {
	About         string `json:"about"`
	VerifiedName  string `json:"verified_name"`
	VerifiedLevel string `json:"verified_level"`
	PictureID     string `json:"picture_id"`
	Picture       string `json:"picture"`
	LID           string `json:"lid"`
	Devices       int    `json:"devices"`
	ReadAt        string `json:"read_at"`
}

// profileOf is what WhatsApp answered of one person.
func profileOf(info types.UserInfo, at time.Time) ProfileData {
	profile := ProfileData{
		About:     info.Status,
		PictureID: info.PictureID,
		Devices:   len(info.Devices),
		ReadAt:    at.UTC().Format(time.RFC3339),
	}
	if !info.LID.IsEmpty() {
		profile.LID = info.LID.ToNonAD().String()
	}
	if info.VerifiedName != nil {
		profile.VerifiedName = info.VerifiedName.Details.GetVerifiedName()
		profile.VerifiedLevel = info.VerifiedName.VerifiedLevel
	}
	return profile
}

// profileQueue is a session's people waiting for their first read.
type profileQueue struct {
	mu      sync.Mutex
	met     map[string]bool
	waiting []queuedPerson
	tries   map[string]int
	running bool
}

type queuedPerson struct {
	address string
	jid     types.JID
}

// meet is the account meeting somebody: the first time this process sees them,
// they wait for their profile's first read, unless the account read it before.
func (m *Manager) meet(session *Session, jid, alt types.JID) {
	if session.Address == "" || jid.IsEmpty() || jid.Server == types.GroupServer ||
		jid.Server == types.BroadcastServer || jid.Server == types.NewsletterServer {
		return
	}
	address := canonicalUser(session, jid.ToNonAD(), alt)
	if address == session.Address {
		return
	}
	// a phone number is what WhatsApp answers most about
	if alt.Server == types.DefaultUserServer {
		jid = alt
	}
	queue := &session.profiles
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if queue.met == nil {
		queue.met = make(map[string]bool)
		queue.tries = make(map[string]int)
	}
	if queue.met[address] {
		return
	}
	queue.met[address] = true
	queue.waiting = append(queue.waiting, queuedPerson{address: address, jid: jid.ToNonAD()})
	if !queue.running {
		queue.running = true
		go m.readProfiles(session)
	}
}

// readProfiles reads the session's waiting people a batch a tick, for as long as
// the session is the manager's.
func (m *Manager) readProfiles(session *Session) {
	tick := m.profileTick
	if tick == 0 {
		tick = PROFILE_TICK
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for range ticker.C {
		if m.Get(session.Address) != session {
			return
		}
		m.readWaiting(session)
	}
}

// readWaiting reads one batch of the people waiting, those the account never read.
func (m *Manager) readWaiting(session *Session) {
	queue := &session.profiles
	queue.mu.Lock()
	n := min(PROFILE_BATCH, len(queue.waiting))
	batch := append([]queuedPerson(nil), queue.waiting[:n]...)
	queue.waiting = queue.waiting[n:]
	queue.mu.Unlock()
	if len(batch) == 0 {
		return
	}

	ctx := context.Background()
	unread := batch[:0]
	for _, person := range batch {
		read, err := m.store.ProfileRead(ctx, session.Address, person.address)
		if err != nil {
			m.log.Errorf("Check profile of %s failed: %v", person.address, err)
		}
		if !read {
			unread = append(unread, person)
		}
	}
	if len(unread) == 0 {
		return
	}
	if _, err := m.postProfiles(ctx, session, unread); err != nil {
		m.log.Warnf("Read %d profile(s) for %s failed: %v", len(unread), session.Address, err)
		queue.mu.Lock()
		for _, person := range unread {
			if queue.tries[person.address]++; queue.tries[person.address] < PROFILE_TRIES {
				queue.waiting = append(queue.waiting, person)
			}
		}
		queue.mu.Unlock()
	}
}

// postProfiles reads people's profiles and posts them on the contacts feed,
// noting each as read. It answers the profiles it posted, by address.
func (m *Manager) postProfiles(ctx context.Context, session *Session, people []queuedPerson) (map[string]ProfileData, error) {
	jids := make([]types.JID, len(people))
	for i, person := range people {
		jids[i] = person.jid
	}
	read := m.userInfo
	if read == nil {
		read = func(ctx context.Context, session *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
			if !session.Client.IsConnected() {
				return nil, whatsmeow.ErrNotConnected
			}
			return session.Client.GetUserInfo(ctx, jids)
		}
	}
	infos, err := read(ctx, session, jids)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	profiles := make(map[string]ProfileData, len(people))
	batch := WebhookBatch{OrganizationAddress: session.Address}
	for _, person := range people {
		info, ok := infos[person.jid]
		if !ok {
			continue
		}
		profile := profileOf(info, now)
		profile.Picture = m.pictureOf(ctx, session, person, info.PictureID)
		profiles[person.address] = profile
		batch.Contacts = append(batch.Contacts, WebhookContact{
			Address: person.address,
			Extra:   map[string]any{"profile": profile},
		})
		if err := m.store.SaveProfileRead(ctx, session.Address, person.address, now, profile.PictureID, profile.Picture); err != nil {
			m.log.Errorf("Note profile of %s read failed: %v", person.address, err)
		}
	}
	if len(batch.Contacts) > 0 {
		if err := m.outbox.Deliver(session, batch); err != nil {
			m.log.Errorf("Post %d profile(s) for %s failed: %v", len(batch.Contacts), session.Address, err)
		}
	}
	return profiles, nil
}

// PICTURE_TIMEOUT bounds the download of one profile picture.
const PICTURE_TIMEOUT = 30 * time.Second

// pictureOf is a person's profile picture as the receiver keeps it: the one kept
// already while WhatsApp names the same picture, else its thumbnail fetched and
// stored through /media. Empty when they have none, or none this account may see.
func (m *Manager) pictureOf(ctx context.Context, session *Session, person queuedPerson, pictureID string) string {
	if pictureID == "" {
		return ""
	}
	if keptID, kept, err := m.store.ProfilePicture(ctx, session.Address, person.address); err == nil &&
		keptID == pictureID && kept != "" {
		return kept
	}
	fetch := m.fetchPicture
	if fetch == nil {
		fetch = fetchPicture
	}
	data, mime, err := fetch(ctx, session, person.jid)
	if err != nil {
		m.log.Warnf("Fetch picture of %s for %s failed: %v", person.address, session.Address, err)
		return ""
	}
	if len(data) == 0 {
		return ""
	}
	uri, err := session.receiver.UploadMedia(session.Address, person.address+".jpg", mime, data)
	if err != nil {
		m.log.Warnf("Store picture of %s for %s failed: %v", person.address, session.Address, err)
		return ""
	}
	return uri
}

// fetchPicture downloads a person's profile thumbnail, what an avatar shows: a
// picture's URL answers a plain GET until it expires.
func fetchPicture(ctx context.Context, session *Session, jid types.JID) ([]byte, string, error) {
	info, err := session.Client.GetProfilePictureInfo(ctx, jid, &whatsmeow.GetProfilePictureParams{Preview: true})
	if err != nil || info == nil || info.URL == "" {
		if errors.Is(err, whatsmeow.ErrProfilePictureNotSet) || errors.Is(err, whatsmeow.ErrProfilePictureUnauthorized) {
			return nil, "", nil
		}
		return nil, "", err
	}
	ctx, cancel := context.WithTimeout(ctx, PICTURE_TIMEOUT)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, info.URL, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("picture responded %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	mime := resp.Header.Get("Content-Type")
	if mime == "" {
		mime = "image/jpeg"
	}
	return data, mime, nil
}
