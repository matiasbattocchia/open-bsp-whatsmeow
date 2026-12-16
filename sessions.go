package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Session is one paired WhatsApp account: a whatsmeow client plus its
// OpenBSP linkage. Address is the canonical bare digits of the session's own
// number (organizations_addresses.address for the 'whatsapp-web' service).
type Session struct {
	Client *whatsmeow.Client
	// The key of this session's bridge_sessions row. Kept here because a
	// remote unlink has whatsmeow delete the device before it hands us the
	// LoggedOut event, and by then Client.Store.ID is gone — the row would
	// outlive the device with nothing left to name it.
	DeviceJID      string
	OrganizationID string
	Address        string
	// Empty for the org's shared inbox; set, the member whose personal
	// session this is (organizations_addresses.agent_id).
	AgentID string
	// The receiver this session's pairing named (SessionMapping.WebhookURL);
	// empty is the bridge-wide OPENBSP_URL. Kept verbatim for the mapping —
	// `receiver` is the client it resolves to.
	WebhookURL string
	// How its traffic travels, push or pull (SessionMapping.Delivery); kept
	// verbatim for the mapping, as WebhookURL is.
	Delivery string
	// Where this session's traffic goes: every post about it — batches,
	// media, lifecycle — rides this receiver and no other. The stream, for a
	// session that pulls.
	receiver Receiver
	// Set while the session is pairing; used to surface QR rotation and
	// completion to the polling endpoint.
	Pending *PendingSession

	// Groups whose metadata (subject → conversation name) was already sent
	// this process lifetime; re-sending after a restart is harmless.
	groupsMu   sync.Mutex
	groupsSent map[string]struct{}

	// The offline queue being drained, if one is: WhatsApp announces how much it missed
	// (OfflineSyncPreview), sends it, and says when it is done (OfflineSyncCompleted).
	// Messages arriving between those two are one arrival, held here and posted together.
	offlineMu   sync.Mutex
	offlineHeld []WebhookMessage
	draining    bool

	// A group's subject, kept once GetGroupInfo answers, so every later
	// message can carry conversation_name without another round-trip.
	namesMu    sync.Mutex
	groupNames map[string]string

	// The number WhatsApp files a user under, by the number a dispatch wrote,
	// where the two differ (resolveChat): a Brazilian mobile with the 9 an
	// older user goes without. Kept for the process lifetime, so each written
	// number is asked once; a restart asks again.
	spellings sync.Map // string → types.JID

	// A group's addressing mode (phone-number or LID), learned from inbound
	// traffic and from GetGroupInfo, and kept for the process lifetime: it
	// decides which namespace an outbound mention must speak.
	addrMu   sync.Mutex
	addrMode map[string]types.AddressingMode

	// What a room's line needs from events before it: calls ringing, label
	// names, the favorites list (rooms.go).
	rooms roomMemory

	// A group's facts (groupFacts), kept from its last read until WhatsApp
	// announces a change to it. groupsRead is the account's groups read whole
	// once, for the history import.
	factsMu    sync.Mutex
	facts      map[string]groupFacts
	groupsRead sync.Once

	// The channels the account has been seen in, and whether it runs each
	// (channels.go), kept from WhatsApp's answer until it says the account left.
	channelsMu sync.Mutex
	channels   map[string]channel

	// Online while a conversation the account spoke in is engaged (presence.go).
	online onlineHold

	// The history its pairing asked the phone for (historyask.go): what the
	// history handler posts.
	history HistoryAsk

	// Messages that failed to decrypt and may yet come back, and those whose
	// placeholder was posted (undecryptable.go).
	decryptMu    sync.Mutex
	awaiting     map[string]*time.Timer
	placeholders map[string]time.Time

	// When each app-state collection was last fetched whole (appstate.go).
	recoverMu sync.Mutex
	recovered map[appstate.WAPatchName]time.Time

	// WhatsApp refused this session's client as outdated, and the receiver heard.
	outdated atomic.Bool

	// Another pairing of the number took this session's place (Manager.replace):
	// what its client still hears is no longer the account's word.
	retired atomic.Bool

	// The people waiting for their profile's first read, or for another since
	// WhatsApp said it changed (profiles.go).
	profiles profileQueue

	// The account's own profile: when it was last read, and whether a watch
	// reads it daily (profiles.go).
	own ownProfile
}

// noteGroup keeps what a read of a group says: its subject, the namespace it
// addresses people in, and its facts, which it answers. own names the account
// (ownUsers).
func (s *Session) noteGroup(info *types.GroupInfo, own ...string) groupFacts {
	address := info.JID.ToNonAD().String()
	s.noteGroupName(address, info.Name)
	s.noteAddressingMode(address, info.AddressingMode)
	facts := factsOf(info, own...)
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if s.facts == nil {
		s.facts = make(map[string]groupFacts)
	}
	s.facts[address] = facts
	return facts
}

// cachedGroup answers a group's facts as last read; ok is false when they were
// never read, or forgotten since.
func (s *Session) cachedGroup(address string) (groupFacts, bool) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	facts, ok := s.facts[address]
	return facts, ok
}

// forgetGroup drops a group's facts, so its next line reads them afresh.
func (s *Session) forgetGroup(address string) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	delete(s.facts, address)
}

// noteAddressingMode records what namespace a chat addresses people in.
func (s *Session) noteAddressingMode(chat string, mode types.AddressingMode) {
	if chat == "" || mode == "" {
		return
	}
	s.addrMu.Lock()
	defer s.addrMu.Unlock()
	if s.addrMode == nil {
		s.addrMode = make(map[string]types.AddressingMode)
	}
	s.addrMode[chat] = mode
}

// addressingMode reports the chat's known mode; "" when never observed.
func (s *Session) addressingMode(chat string) types.AddressingMode {
	s.addrMu.Lock()
	defer s.addrMu.Unlock()
	return s.addrMode[chat]
}

// markGroupSent reports whether the group still needed its metadata sent and
// atomically marks it as sent.
func (s *Session) markGroupSent(address string) bool {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	if s.groupsSent == nil {
		s.groupsSent = make(map[string]struct{})
	}
	if _, seen := s.groupsSent[address]; seen {
		return false
	}
	s.groupsSent[address] = struct{}{}
	return true
}

// noteGroupName records a group's subject; groupName reports it, "" when this
// process has never fetched it.
func (s *Session) noteGroupName(address, name string) {
	if address == "" || name == "" {
		return
	}
	s.namesMu.Lock()
	defer s.namesMu.Unlock()
	if s.groupNames == nil {
		s.groupNames = make(map[string]string)
	}
	s.groupNames[address] = name
}

func (s *Session) groupName(address string) string {
	s.namesMu.Lock()
	defer s.namesMu.Unlock()
	return s.groupNames[address]
}

// Manager owns all sessions of this bridge instance. One replica by design:
// a WhatsApp session is a single WebSocket.
type Manager struct {
	store   *Store
	openbsp *OpenBSP
	outbox  *Outbox
	stream  *Stream
	log     waLog.Logger

	mu       sync.RWMutex
	sessions map[string]*Session        // by Address
	pending  map[string]*PendingSession // by pairing session id

	// How a profile and its picture are read (profiles.go), nil the session's own
	// client, and how often, zero PROFILE_TICK.
	userInfo     func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error)
	fetchPicture func(context.Context, *Session, types.JID) ([]byte, string, error)
	profileTick  time.Duration
}

func NewManager(st *Store, openbsp *OpenBSP, log waLog.Logger) *Manager {
	return &Manager{
		store:    st,
		openbsp:  openbsp,
		outbox:   NewOutbox(st.DB, openbsp, log.Sub("outbox")),
		stream:   NewStream(st.DB, log.Sub("stream")),
		log:      log,
		sessions: make(map[string]*Session),
		pending:  make(map[string]*PendingSession),
	}
}

func randomID() string {
	buf := make([]byte, 8)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

// Start resumes the outbox, then connects every device already present in the
// session store — what an earlier process still owes goes out before anything new.
// The streams need no resuming: their consumers read them, and a restart only
// drops what is past its window.
func (m *Manager) Start(ctx context.Context) error {
	if err := m.outbox.Start(ctx); err != nil {
		return fmt.Errorf("resume outbox: %w", err)
	}
	m.stream.Start()

	devices, err := m.store.Container.GetAllDevices(ctx)
	if err != nil {
		return fmt.Errorf("load devices: %w", err)
	}

	for _, device := range devices {
		if device.ID == nil {
			continue
		}

		mapping, err := m.store.GetMapping(ctx, device.ID.String())
		if err != nil {
			return fmt.Errorf("load mapping for %s: %w", device.ID, err)
		}
		if mapping == nil {
			m.log.Warnf("Device %s has no OpenBSP mapping; skipping", device.ID)
			continue
		}
		if mapping.Delivery != deliveryPull && mapping.WebhookURL == "" && m.openbsp.Base() == "" {
			m.log.Warnf("Device %s names no receiver and OPENBSP_URL is unset; skipping", device.ID)
			continue
		}

		session := m.register(device, mapping)
		if err := session.Client.Connect(); err != nil {
			m.log.Errorf("Connect %s failed: %v", mapping.Address, err)
		}
	}

	go m.watchForResume()
	return nil
}

// SLEEP_TICK is how often the host is asked whether it has been asleep, and SLEEP_GAP how
// far the wall clock must have run past it before the answer is yes. Generous enough that
// a slow tick is never mistaken for a suspend, short enough that a laptop opened at a red
// light is back before the person looks.
const (
	SLEEP_TICK = 10 * time.Second
	SLEEP_GAP  = 30 * time.Second
)

// beginDrain opens the hold: what follows is the queue WhatsApp kept while we were away.
func (s *Session) beginDrain(expected int) {
	s.offlineMu.Lock()
	defer s.offlineMu.Unlock()
	s.draining = true
	s.offlineHeld = make([]WebhookMessage, 0, expected)
}

// holdOffline keeps a queued batch's messages back, answering whether it took them. Only
// messages are held: a receipt or an edit from the queue names a row the same batch
// carries, and both are merges — order between them is the consumer's to settle, not ours.
func (s *Session) holdOffline(batch WebhookBatch) bool {
	s.offlineMu.Lock()
	defer s.offlineMu.Unlock()
	if !s.draining {
		return false
	}
	s.offlineHeld = append(s.offlineHeld, batch.Messages...)
	return true
}

// endDrain closes the hold and hands back everything it kept, in arrival order.
func (s *Session) endDrain() []WebhookMessage {
	s.offlineMu.Lock()
	defer s.offlineMu.Unlock()
	s.draining = false
	held := s.offlineHeld
	s.offlineHeld = nil
	return held
}

// hostSlept answers whether the wall clock ran further between two ticks than the tick
// itself can explain. Both times must carry no monotonic reading (see watchForResume).
func hostSlept(last, now time.Time) bool {
	return now.Sub(last) >= SLEEP_TICK+SLEEP_GAP
}

// REDIAL_BACKOFF is the wait before dial number N+1 of a session that owes one, by dials
// already failed. The first rungs are short because the usual cause is a lid: the host is
// awake seconds before its network is. The last is the ceiling, kept for the session that
// is refused for a lasting reason.
var REDIAL_BACKOFF = []time.Duration{
	10 * time.Second,
	20 * time.Second,
	40 * time.Second,
	80 * time.Second,
	160 * time.Second,
	5 * time.Minute,
}

// redialWait is the ladder's rung for a session that has failed this many dials — the last
// one for good, so a session that can never dial is tried on the ceiling forever.
func redialWait(failed int) time.Duration {
	return REDIAL_BACKOFF[min(failed, len(REDIAL_BACKOFF)-1)]
}

// watchForResume brings every session's socket back the moment the host wakes. A suspend
// leaves TCP connections that accept writes and never answer, and whatsmeow waits three
// minutes of failed keepalives before dialling again — measured on the monotonic clock,
// which does not advance while the host sleeps, so those three minutes start at RESUME.
// The account is deaf for all of them, and WhatsApp holds everything sent meanwhile in
// its offline queue. A tick that returns far later on the wall clock than it was due is
// the host waking: the sockets from before the sleep are already dead, so dial now.
//
// A dial that fails is not an ending: with no socket there are no keepalives, so nothing
// in whatsmeow ever dials again and the account stays deaf until someone restarts the
// bridge. The lid makes this the ordinary case — the first dial after a resume lands
// before the wifi does and resolves nothing. So a failed dial leaves the session OWING
// one, and every tick pays the debt until it takes, backing off so a session refused for
// a lasting reason is not dialled every ten seconds.
func (m *Manager) watchForResume() {
	// Round(0) strips the monotonic reading — with it, Sub answers in monotonic time and
	// a suspend is invisible by construction, which is the very thing being measured.
	last := time.Now().Round(0)
	owed := map[*Session]int{}      // session → dials already failed
	due := map[*Session]time.Time{} // session → when the next one is owed
	for {
		time.Sleep(SLEEP_TICK)
		now := time.Now().Round(0)
		slept := now.Sub(last)
		woke := hostSlept(last, now)
		last = now

		m.mu.RLock()
		sessions := make([]*Session, 0, len(m.sessions))
		for _, s := range m.sessions {
			sessions = append(sessions, s)
		}
		m.mu.RUnlock()

		if woke {
			m.log.Infof("Host slept ~%s — redialling %d session(s)", slept.Round(time.Second), len(sessions))
			for _, session := range sessions {
				if session.Address == "" {
					continue // still pairing: its socket is the pairing one, and dying is its signal
				}
				session.Client.Disconnect()
				owed[session], due[session] = 0, now // dead socket: one is owed right now
			}
		}

		live := make(map[*Session]bool, len(sessions))
		for _, s := range sessions {
			live[s] = true
		}
		for session, at := range due {
			if !live[session] { // logged out while it owed us a dial — nobody to pay
				delete(due, session)
				delete(owed, session)
				continue
			}
			if now.Before(at) {
				continue
			}
			if session.Client.IsConnected() { // whatsmeow got there first
				delete(due, session)
				delete(owed, session)
				continue
			}
			if err := session.Client.Connect(); err != nil {
				wait := redialWait(owed[session])
				owed[session]++
				due[session] = now.Add(wait)
				m.log.Errorf("Redial %s failed (attempt %d): %v — again in %s",
					session.Address, owed[session], err, wait)
				continue
			}
			if owed[session] > 0 {
				m.log.Infof("Redial %s took, after %d failed", session.Address, owed[session])
			}
			delete(due, session)
			delete(owed, session)
		}
	}
}

// newClient is a session's whatsmeow client. A message that does not decrypt is
// asked of the account's own phone too, whose copy arrives as the message itself.
func newClient(device *store.Device, log waLog.Logger) *whatsmeow.Client {
	client := whatsmeow.NewClient(device, log)
	client.AutomaticMessageRerequestFromPhone = true
	return client
}

func (m *Manager) register(device *store.Device, mapping *SessionMapping) *Session {
	client := newClient(device, m.log.Sub("client/"+mapping.Address))
	session := &Session{
		Client:         client,
		DeviceJID:      mapping.DeviceJID,
		OrganizationID: mapping.OrganizationID,
		Address:        mapping.Address,
		AgentID:        mapping.AgentID,
		WebhookURL:     mapping.WebhookURL,
		Delivery:       mapping.Delivery,
		receiver:       m.receiverFor(mapping.Delivery, mapping.WebhookURL),
	}
	client.AddEventHandler(func(evt any) { m.handleEvent(session, evt) })

	m.mu.Lock()
	m.sessions[mapping.Address] = session
	m.mu.Unlock()

	return session
}

// receiverFor is where a session's traffic goes: the stream when its consumer
// pulls, else the base its pairing named, or OPENBSP_URL.
func (m *Manager) receiverFor(delivery, webhookURL string) Receiver {
	if delivery == deliveryPull {
		return m.stream
	}
	return m.openbsp.at(webhookURL)
}

func (m *Manager) Get(address string) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[address]
}

// PendingSession tracks an in-progress pairing so the UI can poll for QR
// rotation (codes expire every ~20s) and completion.
type PendingSession struct {
	ID      string
	Session *Session

	mu          sync.Mutex
	qrCode      string
	pairingCode string
	status      string // pending | paired | error
	errMessage  string
	createdAt   time.Time
}

const pendingTTL = 10 * time.Minute

// PairingState is the poll response relayed by whatsapp-web-management.
type PairingState struct {
	SessionID   string `json:"session_id"`
	Status      string `json:"status"` // pending | paired | error
	QRCode      string `json:"qr_code,omitempty"`
	PairingCode string `json:"pairing_code,omitempty"`
	// Set once paired: the organizations_addresses.address of the new session.
	Address string `json:"address,omitempty"`
	Error   string `json:"error,omitempty"`
}

func (p *PendingSession) state() *PairingState {
	p.mu.Lock()
	defer p.mu.Unlock()

	status := p.status
	if status == "pending" && time.Since(p.createdAt) > pendingTTL {
		status = "error"
		if p.errMessage == "" {
			p.errMessage = "pairing timed out"
		}
	}

	return &PairingState{
		SessionID:   p.ID,
		Status:      status,
		QRCode:      p.qrCode,
		PairingCode: p.pairingCode,
		Address:     p.Session.Address,
		Error:       p.errMessage,
	}
}

// CreateSession starts pairing a new device and returns the initial pairing
// state: a QR code string (rotated codes are picked up via PendingState
// polling) or, when phoneNumber is given, a phone pairing code. Pairing
// completes asynchronously: on PairSuccess the event handler saves the
// mapping, notifies whatsapp-web-management, and flips the pending status.
// webhookURL is where the paired session will deliver; empty means the
// bridge-wide OPENBSP_URL, and the caller has checked that one of the two exists
// unless delivery is pull, which keeps the traffic for its consumer to read.
// history is what the pairing asks the phone for, which it hears only now.
func (m *Manager) CreateSession(
	ctx context.Context, organizationID, phoneNumber, agentID, webhookURL, delivery string,
	history HistoryAsk,
) (*PairingState, error) {
	device := m.store.Container.NewDevice()
	session := &Session{
		Client:         newClient(device, m.log.Sub("client/pairing")),
		OrganizationID: organizationID,
		AgentID:        agentID,
		WebhookURL:     webhookURL,
		Delivery:       delivery,
		receiver:       m.receiverFor(delivery, webhookURL),
		history:        history,
	}
	session.Client.GetClientPayload = pairingPayload(device, history)

	pending := &PendingSession{
		ID:        randomID(),
		Session:   session,
		status:    "pending",
		createdAt: time.Now(),
	}
	session.Pending = pending
	session.Client.AddEventHandler(func(evt any) { m.handleEvent(session, evt) })

	m.mu.Lock()
	// Opportunistically drop long-expired pairings so the map doesn't grow.
	for id, p := range m.pending {
		if time.Since(p.createdAt) > 3*pendingTTL {
			delete(m.pending, id)
		}
	}
	m.pending[pending.ID] = pending
	m.mu.Unlock()

	// The QR channel belongs to the QR flow ONLY. Phone pairing has its own
	// out-of-band code, and the channel would still run its QR clock beside
	// it — six rotations, then a "timeout" event that says nothing about the
	// code the person is typing. Opening it there killed the pairing after
	// ~2 minutes.
	if phoneNumber == "" {
		// Use a background context for the QR channel: it must outlive the
		// HTTP request that started the pairing.
		qrChan, err := session.Client.GetQRChannel(context.Background())
		if err != nil {
			return nil, fmt.Errorf("qr channel: %w", err)
		}

		// Consume the QR channel for the whole pairing window, keeping the
		// latest code available to the polling endpoint.
		go func() {
			for item := range qrChan {
				switch item.Event {
				case "code":
					pending.mu.Lock()
					pending.qrCode = item.Code
					pending.mu.Unlock()
				case whatsmeow.QRChannelSuccess.Event:
					// completePairing (via the PairSuccess event) flips the
					// status; nothing to do here.
				default: // timeout, error, multidevice-not-enabled, ...
					pending.mu.Lock()
					if pending.status == "pending" {
						pending.status = "error"
						pending.errMessage = item.Event
						if item.Error != nil {
							pending.errMessage = item.Error.Error()
						}
					}
					pending.mu.Unlock()
				}
			}
		}()
	}

	if err := session.Client.Connect(); err != nil {
		return nil, fmt.Errorf("connect for pairing: %w", err)
	}

	if phoneNumber != "" {
		code, err := session.Client.PairPhone(
			ctx, phoneNumber, true, whatsmeow.PairClientChrome, "Chrome (Linux)",
		)
		if err != nil {
			session.Client.Disconnect()
			return nil, fmt.Errorf("pair phone: %w", err)
		}
		pending.mu.Lock()
		pending.pairingCode = code
		pending.mu.Unlock()
		return pending.state(), nil
	}

	// Wait for the first QR code so the UI has something to render right
	// away; rotations arrive via polling.
	deadline := time.After(15 * time.Second)
	for {
		select {
		case <-deadline:
			session.Client.Disconnect()
			return nil, fmt.Errorf("timed out waiting for QR code")
		case <-time.After(200 * time.Millisecond):
			state := pending.state()
			if state.QRCode != "" || state.Status == "error" {
				if state.Status == "error" {
					session.Client.Disconnect()
					return nil, fmt.Errorf("pairing failed: %s", state.Error)
				}
				return state, nil
			}
		}
	}
}

// PendingState returns the current pairing state for polling, or nil for an
// unknown id.
func (m *Manager) PendingState(id string) *PairingState {
	m.mu.RLock()
	pending := m.pending[id]
	m.mu.RUnlock()

	if pending == nil {
		return nil
	}
	return pending.state()
}

// failPending ends an in-flight pairing — a session that never reached an
// address — and drops its client. Sessions that already paired are left
// alone: their disconnects are whatsmeow's ordinary reconnect churn, and
// re-pairing is not what a flaky network calls for. Disconnect runs off the
// event goroutine that delivered the event, which is the one holding the
// socket.
func (m *Manager) failPending(session *Session, reason string) {
	if session.Address != "" || session.Pending == nil {
		return
	}

	session.Pending.mu.Lock()
	stale := session.Pending.status != "pending"
	if !stale {
		session.Pending.status = "error"
		session.Pending.errMessage = reason
	}
	session.Pending.mu.Unlock()
	if stale {
		return
	}

	m.log.Warnf("Pairing %s failed: %s", session.Pending.ID, reason)
	go session.Client.Disconnect()
}

// completePairing is called from the event handler on PairSuccess/Connected
// of a session that has no address yet. A number the bridge already holds is
// paired again: the new session takes the old one's place (replace).
func (m *Manager) completePairing(session *Session, ownJID types.JID) {
	session.Address = ownJID.User
	session.DeviceJID = ownJID.String()

	m.mu.Lock()
	old := m.sessions[session.Address]
	if old != nil {
		old.retired.Store(true) // first, so nothing the old client hears lands on the new one
	}
	m.sessions[session.Address] = session
	m.mu.Unlock()

	if session.Pending != nil {
		session.Pending.mu.Lock()
		session.Pending.status = "paired"
		session.Pending.mu.Unlock()
	}

	ctx := context.Background()

	if old != nil {
		m.replace(ctx, old, session)
	}

	if err := m.store.SaveMapping(ctx, SessionMapping{
		DeviceJID:      session.DeviceJID,
		OrganizationID: session.OrganizationID,
		Address:        session.Address,
		AgentID:        session.AgentID,
		WebhookURL:     session.WebhookURL,
		Delivery:       session.Delivery,
	}); err != nil {
		m.log.Errorf("Save mapping for %s failed: %v", ownJID, err)
	}

	if err := session.receiver.PostSessionEvent(SessionEvent{
		Event:          "connected",
		OrganizationID: session.OrganizationID,
		Address:        session.Address,
		AgentID:        session.AgentID,
		Extra:          map[string]any{"device_jid": ownJID.String()},
	}); err != nil {
		m.log.Errorf("Notify connected for %s failed: %v", ownJID, err)
	}
}

// UNLINK_WAIT is how long a replaced session's device is given to log out.
const UNLINK_WAIT = 30 * time.Second

// replace ends the session a new pairing of its number took the place of (retired),
// before the new one says it is connected. Its client is heard no more, and its device
// is logged out, so the phone lists the new device alone. What the bridge keeps for the
// account goes, as at a logout: a pairing starts with none of it. What the old session
// still owes is kept: its outbox rows go to its own receiver, and its stream stays the
// number's, read on from where its consumer was. A consumer that is not the new
// session's (another organization, delivery or receiver) hears logged_out, since
// nothing of the number reaches it any more; the same one hears only the new pairing's
// connected.
func (m *Manager) replace(ctx context.Context, old, session *Session) {
	m.log.Infof("Session %s paired again as %s: logging out %s", session.Address, session.DeviceJID, old.DeviceJID)
	old.stopAwaiting()
	if !old.sameConsumer(session) {
		m.postSessionEvent(old, "logged_out", nil)
	}
	if err := m.store.ForgetAccount(ctx, old.DeviceJID, old.Address); err != nil {
		m.log.Errorf("Forget %s's replaced device %s failed: %v", old.Address, old.DeviceJID, err)
	}
	go m.unlink(old)
}

// unlink logs a replaced session's device out of WhatsApp, which drops it from the
// session store. One that cannot reach WhatsApp is dropped from the store all the
// same: nothing runs it, a restart does not bring it back, and the phone lists it
// until WhatsApp retires it or the person removes it.
func (m *Manager) unlink(session *Session) {
	ctx, cancel := context.WithTimeout(context.Background(), UNLINK_WAIT)
	defer cancel()
	err := session.Client.Logout(ctx)
	if err == nil {
		return
	}
	m.log.Warnf("Log out %s's replaced device %s failed, dropping it here only: %v",
		session.Address, session.DeviceJID, err)
	session.Client.Disconnect()
	if err := session.Client.Store.Delete(ctx); err != nil {
		m.log.Errorf("Drop %s's replaced device %s failed: %v", session.Address, session.DeviceJID, err)
	}
}

// sameConsumer answers whether o's traffic reaches whoever s's does: the same
// organization, by the same delivery, at the same receiver.
func (s *Session) sameConsumer(o *Session) bool {
	return s.OrganizationID == o.OrganizationID && s.Delivery == o.Delivery && s.WebhookURL == o.WebhookURL
}

// postLinkState reports a paired session's socket coming or going.
func (m *Manager) postLinkState(session *Session, state string) {
	m.log.Infof("Session %s %s", session.Address, state)
	if err := session.receiver.PostSessionEvent(SessionEvent{
		Event:          state,
		OrganizationID: session.OrganizationID,
		Address:        session.Address,
		AgentID:        session.AgentID,
	}); err != nil {
		m.log.Errorf("Notify %s for %s failed: %v", state, session.Address, err)
	}
}

// SessionStatus is what whatsapp-web-management's GET route relays to the UI.
type SessionStatus struct {
	Address   string `json:"address"`
	Connected bool   `json:"connected"`
	LoggedIn  bool   `json:"logged_in"`
}

func (m *Manager) Status(address string) *SessionStatus {
	session := m.Get(address)
	if session == nil {
		return nil
	}
	return &SessionStatus{
		Address:   address,
		Connected: session.Client.IsConnected(),
		LoggedIn:  session.Client.IsLoggedIn(),
	}
}

// errUnknownSession is a logout for a session this bridge does not hold: one
// WhatsApp logged out already, or never paired. The caller asked for what is
// not there; nothing failed.
var errUnknownSession = errors.New("unknown session")

// Logout unpairs the device and removes it from the session store.
func (m *Manager) Logout(ctx context.Context, address string) error {
	session := m.Get(address)
	if session == nil {
		return fmt.Errorf("%w %s", errUnknownSession, address)
	}

	if err := session.Client.Logout(ctx); err != nil {
		return fmt.Errorf("logout: %w", err)
	}

	if err := m.forget(ctx, session); err != nil {
		return fmt.Errorf("forget: %w", err)
	}

	return nil
}

// forget drops everything this bridge keeps about a session whose device is
// gone: the live entry, so a dispatch for the address is answered "unknown" —
// which it now is — rather than "not connected"; the mapping row, so boot stops
// looking for a device that no longer exists; and the account's rows in the
// bridge's tables (Store.ForgetAccount). Its outbox rows are still delivered,
// and its stream is still read.
func (m *Manager) forget(ctx context.Context, session *Session) error {
	m.mu.Lock()
	if m.sessions[session.Address] == session { // not a pairing that replaced it
		delete(m.sessions, session.Address)
	}
	m.mu.Unlock()

	return m.store.ForgetAccount(ctx, session.DeviceJID, session.Address)
}
