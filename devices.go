package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// A WhatsApp session is its device's long-term keys: the noise key, the identity
// key, the signed pre-key and the adv secret. whatsmeow keeps them in
// whatsmeow_device, whose CHECK length(...) = 32 leaves no room for a sealed
// copy, and writes them once, at pairing (its ON CONFLICT updates no key
// column). So with a sealer the row holds 32 zero bytes in each, the
// placeholders, and the sealed copy lives in bridge_sealed_keys beside it, bound
// to its session, `<owner>/<address>`. Signal sessions, pre-keys, app-state keys
// and the stream are not sealed: they rely on the disk's own encryption.
//
// Keys that do not open are never used. A device whose row holds placeholders
// and whose sealed copy does not open is locked: never connected, so WhatsApp
// never answers its placeholders with a logout, and never saved or deleted, so
// nothing writes the placeholders over its sealed copy or drops its row and the
// Signal rows hanging off it.

// keyring is where the store's devices keep their keys while a sealer seals them.
type keyring struct {
	db     *sql.DB
	inner  *sqlstore.Container
	sealer Sealer // nil: none, the keys stay in whatsmeow_device as v0.3.0 kept them
	log    waLog.Logger

	// The devices whose sealed copy is known to hold the keys they carry: saving
	// one again writes its row and seals nothing.
	current sync.Map // carried → struct{}

	// Held while a device's row and its sealed copy are written or dropped: they
	// are kept by JID, which two devices of a number can have had in turn.
	writes sync.Mutex
}

// carried names a device by the keys it carries: its JID, which WhatsApp may give
// again once the device that had it is gone, and the signature of its pre-key,
// which its row keeps in the clear whether its keys are sealed or not.
type carried struct {
	jid       string
	signature [64]byte
}

func carriedBy(device *store.Device) carried {
	return carried{jid: device.ID.String(), signature: *device.SignedPreKey.Signature}
}

// createSealedKeys makes the sealed copies' table. A copy is written before its
// device's row, so it names its device by JID with no foreign key.
func createSealedKeys(ctx context.Context, db *sql.DB, bytes string) error {
	_, err := db.ExecContext(ctx, `
		create table if not exists bridge_sealed_keys (
			jid    text primary key,
			sealed `+bytes+` not null
		)`)
	return err
}

// UseSealer has the store seal its devices' keys with sealer, nil for none. It
// is set once, before the sessions start.
func (st *Store) UseSealer(sealer Sealer) {
	st.keys.sealer = sealer
}

// NewDevice is a device for owner to pair. With a sealer, its keys are sealed
// when whatsmeow first saves it, at pairing, and never reach whatsmeow_device.
func (st *Store) NewDevice(owner string) *store.Device {
	device := st.Container.NewDevice()
	device.Container = st.keys.container(owner)
	if st.keys.sealer == nil {
		device.Container = st.keys.clearContainer()
	}
	return device
}

func (k *keyring) container(owner string) *deviceContainer {
	return &deviceContainer{keys: k, owner: owner}
}

func (k *keyring) clearContainer() *deviceContainer {
	return &deviceContainer{keys: k, clear: true}
}

// sealedKeys is what a sealed copy opens to. JID names the device it belongs
// to: the session's name binds the copy to the session, and this to the device.
type sealedKeys struct {
	Version      int    `json:"v"`
	JID          string `json:"jid"`
	Noise        []byte `json:"noise"`
	Identity     []byte `json:"identity"`
	SignedPreKey []byte `json:"signed_pre_key"`
	AdvSecret    []byte `json:"adv_secret"`
}

func keysOf(device *store.Device) sealedKeys {
	return sealedKeys{
		Version:      1,
		JID:          device.ID.String(),
		Noise:        device.NoiseKey.Priv[:],
		Identity:     device.IdentityKey.Priv[:],
		SignedPreKey: device.SignedPreKey.Priv[:],
		AdvSecret:    device.AdvSecretKey,
	}
}

// placeholder is what a sealed device's row holds in place of a key.
func placeholder() *keys.KeyPair {
	return &keys.KeyPair{Priv: &[32]byte{}, Pub: &[32]byte{}}
}

// holdsPlaceholders answers whether device carries the placeholders sealing
// leaves in its row, not its keys. No real key is 32 zero bytes.
func holdsPlaceholders(device *store.Device) bool {
	var zero [32]byte
	for _, pair := range []*keys.KeyPair{device.NoiseKey, device.IdentityKey} {
		if pair == nil || pair.Priv == nil || *pair.Priv == zero {
			return true
		}
	}
	return device.SignedPreKey == nil || device.SignedPreKey.Priv == nil || *device.SignedPreKey.Priv == zero
}

// apply restores opened keys onto device, once they prove to be its own.
func (sk sealedKeys) apply(device *store.Device) error {
	if sk.Version != 1 {
		return fmt.Errorf("sealed keys of version %d", sk.Version)
	}
	if sk.JID != device.ID.String() {
		return fmt.Errorf("the sealed copy is another device's")
	}
	for _, key := range [][]byte{sk.Noise, sk.Identity, sk.SignedPreKey} {
		if len(key) != 32 {
			return errors.New("the sealed copy holds a key of the wrong size")
		}
	}
	device.NoiseKey = keys.NewKeyPairFromPrivateKey([32]byte(sk.Noise))
	device.IdentityKey = keys.NewKeyPairFromPrivateKey([32]byte(sk.Identity))
	preKey := *device.SignedPreKey
	preKey.KeyPair = *keys.NewKeyPairFromPrivateKey([32]byte(sk.SignedPreKey))
	device.SignedPreKey = &preKey
	device.AdvSecretKey = sk.AdvSecret
	return nil
}

// seal seals device's keys for owner's session, and opens the copy again before
// answering it: a copy that does not open would lose the session at its next
// start, so it is refused now, while the keys are still in hand.
func (k *keyring) seal(ctx context.Context, device *store.Device, owner string) ([]byte, error) {
	plaintext, err := json.Marshal(keysOf(device))
	if err != nil {
		return nil, err
	}
	aad := sealAAD(owner, device.ID.User)
	sealed, err := k.sealer.Seal(ctx, plaintext, aad)
	if err != nil {
		return nil, err
	}
	opened, err := k.sealer.Open(ctx, sealed, aad)
	if err != nil {
		return nil, fmt.Errorf("the sealed copy does not open: %w", err)
	}
	if !bytes.Equal(opened, plaintext) {
		return nil, errors.New("the sealed copy opens to other keys")
	}
	return sealed, nil
}

// initialize gives device the stores sqlstore gives a device it builds itself:
// sqlstore initializes only the object it is handed, and a sealed device's row is
// written from a copy.
func (k *keyring) initialize(device *store.Device, container store.DeviceContainer) {
	device.SetAllStores(sqlstore.NewSQLStore(k.inner, *device.ID))
	device.LIDs = k.inner.LIDMap
	device.Container = container
	device.Initialized = true
}

// open readies a device the store holds for its session, owner's: its keys
// restored from their sealed copy, or, in the clear, sealed now when a sealer is
// set. With no sealer and keys in the clear it writes nothing, as v0.3.0. An
// error is a device whose keys do not open: it is locked, and keeps its
// placeholders, which nothing connects, saves or deletes.
func (k *keyring) open(ctx context.Context, device *store.Device, owner string) error {
	if !holdsPlaceholders(device) {
		device.Container = k.clearContainer()
		if k.sealer == nil {
			return nil
		}
		// In the clear, under a sealer: sealed on this start. One that fails
		// stays in the clear and works; the next start seals it.
		if err := k.sealInPlace(ctx, device, owner); err != nil {
			k.log.Errorf("Seal the keys of %s failed, they stay in the clear until the next start: %v", device.ID, err)
			return nil
		}
		k.log.Infof("Sealed the keys of %s", device.ID)
		device.Container = k.container(owner)
		return nil
	}
	if err := k.restore(ctx, device, owner); err != nil {
		k.lock(device, owner)
		return fmt.Errorf("%w: %v", errKeysUnavailable, err)
	}
	return nil
}

// restore opens device's sealed copy, under owner's session, onto it.
func (k *keyring) restore(ctx context.Context, device *store.Device, owner string) error {
	jid := device.ID.String()
	var sealed []byte
	err := k.db.QueryRowContext(ctx, `select sealed from bridge_sealed_keys where jid = $1`, jid).Scan(&sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("its keys are sealed away and no sealed copy is kept")
	}
	if err != nil {
		return fmt.Errorf("read its sealed copy: %w", err)
	}
	if k.sealer == nil {
		return errors.New("its keys are sealed and SEALER is unset: set the sealer that sealed them")
	}
	plaintext, err := k.sealer.Open(ctx, sealed, sealAAD(owner, device.ID.User))
	if err != nil {
		return err
	}
	var opened sealedKeys
	if err := json.Unmarshal(plaintext, &opened); err != nil {
		return errors.New("its sealed copy opens to something unreadable")
	}
	if err := opened.apply(device); err != nil {
		return err
	}
	k.initialize(device, k.container(owner))
	k.current.Store(carriedBy(device), struct{}{})
	return nil
}

// lock leaves device unable to touch the store: its stores refuse, and its
// container saves and deletes nothing that holds placeholders, whatever the
// sealer.
func (k *keyring) lock(device *store.Device, owner string) {
	device.SetAllStores(&store.NoopStore{Error: errKeysUnavailable})
	device.Container = k.container(owner)
}

// sealInPlace seals the keys of a device whose row holds them in the clear:
// the sealed copy is written and the row's keys are zeroed together, the row
// only if it still holds the keys the copy was made of.
func (k *keyring) sealInPlace(ctx context.Context, device *store.Device, owner string) error {
	sealed, err := k.seal(ctx, device, owner)
	if err != nil {
		return err
	}
	jid := device.ID.String()
	zero := make([]byte, 32)
	k.writes.Lock()
	defer k.writes.Unlock()
	tx, err := k.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := keepSealed(ctx, tx, jid, sealed); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
		update whatsmeow_device
		set noise_key = $1, identity_key = $1, signed_pre_key = $1, adv_key = $1
		where jid = $2 and noise_key = $3 and identity_key = $4 and signed_pre_key = $5`,
		zero, jid, device.NoiseKey.Priv[:], device.IdentityKey.Priv[:], device.SignedPreKey.Priv[:])
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return errors.New("its row no longer holds the keys that were sealed")
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	k.current.Store(carriedBy(device), struct{}{})
	return nil
}

// keepSealed writes the sealed copy of the device jid names, over any it had.
func keepSealed(ctx context.Context, db execer, jid string, sealed []byte) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_sealed_keys (jid, sealed) values ($1, $2)
		on conflict (jid) do update set sealed = excluded.sealed`, jid, sealed)
	return err
}

// writeClear writes a restored device's keys back into its row, and drops the
// sealed copy, together: `bridge unseal`.
func (k *keyring) writeClear(ctx context.Context, device *store.Device) error {
	jid := device.ID.String()
	zero := make([]byte, 32)
	tx, err := k.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `
		update whatsmeow_device
		set noise_key = $1, identity_key = $2, signed_pre_key = $3, adv_key = $4
		where jid = $5 and noise_key = $6 and identity_key = $6 and signed_pre_key = $6`,
		device.NoiseKey.Priv[:], device.IdentityKey.Priv[:], device.SignedPreKey.Priv[:], device.AdvSecretKey,
		jid, zero)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return errors.New("its row no longer holds the placeholders")
	}
	if _, err := tx.ExecContext(ctx, `delete from bridge_sealed_keys where jid = $1`, jid); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	k.current.Delete(carriedBy(device))
	return nil
}

// deviceContainer is the container of every device the bridge pairs or holds. It
// seals a device's keys while a sealer does, keeps one whose keys do not open, and
// has a device write and drop its own row only: sqlstore's writes and drops by JID,
// which WhatsApp may have given to the number's next device meanwhile.
type deviceContainer struct {
	keys  *keyring
	owner string // with the device's number, the session its keys are bound to
	clear bool   // the device's row holds its keys, and saving it seals nothing
}

var _ store.DeviceContainer = (*deviceContainer)(nil)

// PutDevice writes the sealed copy first, then the row, from a copy of the
// device carrying the placeholders. A failure between the two leaves a sealed
// copy with no row, which the next pairing of the JID writes over, never a row
// whose keys are gone. The device itself keeps its keys, and gets the stores
// sqlstore gave only the copy.
//
// A pairing's first save under a JID another device had drops what that one left:
// saved over it, the row would keep the old keys, which sqlstore's upsert does not
// touch. A device saved before whose JID is another's by now is the old one, and
// writes nothing.
func (c *deviceContainer) PutDevice(ctx context.Context, device *store.Device) error {
	if device.ID == nil {
		return sqlstore.ErrDeviceIDMustBeSet
	}
	if holdsPlaceholders(device) {
		// Its keys never opened: sealing it would write the placeholders over
		// the copy that holds them.
		return fmt.Errorf("%w: device %s is locked and is not saved", errKeysUnavailable, device.ID)
	}
	k := c.keys
	jid := device.ID.String()
	var sealed []byte
	if _, ok := k.current.Load(carriedBy(device)); !c.clear && !ok {
		if k.sealer == nil {
			return fmt.Errorf("%w: no sealer to seal the keys of %s", errKeysUnavailable, jid)
		}
		var err error
		if sealed, err = k.seal(ctx, device, c.owner); err != nil {
			return fmt.Errorf("seal the keys of %s: %w", jid, err)
		}
	}

	k.writes.Lock()
	defer k.writes.Unlock()
	first := !device.Initialized
	if err := k.claim(ctx, device, sealed); err != nil {
		return err
	}
	if sealed != nil {
		k.current.Store(carriedBy(device), struct{}{})
	}
	if c.clear {
		err := k.inner.PutDevice(ctx, device)
		if first {
			device.Container = c // sqlstore gives a device it saves first its own
		}
		return err
	}

	row := *device
	row.NoiseKey = placeholder()
	row.IdentityKey = placeholder()
	preKey := *device.SignedPreKey
	preKey.KeyPair = *placeholder()
	row.SignedPreKey = &preKey
	row.AdvSecretKey = make([]byte, 32)
	row.Initialized = true // its stores are the device's: sqlstore builds none for a copy
	if err := k.inner.PutDevice(ctx, &row); err != nil {
		return err
	}
	if first {
		k.initialize(device, c)
	}
	return nil
}

// claim has the store ready for device's row, in one transaction: another device's
// under its JID is dropped, with the Signal rows hanging off it, when device is a
// pairing's (never saved), and refuses the save of any other; and sealed, when
// there is one, is kept.
func (k *keyring) claim(ctx context.Context, device *store.Device, sealed []byte) error {
	jid, signature := device.ID.String(), device.SignedPreKey.Signature[:]
	tx, err := k.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if device.Initialized {
		var others int
		if err := tx.QueryRowContext(ctx, `
			select count(*) from whatsmeow_device where jid = $1 and signed_pre_key_sig <> $2`,
			jid, signature).Scan(&others); err != nil {
			return fmt.Errorf("read the row of %s: %w", jid, err)
		}
		if others > 0 {
			return fmt.Errorf("%s is another pairing's device by now: the one before it is not saved", jid)
		}
	} else {
		dropped, err := tx.ExecContext(ctx, `
			delete from whatsmeow_device where jid = $1 and signed_pre_key_sig <> $2`, jid, signature)
		if err != nil {
			return fmt.Errorf("drop the device that had %s: %w", jid, err)
		}
		if n, _ := dropped.RowsAffected(); n > 0 {
			k.log.Warnf("Dropped the device that had %s before this pairing", jid)
		}
	}
	if sealed != nil {
		if err := keepSealed(ctx, tx, jid, sealed); err != nil {
			return fmt.Errorf("keep the sealed keys of %s: %w", jid, err)
		}
	}
	return tx.Commit()
}

// DeleteDevice drops an opened device's row, whose Signal rows go with it, then
// its sealed copy. A locked one is kept: nothing the bridge does without its keys
// may cost the session.
func (c *deviceContainer) DeleteDevice(ctx context.Context, device *store.Device) error {
	if device.ID == nil {
		return sqlstore.ErrDeviceIDMustBeSet
	}
	if holdsPlaceholders(device) {
		return fmt.Errorf("%w: device %s is locked and is kept", errKeysUnavailable, device.ID)
	}
	return c.keys.forget(ctx, device)
}

// forget drops a device whatever its keys: its row, whose Signal rows go with it,
// and its sealed copy; nothing of another device that has its JID by now. It is
// the one delete a locked device gets, for a session its owner paired again
// (Manager.forgetLocked); everything else deletes through the device's container,
// which keeps a locked one.
func (k *keyring) forget(ctx context.Context, device *store.Device) error {
	if device == nil || device.ID == nil {
		return nil
	}
	jid := device.ID.String()
	k.writes.Lock()
	defer k.writes.Unlock()
	tx, err := k.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		delete from whatsmeow_device where jid = $1 and signed_pre_key_sig = $2`,
		jid, device.SignedPreKey.Signature[:]); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		delete from bridge_sealed_keys where jid = $1
		and not exists (select 1 from whatsmeow_device where whatsmeow_device.jid = $1)`, jid); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	k.current.Delete(carriedBy(device))
	return nil
}

// KEYS_RETRY is how often a locked session's keys are tried again.
const KEYS_RETRY = 5 * time.Minute

// resume holds a device the store holds as its session, its keys opened first.
// open is false for a session whose keys do not open: it is held locked, and is
// not to be connected.
func (m *Manager) resume(ctx context.Context, device *store.Device, mapping *SessionMapping) (session *Session, open bool) {
	err := m.store.keys.open(ctx, device, mapping.OrganizationID)
	session = m.register(device, mapping) // locked while the device holds placeholders
	if err != nil {
		m.keysUnavailable(session, err)
		return session, false
	}
	return session, true
}

// keysUnavailable tells a locked session's consumer, once, and tries its keys
// again every KEYS_RETRY until they open or the session goes.
func (m *Manager) keysUnavailable(session *Session, err error) {
	m.log.Errorf("Session %s is locked, its keys do not open: %v. Trying again every %s",
		session.key(), err, m.keysEvery())
	m.postSessionEvent(session, "disconnected", map[string]any{"cause": "keys_unavailable"})
	go m.retryKeys(session)
}

func (m *Manager) keysEvery() time.Duration {
	if m.keysRetry > 0 {
		return m.keysRetry
	}
	return KEYS_RETRY
}

func (m *Manager) retryKeys(session *Session) {
	ticker := time.NewTicker(m.keysEvery())
	defer ticker.Stop()
	for range ticker.C {
		if !m.holds(session) {
			return // paired again, or forgotten
		}
		if err := m.unlockKeys(context.Background(), session); err != nil {
			m.log.Warnf("Session %s is still locked: %v", session.key(), err)
			continue
		}
		m.log.Infof("Session %s's keys open: connecting", session.key())
		if err := m.connectSession(session); err != nil {
			m.log.Errorf("Connect %s failed: %v", session.Address, err)
		}
		return
	}
}

// unlockKeys tries a locked session's keys once. Opened, the session is no
// longer locked: its device carries its keys and its stores.
func (m *Manager) unlockKeys(ctx context.Context, session *Session) error {
	if !session.locked.Load() {
		return nil
	}
	if err := m.store.keys.open(ctx, session.Client.Store, session.OrganizationID); err != nil {
		return err
	}
	session.locked.Store(false)
	return nil
}

// connectSession dials a held session's socket; never one that is locked.
func (m *Manager) connectSession(session *Session) error {
	if session.locked.Load() {
		return errKeysUnavailable
	}
	if m.connect != nil {
		return m.connect(session)
	}
	return session.Client.Connect()
}

// runUnseal is `bridge unseal`: every sealed device's keys written back into
// whatsmeow_device in the clear, and their sealed copies dropped, before a
// sealer is removed. It runs with the bridge stopped, under the SEALER that
// sealed them, and answers the process's exit code: 1 when a device's keys did
// not open, which keeps them sealed and the sealer needed.
func runUnseal(ctx context.Context, log waLog.Logger) int {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Errorf("Unseal: DATABASE_URL is required")
		return 1
	}
	cfg, err := sealerConfigFromEnv()
	if err != nil {
		log.Errorf("Unseal: %v", err)
		return 1
	}
	st, err := OpenStore(ctx, databaseURL, log.Sub("store"))
	if err != nil {
		log.Errorf("Unseal: store: %v", err)
		return 1
	}
	defer st.DB.Close()
	st.UseSealer(newSealer(cfg))
	unsealed, err := unsealStore(ctx, st)
	if err != nil {
		log.Errorf("Unseal: %d device(s) unsealed, and %v", unsealed, err)
		return 1
	}
	log.Infof("Unsealed %d device(s). Remove SEALER before the next start, or it seals them again", unsealed)
	return 0
}

// unsealStore writes every sealed device's keys back in the clear (runUnseal).
// A device whose keys do not open is left as it is, and named in the error.
func unsealStore(ctx context.Context, st *Store) (int, error) {
	if st.keys.sealer == nil {
		return 0, errors.New("unseal needs SEALER set to the sealer that sealed the keys")
	}
	devices, err := st.Container.GetAllDevices(ctx)
	if err != nil {
		return 0, fmt.Errorf("load devices: %w", err)
	}
	unsealed := 0
	var failed []error
	for _, device := range devices {
		if device.ID == nil {
			continue
		}
		jid := device.ID.String()
		if !holdsPlaceholders(device) {
			// In the clear already: a sealed copy beside it is a seal that did not finish.
			if _, err := st.DB.ExecContext(ctx, `delete from bridge_sealed_keys where jid = $1`, jid); err != nil {
				failed = append(failed, fmt.Errorf("%s: %w", jid, err))
			}
			continue
		}
		mapping, err := st.GetMapping(ctx, jid)
		if err != nil {
			failed = append(failed, fmt.Errorf("%s: %w", jid, err))
			continue
		}
		if mapping == nil {
			failed = append(failed, fmt.Errorf("%s: no session names it, so the owner its keys are bound to is unknown", jid))
			continue
		}
		if err := st.keys.restore(ctx, device, mapping.OrganizationID); err != nil {
			failed = append(failed, fmt.Errorf("%s: %w", jid, err))
			continue
		}
		if err := st.keys.writeClear(ctx, device); err != nil {
			failed = append(failed, fmt.Errorf("%s: %w", jid, err))
			continue
		}
		unsealed++
	}
	if len(failed) > 0 {
		return unsealed, fmt.Errorf("%d device(s) kept sealed: %w", len(failed), errors.Join(failed...))
	}
	return unsealed, nil
}
