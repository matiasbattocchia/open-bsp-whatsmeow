package main

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// linkedDevice is device number n of the account user, in the session store as a
// pairing leaves it.
func linkedDevice(t *testing.T, st *Store, user string, n uint16) *store.Device {
	t.Helper()
	device := st.Container.NewDevice()
	id := types.JID{User: user, Device: n, Server: types.DefaultUserServer}
	device.ID = &id
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{0x01}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := st.Container.PutDevice(context.Background(), device); err != nil {
		t.Fatalf("PutDevice: %v", err)
	}
	return device
}

// Pairing a number the bridge already holds replaces the session it held: the old
// device is logged out and leaves the session store, so a restart does not bring it
// back, only the new session is held, and what the old client still hears is not the
// account's word. What the old session left unread stays in the number's stream,
// before the new pairing's word; its consumer hears logged_out first when it is not
// the new session's.
func TestPairingANumberAgainReplacesItsSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		org  string   // the new pairing's organization; the old one's is "org"
		want []string // the stream after the pairing
	}{
		{"for the same consumer", "org", []string{"batch", "connected/org"}},
		{"for another organization", "other", []string{"batch", "logged_out/org", "connected/other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			m, held := pullHarness(t)
			number := held.Address

			oldDevice := linkedDevice(t, m.store, number, 1)
			oldJID := *oldDevice.ID
			mapping := SessionMapping{DeviceJID: oldJID.String(), OrganizationID: "org", Address: number, Delivery: deliveryPull}
			if err := m.store.SaveMapping(ctx, mapping); err != nil {
				t.Fatalf("SaveMapping: %v", err)
			}
			old := m.register(oldDevice, &mapping)
			if err := m.outbox.Deliver(old, batchOf("unread")); err != nil {
				t.Fatalf("Deliver: %v", err)
			}

			newDevice := linkedDevice(t, m.store, number, 2)
			newJID := *newDevice.ID
			paired := &Session{
				Client:         newClient(newDevice, waLog.Noop),
				OrganizationID: tc.org,
				Delivery:       deliveryPull,
				receiver:       m.stream,
			}
			m.handleEvent(paired, &events.PairSuccess{ID: newJID})

			if m.Get(number) != paired {
				t.Fatal("the bridge does not hold the new pairing")
			}
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				device, err := m.store.Container.GetDevice(ctx, oldJID)
				if err != nil {
					t.Fatalf("GetDevice: %v", err)
				}
				if device == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the replaced device is still in the session store: it runs beside the new one, linked")
				}
			}
			if got, err := m.store.GetMapping(ctx, oldJID.String()); err != nil || got != nil {
				t.Errorf("the replaced device's mapping = %+v (%v), want none", got, err)
			}
			if got, err := m.store.GetMapping(ctx, newJID.String()); err != nil || got == nil || got.OrganizationID != tc.org {
				t.Errorf("the new device's mapping = %+v (%v)", got, err)
			}

			// WhatsApp's word that the old device is out reaches its client: the
			// number stays the new session's.
			m.handleEvent(old, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
			if m.Get(number) != paired {
				t.Fatal("the old device's logout took the new session with it")
			}

			var got []string
			for _, item := range readStream(t, m.stream, number, "", 0) {
				if item.Type == itemBatch {
					got = append(got, item.Type)
					continue
				}
				var word SessionEvent
				_ = json.Unmarshal(item.Body, &word)
				got = append(got, word.Event+"/"+word.OrganizationID)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("stream = %v, want %v", got, tc.want)
			}
		})
	}
}
