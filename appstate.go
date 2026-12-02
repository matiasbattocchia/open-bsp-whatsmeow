package main

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types/events"
)

// An app-state collection — the account's own view of its chats: archived,
// muted, pinned, labelled — syncs as patches, each checked against the state
// before it. One patch that fails its check stops the collection: every later
// patch is checked against the same wrong state and fails too, and the phone's
// changes stop reaching the bridge. WhatsApp's own apps get out of it the same
// way: they ask for the collection whole, a snapshot with its checksum, replace
// their copy with it, and sync from there.

// APP_STATE_RECOVERY is how often one collection may be fetched whole: a
// collection that fails again so soon will not be mended by another snapshot.
const APP_STATE_RECOVERY = time.Hour

func (m *Manager) recoverAppState(session *Session, evt *events.AppStateSyncError) {
	if evt.FullSync {
		m.log.Errorf("Full sync of %s's %s failed, left as it is: %v", session.Address, evt.Name, evt.Error)
		return
	}
	if !session.mayRecover(evt.Name, time.Now()) {
		m.log.Errorf("%s's %s failed to sync again within %s, left as it is: %v",
			session.Address, evt.Name, APP_STATE_RECOVERY, evt.Error)
		return
	}
	m.log.Warnf("%s's %s failed to sync (%v): fetching it whole", session.Address, evt.Name, evt.Error)
	// The error is dispatched while whatsmeow holds the app-state lock, which a
	// fetch takes too: it must run once this handler has returned.
	go func() {
		// The snapshot announces nothing (EmitAppStateEventsOnFullSync stays off): a
		// line per chat would tell every consumer of changes that are not news.
		if err := session.Client.FetchAppState(context.Background(), evt.Name, true, false); err != nil {
			m.log.Errorf("Full sync of %s's %s failed: %v", session.Address, evt.Name, err)
			return
		}
		m.log.Infof("%s's %s fetched whole; it syncs from there", session.Address, evt.Name)
	}()
}

// mayRecover answers whether name may be fetched whole now, and notes it if so.
func (s *Session) mayRecover(name appstate.WAPatchName, now time.Time) bool {
	s.recoverMu.Lock()
	defer s.recoverMu.Unlock()
	if s.recovered == nil {
		s.recovered = make(map[appstate.WAPatchName]time.Time)
	}
	if last, ok := s.recovered[name]; ok && now.Sub(last) < APP_STATE_RECOVERY {
		return false
	}
	s.recovered[name] = now
	return true
}
