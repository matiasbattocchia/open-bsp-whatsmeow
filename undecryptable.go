package main

import (
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// A message that does not decrypt is still a message: somebody said something.
// whatsmeow asks the sender for it again, and the account's phone for its copy,
// and either answer arrives as the message itself under the same id. So the
// bridge waits for it, and only when it does not come posts a placeholder: an
// unsupported row of type "undecryptable" under the message's own external id,
// which the real content replaces if it ever comes.

// UNDECRYPTABLE_GRACE is how long a message that did not decrypt is given to come
// back before its placeholder is posted.
var UNDECRYPTABLE_GRACE = time.Minute

// PLACEHOLDER_MEMORY bounds how long a posted placeholder is remembered as one,
// for the content that replaces it.
const PLACEHOLDER_MEMORY = 24 * time.Hour

// handleUndecryptable waits for a message that did not decrypt, or posts its
// placeholder, when the rule admits its chat. A chat the rule refuses gets
// neither: what came back of the message would be refused the same.
func (m *Manager) handleUndecryptable(session *Session, evt *events.UndecryptableMessage) error {
	if session.Address == "" {
		return nil
	}
	if evt.Info.Chat == types.StatusBroadcastJID || isChannel(evt.Info.Chat) {
		return nil
	}
	// WhatsApp's own apps show nothing for these: the failure of something that
	// was never a message of its own, as a reaction is not.
	if evt.DecryptFailMode == events.DecryptFailHide {
		m.log.Debugf("Message %s did not decrypt, and WhatsApp hides such failures", evt.Info.ID)
		return nil
	}
	chat, alt := messageChat(evt.Info.MessageSource)
	if verdict, err := m.admit(session, sighting{chat: chat, alt: alt, line: lineTraffic, at: evt.Info.Timestamp}); err != nil || !verdict.admits() {
		return err
	}
	// A view-once medium is never sent to linked devices, nor is a message in a
	// group whose chat is restricted: neither will come back.
	if evt.IsUnavailable {
		switch evt.UnavailableType {
		case events.UnavailableTypeViewOnce:
			m.postPlaceholder(session, evt.Info, "viewOnce")
			return nil
		case events.UnavailableTypeSenderDrop:
			m.postPlaceholder(session, evt.Info, "senderDrop")
			return nil
		}
	}
	m.log.Warnf("Message %s from %s did not decrypt; waiting %s for it", evt.Info.ID, evt.Info.Sender, UNDECRYPTABLE_GRACE)
	info := evt.Info
	session.awaitDecrypt(info.ID, UNDECRYPTABLE_GRACE, func() {
		m.log.Warnf("Message %s never decrypted: posting its placeholder", info.ID)
		m.postPlaceholder(session, info, "undecryptable")
	})
	return nil
}

// postPlaceholder posts the row of a message the bridge holds nothing of.
func (m *Manager) postPlaceholder(session *Session, info types.MessageInfo, kind string) {
	if err := m.postMessage(session, &events.Message{Info: info, Message: &waE2E.Message{}}, unsupportedPart(kind), nil); err != nil {
		m.log.Errorf("Post the placeholder of %s failed: %v", info.ID, err)
		return
	}
	session.notePlaceholder(info.ID, time.Now())
}

// awaitDecrypt runs post after wait, unless the message comes back first.
func (s *Session) awaitDecrypt(id string, wait time.Duration, post func()) {
	s.decryptMu.Lock()
	defer s.decryptMu.Unlock()
	if s.awaiting == nil {
		s.awaiting = make(map[string]*time.Timer)
	}
	if _, waiting := s.awaiting[id]; waiting {
		return
	}
	s.awaiting[id] = time.AfterFunc(wait, func() {
		s.decryptMu.Lock()
		_, waiting := s.awaiting[id]
		delete(s.awaiting, id)
		s.decryptMu.Unlock()
		if waiting {
			post()
		}
	})
}

// decrypted is a message that arrived, so nothing waits for it any longer.
func (s *Session) decrypted(id string) {
	s.decryptMu.Lock()
	defer s.decryptMu.Unlock()
	if timer, waiting := s.awaiting[id]; waiting {
		timer.Stop()
		delete(s.awaiting, id)
	}
}

// stopAwaiting gives up every wait: a session another pairing replaced posts no
// placeholder, which could land over the message its successor decrypted.
func (s *Session) stopAwaiting() {
	s.decryptMu.Lock()
	defer s.decryptMu.Unlock()
	for id, timer := range s.awaiting {
		timer.Stop()
		delete(s.awaiting, id)
	}
}

// notePlaceholder remembers that id's row is a placeholder, forgetting the ones
// too old to be replaced.
func (s *Session) notePlaceholder(id string, now time.Time) {
	s.decryptMu.Lock()
	defer s.decryptMu.Unlock()
	if s.placeholders == nil {
		s.placeholders = make(map[string]time.Time)
	}
	for old, at := range s.placeholders {
		if now.Sub(at) > PLACEHOLDER_MEMORY {
			delete(s.placeholders, old)
		}
	}
	s.placeholders[id] = now
}

// replacesPlaceholder answers whether id's row is a placeholder, which the content
// about to be posted replaces; it is one no longer.
func (s *Session) replacesPlaceholder(id string) bool {
	s.decryptMu.Lock()
	defer s.decryptMu.Unlock()
	if _, ok := s.placeholders[id]; !ok {
		return false
	}
	delete(s.placeholders, id)
	return true
}
