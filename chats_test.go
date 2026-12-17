package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// ruledHarness is intakeHarness under rule.
func ruledHarness(t *testing.T, rule string) (*Manager, *Session, SessionMapping) {
	t.Helper()
	m, session, mapping := intakeHarness(t)
	if err := m.store.SaveFilter(context.Background(), session.key().String(), ruleOf(t, rule), nil); err != nil {
		t.Fatal(err)
	}
	return m, session, mapping
}

// seenOf is every chat_seen entry in a stream, in order.
func seenOf(t *testing.T, items []StreamItem) []ChatSeen {
	t.Helper()
	var seen []ChatSeen
	for _, item := range items {
		var batch WebhookBatch
		if item.Type == itemBatch && json.Unmarshal(item.Body, &batch) == nil {
			if len(batch.ChatSeen) > 0 && len(batch.Messages)+len(batch.Statuses)+len(batch.Contacts)+len(batch.Rooms) > 0 {
				t.Errorf("a chat_seen rides with traffic: %s", item.Body)
			}
			seen = append(seen, batch.ChatSeen...)
		}
	}
	return seen
}

// seenSince is the chat_seen entries after cursor, and the cursor to read on from.
func seenSince(t *testing.T, m *Manager, session *Session, cursor string) ([]ChatSeen, string) {
	t.Helper()
	items := readStream(t, m.stream, session.key().String(), cursor, 0)
	if len(items) > 0 {
		cursor = items[len(items)-1].Cursor
	}
	return seenOf(t, items), cursor
}

func textAt(chat types.JID, id, text string, at time.Time) *events.Message {
	evt := messageFrom(chat, id, &waE2E.Message{Conversation: proto.String(text)})
	evt.Info.Timestamp = at
	return evt
}

// A refused chat is announced the first time it is refused, content-free, and
// not again for its next message; an admitted chat is never announced. Catches
// a chat_seen per message, and one carrying what was said.
func TestARefusedChatIsAnnouncedOnceOnFirstSight(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`"]}`)

	handled(t, m, session, textAt(bobJID, "B1", "hola", roomAt), textAt(anaJID, "A1", "hola", roomAt))
	seen, cursor := seenSince(t, m, session, "")
	want := ChatSeen{Address: bobJID.User, Kind: "direct", LastActivity: roomAt.Format(time.RFC3339), Reason: seenFirst}
	if len(seen) != 1 || seen[0] != want {
		t.Fatalf("the first sight announced %+v, want %+v", seen, want)
	}
	handled(t, m, session, textAt(bobJID, "B2", "hola", roomAt.Add(time.Minute)))
	if seen, _ := seenSince(t, m, session, cursor); len(seen) != 0 {
		t.Errorf("a refused chat's second message announced %+v", seen)
	}
}

// After a day, a refused chat with traffic is announced again (daily), so its
// last_activity stays current; a silent one is not, nor one on ignore, which is
// announced on first sight and on a rename only, and carries no activity.
// Catches the daily announcement of a chat its consumer turned away.
func TestARefusedChatIsAnnouncedDailyWhileActiveAndAnIgnoredOneOnlyOnARename(t *testing.T) {
	group := types.NewJID("120363000000000077", types.GroupServer)
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "none", "ignore": ["`+group.String()+`"]}`)
	now := roomAt
	m.clock = func() time.Time { return now }
	inGroup := func(id string, at time.Time) *events.Message {
		evt := textAt(anaJID, id, "hola", at)
		evt.Info.Chat, evt.Info.IsGroup = group, true
		return evt
	}

	handled(t, m, session, textAt(bobJID, "B1", "hola", now), inGroup("G1", now))
	seen, cursor := seenSince(t, m, session, "")
	if len(seen) != 2 || seen[0].Reason != seenFirst || seen[1].Reason != seenFirst ||
		!seen[1].Ignored || seen[1].LastActivity != "" || seen[1].Address != group.String() {
		t.Fatalf("first sight announced %+v", seen)
	}

	now = now.Add(25 * time.Hour)
	handled(t, m, session, textAt(bobJID, "B2", "hola", now), inGroup("G2", now))
	seen, cursor = seenSince(t, m, session, cursor)
	if len(seen) != 1 || seen[0].Address != bobJID.User || seen[0].Reason != seenDaily ||
		seen[0].LastActivity != now.Format(time.RFC3339) {
		t.Fatalf("a day later announced %+v, want Bob's daily alone", seen)
	}

	// a silent chat: the account archiving it is no traffic
	now = now.Add(25 * time.Hour)
	handled(t, m, session, &events.Archive{JID: bobJID, Timestamp: now, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}})
	if seen, cursor = seenSince(t, m, session, cursor); len(seen) != 0 {
		t.Errorf("a silent chat was announced %+v", seen)
	}

	handled(t, m, session, &events.GroupInfo{JID: group, Timestamp: now, Name: &types.GroupName{Name: "Familia"}})
	if seen, _ = seenSince(t, m, session, cursor); len(seen) != 1 || seen[0].Reason != seenRenamed ||
		seen[0].Name != "Familia" || !seen[0].Ignored || seen[0].LastActivity != "" {
		t.Errorf("the ignored group's rename announced %+v", seen)
	}
}

// An announcement is written as it is made, so the next process does not make it
// again. Catches every refused chat announced anew at each restart.
func TestARestartDoesNotAnnounceAgain(t *testing.T) {
	m, session, mapping := ruledHarness(t, `{"revision": "a", "mode": "none"}`)
	handled(t, m, session, textAt(bobJID, "B1", "hola", roomAt))
	if seen, _ := seenSince(t, m, session, ""); len(seen) != 1 {
		t.Fatalf("announced %+v", seen)
	}

	next, again := restarted(t, m, mapping)
	handled(t, next, again, textAt(bobJID, "B2", "hola", roomAt.Add(time.Minute)))
	items := readStream(t, next.stream, again.key().String(), "", 0)
	if seen := seenOf(t, items); len(seen) != 1 {
		t.Errorf("after a restart the stream holds %d announcement(s), want the first alone", len(seen))
	}
}

// The anchor is a chat's newest message by its time, whatever arrives late or
// is no message of its own, admitted or refused, and kept across a restart; and
// nothing said in a refused chat, or an ignored one, is anywhere in the store.
// Catches an anchor on a reaction the phone cannot ask from, and content kept of
// what the consumer turned away.
func TestTheAnchorIsTheNewestKeyAndNothingSaidIsKept(t *testing.T) {
	m, session, mapping := ruledHarness(t, `{"revision": "a", "mode": "none", "ignore": ["5491100000003"]}`)
	carol := types.NewJID("5491100000003", types.DefaultUserServer)
	key := &waCommon.MessageKey{RemoteJID: proto.String(bobJID.String()), FromMe: proto.Bool(true), ID: proto.String("B2")}
	reaction := messageFrom(bobJID, "B3", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: key, Text: proto.String("👍")}})
	reaction.Info.Timestamp = roomAt.Add(2 * time.Minute)
	handled(t, m, session,
		textAt(bobJID, "B1", "secreto uno", roomAt),
		textAt(bobJID, "B2", "secreto dos", roomAt.Add(time.Minute)),
		reaction,
		textAt(bobJID, "B0", "secreto tardío", roomAt.Add(-time.Minute)),
		textAt(carol, "C1", "secreto de Carol", roomAt),
	)
	want := chatAnchor{id: "B2", chat: bobJID.String(), sender: bobJID.String(), at: roomAt.Add(time.Minute)}
	if got, err := m.chatAnchorOf(session, bobJID.User); err != nil || got.id != want.id || got.chat != want.chat ||
		got.sender != want.sender || got.fromMe || !got.at.Equal(want.at) {
		t.Errorf("Bob's anchor is %+v (%v), want %+v", got, err, want)
	}
	if got, err := m.chatAnchorOf(session, carol.User); !errors.Is(err, errNoAnchor) {
		t.Errorf("an ignored chat keeps the anchor %+v (%v)", got, err)
	}

	if err := m.writeChats(session); err != nil {
		t.Fatal(err)
	}
	next, again := restarted(t, m, mapping)
	if got, err := next.chatAnchorOf(again, bobJID.User); err != nil || got.id != "B2" || !got.at.Equal(want.at) {
		t.Errorf("after a restart Bob's anchor is %+v (%v)", got, err)
	}

	var path string
	if err := m.store.DB.QueryRow(`select file from pragma_database_list where name = 'main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{path, path + "-wal"} {
		data, err := os.ReadFile(file)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte("secreto")) {
			t.Errorf("%s holds what was said in a refused chat", file)
		}
	}
}

// A chat its consumer puts on ignore keeps no trace of its activity: what the
// record held of it before is cleared when the rule is written, and later
// traffic records none, its announcement carrying no last_activity. Catches an
// anchor and a last activity surviving the chat being turned away.
func TestARuleThatIgnoresAChatClearsItsActivity(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "all"}`)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	t.Cleanup(server.Close)
	handled(t, m, session, textAt(bobJID, "B1", "hola", roomAt))
	if err := m.writeChats(session); err != nil {
		t.Fatal(err)
	}
	if _, err := m.chatAnchorOf(session, bobJID.User); err != nil {
		t.Fatalf("an admitted chat has no anchor: %v", err)
	}

	resp, data := contractCall(t, server, http.MethodPut, "/sessions/"+session.key().String()+"/filter", "",
		`{"revision": "b", "mode": "all", "ignore": ["`+bobJID.User+`"]}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT: %d %s", resp.StatusCode, data)
	}
	if _, err := m.chatAnchorOf(session, bobJID.User); !errors.Is(err, errNoAnchor) {
		t.Errorf("ignored, the chat keeps its anchor in memory (%v)", err)
	}
	var last, anchorAt int64
	var anchorID string
	if err := m.store.DB.QueryRow(`select last_activity, anchor_id, anchor_at from bridge_chats where session = $1 and chat = $2`,
		session.key().String(), bobJID.User).Scan(&last, &anchorID, &anchorAt); err != nil || last != 0 || anchorID != "" || anchorAt != 0 {
		t.Errorf("ignored, the store keeps last activity %d and anchor %q at %d (%v)", last, anchorID, anchorAt, err)
	}

	handled(t, m, session, textAt(bobJID, "B2", "hola", roomAt.Add(time.Hour)))
	seen := seenOf(t, readStream(t, m.stream, session.key().String(), "", 0))
	if len(seen) != 1 || !seen[0].Ignored || seen[0].LastActivity != "" {
		t.Errorf("the ignored chat was announced %+v", seen)
	}
	if _, err := m.chatAnchorOf(session, bobJID.User); !errors.Is(err, errNoAnchor) {
		t.Errorf("an ignored chat's traffic moved its anchor (%v)", err)
	}
}

// A pairing again whose rule ignores a chat clears its activity as a rule written
// does, what the replaced pairing saw and had not yet written included. Catches the
// old pairing's records written after the new rule cleared them.
func TestAPairingAgainThatIgnoresAChatClearsWhatTheOldOneSaw(t *testing.T) {
	m, _ := pullHarness(t)
	old := heldSession(t, m, "acme", ownNumber, 1)
	key := old.key().String()
	if err := m.store.SaveFilter(context.Background(), key, ruleOf(t, `{"revision": "r1", "mode": "all"}`), nil); err != nil {
		t.Fatal(err)
	}
	handled(t, m, old, textAt(bobJID, "B1", "hola", roomAt)) // kept in memory, not yet written behind

	pairsWithRule(t, m, "acme", ownNumber, 2, ruleOf(t, `{"revision": "r2", "mode": "all", "ignore": ["`+bobJID.User+`"]}`))
	var last int64
	var anchorID string
	if err := m.store.DB.QueryRow(`select last_activity, anchor_id from bridge_chats where session = $1 and chat = $2`,
		key, bobJID.User).Scan(&last, &anchorID); err != nil || last != 0 || anchorID != "" {
		t.Errorf("the ignored chat keeps last activity %d and anchor %q from the old pairing (%v)", last, anchorID, err)
	}
}

// A pairing's history names the account's chats: each is seen, its anchor kept,
// and the refused ones announced, even when the pairing asked for no history,
// whose messages are still not posted. Catches a pairing whose consumer can ask
// no history of a chat until its next message, and a no_history pairing that
// hears of none of its chats.
func TestThePairingsHistorySeedsTheRecordsEvenWithNoHistory(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`"]}`)
	if err := m.handleHistorySync(session, &events.HistorySync{Data: historyOf(anaJID, bobJID)}, HistoryAsk{None: true}); err != nil {
		t.Fatal(err)
	}
	items := readStream(t, m.stream, session.key().String(), "", 0)
	seen := seenOf(t, items)
	sent := roomAt.Add(-time.Hour).Format(time.RFC3339)
	if len(items) != 1 || len(seen) != 1 || seen[0].Address != bobJID.User || seen[0].Reason != seenFirst ||
		seen[0].Name != "chat "+bobJID.User || seen[0].LastActivity != sent {
		t.Fatalf("a no_history pairing's history left %d item(s), announcing %+v", len(items), seen)
	}
	for chat, id := range map[types.JID]string{anaJID: "H1", bobJID: "H2"} {
		if got, err := m.chatAnchorOf(session, chat.User); err != nil || got.id != id {
			t.Errorf("%s's anchor is %+v (%v), want %s", chat.User, got, err, id)
		}
	}
}

// The records end with the session: a logout drops them, and nothing written
// behind brings them back. Catches a number's chats outliving its unpairing.
func TestTheRecordsAreForgottenWithTheSession(t *testing.T) {
	m, session, _ := judgedHarness(t, `{"revision": "a", "mode": "none"}`)
	handled(t, m, session, textAt(bobJID, "B1", "hola", roomAt))
	handled(t, m, session, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	if err := m.writeChats(session); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_chats`).Scan(&rows); err != nil || rows != 0 {
		t.Errorf("a logged-out session keeps %d chat(s) (%v)", rows, err)
	}
}
