package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// askedPhone is the account's phone as a history request reaches it: it hears
// each ask, and answers it with the ask's own id, ASK1, ASK2, …
type askedPhone struct {
	mu   sync.Mutex
	asks []*waE2E.PeerDataOperationRequestMessage_HistorySyncOnDemandRequest
}

func (p *askedPhone) send(to types.JID, msg *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	ask := msg.GetProtocolMessage().GetPeerDataOperationRequestMessage().GetHistorySyncOnDemandRequest()
	if ask == nil || !extra.Peer || to != types.NewJID(ownNumber, types.DefaultUserServer) {
		return whatsmeow.SendResponse{}, fmt.Errorf("not an ask to the account's phone: %v to %s (peer %t)", msg, to, extra.Peer)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.asks = append(p.asks, ask)
	return whatsmeow.SendResponse{ID: fmt.Sprintf("ASK%d", len(p.asks))}, nil
}

func (p *askedPhone) heard() []*waE2E.PeerDataOperationRequestMessage_HistorySyncOnDemandRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.asks)
}

// historyHarness is a pull session's bridge under rule, its phone p, on a clock
// that moves only when told to.
func historyHarness(t *testing.T, rule string) (*Manager, *Session, SessionMapping, *askedPhone, *httptest.Server, *testClock) {
	t.Helper()
	m, session, mapping := intakeHarness(t)
	phone := &askedPhone{}
	wire := &fakeWire{send: phone.send, download: func(whatsmeow.DownloadableMessage) ([]byte, error) { return []byte("jpeg"), nil }}
	m.wire = func(*Session) waWire { return wire }
	if rule != "" {
		if err := m.store.SaveFilter(context.Background(), session.key().String(), ruleOf(t, rule), nil); err != nil {
			t.Fatal(err)
		}
	}
	clock := &testClock{now: roomAt}
	m.clock = clock.read
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	t.Cleanup(server.Close)
	return m, session, mapping, phone, server, clock
}

// askFor posts a history request on chat, answering its status and its body.
func askFor(t *testing.T, server *httptest.Server, session *Session, chat, body string) (int, []byte) {
	t.Helper()
	resp, data := contractCall(t, server, http.MethodPost,
		"/sessions/"+session.key().String()+"/chats/"+chat+"/history", "", body)
	return resp.StatusCode, data
}

// requested posts a history request that must be accepted, answering its id.
func requested(t *testing.T, server *httptest.Server, session *Session, chat, body string) string {
	t.Helper()
	status, data := askFor(t, server, session, chat, body)
	var accepted struct {
		Request string `json:"request"`
	}
	if status != http.StatusAccepted || json.Unmarshal(data, &accepted) != nil || len(accepted.Request) != 16 {
		t.Fatalf("a request on %s answered %d %s, want 202 {request}", chat, status, data)
	}
	return accepted.Request
}

// answerOf is the phone's answer about chat: an on-demand sync holding a text
// from the peer at each time, its ids prefix1, prefix2, …
func answerOf(chat types.JID, prefix string, at ...time.Time) *waHistorySync.HistorySync {
	conversation := &waHistorySync.Conversation{ID: proto.String(chat.String())}
	for i, when := range at {
		conversation.Messages = append(conversation.Messages, &waHistorySync.HistorySyncMsg{Message: &waWeb.WebMessageInfo{
			Key: &waCommon.MessageKey{
				RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(false), ID: proto.String(fmt.Sprintf("%s%d", prefix, i+1)),
			},
			MessageTimestamp: proto.Uint64(uint64(when.Unix())),
			Message:          &waE2E.Message{Conversation: proto.String("antes")},
		}})
	}
	return &waHistorySync.HistorySync{
		SyncType:      waHistorySync.HistorySync_ON_DEMAND.Enum(),
		Conversations: []*waHistorySync.Conversation{conversation},
	}
}

// answers imports the phone's answer to the ask named, as the import does once
// it fetched the sync.
func answers(t *testing.T, m *Manager, session *Session, askID string, data *waHistorySync.HistorySync) {
	t.Helper()
	notif := &waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_ON_DEMAND.Enum(), PeerDataRequestSessionID: proto.String(askID)}
	if err := m.handleHistorySync(session, &events.HistorySync{Data: data, Notification: notif}, session.history); err != nil {
		t.Fatal(err)
	}
}

// heardOf is what a stream holds of history: its history batches, and the extra
// of each history_done word.
func heardOf(t *testing.T, m *Manager, session *Session) (batches []WebhookBatch, done []map[string]any) {
	t.Helper()
	for _, item := range traffic(t, readStream(t, m.stream, session.key().String(), "", 0)) {
		switch item.Type {
		case itemBatch:
			var batch WebhookBatch
			if err := json.Unmarshal(item.Body, &batch); err != nil {
				t.Fatal(err)
			}
			if batch.History {
				batches = append(batches, batch)
			}
		case itemEvent:
			var word SessionEvent
			if err := json.Unmarshal(item.Body, &word); err != nil {
				t.Fatal(err)
			}
			if word.Event == "history_done" {
				done = append(done, word.Extra)
			}
		}
	}
	return batches, done
}

// ids is the stanza ids of a batch's messages, in order.
func ids(batch WebhookBatch) []string {
	var found []string
	for _, message := range batch.Messages {
		found = append(found, message.ExternalID[strings.LastIndex(message.ExternalID, ".")+1:])
	}
	return found
}

func doneIs(done map[string]any, request, chat string, messages int, reason string) bool {
	return done["request"] == request && done["chat"] == chat && done["messages"] == float64(messages) && done["reason"] == reason
}

// A chat the rule refuses is refused whatever the bridge knows of it, one never
// seen has no anchor, and one with a request running takes no other, under any
// spelling, while another chat does. The ask goes to the account's phone for the
// messages before the chat's anchor. Catches a second request interleaving its
// asks with the first's, each answer posted to both, and one lock per session
// turning every other chat away.
func TestAChatTakesOneRequestAtATimeOnlyOnceSeenAndAdmitted(t *testing.T) {
	cleo, dan := types.NewJID("5491100000004", types.DefaultUserServer), types.NewJID("5491100000005", types.DefaultUserServer)
	m, session, _, phone, server, _ := historyHarness(t,
		fmt.Sprintf(`{"revision": "a", "mode": "none", "watch": [%q, %q, %q]}`, anaJID.User, cleo.User, dan.User))
	handled(t, m, session, textAt(anaJID, "A9", "hola", roomAt), textAt(bobJID, "B9", "hola", roomAt),
		textAt(cleo, "C9", "hola", roomAt))
	week := `{"since": "2026-11-04T00:00:00Z"}`

	for chat, want := range map[string]string{bobJID.User: "outside_filter", dan.User: "no_anchor"} {
		if status, data := askFor(t, server, session, chat, week); status != http.StatusConflict {
			t.Errorf("a request on %s answered %d %s, want 409 %s", chat, status, data, want)
		} else if code, _ := refusalOf(t, data); code != want {
			t.Errorf("a request on %s was refused %s, want %s", chat, code, want)
		}
	}

	requested(t, server, session, anaJID.User, week)
	for _, spelling := range []string{anaJID.User, "+" + anaJID.User, anaJID.String()} {
		status, data := askFor(t, server, session, spelling, `{"count": 10}`)
		if code, _ := refusalOf(t, data); status != http.StatusConflict || code != "in_flight" {
			t.Errorf("a second request on %s answered %d %s, want 409 in_flight", spelling, status, data)
		}
	}
	requested(t, server, session, cleo.User, week)

	asks := phone.heard()
	if len(asks) != 2 {
		t.Fatalf("the phone heard %d ask(s), want Ana's and Cleo's", len(asks))
	}
	if ask := asks[0]; ask.GetChatJID() != anaJID.String() || ask.GetOldestMsgID() != "A9" || ask.GetOldestMsgFromMe() ||
		ask.GetOldestMsgTimestampMS() != roomAt.Unix() || ask.GetOnDemandMsgCount() != HISTORY_ASK {
		t.Errorf("Ana's ask is %v, want the %d before her anchor A9", ask, HISTORY_ASK)
	}
}

// A phone that leaves an ask unanswered ends its request with no_answer once 2
// minutes pass, and the chat takes another; an answer kept and not imported yet
// is no silence. Catches a request that never ends, holding its chat forever, and
// one taken for unanswered while its answer waits behind a pairing's import.
func TestAPhoneThatNeverAnswersEndsTheRequestWithNoAnswer(t *testing.T) {
	m, session, _, _, server, clock := historyHarness(t, "")
	handled(t, m, session, textAt(anaJID, "A9", "hola", roomAt))
	id := requested(t, server, session, anaJID.User, `{"count": 10}`)

	clock.advance(HISTORY_NO_ANSWER - time.Second)
	m.sweepRequests()
	if _, done := heardOf(t, m, session); len(done) != 0 {
		t.Fatalf("the request ended before 2 minutes: %v", done)
	}

	answer, _ := proto.Marshal(&waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_ON_DEMAND.Enum()})
	if _, err := m.store.DB.Exec(`insert into bridge_history_pending (address, notification, queued_at) values ($1, $2, 0)`,
		session.key().String(), answer); err != nil {
		t.Fatal(err)
	}
	clock.advance(time.Minute)
	m.sweepRequests()
	if _, done := heardOf(t, m, session); len(done) != 0 {
		t.Fatalf("the request ended while its answer waited to be imported: %v", done)
	}

	if _, err := m.store.DB.Exec(`delete from bridge_history_pending`); err != nil {
		t.Fatal(err)
	}
	m.sweepRequests()
	if _, done := heardOf(t, m, session); len(done) != 1 || !doneIs(done[0], id, anaJID.User, 0, doneNoAnswer) {
		t.Fatalf("the unanswered request ended with %v, want no_answer", done)
	}
	requested(t, server, session, anaJID.User, `{"count": 10}`)
}

// An answer is posted as history batches naming the request, oldest first; the
// next ask asks before the oldest message that came, and the request ends once
// its since is reached, the messages older than it left. Catches batches that do
// not say which request they answer, an ask from the anchor again (the same
// answer forever), and history past since.
func TestARequestsBatchesCarryItsIDAndItAsksOnFromTheOldest(t *testing.T) {
	m, session, _, phone, server, _ := historyHarness(t, `{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`"]}`)
	handled(t, m, session, textAt(anaJID, "A9", "hola", roomAt))
	id := requested(t, server, session, anaJID.User, fmt.Sprintf(`{"since": %q}`, roomAt.Add(-3*time.Hour).Format(time.RFC3339)))

	answers(t, m, session, "ASK1", answerOf(anaJID, "P", roomAt.Add(-time.Hour), roomAt.Add(-2*time.Hour)))
	batches, done := heardOf(t, m, session)
	if len(batches) != 1 || !batches[0].History || batches[0].Request != id || !slices.Equal(ids(batches[0]), []string{"P2", "P1"}) {
		t.Fatalf("the first answer posted %+v, want P2 and P1 in a history batch of %s", batches, id)
	}
	if len(done) != 0 {
		t.Fatalf("the request ended after its first answer: %v", done)
	}
	asks := phone.heard()
	if len(asks) != 2 || asks[1].GetOldestMsgID() != "P2" || asks[1].GetOldestMsgTimestampMS() != roomAt.Add(-2*time.Hour).Unix() ||
		asks[1].GetChatJID() != anaJID.String() {
		t.Fatalf("after the first answer the phone heard %v, want an ask before P2", asks)
	}

	answers(t, m, session, "ASK2", answerOf(anaJID, "Q", roomAt.Add(-4*time.Hour), roomAt.Add(-150*time.Minute)))
	batches, done = heardOf(t, m, session)
	if len(batches) != 2 || batches[1].Request != id || !slices.Equal(ids(batches[1]), []string{"Q2"}) {
		t.Errorf("the second answer posted %+v, want Q2 alone", batches[1:])
	}
	if len(done) != 1 || !doneIs(done[0], id, anaJID.User, 3, doneSince) {
		t.Errorf("the request ended with %v, want since after 3 messages", done)
	}
	if n := len(phone.heard()); n != 2 {
		t.Errorf("the phone heard %d asks, want none after since", n)
	}
}

// A session paired with no_history drops the pairing's sync and still posts the
// answer to its own request, through intake as the phone sends it, up to its
// count. Catches the two kinds of sync confused: a request's answer dropped for
// the pairing's ask, or the pairing's history posted for a request's.
func TestANoHistorySessionStillPostsItsRequestsAnswer(t *testing.T) {
	m, session, _, phone, server, _ := historyHarness(t, "")
	session.history = HistoryAsk{None: true}
	handled(t, m, session, textAt(anaJID, "A9", "hola", roomAt))
	id := requested(t, server, session, anaJID.User, `{"count": 2}`)

	answer := inlineHistory(t, "HS2", answerOf(anaJID, "P", roomAt.Add(-3*time.Hour), roomAt.Add(-time.Hour), roomAt.Add(-2*time.Hour)))
	notif := answer.Message.GetProtocolMessage().GetHistorySyncNotification()
	notif.SyncType, notif.PeerDataRequestSessionID = waE2E.HistorySyncType_ON_DEMAND.Enum(), proto.String("ASK1")
	handled(t, m, session, historySyncEvent(t, "HS1", roomAt.Add(-time.Hour)), answer)
	awaitImport(t, m.store)

	batches, done := heardOf(t, m, session)
	if len(batches) != 1 || batches[0].Request != id || !slices.Equal(ids(batches[0]), []string{"P3", "P2"}) {
		t.Fatalf("the stream holds %+v, want the two newest of the answer alone", batches)
	}
	if len(done) != 1 || !doneIs(done[0], id, anaJID.User, 2, doneCount) {
		t.Errorf("the request ended with %v, want count after 2", done)
	}
	if n := len(phone.heard()); n != 1 {
		t.Errorf("the phone heard %d asks, want none past the count", n)
	}
}

// An answer for a chat the rule refuses by the time it comes yields no item and
// ends its request refused; one that answers no request, in a refused chat,
// yields none either. Catches an answer posted on the strength of the rule its
// request was made under.
func TestAnAnswerForAChatTheRuleRefusesYieldsNoItem(t *testing.T) {
	m, session, _, _, server, _ := historyHarness(t, `{"revision": "a", "mode": "none", "watch": ["`+anaJID.User+`"]}`)
	handled(t, m, session, textAt(anaJID, "A9", "hola", roomAt), textAt(bobJID, "B9", "hola", roomAt))
	id := requested(t, server, session, anaJID.User, `{"count": 10}`)

	if err := m.store.SaveFilter(context.Background(), session.key().String(),
		ruleOf(t, `{"revision": "b", "mode": "none", "ignore": ["`+anaJID.User+`"]}`), nil); err != nil {
		t.Fatal(err)
	}
	answers(t, m, session, "ASK1", answerOf(anaJID, "P", roomAt.Add(-time.Hour)))
	answers(t, m, session, "ASK9", answerOf(bobJID, "Q", roomAt.Add(-time.Hour)))

	batches, done := heardOf(t, m, session)
	if len(batches) != 0 {
		t.Errorf("answers in refused chats posted %+v", batches)
	}
	if len(done) != 1 || !doneIs(done[0], id, anaJID.User, 0, doneRefused) {
		t.Errorf("the request ended with %v, want refused", done)
	}
}

// A request's media are fetched, as live ones are; one gone from the CDN arrives
// as a media_placeholder saying why, its message kept. Catches a request's media
// never fetched, as a pairing's are not, and a medium gone dropping its message.
func TestARequestsMediumGoneFromTheCDNArrivesAsAPlaceholder(t *testing.T) {
	m, session, _, _, server, _ := historyHarness(t, "")
	wire := m.wire(session).(*fakeWire)
	wire.download = func(msg whatsmeow.DownloadableMessage) ([]byte, error) {
		if msg.GetDirectPath() == "/gone" {
			return nil, errors.New("download failed with status code 404")
		}
		return []byte("jpeg"), nil
	}
	handled(t, m, session, textAt(anaJID, "A9", "hola", roomAt))
	id := requested(t, server, session, anaJID.User, `{"count": 2}`)

	answer := answerOf(anaJID, "P", roomAt.Add(-2*time.Hour), roomAt.Add(-time.Hour))
	for i, path := range []string{"/gone", "/here"} {
		answer.Conversations[0].Messages[i].Message.Message = &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			Mimetype: proto.String("image/jpeg"), DirectPath: proto.String(path)}}
	}
	answers(t, m, session, "ASK1", answer)

	batches, _ := heardOf(t, m, session)
	if len(batches) != 1 || batches[0].Request != id || len(batches[0].Messages) != 2 {
		t.Fatalf("the answer posted %+v, want both images", batches)
	}
	gone, here := batches[0].Messages[0], batches[0].Messages[1]
	if gone.Content.Kind != "media_placeholder" || gone.Status["errors"] == nil {
		t.Errorf("the medium gone from the CDN arrived as %+v (status %v)", gone.Content, gone.Status)
	}
	if here.Content.Type != "file" || here.Content.File == nil || !strings.HasPrefix(here.Content.File.URI, "media/") {
		t.Errorf("the medium still there arrived as %+v", here.Content)
	}
}

// A request running when the process stops ends at the next start with
// no_answer, saying how many of its messages came, and only once. Catches a
// request a restart leaves running forever, its consumer waiting on it.
func TestARequestRunningAtARestartEndsWithNoAnswer(t *testing.T) {
	m, session, mapping, _, server, _ := historyHarness(t, "")
	handled(t, m, session, textAt(anaJID, "A9", "hola", roomAt))
	id := requested(t, server, session, anaJID.User, `{"count": 10}`)
	answers(t, m, session, "ASK1", answerOf(anaJID, "P", roomAt.Add(-time.Hour), roomAt.Add(-2*time.Hour)))

	next, again := restarted(t, m, mapping)
	for range 2 {
		if err := next.endRequestsLeft(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if _, done := heardOf(t, next, again); len(done) != 1 || !doneIs(done[0], id, anaJID.User, 2, doneNoAnswer) {
		t.Errorf("after a restart the request ended with %v, want no_answer once, after 2 messages", done)
	}
}

// WhatsApp history is requested, never read a page at a time: /capabilities says
// so, with the history_done word, and the page read answers 501 naming the
// capability. Catches a declaration and its route that disagree.
func TestHistoryIsRequestedNotReadOnWhatsApp(t *testing.T) {
	_, session, _, _, server, _ := historyHarness(t, "")
	_, data := contractCall(t, server, http.MethodGet, "/capabilities", "", "")
	var caps struct {
		History map[string]any `json:"history"`
		Words   []string       `json:"words"`
	}
	if err := json.Unmarshal(data, &caps); err != nil || caps.History["request"] != "before_message" ||
		caps.History["read"] != nil || !slices.Contains(caps.Words, "history_done") {
		t.Errorf("capabilities declare %s", data)
	}
	resp, data := contractCall(t, server, http.MethodGet,
		"/sessions/"+session.key().String()+"/chats/"+anaJID.User+"/messages", "", "")
	var refusal struct {
		Code, Capability string
	}
	if _ = json.Unmarshal(data, &refusal); resp.StatusCode != http.StatusNotImplemented ||
		refusal.Code != "unsupported" || refusal.Capability != "history.read" {
		t.Errorf("a page read answered %d %s, want 501 naming history.read", resp.StatusCode, data)
	}
}
