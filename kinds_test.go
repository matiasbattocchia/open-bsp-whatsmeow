package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// A wrapper that is all a message carries is taken off, however deep, and the
// message reads as what it wraps; its context reaches the message inside.
func TestUnwrapReadsWhatAWrapperHolds(t *testing.T) {
	context := &waE2E.MessageContextInfo{MessageSecret: []byte{1}}
	msg := &waE2E.Message{
		MessageContextInfo: context,
		SpoilerMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
			BotForwardedMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
				Conversation: proto.String("hola"),
			}},
		}},
	}
	got, wrappers := unwrap(msg)
	if got.GetConversation() != "hola" || !reflect.DeepEqual(wrappers, []string{"spoilerMessage", "botForwardedMessage"}) {
		t.Fatalf("unwrap = %v, %v", got, wrappers)
	}
	if got.GetMessageContextInfo() != context {
		t.Error("the wrapper's context did not reach the message inside")
	}

	cover := &waE2E.Message{EventCoverImage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
		ImageMessage: &waE2E.ImageMessage{},
	}}}
	if got, wrappers := unwrap(cover); got != cover || wrappers != nil {
		t.Error("an event's cover is part of another message, not a wrapper")
	}

	beside := &waE2E.Message{
		Conversation:   proto.String("x"),
		SpoilerMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{}},
	}
	if got, _ := unwrap(beside); got != beside {
		t.Error("a wrapper beside other content is not all the message carries")
	}

	sealed := &waE2E.Message{
		SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{},
		GroupStatusMessageV2: &waE2E.FutureProofMessage{Message: &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{},
		}},
	}
	if got, _ := unwrap(sealed); got.GetImageMessage() == nil {
		t.Error("a group's sender key rides beside the wrapper and does not keep it on")
	}
}

// A message is named by the field it carries, less "Message"; a sender key and
// the context ride beside it and name nothing.
func TestKindOfNamesTheField(t *testing.T) {
	for want, msg := range map[string]*waE2E.Message{
		"placeholder":  {PlaceholderMessage: &waE2E.PlaceholderMessage{}, SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{}},
		"richResponse": {RichResponseMessage: &waE2E.AIRichResponseMessage{}, MessageContextInfo: &waE2E.MessageContextInfo{}},
		"other":        {MessageContextInfo: &waE2E.MessageContextInfo{}},
	} {
		if got := kindOf(msg); got != want {
			t.Errorf("kindOf = %q, want %q", got, want)
		}
	}
}

// What has no content of its own says why; what has some says nothing.
func TestSaysNothing(t *testing.T) {
	hd := &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
		AssociationType: waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD.Enum(),
	}}
	album := &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
		AssociationType: waE2E.MessageAssociation_MEDIA_ALBUM.Enum(),
	}}
	for name, msg := range map[string]*waE2E.Message{
		"album":            {AlbumMessage: &waE2E.AlbumMessage{}},
		"keep in chat":     {KeepInChatMessage: &waE2E.KeepInChatMessage{}},
		"history notice":   {MessageHistoryNotice: &waE2E.MessageHistoryNotice{}},
		"sender key alone": {SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{}},
		"HD copy":          {ImageMessage: &waE2E.ImageMessage{}, MessageContextInfo: hd},
		"empty":            {MessageContextInfo: &waE2E.MessageContextInfo{}},
	} {
		if saysNothing(msg) == "" {
			t.Errorf("%s says something", name)
		}
	}
	for name, msg := range map[string]*waE2E.Message{
		"text":              {Conversation: proto.String("hola")},
		"an album's photo":  {ImageMessage: &waE2E.ImageMessage{}, MessageContextInfo: album},
		"a placeholder":     {PlaceholderMessage: &waE2E.PlaceholderMessage{}},
		"text and a sender": {Conversation: proto.String("hola"), SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{}},
	} {
		if why := saysNothing(msg); why != "" {
			t.Errorf("%s says nothing: %s", name, why)
		}
	}
}

func TestAVideoNoteIsAVideo(t *testing.T) {
	media := inboundMediaInfo(&waE2E.Message{PtvMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4")}})
	if media == nil || media.kind != "video" || media.mime != "video/mp4" || media.source == nil {
		t.Fatalf("a video note reads as %+v", media)
	}
}

func TestInstantMediaIsMedia(t *testing.T) {
	photo := inboundMediaInfo(&waE2E.Message{InstantImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg")}})
	if photo == nil || photo.kind != "image" || photo.mime != "image/jpeg" || photo.source == nil {
		t.Errorf("an instant photo reads as %+v", photo)
	}
	video := inboundMediaInfo(&waE2E.Message{InstantVideoMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4")}})
	if video == nil || video.kind != "video" || video.mime != "video/mp4" || video.source == nil {
		t.Errorf("an instant video reads as %+v", video)
	}
}

// An order reads in the Cloud API's shape, its prices out of WhatsApp's
// thousandths, and says what its items add up to.
func TestOrderData(t *testing.T) {
	order := &waE2E.OrderMessage{Message: proto.String("sin cebolla"), TotalAmount1000: proto.Int64(31000)}
	details := &types.OrderDetails{
		CatalogID: "cat1",
		Price:     types.OrderPrice{Currency: "ARS"},
		Products: []types.OrderProduct{
			{ID: "p1", Name: "Empanada", Price: 1500, Quantity: 12},
			{ID: "p2", Name: "Flan", Price: 13000, Quantity: 1, Currency: "ARS"},
		},
	}
	data, total := orderData(order, details)
	want := OrderData{
		CatalogID: "cat1",
		ProductItems: []OrderItem{
			{ProductRetailerID: "p1", Name: "Empanada", Quantity: "12", ItemPrice: "1.5", Currency: "ARS"},
			{ProductRetailerID: "p2", Name: "Flan", Quantity: "1", ItemPrice: "13", Currency: "ARS"},
		},
		Text: "sin cebolla",
	}
	if !reflect.DeepEqual(data, want) || total != 31000 {
		t.Fatalf("orderData = %+v, %d", data, total)
	}
}

func TestGroupInvitePart(t *testing.T) {
	part, err := groupInvitePart(&waE2E.GroupInviteMessage{
		GroupJID:         proto.String("120363001234567890@g.us"),
		GroupName:        proto.String("Asado"),
		InviteCode:       proto.String("AbCd"),
		InviteExpiration: proto.Int64(roomAt.Unix()),
		Caption:          proto.String("sumate"),
	})
	if err != nil {
		t.Fatal(err)
	}
	var data GroupInviteData
	_ = json.Unmarshal(part.Data, &data)
	want := GroupInviteData{Group: "120363001234567890@g.us", Name: "Asado", Code: "AbCd", Expires: "2026-11-11T12:00:00Z"}
	if part.Kind != "group_invite" || part.Text != "sumate" || data != want {
		t.Fatalf("invite = %s %q %+v", part.Kind, part.Text, data)
	}
}

// A pin is the chat's line, naming the message in the pinner's frame: in a group
// the pinner's own message, in a DM ours, which the peer's key calls not theirs.
func TestPinChange(t *testing.T) {
	session := &Session{Address: "5491100000009"}
	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: groupID, Sender: anaJID, IsGroup: true},
			Timestamp:     roomAt,
		},
		Message: &waE2E.Message{MessageContextInfo: &waE2E.MessageContextInfo{
			MessageAddOnDurationInSecs: proto.Uint32(86400),
		}},
	}
	pin := &waE2E.PinInChatMessage{
		Type: waE2E.PinInChatMessage_PIN_FOR_ALL.Enum(),
		Key:  &waCommon.MessageKey{ID: proto.String("M1"), FromMe: proto.Bool(true)},
	}
	room, ok := pinChange(session, evt, pin)
	if !ok || room.Address != groupID.String() || room.Pinned == nil || !*room.Pinned ||
		room.Message != externalID(session.Address, groupID.User, "5491100000001", "M1") ||
		room.By == nil || room.By.Address != "5491100000001" || room.Until != "2026-11-12T12:00:00Z" {
		t.Fatalf("a pin in a group: %+v %v", room, ok)
	}

	evt.Info.MessageSource = types.MessageSource{Chat: anaJID, Sender: anaJID}
	evt.Message = &waE2E.Message{}
	pin.Type = waE2E.PinInChatMessage_UNPIN_FOR_ALL.Enum()
	pin.Key.FromMe = proto.Bool(false)
	room, ok = pinChange(session, evt, pin)
	if !ok || room.Address != "5491100000001" || room.Pinned == nil || *room.Pinned || room.Until != "" ||
		room.Message != externalID(session.Address, "5491100000001", session.Address, "M1") {
		t.Fatalf("an unpin in a DM: %+v %v", room, ok)
	}
}

// The reactions an imported message carries are rows of their own, as live ones
// are, each by whoever reacted, on the message.
func TestHistoryReactions(t *testing.T) {
	session := &Session{Address: "5491100000009"}
	target := WebhookMessage{ExternalID: "wmw.target", ConversationAddress: groupID.String(), ConversationName: "Asado"}
	parsed := &events.Message{Info: types.MessageInfo{
		MessageSource: types.MessageSource{Chat: groupID, Sender: anaJID, IsGroup: true},
		Timestamp:     roomAt,
	}}
	webMsg := &waWeb.WebMessageInfo{Reactions: []*waWeb.Reaction{
		{Key: &waCommon.MessageKey{ID: proto.String("R1"), Participant: proto.String(beaJID.String())}, Text: proto.String("👍"), SenderTimestampMS: proto.Int64(roomAt.UnixMilli())},
		{Key: &waCommon.MessageKey{ID: proto.String("R2"), FromMe: proto.Bool(true)}, Text: proto.String("❤️")},
		{Key: &waCommon.MessageKey{ID: proto.String("R3"), Participant: proto.String(beaJID.String())}},
	}}
	rows := historyReactions(session, parsed, webMsg, target)
	if len(rows) != 2 {
		t.Fatalf("rows = %+v, want two", rows)
	}
	bea, own := rows[0], rows[1]
	if bea.ExternalID != externalID(session.Address, groupID.User, "5491100000002", "R1") ||
		bea.SenderAddress != "5491100000002" || bea.Content.Kind != "reaction" ||
		bea.Content.ReMessageID != "wmw.target" || bea.Status["read"] != "2026-11-11T12:00:00Z" ||
		bea.ConversationName != "Asado" {
		t.Errorf("Bea's reaction = %+v", bea)
	}
	if own.SenderAddress != session.Address || own.Status["sent"] == nil ||
		!strings.Contains(string(own.Content.Data), "❤️") {
		t.Errorf("our reaction = %+v", own)
	}
}

func TestMayRecoverOncePerCollectionPerHour(t *testing.T) {
	session := &Session{}
	if !session.mayRecover("regular_low", roomAt) || session.mayRecover("regular_low", roomAt.Add(time.Minute)) {
		t.Error("a collection is fetched whole once within the hour")
	}
	if !session.mayRecover("regular_high", roomAt.Add(time.Minute)) {
		t.Error("each collection keeps its own hour")
	}
	if !session.mayRecover("regular_low", roomAt.Add(APP_STATE_RECOVERY)) {
		t.Error("an hour later it may be fetched whole again")
	}
}

// A receiver that keeps every batch it is sent, and its body as it came.
type batchReceiver struct {
	mu      sync.Mutex
	batches []WebhookBatch
	bodies  []string
	media   int
	server  *httptest.Server
}

func (r *batchReceiver) seen() ([]WebhookBatch, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]WebhookBatch(nil), r.batches...), append([]string(nil), r.bodies...)
}

// readingHarness is a manager whose one session, offline, posts to a receiver
// that keeps what it hears.
func readingHarness(t *testing.T) (*Manager, *Session, *batchReceiver) {
	t.Helper()
	ctx := context.Background()
	st, err := OpenStore(ctx, "file:"+filepath.Join(t.TempDir(), "bridge.db"), waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { st.DB.Close() })

	device := st.Container.NewDevice()
	id := types.JID{User: "5491100000009", Device: 1, Server: types.DefaultUserServer}
	device.ID = &id
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{0x01}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := st.Container.PutDevice(ctx, device); err != nil {
		t.Fatalf("PutDevice: %v", err)
	}

	r := &batchReceiver{}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/media") {
			r.mu.Lock()
			r.media++
			n := r.media
			r.mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"uri": "internal://media/%d"}`, n)
			return
		}
		body, _ := io.ReadAll(req.Body)
		var batch WebhookBatch
		_ = json.Unmarshal(body, &batch)
		r.mu.Lock()
		r.batches = append(r.batches, batch)
		r.bodies = append(r.bodies, string(body))
		r.mu.Unlock()
	}))
	t.Cleanup(r.server.Close)

	openbsp := NewOpenBSP(&Config{BridgeToken: "t"})
	m := &Manager{store: st, openbsp: openbsp, outbox: NewOutbox(st.DB, openbsp, waLog.Noop), log: waLog.Noop}
	t.Cleanup(m.outbox.Close)
	session := &Session{
		Client:     whatsmeow.NewClient(device, waLog.Noop),
		Address:    id.User,
		WebhookURL: r.server.URL,
		receiver:   openbsp.at(r.server.URL),
	}
	return m, session, r
}

// heard waits until the receiver has had the message with id, and answers every
// batch it had by then.
func (r *batchReceiver) heard(t *testing.T, id string) ([]WebhookBatch, []string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		batches, bodies := r.seen()
		for _, batch := range batches {
			for _, message := range batch.Messages {
				if message.ExternalID == id {
					return batches, bodies
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("receiver never heard %s", id)
	return nil, nil
}

func messageFrom(user types.JID, id string, msg *waE2E.Message) *events.Message {
	return &events.Message{
		Info:    types.MessageInfo{MessageSource: types.MessageSource{Chat: user, Sender: user}, ID: id, Timestamp: roomAt},
		Message: msg,
	}
}

// Each kind of message reaches the consumer as what it is: content read, a
// wrapper taken off, a pin as the chat's line, what cannot be read named by its
// kind, and what has no content of its own not at all.
func TestEachKindReachesTheConsumerAsWhatItIs(t *testing.T) {
	m, session, r := readingHarness(t)
	hd := &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
		AssociationType: waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD.Enum(),
	}}
	for id, msg := range map[string]*waE2E.Message{
		"ALBUM":   {AlbumMessage: &waE2E.AlbumMessage{}},
		"KEEP":    {KeepInChatMessage: &waE2E.KeepInChatMessage{}},
		"NOTICE":  {MessageHistoryNotice: &waE2E.MessageHistoryNotice{}},
		"HDCOPY":  {AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}, MessageContextInfo: hd}}},
		"HOLDER":  {PlaceholderMessage: &waE2E.PlaceholderMessage{}},
		"STATUS":  {GroupStatusMentionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{Conversation: proto.String("mirá")}}},
		"INVITE":  {GroupInviteMessage: &waE2E.GroupInviteMessage{GroupJID: proto.String(groupID.String()), InviteCode: proto.String("c")}},
		"ORDER":   {OrderMessage: &waE2E.OrderMessage{OrderID: proto.String("o1")}},
		"VOTE":    {PollUpdateMessage: &waE2E.PollUpdateMessage{PollCreationMessageKey: &waCommon.MessageKey{ID: proto.String("POLL"), FromMe: proto.Bool(false)}}},
		"PINNING": {PinInChatMessage: &waE2E.PinInChatMessage{Type: waE2E.PinInChatMessage_PIN_FOR_ALL.Enum(), Key: &waCommon.MessageKey{ID: proto.String("M1")}}},
	} {
		m.handleMessage(session, messageFrom(anaJID, id, msg))
	}
	m.handleMessage(session, messageFrom(anaJID, "LAST", &waE2E.Message{Conversation: proto.String("fin")}))

	batches, _ := r.heard(t, externalID(session.Address, "5491100000001", "5491100000001", "LAST"))
	contents := map[string]MessageContent{}
	var rooms []WebhookRoom
	for _, batch := range batches {
		for _, message := range batch.Messages {
			contents[message.ExternalID[strings.LastIndex(message.ExternalID, ".")+1:]] = message.Content
		}
		rooms = append(rooms, batch.Rooms...)
	}
	for _, id := range []string{"ALBUM", "KEEP", "NOTICE", "HDCOPY", "PINNING"} {
		if content, ok := contents[id]; ok {
			t.Errorf("%s posted as %+v", id, content)
		}
	}
	unsupported := func(id, kind string) {
		t.Helper()
		content := contents[id]
		if content.Kind != "unsupported" || string(content.Data) != `{"type":"`+kind+`"}` {
			t.Errorf("%s = %s %s, want unsupported %s", id, content.Kind, content.Data, kind)
		}
	}
	unsupported("HOLDER", "placeholder")
	unsupported("ORDER", "order") // offline: its items cannot be fetched
	unsupported("VOTE", "pollUpdate")
	if want := externalID(session.Address, "5491100000001", session.Address, "POLL"); contents["VOTE"].ReMessageID != want {
		t.Errorf("a vote on a poll never seen points at %q, want %q", contents["VOTE"].ReMessageID, want)
	}
	if contents["STATUS"].Text != "mirá" {
		t.Errorf("a status mention reads as %+v", contents["STATUS"])
	}
	if contents["INVITE"].Kind != "group_invite" {
		t.Errorf("an invite reads as %+v", contents["INVITE"])
	}
	if len(rooms) != 1 || rooms[0].Pinned == nil || !*rooms[0].Pinned || rooms[0].Address != "5491100000001" {
		t.Errorf("a pin's line = %+v", rooms)
	}
}

// An edit whose new content the bridge cannot read is a row of its own, pointing
// at the message it edits.
func TestAnUnreadableEditIsARowOnItsOriginal(t *testing.T) {
	m, session, r := readingHarness(t)
	m.handleMessage(session, messageFrom(anaJID, "EDIT", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		Key:           &waCommon.MessageKey{ID: proto.String("ORIG"), FromMe: proto.Bool(true)},
		EditedMessage: &waE2E.Message{LocationMessage: &waE2E.LocationMessage{}},
	}}))
	own := externalID(session.Address, "5491100000001", "5491100000001", "EDIT")
	batches, _ := r.heard(t, own)
	content := batches[0].Messages[0].Content
	if content.Kind != "unsupported" || string(content.Data) != `{"type":"edit"}` ||
		content.ReMessageID != externalID(session.Address, "5491100000001", "5491100000001", "ORIG") {
		t.Fatalf("unreadable edit = %+v", content)
	}
}

// A message that did not decrypt is waited for; one that comes back in time is
// posted as itself alone, one that does not gets a placeholder its content then
// replaces, its placeholder's data taken out.
func TestAnUndecryptableMessageIsWaitedFor(t *testing.T) {
	grace := UNDECRYPTABLE_GRACE
	t.Cleanup(func() { UNDECRYPTABLE_GRACE = grace })
	m, session, r := readingHarness(t)
	ana := "5491100000001"
	failed := func(id string) *events.UndecryptableMessage {
		return &events.UndecryptableMessage{Info: messageFrom(anaJID, id, nil).Info}
	}

	UNDECRYPTABLE_GRACE = time.Hour
	m.handleUndecryptable(session, failed("BACK"))
	m.handleMessage(session, messageFrom(anaJID, "BACK", &waE2E.Message{Conversation: proto.String("hola")}))
	batches, _ := r.heard(t, externalID(session.Address, ana, ana, "BACK"))
	if len(batches) != 1 || batches[0].Messages[0].Content.Kind != "text" {
		t.Fatalf("a message back in time = %+v", batches)
	}

	UNDECRYPTABLE_GRACE = time.Millisecond
	late := externalID(session.Address, ana, ana, "LATE")
	m.handleUndecryptable(session, failed("LATE"))
	batches, _ = r.heard(t, late)
	placeholder := batches[len(batches)-1].Messages[0].Content
	if placeholder.Kind != "unsupported" || string(placeholder.Data) != `{"type":"undecryptable"}` {
		t.Fatalf("placeholder = %+v", placeholder)
	}
	m.handleMessage(session, messageFrom(anaJID, "LATE", &waE2E.Message{Conversation: proto.String("tarde")}))
	deadline := time.Now().Add(5 * time.Second)
	for {
		batches, bodies := r.seen()
		if len(batches) == 3 {
			if !strings.Contains(bodies[2], `"data":null`) || batches[2].Messages[0].Content.Text != "tarde" {
				t.Fatalf("the late content = %s", bodies[2])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("batches = %+v", batches)
		}
		time.Sleep(5 * time.Millisecond)
	}

	m.handleUndecryptable(session, &events.UndecryptableMessage{Info: failed("HIDDEN").Info, DecryptFailMode: events.DecryptFailHide})
	m.handleUndecryptable(session, &events.UndecryptableMessage{
		Info: failed("ONCE").Info, IsUnavailable: true, UnavailableType: events.UnavailableTypeViewOnce,
	})
	batches, _ = r.heard(t, externalID(session.Address, ana, ana, "ONCE"))
	if string(batches[len(batches)-1].Messages[0].Content.Data) != `{"type":"viewOnce"}` {
		t.Errorf("a view-once medium = %+v", batches[len(batches)-1])
	}
	m.handleUndecryptable(session, &events.UndecryptableMessage{
		Info: failed("DROP").Info, IsUnavailable: true, UnavailableType: events.UnavailableTypeSenderDrop,
	})
	batches, _ = r.heard(t, externalID(session.Address, ana, ana, "DROP"))
	if string(batches[len(batches)-1].Messages[0].Content.Data) != `{"type":"senderDrop"}` {
		t.Errorf("a message kept from linked devices = %+v", batches[len(batches)-1])
	}
	for _, batch := range batches {
		if strings.HasSuffix(batch.Messages[0].ExternalID, ".HIDDEN") {
			t.Error("a failure WhatsApp hides was posted")
		}
	}
}

// An option added to a poll is kept once, so a vote that picks it reads.
func TestAnAddedOptionIsKept(t *testing.T) {
	m, _, _ := readingHarness(t)
	ctx := context.Background()
	if err := m.store.SavePoll(ctx, "wmw.poll", PollData{Question: "?", Options: []string{"a"}}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if added, err := m.store.AddPollOption(ctx, "wmw.poll", "b"); !added || err != nil {
			t.Fatalf("AddPollOption = %v, %v", added, err)
		}
	}
	poll, _ := m.store.GetPoll(ctx, "wmw.poll")
	if !reflect.DeepEqual(poll.Options, []string{"a", "b"}) {
		t.Errorf("options = %v", poll.Options)
	}
	if added, err := m.store.AddPollOption(ctx, "wmw.unknown", "b"); added || err != nil {
		t.Errorf("an option for a poll never seen = %v, %v", added, err)
	}
}
