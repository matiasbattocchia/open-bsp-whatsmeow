package main

import (
	"encoding/json"
	"slices"
	"strings"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// WhatsApp's Message is one envelope for content, for actions on other messages
// and for the devices' own bookkeeping. These read which of them a message is
// (CONTRACT.md): what wraps it, what kind it is, and whether it says anything.

// futureProof is the wrapper WhatsApp puts a message in to say something about
// it — a spoiler, a status mention, a group's status, an HD copy — around the
// message itself.
var futureProof = (&waE2E.FutureProofMessage{}).ProtoReflect().Descriptor().FullName()

// partsOfAnother are wrappers that hold a piece of another message, never a
// message of their own: an event's cover, a poll option's picture.
var partsOfAnother = map[protoreflect.Name]bool{
	"eventCoverImage":                true,
	"pollCreationOptionImageMessage": true,
}

// emptyKinds are the kinds with no content of their own.
var emptyKinds = map[protoreflect.Name]bool{
	// counts the photos and videos to follow, each its own message
	"albumMessage": true,
	// someone kept a disappearing message
	"keepInChatMessage": true,
	// a group's history shared with the people who join it
	"messageHistoryNotice": true,
	"messageHistoryBundle": true,
	// a piece of another message, arriving on its own
	"eventCoverImage":                true,
	"pollCreationOptionImageMessage": true,
}

// copies are the associations whose message repeats one already posted: the HD
// upload of a photo or a video, the moving half of a motion photo, an event's
// cover.
var copies = map[waE2E.MessageAssociation_AssociationType]bool{
	waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD:   true,
	waE2E.MessageAssociation_HD_VIDEO_DUAL_UPLOAD:   true,
	waE2E.MessageAssociation_HEVC_VIDEO_DUAL_UPLOAD: true,
	waE2E.MessageAssociation_MOTION_PHOTO:           true,
	waE2E.MessageAssociation_EVENT_COVER_IMAGE:      true,
}

// contentFields are the fields msg carries besides its context and a group's
// sender key, which ride beside whatever it says, in field order.
func contentFields(msg *waE2E.Message) []protoreflect.FieldDescriptor {
	var fields []protoreflect.FieldDescriptor
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		switch fd.Name() {
		case "messageContextInfo", "senderKeyDistributionMessage":
		default:
			fields = append(fields, fd)
		}
		return true
	})
	slices.SortFunc(fields, func(a, b protoreflect.FieldDescriptor) int {
		return int(a.Number()) - int(b.Number())
	})
	return fields
}

// unwrap reads the message inside each wrapper that is all msg carries, and
// names the wrappers it took off, outermost first. whatsmeow takes off the
// wrappers it knows (view-once, ephemeral, edited, …); this takes off the rest,
// so a wrapper WhatsApp adds tomorrow still reads as what it wraps.
func unwrap(msg *waE2E.Message) (*waE2E.Message, []string) {
	var wrappers []string
	for msg != nil {
		fields := contentFields(msg)
		if len(fields) != 1 {
			break
		}
		fd := fields[0]
		if fd.Message() == nil || fd.Message().FullName() != futureProof || partsOfAnother[fd.Name()] {
			break
		}
		inner := msg.ProtoReflect().Get(fd).Message().Interface().(*waE2E.FutureProofMessage).GetMessage()
		if inner == nil {
			break
		}
		if inner.MessageContextInfo == nil {
			inner.MessageContextInfo = msg.MessageContextInfo
		}
		wrappers = append(wrappers, string(fd.Name()))
		msg = inner
	}
	return msg, wrappers
}

// kindOf names what msg carries by its field, less the "Message" most of them
// end in: placeholderMessage is a placeholder, richResponseMessage a richResponse.
func kindOf(msg *waE2E.Message) string {
	fields := contentFields(msg)
	if len(fields) == 0 {
		return "other"
	}
	return strings.TrimSuffix(string(fields[0].Name()), "Message")
}

// saysNothing is why msg has no content of its own, empty when it has some: a
// group's sender key alone, a kind with nothing to say, a copy of a message
// already posted, an envelope with nothing in it.
func saysNothing(msg *waE2E.Message) string {
	fields := contentFields(msg)
	if len(fields) == 0 {
		if msg.GetSenderKeyDistributionMessage() != nil {
			return "a group's sender key"
		}
		return "an empty envelope"
	}
	if emptyKinds[fields[0].Name()] {
		return string(fields[0].Name())
	}
	if association := msg.GetMessageContextInfo().GetMessageAssociation().GetAssociationType(); copies[association] {
		return "a copy (" + association.String() + ")"
	}
	return ""
}

// unsupportedPart is a message the bridge cannot read, named by its kind: the
// consumer knows something was said and what sort of thing it was.
func unsupportedPart(kind string) *MessageContent {
	data, _ := json.Marshal(map[string]string{"type": kind})
	return &MessageContent{Version: "1", Type: "data", Kind: "unsupported", Data: data}
}
