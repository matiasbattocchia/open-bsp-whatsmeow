package main

import (
	"bytes"
	"encoding/binary"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

// voiceMime is how a voice note declares itself. WhatsApp takes an audio
// declared as bare audio/ogg and gives it an id, but never delivers it.
const voiceMime = "audio/ogg; codecs=opus"

// asVoiceNote makes an audio message a voice note when its bytes are one: an
// Ogg stream of Opus, what WhatsApp records as a voice note. Other audio goes
// as the file it is. The waveform stays empty: WhatsApp draws a flat one.
func asVoiceNote(m *waE2E.AudioMessage, data []byte) {
	seconds, ok := opusSeconds(data)
	if !ok {
		return
	}
	m.PTT = proto.Bool(true)
	m.Seconds = proto.Uint32(seconds)
	m.Mimetype = proto.String(voiceMime)
}

// opusSeconds reads an Ogg stream whose first logical stream is Opus and
// answers how long it lasts, in whole seconds rounded up. ok is false for any
// other bytes. Opus counts its granules at 48 kHz whatever rate it was made
// from, and the first of them are the decoder's pre-skip, not sound.
func opusSeconds(data []byte) (seconds uint32, ok bool) {
	head, _, ok := oggPage(data)
	if !ok || len(head.body) < 12 || !bytes.HasPrefix(head.body, []byte("OpusHead")) {
		return 0, false
	}
	preSkip := int64(binary.LittleEndian.Uint16(head.body[10:12]))
	var last int64
	for rest := data; ; {
		page, next, ok := oggPage(rest)
		if !ok {
			break
		}
		// -1 marks a page on which no packet ends
		if page.serial == head.serial && page.granule >= 0 {
			last = page.granule
		}
		rest = next
	}
	samples := last - preSkip
	if samples <= 0 {
		return 0, true
	}
	return uint32((samples + 47_999) / 48_000), true
}

type oggPageOf struct {
	granule int64
	serial  uint32
	body    []byte
}

// oggPage reads the whole page data starts with, and answers what follows it;
// ok is false where no whole page starts.
func oggPage(data []byte) (page oggPageOf, rest []byte, ok bool) {
	if len(data) < 27 || string(data[:4]) != "OggS" || data[4] != 0 {
		return page, nil, false
	}
	start := 27 + int(data[26])
	if len(data) < start {
		return page, nil, false
	}
	end := start
	for _, lacing := range data[27:start] {
		end += int(lacing)
	}
	if len(data) < end {
		return page, nil, false
	}
	return oggPageOf{
		granule: int64(binary.LittleEndian.Uint64(data[6:14])),
		serial:  binary.LittleEndian.Uint32(data[14:18]),
		body:    data[start:end],
	}, data[end:], true
}
