package main

import (
	"encoding/binary"
	"os"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

// oggOf lays body out as one Ogg page of the stream serial.
func oggOf(serial uint32, granule int64, body []byte) []byte {
	var lacing []byte
	n := len(body)
	for ; n >= 255; n -= 255 {
		lacing = append(lacing, 255)
	}
	lacing = append(lacing, byte(n))
	h := make([]byte, 27)
	copy(h, "OggS")
	binary.LittleEndian.PutUint64(h[6:], uint64(granule))
	binary.LittleEndian.PutUint32(h[14:], serial)
	h[26] = byte(len(lacing))
	return append(append(h, lacing...), body...)
}

func opusHead(preSkip uint16) []byte {
	b := []byte("OpusHead\x01\x01\x00\x00\x80\xbb\x00\x00\x00\x00\x00")
	binary.LittleEndian.PutUint16(b[10:], preSkip)
	return b
}

func joined(pages ...[]byte) []byte {
	var out []byte
	for _, p := range pages {
		out = append(out, p...)
	}
	return out
}

// testdata/voice.ogg is 2.5 s of tone, as ffmpeg's libopus writes it.
func TestAnOggOpusGoesOutAsAVoiceNote(t *testing.T) {
	data, err := os.ReadFile("testdata/voice.ogg")
	if err != nil {
		t.Fatal(err)
	}
	m := &waE2E.AudioMessage{Mimetype: proto.String("audio/ogg")}
	asVoiceNote(m, data)
	if !m.GetPTT() || m.GetSeconds() != 3 || m.GetMimetype() != voiceMime {
		t.Errorf("got ptt %v, %d s, %q", m.GetPTT(), m.GetSeconds(), m.GetMimetype())
	}
}

func TestOtherAudioGoesAsTheFileItIs(t *testing.T) {
	for name, data := range map[string][]byte{
		"vorbis": oggOf(1, 0, []byte("\x01vorbis\x00\x00\x00\x00\x01\x44\xac\x00\x00")),
		"mp3":    []byte("ID3\x04\x00\x00\x00\x00\x00\x00\xff\xfb\x90\x00"),
		"short":  []byte("OggS"),
	} {
		m := &waE2E.AudioMessage{Mimetype: proto.String("audio/mpeg")}
		asVoiceNote(m, data)
		if m.PTT != nil || m.Seconds != nil || m.GetMimetype() != "audio/mpeg" {
			t.Errorf("%s: got ptt %v, %d s, %q", name, m.GetPTT(), m.GetSeconds(), m.GetMimetype())
		}
	}
}

// The length is the stream's last granule less its pre-skip: a page on which no
// packet ends, another stream's page and a page cut short say nothing of it.
func TestOpusSecondsCountsTheVoicesOwnPages(t *testing.T) {
	const preSkip = 312
	data := joined(
		oggOf(7, 0, opusHead(preSkip)),
		oggOf(7, 0, []byte("OpusTags")),
		oggOf(7, preSkip+48_000, make([]byte, 300)),
		oggOf(9, 10*48_000, []byte("another stream")),
		oggOf(7, preSkip+2*48_000+1, make([]byte, 40)),
		oggOf(7, -1, make([]byte, 255)),
		oggOf(7, 20*48_000, make([]byte, 80))[:60],
	)
	if s, ok := opusSeconds(data); !ok || s != 3 {
		t.Errorf("got %d s, ok %v; want 3 (2 s and one sample, rounded up)", s, ok)
	}
	if s, ok := opusSeconds(joined(oggOf(7, 0, opusHead(preSkip)), oggOf(7, 0, nil))); !ok || s != 0 {
		t.Errorf("a voice with no sound: got %d s, ok %v", s, ok)
	}
}
