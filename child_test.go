package main

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A unix: address is a socket its user alone may open; a file left by an
// earlier run gives way, and a live bridge on the path is refused.
func TestListenUnix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.sock")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	ln, err := listen("unix:" + path)
	if err != nil {
		t.Fatalf("over a stale file: %v", err)
	}
	defer ln.Close()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSocket == 0 || fi.Mode().Perm() != 0o600 {
		t.Errorf("mode = %v, want a socket at 0600", fi.Mode())
	}

	go func() {
		if c, err := ln.Accept(); err == nil {
			c.Close()
		}
	}()
	if _, err := listen("unix:" + path); err == nil || !strings.Contains(err.Error(), "already answers") {
		t.Errorf("a second listener over a live one: %v, want a refusal", err)
	}
}

// Any other address is TCP, as before.
func TestListenTCP(t *testing.T) {
	ln, err := listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if _, ok := ln.Addr().(*net.TCPAddr); !ok {
		t.Errorf("addr = %T, want TCP", ln.Addr())
	}
}

// The bridge ends once the parent's end of stdin closes, and not before.
func TestExitWithStdin(t *testing.T) {
	r, w := io.Pipe()
	ended := make(chan struct{})
	go exitWithStdin(r, func() { close(ended) })

	w.Write([]byte("anything the parent says is read and dropped\n"))
	select {
	case <-ended:
		t.Fatal("ended while the parent still holds the pipe")
	case <-time.After(50 * time.Millisecond):
	}

	w.Close()
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("still running after the pipe closed")
	}
}
