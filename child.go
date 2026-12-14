package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"strings"
)

// The bridge as another program's child: a socket only its own user opens,
// an end that comes with its parent's, and plain lines into a pipe.

// listen opens the address the server answers on. `unix:<path>` is a Unix
// socket that the bridge's own user alone may open; anything else is TCP. A
// socket file nobody answers on is what an earlier run left, and goes; one a
// live bridge answers on is refused, since two bridges on one store would
// each hold every session.
func listen(addr string) (net.Listener, error) {
	path, ok := strings.CutPrefix(addr, "unix:")
	if !ok {
		return net.Listen("tcp", addr)
	}
	if c, err := net.Dial("unix", path); err == nil {
		c.Close()
		return nil, fmt.Errorf("a bridge already answers on %s", path)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return nil, err
	}
	return ln, nil
}

// exitWithStdin reads stdin to its end, then calls exit. A parent that holds
// the other end of the pipe ends the bridge by ending, however it ends: the
// kernel closes the pipe for a killed process too.
func exitWithStdin(stdin io.Reader, exit func()) {
	io.Copy(io.Discard, stdin)
	exit()
}

// colored says whether the log paints its levels: on a terminal, unless
// NO_COLOR is set (no-color.org). A file or a parent's pipe gets plain bytes.
func colored() bool {
	if os.Getenv("NO_COLOR") != "" {
		return false
	}
	fi, err := os.Stdout.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
