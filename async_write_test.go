package muxado

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

// forEachWriteMode runs f as a subtest for each meaning of Write that a
// session can be configured with: returning once the bytes are written to
// the transport (the default), and returning once they are queued
// (Config.AsyncWrite); each with a writer goroutine that runs for the life
// of the session (the default) and one that runs only while there is
// something to write (Config.OnDemandWriter). config makes a Config for the
// mode with the given window size, or the default size if it is 0.
func forEachWriteMode(t *testing.T, f func(t *testing.T, config func(window uint32) *Config)) {
	t.Helper()
	for _, mode := range []struct {
		name     string
		async    bool
		onDemand bool
	}{
		{"sync", false, false},
		{"async", true, false},
		{"sync+ondemand", false, true},
		{"async+ondemand", true, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			f(t, func(window uint32) *Config {
				return &Config{MaxWindowSize: window, AsyncWrite: mode.async, OnDemandWriter: mode.onDemand}
			})
		})
	}
}

func withFramer(c *Config, f func(io.Reader, io.Writer) frame.Framer) *Config {
	c.NewFramer = f
	return c
}

// holdConn is a net.Conn whose writes wait until it is let go, and then go
// through.
type holdConn struct {
	net.Conn
	held chan struct{}
}

func (c *holdConn) Write(p []byte) (int, error) {
	<-c.held
	return c.Conn.Write(p)
}

// With AsyncWrite, a Write returns once it is queued: a small Write to a
// transport that takes nothing succeeds, until the send buffer is full. A
// Write that then waits for room times out at its deadline, and reports what
// it queued: that is sent, and the rest of the buffer was not taken.
func TestAsyncWriteToStalledTransport(t *testing.T) {
	t.Parallel()
	trans, _ := newGateTransport() // holds every write until opened
	sess := Client(trans, &Config{AsyncWrite: true})
	defer sess.Close()
	q := &sess.(*session).sq

	str := openStream(t, sess)
	_ = str.SetWriteDeadline(time.Now().Add(5 * time.Second))
	start := time.Now()
	if n, err := str.Write([]byte("hello")); n != 5 || err != nil {
		t.Fatalf("small Write to a stalled transport = %d, %v; want 5, nil", n, err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("small Write took %v: it waited for the transport", d)
	}
	// the writer takes it and is stuck writing it
	waitFor(t, func() bool { return trans.nwrites() == 1 })

	payload := randomPayload(200 << 10) // under one window
	dl := time.Now().Add(50 * time.Millisecond)
	_ = str.SetWriteDeadline(dl)
	n, err := str.Write(payload)
	if code, _ := GetError(err); code != WriteTimeout {
		t.Fatalf("Write past the send buffer = %d, %v; want a write timeout", n, err)
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write past the send buffer = %v; want os.ErrDeadlineExceeded", err)
	}
	if time.Now().Before(dl) {
		t.Fatal("Write timed out before its deadline")
	}
	if n < sendBufferSize-maxDataFrame || n > sendBufferSize+maxDataFrame {
		t.Fatalf("Write queued %d bytes before timing out; want about the send buffer, %d", n, sendBufferSize)
	}
	q.mu.Lock()
	queued := q.queued
	q.mu.Unlock()
	if want := n + frameHeaderSize*((n+maxDataFrame-1)/maxDataFrame); queued != want {
		t.Fatalf("send queue holds %d bytes; want the %d that Write reported, with frame headers (%d)", queued, n, want)
	}

	// The transport comes back: the rest is sent once.
	trans.openGate()
	_ = str.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if m, err := str.Write(payload[n:]); err != nil || m != len(payload)-n {
		t.Fatalf("Write of the rest = %d, %v", m, err)
	}
	if err := str.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	want := 5 + len(payload)
	waitForQueue(t, sess, func(q *sendQueue) bool { return q.flushed == q.committed })
	got := 0
	for _, f := range trans.sentData(t) {
		if f.id == str.Id() {
			got += f.len
		}
	}
	if got != want {
		t.Fatalf("stream sent %d bytes, want %d", got, want)
	}
}

// With AsyncWrite, Session.Close writes what has been queued, and the FINs
// of closed streams, before it closes the transport, if the remote takes
// them within the time that it allows for its GOAWAY.
func TestSessionCloseFlushesAsyncWrites(t *testing.T) {
	t.Parallel()
	c, s := net.Pipe()
	hc := &holdConn{Conn: c, held: make(chan struct{})}
	client := Client(hc, &Config{AsyncWrite: true})
	server := Server(s, nil)
	defer server.Close()
	q := &client.(*session).sq

	payload := randomPayload(48 << 10) // fits the send buffer and the window
	str := openStream(t, client)
	if n, err := str.Write(payload); n != len(payload) || err != nil {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if err := str.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	unflushed := q.committed - q.flushed
	q.mu.Unlock()
	if unflushed < uint64(len(payload)) {
		t.Fatalf("%d bytes waiting to be written; want the whole Write, %d", unflushed, len(payload))
	}

	closed := make(chan struct{})
	go func() { _ = client.Close(); close(closed) }()
	time.Sleep(20 * time.Millisecond)
	close(hc.held) // the transport takes writes again, within the grace period

	sstr, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = sstr.SetReadDeadline(time.Now().Add(5 * time.Second))
	// The read ends with io.EOF for the FIN, or with the server's session
	// closing if that happens first: either way, after every byte.
	got, err := io.ReadAll(sstr)
	if !bytes.Equal(got, payload) {
		t.Fatalf("server got %d bytes (%v), client wrote %d", len(got), err, len(payload))
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
	_, remoteErr, _ := server.Wait()
	if code, _ := GetError(remoteErr); code != NoError {
		t.Fatalf("server saw the client go away with %v, want NoError", remoteErr)
	}
}

// With AsyncWrite, Session.Close waits only so long for queued bytes to be
// written to a transport that takes nothing, and then closes it: what was
// queued is lost, and Close does not hang.
func TestSessionCloseDoesNotWaitLongForStalledTransport(t *testing.T) {
	t.Parallel()
	trans := newStuckTransport()
	sess := Client(trans, &Config{AsyncWrite: true})

	str := openStream(t, sess)
	if _, err := str.Write(make([]byte, 16<<10)); err != nil {
		t.Fatalf("Write to a stalled transport: %v", err)
	}
	start := time.Now()
	closed := make(chan struct{})
	go func() { _ = sess.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung on a stalled transport")
	}
	// the GOAWAY grace is 250ms; leave room for a slow machine
	if d := time.Since(start); d < 200*time.Millisecond {
		t.Fatalf("Close returned after %v; want it to give queued bytes the GOAWAY grace", d)
	}
	if _, err := str.Write([]byte("x")); err == nil {
		t.Fatal("Write succeeded after the session closed")
	}
}
