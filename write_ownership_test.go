package muxado

import (
	"bytes"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

func randomPayload(n int) []byte {
	p := make([]byte, n)
	rand.New(rand.NewSource(42)).Read(p)
	return p
}

// A Write that times out reports the n bytes that it queued, and those are
// sent. Retrying with p[n:], as any io.Writer caller may, delivers the
// payload exactly once.
func TestRetryAfterWriteTimeoutDoesNotDuplicate(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		c, s := net.Pipe() // unbuffered: nothing is written until the far end reads
		client := Client(c, config(0))
		defer client.Close()

		str, err := client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		payload := randomPayload(200 << 10) // under one window, so flow control is not what blocks
		_ = str.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
		n, err := str.Write(payload)
		if code, _ := GetError(err); code != WriteTimeout {
			t.Fatalf("Write with nobody reading the transport = %d, %v; want a write timeout", n, err)
		}

		// the far end comes to life; send the rest
		server := Server(s, nil)
		defer server.Close()
		_ = str.SetWriteDeadline(time.Time{})
		go func() {
			if _, err := str.Write(payload[n:]); err != nil {
				t.Errorf("retry: %v", err)
			}
			_ = str.CloseWrite()
		}()

		sstr, err := server.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		_ = sstr.SetReadDeadline(time.Now().Add(10 * time.Second))
		got, err := io.ReadAll(sstr)
		if err != nil {
			t.Fatalf("read: %v (after %d bytes)", err, len(got))
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("receiver got %d bytes, sender wrote %d (%d of them before the timeout): data duplicated or lost",
				len(got), len(payload), n)
		}
	})
}

// Once Write has returned, for whatever reason, the buffer belongs to the
// caller again: the session must not read it any more (run with -race), and
// the bytes that Write reported as written arrive as they were when Write
// was called.
func TestCallerOwnsBufferAfterWriteReturns(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		c, s := net.Pipe()
		client := Client(c, config(0))
		defer client.Close()

		str, err := client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		original := randomPayload(200 << 10)
		buf := bytes.Clone(original)
		_ = str.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
		n, err := str.Write(buf)
		if code, _ := GetError(err); code != WriteTimeout {
			t.Fatalf("Write = %d, %v; want a write timeout", n, err)
		}

		// the far end starts reading while the caller reuses its buffer
		server := Server(s, nil)
		defer server.Close()
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 200; round++ {
				for i := range buf {
					buf[i] = 0xEE
				}
				time.Sleep(100 * time.Microsecond)
			}
		}()

		sstr, err := server.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 0, len(original))
		tmp := make([]byte, 32<<10)
		_ = sstr.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		for {
			m, err := sstr.Read(tmp)
			got = append(got, tmp[:m]...)
			if err != nil {
				break
			}
		}
		wg.Wait()
		if len(got) != n {
			t.Errorf("Write reported %d bytes written, receiver got %d", n, len(got))
		}
		if k := min(len(got), len(original)); !bytes.Equal(got[:k], original[:k]) {
			t.Errorf("receiver got bytes that the caller wrote into its buffer after Write returned")
		}
	})
}

// A Write that gives up before it has queued anything spends nothing: not
// send window, and not the SYN flag that the stream's first frame carries.
func TestFailedWriteSpendsNoWindowOrSyn(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		const window = 4096
		trans := newRecordingTransport() // the remote never grants more window
		sess := Client(trans, config(window))
		defer sess.Close()

		// Hold the transport, and fill the send queue. The writer takes what is
		// queued when it first wakes, up to a little over sendBufferSize, and
		// then waits on the transport: queue enough that the rest fills it.
		trans.hold()
		var wg sync.WaitGroup
		for i := 0; i < 3*sendBufferSize/window; i++ {
			str, err := sess.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := str.Write(make([]byte, window)); err != nil {
					t.Errorf("filling the queue: %v", err)
				}
			}()
		}
		q := &sess.(*session).sq
		for start := time.Now(); ; time.Sleep(time.Millisecond) {
			// Once the writer is waiting on the transport, nothing takes from
			// the queue, so a full queue stays full. Before then, the writer
			// could take it all just after it was seen full.
			writing := len(trans.recorded()) > 0
			q.mu.Lock()
			full := writing && q.queued >= sendBufferSize
			q.mu.Unlock()
			if full {
				break
			}
			if time.Since(start) > 5*time.Second {
				t.Fatal("send queue never filled")
			}
		}

		// this Write has to wait for room, and gives up
		str, err := sess.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		_ = str.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
		if n, err := str.Write(make([]byte, window)); n != 0 {
			t.Fatalf("Write waiting for room = %d, %v; want nothing written", n, err)
		} else if code, _ := GetError(err); code != WriteTimeout {
			t.Fatalf("Write waiting for room = %v; want a write timeout", err)
		}

		trans.release()
		wg.Wait()

		// The whole window is still there: without a WNDINC, the stream can
		// only send this if the failed Write took none of it.
		_ = str.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, err := str.Write(bytes.Repeat([]byte{0xAB}, window)); err != nil {
			t.Fatalf("Write of a whole window after a failed Write: %v", err)
		}

		// and its first frame opens the stream. (With AsyncWrite, Write
		// returned before it was written.)
		waitForQueue(t, sess, func(q *sendQueue) bool { return q.flushed == q.committed })
		var all []byte
		for _, w := range trans.recorded() {
			all = append(all, w...)
		}
		fr := frame.NewFramer(bytes.NewReader(all), io.Discard)
		for {
			f, err := fr.ReadFrame()
			if err != nil {
				t.Fatalf("no frame for stream %d: %v", str.Id(), err)
			}
			d := f.(*frame.Data)
			if _, err := io.Copy(io.Discard, d.Reader()); err != nil {
				t.Fatal(err)
			}
			if uint32(d.StreamId()) == str.Id() {
				if !d.Syn() {
					t.Fatal("the first frame that the stream sent has no SYN")
				}
				return
			}
		}
	})
}

// Close does not wait behind a Write that is blocked on a transport that
// does not take what it is given, and makes that Write return. (With
// AsyncWrite, a small Write is not blocked: it has returned once queued.)
func TestCloseUnblocksWriteOnStuckTransport(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		for _, tc := range []struct {
			name string
			size int
		}{
			{"waiting to be written", 5},
			{"waiting for room", 200 << 10},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				trans := newStuckTransport()
				cfg := config(0)
				sess := Client(trans, cfg)
				defer sess.Close()

				str, err := sess.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				wrote := make(chan error, 1)
				go func() {
					_, err := str.Write(make([]byte, tc.size))
					wrote <- err
				}()
				time.Sleep(50 * time.Millisecond)

				closed := make(chan struct{})
				go func() { _ = str.Close(); close(closed) }()
				select {
				case <-closed:
				case <-time.After(2 * time.Second):
					t.Fatal("Close blocked behind a Write on a stuck transport")
				}
				select {
				case err := <-wrote:
					if cfg.AsyncWrite && tc.size < sendBufferSize {
						// it did not wait: it returned once queued
						if err != nil {
							t.Fatalf("Write that fits the send buffer returned %v, want nil", err)
						}
					} else if code, _ := GetError(err); code != StreamClosed {
						t.Fatalf("blocked Write returned %v after Close, want a stream closed error", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Write still blocked after Close")
				}
			})
		}
	})
}

// A RST is sent from the reader goroutine. It must not wait for a Write on
// the same stream that is blocked on the transport: that would stop the
// session reading anything at all.
func TestResetDoesNotWaitForBlockedWrite(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		c, s := net.Pipe()
		sess := Server(s, config(0))
		defer sess.Close()

		// the remote is a raw framer, so that it can overrun its window. It
		// does not read anything until reading is closed.
		fr := frame.NewFramer(c, c)
		reading := make(chan struct{})
		rst := make(chan ErrorCode, 1)
		go func() {
			<-reading
			for {
				f, err := fr.ReadFrame()
				if err != nil {
					return
				}
				switch f := f.(type) {
				case *frame.Data:
					_, _ = io.Copy(io.Discard, f.Reader())
				case *frame.Rst:
					if f.StreamId() == 1 {
						rst <- ErrorCode(f.ErrorCode())
					}
				}
			}
		}()
		send := func(id frame.StreamId, n int, syn bool) {
			var d frame.Data
			if err := d.Pack(id, make([]byte, n), false, syn); err != nil {
				t.Error(err)
				return
			}
			if err := fr.WriteFrame(&d); err != nil {
				t.Error(err)
			}
		}

		send(1, 10, true)
		str, err := sess.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		wrote := make(chan error, 1)
		go func() {
			_, err := str.Write(make([]byte, 200<<10)) // nobody reads the transport: blocks
			wrote <- err
		}()
		time.Sleep(50 * time.Millisecond)

		// more than the stream's receive window, then a new stream
		go func() {
			send(1, 300<<10, false)
			send(3, 10, true)
		}()
		accepted := make(chan error, 1)
		go func() {
			_, err := sess.AcceptStream()
			accepted <- err
		}()
		select {
		case err := <-accepted:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the session stopped reading: its reader is waiting for the blocked Write")
		}

		// the remote reads: everything queued is written, and then the RST
		close(reading)
		select {
		case code := <-rst:
			if code != FlowControlError {
				t.Fatalf("got RST %v, want FlowControlError", code)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no RST")
		}
		select {
		case <-wrote:
		case <-time.After(2 * time.Second):
			t.Fatal("Write still blocked after the transport was read")
		}
	})
}
