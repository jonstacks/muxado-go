package muxado

import (
	"bytes"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// take hands over everything buffered, in order, with the chunks holding it,
// and leaves nothing behind. Credit for a small take is due at once; for a
// large one, only when ackTaken is called. None is due after the remote's
// FIN.
func TestInboundBufferTake(t *testing.T) {
	t.Parallel()
	var b inboundBuffer
	b.Init(0x40000)
	var want bytes.Buffer
	for i, n := range []int{100, 5000, 70000, 3} {
		p := bytes.Repeat([]byte{byte(i + 1)}, n)
		want.Write(p)
		if err := b.ReadFrame(bytes.NewReader(p), n); err != nil {
			t.Fatal(err)
		}
	}
	// read a little first, so that the data starts part way into a chunk
	head := make([]byte, 30)
	if n, _, err := b.Read(head); n != 30 || err != nil {
		t.Fatalf("Read = %d, %v", n, err)
	}
	unacked := b.unacked

	chunks, off, n, ack, err := b.take(nil, 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	if n != want.Len()-30 {
		t.Fatalf("took %d bytes, want %d", n, want.Len()-30)
	}
	var got []byte
	for i, c := range chunks {
		if i == 0 {
			c = c[off:]
		}
		got = append(got, c...)
	}
	if !bytes.Equal(got, want.Bytes()[30:]) {
		t.Fatal("took the wrong bytes")
	}
	if ack != 0 {
		t.Fatalf("credit %d due for a large take before it was passed on", ack)
	}
	if len(b.chunks) != 0 || b.size != 0 || b.off != 0 {
		t.Fatalf("buffer not empty after take: %d chunks, %d bytes", len(b.chunks), b.size)
	}
	if got := b.ackTaken(); got != unacked+n {
		t.Fatalf("ackTaken = %d, want %d", got, unacked+n)
	}
	for _, c := range chunks {
		putChunk(c)
	}

	// a small take is credited at once
	if err := b.ReadFrame(bytes.NewReader(make([]byte, 10)), 10); err != nil {
		t.Fatal(err)
	}
	chunks, _, n, ack, err = b.take(chunks[:0], 32<<10)
	if err != nil || n != 10 || ack != 10 {
		t.Fatalf("small take = %d bytes, credit %d, %v; want 10, 10, nil", n, ack, err)
	}
	if got := b.ackTaken(); got != 0 {
		t.Fatalf("ackTaken after a credited take = %d", got)
	}
	for _, c := range chunks {
		putChunk(c)
	}

	// no credit once the remote has finished sending
	if err := b.ReadFrame(bytes.NewReader(make([]byte, 10)), 10); err != nil {
		t.Fatal(err)
	}
	b.SetError(io.EOF)
	chunks, _, n, ack, err = b.take(chunks[:0], 32<<10)
	if err != nil || n != 10 || ack != 0 {
		t.Fatalf("take after FIN = %d bytes, credit %d, %v; want 10, 0, nil", n, ack, err)
	}
	if got := b.ackTaken(); got != 0 {
		t.Fatalf("ackTaken after FIN = %d", got)
	}
	for _, c := range chunks {
		putChunk(c)
	}
	if _, _, _, _, err := b.take(nil, 0); err != io.EOF {
		t.Fatalf("take of a finished, empty buffer = %v, want io.EOF", err)
	}
}

// Stream.WriteTo, which io.Copy uses, delivers every byte in order, whether
// the stream's data is taken a frame at a time or many frames at once.
func TestWriteToCopiesAllData(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		window uint32
		slow   bool // the destination is slow, so that takes are large
	}{
		{"small-window", 4096, false},
		{"large-takes", 256 << 10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, s := tcpTransport()
			client := Client(c, &Config{MaxWindowSize: tc.window})
			server := Server(s, &Config{MaxWindowSize: tc.window})
			defer client.Close()
			defer server.Close()

			payload := make([]byte, 2<<20)
			for i := range payload {
				payload[i] = byte(i * 7)
			}
			go func() {
				str, err := client.OpenStream()
				if err != nil {
					t.Error(err)
					return
				}
				// odd-sized writes, so that frames don't line up with chunks
				for rest := payload; len(rest) > 0; {
					n := min(len(rest), 1000+len(rest)%9000)
					if _, err := str.Write(rest[:n]); err != nil {
						t.Error(err)
						return
					}
					rest = rest[n:]
				}
				_ = str.CloseWrite()
			}()

			str, err := server.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := str.(io.WriterTo); !ok {
				t.Fatal("stream does not implement io.WriterTo")
			}
			got := &recordingWriter{slow: tc.slow}
			done := make(chan error, 1)
			var n int64
			go func() {
				n, err = io.Copy(got, str)
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("copy stalled")
			}
			if n != int64(len(payload)) || !bytes.Equal(got.buf.Bytes(), payload) {
				t.Fatalf("copied %d bytes (returned %d), want %d identical bytes", got.buf.Len(), n, len(payload))
			}
		})
	}
}

// recordingWriter keeps what it is given, taking its time if slow.
type recordingWriter struct {
	buf  bytes.Buffer
	slow bool
}

func (w *recordingWriter) Write(p []byte) (int, error) {
	if w.slow {
		time.Sleep(time.Millisecond)
	}
	return w.buf.Write(p)
}

// gatedWriter holds its first write until the gate is opened, and every
// later one until it is released.
type gatedWriter struct {
	entered chan struct{} // closed when the first write arrives
	gate    chan struct{}
	release chan struct{}
	calls   int
}

func (w *gatedWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls == 1 {
		close(w.entered)
		<-w.gate
	} else {
		<-w.release
	}
	return len(p), nil
}

// A stream copied with WriteTo to a stuck destination holds no more data
// than one read through io.Copy's 32KB buffer would: the window plus 32KB.
// Crediting a whole window before passing it on would let the remote send a
// second window.
func TestWriteToBoundsBufferedData(t *testing.T) {
	t.Parallel()
	const window = 256 << 10
	c, s := tcpTransport()
	client := Client(c, &Config{MaxWindowSize: window})
	server := Server(s, &Config{MaxWindowSize: window})
	defer client.Close()
	defer server.Close()

	var sent atomic.Int64
	blast := make(chan struct{})
	go func() {
		str, err := client.OpenStream()
		if err != nil {
			t.Error(err)
			return
		}
		chunk := make([]byte, 4<<10)
		for i := 0; ; i++ {
			if _, err := str.Write(chunk); err != nil {
				return
			}
			sent.Add(int64(len(chunk)))
			if i == 0 {
				<-blast
			}
		}
	}()
	// wait until flow control stops the sender
	waitStalled := func() int64 {
		last := int64(-1)
		for stable := 0; stable < 5; {
			time.Sleep(50 * time.Millisecond)
			if n := sent.Load(); n == last {
				stable++
			} else {
				last, stable = n, 0
			}
		}
		return last
	}

	str, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	w := &gatedWriter{entered: make(chan struct{}), gate: make(chan struct{}), release: make(chan struct{})}
	defer close(w.release)
	go func() { _, _ = io.Copy(w, str) }()

	// The copy takes the first 4KB and is held writing it, while the remote
	// fills the window behind it. When it is let go, it takes the whole
	// window at once, and is stuck writing that.
	<-w.entered
	close(blast)
	if n := waitStalled(); n != window+4<<10 {
		t.Fatalf("remote sent %d bytes, want the first write and a window: %d", n, window+4<<10)
	}
	close(w.gate)
	n := waitStalled()
	if limit := int64(window + writeToEarlyCredit); n > limit {
		t.Fatalf("remote sent %d bytes to a stuck destination, want at most %d", n, limit)
	}
}

// retainingWriter keeps the slice that it is given, and fails.
type retainingWriter struct {
	kept []byte
	err  error
	n    int
}

func (w *retainingWriter) Write(p []byte) (int, error) {
	w.kept = p
	return w.n, w.err
}

// WriteTo does not give chunks back to the pool after the destination fails
// or writes short, as the destination may not be done with them. Taken data
// is not given back to the stream either: the copy ends.
func TestWriteToDoesNotReuseChunksAfterFailedWrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		w    *retainingWriter
		want error
	}{
		{"error", &retainingWriter{err: errors.New("write failed")}, nil},
		{"short write", &retainingWriter{n: 2}, io.ErrShortWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, s := tcpTransport()
			client := Client(c, nil)
			server := Server(s, nil)
			defer client.Close()
			defer server.Close()

			go func() {
				str, err := client.OpenStream()
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = str.Write([]byte("hello"))
				// so that a WriteTo that wrongly carries on returns
				// rather than waiting for more
				_ = str.CloseWrite()
			}()
			str, err := server.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			n, err := str.(io.WriterTo).WriteTo(tc.w)
			want := tc.want
			if want == nil {
				want = tc.w.err
			}
			if err != want {
				t.Fatalf("WriteTo error = %v, want %v", err, want)
			}
			if n != int64(tc.w.n) {
				t.Fatalf("WriteTo = %d, want %d", n, tc.w.n)
			}
			// "hello" was in a 1KB chunk, which must not be handed out
			// again while the writer may still hold it
			for range 4 {
				got := getChunk(len("hello"))[:1]
				if &got[0] == &tc.w.kept[0] {
					t.Fatal("chunk passed to a failed Write was reused")
				}
			}
		})
	}
}

// WriteTo ends at the stream's read deadline, as Read does, having written
// what arrived before it; a deadline set while it waits wakes it.
func TestWriteToDeadline(t *testing.T) {
	t.Parallel()
	c, s := tcpTransport()
	client := Client(c, nil)
	server := Server(s, nil)
	defer client.Close()
	defer server.Close()

	cstr, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cstr.Write([]byte("before")); err != nil {
		t.Fatal(err)
	}
	str, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	var got bytes.Buffer
	if err := str.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	n, err := str.(io.WriterTo).WriteTo(&got)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("WriteTo = %v, want os.ErrDeadlineExceeded", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("WriteTo returned %v after its deadline", d)
	}
	if n != 6 || got.String() != "before" {
		t.Fatalf("WriteTo wrote %d bytes, %q; want \"before\"", n, got.String())
	}

	// a deadline set in the past while WriteTo waits wakes it
	if err := str.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := str.(io.WriterTo).WriteTo(io.Discard)
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	if err := str.SetReadDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("WriteTo = %v, want os.ErrDeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WriteTo did not wake for its deadline")
	}

	// the stream still works, and credit was announced for what was taken:
	// a full window more goes through
	go func() { _, _ = cstr.Write(make([]byte, 256<<10)) }()
	if err := str.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(str, make([]byte, 256<<10)); err != nil {
		t.Fatal(err)
	}
}

// A WriteTo waiting for data returns when the stream, or its session, is
// closed.
func TestWriteToEndsOnClose(t *testing.T) {
	t.Parallel()
	for _, which := range []string{"stream", "session", "remote-session"} {
		t.Run(which, func(t *testing.T) {
			t.Parallel()
			c, s := tcpTransport()
			client := Client(c, nil)
			server := Server(s, nil)
			defer client.Close()
			defer server.Close()

			cstr, err := client.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := cstr.Write([]byte("hello")); err != nil {
				t.Fatal(err)
			}
			str, err := server.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			var got bytes.Buffer
			type result struct {
				n   int64
				err error
			}
			done := make(chan result, 1)
			go func() {
				n, err := io.Copy(&got, str)
				done <- result{n, err}
			}()
			time.Sleep(50 * time.Millisecond)
			switch which {
			case "stream":
				_ = str.Close()
			case "session":
				_ = server.Close()
			case "remote-session":
				_ = client.Close()
			}
			select {
			case r := <-done:
				if r.n != 5 || got.String() != "hello" {
					t.Fatalf("copied %d bytes, %q; want \"hello\"", r.n, got.String())
				}
				if which != "stream" && r.err == nil {
					t.Fatal("copy from a stream of a dead session ended without an error")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("WriteTo still waiting after close")
			}
		})
	}
}

// io.Copy from a typed stream uses the stream's WriteTo as well.
func TestTypedStreamWriteTo(t *testing.T) {
	t.Parallel()
	c, s := tcpTransport()
	client := NewTypedStreamSession(Client(c, nil))
	server := NewTypedStreamSession(Server(s, nil))
	defer client.Close()
	defer server.Close()

	payload := bytes.Repeat([]byte("typed stream "), 100000)
	go func() {
		str, err := client.OpenTypedStream(7)
		if err != nil {
			t.Error(err)
			return
		}
		_, _ = str.Write(payload)
		_ = str.CloseWrite()
	}()
	str, err := server.AcceptTypedStream()
	if err != nil {
		t.Fatal(err)
	}
	if str.StreamType() != 7 {
		t.Fatalf("stream type %d, want 7", str.StreamType())
	}
	if _, ok := str.(io.WriterTo); !ok {
		t.Fatal("typed stream does not implement io.WriterTo")
	}
	var got bytes.Buffer
	if _, err := io.Copy(&got, str); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), payload) {
		t.Fatalf("copied %d bytes, want %d identical bytes", got.Len(), len(payload))
	}

	// a typed stream over a Stream without WriteTo still copies
	ts := &typedStream{Stream: &readerStream{Stream: str, r: bytes.NewReader(payload)}}
	got.Reset()
	if n, err := ts.WriteTo(&got); err != nil || n != int64(len(payload)) || !bytes.Equal(got.Bytes(), payload) {
		t.Fatalf("WriteTo over a plain Stream = %d, %v", n, err)
	}
}

// readerStream is a Stream whose reads come from r, and which has no
// WriteTo.
type readerStream struct {
	Stream
	r io.Reader
}

func (s *readerStream) Read(p []byte) (int, error) { return s.r.Read(p) }
