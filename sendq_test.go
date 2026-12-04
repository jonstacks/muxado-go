package muxado

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

// recordingTransport records every write made to it. A write waits while the
// transport is held. Nothing ever arrives to be read until it is closed.
type recordingTransport struct {
	mu     sync.Mutex
	writes [][]byte
	held   chan struct{} // non-nil while writes wait
	closed chan struct{}
	once   sync.Once
}

func newRecordingTransport() *recordingTransport {
	return &recordingTransport{closed: make(chan struct{})}
}

func (t *recordingTransport) hold() {
	t.mu.Lock()
	t.held = make(chan struct{})
	t.mu.Unlock()
}

func (t *recordingTransport) release() {
	t.mu.Lock()
	close(t.held)
	t.held = nil
	t.mu.Unlock()
}

func (t *recordingTransport) Write(p []byte) (int, error) {
	t.mu.Lock()
	t.writes = append(t.writes, bytes.Clone(p))
	held := t.held
	t.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-t.closed:
			return 0, io.ErrClosedPipe
		}
	}
	return len(p), nil
}

func (t *recordingTransport) Read(p []byte) (int, error) {
	<-t.closed
	return 0, io.EOF
}

func (t *recordingTransport) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

func (t *recordingTransport) recorded() [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([][]byte(nil), t.writes...)
}

// dataFrames parses the DATA frames in b and returns the payload length of
// each.
func dataFrames(t *testing.T, b []byte) (lengths []int) {
	t.Helper()
	fr := frame.NewFramer(bytes.NewReader(b), io.Discard)
	for {
		f, err := fr.ReadFrame()
		if err == io.EOF {
			return lengths
		}
		if err != nil {
			t.Fatalf("parsing what was written: %v", err)
		}
		d, ok := f.(*frame.Data)
		if !ok {
			t.Fatalf("unexpected %v frame", f.Type())
		}
		n, _ := io.Copy(io.Discard, d.Reader())
		lengths = append(lengths, int(n))
	}
}

// A frame is serialized into the session's buffer and written to the
// transport with a single write, header and payload together.
func TestOneTransportWritePerFrame(t *testing.T) {
	t.Parallel()
	trans := newRecordingTransport()
	sess := Client(trans, nil)
	defer sess.Close()

	str, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := str.Write(make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := str.Write(make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
	}
	writes := trans.recorded()
	if len(writes) != 11 {
		t.Fatalf("11 Writes made %d transport writes, want 11", len(writes))
	}
	if got := dataFrames(t, writes[0]); len(got) != 1 || got[0] != 1000 {
		t.Fatalf("first transport write held DATA frames of %v bytes, want one of 1000", got)
	}
	// the first frame opens the stream
	if flags := writes[0][3] & 0x0F; flags&byte(frame.FlagDataSyn) == 0 {
		t.Fatalf("first frame flags = %#x, want SYN", flags)
	}
}

// Frames queued while the writer is busy go out together, in as few writes
// as the chunks they are held in.
func TestQueuedFramesAreWrittenTogether(t *testing.T) {
	t.Parallel()
	trans := newRecordingTransport()
	sess := Client(trans, nil)
	defer sess.Close()

	first, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	q := &sess.(*session).sq
	waitQueued := func(want uint64) {
		t.Helper()
		for start := time.Now(); ; time.Sleep(time.Millisecond) {
			q.mu.Lock()
			committed := q.committed
			q.mu.Unlock()
			if committed == want {
				return
			}
			if time.Since(start) > 5*time.Second {
				t.Fatalf("%d bytes queued, want %d", committed, want)
			}
		}
	}

	// the first frame goes out on its own, in a write that is held
	trans.hold()
	errc := make(chan error, 9)
	go func() {
		_, err := first.Write([]byte("first"))
		errc <- err
	}()
	waitQueued(8 + 5)
	for len(trans.recorded()) == 0 {
		time.Sleep(time.Millisecond)
	}

	const streams, size = 8, 1000
	var wg sync.WaitGroup
	for i := 0; i < streams; i++ {
		str, err := sess.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := str.Write(make([]byte, size))
			errc <- err
		}()
	}

	// the rest queue up behind it
	waitQueued(8 + 5 + streams*(8+size))
	trans.release()
	wg.Wait()
	for i := 0; i < streams+1; i++ {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}

	writes := trans.recorded()
	if got := dataFrames(t, writes[0]); len(got) != 1 || got[0] != 5 {
		t.Fatalf("held write had frames of %v bytes, want one of 5", got)
	}
	var all []byte
	for _, w := range writes[1:] {
		all = append(all, w...)
	}
	if got := dataFrames(t, all); len(got) != streams {
		t.Fatalf("got %d frames after the held write, want %d", len(got), streams)
	}
	// Each new chunk is at least twice the size of the one before, from
	// the smallest size class that holds the first frame: 1 KB, 4 KB and
	// 16 KB hold 8 KB.
	if len(writes) > 4 {
		t.Fatalf("%d frames queued behind one write took %d more writes, want at most 3", streams, len(writes)-1)
	}
}

// shortWriter accepts all but the last byte of every write, without an error.
type shortWriter struct{ recordingTransport }

func (t *shortWriter) Write(p []byte) (int, error) {
	return len(p) - 1, nil
}

// A frame may span the chunks that the session writes, so a short write
// cannot be resumed: it ends the session.
func TestShortTransportWriteKillsSession(t *testing.T) {
	t.Parallel()
	trans := &shortWriter{*newRecordingTransport()}
	sess := Client(trans, nil)
	defer sess.Close()

	str, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := str.Write([]byte("hello")); err == nil {
		t.Fatal("Write succeeded on a transport that wrote short")
	}
	done := make(chan error, 1)
	go func() {
		err, _, _ := sess.Wait()
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("session died with %v, want %v", err, io.ErrShortWrite)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("session still alive after a short write")
	}
}

// readOnlyTransport delivers what is written to the pipe, and never
// completes a write.
type readOnlyTransport struct {
	r      *io.PipeReader
	closed chan struct{}
	once   sync.Once
}

func (t *readOnlyTransport) Read(p []byte) (int, error) { return t.r.Read(p) }

func (t *readOnlyTransport) Write(p []byte) (int, error) {
	<-t.closed
	return 0, io.ErrClosedPipe
}

func (t *readOnlyTransport) Close() error {
	t.once.Do(func() {
		close(t.closed)
		_ = t.r.Close()
	})
	return nil
}

// A peer that makes the session send control frames, here a RST for every
// DATA frame on a stream that does not exist, and never reads them, cannot
// stall the session's reader or make it queue without limit: the session
// gives up on it.
func TestControlBacklogIsBounded(t *testing.T) {
	t.Parallel()
	r, w := io.Pipe()
	trans := &readOnlyTransport{r: r, closed: make(chan struct{})}
	sess := Server(trans, nil)
	defer sess.Close()

	go func() {
		fr := frame.NewFramer(nil, w)
		var d frame.Data
		_ = d.Pack(3, []byte{0}, false, false)
		// each RST is 12 bytes: this is twice what it takes
		for i := 0; i < 2*maxControlBacklog/12; i++ {
			if err := fr.WriteFrame(&d); err != nil {
				return
			}
		}
	}()

	done := make(chan error, 1)
	go func() {
		err, _, _ := sess.Wait()
		done <- err
	}()
	select {
	case err := <-done:
		if code, _ := GetError(err); code != EnhanceYourCalm {
			t.Fatalf("session died with %v, want EnhanceYourCalm", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("session still alive with its control frames piling up")
	}
	q := &sess.(*session).sq
	q.mu.Lock()
	queued := q.queued
	q.mu.Unlock()
	if queued > maxControlBacklog+64 {
		t.Fatalf("%d bytes queued, more than the bound", queued)
	}
}

// Over TCP the writer hands everything it has to one writev. What arrives
// must be what was written, on every stream.
func TestTCPStreamsArriveIntact(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- c
	}()
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	s, ok := <-accepted
	if !ok {
		t.Fatal("accept failed")
	}
	client, server := Client(c, nil), Server(s, nil)
	defer client.Close()
	defer server.Close()

	const streams, size = 8, 1 << 20
	payloads := make([][]byte, streams)
	for i := range payloads {
		payloads[i] = make([]byte, size)
		_, _ = rand.Read(payloads[i][4:])
		binary.BigEndian.PutUint32(payloads[i], uint32(i))
	}

	results := make(chan error, streams)
	go func() {
		for i := 0; i < streams; i++ {
			str, err := server.AcceptStream()
			if err != nil {
				results <- err
				return
			}
			go func() {
				got, err := io.ReadAll(str)
				if err == nil && len(got) >= 4 {
					if i := binary.BigEndian.Uint32(got); int(i) >= streams || !bytes.Equal(got, payloads[i]) {
						err = errors.New("stream data corrupted")
					}
				} else if err == nil {
					err = errors.New("short stream")
				}
				results <- err
			}()
		}
	}()

	for i := 0; i < streams; i++ {
		str, err := client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			// odd-sized writes, so frames do not line up with chunks
			p := payloads[i]
			for len(p) > 0 {
				n := min(len(p), 12345)
				if _, err := str.Write(p[:n]); err != nil {
					results <- err
					return
				}
				p = p[n:]
			}
			_ = str.CloseWrite()
		}()
	}
	for i := 0; i < streams; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("timed out")
		}
	}
}
