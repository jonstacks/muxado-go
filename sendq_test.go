package muxado

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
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

// waitForQueue polls the session's send queue until cond, which is called
// with the queue locked, holds.
func waitForQueue(t *testing.T, sess Session, cond func(q *sendQueue) bool) {
	t.Helper()
	q := &sess.(*session).sq
	deadline := time.Now().Add(5 * time.Second)
	for {
		q.mu.Lock()
		ok := cond(q)
		q.mu.Unlock()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting on the send queue")
		}
		time.Sleep(time.Millisecond)
	}
}

// writeSignalTransport closes writing when it is first written to.
type writeSignalTransport struct {
	*readOnlyTransport
	writing chan struct{}
	once    sync.Once
}

func (t *writeSignalTransport) Write(p []byte) (int, error) {
	t.once.Do(func() { close(t.writing) })
	return t.readOnlyTransport.Write(p)
}

// countWaiter returns how many times ch is in ws.
func countWaiter(ws []chan struct{}, ch chan struct{}) (n int) {
	for _, c := range ws {
		if c == ch {
			n++
		}
	}
	return n
}

// sendWndIncs sends n WNDINC frames of 1 for id, each of which wakes a Write
// waiting on that stream.
func sendWndIncs(t *testing.T, w io.Writer, id uint32, n int) {
	t.Helper()
	fr := frame.NewFramer(nil, w)
	var f frame.WndInc
	if err := f.Pack(frame.StreamId(id), 1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := fr.WriteFrame(&f); err != nil {
			t.Fatal(err)
		}
	}
}

// A Write waiting for its bytes to be written is woken by every WNDINC for
// its stream. A peer that sends them, and never reads, must not grow the
// list of waiters to be signalled when the writer next finishes a write.
func TestFlushWaitersDoNotGrowOnWakeups(t *testing.T) {
	t.Parallel()
	r, w := io.Pipe()
	trans := &readOnlyTransport{r: r, closed: make(chan struct{})}
	sess := Client(trans, nil)
	defer sess.Close()
	str, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = str.Write([]byte("hello")) }()
	waitForQueue(t, sess, func(q *sendQueue) bool { return len(q.flushWaiters) > 0 })

	sendWndIncs(t, w, str.Id(), 20000)

	q := &sess.(*session).sq
	q.mu.Lock()
	n := len(q.flushWaiters)
	q.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d flush waiters for one waiting Write", n)
	}
}

// The same for a Write waiting for a turn to queue a frame: it is listed
// once however often it is woken.
func TestTurnsDoNotGrowOnWakeups(t *testing.T) {
	t.Parallel()
	r, w := io.Pipe()
	trans := &readOnlyTransport{r: r, closed: make(chan struct{})}
	writing := &writeSignalTransport{readOnlyTransport: trans, writing: make(chan struct{})}
	sess := Client(writing, nil)
	defer sess.Close()
	a, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	b, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	// a fills the send queue. Once the writer is stuck in its first
	// transport write, nothing takes from the queue, so a full queue stays
	// full. The writer took a little over sendBufferSize at most, so a
	// queues enough that the rest still fills it. b then waits for a turn.
	go func() { _, _ = a.Write(make([]byte, 3*sendBufferSize)) }()
	<-writing.writing
	waitForQueue(t, sess, func(q *sendQueue) bool { return q.queued >= sendBufferSize })
	bst := b.(*stream)
	go func() { _, _ = b.Write([]byte("x")) }()
	waitForQueue(t, sess, func(q *sendQueue) bool { return countTurns(q, bst) > 0 })

	sendWndIncs(t, w, b.Id(), 20000)

	q := &sess.(*session).sq
	q.mu.Lock()
	n := countTurns(q, bst)
	q.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d turns waited for by one Write", n)
	}
}

// countTurns returns how many times st is in q's turns. q.mu must be held.
func countTurns(q *sendQueue, st *stream) (n int) {
	for _, s := range q.turns {
		if s == st {
			n++
		}
	}
	return n
}

// Signalling a waiter list empties it, and does not keep a large array
// that a burst of waiters left behind.
func TestSignalDropsLargeWaiterList(t *testing.T) {
	t.Parallel()
	var gen uint64 = 1
	ws := make([]chan struct{}, 0, 4*maxRetainedWaiters)
	for i := 0; i < cap(ws); i++ {
		ws = append(ws, make(chan struct{}, 1))
	}
	chs := append([]chan struct{}(nil), ws...)
	ws = signal(ws, &gen)
	if ws != nil {
		t.Fatalf("kept a list with capacity %d", cap(ws))
	}
	if gen != 2 {
		t.Fatalf("generation %d after a signal, want 2", gen)
	}
	for i, ch := range chs {
		select {
		case <-ch:
		default:
			t.Fatalf("waiter %d was not signalled", i)
		}
	}
}

// A peer that opens streams, which the application accepts and closes, and
// never reads, makes the session queue a FIN for every stream. Those count
// toward the same bound as RST and GOAWAY frames.
func TestFinBacklogIsBounded(t *testing.T) {
	t.Parallel()
	r, w := io.Pipe()
	trans := &readOnlyTransport{r: r, closed: make(chan struct{})}
	sess := Server(trans, nil)
	defer sess.Close()
	go func() {
		for {
			st, err := sess.AcceptStream()
			if err != nil {
				return
			}
			_ = st.Close()
		}
	}()

	go func() {
		fr := frame.NewFramer(nil, w)
		var d frame.Data
		// each FIN is 8 bytes: this is twice what it takes
		for i := 0; i < 2*maxControlBacklog/frameHeaderSize; i++ {
			_ = d.Pack(frame.StreamId(2*i+1), nil, false, true)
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
		t.Fatal("session still alive with its FINs piling up")
	}
	q := &sess.(*session).sq
	q.mu.Lock()
	queued := q.queued
	q.mu.Unlock()
	if queued > maxControlBacklog+64 {
		t.Fatalf("%d bytes queued, more than the bound", queued)
	}
}

// Closing many streams, on a transport that keeps up, never comes near the
// bound.
func TestManyShortStreamsDoNotTripControlBacklog(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	client := Client(a, nil)
	server := Server(b, nil)
	defer client.Close()
	defer server.Close()
	go func() {
		for {
			st, err := server.AcceptStream()
			if err != nil {
				return
			}
			go func() {
				_, _ = io.Copy(io.Discard, st)
				_ = st.Close()
			}()
		}
	}()
	// more FINs than the bound would hold if they were all queued at once
	n := maxControlBacklog/frameHeaderSize + 1024
	for i := 0; i < n; i++ {
		st, err := client.OpenStream()
		if err != nil {
			t.Fatalf("stream %d: %v", i, err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("stream %d: %v", i, err)
		}
	}
	// the session is still usable
	st, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
}

// frameTypes parses the frames in b and returns the type of each.
func frameTypes(t *testing.T, b []byte) (types []frame.Type) {
	t.Helper()
	fr := frame.NewFramer(bytes.NewReader(b), io.Discard)
	for {
		f, err := fr.ReadFrame()
		if err == io.EOF {
			return types
		}
		if err != nil {
			t.Fatalf("parsing what was written: %v", err)
		}
		types = append(types, f.Type())
	}
}

// A GoAway that times out leaves its GOAWAY queued, to be sent. Calling
// GoAway again while it is still queued waits for it rather than sending a
// second one.
func TestGoAwayRetryAfterTimeoutSendsOneFrame(t *testing.T) {
	t.Parallel()
	trans := newRecordingTransport()
	sess := Client(trans, nil).(*session)
	defer sess.Close()

	trans.hold()
	for i := 0; i < 2; i++ {
		err := sess.GoAway(NoError, nil, time.Now().Add(20*time.Millisecond))
		if !errors.Is(err, writeTimeout) {
			t.Fatalf("GoAway %d returned %v, want a write timeout", i, err)
		}
	}
	trans.release()
	waitForQueue(t, sess, func(q *sendQueue) bool { return q.flushed == q.committed })

	var all []byte
	for _, w := range trans.recorded() {
		all = append(all, w...)
	}
	var n int
	for _, typ := range frameTypes(t, all) {
		if typ == frame.TypeGoAway {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d GOAWAY frames sent, want 1", n)
	}

	// once it has been sent, another GoAway sends another
	if err := sess.GoAway(NoError, nil, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
}

// panickyFramer panics when asked to write a DATA frame.
type panickyFramer struct {
	frame.Framer
}

func (f panickyFramer) WriteFrame(fr frame.Frame) error {
	if fr.Type() == frame.TypeData {
		panic("panickyFramer")
	}
	return f.Framer.WriteFrame(fr)
}

// An application's Framer runs with the send queue locked. If it panics,
// the session ends with an InternalError rather than being left locked.
func TestFramerPanicEndsSession(t *testing.T) {
	t.Parallel()
	trans := newRecordingTransport()
	sess := Client(trans, &Config{
		NewFramer: func(r io.Reader, w io.Writer) frame.Framer {
			return panickyFramer{frame.NewFramer(r, w)}
		},
	})
	defer sess.Close()
	str, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := str.Write([]byte("hello"))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Write succeeded with a Framer that panics")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write stuck after the Framer panicked")
	}
	dead := make(chan error, 1)
	go func() {
		err, _, _ := sess.Wait()
		dead <- err
	}()
	select {
	case err := <-dead:
		if code, _ := GetError(err); code != InternalError {
			t.Fatalf("session died with %v, want InternalError", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("session still alive after the Framer panicked")
	}
	// the queue is not left locked
	q := &sess.(*session).sq
	if !q.mu.TryLock() {
		t.Fatal("send queue left locked")
	}
	q.mu.Unlock()
}

// panickyTransport panics when written to.
type panickyTransport struct {
	closed chan struct{}
	once   sync.Once
}

func (t *panickyTransport) Write(p []byte) (int, error) { panic("panickyTransport") }

func (t *panickyTransport) Read(p []byte) (int, error) {
	<-t.closed
	return 0, io.EOF
}

func (t *panickyTransport) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

// If the writer goroutine panics, the session ends with an InternalError,
// and does not wait for a GOAWAY that there is no writer left to write.
func TestWriterPanicEndsSession(t *testing.T) {
	t.Parallel()
	for _, onDemand := range []bool{false, true} {
		t.Run(fmt.Sprintf("ondemand=%v", onDemand), func(t *testing.T) {
			t.Parallel()
			testWriterPanicEndsSession(t, &Config{OnDemandWriter: onDemand})
		})
	}
}

func testWriterPanicEndsSession(t *testing.T, config *Config) {
	sess := Client(&panickyTransport{closed: make(chan struct{})}, config)
	defer sess.Close()
	str, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := str.Write([]byte("hello")); err == nil {
		t.Fatal("Write succeeded on a transport that panics")
	}
	err, _, _ = sess.Wait()
	if code, _ := GetError(err); code != InternalError {
		t.Fatalf("session died with %v, want InternalError", err)
	}
	// The queue failed with the panic before the session died, so the
	// session's GOAWAY was never queued to wait for.
	q := &sess.(*session).sq
	q.mu.Lock()
	qerr, goAway := q.err, q.goAwaySeq
	q.mu.Unlock()
	if code, _ := GetError(qerr); code != InternalError {
		t.Fatalf("send queue failed with %v, want InternalError", qerr)
	}
	if goAway != 0 {
		t.Fatal("a GOAWAY was queued with no writer to write it")
	}
}
