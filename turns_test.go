package muxado

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"testing"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

// gateTransport records every write made to it, and holds each write until
// the gate is opened or the write is let through by step. What the test
// writes to in arrives to be read.
type gateTransport struct {
	in     *io.PipeReader
	mu     sync.Mutex
	writes [][]byte
	open   chan struct{}
	steps  chan struct{}
	closed chan struct{}
	once   sync.Once
	opened sync.Once
}

func newGateTransport() (*gateTransport, *io.PipeWriter) {
	r, w := io.Pipe()
	return &gateTransport{
		in:     r,
		open:   make(chan struct{}),
		steps:  make(chan struct{}),
		closed: make(chan struct{}),
	}, w
}

func (t *gateTransport) Read(p []byte) (int, error) { return t.in.Read(p) }

func (t *gateTransport) Write(p []byte) (int, error) {
	t.mu.Lock()
	t.writes = append(t.writes, bytes.Clone(p))
	t.mu.Unlock()
	select {
	case <-t.open:
		return len(p), nil
	case <-t.steps:
		return len(p), nil
	case <-t.closed:
		return 0, io.ErrClosedPipe
	}
}

func (t *gateTransport) Close() error {
	t.once.Do(func() {
		close(t.closed)
		_ = t.in.Close()
	})
	return nil
}

// openGate lets every write through, from now on.
func (t *gateTransport) openGate() { t.opened.Do(func() { close(t.open) }) }

// step lets one write through, waiting for it to be made if need be.
func (t *gateTransport) step(tb testing.TB) {
	tb.Helper()
	select {
	case t.steps <- struct{}{}:
	case <-time.After(5 * time.Second):
		tb.Fatal("no transport write to let through")
	}
}

func (t *gateTransport) nwrites() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.writes)
}

// dataFrame is what a test needs to know about a DATA frame that was sent.
type dataFrame struct {
	id  uint32
	len int
}

// sentData parses everything written to t and returns its DATA frames, in
// the order they were sent.
func (t *gateTransport) sentData(tb testing.TB) []dataFrame {
	tb.Helper()
	t.mu.Lock()
	all := bytes.Join(t.writes, nil)
	t.mu.Unlock()
	var fs []dataFrame
	fr := frame.NewFramer(bytes.NewReader(all), io.Discard)
	for {
		f, err := fr.ReadFrame()
		if err == io.EOF {
			return fs
		}
		if err != nil {
			tb.Fatalf("parsing what was written: %v", err)
		}
		if d, ok := f.(*frame.Data); ok {
			n, _ := io.Copy(io.Discard, d.Reader())
			fs = append(fs, dataFrame{uint32(d.StreamId()), int(n)})
		}
	}
}

// fillSendQueue leaves sess's send queue full, with its writer stuck in a
// transport write that trans holds and nobody waiting for a turn: one stream
// sends a byte, which the writer takes and is stuck writing, and another then
// queues exactly sendBufferSize, which needs no turn. It returns the two
// streams; their Writes finish once the transport takes the bytes.
func fillSendQueue(t *testing.T, sess Session, trans *gateTransport) (probe, filler Stream) {
	t.Helper()
	probe = openStream(t, sess)
	filler = openStream(t, sess)
	go func() { _, _ = probe.Write([]byte{0}) }()
	waitFor(t, func() bool { return trans.nwrites() == 1 })
	go func() { _, _ = filler.Write(make([]byte, sendBufferSize)) }()
	waitForQueue(t, sess, func(q *sendQueue) bool { return q.queued >= sendBufferSize })
	return probe, filler
}

func openStream(t *testing.T, sess Session) Stream {
	t.Helper()
	st, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting")
		}
		time.Sleep(time.Millisecond)
	}
}

// writeAsync starts a Write of buf on st and returns where its result goes.
func writeAsync(st Stream, buf []byte) <-chan error {
	done := make(chan error, 1)
	go func() {
		n, err := st.Write(buf)
		if err == nil && n != len(buf) {
			err = fmt.Errorf("wrote %d of %d bytes", n, len(buf))
		}
		done <- err
	}()
	return done
}

// turnIndex returns where st is in q's turns, or -1. q.mu must be held.
func turnIndex(q *sendQueue, st Stream) int {
	for i, s := range q.turns {
		if s == st.(*stream) {
			return i
		}
	}
	return -1
}

// waitInTurns starts a Write of buf on st, and returns once it is waiting
// for a turn.
func waitInTurns(t *testing.T, sess Session, st Stream, buf []byte) <-chan error {
	t.Helper()
	done := writeAsync(st, buf)
	waitForQueue(t, sess, func(q *sendQueue) bool { return turnIndex(q, st) >= 0 })
	return done
}

func waitDone(t *testing.T, done <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

// checkTurnsIdle fails unless sess's turns are soon empty with no turn out.
// A turn can be out for a moment after the Writes that a test waits for have
// returned: given to a stream that has yet to wake and pass it on.
func checkTurnsIdle(t *testing.T, sess Session) {
	t.Helper()
	q := &sess.(*session).sq
	deadline := time.Now().Add(5 * time.Second)
	for {
		q.mu.Lock()
		n, out := len(q.turns), q.turnOut
		q.mu.Unlock()
		if n == 0 && !out {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d Writes still wait for a turn, turn out: %v", n, out)
		}
		time.Sleep(time.Millisecond)
	}
}

// Writes that find the send queue full take turns, one frame each: no bulk
// stream gets ahead of another by more than a frame or so.
func TestBulkWritesTakeTurns(t *testing.T) {
	t.Parallel()
	trans, _ := newGateTransport()
	sess := Client(trans, nil)
	defer sess.Close()
	probe, filler := fillSendQueue(t, sess, trans)

	const nbulk, frames = 4, 6
	bulk := make([]Stream, nbulk)
	done := make([]<-chan error, nbulk)
	for i := range bulk {
		bulk[i] = openStream(t, sess)
		done[i] = waitInTurns(t, sess, bulk[i], make([]byte, frames*maxDataFrame))
	}
	// Let the transport take one write at a time, each once every bulk
	// stream with frames left to queue is back in line, so that how the
	// goroutines happen to be scheduled does not decide who goes next.
	q := &sess.(*session).sq
	settled := func(q *sendQueue) bool {
		unfinished := 0
		for _, st := range bulk {
			st := st.(*stream)
			st.windowImpl.mu.Lock()
			sent := int(st.windowSize) - st.windowImpl.val
			st.windowImpl.mu.Unlock()
			if sent < frames*maxDataFrame {
				unfinished++
				if st.turn != turnWaiting {
					return false
				}
			}
		}
		return !q.turnOut && (unfinished == 0 || q.queued >= sendBufferSize)
	}
	for {
		waitForQueue(t, sess, settled)
		q.mu.Lock()
		waiting := len(q.turns)
		q.mu.Unlock()
		if waiting == 0 {
			break
		}
		trans.step(t)
	}
	trans.openGate()
	for i := range done {
		if err := waitDone(t, done[i], "bulk Write"); err != nil {
			t.Fatal(err)
		}
	}
	checkTurnsIdle(t, sess)

	sent := map[uint32]int{}
	var order []uint32
	for _, f := range trans.sentData(t) {
		switch f.id {
		case probe.Id(), filler.Id():
			continue
		}
		if f.len != maxDataFrame {
			t.Fatalf("stream %d sent a frame of %d bytes, want %d", f.id, f.len, maxDataFrame)
		}
		order = append(order, f.id)
		sent[f.id]++
		lo, hi := frames, 0
		for _, st := range bulk {
			lo, hi = min(lo, sent[st.Id()]), max(hi, sent[st.Id()])
		}
		if hi-lo > 2 {
			t.Fatalf("one bulk stream got %d frames ahead of another: %v", hi-lo, order)
		}
	}
	if len(order) != nbulk*frames {
		t.Fatalf("%d bulk frames sent, want %d", len(order), nbulk*frames)
	}
}

// A small Write goes ahead of the bulk Writes waiting for a turn, and small
// Writes keep their order among themselves: an interactive stream waits for
// what is already queued, not for every bulk stream's turn.
func TestSmallWriteGoesFirst(t *testing.T) {
	t.Parallel()
	trans, _ := newGateTransport()
	sess := Client(trans, nil)
	defer sess.Close()
	probe, filler := fillSendQueue(t, sess, trans)

	var done []<-chan error
	var bulk []Stream
	for i := 0; i < 3; i++ {
		st := openStream(t, sess)
		bulk = append(bulk, st)
		done = append(done, waitInTurns(t, sess, st, make([]byte, 2*maxDataFrame)))
	}
	small1, small2 := openStream(t, sess), openStream(t, sess)
	done = append(done, waitInTurns(t, sess, small1, make([]byte, 100)))
	done = append(done, waitInTurns(t, sess, small2, make([]byte, smallWrite)))
	q := &sess.(*session).sq
	q.mu.Lock()
	i1, i2 := turnIndex(q, small1), turnIndex(q, small2)
	q.mu.Unlock()
	if i1 != 0 || i2 != 1 {
		t.Fatalf("small Writes wait at %d and %d, want 0 and 1", i1, i2)
	}

	trans.openGate()
	for _, d := range done {
		if err := waitDone(t, d, "Write"); err != nil {
			t.Fatal(err)
		}
	}
	sent := trans.sentData(t)
	want := []uint32{probe.Id(), filler.Id(), filler.Id(), small1.Id(), small2.Id(), bulk[0].Id()}
	var got []uint32
	for _, f := range sent[:len(want)] {
		got = append(got, f.id)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("frames sent for streams %v, want %v first", got, want)
	}
}

// A stream that is out of window when its turn comes passes it on and waits
// for window holding nothing: the other streams carry on without it.
func TestOutOfWindowStreamPassesItsTurn(t *testing.T) {
	t.Parallel()
	const window = 2 * maxDataFrame
	trans, remote := newGateTransport()
	sess := Client(trans, &Config{MaxWindowSize: window})
	defer sess.Close()
	fillSendQueue(t, sess, trans)

	stuck := openStream(t, sess)
	stuckDone := waitInTurns(t, sess, stuck, make([]byte, 2*window))
	var done []<-chan error
	for i := 0; i < 2; i++ {
		done = append(done, waitInTurns(t, sess, openStream(t, sess), make([]byte, window)))
	}
	trans.openGate()
	for _, d := range done {
		if err := waitDone(t, d, "Write"); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-stuckDone:
		t.Fatalf("Write past the window returned %v", err)
	default:
	}
	checkTurnsIdle(t, sess)

	// once the remote grants window, the stream finishes
	var f frame.WndInc
	if err := f.Pack(frame.StreamId(stuck.Id()), window); err != nil {
		t.Fatal(err)
	}
	if err := frame.NewFramer(nil, remote).WriteFrame(&f); err != nil {
		t.Fatal(err)
	}
	if err := waitDone(t, stuckDone, "Write given window"); err != nil {
		t.Fatal(err)
	}
}

// A Write waiting for a turn gives up on its deadline, on Close, on a reset
// and when the session dies, and leaves the turns as it found them: the
// Writes behind it still get theirs.
func TestWriteWaitingForTurnGivesUp(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		for _, c := range []struct {
			name  string
			setup func(st Stream)
			end   func(t *testing.T, sess Session, st Stream, remote io.Writer)
			want  error
		}{
			{"deadline", func(Stream) {},
				func(_ *testing.T, _ Session, st Stream, _ io.Writer) {
					_ = st.SetWriteDeadline(time.Now().Add(20 * time.Millisecond))
				}, writeTimeout},
			{"close", func(Stream) {},
				func(_ *testing.T, _ Session, st Stream, _ io.Writer) { _ = st.Close() }, closeError},
			{"reset", func(Stream) {},
				func(t *testing.T, _ Session, st Stream, remote io.Writer) {
					var f frame.Rst
					if err := f.Pack(frame.StreamId(st.Id()), frame.ErrorCode(StreamCancelled)); err != nil {
						t.Error(err)
					}
					if err := frame.NewFramer(nil, remote).WriteFrame(&f); err != nil {
						t.Error(err)
					}
				}, nil},
			{"session", func(Stream) {},
				func(_ *testing.T, sess Session, _ Stream, _ io.Writer) { _ = sess.Close() }, nil},
		} {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				trans, remote := newGateTransport()
				sess := Client(trans, config(0))
				defer sess.Close()
				fillSendQueue(t, sess, trans)

				st := openStream(t, sess)
				c.setup(st)
				done := waitInTurns(t, sess, st, make([]byte, 4*maxDataFrame))
				behind := openStream(t, sess)
				behindDone := waitInTurns(t, sess, behind, make([]byte, 100))
				bulkBehind := openStream(t, sess)
				bulkDone := waitInTurns(t, sess, bulkBehind, make([]byte, 2*maxDataFrame))

				c.end(t, sess, st, remote)
				err := waitDone(t, done, "Write")
				if err == nil {
					t.Fatal("Write succeeded")
				}
				if c.want != nil && !errors.Is(err, c.want) {
					t.Fatalf("Write returned %v, want %v", err, c.want)
				}
				if c.name == "session" {
					for _, d := range []<-chan error{behindDone, bulkDone} {
						if err := waitDone(t, d, "Write behind"); err == nil {
							t.Fatal("Write succeeded on a closed session")
						}
					}
					return
				}
				q := &sess.(*session).sq
				q.mu.Lock()
				i := turnIndex(q, st)
				q.mu.Unlock()
				if i >= 0 {
					t.Fatalf("Write that gave up still waits for a turn at %d", i)
				}
				trans.openGate()
				for _, d := range []<-chan error{behindDone, bulkDone} {
					if err := waitDone(t, d, "Write behind"); err != nil {
						t.Fatal(err)
					}
				}
				checkTurnsIdle(t, sess)
			})
		}
	})
}

// A bare FIN never waits for a turn, so closing a stream does not wait on a
// full send queue.
func TestCloseWriteDoesNotWaitForTurn(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		trans, _ := newGateTransport()
		sess := Client(trans, config(0))
		defer sess.Close()
		fillSendQueue(t, sess, trans)
		waitInTurns(t, sess, openStream(t, sess), make([]byte, maxDataFrame))

		st := openStream(t, sess)
		done := make(chan error, 1)
		go func() { done <- st.CloseWrite() }()
		if err := waitDone(t, done, "CloseWrite"); err != nil {
			t.Fatal(err)
		}
	})
}

// Many Writes that give up at random points, while waiting for a turn or
// after being given one, leave no one waiting and the turn free.
func TestTurnsEmptyAfterTimeouts(t *testing.T) {
	t.Parallel()
	a, b := tcpPairForHOL(t)
	client := Client(&throttledConn{a, 32 << 20}, nil)
	server := Server(b, nil)
	defer client.Close()
	defer server.Close()
	go func() {
		for {
			st, err := server.AcceptStream()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, st) }()
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		st := openStream(t, client)
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			buf := make([]byte, 64<<10)
			for j := 0; j < 20; j++ {
				size := 1 + rng.Intn(len(buf))
				if rng.Intn(2) == 0 {
					size = 1 + rng.Intn(smallWrite)
				}
				_ = st.SetWriteDeadline(time.Now().Add(time.Duration(rng.Intn(10000)) * time.Microsecond))
				_, _ = st.Write(buf[:size])
			}
			_ = st.Close()
		}(int64(i))
	}
	wg.Wait()
	checkTurnsIdle(t, client)

	st := openStream(t, client)
	if _, err := st.Write(make([]byte, 3*maxDataFrame)); err != nil {
		t.Fatal(err)
	}
}

// A Write that gives up after it has been given the turn, before using it,
// passes the turn on: the Writes behind it are not left waiting.
func TestGivenTurnIsPassedOnWhenWriteGivesUp(t *testing.T) {
	t.Parallel()
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		t.Parallel()
		trans, _ := newGateTransport()
		sess := Client(trans, config(0))
		defer sess.Close()
		fillSendQueue(t, sess, trans)

		st := openStream(t, sess)
		done := waitInTurns(t, sess, st, make([]byte, maxDataFrame))
		behind := openStream(t, sess)
		behindDone := waitInTurns(t, sess, behind, make([]byte, maxDataFrame))

		// Give st the turn as the writer would if it had made room, and close
		// st before it can use the turn.
		q := &sess.(*session).sq
		q.mu.Lock()
		queued := q.queued
		q.queued = 0
		q.grantLocked()
		q.queued = queued
		given := st.(*stream).turn == turnGranted
		st.(*stream).closing.Store(true)
		q.mu.Unlock()
		if !given {
			t.Fatal("st was not given the turn")
		}
		if err := waitDone(t, done, "Write"); !errors.Is(err, closeError) {
			t.Fatalf("Write returned %v, want %v", err, closeError)
		}

		trans.openGate()
		if err := waitDone(t, behindDone, "Write behind"); err != nil {
			t.Fatal(err)
		}
		checkTurnsIdle(t, sess)
	})
}
