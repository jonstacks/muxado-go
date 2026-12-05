package muxado

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

const (
	// sendBufferSize is how many bytes may wait in a session's send queue
	// before a frame that has to wait for room does so. A frame that does
	// not wait may take the queue past it.
	sendBufferSize = 64 << 10

	// maxDataFrame is the most payload put in one DATA frame. Receivers
	// accept frames of any size; this bounds how much one stream adds to
	// the queue at a time, and how long the queue is locked to copy it. It
	// is also the quantum that Writes waiting for room take turns in: one
	// frame per turn.
	maxDataFrame = 32 << 10

	// smallWrite is the most that a Write may have left to send and still
	// take its turn ahead of larger Writes that are waiting for room. An
	// interactive stream then waits only for what is already queued, not
	// for a turn of every bulk stream on the session.
	smallWrite = 1 << 10

	// frameHeaderSize is the size of every frame's header.
	frameHeaderSize = 8

	// maxControlBacklog is how many bytes of RST and GOAWAY frames and bare
	// FINs, which never wait for room, may be queued and waiting for the
	// writer before the session gives up on a peer that is not reading what
	// it is sent. A peer can provoke a RST at will, for example with DATA
	// for a stream that does not exist, and a FIN by opening streams that
	// the application accepts and closes.
	//
	// WNDINC frames are not queued this way, so they do not count. A
	// stream that owes the remote credit is listed once, however many Reads
	// granted it, and the writer makes its WNDINC frame only as it takes
	// what is queued to write it: while the transport is not taking any
	// more, what waits is at most one entry per stream, not frames.
	maxControlBacklog = 256 << 10

	// maxWindowIncrement is the most credit that one WNDINC frame carries.
	maxWindowIncrement = 1<<31 - 1
)

var errControlBacklog = errors.New("peer is not reading: too many control frames queued")

// sendQueue holds the frames that a session has accepted for sending and
// not yet written to the transport.
//
// It is the io.Writer that the session's Framer writes to: a frame is
// serialized into the queue, while the queue is locked, by the goroutine
// that sends it. From then on the queue owns those bytes, and the frame that
// they came from may be reused. The session's writer goroutine takes
// everything queued at once and writes it to the transport, a chunk at a
// time, with nothing locked.
type sendQueue struct {
	mu sync.Mutex

	chunks  [][]byte  // queued bytes, oldest first; all chunks but the last are full
	queued  int       // bytes in chunks
	control int       // bytes of frames in chunks that count toward maxControlBacklog
	credit  []*stream // streams that owe the remote window credit, each once
	expect  int       // size of the frame being serialized, to size a new chunk for it
	err     error     // set once nothing more can be sent

	committed uint64 // bytes ever queued
	flushed   uint64 // bytes ever written to the transport
	goAwaySeq uint64 // sequence number of the last GOAWAY frame queued

	// frData is the DATA frame that a Write is queueing. It is only used
	// with mu held, and never refers to the caller's buffer once it is
	// unlocked.
	frData frame.Data

	// wndInc is the WNDINC frame that the writer is queueing. It is only
	// used with mu held.
	wndInc frame.WndInc

	// turns are the streams whose Writes wait for a turn to queue a DATA
	// frame, because the queue was full or others were already waiting:
	// small writes first, then the rest, each in the order that they began
	// to wait. A Write that gets a turn queues one frame and passes the turn
	// on; if it has more to send, it waits again at the back. A stream's
	// turn field says whether it is listed, so a stream is listed at most
	// once however often it is woken while it waits.
	turns   []*stream
	nsmall  int  // how many of turns, at the front, are small writes
	turnOut bool // a turn has been given and not yet used or passed on

	// Channels to signal when the writer has next written what it took.
	// Each is a waiter's own channel, with a buffer of one, so that waiting
	// does not allocate.
	//
	// A waiter can be woken by other things than this signal (a stream's
	// channel is also signalled on every WNDINC), so the list has a
	// generation, which advances each time the list is signalled. A waiter
	// records the generation that it last added its channel in, and does not
	// add it again in the same one: the list holds at most one entry per
	// waiter, however often a peer wakes it.
	flushWaiters []chan struct{}
	flushGen     uint64

	// The writer goroutine either runs for the life of the session, and is
	// told on wake that there is something to write, or, with onDemand, is
	// started by whoever queues something while none is running, and exits
	// as soon as it finds nothing left to write. running says whether one is
	// running. It is set by the goroutine that starts one, and cleared by
	// the writer itself, each in the critical section that queued something
	// or that found nothing queued, so nothing queued is ever left without
	// a writer.
	wake     chan struct{} // tells a long-lived writer that there is something to write
	onDemand bool          // the writer runs only while there is something to write (const)
	running  bool          // an on-demand writer is running

	// Only the writer goroutine uses these, and there is at most one at a
	// time: an on-demand writer leaves them for the next.
	spare [][]byte    // the chunk list to give the queue in exchange for the one taken
	iov   net.Buffers // the chunks being written with one writev
}

func (q *sendQueue) init(onDemand bool) {
	q.onDemand = onDemand
	if !onDemand {
		q.wake = make(chan struct{}, 1)
	}
	// a waiter's zero value must not match a generation
	q.flushGen = 1
}

// waitReg records the generation of the send queue's flush waiter list that
// a waiter last added its channel in. It is protected by the queue's mu.
type waitReg struct {
	flush uint64
}

// turnState is where a stream's Write stands in the send queue's turns. It
// is protected by the queue's mu.
type turnState uint8

const (
	turnNone    turnState = iota // not waiting for a turn
	turnWaiting                  // listed in the queue's turns
	turnGranted                  // given the turn: may queue one frame, however full the queue is
)

// joinTurnsLocked lists st to wait for a turn: behind the other small writes
// if small, and otherwise at the back. The caller must have made st's window
// channel (with kick), on which it is told that it has the turn.
func (q *sendQueue) joinTurnsLocked(st *stream, small bool) {
	st.turn = turnWaiting
	q.turns = append(q.turns, st)
	if small {
		copy(q.turns[q.nsmall+1:], q.turns[q.nsmall:])
		q.turns[q.nsmall] = st
		q.nsmall++
	}
}

func (q *sendQueue) removeTurnLocked(i int) {
	copy(q.turns[i:], q.turns[i+1:])
	q.turns[len(q.turns)-1] = nil
	q.turns = q.turns[:len(q.turns)-1]
	if i < q.nsmall {
		q.nsmall--
	}
	if len(q.turns) == 0 && cap(q.turns) > maxRetainedWaiters {
		q.turns = nil
	}
}

// grantLocked gives the turn to the stream that is first in line, if there
// is room for a frame and the turn is not already out. One turn at a time is
// out, so the queue goes past sendBufferSize by at most one frame of a Write
// that waited.
func (q *sendQueue) grantLocked() {
	if q.turnOut || q.queued >= sendBufferSize || len(q.turns) == 0 {
		return
	}
	st := q.turns[0]
	q.removeTurnLocked(0)
	st.turn = turnGranted
	q.turnOut = true
	st.windowImpl.poke()
}

// usedTurnLocked records that st, which had the turn, has queued its frame.
func (q *sendQueue) usedTurnLocked(st *stream) {
	st.turn = turnNone
	q.turnOut = false
}

// leaveTurnsLocked takes st out of the turns, or passes on the turn if st
// had been given it.
func (q *sendQueue) leaveTurnsLocked(st *stream) {
	switch st.turn {
	case turnWaiting:
		for i, w := range q.turns {
			if w == st {
				q.removeTurnLocked(i)
				break
			}
		}
	case turnGranted:
		q.turnOut = false
	}
	st.turn = turnNone
	q.grantLocked()
}

// addWaiter adds ch to ws unless the waiter that reg belongs to has already
// added it since ws was last signalled. q.mu must be held.
func addWaiter(ws []chan struct{}, gen uint64, reg *uint64, ch chan struct{}) []chan struct{} {
	if *reg == gen {
		return ws
	}
	*reg = gen
	return append(ws, ch)
}

// Write appends bytes to the queue. It is only called by the Framer, from
// WriteFrame, with q.mu held.
func (q *sendQueue) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		last := len(q.chunks) - 1
		if last < 0 || len(q.chunks[last]) == cap(q.chunks[last]) {
			// A new chunk is sized for the frame being serialized, and is
			// at least twice the size of the one before it, so that a
			// queue that keeps growing soon holds chunks of the largest
			// size, each of which is a single write to the transport.
			need := max(len(p), q.expect)
			if last >= 0 {
				need = max(need, 2*cap(q.chunks[last]))
			}
			q.chunks = append(q.chunks, getChunk(need))
			last++
		}
		c := q.chunks[last]
		m := copy(c[len(c):cap(c)], p)
		q.chunks[last] = c[:len(c)+m]
		p = p[m:]
		q.expect = max(q.expect-m, 0)
	}
	q.queued += n
	q.committed += uint64(n)
	return n, nil
}

// maxRetainedWaiters is the most capacity that a waiter list keeps once it
// has been signalled, so that a burst of waiters does not hold on to a large
// array for the life of the session.
const maxRetainedWaiters = 64

// signal wakes every waiter in ws, advances its generation, and returns ws
// emptied.
func signal(ws []chan struct{}, gen *uint64) []chan struct{} {
	if len(ws) == 0 {
		return ws
	}
	for i, ch := range ws {
		select {
		case ch <- struct{}{}:
		default:
		}
		ws[i] = nil
	}
	*gen++
	if cap(ws) > maxRetainedWaiters {
		return nil
	}
	return ws[:0]
}

// needWriterLocked is called, with q.mu held, by whatever has just queued
// something for the writer to write. It reports whether the caller must start
// an on-demand writer, with startWriter, once it has unlocked q.mu.
func (q *sendQueue) needWriterLocked() bool {
	if !q.onDemand || q.running || q.err != nil {
		return false
	}
	q.running = true
	return true
}

// startWriter makes sure that the writer will write what has just been
// queued: it starts an on-demand writer if start (from needWriterLocked), or
// else wakes the long-lived one. An on-demand writer that is already running
// needs no telling: it looks for more before it exits.
func (s *session) startWriter(start bool) {
	q := &s.sq
	switch {
	case start:
		go s.writer()
	case !q.onDemand:
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

// waiter waits on the send queue for one caller. It keeps one timer for the
// caller's deadline however many times it waits.
type waiter struct {
	timer *time.Timer
	dl    time.Time     // the deadline that timer is set for
	ch    chan struct{} // to be signalled on, for a caller that has none of its own
	reg   waitReg       // where ch is registered, for a caller that has none of its own
}

// wait blocks until ch is signalled. It returns writeTimeout if dl passes
// first, and sessionClosed if the session dies.
func (w *waiter) wait(s *session, ch <-chan struct{}, dl time.Time) error {
	var timeout <-chan time.Time
	if !dl.IsZero() {
		if w.timer == nil || !dl.Equal(w.dl) {
			d := time.Until(dl)
			if d <= 0 {
				return writeTimeout
			}
			if w.timer == nil {
				w.timer = getTimer(d)
			} else {
				stopTimer(w.timer)
				w.timer.Reset(d)
			}
			w.dl = dl
		}
		timeout = w.timer.C
	}
	select {
	case <-ch:
		return nil
	case <-timeout:
		return writeTimeout
	case <-s.dead:
		return sessionClosed
	}
}

// release gives back the timer, if there is one.
func (w *waiter) release() {
	if w.timer != nil {
		putTimer(w.timer)
		w.timer = nil
	}
}

// queueLocked serializes f into the send queue, which the caller has
// locked. It returns the sequence number of the frame's last byte, to wait
// for with waitFlushed. If it fails, the caller must pass the error to
// queued once it has unlocked the queue.
func (s *session) queueLocked(f frame.Frame) (uint64, error) {
	q := &s.sq
	q.expect = frameHeaderSize + int(f.Length())
	err := s.writeFrameToQueue(f)
	q.expect = 0
	if err != nil {
		// Some of the frame may have been queued and cannot be taken
		// back, so nothing that follows it can be sent.
		err = newErr(InternalError, err)
		if q.err == nil {
			q.err = err
		}
	}
	return q.committed, err
}

// writeFrameToQueue has the Framer serialize f into the send queue. The
// Framer can be the application's own (Config.NewFramer), and runs with the
// queue locked in the sender's goroutine: a panic in it is returned as an
// error, which ends the session, rather than leave the queue locked.
func (s *session) writeFrameToQueue(f frame.Frame) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("framer panic: %v", r)
		}
	}()
	return s.framer.WriteFrame(f)
}

// queued finishes what queueLocked started, with the queue unlocked: it
// wakes the writer, or ends the session if the frame could not be queued.
// start is what needWriterLocked returned before the queue was unlocked.
func (s *session) queued(err error, start bool) error {
	if err != nil {
		_ = s.die(err)
		return err
	}
	s.startWriter(start)
	return nil
}

// chargeControlLocked counts n bytes of a frame that does not wait for room
// toward maxControlBacklog. If the backlog is already past it, the peer is
// not reading: it fails the queue and returns the error, with which the
// caller must end the session once it has unlocked the queue.
func (q *sendQueue) chargeControlLocked(n int) error {
	if q.control > maxControlBacklog {
		err := newErr(EnhanceYourCalm, errControlBacklog)
		q.err = err
		return err
	}
	q.control += n
	return nil
}

// commitControl queues a control frame. It never waits, so it is safe to
// call from the reader goroutine. If the peer has let RST and GOAWAY frames
// pile up past maxControlBacklog, the session is closed.
func (s *session) commitControl(f frame.Frame) (uint64, error) {
	q := &s.sq
	q.mu.Lock()
	if q.err != nil {
		q.mu.Unlock()
		return 0, sessionClosed
	}
	goAway := f.Type() == frame.TypeGoAway
	if goAway && q.goAwaySeq > q.flushed {
		// A GoAway that gave up on its deadline left its GOAWAY queued, and
		// it will still be sent: wait for that one rather than send two.
		seq := q.goAwaySeq
		q.mu.Unlock()
		return seq, nil
	}
	if err := q.chargeControlLocked(frameHeaderSize + int(f.Length())); err != nil {
		q.mu.Unlock()
		_ = s.die(err)
		return 0, err
	}
	seq, err := s.queueLocked(f)
	if goAway {
		q.goAwaySeq = seq
	}
	start := q.needWriterLocked()
	q.mu.Unlock()
	return seq, s.queued(err, start)
}

// queueCredit asks the writer to announce the window credit that st owes
// the remote, the next time that it writes. It never waits for the
// transport. The caller has just raised st.credit from zero, so st is not
// listed already.
func (s *session) queueCredit(st *stream) {
	q := &s.sq
	q.mu.Lock()
	if q.err == nil {
		q.credit = append(q.credit, st)
	}
	start := q.needWriterLocked()
	q.mu.Unlock()
	s.startWriter(start)
}

// queueCreditLocked queues a WNDINC frame for the credit that each listed
// stream owes the remote, and empties the list. The caller holds q.mu.
// Credit that a stream is granted from here on lists it again.
func (s *session) queueCreditLocked() error {
	q := &s.sq
	var err error
	for i, st := range q.credit {
		q.credit[i] = nil
		if q.err != nil {
			continue // nothing more can be sent
		}
		for c := st.credit.Swap(0); c > 0 && err == nil; {
			inc := min(c, maxWindowIncrement)
			if err = q.wndInc.Pack(st.id, uint32(inc)); err != nil {
				err = newErr(InternalError, fmt.Errorf("failed to pack WNDINC frame: %v", err))
				if q.err == nil {
					q.err = err
				}
				break
			}
			_, err = s.queueLocked(&q.wndInc)
			c -= inc
		}
	}
	q.credit = q.credit[:0]
	return err
}

// sendData queues buf, and a FIN if fin, as DATA frames for st, and, unless
// the session's Config.AsyncWrite is set, waits until they have been written
// to the transport. It returns how many bytes
// of buf were queued: those will be sent, even if it returns an error. The
// rest of buf was never copied and will not be. The caller holds st.writer.
//
// A frame's window, its SYN flag (on a stream's first frame) and its bytes
// are all taken in one critical section, so none can be spent without the
// others.
func (s *session) sendData(st *stream, buf []byte, fin bool) (n int, err error) {
	q := &s.sq
	if len(buf) == 0 && fin && st.finSent {
		return 0, nil // the remote ignores a second FIN, so don't send one
	}
	if dl := st.getWriteDeadline(); len(buf) > 0 && !dl.IsZero() && !time.Now().Before(dl) {
		// as for a net.Conn, nothing is written once the deadline has passed
		return 0, writeTimeout
	}

	var w waiter
	// inTurns is whether st is waiting for a turn or has been given one. Only
	// this goroutine lists st or takes it off, so it can know that without
	// the lock.
	inTurns := false
	defer func() {
		if inTurns {
			q.mu.Lock()
			q.leaveTurnsLocked(st)
			q.mu.Unlock()
		}
		w.release()
	}()
	var seq uint64
	remaining := len(buf)
	for remaining > 0 || fin {
		q.mu.Lock()
		if q.err != nil {
			q.mu.Unlock()
			return n, sessionClosed
		}
		// A bare FIN is 8 bytes and never waits, so closing a stream never
		// waits on the transport. Like a control frame, it counts toward
		// the backlog that a peer that does not read can build up.
		if remaining == 0 {
			if err := q.chargeControlLocked(frameHeaderSize); err != nil {
				q.mu.Unlock()
				_ = s.die(err)
				return n, err
			}
		} else {
			if st.closing.Load() {
				q.mu.Unlock()
				return n, closeError
			}
			// Wait for a turn if the queue is full or others are already
			// waiting for one. A small write only waits behind other small
			// writes.
			small := remaining <= smallWrite
			ahead := len(q.turns)
			if small {
				ahead = q.nsmall
			}
			if st.turn != turnGranted && (inTurns || q.queued >= sendBufferSize || ahead > 0) {
				if !inTurns {
					// make the channel that grantLocked signals before
					// anything can signal it
					_, _ = st.windowImpl.kick()
					q.joinTurnsLocked(st, small)
					inTurns = true
					// Whenever there is room and someone waits, the turn
					// is out already, so this does nothing; it only makes
					// sure that no one waits for a turn that nobody gives.
					q.grantLocked()
				}
				q.mu.Unlock()
				// Woken for anything else, such as a WNDINC, st stays
				// where it is in line.
				if err := st.wait(s, &w, false); err != nil {
					return n, err
				}
				continue
			}
		}

		want := min(remaining, maxDataFrame)
		got, _, err := st.windowImpl.tryDecrement(want)
		if err != nil {
			q.mu.Unlock()
			return n, err
		}
		if want > 0 && got == 0 {
			// Out of window: pass the turn on, if st has it, and wait for
			// the remote to grant more holding nothing, so as not to hold
			// up the other streams.
			if inTurns {
				q.leaveTurnsLocked(st)
				inTurns = false
			}
			q.mu.Unlock()
			if err := st.wait(s, &w, false); err != nil {
				return n, err
			}
			continue
		}
		if inTurns {
			q.usedTurnLocked(st)
			inTurns = false
		}

		finFlag := fin && got == remaining
		synFlag := atomic.CompareAndSwapUint32(&st.synOnce, 0, 1)
		if err = q.frData.Pack(st.id, buf[n:n+got], finFlag, synFlag); err == nil {
			seq, err = s.queueLocked(&q.frData)
		} else {
			err = newErr(InternalError, fmt.Errorf("failed to pack DATA frame: %v", err))
			if q.err == nil {
				q.err = err
			}
		}
		q.frData = frame.Data{} // drop the reference to the caller's buffer
		q.grantLocked()
		start := q.needWriterLocked()
		q.mu.Unlock()
		if err := s.queued(err, start); err != nil {
			return n, err
		}

		n += got
		remaining -= got
		if finFlag {
			st.finSent = true
			st.window.SetError(streamClosed)
			st.maybeRemove(halfClosedOutbound)
			fin = false
		}
	}

	if n == 0 || s.config.AsyncWrite {
		// A bare FIN does not wait to be written: Close must not wait on the
		// transport. With AsyncWrite, neither does a Write: it returns once
		// its bytes are queued, like a write to a socket.
		return n, nil
	}
	// Write does not return until its bytes have been written to the
	// transport. On a timeout here, all n bytes are queued and will be
	// sent: n says so.
	return n, s.waitFlushed(&w, seq, st, time.Time{})
}

// waitFlushed waits until everything up to seq has been written to the
// transport. It waits on behalf of st's Write if st is not nil, and gives up
// as that does, and otherwise until dl.
func (s *session) waitFlushed(w *waiter, seq uint64, st *stream, dl time.Time) error {
	q := &s.sq
	var ch chan struct{}
	var reg *waitReg
	if st != nil {
		ch, _ = st.windowImpl.kick()
		reg = &st.sqReg
	} else {
		if w.ch == nil {
			w.ch = make(chan struct{}, 1)
		}
		ch = w.ch
		reg = &w.reg
	}
	for {
		q.mu.Lock()
		if q.flushed >= seq {
			q.mu.Unlock()
			return nil
		}
		if q.err != nil {
			q.mu.Unlock()
			return sessionClosed
		}
		q.flushWaiters = addWaiter(q.flushWaiters, q.flushGen, &reg.flush, ch)
		q.mu.Unlock()
		var err error
		if st != nil {
			err = st.wait(s, w, true)
		} else {
			err = w.wait(s, ch, dl)
		}
		if err != nil {
			return err
		}
	}
}

// writer writes whatever has been queued to the transport, as soon as it
// can, in as few writes as it can. It never waits for more to arrive: what
// is queued while it is writing goes out in its next write. With nothing left
// to write, a long-lived writer waits to be woken, and an on-demand writer
// exits.
func (s *session) writer() {
	q := &s.sq
	defer func() {
		if r := recover(); r != nil {
			err := newErr(InternalError, fmt.Errorf("writer() panic: %v", r))
			// before die, so that its GOAWAY, which nothing is left to
			// write, does not wait for us
			q.mu.Lock()
			if q.err == nil {
				q.err = err
			}
			q.mu.Unlock()
			_ = s.die(err)
		}
	}()

	// A *net.TCPConn can write all the chunks with one writev.
	_, vectored := s.transport.(*net.TCPConn)

	for {
		q.mu.Lock()
		// Credit is put in frames only now, as late as it can be, so that
		// however many Reads granted it since the last write, each stream
		// sends one WNDINC.
		if err := s.queueCreditLocked(); err != nil {
			q.mu.Unlock()
			_ = s.die(err)
			return
		}
		chunks, n := q.chunks, q.queued
		q.chunks, q.queued, q.control = q.spare, 0, 0
		q.grantLocked()
		if n == 0 && q.onDemand {
			// Nothing to write. Whatever is queued from here on finds no
			// writer running, and starts one.
			q.spare = chunks[:0]
			q.running = false
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()

		if n == 0 {
			q.spare = chunks[:0]
			select {
			case <-q.wake:
				continue
			case <-s.dead:
				return
			}
		}

		var err error
		if vectored {
			// WriteTo consumes the slice it is given, so give it a copy
			q.iov = append(q.iov[:0], chunks...)
			bufs := q.iov
			_, err = bufs.WriteTo(s.transport)
			clear(q.iov)
		} else {
			for _, c := range chunks {
				var m int
				m, err = s.transport.Write(c)
				if err == nil && m < len(c) {
					// a frame may span chunks, so there is no picking up
					// where the transport left off
					err = io.ErrShortWrite
				}
				if err != nil {
					break
				}
			}
		}
		for i, c := range chunks {
			putChunk(c)
			chunks[i] = nil
		}
		q.spare = chunks[:0]

		q.mu.Lock()
		if err == nil {
			q.flushed += uint64(n)
		} else if q.err == nil {
			// before die, so that its GOAWAY does not wait for us
			q.err = err
		}
		q.flushWaiters = signal(q.flushWaiters, &q.flushGen)
		q.mu.Unlock()

		if err != nil {
			// any write error kills the session
			_ = s.die(err)
			return
		}
	}
}
