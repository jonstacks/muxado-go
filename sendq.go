package muxado

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

const (
	// sendBufferSize is how many bytes may wait in a session's send queue
	// before a frame that has to wait for room does so. A frame that does
	// not wait may take the queue past it.
	sendBufferSize = 64 << 10

	// frameHeaderSize is the size of every frame's header.
	frameHeaderSize = 8

	// maxControlBacklog is how many bytes of RST and GOAWAY frames, which
	// never wait for room, may be queued and waiting for the writer before
	// the session gives up on a peer that is not reading what it is sent.
	// A peer can provoke a RST at will, for example with DATA for a stream
	// that does not exist.
	//
	// WNDINC frames do not count: one is sent for each Read, and a peer
	// can only send as much as the window credit that it has been sent,
	// so what they add up to is bounded by the stream's window.
	maxControlBacklog = 256 << 10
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

	chunks  [][]byte // queued bytes, oldest first; all chunks but the last are full
	queued  int      // bytes in chunks
	control int      // bytes of RST and GOAWAY frames in chunks
	expect  int      // size of the frame being serialized, to size a new chunk for it
	err     error    // set once nothing more can be sent

	committed uint64 // bytes ever queued
	flushed   uint64 // bytes ever written to the transport

	room  chan struct{} // closed when the writer takes what is queued; nil if nobody waits
	flush chan struct{} // closed when the writer has written what it took; nil if nobody waits
	wake  chan struct{} // tells the writer that there is something to write
}

func (q *sendQueue) init() {
	q.wake = make(chan struct{}, 1)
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

// roomLocked returns a channel that is closed when the writer next takes
// what is queued.
func (q *sendQueue) roomLocked() <-chan struct{} {
	if q.room == nil {
		q.room = make(chan struct{})
	}
	return q.room
}

// flushLocked returns a channel that is closed when the writer has next
// written what it took.
func (q *sendQueue) flushLocked() <-chan struct{} {
	if q.flush == nil {
		q.flush = make(chan struct{})
	}
	return q.flush
}

func (q *sendQueue) wakeWriter() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// waiter waits on the send queue for one caller. It keeps one timer for the
// caller's deadline however many times it waits.
type waiter struct {
	timer *time.Timer
	dl    time.Time // the deadline that timer is set for
}

// wait blocks until ch or kick is signalled. It returns writeTimeout if dl
// passes first, and sessionClosed if the session dies.
func (w *waiter) wait(s *session, ch, kick <-chan struct{}, dl time.Time) error {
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
	case <-kick:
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

// commitLocked serializes f into the send queue, which the caller has
// locked, and unlocks it. It returns the sequence number of the frame's last
// byte, to wait for with waitFlushed.
func (s *session) commitLocked(f frame.Frame) (uint64, error) {
	q := &s.sq
	err := s.framer.WriteFrame(f)
	if err != nil {
		// Some of the frame may have been queued and cannot be taken
		// back, so nothing that follows it can be sent.
		err = newErr(InternalError, err)
		if q.err == nil {
			q.err = err
		}
	}
	seq := q.committed
	q.mu.Unlock()
	if err != nil {
		_ = s.die(err)
		return 0, err
	}
	q.wakeWriter()
	return seq, nil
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
	if f.Type() != frame.TypeWndInc {
		if q.control > maxControlBacklog {
			err := newErr(EnhanceYourCalm, errControlBacklog)
			q.err = err
			q.mu.Unlock()
			_ = s.die(err)
			return 0, err
		}
		q.control += frameHeaderSize + int(f.Length())
	}
	return s.commitLocked(f)
}

// waitFlushed waits until everything up to seq has been written to the
// transport.
func (s *session) waitFlushed(w *waiter, seq uint64, dl time.Time) error {
	q := &s.sq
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
		ch := q.flushLocked()
		q.mu.Unlock()
		if err := w.wait(s, ch, nil, dl); err != nil {
			return err
		}
	}
}

// writer writes whatever has been queued to the transport, as soon as it
// can, in as few writes as it can. It never waits for more to arrive: what
// is queued while it is writing goes out in its next write.
func (s *session) writer() {
	defer s.recoverPanic("writer()")
	q := &s.sq

	// A *net.TCPConn can write all the chunks with one writev.
	_, vectored := s.transport.(*net.TCPConn)
	var iov net.Buffers
	var spare [][]byte

	for {
		q.mu.Lock()
		chunks, n := q.chunks, q.queued
		q.chunks, q.queued, q.control = spare, 0, 0
		if q.room != nil {
			close(q.room)
			q.room = nil
		}
		q.mu.Unlock()

		if n == 0 {
			spare = chunks[:0]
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
			iov = append(iov[:0], chunks...)
			bufs := iov
			_, err = bufs.WriteTo(s.transport)
			clear(iov)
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
		spare = chunks[:0]

		q.mu.Lock()
		if err == nil {
			q.flushed += uint64(n)
		} else if q.err == nil {
			// before die, so that its GOAWAY does not wait for us
			q.err = err
		}
		if q.flush != nil {
			close(q.flush)
			q.flush = nil
		}
		q.mu.Unlock()

		if err != nil {
			// any write error kills the session
			_ = s.die(err)
			return
		}
	}
}
