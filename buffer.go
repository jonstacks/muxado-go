package muxado

import (
	"errors"
	"io"
	"os"
	"sync"
	"time"
)

var (
	errBufferFull   = errors.New("buffer is full")
	errBufferClosed = errors.New("buffer closed previously")
)

// ackDivisor sets how much of the window the application may consume before
// the remote is told about it while unread data remains: 1/ackDivisor of the
// window. See inboundBuffer.Read.
const ackDivisor = 4

type buffer interface {
	// Read reads buffered data. ack is the number of consumed bytes that
	// the remote should now be credited with via a WNDINC, if any.
	Read([]byte) (n int, ack int, err error)
	// ReadFrame buffers the n byte payload of a DATA frame from rd, a
	// reader that is limited to that payload.
	ReadFrame(rd io.Reader, n int) error
	SetError(error)
	SetDeadline(time.Time)
}

// inboundBuffer holds the data that has been received on a stream and not
// yet read by the application.
//
// The data lives in a queue of pooled chunks rather than one growing slice,
// so a stream holds memory in proportion to what is unread right now, and
// none at all once it has been read: not in proportion to the most it has
// ever had buffered. Every access to the chunks is made with mu held, and
// data only ever leaves by being copied out, so a chunk can go back to the
// pool the moment its last byte is read.
type inboundBuffer struct {
	cond sync.Cond
	mu   sync.Mutex

	// chunks[head:] hold the unread data, oldest first. Each is appended to
	// until full, and never resliced from the front: the read position
	// within chunks[head] is off.
	chunks [][]byte
	head   int
	off    int
	size   int // total unread bytes

	err      error
	maxSize  int
	deadline time.Time
	timer    *time.Timer

	unacked      int // bytes consumed that the remote has not been credited with yet
	ackThreshold int // unacked is always reported once it reaches this
}

func (b *inboundBuffer) Init(maxSize int) {
	b.cond.L = &b.mu
	b.maxSize = maxSize
	b.ackThreshold = max(maxSize/ackDivisor, 1)
}

// Len returns the number of unread bytes. The mutex must be held.
func (b *inboundBuffer) Len() int {
	return b.size
}

func (b *inboundBuffer) ReadFrame(rd io.Reader, n int) (err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.err != nil {
		// the frame still has to be consumed to get to the next one
		if _, err = io.Copy(io.Discard, rd); err == nil {
			err = errBufferClosed
		}
		return err
	}

	// The remote may send only what it has been credited with. Bytes that
	// the application has read but that the remote has not been credited
	// with yet (unacked) are still part of the window that it has used up.
	if b.size+b.unacked+n > b.maxSize {
		// The remote is sending more than the window it was given. Refuse
		// the frame before buffering any of it: its size is whatever the
		// remote chose, up to 16MB, and not ours to pay for. It still has to
		// be consumed to get to the next frame.
		b.err = errBufferFull
		b.cond.Broadcast()
		_, _ = io.Copy(io.Discard, rd)
		return errBufferFull
	}

	for n > 0 && err == nil {
		// append to the newest chunk if it has room, else start another
		if len(b.chunks) == b.head || len(b.last()) == cap(b.last()) {
			b.push(getChunk(n))
		}
		c := b.last()
		var m int
		m, err = io.ReadFull(rd, c[len(c):min(cap(c), len(c)+n)])
		b.chunks[len(b.chunks)-1] = c[:len(c)+m]
		b.size += m
		n -= m
	}
	if len(b.last()) == 0 {
		// nothing was read into a chunk that was just started
		b.popLast()
	}
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		// The transport ended in the middle of the frame. That is for the
		// session to discover when it tries to read the next one; here it
		// only means that there is no more of this frame to buffer.
		err = nil
	}

	b.cond.Broadcast()
	return err
}

// last returns the newest chunk, which is the one being appended to.
func (b *inboundBuffer) last() []byte {
	if len(b.chunks) == b.head {
		return nil
	}
	return b.chunks[len(b.chunks)-1]
}

// push adds an empty chunk to the tail of the queue.
func (b *inboundBuffer) push(c []byte) {
	if b.head > 0 && len(b.chunks) == cap(b.chunks) {
		// reuse the space left by chunks that have been read, not grow
		n := copy(b.chunks, b.chunks[b.head:])
		clear(b.chunks[n:])
		b.chunks = b.chunks[:n]
		b.head = 0
	}
	b.chunks = append(b.chunks, c)
}

// popLast releases the newest chunk, which must not hold unread data.
func (b *inboundBuffer) popLast() {
	if len(b.chunks) == b.head {
		return
	}
	i := len(b.chunks) - 1
	putChunk(b.chunks[i])
	b.chunks[i] = nil
	b.chunks = b.chunks[:i]
	b.resetIfEmpty()
}

// popFirst releases the oldest chunk, which must have been read completely.
func (b *inboundBuffer) popFirst() {
	putChunk(b.chunks[b.head])
	b.chunks[b.head] = nil
	b.head++
	b.off = 0
	b.resetIfEmpty()
}

func (b *inboundBuffer) resetIfEmpty() {
	if b.head == len(b.chunks) {
		b.chunks = b.chunks[:0]
		b.head = 0
		b.off = 0
	}
}

// read copies unread data into p and releases the chunks that it empties.
func (b *inboundBuffer) read(p []byte) (n int) {
	for n < len(p) && b.size > 0 {
		c := b.chunks[b.head]
		m := copy(p[n:], c[b.off:])
		n += m
		b.off += m
		b.size -= m
		if b.off == len(c) {
			b.popFirst()
		}
	}
	return n
}

// Notify readers that the deadline has arrived.
func (b *inboundBuffer) notifyDeadline() {
	// It's important that the mutex is locked for this. It ensures that an
	// in-flight timer can't broadcast before a reader gets to its condvar.Wait().
	b.mu.Lock()
	b.cond.Broadcast()
	b.mu.Unlock()
}

// Start or reset the timer.
// Must be called when the mutex is locked.
func (b *inboundBuffer) startTimerLocked(timeout time.Duration) {
	if b.timer == nil {
		b.timer = time.AfterFunc(timeout, b.notifyDeadline)
	} else {
		b.timer.Reset(timeout)
	}
}

// Stops a timer, if one is set.
// Must be called while the mutex is locked.
func (b *inboundBuffer) stopTimerLocked() {
	if b.timer != nil {
		b.timer.Stop()
	}
}

// Read reads buffered data into p, blocking until there is some.
//
// It also decides when the remote gets window credit for what has been
// consumed. Crediting every Read individually costs a WNDINC frame per Read,
// which for a consumer making small reads is far more traffic than the data
// itself. Instead, credit is accumulated and returned (as ack) only when
// either:
//
//   - the buffer has been drained. The remote may be blocked with an
//     exhausted window, and with nothing left to read there will be no later
//     Read to release it, so everything is credited now. This is what makes
//     deferring safe regardless of how large the remote believes the window
//     to be (it is configured independently on each side): the remote can
//     never be left waiting on credit while we hold any back.
//
//   - a sizeable fraction of the window has been consumed, so that a remote
//     sending into a backlogged buffer keeps getting credit steadily.
//
// No credit is returned once the remote can no longer send on the stream.
func (b *inboundBuffer) Read(p []byte) (n int, ack int, err error) {
	b.mu.Lock()
	for {
		// If the deadline is set, we need to take it into account
		if !b.deadline.IsZero() {
			// If the deadline is in the past, bail out.
			// SetDeadline will ensure that we get woken back up if it expires.
			if time.Until(b.deadline) < 0 {
				n = 0
				err = os.ErrDeadlineExceeded
				break
			}
		}

		if b.Len() != 0 {
			n = b.read(p)
			b.unacked += n
			if b.err != nil {
				// The remote has finished sending (or the stream is dead):
				// it has no use for window that it will never fill.
				b.unacked = 0
			} else if b.Len() == 0 || b.unacked >= b.ackThreshold {
				ack, b.unacked = b.unacked, 0
			}
			break
		}
		if b.err != nil {
			err = b.err
			break
		}

		b.cond.Wait()
	}
	b.mu.Unlock()
	return
}

// take waits like Read for unread data, then hands all of it over, with the
// chunks that hold it, and leaves the buffer empty. It appends the chunks to
// dst and returns them; the data starts off bytes into the first, and is n
// bytes in all. The caller must give each chunk back, whole, with putChunk
// once it is done with the data, or else leave it to the garbage collector.
//
// The data taken counts as consumed, as if it had been read. If it is at
// most early bytes, ack is the credit to announce for it now, as Read would
// for draining the buffer. Otherwise ack is 0, and the caller must announce
// the credit with ackTaken once it has passed the data on: crediting a large
// take before the data has left would let the remote fill the buffer again
// while it is still held, so that a stream held up by its destination could
// hold twice its window.
func (b *inboundBuffer) take(dst [][]byte, early int) (chunks [][]byte, off, n, ack int, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for {
		if !b.deadline.IsZero() && time.Until(b.deadline) < 0 {
			return dst, 0, 0, 0, os.ErrDeadlineExceeded
		}
		if b.size != 0 {
			break
		}
		if b.err != nil {
			return dst, 0, 0, 0, b.err
		}
		b.cond.Wait()
	}
	chunks = append(dst, b.chunks[b.head:]...)
	off, n = b.off, b.size
	clear(b.chunks)
	b.chunks, b.head, b.off, b.size = b.chunks[:0], 0, 0, 0

	b.unacked += n
	if b.err != nil {
		// as in Read: no credit once the remote has finished sending
		b.unacked = 0
	} else if n <= early {
		ack, b.unacked = b.unacked, 0
	}
	return chunks, off, n, ack, nil
}

// ackTaken returns the credit to announce for data that take handed over
// without crediting it, once that data has been passed on.
func (b *inboundBuffer) ackTaken() (ack int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err == nil {
		ack = b.unacked
	}
	b.unacked = 0
	return ack
}

func (b *inboundBuffer) SetError(err error) {
	b.mu.Lock()
	b.err = err
	b.cond.Broadcast()
	b.mu.Unlock()
}

func (b *inboundBuffer) SetDeadline(t time.Time) {
	b.mu.Lock()

	// Set the deadline and notify any readers that they need to take heed.
	// They'll figure out all of the timer management for us.
	b.deadline = t
	if timeout := time.Until(t); timeout > 0 {
		b.startTimerLocked(timeout)
	} else {
		b.stopTimerLocked()
	}

	b.cond.Broadcast()

	b.mu.Unlock()
}

func (b *inboundBuffer) Close() error {
	b.mu.Lock()
	b.stopTimerLocked()
	b.err = io.EOF
	b.cond.Broadcast()
	b.mu.Unlock()
	return nil
}

// tryRead is Read without the wait: with nothing buffered it returns 0, and
// the error that the buffer was closed with, if any. It ignores the
// deadline.
func (b *inboundBuffer) tryRead(p []byte) (n int, ack int, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.size == 0 {
		return 0, 0, b.err
	}
	n = b.read(p)
	b.unacked += n
	if b.err != nil {
		b.unacked = 0
	} else if b.size == 0 || b.unacked >= b.ackThreshold {
		ack, b.unacked = b.unacked, 0
	}
	return n, ack, nil
}
