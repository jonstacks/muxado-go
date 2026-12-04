package muxado

import (
	"bytes"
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
	ReadFrom(io.Reader) (int64, error)
	SetError(error)
	SetDeadline(time.Time)
}

type inboundBuffer struct {
	cond sync.Cond
	mu   sync.Mutex
	bytes.Buffer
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

func (b *inboundBuffer) ReadFrom(rd io.Reader) (n int64, err error) {
	var n64 int64
	b.mu.Lock()
	if b.err != nil {
		// the frame still has to be consumed to get to the next one
		if _, err = io.Copy(io.Discard, rd); err == nil {
			err = errBufferClosed
		}
		goto DONE
	}

	n64, err = b.Buffer.ReadFrom(rd)
	n += n64
	if b.Len() > b.maxSize {
		err = errBufferFull
		b.err = errBufferFull
	}

	b.cond.Broadcast()
DONE:
	b.mu.Unlock()
	return n, err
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
			n, err = b.Buffer.Read(p)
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
