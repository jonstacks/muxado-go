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

var (
	resetRemoveDelay = 5 * time.Second
	closeError       = newErr(StreamClosed, errors.New("stream closed"))
)

const (
	halfClosedInbound  = 0x1
	halfClosedOutbound = 0x2
	fullyClosed        = 0x3
)

type stream struct {
	synOnce   uint32    // == 0 only if we should send a syn on the next data frame
	resetOnce sync.Once // == 1 only if we sent a reset to close this connection

	// just for embedding purposes to avoid heap alloc, use 'window' and 'buf'
	windowImpl condWindow
	bufImpl    inboundBuffer

	id             frame.StreamId         // stream id (const)
	session        sessionPrivate         // the parent session (const)
	buf            buffer                 // buffer for data coming in from the remote side
	window         windowManager          // manages the outbound window
	writer         sync.Mutex             // only one writer at a time
	deadlineMu     sync.Mutex             // protects writeDeadline; never held while blocking
	writeDeadline  time.Time              // deadline for writes
	closing        atomic.Bool            // Close() has been called: abandon a Write in progress
	credit         atomic.Uint64          // window credit owed to the remote and not yet in a WNDINC frame
	finSent        bool                   // a FIN has been queued (protected by writer)
	sqReg          waitReg                // where the window channel waits on the send queue (protected by the session's sq.mu)
	turn           turnState              // where a Write stands in the send queue's turns (protected by the session's sq.mu)
	onData         atomic.Pointer[func()] // called by the reader goroutine when data is buffered; see notifyData
	windowSize     uint32                 // max window size
	halfCloseMutex sync.Mutex             // synchornizes access to half-close tracking state
	closedState    uint8                  // used for determining when both in/out streams are closed
}

// private interface for Streams to call Sessions
type sessionPrivate interface {
	Session
	writeFrame(frame.Frame, time.Time) error
	writeFrameAsync(frame.Frame) error
	sendData(st *stream, buf []byte, fin bool) (int, error)
	queueCredit(st *stream)
	die(error) error
	removeStream(frame.StreamId)
}

// //////////////////////////////
// public interface
// //////////////////////////////

// newStream makes a stream. fin reports whether the remote's SYN also carried a
// FIN. It is not used here: a FIN only ends what the remote sends, which
// handleStreamData records when it handles that first frame, and this side can
// still write.
func newStream(sess sessionPrivate, id frame.StreamId, windowSize uint32, fin bool, init bool) streamPrivate {
	str := &stream{
		id:         id,
		session:    sess,
		windowSize: windowSize,
	}
	if !init {
		str.synOnce = 1
	}
	str.windowImpl.Init(int(windowSize))
	str.window = &str.windowImpl
	str.bufImpl.Init(int(windowSize))
	str.buf = &str.bufImpl
	return str
}

func (s *stream) Write(buf []byte) (n int, err error) {
	return s.write(buf, false)
}

func (s *stream) Read(buf []byte) (int, error) {
	// read from the buffer
	n, ack, err := s.buf.Read(buf)
	if ack > 0 {
		// tell the remote that it may send more
		s.sendWindowUpdate(uint32(ack))
	}
	return n, err
}

// writeToEarlyCredit is the most data that WriteTo credits the remote with
// before passing it on: the size of the buffer that io.Copy reads through.
const writeToEarlyCredit = 32 << 10

// WriteTo writes what the remote sends on the stream to w, as it arrives,
// until the remote closes the stream or an error occurs. It implements
// io.WriterTo, so that io.Copy from a stream writes straight from the
// stream's receive buffer instead of copying through a buffer of its own.
//
// It returns the number of bytes written to w. Like Read, it ends at the
// stream's read deadline, with os.ErrDeadlineExceeded, and when the stream is
// closed or reset. When the remote has closed the stream it returns a nil
// error, as io.Copy does. If w fails, what WriteTo took from the stream for
// that write is lost, as it would be from io.Copy's buffer.
func (s *stream) WriteTo(w io.Writer) (total int64, err error) {
	var arr [8][]byte
	var bufs net.Buffers
	for {
		chunks, off, k, ack, err := s.bufImpl.take(arr[:0], writeToEarlyCredit)
		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return total, err
		}
		// Credit for a small take goes out before the data is passed on,
		// as Read's would, so that the remote need not wait for w. A large
		// one is credited only once w has it, so that a stream whose
		// destination is stuck holds no more than a stream copied through
		// io.Copy's buffer would: the window, and one buffer's worth.
		late := k > writeToEarlyCredit
		if ack > 0 {
			s.sendWindowUpdate(uint32(ack))
		}
		var werr error
		if len(chunks) == 1 {
			var n int
			n, werr = w.Write(chunks[0][off:])
			if werr == nil && n != k {
				werr = io.ErrShortWrite
			}
			total += int64(n)
		} else {
			// Data that arrived in small frames is in many small chunks.
			// A destination that can take them in one write (a
			// *net.TCPConn, with writev) does, as it would take one write
			// from io.Copy's buffer; any other gets a write per chunk.
			bufs = append(bufs[:0], chunks...)
			bufs[0] = bufs[0][off:]
			v := bufs // WriteTo consumes the slice it is called on
			var n int64
			n, werr = v.WriteTo(w)
			if werr == nil && n != int64(k) {
				werr = io.ErrShortWrite
			}
			total += n
			clear(bufs)
		}
		// Chunks go back to the pool only once w has taken them all. A
		// failed w may not be done with what it was given: leave that to
		// the garbage collector rather than hand it to another stream.
		for i, c := range chunks {
			if werr == nil {
				putChunk(c)
			}
			chunks[i] = nil
		}
		if late {
			if ack := s.bufImpl.ackTaken(); ack > 0 {
				s.sendWindowUpdate(uint32(ack))
			}
		}
		if werr != nil {
			return total, werr
		}
	}
}

// Close closes the stream in a manner that attempts to emulate a net.Conn's Close():
//   - It calls CloseWrite() to half-close the stream on the remote side
//   - It calls closeWith() so that all future Read/Write operations will fail
//   - If the stream receives another STREAM_DATA frame (except an empty one with a FIN)
//     from the remote side, it will send a STREAM_RST with a CANCELED error code
//
// Like CloseWrite, it returns once the FIN is queued, without waiting for it
// to be written to the transport. A Write in progress gives up; the bytes it
// has already queued are still sent, ahead of the FIN.
func (s *stream) Close() error {
	_ = s.bufImpl.Close()
	// a Write in progress must not keep Close waiting: tell it to give up,
	// so that CloseWrite can have the writer lock
	s.closing.Store(true)
	s.windowImpl.poke()
	_ = s.CloseWrite()
	s.closeWith(closeError)
	return nil
}

func (s *stream) SetDeadline(deadline time.Time) (err error) {
	if err = s.SetReadDeadline(deadline); err != nil {
		return
	}
	if err = s.SetWriteDeadline(deadline); err != nil {
		return
	}
	return
}

func (s *stream) SetReadDeadline(dl time.Time) error {
	s.buf.SetDeadline(dl)
	return nil
}

// SetWriteDeadline sets the deadline for future writes and for a Write in
// progress. It does not wait for a Write in progress.
func (s *stream) SetWriteDeadline(dl time.Time) error {
	s.deadlineMu.Lock()
	s.writeDeadline = dl
	s.deadlineMu.Unlock()
	// wake a Write that is waiting, so that it sees the new deadline
	s.windowImpl.poke()
	return nil
}

func (s *stream) getWriteDeadline() time.Time {
	s.deadlineMu.Lock()
	defer s.deadlineMu.Unlock()
	return s.writeDeadline
}

// CloseWrite half-closes the stream: it queues a FIN after whatever this
// stream has already queued, and later Writes fail. It returns once the FIN is
// queued, without waiting for it to be written to the transport, so it never
// waits on a slow or stalled peer. The session still writes it: Session.Close
// writes what is queued, within the time it allows for its GOAWAY.
func (s *stream) CloseWrite() error {
	_, err := s.write([]byte{}, true)
	return err
}

func (s *stream) Id() uint32 {
	return uint32(s.id)
}

func (s *stream) Session() Session {
	return s.session
}

func (s *stream) LocalAddr() net.Addr {
	return s.session.LocalAddr()
}

func (s *stream) RemoteAddr() net.Addr {
	return s.session.RemoteAddr()
}

// ///////////////////////////////////
// session's stream interface
// ///////////////////////////////////
func (s *stream) handleStreamData(f *frame.Data) error {
	// skip writing for zero-length frames (typically for sending FIN)
	if f.Length() > 0 {
		// write the data into the buffer
		switch err := s.buf.ReadFrame(f.Reader(), int(f.Length())); err {
		case nil:
			if fn := s.onData.Load(); fn != nil {
				(*fn)()
			}
		case errBufferFull:
			s.resetWith(FlowControlError, flowControlViolated)
		case closeError:
			// We're trying to emulate net.Conn's Close() behavior where we close our side of the connection,
			// and if we get any more frames from the other side, we RST it.
			s.resetWith(StreamClosed, streamClosed)
		case errBufferClosed:
			// there was already an error set
			s.resetWith(StreamClosed, streamClosed)
		default:
			// the transport returned some sort of IO error
			return err
		}
	}
	if f.Fin() {
		s.buf.SetError(io.EOF)
		s.maybeRemove(halfClosedInbound)
	}
	return nil
}

func (s *stream) handleStreamRst(f *frame.Rst) error {
	s.closeWith(newErr(ErrorCode(f.ErrorCode()), fmt.Errorf("Stream reset by peer with remote error code: %d", f.ErrorCode())))
	return nil
}

func (s *stream) handleStreamWndInc(f *frame.WndInc) error {
	s.window.Increment(int(f.WindowIncrement()))
	return nil
}

func (s *stream) closeWith(err error) {
	s.window.SetError(err)
	s.buf.SetError(err)
	s.removeFromSession()
}

////////////////////////////////
// internal methods
////////////////////////////////

func (s *stream) removeFromSession() {
	s.session.removeStream(s.id)
}

func (s *stream) closeWithAndRemoveLater(err error) {
	s.window.SetError(err)
	s.buf.SetError(err)
	time.AfterFunc(resetRemoveDelay, s.removeFromSession)
}

func (s *stream) maybeRemove(closeFlag uint8) {
	s.halfCloseMutex.Lock()
	s.closedState |= closeFlag
	remove := s.closedState == fullyClosed
	s.halfCloseMutex.Unlock()

	if remove {
		s.removeFromSession()
	}
}

func (s *stream) resetWith(errorCode ErrorCode, resetErr error) {
	// only ever send one reset
	s.resetOnce.Do(func() {
		// close the stream
		s.closeWithAndRemoveLater(resetErr)

		// make the reset frame
		rst := new(frame.Rst)
		if err := rst.Pack(s.id, frame.ErrorCode(errorCode)); err != nil {
			_ = s.session.die(newErr(InternalError, fmt.Errorf("failed to pack RST frame: %v", err)))
			return
		}

		// No DATA can follow the RST: the window was closed above, and a
		// DATA frame takes window in the same critical section that queues
		// it. (A bare FIN can, and the remote ignores it.) So there is no
		// need to wait for a Write in progress, and the
		// reader goroutine, which is where resets come from, never waits
		// on the write path.
		_ = s.session.writeFrameAsync(rst)
	})
}

func (s *stream) write(buf []byte, fin bool) (n int, err error) {
	// only one writer at a time, so that concurrent writes do not interleave
	s.writer.Lock()
	n, err = s.session.sendData(s, buf, fin)
	s.writer.Unlock()
	return
}

// wait waits on behalf of a Write for the stream's window channel, which
// is signalled when the window changes, by Close and SetWriteDeadline, and by
// the session's writer when the Write has asked it to. It gives up when the
// stream's write deadline passes, when the stream is closed, or when the
// session dies. Unless the Write has queued everything and is waiting for it
// to be written, it also gives up when the stream is reset: what is queued
// is sent whatever happens, and once it has been sent the Write has done
// what it was asked to.
func (s *stream) wait(sess *session, w *waiter, queued bool) error {
	// Whatever changes from here on signals kick, which exists now. Check
	// what may have changed before it existed.
	kick, err := s.windowImpl.kick()
	if s.closing.Load() {
		return closeError
	}
	if err != nil && !queued {
		return err
	}
	return w.wait(sess, kick, s.getWriteDeadline())
}

// notifyData has fn called whenever data has been buffered for the stream to
// be read. It is called on the session's reader goroutine, so it must not
// block. It is for a reader that reads with tryRead when told to, rather
// than waiting in Read.
func (s *stream) notifyData(fn func()) {
	s.onData.Store(&fn)
}

// tryRead reads what is buffered, as Read does, but returns 0 rather than
// wait when nothing is.
func (s *stream) tryRead(buf []byte) (int, error) {
	n, ack, err := s.bufImpl.tryRead(buf)
	if ack > 0 {
		s.sendWindowUpdate(uint32(ack))
	}
	return n, err
}

// sendWindowUpdate tells the remote that it may send inc more bytes.
//
// It does not send a frame. It adds inc to what the stream owes the remote,
// and if nothing was owed yet, asks the session's writer to announce it.
// The writer makes one WNDINC frame of everything owed when it next writes
// to the transport, so credit granted by several Reads in the meantime goes
// out in one frame, and a Read never waits for the transport.
func (s *stream) sendWindowUpdate(inc uint32) {
	if s.credit.Add(uint64(inc)) == uint64(inc) {
		// nothing was owed, so the writer does not know about this stream
		s.session.queueCredit(s)
	}
}
