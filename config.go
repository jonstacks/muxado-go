package muxado

import (
	"io"
	"sync"

	"golang.ngrok.com/muxado/v2/frame"
)

var zeroConfig Config

func init() {
	zeroConfig.initDefaults()
}

type Config struct {
	// Maximum size of unread data to receive and buffer (per-stream). Default 256KB.
	MaxWindowSize uint32
	// Maximum number of inbound streams to queue for Accept(). Default 128.
	AcceptBacklog uint32
	// Function creating the Session's framer. Deafult frame.NewFramer()
	//
	// It is not given the transport itself. The reader reads the transport
	// through the session's read buffer and is only used by the session's
	// reader goroutine; the writer is the session's send queue.
	NewFramer func(io.Reader, io.Writer) frame.Framer

	// AsyncWrite makes a stream's Write return as soon as the session has
	// taken its bytes for sending, as a write to a socket does, rather than
	// once they have been written to the transport. Default false.
	//
	// The session copies what a Write is given into its send buffer, which
	// holds about 64KB (and one more frame of a Write that waited for room)
	// besides what is being written to the transport at that moment. With
	// AsyncWrite set, Write still waits for room in that buffer and for the
	// remote's flow-control window, but not for the transport:
	//
	//   - A small Write to a transport that has stopped taking writes
	//     succeeds, until the send buffer is full. Only a Write that then
	//     has to wait for room times out (or fails when the stream or
	//     session is closed).
	//   - The write deadline applies to waiting for room and for window.
	//     On a timeout, Write returns n and a WriteTimeout error: p[:n] was
	//     taken and will be sent, and p[n:] was not, so writing p[n:] again
	//     sends the data exactly once. The same holds without AsyncWrite.
	//   - n, and a nil error, mean that the bytes were taken for sending,
	//     not that they reached the transport. Bytes taken are sent in order
	//     and once, unless the session dies first, in which case they may be
	//     lost. A Write that returned nil gives no other notice of that:
	//     Session.Wait reports why the session died.
	//   - Session.Close writes what has been taken only within the time that
	//     it allows for its GOAWAY frame to be written (250ms), and then
	//     closes the transport. If the remote is not reading, what is still
	//     buffered is lost.
	//   - Stream Close and CloseWrite behave the same in either mode: they
	//     queue a FIN after the stream's data and return without waiting for
	//     it to be written.
	//
	// Without AsyncWrite, Write returns once its bytes have been written to
	// the transport, so a Write to a transport that has stopped taking writes
	// times out at its deadline however small it is.
	//
	// Both ends of a session may use either mode; the wire is the same.
	AsyncWrite bool

	// OnDemandWriter runs the session's writer goroutine, which writes what
	// streams have queued to the transport, only while there is something
	// to write. It is started when something is queued and exits once it has
	// written everything, so an idle session has one goroutine (its reader)
	// rather than two. Default false.
	//
	// It saves a goroutine and its stack for each idle session, which counts
	// on servers that hold many mostly idle sessions. The cost is starting a
	// goroutine for each write that finds the writer gone. That shows when
	// writes come one at a time, each written before the next is queued:
	// up to about 10% more time per small message on a single stream over
	// TLS in this package's benchmarks. When many streams are busy the
	// writer seldom runs out of work, and it does not show. Nothing else
	// changes: frames are written in the same order and as promptly, and
	// the two ends of a session need not agree on this setting.
	OnDemandWriter bool

	// allow safe concurrent initialization
	initOnce sync.Once

	// Function to create new streams
	newStream streamFactory
}

func (c *Config) initDefaults() {
	c.initOnce.Do(func() {
		if c.MaxWindowSize == 0 {
			c.MaxWindowSize = 0x40000 // 256KB
		}
		if c.AcceptBacklog == 0 {
			c.AcceptBacklog = 128
		}
		if c.NewFramer == nil {
			c.NewFramer = frame.NewFramer
		}
		if c.newStream == nil {
			c.newStream = newStream
		}
	})
}
