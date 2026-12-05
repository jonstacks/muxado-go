package muxado

import "io"

// readBufferSize is the size of the buffer that small transport reads go
// through. It is one of the chunk sizes, so the buffer comes from the same
// pool as send and receive chunks.
const readBufferSize = chunkSize2

// headerReadSize is the size of the read that the framer makes for a frame
// header.
const headerReadSize = 8

// lazyReader sits between the transport and the framer. Only the session's
// reader goroutine uses it.
//
// Reading the transport directly, every frame costs at least two reads: one
// for the 8 byte header and one for the body. Through lazyReader, a small
// read takes as much as the transport has ready, up to readBufferSize, and
// later reads are served from what is left over, so the frames that arrived
// together (the common case when the remote sends several in one write) are
// parsed without going back to the transport.
//
// The buffer exists only while it holds unread bytes: it is taken from the
// chunk pool for a read and given back the moment its last byte is
// consumed. Two kinds of read bypass it and go straight to the transport:
//
//   - a header read when nothing is buffered. That is the read that an idle
//     session is blocked in, so an idle session holds no read buffer.
//   - a read of readBufferSize or more. A large DATA payload is read
//     straight into the stream's receive chunk instead of being copied
//     twice.
//
// Reads that find bytes buffered are served from the buffer only, so they
// may be short; the framer and the stream buffer read with io.ReadFull.
type lazyReader struct {
	src  io.Reader
	buf  []byte // from getChunk, nil when nothing is buffered
	r, w int    // buf[r:w] is unread
	err  error  // returned by src along with buffered bytes; reported once they are read
}

func (l *lazyReader) Read(p []byte) (int, error) {
	if l.r < l.w {
		n := copy(p, l.buf[l.r:l.w])
		l.r += n
		if l.r == l.w {
			l.release()
		}
		return n, nil
	}
	if l.err != nil {
		err := l.err
		l.err = nil
		return 0, err
	}
	if len(p) == headerReadSize || len(p) >= readBufferSize || len(p) == 0 {
		return l.src.Read(p)
	}
	buf := getChunk(readBufferSize)
	buf = buf[:cap(buf)]
	n, err := l.src.Read(buf)
	if n <= 0 {
		putChunk(buf)
		return 0, err
	}
	m := copy(p, buf[:n])
	if m == n {
		putChunk(buf)
	} else {
		l.buf, l.r, l.w = buf, m, n
	}
	// An error is reported by the next read, not with the bytes: a caller
	// that has all it asked for, like io.ReadFull, would drop it.
	l.err = err
	return m, nil
}

// release gives the buffer back to the pool, discarding anything unread.
func (l *lazyReader) release() {
	if l.buf != nil {
		putChunk(l.buf)
	}
	l.buf, l.r, l.w = nil, 0, 0
}
