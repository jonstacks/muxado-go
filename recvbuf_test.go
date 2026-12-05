package muxado

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

// recordingReader serves data and records the size of every read made on it.
type recordingReader struct {
	r     io.Reader
	sizes []int
}

func (rr *recordingReader) Read(p []byte) (int, error) {
	rr.sizes = append(rr.sizes, len(p))
	return rr.r.Read(p)
}

// fragmentingReader returns at most a random number of bytes, between 1 and
// max, from each read.
type fragmentingReader struct {
	r   io.Reader
	rng *rand.Rand
	max int
}

func (fr *fragmentingReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1+fr.rng.IntN(min(len(p), fr.max))]
	}
	return fr.r.Read(p)
}

func pattern(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i*7)
	}
	return b
}

// checkReleased fails if the reader holds a buffer with nothing in it, or
// holds bytes without a buffer.
func checkReleased(t *testing.T, l *lazyReader) {
	t.Helper()
	if (l.r == l.w) != (l.buf == nil) {
		t.Fatalf("buffer held=%v with %d unread bytes", l.buf != nil, l.w-l.r)
	}
}

func TestLazyReaderBypass(t *testing.T) {
	data := pattern(100000, 1)
	for _, tc := range []struct {
		name     string
		size     int // read size, made into an empty buffer
		bypassed bool
	}{
		{"header", headerReadSize, true},
		{"empty", 0, true},
		{"one", 1, false},
		{"rst-body", 4, false},
		{"header-plus-one", headerReadSize + 1, false},
		{"just-under-buffer", readBufferSize - 1, false},
		{"buffer", readBufferSize, true},
		{"over-buffer", readBufferSize + 1, true},
		{"large", 65536, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &recordingReader{r: bytes.NewReader(data)}
			l := &lazyReader{src: src}
			p := make([]byte, tc.size)
			n, err := l.Read(p)
			if err != nil || n != tc.size {
				t.Fatalf("Read(%d) = %d, %v", tc.size, n, err)
			}
			if !bytes.Equal(p, data[:n]) {
				t.Fatal("wrong data")
			}
			want := tc.size
			if !tc.bypassed {
				want = readBufferSize
			}
			if len(src.sizes) != 1 || src.sizes[0] != want {
				t.Fatalf("transport reads %v, want [%d]", src.sizes, want)
			}
			checkReleased(t, l)
			if tc.bypassed && l.buf != nil {
				t.Fatal("a bypassing read left a buffer behind")
			}
			if !tc.bypassed && l.w-l.r != readBufferSize-tc.size {
				t.Fatalf("%d bytes buffered, want %d", l.w-l.r, readBufferSize-tc.size)
			}
		})
	}
}

func TestLazyReaderServesFromBuffer(t *testing.T) {
	data := pattern(3*readBufferSize, 3)
	src := &recordingReader{r: bytes.NewReader(data)}
	l := &lazyReader{src: src}
	var got []byte

	read := func(size, want int) {
		t.Helper()
		p := make([]byte, size)
		n, err := l.Read(p)
		if err != nil || n != want {
			t.Fatalf("Read(%d) = %d, %v; want %d", size, n, err, want)
		}
		got = append(got, p[:n]...)
		checkReleased(t, l)
	}

	read(4, 4) // fills the buffer
	read(headerReadSize, headerReadSize)
	read(readBufferSize, readBufferSize-12) // short: only what is buffered
	if len(src.sizes) != 1 {
		t.Fatalf("transport reads %v, want one", src.sizes)
	}
	if l.buf != nil {
		t.Fatal("buffer not released once drained")
	}
	read(headerReadSize, headerReadSize) // empty again: bypasses
	read(2*readBufferSize, 2*readBufferSize-headerReadSize)
	if want := []int{readBufferSize, headerReadSize, 2 * readBufferSize}; fmt.Sprint(src.sizes) != fmt.Sprint(want) {
		t.Fatalf("transport reads %v, want %v", src.sizes, want)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("data was reordered or corrupted")
	}
}

// errAfterReader serves data, and returns err with the read that delivers
// its last byte. Reads after that return io.EOF, so a reader that loses err
// and reads again sees a different error.
type errAfterReader struct {
	data []byte
	err  error
	done bool
}

func (r *errAfterReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		r.done = true
		return n, r.err
	}
	return n, nil
}

func TestLazyReaderError(t *testing.T) {
	errBoom := errors.New("boom")

	t.Run("after-buffered-data", func(t *testing.T) {
		data := pattern(100, 5)
		l := &lazyReader{src: &errAfterReader{data: data, err: errBoom}}
		got := make([]byte, 0, len(data))
		for len(got) < len(data) {
			p := make([]byte, 30)
			n, err := l.Read(p)
			if err != nil {
				t.Fatalf("error %v after %d of %d bytes", err, len(got), len(data))
			}
			got = append(got, p[:n]...)
			checkReleased(t, l)
		}
		if !bytes.Equal(got, data) {
			t.Fatal("wrong data")
		}
		if n, err := l.Read(make([]byte, 30)); n != 0 || err != errBoom {
			t.Fatalf("Read = %d, %v; want 0, %v", n, err, errBoom)
		}
		checkReleased(t, l)
	})

	t.Run("with-all-data", func(t *testing.T) {
		data := pattern(30, 5)
		l := &lazyReader{src: &errAfterReader{data: data, err: errBoom}}
		p := make([]byte, 30)
		if n, err := l.Read(p); n != 30 || err != nil || !bytes.Equal(p, data) {
			t.Fatalf("Read = %d, %v; want 30, nil", n, err)
		}
		if l.buf != nil {
			t.Fatal("buffer held after the transport failed")
		}
		// the error comes with the next read, so io.ReadFull, which has
		// what it asked for, does not drop it
		if n, err := l.Read(p); n != 0 || err != errBoom {
			t.Fatalf("Read = %d, %v; want 0, %v", n, err, errBoom)
		}
	})

	t.Run("no-data", func(t *testing.T) {
		l := &lazyReader{src: &errAfterReader{err: errBoom}}
		if n, err := l.Read(make([]byte, 30)); n != 0 || err != errBoom {
			t.Fatalf("Read = %d, %v; want 0, %v", n, err, errBoom)
		}
		if l.buf != nil {
			t.Fatal("buffer held after a failed read")
		}
	})
}

// testFrame is a frame to write, and what reading it back must produce.
type testFrame struct {
	ftype   frame.Type
	id      frame.StreamId // for GOAWAY, the last stream id
	payload []byte         // DATA payload or GOAWAY debug data
	code    frame.ErrorCode
	inc     uint32
	fin     bool
}

// testFrames returns frames of every type that the framer reads, and DATA
// payloads of sizes on either side of the read buffer's limits.
func testFrames() []testFrame {
	var fs []testFrame
	sizes := []int{0, 1, 4, 7, 8, 9, 100, 4096, readBufferSize - 1, readBufferSize, readBufferSize + 1, 65536, 70000}
	for i, n := range sizes {
		id := frame.StreamId(2*i + 1)
		fs = append(fs,
			testFrame{ftype: frame.TypeData, id: id, payload: pattern(n, byte(i)), fin: i%2 == 0},
			testFrame{ftype: frame.TypeWndInc, id: id, inc: uint32(n + 1)},
			testFrame{ftype: frame.TypeRst, id: id, code: frame.ErrorCode(i)},
		)
	}
	fs = append(fs,
		testFrame{ftype: frame.TypeGoAway, id: 7, code: frame.ErrorCode(3)},
		testFrame{ftype: frame.TypeGoAway, id: 9, code: frame.ErrorCode(4), payload: []byte("bye")},
		testFrame{ftype: frame.TypeData, id: 1, payload: []byte("last")},
	)
	return fs
}

func encodeFrames(t testing.TB, fs []testFrame) []byte {
	var buf bytes.Buffer
	fr := frame.NewFramer(nil, &buf)
	for _, tf := range fs {
		var f frame.Frame
		var err error
		switch tf.ftype {
		case frame.TypeData:
			d := new(frame.Data)
			err, f = d.Pack(tf.id, tf.payload, tf.fin, false), d
		case frame.TypeWndInc:
			w := new(frame.WndInc)
			err, f = w.Pack(tf.id, tf.inc), w
		case frame.TypeRst:
			r := new(frame.Rst)
			err, f = r.Pack(tf.id, tf.code), r
		case frame.TypeGoAway:
			g := new(frame.GoAway)
			err, f = g.Pack(tf.id, tf.code, tf.payload), g
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := fr.WriteFrame(f); err != nil {
			t.Fatal(err)
		}
	}
	return buf.Bytes()
}

// decodeFrames reads frames from fr and checks them against want. DATA
// payloads are read the way a stream reads them, into an inboundBuffer.
func decodeFrames(t *testing.T, fr frame.Framer, want []testFrame) {
	t.Helper()
	for i, tf := range want {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		id := f.StreamId()
		if g, ok := f.(*frame.GoAway); ok {
			id = g.LastStreamId()
		}
		if f.Type() != tf.ftype || id != tf.id {
			t.Fatalf("frame %d: got %v with id %d, want %v with id %d", i, f.Type(), id, tf.ftype, tf.id)
		}
		switch f := f.(type) {
		case *frame.Data:
			var b inboundBuffer
			b.Init(1 << 20)
			if err := b.ReadFrame(f.Reader(), int(f.Length())); err != nil {
				t.Fatalf("frame %d: %v", i, err)
			}
			got := make([]byte, b.Len())
			b.read(got)
			if !bytes.Equal(got, tf.payload) || f.Fin() != tf.fin {
				t.Fatalf("frame %d: DATA of %d bytes fin=%v, want %d fin=%v", i, len(got), f.Fin(), len(tf.payload), tf.fin)
			}
		case *frame.WndInc:
			if f.WindowIncrement() != tf.inc {
				t.Fatalf("frame %d: increment %d, want %d", i, f.WindowIncrement(), tf.inc)
			}
		case *frame.Rst:
			if f.ErrorCode() != tf.code {
				t.Fatalf("frame %d: code %v, want %v", i, f.ErrorCode(), tf.code)
			}
		case *frame.GoAway:
			debug, err := io.ReadAll(f.Debug())
			if err != nil {
				t.Fatalf("frame %d: %v", i, err)
			}
			if f.ErrorCode() != tf.code || !bytes.Equal(debug, tf.payload) {
				t.Fatalf("frame %d: GOAWAY %v %q, want %v %q", i, f.ErrorCode(), debug, tf.code, tf.payload)
			}
		}
	}
	if f, err := fr.ReadFrame(); err != io.EOF {
		t.Fatalf("after the last frame: %v, %v; want EOF", f, err)
	}
}

// TestFramerOverLazyReader reads every kind of frame through the read buffer
// from transports that return data in pieces of every size.
func TestFramerOverLazyReader(t *testing.T) {
	want := testFrames()
	wire := encodeFrames(t, want)
	sources := map[string]func() io.Reader{
		"whole":    func() io.Reader { return bytes.NewReader(wire) },
		"one-byte": func() io.Reader { return iotest.OneByteReader(bytes.NewReader(wire)) },
		"half":     func() io.Reader { return iotest.HalfReader(bytes.NewReader(wire)) },
		"data-err": func() io.Reader { return iotest.DataErrReader(bytes.NewReader(wire)) },
	}
	for seed := range uint64(8) {
		for _, max := range []int{7, 100, 5000, 40000} {
			sources[fmt.Sprintf("fragment-%d-seed-%d", max, seed)] = func() io.Reader {
				return &fragmentingReader{r: bytes.NewReader(wire), rng: rand.New(rand.NewPCG(seed, 0)), max: max}
			}
		}
	}
	for name, src := range sources {
		t.Run(name, func(t *testing.T) {
			l := &lazyReader{src: src()}
			decodeFrames(t, frame.NewFramer(l, nil), want)
			checkReleased(t, l)
			if l.buf != nil {
				t.Fatal("buffer held at the end of the input")
			}
		})
	}
}

// TestFramerReadSizes checks the reads that the framer and a stream's buffer
// make, and so which of them the read buffer serves.
func TestFramerReadSizes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fs    []testFrame
		reads []int
	}{
		// header bypasses, the body is buffered and the next frame
		// arrives with it
		{"rst+rst", []testFrame{
			{ftype: frame.TypeRst, id: 1}, {ftype: frame.TypeRst, id: 3},
		}, []int{headerReadSize, readBufferSize, headerReadSize}},
		// a small payload is buffered along with the frames after it
		{"small-data+wndinc", []testFrame{
			{ftype: frame.TypeData, id: 1, payload: pattern(64, 1)}, {ftype: frame.TypeWndInc, id: 1, inc: 1},
		}, []int{headerReadSize, readBufferSize, headerReadSize}},
		// a large payload goes straight into the stream's chunk
		{"large-data", []testFrame{
			{ftype: frame.TypeData, id: 1, payload: pattern(65536, 1)},
		}, []int{headerReadSize, 65536, headerReadSize}},
		{"16K-data", []testFrame{
			{ftype: frame.TypeData, id: 1, payload: pattern(readBufferSize, 1)},
		}, []int{headerReadSize, readBufferSize, headerReadSize}},
		{"goaway", []testFrame{
			{ftype: frame.TypeGoAway, code: 1},
		}, []int{headerReadSize, headerReadSize, headerReadSize}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &recordingReader{r: bytes.NewReader(encodeFrames(t, tc.fs))}
			decodeFrames(t, frame.NewFramer(&lazyReader{src: src}, nil), tc.fs)
			if fmt.Sprint(src.sizes) != fmt.Sprint(tc.reads) {
				t.Fatalf("transport reads %v, want %v", src.sizes, tc.reads)
			}
		})
	}
}

func TestFramerOverLazyReaderTruncated(t *testing.T) {
	wire := encodeFrames(t, []testFrame{
		{ftype: frame.TypeRst, id: 1},
		{ftype: frame.TypeData, id: 3, payload: pattern(1000, 2)},
	})
	rst := headerReadSize + 4

	t.Run("mid-header", func(t *testing.T) {
		fr := frame.NewFramer(&lazyReader{src: bytes.NewReader(wire[:rst+3])}, nil)
		if _, err := fr.ReadFrame(); err != nil {
			t.Fatal(err)
		}
		if _, err := fr.ReadFrame(); err != io.ErrUnexpectedEOF {
			t.Fatalf("got %v, want %v", err, io.ErrUnexpectedEOF)
		}
	})

	t.Run("mid-payload", func(t *testing.T) {
		fr := frame.NewFramer(&lazyReader{src: bytes.NewReader(wire[:rst+headerReadSize+500])}, nil)
		if _, err := fr.ReadFrame(); err != nil {
			t.Fatal(err)
		}
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(f.(*frame.Data).Reader())
		if len(got) != 500 || err != nil {
			t.Fatalf("read %d bytes of the payload, %v; want 500", len(got), err)
		}
		if _, err := fr.ReadFrame(); err != io.EOF {
			t.Fatalf("got %v, want EOF", err)
		}
	})
}

// fragmentingConn is a transport that returns reads in pieces of random size.
type fragmentingConn struct {
	net.Conn
	mu  sync.Mutex
	rng *rand.Rand
	max int
}

func (c *fragmentingConn) Read(p []byte) (int, error) {
	if len(p) > 1 {
		c.mu.Lock()
		p = p[:1+c.rng.IntN(min(len(p), c.max))]
		c.mu.Unlock()
	}
	return c.Conn.Read(p)
}

// TestSessionOverFragmentingTransport echoes data on several streams over
// transports that deliver it a byte, or a few bytes, at a time.
func TestSessionOverFragmentingTransport(t *testing.T) {
	for _, tc := range []struct {
		name  string
		max   int
		sizes []int
	}{
		{"one-byte", 1, []int{1, 9, 300, readBufferSize + 1}},
		{"fragment-7", 7, []int{1, 9, 300, 4096, readBufferSize + 1}},
		{"fragment-5000", 5000, []int{1, 9, 300, 4096, readBufferSize - 1, readBufferSize, readBufferSize + 1, 100000}},
		{"fragment-40000", 40000, []int{1, 9, 300, 4096, readBufferSize - 1, readBufferSize, readBufferSize + 1, 100000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cc, sc := net.Pipe()
			client := Client(&fragmentingConn{Conn: cc, rng: rand.New(rand.NewPCG(1, 2)), max: tc.max}, nil)
			server := Server(&fragmentingConn{Conn: sc, rng: rand.New(rand.NewPCG(3, 4)), max: tc.max}, nil)
			defer client.Close()
			defer server.Close()
			go serveEchoAll(server)

			var wg sync.WaitGroup
			for s := range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := echoSizes(client, tc.sizes, byte(s)); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
		})
	}
}

// serveEchoAll echoes everything received on each stream until the stream is
// half-closed, then closes it.
func serveEchoAll(sess Session) {
	for {
		str, err := sess.AcceptStream()
		if err != nil {
			return
		}
		go func() {
			defer str.Close()
			_, _ = io.Copy(str, str)
		}()
	}
}

// echoSizes opens a stream, writes a message of each size, and checks that
// all of it comes back.
func echoSizes(sess Session, sizes []int, seed byte) error {
	str, err := sess.OpenStream()
	if err != nil {
		return err
	}
	defer str.Close()
	var sent []byte
	for i, n := range sizes {
		sent = append(sent, pattern(n, seed+byte(i))...)
	}
	errc := make(chan error, 1)
	go func() {
		for i, n := range sizes {
			if _, err := str.Write(pattern(n, seed+byte(i))); err != nil {
				errc <- err
				return
			}
		}
		errc <- str.CloseWrite()
	}()
	got, err := io.ReadAll(str)
	if err != nil {
		return err
	}
	if err := <-errc; err != nil {
		return err
	}
	if !bytes.Equal(got, sent) {
		return fmt.Errorf("echoed %d bytes, sent %d, or they differ", len(got), len(sent))
	}
	return nil
}

// readWatchConn records the size of the transport read in progress, and how
// many reads were made through the read buffer.
type readWatchConn struct {
	net.Conn
	pending  atomic.Int64 // size of the read in progress, -1 if none
	buffered atomic.Int64
}

func (c *readWatchConn) Read(p []byte) (int, error) {
	if len(p) == readBufferSize {
		c.buffered.Add(1)
	}
	c.pending.Store(int64(len(p)))
	n, err := c.Conn.Read(p)
	c.pending.Store(-1)
	return n, err
}

// TestIdleSessionHoldsNoReadBuffer checks that once traffic stops, a session
// waits for the next frame in a header-sized transport read. The read
// buffer only lets such a read through to the transport when it is empty,
// and an empty buffer is always released, so a session waiting there holds
// no read buffer.
func TestIdleSessionHoldsNoReadBuffer(t *testing.T) {
	cc, sc := net.Pipe()
	cw, sw := &readWatchConn{Conn: cc}, &readWatchConn{Conn: sc}
	client, server := Client(cw, nil), Server(sw, nil)
	defer client.Close()
	defer server.Close()
	go serveEchoAll(server)

	waitIdle := func(when string) {
		t.Helper()
		for _, c := range []*readWatchConn{cw, sw} {
			deadline := time.Now().Add(5 * time.Second)
			for c.pending.Load() != headerReadSize {
				if time.Now().After(deadline) {
					t.Fatalf("%s: session waits in a %d byte transport read, want %d", when, c.pending.Load(), headerReadSize)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}

	waitIdle("before any streams")
	// many streams at once, so that frames arrive together and are read
	// through the buffer
	var wg sync.WaitGroup
	for s := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := echoSizes(client, []int{1, 64, 300, 5000, readBufferSize + 1}, byte(s)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	waitIdle("after traffic")
	if cw.buffered.Load()+sw.buffered.Load() == 0 {
		t.Fatal("no reads went through the read buffer")
	}
}

// scriptedConn is a transport whose reads deliver data and then fail. Writes
// are discarded.
type scriptedConn struct {
	errAfterReader
}

func (c *scriptedConn) Write(p []byte) (int, error) { return len(p), nil }
func (c *scriptedConn) Close() error                { return nil }

// TestSessionReadBufferErrors checks that frames delivered by the transport
// along with an error are handled before the error ends the session.
func TestSessionReadBufferErrors(t *testing.T) {
	errBoom := errors.New("transport failed")
	frames := encodeFrames(t, []testFrame{
		{ftype: frame.TypeData, id: 1, payload: []byte("hello")},
		{ftype: frame.TypeData, id: 1, payload: []byte(" world"), fin: true},
	})
	frames[3] |= byte(frame.FlagDataSyn)
	// a frame that opens another stream, cut off in its payload
	truncated := encodeFrames(t, []testFrame{{ftype: frame.TypeData, id: 3, payload: pattern(100, 1)}})[:50]
	truncated[3] |= byte(frame.FlagDataSyn)

	for _, tc := range []struct {
		name    string
		tail    []byte // after the two frames
		err     error
		wantErr error
	}{
		{"error-after-frames", nil, errBoom, errBoom},
		{"error-mid-header", []byte{0, 0, 9}, errBoom, errBoom},
		{"eof-mid-payload", truncated, io.EOF, eofPeer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := append(bytes.Clone(frames), tc.tail...)
			conn := &scriptedConn{errAfterReader{data: data, err: tc.err}}
			sess := Server(conn, nil)
			defer sess.Close()

			str, err := sess.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(str)
			if string(got) != "hello world" {
				t.Fatalf("stream read %q, %v; want %q", got, err, "hello world")
			}
			if err, _, _ := sess.Wait(); err != tc.wantErr {
				t.Fatalf("session died with %v, want %v", err, tc.wantErr)
			}
		})
	}
}
