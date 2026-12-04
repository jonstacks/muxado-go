package muxado

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"runtime"
	"testing"
	"testing/iotest"
)

// onlyReader hides everything but Read, so that a reader cannot be
// type-asserted to a faster interface such as io.WriterTo.
type onlyReader struct{ io.Reader }

// BenchmarkDiscardOnClosedStream measures what it costs to receive a DATA
// frame for a stream that has been closed locally, which is what happens
// for as long as the remote keeps sending after a Close.
func BenchmarkDiscardOnClosedStream(b *testing.B) {
	var buf inboundBuffer
	buf.Init(0x40000)
	buf.SetError(closeError)
	const frameSize = 32 * 1024
	payload := make([]byte, frameSize)
	rd := bytes.NewReader(payload)
	lr := &io.LimitedReader{R: onlyReader{rd}}
	b.SetBytes(frameSize)
	b.ReportAllocs()
	for b.Loop() {
		rd.Reset(payload)
		lr.N = frameSize
		_ = buf.ReadFrame(lr, frameSize)
	}
}

// errReader returns data and then fails with err.
type errReader struct {
	data []byte
	err  error
}

func (r *errReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// dribbleReader returns at most max bytes per Read.
type dribbleReader struct {
	r   io.Reader
	max int
}

func (d *dribbleReader) Read(p []byte) (int, error) {
	return d.r.Read(p[:min(len(p), d.max)])
}

// The buffer must hand back exactly the bytes it was given, in order,
// whatever the sizes of the frames going in and of the reads coming out.
// A plain bytes.Buffer is the model.
func TestInboundBufferMatchesModel(t *testing.T) {
	t.Parallel()
	frameSizes := []int{1, 4, 100, chunkSize0 - 1, chunkSize0, chunkSize0 + 1, chunkSize1, chunkSize2 + 5, chunkSize3 - 1, chunkSize3, chunkSize3 + 1, 3*chunkSize3 + 17}
	readSizes := []int{0, 1, 3, 64, chunkSize0, 4000, chunkSize2, 32 * 1024, 300 * 1024}

	for seed := int64(0); seed < 20; seed++ {
		rng := rand.New(rand.NewSource(seed))
		const window = 4 * 1024 * 1024
		var b inboundBuffer
		b.Init(window)
		var model bytes.Buffer
		var next byte // every byte written is the next in a repeating sequence

		for op := 0; op < 3000; op++ {
			if model.Len() == 0 || rng.Intn(5) < 2 {
				n := frameSizes[rng.Intn(len(frameSizes))]
				if model.Len()+n > window {
					continue
				}
				frame := make([]byte, n)
				for i := range frame {
					frame[i] = next
					next++
				}
				model.Write(frame)
				// deliver it in dribs and drabs, as a transport would
				var rd io.Reader = bytes.NewReader(frame)
				switch rng.Intn(3) {
				case 0:
					rd = iotest.HalfReader(rd)
				case 1:
					rd = &dribbleReader{rd, 1 + rng.Intn(3000)}
				}
				if err := b.ReadFrame(&io.LimitedReader{R: rd, N: int64(n)}, n); err != nil {
					t.Fatalf("seed %d: ReadFrame(%d): %v", seed, n, err)
				}
			} else {
				p := make([]byte, readSizes[rng.Intn(len(readSizes))])
				want := make([]byte, len(p))
				wantN, _ := model.Read(want)
				n, _, err := b.Read(p)
				if err != nil {
					t.Fatalf("seed %d: Read: %v", seed, err)
				}
				if n != wantN || !bytes.Equal(p[:n], want[:wantN]) {
					t.Fatalf("seed %d op %d: Read(%d) returned %d bytes, want %d; data matches: %v", seed, op, len(p), n, wantN, bytes.Equal(p[:n], want[:wantN]))
				}
			}
			if b.Len() != model.Len() {
				t.Fatalf("seed %d op %d: Len() = %d, want %d", seed, op, b.Len(), model.Len())
			}
			if b.Len() == 0 && (len(b.chunks) != 0 || b.head != 0 || b.off != 0) {
				t.Fatalf("seed %d op %d: drained buffer still holds %d chunks (head %d, off %d)", seed, op, len(b.chunks), b.head, b.off)
			}
		}
	}
}

// A drained buffer must not hold on to memory, however much it once held.
func TestInboundBufferReleasesMemoryWhenDrained(t *testing.T) {
	t.Parallel()
	var b inboundBuffer
	b.Init(0x40000)
	for i := 0; i < 4; i++ {
		if err := b.ReadFrame(bytes.NewReader(make([]byte, 60000)), 60000); err != nil {
			t.Fatal(err)
		}
	}
	held := 0
	for _, c := range b.chunks[b.head:] {
		held += cap(c)
	}
	if held < 240000 || held > 240000+chunkSize3 {
		t.Fatalf("holding %d bytes of chunks for 240000 bytes of data", held)
	}
	if n, _, err := b.Read(make([]byte, 300000)); n != 240000 || err != nil {
		t.Fatalf("Read = %d, %v", n, err)
	}
	if len(b.chunks) != 0 {
		t.Fatalf("drained buffer still holds %d chunks", len(b.chunks))
	}
	for _, c := range b.chunks[:cap(b.chunks)] {
		if c != nil {
			t.Fatal("drained buffer still references a chunk that it returned to the pool")
		}
	}
}

// What a transport error in the middle of a frame leaves behind.
func TestInboundBufferPartialFrame(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	for _, tc := range []struct {
		name    string
		err     error // what the transport fails with
		wantErr error
	}{
		// the transport closing mid-frame is not this buffer's error to report
		{"EOF", io.EOF, nil},
		{"error", boom, boom},
	} {
		for _, got := range []int{0, 10} {
			var b inboundBuffer
			b.Init(0x40000)
			err := b.ReadFrame(&io.LimitedReader{R: &errReader{make([]byte, got), tc.err}, N: 100}, 100)
			if err != tc.wantErr {
				t.Fatalf("%s after %d bytes: ReadFrame = %v, want %v", tc.name, got, err, tc.wantErr)
			}
			if b.Len() != got {
				t.Fatalf("%s after %d bytes: Len() = %d", tc.name, got, b.Len())
			}
			if got == 0 && len(b.chunks) != 0 {
				t.Fatalf("%s: holding a chunk with no data in it", tc.name)
			}
		}
	}
}

// Receiving more than the window allows is a flow control violation.
func TestInboundBufferOverflow(t *testing.T) {
	t.Parallel()
	var b inboundBuffer
	b.Init(1000)
	if err := b.ReadFrame(bytes.NewReader(make([]byte, 1000)), 1000); err != nil {
		t.Fatalf("filling the window exactly: %v", err)
	}
	if err := b.ReadFrame(bytes.NewReader(make([]byte, 1)), 1); err != errBufferFull {
		t.Fatalf("ReadFrame past the window = %v, want errBufferFull", err)
	}
	if err := b.ReadFrame(bytes.NewReader(make([]byte, 1)), 1); err != errBufferClosed {
		t.Fatalf("ReadFrame after overflow = %v, want errBufferClosed", err)
	}
}

// BenchmarkWindowOverflow measures what it costs to receive a DATA frame
// that does not fit in the stream's window: a 1MB frame against the default
// 256KB window. One op is one such frame on a fresh stream.
func BenchmarkWindowOverflow(b *testing.B) {
	const frameSize = 1 << 20
	payload := make([]byte, frameSize)
	rd := bytes.NewReader(payload)
	lr := &io.LimitedReader{R: onlyReader{rd}}
	b.SetBytes(frameSize)
	b.ReportAllocs()
	for b.Loop() {
		var buf inboundBuffer
		buf.Init(0x40000)
		rd.Reset(payload)
		lr.N = frameSize
		if err := buf.ReadFrame(lr, frameSize); err != errBufferFull {
			b.Fatalf("ReadFrame = %v, want errBufferFull", err)
		}
	}
}

// Data arriving for a stream that can no longer accept it has to be consumed
// from the transport, but must not be buffered in memory to do so.
func TestInboundBufferDiscardsWithoutBuffering(t *testing.T) {
	var b inboundBuffer
	b.Init(0x40000)
	b.SetError(closeError)

	const frameSize = 1 << 20
	payload := make([]byte, frameSize)
	rd := bytes.NewReader(payload)
	lr := &io.LimitedReader{R: rd}
	discard := func() {
		rd.Reset(payload)
		lr.N = frameSize
		if err := b.ReadFrame(lr, frameSize); err != errBufferClosed {
			t.Fatalf("ReadFrame = %v, want errBufferClosed", err)
		}
		if rd.Len() != 0 {
			t.Fatalf("%d bytes of the frame were left on the transport", rd.Len())
		}
	}

	// Count bytes rather than allocations: copying to io.Discard may take a
	// small scratch buffer from a pool that is not guaranteed to keep it (the
	// race detector drops pooled items on purpose). Buffering the frame costs
	// at least the frame's size every time.
	const runs = 20
	discard()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < runs; i++ {
		discard()
	}
	runtime.ReadMemStats(&after)
	if perRun := (after.TotalAlloc - before.TotalAlloc) / runs; perRun >= frameSize/8 {
		t.Fatalf("discarding a %d byte frame allocated %d bytes", frameSize, perRun)
	}
	if b.Len() != 0 {
		t.Fatalf("%d bytes buffered on a closed stream", b.Len())
	}
}
