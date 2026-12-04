package muxado

import (
	"bytes"
	"io"
	"runtime"
	"testing"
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
		_, _ = buf.ReadFrom(lr)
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
		if _, err := buf.ReadFrom(lr); err != errBufferFull {
			b.Fatalf("ReadFrom = %v, want errBufferFull", err)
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
		if _, err := b.ReadFrom(lr); err != errBufferClosed {
			t.Fatalf("ReadFrom = %v, want errBufferClosed", err)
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
