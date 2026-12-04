package muxado

import (
	"bytes"
	"io"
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
