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
