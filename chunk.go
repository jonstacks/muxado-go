package muxado

import "sync"

// Chunk sizes. Bytes waiting to be written to the transport, and bytes
// received on a stream and not yet read, are held in pooled chunks of these
// sizes.
const (
	chunkSize0 = 1 << 10
	chunkSize1 = 4 << 10
	chunkSize2 = 16 << 10
	chunkSize3 = 64 << 10
)

// Chunks are shared by every session in the process. A stream borrows them
// while it has unread data and gives them back as that data is read.
var (
	chunkPool0 = sync.Pool{New: func() any { return new([chunkSize0]byte) }}
	chunkPool1 = sync.Pool{New: func() any { return new([chunkSize1]byte) }}
	chunkPool2 = sync.Pool{New: func() any { return new([chunkSize2]byte) }}
	chunkPool3 = sync.Pool{New: func() any { return new([chunkSize3]byte) }}
)

// getChunk returns an empty chunk suited to holding n more bytes: the
// smallest that fits them all, or failing that the largest there is.
func getChunk(n int) []byte {
	switch {
	case n <= chunkSize0:
		return chunkPool0.Get().(*[chunkSize0]byte)[:0]
	case n <= chunkSize1:
		return chunkPool1.Get().(*[chunkSize1]byte)[:0]
	case n <= chunkSize2:
		return chunkPool2.Get().(*[chunkSize2]byte)[:0]
	default:
		return chunkPool3.Get().(*[chunkSize3]byte)[:0]
	}
}

// putChunk gives back a chunk from getChunk. The caller must not touch it
// afterwards.
func putChunk(c []byte) {
	switch cap(c) {
	case chunkSize0:
		chunkPool0.Put((*[chunkSize0]byte)(c[:chunkSize0]))
	case chunkSize1:
		chunkPool1.Put((*[chunkSize1]byte)(c[:chunkSize1]))
	case chunkSize2:
		chunkPool2.Put((*[chunkSize2]byte)(c[:chunkSize2]))
	case chunkSize3:
		chunkPool3.Put((*[chunkSize3]byte)(c[:chunkSize3]))
	default:
		panic("muxado: putChunk of a slice that did not come from getChunk")
	}
}
