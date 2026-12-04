package frame

import (
	"bytes"
	"io"
	"testing"
)

// countingWriter discards writes but counts how many Write calls it receives,
// which is a proxy for syscalls / TLS records on a real transport.
type countingWriter struct {
	writes int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	return len(p), nil
}

func BenchmarkFramerWriteData(b *testing.B) {
	for _, size := range []int{0, 64, 16 << 10} {
		b.Run(byteSizeName(size), func(b *testing.B) {
			w := new(countingWriter)
			fr := NewFramer(nil, w)
			payload := make([]byte, size)
			var f Data
			b.SetBytes(int64(headerSize + size))
			b.ReportAllocs()
			for b.Loop() {
				if err := f.Pack(1, payload, false, false); err != nil {
					b.Fatal(err)
				}
				if err := fr.WriteFrame(&f); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(w.writes)/float64(b.N), "writes/op")
		})
	}
}

func BenchmarkFramerWriteWndInc(b *testing.B) {
	w := new(countingWriter)
	fr := NewFramer(nil, w)
	var f WndInc
	b.ReportAllocs()
	for b.Loop() {
		if err := f.Pack(1, 1024); err != nil {
			b.Fatal(err)
		}
		if err := fr.WriteFrame(&f); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkFramerReadData reads a stream of DATA frames and drains each body.
func BenchmarkFramerReadData(b *testing.B) {
	for _, size := range []int{64, 16 << 10} {
		b.Run(byteSizeName(size), func(b *testing.B) {
			// serialize a batch of frames once and replay it
			const batch = 64
			var wire bytes.Buffer
			wfr := NewFramer(nil, &wire)
			payload := make([]byte, size)
			var f Data
			for range batch {
				if err := f.Pack(1, payload, false, false); err != nil {
					b.Fatal(err)
				}
				if err := wfr.WriteFrame(&f); err != nil {
					b.Fatal(err)
				}
			}
			raw := wire.Bytes()
			rd := bytes.NewReader(raw)
			fr := NewFramer(rd, nil)
			sink := make([]byte, size)

			b.SetBytes(int64(headerSize + size))
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if i%batch == 0 {
					rd.Reset(raw)
				}
				i++
				rf, err := fr.ReadFrame()
				if err != nil {
					b.Fatal(err)
				}
				if _, err := io.ReadFull(rf.(*Data).Reader(), sink); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func byteSizeName(n int) string {
	switch {
	case n >= 1<<10 && n%(1<<10) == 0:
		return itoa(n>>10) + "KB"
	default:
		return itoa(n) + "B"
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
