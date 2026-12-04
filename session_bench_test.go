package muxado

import (
	"fmt"
	"io"
	"net"
	"testing"
)

// These benchmarks exercise a client and server Session over a loopback TCP
// connection. They all report allocations so that changes to the hot paths
// can be compared with benchstat, e.g.:
//
//	go test -run='^$' -bench='Session' -count=10 > old.txt

// newBenchSessions returns a connected client/server session pair that is torn
// down when the benchmark finishes.
func newBenchSessions(b *testing.B, mk func() (net.Conn, net.Conn)) (client, server Session) {
	b.Helper()
	c, s := mk()
	client = Client(c, nil)
	server = Server(s, nil)
	b.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

// BenchmarkSessionProxy measures bulk writes on one stream, with the remote
// side relaying the stream to a TCP connection with io.Copy, as a proxy does,
// instead of draining it into io.Discard. io.Discard reads in 8KB chunks
// and ignores the data, which flatters changes to how a stream is read;
// relaying to a socket goes through io.Copy's usual path and real writes.
func BenchmarkSessionProxy(b *testing.B) {
	for _, size := range []int{1 << 10, 16 << 10, 256 << 10} {
		b.Run(byteSize(size), func(b *testing.B) {
			client, server := newBenchSessions(b, tcpTransport)

			// the proxy's destination: a TCP connection drained by a sink
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			sunk := make(chan int64, 1)
			go func() {
				conn, err := l.Accept()
				if err != nil {
					sunk <- -1
					return
				}
				n, _ := io.Copy(io.Discard, conn)
				_ = conn.Close()
				sunk <- n
			}()
			dst, err := net.Dial("tcp", l.Addr().String())
			if err != nil {
				b.Fatal(err)
			}

			go func() {
				str, err := server.AcceptStream()
				if err != nil {
					_ = dst.Close()
					return
				}
				_, _ = io.Copy(dst, str)
				_ = dst.Close()
				_ = str.Close()
			}()

			str, err := client.OpenStream()
			if err != nil {
				b.Fatal(err)
			}
			buf := make([]byte, size)

			b.SetBytes(int64(size))
			b.ReportAllocs()
			var total int64
			for b.Loop() {
				n, err := str.Write(buf)
				if err != nil {
					b.Fatal(err)
				}
				total += int64(n)
			}
			if err := str.CloseWrite(); err != nil {
				b.Fatal(err)
			}
			if got := <-sunk; got != total {
				b.Fatalf("sink read %d bytes, expected %d", got, total)
			}
			_ = str.Close()
		})
	}
}

func byteSize(n int) string {
	switch {
	case n >= 1<<20 && n%(1<<20) == 0:
		return fmt.Sprintf("%dMB", n>>20)
	case n >= 1<<10 && n%(1<<10) == 0:
		return fmt.Sprintf("%dKB", n>>10)
	default:
		return fmt.Sprintf("%dB", n)
	}
}
