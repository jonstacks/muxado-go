package muxado

// Performance benchmarks for the session/stream hot paths.
//
// Unlike the older benchmarks in benchmark_test.go (which measure one large
// echo over TLS including stream setup), these isolate individual workloads
// and additionally report what muxado puts on the wire:
//
//	wire-writes/op  number of Write calls made on the underlying transport
//	                (for TCP_NODELAY sockets, the default in Go, each small
//	                write is a syscall and usually its own TCP segment)
//	wire-B/op       bytes written to the underlying transport, including
//	                TLS record overhead for the tls transports
//	reads/op        number of Read calls the sessions make on the transport
//	                they were given (for tls, on the TLS connection)
//
// Both are summed over the two endpoints of the session.
//
// Run with:
//
//	go test -run '^$' -bench 'Echo|OneWay|OpenClose|ManySessions|Footprint' -benchmem

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// wireStats counts what is written to the raw transport.
type wireStats struct {
	writes atomic.Int64
	bytes  atomic.Int64
	reads  atomic.Int64
}

func (w *wireStats) reset() {
	w.writes.Store(0)
	w.bytes.Store(0)
	w.reads.Store(0)
}

func (w *wireStats) report(b *testing.B) {
	b.ReportMetric(float64(w.writes.Load())/float64(b.N), "wire-writes/op")
	b.ReportMetric(float64(w.bytes.Load())/float64(b.N), "wire-B/op")
	b.ReportMetric(float64(w.reads.Load())/float64(b.N), "reads/op")
}

// countingConn wraps a net.Conn and counts writes. It sits underneath TLS so
// that it sees exactly what would be handed to the kernel.
type countingConn struct {
	net.Conn
	stats *wireStats
}

func (c *countingConn) Write(p []byte) (int, error) {
	c.stats.writes.Add(1)
	c.stats.bytes.Add(int64(len(p)))
	return c.Conn.Write(p)
}

// readCountingConn counts the reads that a session makes on its transport.
type readCountingConn struct {
	net.Conn
	stats *wireStats
}

func (c *readCountingConn) Read(p []byte) (int, error) {
	c.stats.reads.Add(1)
	return c.Conn.Read(p)
}

type benchTransport struct {
	name string
	dial func(tb testing.TB) (client, server net.Conn, stats *wireStats)
}

var benchTransports = []benchTransport{
	{"tcp", benchTCP},
	{"tls", benchTLS},
}

func benchTCP(tb testing.TB) (net.Conn, net.Conn, *wireStats) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	defer l.Close()
	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, err := l.Accept()
		ch <- res{c, err}
	}()
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		tb.Fatal(err)
	}
	r := <-ch
	if r.err != nil {
		tb.Fatal(r.err)
	}
	stats := new(wireStats)
	return &countingConn{c, stats}, &countingConn{r.c, stats}, stats
}

var benchTLSConf struct {
	once   sync.Once
	client *tls.Config
	server *tls.Config
}

func benchTLS(tb testing.TB) (net.Conn, net.Conn, *wireStats) {
	benchTLSConf.once.Do(func() {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			panic(err)
		}
		tmpl := x509.Certificate{
			SerialNumber:          big.NewInt(1),
			Subject:               pkix.Name{CommonName: "muxado.bench"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
			BasicConstraintsValid: true,
			IsCA:                  true,
			DNSNames:              []string{"muxado.bench"},
		}
		der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
		if err != nil {
			panic(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			panic(err)
		}
		roots := x509.NewCertPool()
		roots.AddCert(cert)
		benchTLSConf.client = &tls.Config{RootCAs: roots, ServerName: "muxado.bench"}
		benchTLSConf.server = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	})
	c, s, stats := benchTCP(tb)
	tc, ts := tls.Client(c, benchTLSConf.client), tls.Server(s, benchTLSConf.server)
	errc := make(chan error, 1)
	go func() { errc <- ts.Handshake() }()
	if err := tc.Handshake(); err != nil {
		tb.Fatal(err)
	}
	if err := <-errc; err != nil {
		tb.Fatal(err)
	}
	return tc, ts, stats
}

// asyncWriteFlag runs the benchmarks, and TestHeadOfLine, with sessions that
// use Config.AsyncWrite, so that one test binary can measure both write
// modes under the same benchmark names:
//
//	go test -run '^$' -bench Echo . -asyncwrite
var asyncWriteFlag = flag.Bool("asyncwrite", false, "benchmark sessions with Config.AsyncWrite")

// onDemandWriterFlag does the same for Config.OnDemandWriter:
//
//	go test -run '^$' -bench 'Echo|Footprint' . -ondemandwriter
var onDemandWriterFlag = flag.Bool("ondemandwriter", false, "benchmark sessions with Config.OnDemandWriter")

// benchConfig is the Config that benchmark sessions use.
func benchConfig() *Config {
	return &Config{AsyncWrite: *asyncWriteFlag, OnDemandWriter: *onDemandWriterFlag}
}

// benchPair returns a connected client and server session.
func benchPair(tb testing.TB, tr benchTransport) (client, server Session, stats *wireStats) {
	c, s, stats := tr.dial(tb)
	c, s = &readCountingConn{c, stats}, &readCountingConn{s, stats}
	client, server = Client(c, benchConfig()), Server(s, benchConfig())
	tb.Cleanup(func() {
		client.Close()
		server.Close()
	})
	return client, server, stats
}

// serveEcho accepts streams forever and echoes fixed-size messages on each.
func serveEcho(sess Session, size int) {
	for {
		str, err := sess.AcceptStream()
		if err != nil {
			return
		}
		go func() {
			defer str.Close()
			buf := make([]byte, size)
			for {
				if _, err := io.ReadFull(str, buf); err != nil {
					return
				}
				if _, err := str.Write(buf); err != nil {
					return
				}
			}
		}()
	}
}

// benchEcho measures request/response round trips of size-byte messages over
// long-lived streams. One op is one round trip on one stream. This is the
// shape of RPC and of small HTTP exchanges through a tunnel.
func benchEcho(b *testing.B, tr benchTransport, size, streams int, deadline bool) {
	client, server, stats := benchPair(b, tr)
	go serveEcho(server, size)

	strs := make([]Stream, streams)
	for i := range strs {
		str, err := client.OpenStream()
		if err != nil {
			b.Fatal(err)
		}
		if deadline {
			// a far-off deadline: never fires, but the write path has to arm
			// a timeout for every frame
			if err := str.SetDeadline(time.Now().Add(time.Hour)); err != nil {
				b.Fatal(err)
			}
		}
		// warm up: creates the stream on the remote and sizes the buffers
		buf := make([]byte, size)
		if _, err := str.Write(buf); err != nil {
			b.Fatal(err)
		}
		if _, err := io.ReadFull(str, buf); err != nil {
			b.Fatal(err)
		}
		strs[i] = str
	}

	var remaining atomic.Int64
	remaining.Store(int64(b.N))
	var wg sync.WaitGroup
	b.SetBytes(int64(size))
	b.ReportAllocs()
	stats.reset()
	b.ResetTimer()
	for _, str := range strs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, size)
			for remaining.Add(-1) >= 0 {
				if _, err := str.Write(buf); err != nil {
					b.Error(err)
					return
				}
				if _, err := io.ReadFull(str, buf); err != nil {
					b.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	stats.report(b)
}

func BenchmarkEcho(b *testing.B) {
	for _, tr := range benchTransports {
		for _, size := range []int{64, 1024, 16 * 1024} {
			for _, streams := range []int{1, 64} {
				b.Run(fmt.Sprintf("%s/size=%d/streams=%d", tr.name, size, streams), func(b *testing.B) {
					benchEcho(b, tr, size, streams, false)
				})
			}
		}
	}
}

// BenchmarkEchoDeadline is BenchmarkEcho with a deadline set on the streams,
// as net/http and most proxies do.
func BenchmarkEchoDeadline(b *testing.B) {
	for _, tr := range benchTransports {
		b.Run(fmt.Sprintf("%s/size=1024/streams=1", tr.name), func(b *testing.B) {
			benchEcho(b, tr, 1024, 1, true)
		})
	}
}

// benchOneWay measures a one-directional transfer: the client writes
// chunk-sized messages and the server reads them with a readBuf-sized buffer.
// One op is one chunk written.
func benchOneWay(b *testing.B, tr benchTransport, chunk, readBuf, streams int) {
	client, server, stats := benchPair(b, tr)

	var received sync.WaitGroup
	go func() {
		for {
			str, err := server.AcceptStream()
			if err != nil {
				return
			}
			go func() {
				defer received.Done()
				defer str.Close()
				buf := make([]byte, readBuf)
				for {
					if _, err := str.Read(buf); err != nil {
						return
					}
				}
			}()
		}
	}()

	strs := make([]Stream, streams)
	for i := range strs {
		str, err := client.OpenStream()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := str.Write(make([]byte, chunk)); err != nil {
			b.Fatal(err)
		}
		strs[i] = str
	}
	received.Add(streams)

	var remaining atomic.Int64
	remaining.Store(int64(b.N))
	var wg sync.WaitGroup
	b.SetBytes(int64(chunk))
	b.ReportAllocs()
	stats.reset()
	b.ResetTimer()
	for _, str := range strs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, chunk)
			for remaining.Add(-1) >= 0 {
				if _, err := str.Write(buf); err != nil {
					b.Error(err)
					return
				}
			}
			// half-close and wait for the far side to have consumed it all
			if err := str.CloseWrite(); err != nil {
				b.Error(err)
			}
		}()
	}
	wg.Wait()
	received.Wait()
	b.StopTimer()
	stats.report(b)
}

func BenchmarkOneWay(b *testing.B) {
	cases := []struct {
		name           string
		chunk, readBuf int
		streams        int
	}{
		// bulk transfer the way io.Copy does it
		{"bulk32K/streams=1", 32 * 1024, 32 * 1024, 1},
		{"bulk32K/streams=8", 32 * 1024, 32 * 1024, 8},
		// a stream of small messages, e.g. log lines, websocket frames
		{"msg256/streams=1", 256, 4096, 1},
		{"msg256/streams=64", 256, 4096, 64},
		// a consumer parsing with tiny reads and no bufio
		{"msg4K-read64/streams=1", 4096, 64, 1},
	}
	for _, tr := range benchTransports {
		for _, c := range cases {
			b.Run(tr.name+"/"+c.name, func(b *testing.B) {
				benchOneWay(b, tr, c.chunk, c.readBuf, c.streams)
			})
		}
	}
}

// BenchmarkOpenClose measures the full life of a short stream: open, send a
// small request, read a small response, close. This is the shape of one
// proxied connection through a tunnel.
func BenchmarkOpenClose(b *testing.B) {
	const reqSize, respSize = 128, 512
	for _, tr := range benchTransports {
		for _, par := range []int{1, 16} {
			b.Run(fmt.Sprintf("%s/parallel=%d", tr.name, par), func(b *testing.B) {
				client, server, stats := benchPair(b, tr)
				go func() {
					for {
						str, err := server.AcceptStream()
						if err != nil {
							return
						}
						go func() {
							buf := make([]byte, respSize)
							if _, err := io.ReadFull(str, buf[:reqSize]); err == nil {
								_, _ = str.Write(buf)
							}
							str.Close()
						}()
					}
				}()

				var remaining atomic.Int64
				remaining.Store(int64(b.N))
				var wg sync.WaitGroup
				b.ReportAllocs()
				stats.reset()
				b.ResetTimer()
				for range par {
					wg.Add(1)
					go func() {
						defer wg.Done()
						buf := make([]byte, respSize)
						for remaining.Add(-1) >= 0 {
							str, err := client.OpenStream()
							if err != nil {
								b.Error(err)
								return
							}
							if _, err := str.Write(buf[:reqSize]); err != nil {
								b.Error(err)
								return
							}
							if _, err := io.ReadFull(str, buf); err != nil {
								b.Error(err)
								return
							}
							str.Close()
						}
					}()
				}
				wg.Wait()
				b.StopTimer()
				stats.report(b)
			})
		}
	}
}

// BenchmarkManySessions runs an echo workload over many independent sessions
// at once, the way a server process does. It exposes contention on state
// that is shared between sessions. One op is one round trip.
func BenchmarkManySessions(b *testing.B) {
	const size = 64
	for _, sessions := range []int{1, 64} {
		b.Run(fmt.Sprintf("tcp/sessions=%d", sessions), func(b *testing.B) {
			strs := make([]Stream, sessions)
			for i := range strs {
				client, server, _ := benchPair(b, benchTransports[0])
				go serveEcho(server, size)
				str, err := client.OpenStream()
				if err != nil {
					b.Fatal(err)
				}
				strs[i] = str
			}
			var remaining atomic.Int64
			remaining.Store(int64(b.N))
			var wg sync.WaitGroup
			b.ReportAllocs()
			b.ResetTimer()
			for _, str := range strs {
				wg.Add(1)
				go func() {
					defer wg.Done()
					buf := make([]byte, size)
					for remaining.Add(-1) >= 0 {
						if _, err := str.Write(buf); err != nil {
							b.Error(err)
							return
						}
						if _, err := io.ReadFull(str, buf); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
		})
	}
}

// heapInUse returns the live heap after a full GC.
func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

// BenchmarkFootprint measures the resident memory cost of idle sessions and
// streams, which is what bounds how many clients a server can hold.
//
// It is not a timing benchmark: every iteration builds a fixed population of
// sessions and reports the live heap attributable to each endpoint
// (heap-B/session, averaged over the client and server ends) and the
// goroutines per endpoint. Goroutine stacks are not part of the heap figure;
// budget at least 2KB more for each goroutine. The heartbeat variants include
// one goroutine per endpoint that belongs to the harness. The transport is net.Pipe so no socket or TLS state is included.
// Run with -benchtime=1x.
func BenchmarkFootprint(b *testing.B) {
	const (
		sessions = 2000
		reqSize  = 512  // request sent on each stream
		respSize = 2048 // response sent back on each stream
	)

	type variant struct {
		name      string
		streams   int
		heartbeat bool
	}
	variants := []variant{
		{"idle-session", 0, false},
		{"idle-session+heartbeat", 0, true},
		{"session+10-idle-streams", 10, false},
		{"session+10-idle-streams+heartbeat", 10, true},
	}

	for _, v := range variants {
		b.Run(v.name, func(b *testing.B) {
			for b.Loop() {
				b.StopTimer()
				goBefore := runtime.NumGoroutine()
				heapBefore := heapInUse()

				var keep []any
				var closers []io.Closer
				config := benchConfig() // shared, so not counted per session
				for range sessions {
					cc, sc := net.Pipe()
					client, server := Client(cc, config), Server(sc, config)
					closers = append(closers, client, server)
					keep = append(keep, client, server)

					// accept returns the next application stream
					accept := server.AcceptStream
					var beats []*Heartbeat
					if v.heartbeat {
						hbc := NewHeartbeat(NewTypedStreamSession(client), func(time.Duration, bool) {}, nil)
						hbs := NewHeartbeat(NewTypedStreamSession(server), func(time.Duration, bool) {}, nil)
						keep = append(keep, hbc, hbs)
						// AcceptTypedStream is what answers the remote's
						// heartbeats, so both ends must sit in it
						go func() { _, _ = hbc.AcceptTypedStream() }()
						accept = func() (Stream, error) { return hbs.AcceptTypedStream() }
						hbc.Start()
						hbs.Start()
						beats = []*Heartbeat{hbc, hbs}
					}

					// with heartbeats on, application streams are typed
					// streams, as they are for any real heartbeat user
					open := client.OpenStream
					if v.heartbeat {
						typed := NewTypedStreamSession(client)
						open = func() (Stream, error) { return typed.OpenTypedStream(1) }
					}
					buf := make([]byte, respSize)
					for range v.streams {
						str, err := open()
						if err != nil {
							b.Fatal(err)
						}
						if _, err := str.Write(buf[:reqSize]); err != nil {
							b.Fatal(err)
						}
						remote, err := accept()
						if err != nil {
							b.Fatal(err)
						}
						if _, err := io.ReadFull(remote, buf[:reqSize]); err != nil {
							b.Fatal(err)
						}
						if _, err := remote.Write(buf); err != nil {
							b.Fatal(err)
						}
						if _, err := io.ReadFull(str, buf); err != nil {
							b.Fatal(err)
						}
						keep = append(keep, str, remote)
					}
					if v.heartbeat {
						// leave the server parked in accept, as a server would
						// be, and make sure heartbeats flow in both directions
						go func() { _, _ = accept() }()
						for _, hb := range beats {
							if _, ok := hb.Beat(); !ok {
								b.Fatal("heartbeat failed")
							}
						}
					}
				}

				heapAfter := heapInUse()
				goAfter := runtime.NumGoroutine()
				endpoints := float64(2 * sessions)
				b.ReportMetric(float64(heapAfter-heapBefore)/endpoints, "heap-B/session")
				b.ReportMetric(float64(goAfter-goBefore)/endpoints, "goroutines/session")
				runtime.KeepAlive(keep)
				for _, c := range closers {
					c.Close()
				}
				// let this population's goroutines exit so they are not
				// attributed to the next measurement
				for i := 0; i < 500 && runtime.NumGoroutine() > goBefore; i++ {
					time.Sleep(10 * time.Millisecond)
				}
				b.StartTimer()
			}
		})
	}
}
