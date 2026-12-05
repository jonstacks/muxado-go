package muxado

import (
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// throttledConn delays each Write in proportion to its size, like a link of
// the given rate (bytes per second) with no buffering of its own.
type throttledConn struct {
	net.Conn
	rate float64
}

func (c *throttledConn) Write(p []byte) (int, error) {
	time.Sleep(time.Duration(float64(len(p)) / c.rate * float64(time.Second)))
	return c.Conn.Write(p)
}

// TestHeadOfLine measures the round trip of a small message on one stream
// while other streams on the session send as fast as a slow link allows.
// It uses only the public API, so it can be run against any version (with
// nil for the Configs where Config.AsyncWrite does not exist). It takes a
// while and reports rather than checks, so it only runs when asked; add
// -asyncwrite to measure sessions with Config.AsyncWrite:
//
//	MUXADO_HOL=1 go test -run TestHeadOfLine -v .
func TestHeadOfLine(t *testing.T) {
	if os.Getenv("MUXADO_HOL") == "" {
		t.Skip("set MUXADO_HOL=1 to run")
	}
	const rate = 16 << 20 // 16 MB/s
	for _, bulkStreams := range []int{1, 8} {
		for _, bulkWrite := range []int{32 << 10, 256 << 10} {
			t.Run(fmt.Sprintf("bulk=%dx%dK", bulkStreams, bulkWrite>>10), func(t *testing.T) {
				c, s := tcpPairForHOL(t)
				client := Client(&throttledConn{c, rate}, benchConfig())
				server := Server(s, benchConfig())
				defer client.Close()
				defer server.Close()

				// server: the first stream echoes, the rest are discarded
				var first atomic.Bool
				go func() {
					for {
						str, err := server.AcceptStream()
						if err != nil {
							return
						}
						if first.CompareAndSwap(false, true) {
							go func() { _, _ = io.Copy(str, str) }()
						} else {
							go func() { _, _ = io.Copy(io.Discard, str) }()
						}
					}
				}()

				ping, err := client.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				msg := make([]byte, 100)
				roundTrip := func() time.Duration {
					start := time.Now()
					if _, err := ping.Write(msg); err != nil {
						t.Fatal(err)
					}
					if _, err := io.ReadFull(ping, msg); err != nil {
						t.Fatal(err)
					}
					return time.Since(start)
				}
				roundTrip() // make sure it is the first stream accepted

				stop := make(chan struct{})
				var wg sync.WaitGroup
				var sent atomic.Int64
				for i := 0; i < bulkStreams; i++ {
					str, err := client.OpenStream()
					if err != nil {
						t.Fatal(err)
					}
					wg.Add(1)
					go func() {
						defer wg.Done()
						buf := make([]byte, bulkWrite)
						for {
							select {
							case <-stop:
								return
							default:
							}
							n, err := str.Write(buf)
							sent.Add(int64(n))
							if err != nil {
								return
							}
						}
					}()
				}
				time.Sleep(200 * time.Millisecond) // let the bulk streams saturate the link

				const pings = 150
				lat := make([]time.Duration, 0, pings)
				begin, sentBefore := time.Now(), sent.Load()
				for i := 0; i < pings; i++ {
					lat = append(lat, roundTrip())
					time.Sleep(3 * time.Millisecond)
				}
				elapsed, bulk := time.Since(begin), sent.Load()-sentBefore
				close(stop)
				_ = client.Close()
				wg.Wait()

				sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
				pct := func(p int) time.Duration { return lat[len(lat)*p/100].Round(100 * time.Microsecond) }
				t.Logf("bulk=%dx%dK ping p50=%v p90=%v p99=%v max=%v bulk=%.1fMB/s",
					bulkStreams, bulkWrite>>10, pct(50), pct(90), pct(99), lat[len(lat)-1].Round(100*time.Microsecond),
					float64(bulk)/elapsed.Seconds()/(1<<20))
			})
		}
	}
}

func tcpPairForHOL(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ch := make(chan net.Conn, 1)
	go func() {
		c, _ := l.Accept()
		ch <- c
	}()
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return c, <-ch
}
