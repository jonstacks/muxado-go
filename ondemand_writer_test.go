package muxado

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"
)

// writerRunning reports whether sess has an on-demand writer running.
func writerRunning(sess Session) bool {
	q := &sess.(*session).sq
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.running
}

// waitWriterIdle waits until sess's on-demand writer has exited.
func waitWriterIdle(t *testing.T, sess Session) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for writerRunning(sess) {
		if time.Now().After(deadline) {
			t.Fatal("on-demand writer still running with nothing to write")
		}
		time.Sleep(time.Millisecond)
	}
}

// An on-demand writer is started by what is queued, and exits once it has
// written it: an idle session has no writer goroutine.
func TestOnDemandWriterExitsWhenIdle(t *testing.T) {
	t.Parallel()
	cc, sc := net.Pipe()
	config := &Config{OnDemandWriter: true}
	client, server := Client(cc, config), Server(sc, config)
	defer client.Close()
	defer server.Close()
	if writerRunning(client) || writerRunning(server) {
		t.Fatal("writer running before anything was queued")
	}

	for i := range 3 {
		str, err := client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		msg := []byte(fmt.Sprint("hello ", i))
		if _, err := str.Write(msg); err != nil {
			t.Fatal(err)
		}
		remote, err := server.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(msg))
		if _, err := io.ReadFull(remote, got); err != nil {
			t.Fatal(err)
		}
		if _, err := remote.Write(got); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(str, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, msg) {
			t.Fatalf("echoed %q, want %q", got, msg)
		}
		// each round starts the writers anew
		waitWriterIdle(t, client)
		waitWriterIdle(t, server)
	}
}

// Writes on many streams, of every size, with pauses that let the writer
// exit between them, all arrive intact: no Write is left queued with no
// writer to write it. Bulk writes fill the send queue, so streams also wait
// for turns that the writer grants.
func TestOnDemandWriterStress(t *testing.T) {
	t.Parallel()
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%v", async), func(t *testing.T) {
			t.Parallel()
			c, s := tcpTransport()
			config := &Config{OnDemandWriter: true, AsyncWrite: async, MaxWindowSize: 64 << 10}
			client, server := Client(c, config), Server(s, config)
			defer client.Close()
			defer server.Close()

			// echo everything, through small reads, so that the server
			// also queues credit on its own
			go func() {
				for {
					str, err := server.AcceptStream()
					if err != nil {
						return
					}
					go func() {
						defer str.Close()
						buf := make([]byte, 700)
						for {
							n, err := str.Read(buf)
							if n > 0 {
								if _, err := str.Write(buf[:n]); err != nil {
									return
								}
							}
							if err != nil {
								return
							}
						}
					}()
				}
			}()

			const streams = 16
			var wg sync.WaitGroup
			for i := range streams {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rng := rand.New(rand.NewPCG(uint64(i), 1))
					str, err := client.OpenStream()
					if err != nil {
						t.Error(err)
						return
					}
					defer str.Close()
					var sent bytes.Buffer
					received := make(chan []byte, 1)
					go func() {
						got, _ := io.ReadAll(str)
						received <- got
					}()
					for range 40 {
						var n int
						switch rng.IntN(3) {
						case 0:
							n = 1 + rng.IntN(64)
						case 1:
							n = 1 + rng.IntN(4096)
						default:
							n = 1 + rng.IntN(100<<10)
						}
						msg := make([]byte, n)
						for j := range msg {
							msg[j] = byte(rng.Uint32())
						}
						if _, err := str.Write(msg); err != nil {
							t.Error(err)
							return
						}
						sent.Write(msg)
						switch rng.IntN(4) {
						case 0:
							time.Sleep(time.Duration(rng.IntN(200)) * time.Microsecond)
						case 1:
							runtime.Gosched()
						}
					}
					if err := str.CloseWrite(); err != nil {
						t.Error(err)
						return
					}
					if got := <-received; !bytes.Equal(got, sent.Bytes()) {
						t.Errorf("stream %d: echoed %d bytes, want %d identical bytes", i, len(got), sent.Len())
					}
				}()
			}
			finished := make(chan struct{})
			go func() {
				wg.Wait()
				close(finished)
			}()
			select {
			case <-finished:
			case <-time.After(30 * time.Second):
				t.Fatal("writes stalled: something queued was never written")
			}
			waitWriterIdle(t, client)
			waitWriterIdle(t, server)
		})
	}
}

// A stream that only reads makes its session queue nothing but WNDINC
// frames. Those start an on-demand writer too, or the remote would wait
// for credit for ever.
func TestOnDemandWriterAnnouncesCredit(t *testing.T) {
	t.Parallel()
	cc, sc := net.Pipe()
	config := &Config{OnDemandWriter: true, MaxWindowSize: 4096}
	client, server := Client(cc, config), Server(sc, config)
	defer client.Close()
	defer server.Close()

	const total = 1 << 20
	go func() {
		str, err := client.OpenStream()
		if err != nil {
			t.Error(err)
			return
		}
		buf := make([]byte, 1000)
		for sent := 0; sent < total; sent += len(buf) {
			if _, err := str.Write(buf); err != nil {
				t.Error(err)
				return
			}
		}
		_ = str.CloseWrite()
	}()

	str, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan int64, 1)
	go func() {
		// small reads, each crediting less than a frame's worth
		n, _ := io.CopyBuffer(io.Discard, struct{ io.Reader }{str}, make([]byte, 300))
		done <- n
	}()
	select {
	case n := <-done:
		if n < total {
			t.Fatalf("received %d bytes, want %d", n, total)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("transfer stalled: credit was not announced")
	}
}

// Closing a session whose on-demand writer has exited still writes its
// GOAWAY: the remote learns why the session ended.
func TestOnDemandWriterWritesGoAwayOnClose(t *testing.T) {
	t.Parallel()
	cc, sc := net.Pipe()
	config := &Config{OnDemandWriter: true}
	client, server := Client(cc, config), Server(sc, config)
	defer server.Close()

	str, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := str.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	if _, err := server.AcceptStream(); err != nil {
		t.Fatal(err)
	}
	waitWriterIdle(t, client)

	start := time.Now()
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("Close took %v: the GOAWAY waited for its time limit", d)
	}
	_, remoteErr, _ := server.Wait()
	if remoteErr == nil {
		t.Fatal("server did not receive the client's GOAWAY")
	}
	if code, _ := GetError(remoteErr); code != NoError {
		t.Fatalf("server received GOAWAY with %v, want NoError", remoteErr)
	}
}
