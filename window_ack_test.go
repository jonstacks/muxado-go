package muxado

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand"
	"net"
	"testing"
	"time"

	"golang.ngrok.com/muxado/v2/frame"
)

func TestInboundBufferDefersAcks(t *testing.T) {
	t.Parallel()
	var b inboundBuffer
	b.Init(1000) // credit is reported at 250 bytes, or when drained

	fill := func(n int) {
		t.Helper()
		if err := b.ReadFrame(bytes.NewReader(make([]byte, n)), n); err != nil {
			t.Fatal(err)
		}
	}
	read := func(n, wantAck int) {
		t.Helper()
		got, ack, err := b.Read(make([]byte, n))
		if err != nil || got != n {
			t.Fatalf("Read(%d) = %d, %v", n, got, err)
		}
		if ack != wantAck {
			t.Fatalf("Read(%d) ack = %d, want %d", n, ack, wantAck)
		}
	}

	fill(400)
	read(100, 0)   // unread data remains: deferred
	read(100, 0)   // still below the threshold
	read(100, 300) // threshold crossed: everything consumed so far
	read(100, 100) // drained: nothing may be held back

	fill(10)
	read(10, 10) // drained again, however small

	fill(600)
	read(300, 300) // a single read over the threshold
	read(299, 299)
	read(1, 1)
}

// Once the remote has sent FIN it will never use more window, so reading out
// what it sent must not generate WNDINC frames.
func TestInboundBufferNoAckAfterFin(t *testing.T) {
	t.Parallel()
	var b inboundBuffer
	b.Init(1000)
	if err := b.ReadFrame(bytes.NewReader(make([]byte, 600)), 600); err != nil {
		t.Fatal(err)
	}
	if n, ack, err := b.Read(make([]byte, 100)); n != 100 || ack != 0 || err != nil {
		t.Fatalf("Read = %d, ack %d, %v", n, ack, err)
	}
	b.SetError(io.EOF) // FIN
	for _, size := range []int{300, 200} {
		if n, ack, err := b.Read(make([]byte, size)); n != size || ack != 0 || err != nil {
			t.Fatalf("Read after FIN = %d, ack %d, %v; want %d, ack 0", n, ack, err, size)
		}
	}
	if n, ack, err := b.Read(make([]byte, 1)); n != 0 || ack != 0 || err != io.EOF {
		t.Fatalf("Read of drained buffer = %d, ack %d, %v; want EOF", n, ack, err)
	}
}

// However reads and arrivals interleave, the remote must be credited with
// exactly what was consumed, nothing may be held back once the buffer is
// drained, and the amount held back must stay below the threshold.
func TestInboundBufferAckInvariants(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(1))
	for _, window := range []int{1, 2, 7, 64, 1000, 0x40000} {
		var b inboundBuffer
		b.Init(window)
		var consumed, acked int
		for i := 0; i < 5000; i++ {
			if space := window - b.Len(); space > 0 && (b.Len() == 0 || rng.Intn(2) == 0) {
				n := 1 + rng.Intn(space)
				if err := b.ReadFrame(bytes.NewReader(make([]byte, n)), n); err != nil {
					t.Fatal(err)
				}
			}
			n, ack, err := b.Read(make([]byte, rng.Intn(window+2)))
			if err != nil {
				t.Fatal(err)
			}
			consumed += n
			acked += ack
			if held := consumed - acked; held < 0 || held >= b.ackThreshold {
				t.Fatalf("window %d: holding back %d bytes of credit, threshold is %d", window, held, b.ackThreshold)
			}
			if b.Len() == 0 && acked != consumed {
				t.Fatalf("window %d: buffer drained with %d of %d consumed bytes credited", window, acked, consumed)
			}
		}
	}
}

// A consumer making small reads must not answer every one of them with a
// WNDINC frame, and must still return all of the credit.
func TestSmallReadsCoalesceWindowUpdates(t *testing.T) {
	t.Parallel()
	local, remote := newFakeConnPair()
	sess := Server(local, nil)
	defer sess.Close()
	fr := frame.NewFramer(remote, remote)

	const total, readSize = 4096, 64
	go func() {
		f := new(frame.Data)
		if err := f.Pack(1, make([]byte, total), false, true); err != nil {
			panic(err)
		}
		if err := fr.WriteFrame(f); err != nil {
			panic(err)
		}
	}()

	str, err := sess.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	// The DATA frame is delivered to the stream by the same goroutine that
	// hands the stream to Accept, just afterwards. Wait until it is all
	// buffered so that the reads below are not racing its arrival.
	impl := str.(*stream)
	for {
		impl.bufImpl.mu.Lock()
		n := impl.bufImpl.Len()
		impl.bufImpl.mu.Unlock()
		if n == total {
			break
		}
		time.Sleep(time.Millisecond)
	}
	go func() {
		buf := make([]byte, readSize)
		for i := 0; i < total/readSize; i++ {
			if _, err := io.ReadFull(str, buf); err != nil {
				panic(err)
			}
		}
	}()

	var frames, credit int
	for credit < total {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		inc, ok := f.(*frame.WndInc)
		if !ok {
			t.Fatalf("got %T, want WNDINC", f)
		}
		frames++
		credit += int(inc.WindowIncrement())
	}
	if credit != total {
		t.Fatalf("credited %d bytes for %d consumed", credit, total)
	}
	if frames != 1 {
		t.Fatalf("got %d WNDINC frames for %d reads, want 1", frames, total/readSize)
	}
}

// The two ends of a session are configured independently, so the sender's
// idea of the window can be far smaller than the receiver's. Deferring
// credit must never leave such a sender waiting forever.
func TestMismatchedWindowsMakeProgress(t *testing.T) {
	t.Parallel()
	windows := []uint32{1, 100, 4096, 0x40000}
	reads := []int{1, 7, 1000, 64 * 1024}
	for _, sendWindow := range windows {
		for _, recvWindow := range windows {
			if sendWindow > recvWindow {
				// not a valid deployment: the sender would overrun the
				// receiver's buffer whatever the ack policy
				continue
			}
			for _, readSize := range reads {
				name := fmt.Sprintf("send=%d/recv=%d/read=%d", sendWindow, recvWindow, readSize)
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					total := 512 * 1024
					if sendWindow < 100 {
						total = 2000
					}
					c, s := net.Pipe()
					sender := Client(c, &Config{MaxWindowSize: sendWindow})
					receiver := Server(s, &Config{MaxWindowSize: recvWindow})
					defer sender.Close()
					defer receiver.Close()

					payload := make([]byte, total)
					rand.New(rand.NewSource(int64(total))).Read(payload)
					want := sha256.Sum256(payload)

					go func() {
						str, err := sender.OpenStream()
						if err != nil {
							return
						}
						_, _ = str.Write(payload)
						_ = str.CloseWrite()
					}()

					done := make(chan error, 1)
					go func() {
						str, err := receiver.AcceptStream()
						if err != nil {
							done <- err
							return
						}
						h := sha256.New()
						n, err := io.CopyBuffer(h, onlyReader{str}, make([]byte, readSize))
						if err == nil && n != int64(total) {
							err = fmt.Errorf("read %d bytes, want %d", n, total)
						}
						if err == nil && !bytes.Equal(h.Sum(nil), want[:]) {
							err = fmt.Errorf("payload corrupted")
						}
						done <- err
					}()

					select {
					case err := <-done:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(30 * time.Second):
						t.Fatal("transfer stalled")
					}
				})
			}
		}
	}
}
