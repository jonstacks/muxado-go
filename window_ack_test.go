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

// Bytes that have been read but not yet credited to the remote are still
// part of the window that it has used: it may not send them again until it
// has been told that it can.
func TestInboundBufferEnforcesAnnouncedCredit(t *testing.T) {
	t.Parallel()
	var b inboundBuffer
	b.Init(1000)
	if err := b.ReadFrame(bytes.NewReader(make([]byte, 1000)), 1000); err != nil {
		t.Fatal(err)
	}
	if n, ack, err := b.Read(make([]byte, 100)); n != 100 || ack != 0 || err != nil {
		t.Fatalf("Read = %d, ack %d, %v; want 100, ack 0", n, ack, err)
	}
	// 100 bytes were read, but the remote has not been told: it has no room
	rd := bytes.NewReader(make([]byte, 100))
	if err := b.ReadFrame(rd, 100); err != errBufferFull {
		t.Fatalf("ReadFrame of unannounced credit = %v, want errBufferFull", err)
	}
	if rd.Len() != 0 {
		t.Fatalf("%d bytes of the refused frame were left on the transport", rd.Len())
	}

	// once credit has been handed over, the remote may use exactly that
	var b2 inboundBuffer
	b2.Init(1000)
	if err := b2.ReadFrame(bytes.NewReader(make([]byte, 1000)), 1000); err != nil {
		t.Fatal(err)
	}
	if n, ack, err := b2.Read(make([]byte, 1000)); n != 1000 || ack != 1000 || err != nil {
		t.Fatalf("draining Read = %d, ack %d, %v; want 1000, ack 1000", n, ack, err)
	}
	if err := b2.ReadFrame(bytes.NewReader(make([]byte, 1000)), 1000); err != nil {
		t.Fatalf("ReadFrame of announced credit: %v", err)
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
			// the remote sends no more than it has been credited with
			if space := window - b.Len() - b.unacked; space > 0 && (b.Len() == 0 || rng.Intn(2) == 0) {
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

// The remote may only send what it has been credited with. Credit is
// announced lazily, so bytes that the application has read but that have
// not been announced yet are not the remote's to use, and a remote that uses
// them anyway is reset with a flow control error.
func TestWindowIsEnforcedAgainstAnnouncedCredit(t *testing.T) {
	t.Parallel()
	const window = 1024
	c, s := net.Pipe()
	server := Server(s, &Config{MaxWindowSize: window})
	defer server.Close()
	defer c.Close()

	// the remote is a raw framer, so that it can misbehave
	fr := frame.NewFramer(c, c)
	frames := make(chan frame.Frame, 64)
	go func() {
		defer close(frames)
		for {
			f, err := fr.ReadFrame()
			if err != nil {
				return
			}
			// the frame is reused by the next ReadFrame: keep what matters
			switch f := f.(type) {
			case *frame.WndInc:
				var w frame.WndInc
				_ = w.Pack(f.StreamId(), f.WindowIncrement())
				frames <- &w
			case *frame.Rst:
				var r frame.Rst
				_ = r.Pack(f.StreamId(), f.ErrorCode())
				frames <- &r
			}
		}
	}()
	send := func(n int, syn bool) {
		t.Helper()
		var d frame.Data
		if err := d.Pack(1, make([]byte, n), false, syn); err != nil {
			t.Fatal(err)
		}
		if err := fr.WriteFrame(&d); err != nil {
			t.Fatal(err)
		}
	}

	send(window, true) // use the whole window
	str, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	// The application consumes less than a quarter of the window and does
	// not drain the buffer, so no credit is due yet.
	const consumed = 100
	if _, err := io.ReadFull(str, make([]byte, consumed)); err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-frames:
		t.Fatalf("got %v before any credit was due", f)
	case <-time.After(50 * time.Millisecond):
	}

	// send what was consumed, which the remote has not been credited with
	send(consumed, false)
	timeout := time.After(5 * time.Second)
	for {
		select {
		case f, ok := <-frames:
			if !ok {
				t.Fatal("session ended without resetting the stream")
			}
			if rst, ok := f.(*frame.Rst); ok {
				if rst.StreamId() != 1 || ErrorCode(rst.ErrorCode()) != FlowControlError {
					t.Fatalf("got RST of stream %d with %d, want stream 1 with a flow control error", rst.StreamId(), rst.ErrorCode())
				}
				return
			}
			t.Fatalf("got %v, want a RST", f)
		case <-timeout:
			t.Fatalf("remote sent %d bytes beyond its announced credit and was not reset", consumed)
		}
	}
}

// wndIncs parses the frames in b and returns the increment of each WNDINC
// for stream id, skipping everything else.
func wndIncs(t *testing.T, b []byte, id frame.StreamId) (incs []uint32) {
	t.Helper()
	fr := frame.NewFramer(bytes.NewReader(b), io.Discard)
	for {
		f, err := fr.ReadFrame()
		if err == io.EOF {
			return incs
		}
		if err != nil {
			t.Fatalf("parsing what was written: %v", err)
		}
		switch f := f.(type) {
		case *frame.WndInc:
			if f.StreamId() == id {
				incs = append(incs, f.WindowIncrement())
			}
		case *frame.Data:
			if _, err := io.Copy(io.Discard, f.Reader()); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// waitForWndIncs waits until the transport has been sent want WNDINC frames
// for stream id, and returns their increments.
func waitForWndIncs(t *testing.T, trans *recordingTransport, id frame.StreamId, want int) []uint32 {
	t.Helper()
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		incs := wndIncs(t, bytes.Join(trans.recorded(), nil), id)
		if len(incs) >= want {
			return incs
		}
		if time.Since(start) > 5*time.Second {
			t.Fatalf("got WNDINC increments %v, want %d of them", incs, want)
		}
	}
}

// Granting credit never waits for the transport, and credit granted while
// the writer is busy goes out in one WNDINC frame, with none of it lost.
func TestWindowUpdatesMergeWhileWriterBusy(t *testing.T) {
	t.Parallel()
	trans := newRecordingTransport()
	sess := Client(trans, nil).(*session)
	defer sess.Close()
	s, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	str := s.(*stream)

	// occupy the writer inside the transport
	trans.hold()
	done := make(chan error, 1)
	go func() {
		_, err := str.Write([]byte("hello"))
		done <- err
	}()
	for len(trans.recorded()) == 0 {
		time.Sleep(time.Millisecond)
	}

	total := 0
	for i := 1; i <= 100; i++ {
		str.sendWindowUpdate(uint32(i))
		total += i
	}
	sess.sq.mu.Lock()
	listed := len(sess.sq.credit)
	sess.sq.mu.Unlock()
	if listed != 1 {
		t.Fatalf("stream listed %d times for 100 window updates, want once", listed)
	}

	trans.release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	incs := waitForWndIncs(t, trans, str.id, 1)
	if len(incs) != 1 || int(incs[0]) != total {
		t.Fatalf("got WNDINC increments %v, want one of %d", incs, total)
	}
	if c := str.credit.Load(); c != 0 {
		t.Fatalf("%d credit left owed after it was sent", c)
	}

	// once it has been sent, new credit is announced again
	str.sendWindowUpdate(7)
	incs = waitForWndIncs(t, trans, str.id, 2)
	if len(incs) != 2 || incs[1] != 7 {
		t.Fatalf("got WNDINC increments %v, want a second one of 7", incs)
	}
}

// More credit than fits in one WNDINC frame is split, not truncated.
func TestWindowUpdateSplitsOversizedCredit(t *testing.T) {
	t.Parallel()
	trans := newRecordingTransport()
	sess := Client(trans, nil).(*session)
	defer sess.Close()
	s, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	str := s.(*stream)

	const credit = 2*maxWindowIncrement + 12345
	str.credit.Store(credit)
	sess.queueCredit(str)
	incs := waitForWndIncs(t, trans, str.id, 3)
	var sum uint64
	for _, inc := range incs {
		sum += uint64(inc)
	}
	if len(incs) != 3 || sum != credit {
		t.Fatalf("got increments %v totalling %d, want 3 totalling %d", incs, sum, uint64(credit))
	}
}
