package muxado

import (
	"bytes"
	"io"
	"testing"
	"time"
)

// TestSmallReadsDoNotStallSender checks flow control with a tiny window and a
// reader that consumes a few bytes at a time: a payload many times the window
// size must still arrive.
func TestSmallReadsDoNotStallSender(t *testing.T) {
	c, s := tcpTransport()
	client := Client(c, &Config{MaxWindowSize: 1024})
	server := Server(s, &Config{MaxWindowSize: 1024})
	defer client.Close()
	defer server.Close()

	payload := bytes.Repeat([]byte("0123456789abcdef"), 64<<10) // 1MB
	go func() {
		str, err := client.OpenStream()
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := str.Write(payload); err != nil {
			t.Error(err)
		}
		_ = str.CloseWrite()
	}()

	done := make(chan []byte, 1)
	go func() {
		str, err := server.AcceptStream()
		if err != nil {
			t.Error(err)
			done <- nil
			return
		}
		var got bytes.Buffer
		buf := make([]byte, 7)
		for {
			n, err := str.Read(buf)
			got.Write(buf[:n])
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Error(err)
				break
			}
		}
		done <- got.Bytes()
	}()

	select {
	case got := <-done:
		if !bytes.Equal(got, payload) {
			t.Fatalf("received %d bytes, want %d identical bytes", len(got), len(payload))
		}
	case <-time.After(10 * time.Second):
		t.Fatal("transfer stalled")
	}
}

// TestSmallerRemoteWindowDoesNotStall covers peers configured with different
// window sizes. muxado does not exchange window sizes: a sender starts with
// its own MaxWindowSize as its send window. A receiver with a larger window
// must still return credit to a sender whose window is much smaller.
func TestSmallerRemoteWindowDoesNotStall(t *testing.T) {
	c, s := tcpTransport()
	client := Client(c, &Config{MaxWindowSize: 16 << 10})
	server := Server(s, nil) // default 256KB window
	defer client.Close()
	defer server.Close()

	payload := make([]byte, 1<<20)
	go func() {
		str, err := client.OpenStream()
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := str.Write(payload); err != nil {
			t.Error(err)
		}
		_ = str.CloseWrite()
	}()

	done := make(chan int64, 1)
	go func() {
		str, err := server.AcceptStream()
		if err != nil {
			t.Error(err)
			done <- -1
			return
		}
		// plain Read loop, the most common way to consume a stream
		var n int64
		buf := make([]byte, 32<<10)
		for {
			m, err := str.Read(buf)
			n += int64(m)
			if err != nil {
				break
			}
		}
		done <- n
	}()

	select {
	case n := <-done:
		if n != int64(len(payload)) {
			t.Fatalf("received %d bytes, want %d", n, len(payload))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("transfer stalled")
	}
}
