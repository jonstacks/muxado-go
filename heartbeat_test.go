package muxado

import (
	"io"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// TestHeartbeatAfterTimeout verifies that a late heartbeat rearms the watchdog
// after the previous timer expiration has already been consumed.
func TestHeartbeatAfterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := make(chan bool, 1)
		hb := NewHeartbeat(nil, func(_ time.Duration, timeout bool) {
			events <- timeout
		}, &HeartbeatConfig{Interval: time.Second})
		defer hb.watchdog.Stop()

		hb.cbMu.Lock()
		hb.armWatchdogLocked(time.Second)
		hb.cbMu.Unlock()

		if !<-events {
			t.Fatal("expected initial heartbeat timeout")
		}

		// what tick does with a heartbeat that comes back
		hb.cbMu.Lock()
		hb.cb(time.Millisecond, false)
		hb.armWatchdogLocked(time.Second)
		hb.cbMu.Unlock()
		if <-events {
			t.Fatal("expected successful late heartbeat")
		}

		if !<-events {
			t.Fatal("expected heartbeat timeout after timer reset")
		}
	})
}

// TestHeartbeatFast is a regression test for a 0ms
// timeout being detectable
func TestHeartbeatFast(t *testing.T) {
	ctx := t.Context()

	client, serv := net.Pipe()
	stopServerHBs := make(chan struct{})
	go func() {
		sess := Server(serv, nil)
		typed := NewTypedStreamSession(sess)
		hb := NewHeartbeat(typed, func(d time.Duration, timeout bool) {
			if timeout {
				panic("timeout")
			}
		}, &HeartbeatConfig{
			Interval:  5 * time.Millisecond,
			Tolerance: 100 * time.Millisecond,
			Type:      defaultStreamType,
		})
		str, err := hb.AcceptTypedStream()
		if err != nil {
			panic(err)
		}
		<-stopServerHBs
		str.Close()

		<-ctx.Done()
		sess.Close()
	}()

	clientSess := Client(client, nil)
	clientTyped := NewTypedStreamSession(clientSess)
	hb := NewHeartbeat(clientTyped, func(d time.Duration, timeout bool) {
		if timeout {
			panic("timeout")
		}
	}, &HeartbeatConfig{
		Interval:  5 * time.Millisecond,
		Tolerance: 500 * time.Millisecond,
		Type:      defaultStreamType,
	})
	hb.Start()

	for range 10 {
		_, ok := hb.Beat()
		if !ok {
			t.Fatal("beat failed")
		}
	}

}

// heartbeatPair returns two sessions over a TCP connection, each with a
// Heartbeat, both answering the other's heartbeats. Neither is started.
func heartbeatPair(t *testing.T, ccb, scb func(time.Duration, bool), config *HeartbeatConfig) (client, server *Heartbeat) {
	t.Helper()
	c, s := tcpTransport()
	client = NewHeartbeat(NewTypedStreamSession(Client(c, nil)), ccb, config)
	server = NewHeartbeat(NewTypedStreamSession(Server(s, nil)), scb, config)
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	for _, hb := range []*Heartbeat{client, server} {
		go func() {
			for {
				str, err := hb.AcceptTypedStream()
				if err != nil {
					return
				}
				// application streams echo
				go func() { _, _ = io.Copy(str, str) }()
			}
		}()
	}
	return client, server
}

// heartbeatGoroutines counts the goroutines that are running heartbeat code.
func heartbeatGoroutines() int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, fn := range []string{
			"(*Heartbeat).open", "(*Heartbeat).tick", "(*Heartbeat).Beat",
			"(*Heartbeat).expire", "(*Heartbeat).respond", "(*echoer).run",
		} {
			if strings.Contains(g, "muxado/v2."+fn) {
				n++
				break
			}
		}
	}
	return n
}

// Between heartbeats, neither the side that sends them nor the side that
// answers them has a goroutine for them.
func TestHeartbeatHasNoIdleGoroutines(t *testing.T) {
	// not parallel: it counts goroutines of every session in the process
	var beats atomic.Int32
	cb := func(_ time.Duration, timeout bool) {
		if !timeout {
			beats.Add(1)
		}
	}
	client, server := heartbeatPair(t, cb, cb, &HeartbeatConfig{
		Interval:  50 * time.Millisecond,
		Tolerance: 10 * time.Second,
		Type:      defaultStreamType,
	})
	client.Start()
	server.Start()
	for _, hb := range []*Heartbeat{client, server} {
		if _, ok := hb.Beat(); !ok {
			t.Fatal("Beat failed")
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for beats.Load() < 6 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d heartbeats in 5s", beats.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Heartbeats take a moment each, every 50ms on each side: look for a
	// moment with none in flight.
	for n := heartbeatGoroutines(); n > 0; n = heartbeatGoroutines() {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines running heartbeat code between heartbeats", n)
		}
		time.Sleep(time.Millisecond)
	}
}

// A callback that takes its time holds up only the heartbeats of its own
// Heartbeat: the session goes on reading, and answering the remote's
// heartbeats, and application streams keep working.
func TestHeartbeatSlowCallback(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var calls atomic.Int32
	slow := func(_ time.Duration, timeout bool) {
		if calls.Add(1) == 1 {
			<-release
		}
	}
	client, server := heartbeatPair(t, slow, func(time.Duration, bool) {}, &HeartbeatConfig{
		Interval:  10 * time.Millisecond,
		Tolerance: 10 * time.Second,
		Type:      defaultStreamType,
	})
	client.Start()
	server.SetInterval(time.Hour) // its heartbeats only from Beat
	server.Start()
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no heartbeat")
		}
		time.Sleep(time.Millisecond)
	}

	// the client's callback is stuck; the client still answers
	for range 5 {
		if _, ok := server.Beat(); !ok {
			t.Fatal("server's Beat failed while the client's callback was stuck")
		}
	}
	str, err := server.OpenTypedStream(1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := str.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4)
	if _, err := io.ReadFull(str, got); err != nil || string(got) != "ping" {
		t.Fatalf("echo = %q, %v", got, err)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("callback called %d times while its first call was stuck", n)
	}

	// let it go, and heartbeats resume
	close(release)
	for calls.Load() < 5 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d callbacks after the first returned", calls.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

// silentPeer is a session that accepts heartbeat streams and does not
// answer them until told to.
func silentPeer(t *testing.T, trans net.Conn) (answer func()) {
	t.Helper()
	sess := NewTypedStreamSession(Server(trans, nil))
	t.Cleanup(func() { sess.Close() })
	strs := make(chan Stream, 1)
	go func() {
		str, err := sess.AcceptTypedStream()
		if err != nil {
			return
		}
		strs <- str
	}()
	return func() {
		str := <-strs
		go func() { _, _ = io.Copy(str, str) }()
	}
}

// If no heartbeat comes back within the interval and the tolerance, the
// callback is told of a timeout, once. A heartbeat that then comes back late
// is reported, and arms the watchdog again.
func TestHeartbeatToleranceTimeout(t *testing.T) {
	t.Parallel()
	type event struct {
		d       time.Duration
		timeout bool
		at      time.Duration
	}
	events := make(chan event, 100)
	start := time.Now()
	c, s := tcpTransport()
	answer := silentPeer(t, s)
	hb := NewHeartbeat(NewTypedStreamSession(Client(c, nil)), func(d time.Duration, timeout bool) {
		events <- event{d, timeout, time.Since(start)}
	}, &HeartbeatConfig{
		Interval:  20 * time.Millisecond,
		Tolerance: 50 * time.Millisecond,
		Type:      defaultStreamType,
	})
	defer hb.Close()
	hb.Start()

	e := <-events
	if !e.timeout {
		t.Fatalf("first callback %+v, want a timeout", e)
	}
	if e.at < 70*time.Millisecond {
		t.Fatalf("timeout after %v, before interval plus tolerance", e.at)
	}
	select {
	case e := <-events:
		t.Fatalf("second callback %+v with no heartbeat back: the timeout is reported once", e)
	case <-time.After(200 * time.Millisecond):
	}

	answer()
	e = <-events
	if e.timeout || e.d < 200*time.Millisecond {
		t.Fatalf("callback %+v, want the late heartbeat", e)
	}
	// and heartbeats go on, in time
	for range 3 {
		if e := <-events; e.timeout {
			t.Fatalf("callback %+v, want a heartbeat", e)
		}
	}
}

// Closing a Heartbeat while a heartbeat is in flight ends that heartbeat
// without a callback, and leaves no goroutine behind; so does the remote
// going away, whose timeout is reported once.
func TestHeartbeatSessionCloseMidBeat(t *testing.T) {
	// not parallel: it counts goroutines of every session in the process
	for _, which := range []string{"local", "remote"} {
		t.Run(which, func(t *testing.T) {
			events := make(chan bool, 100)
			c, s := tcpTransport()
			silentPeer(t, s) // the heartbeat stays in flight
			hb := NewHeartbeat(NewTypedStreamSession(Client(c, nil)), func(_ time.Duration, timeout bool) {
				events <- timeout
			}, &HeartbeatConfig{
				Interval:  10 * time.Millisecond,
				Tolerance: 100 * time.Millisecond,
				Type:      defaultStreamType,
			})
			defer hb.Close()
			hb.Start()

			deadline := time.Now().Add(5 * time.Second)
			for heartbeatGoroutines() == 0 {
				if time.Now().After(deadline) {
					t.Fatal("no heartbeat in flight")
				}
				time.Sleep(time.Millisecond)
			}
			if which == "local" {
				hb.Close()
			} else {
				s.Close()
			}
			for n := heartbeatGoroutines(); n > 0; n = heartbeatGoroutines() {
				if time.Now().After(deadline) {
					t.Fatalf("%d goroutines still running heartbeat code", n)
				}
				time.Sleep(time.Millisecond)
			}
			select {
			case timeout := <-events:
				if which == "local" {
					t.Fatalf("callback (timeout=%v) after Close", timeout)
				}
				if !timeout {
					t.Fatal("heartbeat reported on a session whose remote went away")
				}
			case <-time.After(300 * time.Millisecond):
				if which == "remote" {
					t.Fatal("no timeout reported after the remote went away")
				}
			}
			select {
			case timeout := <-events:
				t.Fatalf("another callback (timeout=%v)", timeout)
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
}

// otherTypedSession hides the muxado stream behind a TypedStream of
// another type, as a Session implementation other than muxado's would.
type otherTypedSession struct{ TypedStreamSession }

type otherTypedStream struct{ TypedStream }

func (s otherTypedSession) AcceptTypedStream() (TypedStream, error) {
	str, err := s.TypedStreamSession.AcceptTypedStream()
	if err != nil {
		return nil, err
	}
	return otherTypedStream{str}, nil
}

// Heartbeats on a stream that is not muxado's are answered by a goroutine
// that reads the stream.
func TestHeartbeatAnswersOtherStreams(t *testing.T) {
	t.Parallel()
	c, s := tcpTransport()
	client := NewHeartbeat(NewTypedStreamSession(Client(c, nil)), func(time.Duration, bool) {}, nil)
	server := NewHeartbeat(otherTypedSession{NewTypedStreamSession(Server(s, nil))}, func(time.Duration, bool) {}, nil)
	defer client.Close()
	defer server.Close()
	go func() { _, _ = server.AcceptTypedStream() }()
	client.Start()
	for range 3 {
		if _, ok := client.Beat(); !ok {
			t.Fatal("Beat failed")
		}
	}
}
