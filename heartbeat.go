package muxado

import (
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultHeartbeatInterval             = 10 * time.Second
	defaultHeartbeatTolerance            = 15 * time.Second
	defaultStreamType         StreamType = 0xFFFFFFFF
)

type HeartbeatSession interface {
	TypedStreamSession
	// Beat returns the duration of the next heartbeat, and a bool indicating if
	// it was received
	Beat() (time.Duration, bool)
	Start()
	SetInterval(d time.Duration)
	SetTolerance(d time.Duration)
}

type HeartbeatConfig struct {
	Interval  time.Duration
	Tolerance time.Duration
	Type      StreamType
}

func NewHeartbeatConfig() *HeartbeatConfig {
	return &HeartbeatConfig{
		Interval:  defaultHeartbeatInterval,
		Tolerance: defaultHeartbeatTolerance,
		Type:      defaultStreamType,
	}
}

// Heartbeat sends heartbeats to the remote on a stream of its own, and
// answers the remote's.
//
// It keeps no goroutine of its own between heartbeats. Each heartbeat is sent
// from a timer, by a goroutine that lives until the answer comes back, and
// the remote's heartbeats are answered by a goroutine that is started when
// one arrives and exits once it has answered.
type Heartbeat struct {
	// atomically accessed, must be first in structure for ARM/x86 alignment
	interval  int64
	tolerance int64

	TypedStreamSession
	config HeartbeatConfig
	cb     func(time.Duration, bool)

	started atomic.Bool
	closed  atomic.Bool

	// The heartbeat stream, once it is open: ready is closed then. A
	// heartbeat holds sem while it uses the stream, so that one heartbeat at
	// a time is in flight. failed is set once the stream has failed.
	stream Stream
	ready  chan struct{}
	sem    chan struct{}
	failed atomic.Bool

	ticker *time.Timer // sends the next heartbeat when it fires

	// cbMu is held to call cb, so that calls never overlap, and protects
	// deadline: when the watchdog, if it fires, reports a timeout. A beat
	// that comes back in time moves the deadline and resets the watchdog.
	cbMu     sync.Mutex
	deadline time.Time
	watchdog *time.Timer
}

// NewHeartbeat creates a heartbeat stream.
// The provided callback will be called on each heartbeat
// with the heartbeat duration, as well as whether this was
// a timeout or not. Being called with '(0, true)'
// indicates a timeout.
func NewHeartbeat(sess TypedStreamSession, cb func(time.Duration, bool), config *HeartbeatConfig) *Heartbeat {
	if config == nil {
		config = NewHeartbeatConfig()
	}
	h := &Heartbeat{
		TypedStreamSession: sess,
		config:             *config,
		cb:                 cb,
		interval:           int64(config.Interval),
		tolerance:          int64(config.Tolerance),
		ready:              make(chan struct{}),
		sem:                make(chan struct{}, 1),
	}
	// Made stopped, so that Close need not wonder whether Start has made
	// them. A timer that is not running holds no goroutine.
	h.ticker = time.AfterFunc(time.Hour, h.tick)
	h.ticker.Stop()
	h.watchdog = time.AfterFunc(time.Hour, h.expire)
	h.watchdog.Stop()
	return h
}

func (h *Heartbeat) Accept() (net.Conn, error) {
	return h.AcceptTypedStream()
}

// Beat sends a heartbeat now and waits for its answer, for up to the
// tolerance. It does not call the callback.
func (h *Heartbeat) Beat() (time.Duration, bool) {
	timeout := time.NewTimer(time.Duration(atomic.LoadInt64(&h.tolerance)))
	defer timeout.Stop()
	select {
	case <-h.ready:
	case <-timeout.C:
		return 0, false
	}
	select {
	case h.sem <- struct{}{}:
	case <-timeout.C:
		return 0, false
	}
	res := make(chan time.Duration, 1)
	// The heartbeat goes on if this gives up on it, so that the stream
	// stays in step: the next heartbeat starts after its answer.
	go func() {
		latency, err := h.roundTrip()
		<-h.sem
		if err == nil {
			res <- latency
		}
	}()
	select {
	case <-timeout.C:
		return 0, false
	case latency := <-res:
		return latency, true
	}
}

func (h *Heartbeat) AcceptStream() (Stream, error) {
	return h.TypedStreamSession.AcceptTypedStream()
}

func (h *Heartbeat) SetInterval(d time.Duration) {
	atomic.StoreInt64(&h.interval, int64(d))
}

func (h *Heartbeat) SetTolerance(d time.Duration) {
	atomic.StoreInt64(&h.tolerance, int64(d))
}

// Close stops sending heartbeats and closes the session. The callback is not
// called once Close has returned, unless a call was already under way.
func (h *Heartbeat) Close() error {
	h.closed.Store(true)
	h.ticker.Stop()
	h.watchdog.Stop()
	return h.TypedStreamSession.Close()
}

// AcceptTypedStream accepts the next stream that the remote opens that is not
// a heartbeat stream. The remote's heartbeat streams that it accepts on the
// way are answered from then on, whether or not it is called again.
func (h *Heartbeat) AcceptTypedStream() (TypedStream, error) {
	for {
		str, err := h.TypedStreamSession.AcceptTypedStream()
		if err != nil {
			return nil, err
		}
		if str.StreamType() != h.config.Type {
			return str, nil
		}
		h.respond(str)
	}
}

// Start starts sending heartbeats: one every interval, each of which, when
// it comes back, is reported to the callback. If none comes back within
// interval plus tolerance of the last, the callback is told of a timeout,
// once, until one does come back. Calling Start again does nothing.
func (h *Heartbeat) Start() {
	if h.closed.Load() || h.started.Swap(true) {
		return
	}
	interval, tolerance := h.getDurations()
	h.cbMu.Lock()
	h.armWatchdogLocked(interval + tolerance)
	h.cbMu.Unlock()
	// opening the stream writes to the session, which can wait: not here
	go h.open()
}

func (h *Heartbeat) getDurations() (time.Duration, time.Duration) {
	return time.Duration(atomic.LoadInt64(&h.interval)), time.Duration(atomic.LoadInt64(&h.tolerance))
}

// open opens the heartbeat stream and schedules the first heartbeat.
func (h *Heartbeat) open() {
	stream, err := h.OpenTypedStream(h.config.Type)
	if err != nil {
		return
	}
	h.stream = stream
	close(h.ready)
	if h.closed.Load() {
		_ = stream.Close()
		return
	}
	interval, _ := h.getDurations()
	h.ticker.Reset(interval)
}

// tick sends a heartbeat, on the ticker's goroutine, and waits for it to come
// back. It schedules the next for an interval after this one was due, as a
// time.Ticker would.
func (h *Heartbeat) tick() {
	due := time.Now()
	if h.closed.Load() {
		return
	}
	<-h.ready // closed before the first tick was scheduled; orders h.stream
	h.sem <- struct{}{}
	latency, err := h.roundTrip()
	<-h.sem
	if err != nil {
		return
	}
	h.cbMu.Lock()
	if !h.closed.Load() {
		h.cb(latency, false)
		// the durations may have changed while the callback ran
		interval, tolerance := h.getDurations()
		h.armWatchdogLocked(interval + tolerance)
	}
	h.cbMu.Unlock()
	if !h.closed.Load() {
		interval, _ := h.getDurations()
		h.ticker.Reset(max(interval-time.Since(due), 0))
	}
}

var (
	errHeartbeatMismatch = errors.New("heartbeat answered with the wrong value")
	errHeartbeatFailed   = errors.New("heartbeat stream failed")
)

// roundTrip sends a heartbeat and waits for it to come back. The caller holds
// sem. Once a heartbeat has failed, so does every later one: the stream is
// closed, and has nothing more to say.
func (h *Heartbeat) roundTrip() (time.Duration, error) {
	if h.failed.Load() {
		return 0, errHeartbeatFailed
	}
	start := time.Now()
	var b [4]byte
	id := rand.Uint32()
	binary.BigEndian.PutUint32(b[:], id)
	_, err := h.stream.Write(b[:])
	if err == nil {
		_, err = io.ReadFull(h.stream, b[:])
	}
	if err == nil && binary.BigEndian.Uint32(b[:]) != id {
		err = errHeartbeatMismatch
	}
	if err != nil {
		h.failed.Store(true)
		_ = h.stream.Close()
		return 0, err
	}
	return time.Since(start), nil
}

// armWatchdogLocked has the watchdog report a timeout after d, unless it is
// armed again first. The caller holds cbMu.
func (h *Heartbeat) armWatchdogLocked(d time.Duration) {
	h.deadline = time.Now().Add(d)
	h.watchdog.Reset(d)
}

// expire reports a timeout, unless the watchdog has been armed again since
// it fired.
func (h *Heartbeat) expire() {
	h.cbMu.Lock()
	defer h.cbMu.Unlock()
	if h.closed.Load() || time.Now().Before(h.deadline) {
		return
	}
	h.cb(0, true)
}

// respond answers the heartbeats that the remote sends on s, by sending back
// what it receives.
func (h *Heartbeat) respond(s TypedStream) {
	if ts, ok := s.(*typedStream); ok {
		if st, ok := ts.Stream.(*stream); ok {
			e := &echoer{st: st}
			st.notifyData(e.notify)
			// anything that arrived before is answered now
			e.notify()
			return
		}
	}
	// a stream from another Session implementation can only be read by
	// waiting on it
	go func() {
		// read the next heartbeat id and respond
		buf := make([]byte, 4)
		for {
			if _, err := io.ReadFull(s, buf); err != nil {
				return
			}
			if _, err := s.Write(buf); err != nil {
				return
			}
		}
	}()
}

// echoer sends back what a stream receives, without a goroutine waiting on
// the stream: its session's reader goroutine calls notify when data arrives,
// which starts a goroutine to send the data back, unless one is already
// running.
type echoer struct {
	st *stream

	// pending counts the calls to notify that no goroutine has yet answered
	// for. Whoever takes it from zero starts the goroutine; the goroutine
	// exits once it has sent back all that had arrived when it took the
	// count down to zero.
	pending atomic.Int64

	// done is set once the stream has failed. What arrives after that is
	// left unread, as it is by a reader that has given up.
	done atomic.Bool
}

// notify is called on the session's reader goroutine whenever data has
// arrived. It must not block.
func (e *echoer) notify() {
	if e.pending.Add(1) == 1 && !e.done.Load() {
		go e.run()
	}
}

func (e *echoer) run() {
	var buf [64]byte
	for {
		n := e.pending.Load()
		// Everything that had arrived by the time of the notify calls
		// counted in n is buffered now, so this sends it all back.
		for {
			m, err := e.st.tryRead(buf[:])
			if m > 0 {
				if _, werr := e.st.Write(buf[:m]); werr != nil {
					err = werr
				}
			}
			if err != nil {
				// pending is left as it is: no goroutine is started again
				e.done.Store(true)
				return
			}
			if m == 0 {
				break
			}
		}
		if e.pending.Add(-n) == 0 {
			return
		}
	}
}
