package muxado

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"testing"
	"time"
)

func testTLSConfigs(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}},
		&tls.Config{InsecureSkipVerify: true}
}

// TestWriteFrameRaceSessionDeath verifies that closing a stream immediately
// after a write returns early due to session shutdown does not race with
// session.writer() reading the previous DATA frame header.
func TestWriteFrameRaceSessionDeath(t *testing.T) {
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		serverTLS, clientTLS := testTLSConfigs(t)

		cConn, sConn := net.Pipe()
		srvTLS := tls.Server(sConn, serverTLS)
		cliTLS := tls.Client(cConn, clientTLS)

		hsDone := make(chan error, 1)
		go func() { hsDone <- cliTLS.Handshake() }()
		if err := srvTLS.Handshake(); err != nil {
			t.Fatal(err)
		}
		if err := <-hsDone; err != nil {
			t.Fatal(err)
		}

		srv := NewHeartbeat(NewTypedStreamSession(Server(srvTLS, config(0))), nil, nil)

		// Drain the 4-byte typed-stream header written by OpenTypedStream, then stop
		// reading so the next Write blocks in net.Pipe.Write after tls.Conn encrypts
		// the DATA frame header.
		go func() {
			buf := make([]byte, 4096)
			_, _ = cliTLS.Read(buf)
			_, _ = cliTLS.Read(buf)
		}()

		str, err := srv.OpenTypedStream(1)
		if err != nil {
			t.Fatal(err)
		}

		go func() {
			time.Sleep(10 * time.Millisecond)
			_ = srv.Close()
		}()

		func() {
			defer str.Close()
			_, _ = str.Write([]byte(`{"probe":true}`))
		}()

		_ = cliTLS.Close()
	})
}

// TestWriteFrameRaceWriteDeadline verifies that closing (or writing again to)
// a stream after a write deadline timeout does not race with session.writer()
// reading the timed-out DATA frame header.
func TestWriteFrameRaceWriteDeadline(t *testing.T) {
	forEachWriteMode(t, func(t *testing.T, config func(uint32) *Config) {
		// each Close waits out its GOAWAY's time limit on a transport that
		// is not read, so run the modes side by side
		t.Parallel()
		for range 50 {
			cConn, sConn := net.Pipe()
			srv := Server(sConn, config(0))

			str, err := srv.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			_ = str.SetWriteDeadline(time.Now().Add(time.Millisecond))

			go func() {
				time.Sleep(time.Millisecond)
				buf := make([]byte, 1024)
				_, _ = cConn.Read(buf)
			}()

			_, _ = str.Write([]byte("hello"))
			_ = str.Close()

			_ = srv.Close()
			_ = cConn.Close()
		}
	})
}
