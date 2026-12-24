// Tests of the hybrid client's download stream: an httptest server writes
// EncodeBinary frames the way the server's downlink does, openDownload
// opens the GET through the real dialer, and streamInput feeds a real conn
// with a recording send func. The watchdog runs on a fake clock.
package ymq

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
)

// streamHandler is the handler of a download stream test server: it writes
// what the test wants and, to keep the stream open, holds on release.
type streamHandler func(w http.ResponseWriter, r *http.Request, release <-chan struct{})

// newStreamServer starts an httptest server for h. release closes at
// cleanup, before the server closes, so a handler holding on it returns
// first and the server's Close does not wait forever.
func newStreamServer(t *testing.T, h streamHandler) *httptest.Server {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h(w, r, release)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	return srv
}

// encodeFrames is the stream form of frames, one EncodeBinary message each,
// built by the test so an encode error fails the test rather than the
// handler.
func encodeFrames(t *testing.T, frames ...*Frame) [][]byte {
	t.Helper()
	msgs := make([][]byte, 0, len(frames))
	for _, f := range frames {
		msg, err := EncodeBinary(f)
		if err != nil {
			t.Fatalf("EncodeBinary(%+v): %v", f, err)
		}
		msgs = append(msgs, msg)
	}
	return msgs
}

// writeStream writes the encoded frames to the stream, flushed one by one,
// so the client sees each as it comes.
func writeStream(w http.ResponseWriter, msgs ...[]byte) {
	flusher, _ := w.(http.Flusher)
	for _, msg := range msgs {
		_, _ = w.Write(msg)
		if flusher != nil {
			flusher.Flush()
		}
	}
}

// serverDest is the loopback destination of srv, what openDownload dials.
func serverDest(t *testing.T, srv *httptest.Server) xnet.Destination {
	t.Helper()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse %s: %v", srv.URL, err)
	}
	host, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split %s: %v", u.Host, err)
	}
	port, err := xnet.PortFromString(portStr)
	if err != nil {
		t.Fatalf("port %s: %v", portStr, err)
	}
	return xnet.TCPDestination(xnet.ParseAddress(host), port)
}

// openStream opens the download stream of srv for conn and builds its
// reader; the test starts run.
func openStream(t *testing.T, ctx context.Context, srv *httptest.Server, conn *Conn, syn chan<- struct{}) *streamInput {
	t.Helper()
	resp, err := openDownloadFn(ctx, serverDest(t, srv), &internet.MemoryStreamConfig{}, srv.URL+"/ymq/")
	if err != nil {
		t.Fatalf("openDownload: %v", err)
	}
	return newStreamInput(resp.Body, conn, syn, time.Duration(DefaultStreamKeepaliveSecs)*time.Second)
}

// waitDone waits for the stream reader to return, bounded.
func waitDone(t *testing.T, s *streamInput, d time.Duration) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(d):
		t.Fatal("timed out waiting for the stream reader to return")
	}
}

// hybridClientConn is the conn of a hybrid client: it tracks its sends.
func hybridClientConn(t *testing.T, id [16]byte, sent SendFunc) *Conn {
	t.Helper()
	conn, _ := newConnWith(t, DirClientToServer, id, hybridConfig(64, 1<<20, 1<<20), sent, false, true)
	return conn
}

func TestStreamInputFrames(t *testing.T) {
	id := testID(0x40)
	msgs := encodeFrames(t,
		dataFrame(id, DirServerToClient, 0, []byte("hello")),
		&Frame{ACK: true, Dir: DirServerToClient, ConnID: id, Off: 5},
		&Frame{PING: true, Dir: DirServerToClient, ConnID: id},
		dataFrame(id, DirServerToClient, 5, []byte("world")),
	)
	accept := make(chan string, 1)
	srv := newStreamServer(t, func(w http.ResponseWriter, r *http.Request, release <-chan struct{}) {
		accept <- r.Header.Get("Accept")
		writeStream(w, msgs...)
		<-release
	})
	sent := newSentLog()
	conn := hybridClientConn(t, id, sent.send)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go openStream(t, ctx, srv, conn, nil).run(ctx)

	select {
	case got := <-accept:
		if got != "text/event-stream" {
			t.Fatalf("Accept header %q, want text/event-stream", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no GET arrived")
	}
	if got := readN(t, conn, 10, 2*time.Second); string(got) != "helloworld" {
		t.Fatalf("read %q, want helloworld", got)
	}
	sent.waitForSends(t, 1, "PONG")
	if st := conn.Stats(); st.FramesIn != 4 || st.AcksIn != 1 {
		t.Fatalf("Stats after four frames: FramesIn %d, AcksIn %d, want 4 and 1", st.FramesIn, st.AcksIn)
	}
	pongs := sent.filter(func(f *Frame) bool { return f.PONG })
	if len(pongs) != 1 || pongs[0].ConnID != id {
		t.Fatalf("PONGs sent: %d, want one for conn %x", len(pongs), id)
	}
}

func TestStreamInputSynSignal(t *testing.T) {
	id := testID(0x41)
	synAck := &Frame{SYN: true, Dir: DirServerToClient, ConnID: id}
	msgs := encodeFrames(t, synAck, synAck, &Frame{PING: true, Dir: DirServerToClient, ConnID: id})
	srv := newStreamServer(t, func(w http.ResponseWriter, _ *http.Request, release <-chan struct{}) {
		writeStream(w, msgs...)
		<-release
	})
	sent := newSentLog()
	conn := hybridClientConn(t, id, sent.send)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	syn := make(chan struct{}, 1)
	go openStream(t, ctx, srv, conn, syn).run(ctx)

	select {
	case <-syn:
	case <-time.After(2 * time.Second):
		t.Fatal("no SYN signal")
	}
	// The PONG answers the PING behind the second SYN-ACK: both were read.
	sent.waitForSends(t, 1, "PONG")
	select {
	case <-syn:
		t.Fatal("SYN signalled twice")
	default:
	}
	if st := conn.Stats(); st.FramesIn != 3 {
		t.Fatalf("FramesIn %d, want 3", st.FramesIn)
	}
}

func TestStreamInputCutTeardown(t *testing.T) {
	id := testID(0x42)
	msgs := encodeFrames(t,
		dataFrame(id, DirServerToClient, 0, []byte("first")),
		dataFrame(id, DirServerToClient, 5, []byte("second")),
	)
	// The handler returns after two frames: the body ends without a FIN.
	srv := newStreamServer(t, func(w http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
		writeStream(w, msgs...)
	})
	sent := newSentLog()
	conn := hybridClientConn(t, id, sent.send)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := openStream(t, ctx, srv, conn, nil)
	go s.run(ctx)

	// The teardown needs no clock: the reader returns as soon as the body
	// ends, well inside a second.
	waitDone(t, s, time.Second)
	if !conn.isTorn() {
		t.Fatal("conn not torn down after the cut")
	}
	if st := conn.Stats(); st.FramesIn != 2 {
		t.Fatalf("FramesIn %d, want the two frames before the cut", st.FramesIn)
	}
	readReset(t, conn, 2*time.Second)
	if !errors.Is(s.err, io.EOF) || !strings.Contains(s.err.Error(), "before the FIN") {
		t.Fatalf("cause %v, want the EOF before the FIN", s.err)
	}
}

func TestStreamInputStallTeardown(t *testing.T) {
	id := testID(0x43)
	msgs := encodeFrames(t, dataFrame(id, DirServerToClient, 0, []byte("ping!")))
	// One frame, then the handler holds the stream open and falls silent.
	srv := newStreamServer(t, func(w http.ResponseWriter, _ *http.Request, release <-chan struct{}) {
		writeStream(w, msgs...)
		<-release
	})
	sent := newSentLog()
	conn := hybridClientConn(t, id, sent.send)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := openStream(t, ctx, srv, conn, nil)
	clk := newFakeClock()
	s.now = clk.Now
	s.tick = 10 * time.Millisecond
	go s.run(ctx)

	readN(t, conn, 5, 2*time.Second)
	if s.checkStall() {
		t.Fatal("stalled on a fresh clock")
	}
	keepalive := time.Duration(DefaultStreamKeepaliveSecs) * time.Second
	clk.Advance(3*keepalive + time.Second)
	waitDone(t, s, 2*time.Second)
	if !conn.isTorn() {
		t.Fatal("conn not torn down after the stall")
	}
	if s.err == nil || !strings.Contains(s.err.Error(), "stream stalled") {
		t.Fatalf("cause %v, want stream stalled", s.err)
	}
	readReset(t, conn, 2*time.Second)
}

func TestStreamInputFinClean(t *testing.T) {
	id := testID(0x44)
	msgs := encodeFrames(t,
		dataFrame(id, DirServerToClient, 0, []byte("bye")),
		finFrame(id, DirServerToClient, 3),
	)
	srv := newStreamServer(t, func(w http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
		writeStream(w, msgs...)
	})
	sent := newSentLog()
	conn := hybridClientConn(t, id, sent.send)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := openStream(t, ctx, srv, conn, nil)
	go s.run(ctx)

	if got := readUntilEOF(t, conn, 2*time.Second); string(got) != "bye" {
		t.Fatalf("read %q, want bye", got)
	}
	waitDone(t, s, 2*time.Second)
	if conn.isTorn() {
		t.Fatal("the FIN tore the conn down")
	}
	if s.err != nil {
		t.Fatalf("cause %v, want nil after the FIN", s.err)
	}
}

func TestStreamInputMalformedTeardown(t *testing.T) {
	id := testID(0x45)
	full, err := EncodeBinary(dataFrame(id, DirServerToClient, 0, []byte("cut short")))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		wire []byte
		want error
	}{
		// The length prefix promises 41 bytes, the body ends after 16 of them.
		{"truncated frame", full[:20], io.ErrUnexpectedEOF},
		// A length past HeaderLen+MaxPayload is rejected before it is read.
		{"oversized length", []byte{0xff, 0xff, 0xff, 0xff}, ErrInvalidFrame},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newStreamServer(t, func(w http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
				_, _ = w.Write(tc.wire)
			})
			sent := newSentLog()
			conn := hybridClientConn(t, id, sent.send)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			s := openStream(t, ctx, srv, conn, nil)
			go s.run(ctx)

			waitDone(t, s, 2*time.Second)
			if !conn.isTorn() {
				t.Fatal("conn not torn down after the malformed frame")
			}
			if !errors.Is(s.err, tc.want) {
				t.Fatalf("cause %v, want %v", s.err, tc.want)
			}
			readReset(t, conn, 2*time.Second)
		})
	}
}

func TestStreamInputContextCancel(t *testing.T) {
	id := testID(0x46)
	msgs := encodeFrames(t, dataFrame(id, DirServerToClient, 0, []byte("held!")))
	srv := newStreamServer(t, func(w http.ResponseWriter, _ *http.Request, release <-chan struct{}) {
		writeStream(w, msgs...)
		<-release
	})
	sent := newSentLog()
	conn := hybridClientConn(t, id, sent.send)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := openStream(t, ctx, srv, conn, nil)
	go s.run(ctx)

	readN(t, conn, 5, 2*time.Second)
	cancel()
	waitDone(t, s, 2*time.Second)
	if !conn.isTorn() {
		t.Fatal("conn not torn down after the context ended")
	}
	if !errors.Is(s.err, context.Canceled) {
		t.Fatalf("cause %v, want context.Canceled", s.err)
	}
	readReset(t, conn, 2*time.Second)
}

func TestOpenDownloadNon200(t *testing.T) {
	closed := make(chan struct{})
	var once sync.Once
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "not here")
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateClosed {
			once.Do(func() { close(closed) })
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	resp, err := openDownloadFn(context.Background(), serverDest(t, srv), &internet.MemoryStreamConfig{}, srv.URL+"/ymq/")
	if err == nil {
		resp.Body.Close()
		t.Fatal("a 404 opened the stream")
	}
	if resp != nil {
		t.Fatal("a response returned with the error")
	}
	if !strings.Contains(err.Error(), "404") {
		t.Fatalf("error %v, want it to name the status 404", err)
	}
	// The body was closed: the connection, not kept alive, is gone.
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the connection stayed open: the body was not closed")
	}
}

func TestOpenDownloadLoopbackOnly(t *testing.T) {
	plain := &internet.MemoryStreamConfig{}
	for _, host := range []string{"203.0.113.9", "localhost"} {
		dest := xnet.TCPDestination(xnet.ParseAddress(host), 80)
		_, err := openDownloadFn(context.Background(), dest, plain, "http://"+host+"/")
		if err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Fatalf("plain http to %s: %v, want refused to loopback", host, err)
		}
	}
	// The scheme must follow the security, loopback or not.
	loopback := xnet.TCPDestination(xnet.ParseAddress("127.0.0.1"), 9)
	_, err := openDownloadFn(context.Background(), loopback, plain, "https://127.0.0.1:9/")
	if err == nil || !strings.Contains(err.Error(), "must use scheme http") {
		t.Fatalf("https without TLS: %v, want the scheme refused", err)
	}
	_, err = openDownloadFn(context.Background(), loopback, &internet.MemoryStreamConfig{SecurityType: "tls", SecuritySettings: &xtls.Config{}}, "http://127.0.0.1:9/")
	if err == nil || !strings.Contains(err.Error(), "must use scheme https") {
		t.Fatalf("http with TLS: %v, want the scheme refused", err)
	}
}

func TestOpenDownloadTLS(t *testing.T) {
	seen := make(chan *http.Request, 1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)
	sum := sha256.Sum256(srv.Certificate().Raw)
	ss := &internet.MemoryStreamConfig{
		SecurityType:     "tls",
		SecuritySettings: &xtls.Config{PinnedPeerCertSha256: [][]byte{sum[:]}},
	}
	resp, err := openDownloadFn(context.Background(), serverDest(t, srv), ss, srv.URL+"/ymq/")
	if err != nil {
		t.Fatalf("openDownload over TLS: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(body) != "ok" {
		t.Fatalf("body %q, %v, want ok", body, err)
	}
	select {
	case r := <-seen:
		if r.TLS == nil {
			t.Fatal("the server saw plain http")
		}
		if got := r.Header.Get("Accept"); got != "text/event-stream" {
			t.Fatalf("Accept header %q, want text/event-stream", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the server saw no request")
	}
}

func TestOpenDownloadHeaderTimeout(t *testing.T) {
	// The handler holds the stream without answering: the headers never come.
	srv := newStreamServer(t, func(_ http.ResponseWriter, _ *http.Request, release <-chan struct{}) {
		<-release
	})
	old := responseHeaderTimeout
	responseHeaderTimeout = 100 * time.Millisecond
	t.Cleanup(func() { responseHeaderTimeout = old })

	start := time.Now()
	_, err := openDownloadFn(context.Background(), serverDest(t, srv), &internet.MemoryStreamConfig{}, srv.URL+"/ymq/")
	if err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("error %v, want a header timeout", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("the header timeout took %v", took)
	}
}
