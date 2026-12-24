// httpstream.go holds the download stream of the hybrid client: one long
// GET over HTTP(S) whose body carries the server's frames, length-prefixed
// by EncodeBinary. openDownload places the GET through Xray's dialer and
// TLS stack; streamInput reads the body on its own goroutine, hands every
// frame to the conn's enqueueFrame, reports the SYN-ACK to the dialer and
// tears the conn down the moment the stream is cut or stalls. A stream
// without a reader is a dead connection: the mux above dials a fresh one,
// as it does for XHTTP; nothing here retries or re-GETs.
package ymq

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	xerrors "github.com/xtls/xray-core/common/errors"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
)

// openDownloadFn is openDownload behind a seam: the dialer tests point it
// at an in-memory body.
var openDownloadFn = openDownload

// responseHeaderTimeout bounds the wait for the server's response headers
// on the download stream: a CDN that accepts the GET but never answers must
// not hold the dial forever. A var so tests run it in milliseconds.
var responseHeaderTimeout = 30 * time.Second

// stallAfter is how long a live download stream may stay silent before the
// watchdog tears the conn down, given the server's keepalive interval. The
// server PINGs every keepalive when idle, so three intervals without one
// frame mean the leg is half-open: no read error, no data. A var so tests
// shrink it.
var stallAfter = func(keepalive time.Duration) time.Duration { return 3 * keepalive }

// openDownload places the download GET of a hybrid client and returns the
// 200 response whose body carries the server's frames; the caller closes
// the body. The request is a GET of url with Accept text/event-stream, so
// CDNs do not buffer it. The scheme follows the stream settings: https
// through Xray's dialer and TLS stack (uTLS fingerprint, NextProtos and
// the rest from the tls.Config of ss, like the XHTTP dialer), plain http
// only to a loopback destination — plaintext frames never leave the
// machine. Any other status is an error naming it, with the body closed.
func openDownload(ctx context.Context, dest xnet.Destination, ss *internet.MemoryStreamConfig, url string) (*http.Response, error) {
	tlsConfig := xtls.ConfigFromStreamSettings(ss)
	if tlsConfig == nil && !isLoopback(dest) {
		return nil, xerrors.New("ymq: a plain http download stream is allowed to loopback only, got ", dest.Address.String())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, xerrors.New("ymq: failed to build the download request").Base(err)
	}
	// The scheme must match the security: an https URL without TLS would
	// skip the stream's TLS config, an http URL with TLS its dialer.
	wantScheme := "http"
	if tlsConfig != nil {
		wantScheme = "https"
	}
	if req.URL.Scheme != wantScheme {
		return nil, xerrors.New("ymq: download URL ", url, " must use scheme ", wantScheme)
	}
	req.Header.Set("Accept", "text/event-stream")

	tr := downloadTransport(dest, ss, tlsConfig)
	resp, err := tr.RoundTrip(req)
	if err != nil {
		tr.CloseIdleConnections()
		return nil, xerrors.New("ymq: download GET to ", url, " failed").Base(err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		tr.CloseIdleConnections()
		return nil, xerrors.New("ymq: download GET to ", url, " returned status ", resp.Status)
	}
	return resp, nil
}

// downloadTransport builds the http.Transport of one download GET. Every
// connection goes through internet.DialSystem for dest — sockopt, dialer
// proxy and the rest apply — whatever host the URL names, and with TLS the
// handshake is uTLS with the fingerprint of the config, as in the XHTTP
// dialer. Keep-alives are off: one transport serves one long-lived GET, and
// an idle pool would only outlive the stream.
func downloadTransport(dest xnet.Destination, ss *internet.MemoryStreamConfig, tlsConfig *xtls.Config) *http.Transport {
	tr := &http.Transport{
		ForceAttemptHTTP2:     true,
		ResponseHeaderTimeout: responseHeaderTimeout,
		DisableCompression:    true,
		DisableKeepAlives:     true,
	}
	if tlsConfig == nil {
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return internet.DialSystem(ctx, dest, ss.SocketSettings)
		}
		return tr
	}
	gotlsConfig := tlsConfig.GetTLSConfig(xtls.WithDestination(dest))
	fingerprint := xtls.GetFingerprint(tlsConfig.Fingerprint)
	tr.DialTLSContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := internet.DialSystem(ctx, dest, ss.SocketSettings)
		if err != nil {
			return nil, err
		}
		if fingerprint == nil {
			return xtls.Client(conn, gotlsConfig), nil
		}
		uconn := xtls.UClient(conn, gotlsConfig, fingerprint).(*xtls.UConn)
		if err := uconn.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, err
		}
		return uconn, nil
	}
	return tr
}

// isLoopback reports whether dest is an IP loopback address (127.0.0.0/8,
// ::1): the only destination a plain http download stream may be opened to.
func isLoopback(dest xnet.Destination) bool {
	return dest.Address != nil && dest.Address.Family().IsIP() && dest.Address.IP().IsLoopback()
}

// streamInput is the download stream reader of one hybrid client conn. run
// reads the response body on its own goroutine and hands every frame to the
// conn through enqueueFrame, the way the poller sink feeds a pair-mode conn.
// A frame with the SYN bit is the server's SYN-ACK, reported on syn once;
// syn is the dialer's handshake channel, nil when nobody waits for it.
type streamInput struct {
	body      io.ReadCloser
	conn      *Conn
	syn       chan<- struct{}
	keepalive time.Duration
	// now is the watchdog's clock; tests replace it with a fake clock.
	now func() time.Time
	// tick is how often the watchdog looks at its clock, keepalive-scaled.
	tick time.Duration

	// mu makes the end of the stream one event: run's exit and the
	// watchdog's teardown both go through it, so exactly one of them ends
	// the conn and the watchdog never fires on a finished stream.
	mu        sync.Mutex
	live      bool
	lastFrame time.Time

	// done closes when run has returned and the body is closed; err is the
	// cause that ended the stream — nil after the server's FIN — set before
	// done closes.
	done chan struct{}
	err  error

	// synSent is run's own: the SYN-ACK is reported once.
	synSent   bool
	closeOnce sync.Once
}

// newStreamInput builds the reader of one download stream for conn. The
// watchdog tolerates stallAfter(keepalive) without a frame. The caller
// starts run on its own goroutine.
func newStreamInput(body io.ReadCloser, conn *Conn, syn chan<- struct{}, keepalive time.Duration) *streamInput {
	return &streamInput{
		body:      body,
		conn:      conn,
		syn:       syn,
		keepalive: keepalive,
		now:       time.Now,
		tick:      min(time.Second, max(minTimerTick, stallAfter(keepalive)/8)),
		live:      true,
		done:      make(chan struct{}),
	}
}

// run reads the body until it ends, frame by frame. The end of the body is
// the end of the stream: after the server's FIN it is a clean close, and
// anything else — an EOF, a frame cut short, a malformed frame, a read
// error, the context going away — tears the conn down at once, because a
// conn without its stream is dead and only the mux can replace it. The
// watchdog meanwhile tears the conn down when the live stream stays silent
// for stallAfter(keepalive). run returns with the body closed and done
// closed; err holds the cause, nil after a clean FIN. Cancelling ctx ends
// the read and with it the stream.
func (s *streamInput) run(ctx context.Context) {
	// The silence clock starts before the watchdog can look at it.
	s.mu.Lock()
	s.lastFrame = s.now()
	s.mu.Unlock()
	go s.watchdog(ctx)
	defer close(s.done)
	defer s.closeBody()

	fin := false
	for {
		f, err := DecodeBinary(s.body)
		if err != nil {
			s.exit(ctx, err, fin)
			return
		}
		s.frameSeen()
		if f.SYN && s.syn != nil && !s.synSent {
			s.synSent = true
			select {
			case s.syn <- struct{}{}:
			default:
			}
		}
		// ACKs keep coming after the FIN: they cover the client's own
		// tail, so the loop reads on until the body really ends.
		s.conn.enqueueFrame(f)
		if f.FIN {
			fin = true
		}
	}
}

// exit ends the stream on a read error, after the server's FIN or not: the
// cause names what happened and unwraps to the read error.
func (s *streamInput) exit(ctx context.Context, err error, fin bool) {
	switch {
	case fin && errors.Is(err, io.EOF):
		s.finish(nil)
		xerrors.LogInfo(ctx, "ymq: download stream of conn ", s.conn.tag(), " ended after the FIN")
	case ctx.Err() != nil:
		s.end(xerrors.New("ymq: download stream closed with the context").Base(ctx.Err()))
	case errors.Is(err, io.EOF):
		s.end(xerrors.New("ymq: download stream ended before the FIN").Base(io.EOF))
	case errors.Is(err, io.ErrUnexpectedEOF):
		s.end(xerrors.New("ymq: download stream was cut inside a frame").Base(err))
	case errors.Is(err, ErrInvalidFrame):
		s.end(xerrors.New("ymq: download stream carried a malformed frame").Base(err))
	default:
		s.end(xerrors.New("ymq: download stream read failed").Base(err))
	}
}

// end records cause as what ended the stream and tears the conn down,
// unless the stream already ended — the watchdog got there first.
func (s *streamInput) end(cause error) {
	s.mu.Lock()
	if !s.live {
		s.mu.Unlock()
		return
	}
	s.live = false
	s.err = cause
	s.mu.Unlock()
	s.conn.teardown(cause)
}

// finish ends the stream cleanly: the cause is recorded (nil after a FIN)
// and the conn stays up.
func (s *streamInput) finish(cause error) {
	s.mu.Lock()
	if s.live {
		s.live = false
		s.err = cause
	}
	s.mu.Unlock()
}

// frameSeen restarts the watchdog's silence clock.
func (s *streamInput) frameSeen() {
	s.mu.Lock()
	s.lastFrame = s.now()
	s.mu.Unlock()
}

// watchdog ticks at tick while the stream is live and tears the conn down
// when no frame arrived for stallAfter(keepalive). It stops when the stream
// ends or the context does.
func (s *streamInput) watchdog(ctx context.Context) {
	t := time.NewTicker(s.tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			return
		case <-t.C:
			if s.checkStall() {
				return
			}
		}
	}
}

// checkStall tears the conn down when the live stream has been silent for
// stallAfter(keepalive) and reports whether it did. The decision is taken
// under mu together with the end of the stream, so exactly one of the two
// ends the conn; the teardown runs after the unlock, and the body close
// unblocks run's read.
func (s *streamInput) checkStall() bool {
	s.mu.Lock()
	silent := s.now().Sub(s.lastFrame)
	stalled := s.live && silent >= stallAfter(s.keepalive)
	var cause error
	if stalled {
		s.live = false
		cause = xerrors.New("ymq: download stream stalled: no frame for ", silent.Round(time.Second))
		s.err = cause
	}
	s.mu.Unlock()
	if !stalled {
		return false
	}
	s.conn.teardown(cause)
	s.closeBody()
	return true
}

// closeBody closes the body once: from run's exit, or from the watchdog,
// whose teardown must also unblock run's read.
func (s *streamInput) closeBody() {
	s.closeOnce.Do(func() {
		_ = s.body.Close()
	})
}
