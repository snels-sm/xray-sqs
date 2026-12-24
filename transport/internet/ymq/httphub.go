// httphub.go is the hybrid server's CDN-facing download stream: the HTTP
// listener the clients GET their server-to-client frames from, behind a CDN
// or a reverse proxy. A GET names its conn by a bind token in the path,
// verified against the HMAC keys of the listener's up queues before the
// request goes anywhere near a conn: a stranger who can reach the listener
// binds nothing and learns nothing but a 404. A verified GET is answered
// 200 with the anti-buffering headers at once — before any frame — and bound
// to the conn's downlink: the frames held before bind go out first, then
// every frame as it is written, until the client goes away or the downlink
// closes. A GET that arrives before its SYN is held for the hub to bind when
// the SYN comes, for at most bindTimeout. Nothing binds twice.
package ymq

import (
	"context"
	"crypto/hmac"
	gotls "crypto/tls"
	goerrors "errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
)

// heldGETCap bounds the GETs one listener holds for conns whose SYN has not
// arrived yet. Only a key holder gets a GET held, but each one keeps a
// response open for up to bindTimeout; past the cap the handler answers 503
// and holds nothing.
const heldGETCap = 64

// OpenHTTP starts the download stream listener; openHTTP, unless a test or
// a scenario swaps it for a loopback httptest server.
var OpenHTTP = openHTTP

// httpCloser closes the hub's http.Server: the listener and every live
// connection at once, so every handler returns and every downlink bound to
// its stream closes.
type httpCloser struct {
	server *http.Server
}

func (c *httpCloser) Close() error {
	return c.server.Close()
}

// openHTTP listens for the download streams of src on address:port and
// serves them: a unix socket when port is 0, TCP otherwise, through the
// final mask when the stream settings have one; a TLS config in the
// settings wraps the listener. The server speaks HTTP/1.1 and h2c on the
// same port, like XHTTP. Without TLS on a host others can reach, the bind
// tokens travel in clear; that is warned about once. The closer stops the
// server.
func openHTTP(ctx context.Context, address xnet.Address, port xnet.Port, ss *internet.MemoryStreamConfig, src bindSource) (io.Closer, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := streamConfig(ss)
	if err != nil {
		return nil, err
	}
	var addr net.Addr
	if port == 0 { // unix
		addr = &net.UnixAddr{Name: address.Domain(), Net: "unix"}
	} else { // tcp
		addr = &net.TCPAddr{IP: address.IP(), Port: int(port)}
	}
	var ln net.Listener
	if ss.FinalMask != nil {
		ln, err = ss.FinalMask.Listen(ctx, addr)
	} else {
		ln, err = internet.ListenSystem(ctx, addr, ss.SocketSettings)
	}
	if err != nil {
		return nil, errors.New("failed to listen ", addr.Network(), " for ", protocolName, " on ", address, ":", port).Base(err)
	}
	var tlsConfig *gotls.Config
	if config := xtls.ConfigFromStreamSettings(ss); config != nil {
		if tlsConfig = config.GetTLSConfig(); tlsConfig != nil {
			ln = gotls.NewListener(ln, tlsConfig)
		}
	}
	if plainListen(address, port, tlsConfig) {
		errors.LogWarning(ctx, protocolName, ": the download stream listener on ", address, ":", port,
			" has no TLS, so bind tokens travel in clear; serve it behind a TLS reverse proxy or give it a TLS config")
	}
	// The server handles both plaintext HTTP/1.1 and h2c.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{
		Handler:           newHTTPHub(src, cfg, ctx),
		ReadHeaderTimeout: 4 * time.Second,
		Protocols:         protocols,
	}
	go func() {
		if err := server.Serve(ln); err != nil && !goerrors.Is(err, http.ErrServerClosed) {
			errors.LogErrorInner(ctx, err, "failed to serve HTTP for ", protocolName)
		}
	}()
	return &httpCloser{server: server}, nil
}

// plainListen reports whether the listener would be reachable from other
// hosts without TLS: a TCP listener on a non-loopback IP, or on a domain,
// with no TLS config. A unix socket stays on its host.
func plainListen(address xnet.Address, port xnet.Port, tlsConfig *gotls.Config) bool {
	if port == 0 || tlsConfig != nil {
		return false
	}
	if !address.Family().IsIP() {
		return true
	}
	return !address.IP().IsLoopback()
}

// bindSource is what the HTTP hub needs from the listener: the HMAC keys of
// its up queues, the registry of its conns, and the hold for a GET that came
// before its SYN. The listener (hub.go) implements it; the handler here is
// the only caller.
type bindSource interface {
	// keys returns the HMAC keys of the up queues in their configured
	// order: the index of a key is the index of its queue.
	keys() [][]byte
	// entry returns the live registry entry of the conn id, or nil while
	// the conn is unknown: its SYN has not been processed, or it is done.
	// An entry's token is the token of the conn's GET when the listener
	// knows it — the one holdGet registered for a GET that came first — and
	// the zero value otherwise: a SYN that came before any GET takes the
	// first verified GET of its queue and binds nothing after it.
	entry(id [16]byte) *connEntry
	// holdGet registers a verified GET that arrived before the SYN of id,
	// for the listener to bind to the conn's downlink when the SYN comes:
	// keyIdx and token are the GET's, w its stream. It returns false when
	// heldGETCap GETs are held already and nothing was held. The held
	// writer is the handler's and goes inert when the handler returns — the
	// bindTimeout passed, or the client went away — so a late bind of it
	// fails on its first write and that conn is torn down.
	holdGet(id [16]byte, keyIdx int, token BindToken, w streamWriter) bool
}

// httpHub is the Handler of one listener's download streams.
type httpHub struct {
	src    bindSource
	prefix string // every stream's path starts with it: the configured path, ending with a slash
	logCtx context.Context
	// now is the held GET's clock, read by the handler goroutines; tests
	// replace it before the first request.
	now func() time.Time
}

// newHTTPHub builds the hub of src, its streams under the config's path
// (GetPathOrDefault, the way the dialer builds it: without its trailing
// slashes, then one), logging to ctx.
func newHTTPHub(src bindSource, cfg *Config, ctx context.Context) *httpHub {
	if ctx == nil {
		ctx = context.Background()
	}
	return &httpHub{
		src:    src,
		prefix: strings.TrimRight(cfg.GetPathOrDefault(), "/") + "/",
		logCtx: ctx,
		now:    time.Now,
	}
}

// ServeHTTP is a download stream's GET. Any other method is a 405. The
// URL must be the prefix and a bind token, nothing more; the host is not
// looked at. The token is verified before anything is bound, and every
// refusal is a 404 with one warning naming its class and never the token:
// a malformed token, one no up queue key signed, one signed by the key of
// a queue other than the conn's, one that is not the conn's own. A verified
// GET for a conn whose stream is bound already is a 403. Otherwise the
// response is 200 with the stream headers at once, and the conn's downlink
// binds to it: now, when the conn exists; when its SYN comes, through the
// listener's hold, which has room for heldGETCap GETs — the rest are 503.
func (h *httpHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if !strings.HasPrefix(r.URL.Path, h.prefix) || r.URL.RawQuery != "" {
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET outside the configured path")
		w.WriteHeader(http.StatusNotFound)
		return
	}
	token, err := ParseBindToken(r.URL.Path[len(h.prefix):])
	if err != nil {
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET with a malformed bind token")
		w.WriteHeader(http.StatusNotFound)
		return
	}
	idx, ok := token.Verify(h.src.keys())
	if !ok {
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET with a bind token no up queue key signed")
		w.WriteHeader(http.StatusNotFound)
		return
	}
	id := token.ConnID
	e := h.src.entry(id)
	if e != nil {
		if e.keyIdx != idx {
			errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET for conn ", connIDTag(id),
				": its token is signed by the key of queue ", idx, ", the conn is on queue ", e.keyIdx)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !ownsToken(e, token) {
			errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET for conn ", connIDTag(id), " with a token that is not the conn's own")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if e.downlink.bound() {
			errors.LogWarning(h.logCtx, protocolName, ": refused a duplicate download stream GET for conn ", connIDTag(id))
			w.WriteHeader(http.StatusForbidden)
			return
		}
	}
	// The hold is bounded from the GET's arrival, before the listener is
	// asked to hold it.
	hold, since := bindTimeout, h.now()
	wrap := newWriterWrapper(w)
	if e == nil && !h.src.holdGet(id, idx, token, wrap) {
		wrap.done()
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET before its SYN for conn ", connIDTag(id),
			": ", heldGETCap, " GETs are held already")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	// The head goes out before any frame: a CDN must see the stream's
	// headers first, and a held GET bound by the listener in the meantime
	// waits for it on the writer's gate.
	writeStreamHead(w)
	wrap.release()
	h.serveStream(r, id, e, wrap, hold, since)
}

// ownsToken reports whether a verified GET's token is the conn's own: an
// entry that recorded a token insists on its tag, in constant time; the
// zero token of an entry no GET named yet matches any verified token of
// the entry's queue.
func ownsToken(e *connEntry, token BindToken) bool {
	return e.token == (BindToken{}) || hmac.Equal(e.token.Tag[:], token.Tag[:])
}

// writeStreamHead answers a verified GET with the response head at once:
// the nginx and Apache magic header against buffering, the no-cache header
// that keeps middleboxes from teeing the stream into a cache, the SSE
// content type that makes HTTP middle boxes treat the body as a stream,
// flushed so it leaves before the first frame.
func writeStreamHead(w http.ResponseWriter) {
	h := w.Header()
	h.Set("X-Accel-Buffering", "no")
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
}

// serveStream keeps the response open for as long as the stream lives and
// closes the downlink when the handler returns, so that no frame is ever
// written to the ResponseWriter after it. A GET whose conn exists binds the
// downlink now — a bind that fails closes the body with the head already
// sent — and a held GET waits for the listener to bring its entry up and
// bind the registered writer, for at most hold from the GET's arrival.
func (h *httpHub) serveStream(r *http.Request, id [16]byte, e *connEntry, wrap *writerWrapper, hold time.Duration, since time.Time) {
	defer wrap.done()
	if e == nil {
		if e = h.awaitEntry(r, id, hold, since); e == nil {
			return
		}
	} else if err := e.downlink.bind(wrap); err != nil {
		if goerrors.Is(err, ErrAlreadyBound) {
			// Another GET bound the stream between the check and the bind.
			errors.LogWarning(h.logCtx, protocolName, ": refused a duplicate download stream GET for conn ", connIDTag(id))
		} else {
			errors.LogWarningInner(h.logCtx, err, protocolName, ": conn ", connIDTag(id), ": the download stream did not bind")
		}
		return
	} else {
		errors.LogInfo(h.logCtx, protocolName, ": conn ", connIDTag(id), " bound on queue ", e.keyIdx)
	}
	select {
	case <-r.Context().Done():
	case <-e.downlink.closed():
	}
	e.downlink.close()
}

// awaitEntry waits for the SYN of a held GET's conn to bring its entry up,
// looking at half the hold's interval like the downlink's own timers, on
// the hub's clock counted from the GET's arrival. It returns nil when the
// GET has been held for hold without a SYN — the listener's 404, which the
// client sees as the end of the body — or the entry that came up, also
// when the client went away on the way, so the caller closes that conn's
// stream.
func (h *httpHub) awaitEntry(r *http.Request, id [16]byte, hold time.Duration, since time.Time) *connEntry {
	t := time.NewTicker(max(hold/2, minTimerTick))
	defer t.Stop()
	for {
		select {
		case <-r.Context().Done():
			return h.src.entry(id)
		case <-t.C:
		}
		if e := h.src.entry(id); e != nil {
			return e
		}
		if h.now().Sub(since) >= hold {
			errors.LogWarning(h.logCtx, protocolName, ": released a download stream GET held for ", hold, " without a SYN for conn ", connIDTag(id))
			return nil
		}
	}
}

// writerWrapper is the streamWriter a downlink is bound to: the handler's
// http.ResponseWriter with a mutex and a Flush after every Write, so a
// frame reaches the client as soon as it is written, whichever goroutine
// sends. Writes wait for release — the handler has flushed the response
// head — so no frame goes out ahead of the headers. After done the wrapper
// is inert: Write fails with ErrClosed and Flush does nothing, so a
// downlink still bound to it dies instead of touching the ResponseWriter
// after its handler returned.
type writerWrapper struct {
	mu     sync.Mutex
	w      http.ResponseWriter
	open   chan struct{} // closed at release or done
	opened bool
	closed bool
}

func newWriterWrapper(w http.ResponseWriter) *writerWrapper {
	return &writerWrapper{w: w, open: make(chan struct{})}
}

// release lets frames through: the response head is out.
func (ww *writerWrapper) release() {
	ww.mu.Lock()
	defer ww.mu.Unlock()
	if !ww.opened {
		ww.opened = true
		close(ww.open)
	}
}

// done makes the wrapper inert; see writerWrapper.
func (ww *writerWrapper) done() {
	ww.mu.Lock()
	defer ww.mu.Unlock()
	ww.closed = true
	if !ww.opened {
		ww.opened = true
		close(ww.open)
	}
}

func (ww *writerWrapper) Write(p []byte) (int, error) {
	<-ww.open
	ww.mu.Lock()
	defer ww.mu.Unlock()
	if ww.closed {
		return 0, ErrClosed
	}
	n, err := ww.w.Write(p)
	if err == nil {
		ww.w.(http.Flusher).Flush()
	}
	return n, err
}

func (ww *writerWrapper) Flush() {
	ww.mu.Lock()
	defer ww.mu.Unlock()
	if !ww.closed {
		ww.w.(http.Flusher).Flush()
	}
}
