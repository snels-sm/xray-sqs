// httphub.go is the hybrid server's CDN-facing download stream: the HTTP
// listener the clients GET their server-to-client frames from, behind a CDN
// or a reverse proxy. A GET names its conn by a bind token in the path,
// verified against the HMAC keys of the listener's up queues before the
// request goes anywhere near a conn: a stranger who can reach the listener
// binds nothing and learns nothing but a 404. A verified GET is answered
// 200 with the anti-buffering headers at once — before any frame — and bound
// to the conn's downlink: the frames held before bind go out first, then
// every frame as it is written, until the client goes away or the downlink
// closes. A GET that arrives before its SYN is held, and when the SYN comes
// the listener hands the waiting handler its conn, which binds the stream
// itself; without a SYN for bindTimeout the GET is released. Nothing binds
// twice, and every handler exit ends the stream it owned: the client going
// away is the conn's death, not a linger.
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
	// for the listener to hand it the conn when the SYN comes: keyIdx and
	// token are the GET's. It returns the hold, whose bound channel receives
	// the conn's entry at the SYN, or says why nothing was held: holdClosed
	// or holdCap, or holdConnLive with the entry itself, when the SYN landed
	// between the handler's lookup and this hold — the handler admits the
	// GET against it like against a conn it found. The token becomes the
	// conn's, so no other GET can take it.
	holdGet(id [16]byte, keyIdx int, token BindToken) (hs *heldStream, live *connEntry, refused holdRefusal)
	// unhold releases the hold of id when it is still this GET's, by token:
	// the handler returns before any bind — the client went away, or the
	// hold timed out — so the slot is free for the next GET. A hold the SYN
	// consumed is nobody's to release.
	unhold(id [16]byte, token BindToken)
}

// holdRefusal is why holdGet held nothing; holdOK is when it held.
type holdRefusal int

const (
	holdOK holdRefusal = iota
	// holdClosed: the listener is closed and holds nothing.
	holdClosed
	// holdCap: heldGETCap GETs are held already.
	holdCap
	// holdConnLive: the SYN landed between the handler's lookup and the
	// hold; the conn's entry comes back for the GET to be admitted against.
	holdConnLive
)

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
// listener's hold, which hands the waiting handler its conn — the handler
// holds the conn from then on, however the registry changes, and ends its
// downlink when it returns. The hold has room for heldGETCap GETs and
// nothing on a closed listener; the rest are 503.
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
	if e != nil && !h.admitKnown(w, id, idx, e, token) {
		return
	}
	// The hold is bounded from the GET's arrival, before the listener is
	// asked to hold it.
	hold, since := bindTimeout, h.now()
	var hs *heldStream
	if e == nil {
		var live *connEntry
		var refused holdRefusal
		hs, live, refused = h.src.holdGet(id, idx, token)
		switch refused {
		case holdConnLive:
			// The SYN landed between the lookup and the hold: the conn is up,
			// and the GET is admitted against it like one that found it.
			if e = live; !h.admitKnown(w, id, idx, e, token) {
				return
			}
		case holdOK:
		default:
			h.refuseHold(w, id, refused)
			return
		}
	}
	// The head goes out before any frame — a CDN must see the stream's
	// headers first — and the downlink binds only after it, so no frame
	// goes out ahead of them.
	wrap := newWriterWrapper(w)
	writeStreamHead(w)
	wrap.release()
	h.serveStream(r, id, e, hs, wrap, hold, since)
}

// admitKnown checks a verified GET against the live entry of its conn and
// refuses it, with one warning naming its class and never the token, when
// the GET's key is that of another queue than the conn's (404), when the
// conn's GET named another token (404), or when the conn's stream is bound
// already (403). The same classes decide a GET the hold handed back.
func (h *httpHub) admitKnown(w http.ResponseWriter, id [16]byte, idx int, e *connEntry, token BindToken) bool {
	if e.keyIdx != idx {
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET for conn ", connIDTag(id),
			": its token is signed by the key of queue ", idx, ", the conn is on queue ", e.keyIdx)
		w.WriteHeader(http.StatusNotFound)
		return false
	}
	if !ownsToken(e, token) {
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET for conn ", connIDTag(id), " with a token that is not the conn's own")
		w.WriteHeader(http.StatusNotFound)
		return false
	}
	if e.downlink.bound() {
		errors.LogWarning(h.logCtx, protocolName, ": refused a duplicate download stream GET for conn ", connIDTag(id))
		w.WriteHeader(http.StatusForbidden)
		return false
	}
	return true
}

// refuseHold answers a GET the listener would not hold with 503 and one
// warning naming why, never the token: the listener is closed, or
// heldGETCap GETs are held already.
func (h *httpHub) refuseHold(w http.ResponseWriter, id [16]byte, refused holdRefusal) {
	switch refused {
	case holdClosed:
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET before its SYN for conn ", connIDTag(id), ": the listener is closed")
	case holdCap:
		errors.LogWarning(h.logCtx, protocolName, ": refused a download stream GET before its SYN for conn ", connIDTag(id),
			": ", heldGETCap, " GETs are held already")
	}
	w.WriteHeader(http.StatusServiceUnavailable)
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
// ends the downlink when the handler returns, so that no frame is ever
// written to the ResponseWriter after it and no goroutine of the downlink
// outlives the conn. A GET whose conn exists binds the downlink now — a
// bind that fails closes the body with the head already sent — and a held
// GET waits for the listener to hand it the conn, for at most hold from
// the GET's arrival, and binds it the same way. Once bound, the stream
// ends when the downlink dies or the client goes away, and the client
// going away kills the downlink — and with it the conn, which can deliver
// nothing more — instead of leaving it to its next failed send.
func (h *httpHub) serveStream(r *http.Request, id [16]byte, e *connEntry, hs *heldStream, wrap *writerWrapper, hold time.Duration, since time.Time) {
	defer wrap.done()
	if hs != nil {
		if e = h.awaitEntry(r, id, hs, hold, since); e == nil {
			return
		}
		if r.Context().Err() != nil {
			// The client went away as its conn came up: nothing can reach it
			// any more, so the conn's stream ends now rather than at the
			// conn's next write.
			e.downlink.die(ErrClientGone)
			return
		}
	}
	if err := e.downlink.bind(wrap); err != nil {
		if goerrors.Is(err, ErrAlreadyBound) {
			// Another GET bound the stream between the check and the bind.
			errors.LogWarning(h.logCtx, protocolName, ": refused a duplicate download stream GET for conn ", connIDTag(id))
		} else {
			errors.LogWarningInner(h.logCtx, err, protocolName, ": conn ", connIDTag(id), ": the download stream did not bind")
		}
		return
	}
	errors.LogInfo(h.logCtx, protocolName, ": conn ", connIDTag(id), " bound on queue ", e.keyIdx)
	select {
	case <-r.Context().Done():
		// The client's stream ended: the conn can deliver nothing more, so
		// it tears down now through the downlink's death instead of living
		// to its next failed send or its idle timeout.
		e.downlink.die(ErrClientGone)
	case <-e.downlink.closed():
		e.downlink.close()
	}
}

// awaitEntry waits for the SYN of a held GET's conn: the listener hands the
// conn's entry over on hs.bound, or ends the hold without a bind by closing
// it — a SYN of another queue consumed the hold, a later GET of the same
// conn took it, the listener closed. The hold lasts bindTimeout from the
// GET's arrival on the hub's clock, checked at half the hold's interval
// like the downlink's own timers. It returns nil when nothing is left to
// serve — the hold ended, or timed out with no SYN, or the client went
// away before one — and the entry otherwise, also when the client went
// away or the hold expired in the instant a SYN consumed it, so the
// caller ends that conn's stream. The slot is released on every exit but
// a handoff.
func (h *httpHub) awaitEntry(r *http.Request, id [16]byte, hs *heldStream, hold time.Duration, since time.Time) *connEntry {
	t := time.NewTicker(max(hold/2, minTimerTick))
	defer t.Stop()
	for {
		select {
		case e, ok := <-hs.bound:
			if !ok {
				return nil
			}
			return e
		case <-r.Context().Done():
			h.src.unhold(id, hs.token)
			return handoff(hs)
		case <-t.C:
			if h.now().Sub(since) < hold {
				continue
			}
			h.src.unhold(id, hs.token)
			if e := handoff(hs); e != nil {
				// The SYN made it before the hold ran out, after all.
				return e
			}
			errors.LogWarning(h.logCtx, protocolName, ": released a download stream GET held for ", hold, " without a SYN for conn ", connIDTag(id))
			return nil
		}
	}
}

// handoff drains the entry a SYN handed a hold it consumed in the same
// instant the handler released it; nil when the hold was still the
// handler's own, since unhold then closed the channel.
func handoff(hs *heldStream) *connEntry {
	select {
	case e := <-hs.bound:
		return e
	default:
		return nil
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
