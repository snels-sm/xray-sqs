package ymq

import (
	"context"
	gotls "crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
)

// httpID is a conn id of the HTTP hub tests, distinct per n.
func httpID(n byte) [16]byte {
	var id [16]byte
	for i := range id {
		id[i] = n ^ byte(i)
	}
	return id
}

// heldRequest is one GET the fake source holds for a conn.
type heldRequest struct {
	id     [16]byte
	keyIdx int
	token  BindToken
	w      streamWriter
}

// fakeBindSource is the listener's stand-in for the HTTP hub: its keys, a
// registry of entries by conn id, and the held GETs under heldGETCap. Every
// hold is reported on held, so tests wait on a channel instead of guessing.
type fakeBindSource struct {
	keyList [][]byte
	held    chan heldRequest
	lookups int // entry calls, under mu

	mu      sync.Mutex
	entries map[[16]byte]*connEntry
	heldMap map[[16]byte]heldRequest
}

func newFakeBindSource(keys ...[]byte) *fakeBindSource {
	return &fakeBindSource{
		keyList: keys,
		held:    make(chan heldRequest, heldGETCap+1),
		entries: make(map[[16]byte]*connEntry),
		heldMap: make(map[[16]byte]heldRequest),
	}
}

func (s *fakeBindSource) keys() [][]byte { return s.keyList }

func (s *fakeBindSource) entry(id [16]byte) *connEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups++
	return s.entries[id]
}

func (s *fakeBindSource) holdGet(id [16]byte, keyIdx int, token BindToken, w streamWriter) bool {
	h := heldRequest{id: id, keyIdx: keyIdx, token: token, w: w}
	s.mu.Lock()
	if len(s.heldMap) >= heldGETCap {
		s.mu.Unlock()
		return false
	}
	if _, ok := s.heldMap[id]; ok {
		s.mu.Unlock()
		return false
	}
	s.heldMap[id] = h
	s.mu.Unlock()
	s.held <- h
	return true
}

func (s *fakeBindSource) add(e *connEntry, id [16]byte) {
	s.mu.Lock()
	s.entries[id] = e
	s.mu.Unlock()
}

func (s *fakeBindSource) heldFor(id [16]byte) (heldRequest, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.heldMap[id]
	return h, ok
}

func (s *fakeBindSource) lookupCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookups
}

func (s *fakeBindSource) heldCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.heldMap)
}

func (s *fakeBindSource) waitHeld(t *testing.T) heldRequest {
	t.Helper()
	select {
	case h := <-s.held:
		return h
	case <-time.After(5 * time.Second):
		t.Fatal("no GET was held")
		return heldRequest{}
	}
}

// httpTestServer serves the real handler from an httptest server on
// loopback with a fake source and a fake clock for the held GETs.
type httpTestServer struct {
	srv *httptest.Server
	src *fakeBindSource
	clk *fakeClock
}

func newHTTPTestServer(t *testing.T, cfg *Config, keys ...[]byte) *httpTestServer {
	t.Helper()
	src := newFakeBindSource(keys...)
	h := newHTTPHub(src, cfg, context.Background())
	clk := newFakeClock()
	h.now = clk.Now
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &httpTestServer{srv: srv, src: src, clk: clk}
}

func (s *httpTestServer) url(tok BindToken) string {
	return s.srv.URL + bindPath(DefaultPath, tok)
}

func (s *httpTestServer) get(t *testing.T, url string) *http.Response {
	t.Helper()
	resp, err := s.srv.Client().Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// assertStreamHead checks the 200 and the three stream headers.
func assertStreamHead(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	for name, want := range map[string]string{
		"X-Accel-Buffering": "no",
		"Cache-Control":     "no-store",
		"Content-Type":      "text/event-stream",
	} {
		if got := resp.Header.Get(name); got != want {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
}

// newTestDownlink is a real downlink for a hub test conn, closed at cleanup.
func newTestDownlink(t *testing.T, id [16]byte, dead func(error)) *downlink {
	t.Helper()
	d := newDownlink(id, &Config{}, dead, context.Background())
	t.Cleanup(d.close)
	return d
}

// readFrame decodes one stream frame from the response body, failing the
// test after 5 s without one.
func readFrame(t *testing.T, body io.Reader) *Frame {
	t.Helper()
	type result struct {
		f   *Frame
		err error
	}
	got := make(chan result, 1)
	go func() {
		f, err := DecodeBinary(body)
		got <- result{f, err}
	}()
	select {
	case r := <-got:
		if r.err != nil {
			t.Fatalf("decoding a stream frame: %v", r.err)
		}
		return r.f
	case <-time.After(5 * time.Second):
		t.Fatal("no frame came on the stream")
		return nil
	}
}

// hubData is a server data frame with the payload at off.
func hubData(id [16]byte, off uint64, payload string) *Frame {
	return &Frame{Dir: DirServerToClient, ConnID: id, Off: off, OrigLen: uint32(len(payload)), Payload: []byte(payload)}
}

func synAckFrame(id [16]byte) *Frame {
	return &Frame{SYN: true, Dir: DirServerToClient, ConnID: id, Off: 0}
}

func sendFrames(t *testing.T, d *downlink, frames ...*Frame) {
	t.Helper()
	if err := d.Send(context.Background(), frames); err != nil {
		t.Fatalf("downlink send: %v", err)
	}
}

// TestHTTPBindOK is the SYN-first flow: the conn exists when its GET
// comes, the head goes out at once, the downlink binds, the held SYN-ACK
// goes out first and then every frame as it is written. The host is not
// looked at. The client's disconnect ends the handler, which closes the
// downlink — a close, not a death.
func TestHTTPBindOK(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(1)
	tok, err := newBindToken(btKeys[1], id)
	if err != nil {
		t.Fatalf("newBindToken: %v", err)
	}
	dead := newDlDeadLog()
	d := newTestDownlink(t, id, dead.call)
	s.src.add(&connEntry{keyIdx: 1, token: tok, downlink: d}, id)
	sendFrames(t, d, synAckFrame(id)) // held before the GET, as on a SYN

	req, err := http.NewRequest(http.MethodGet, s.url(tok), nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Host = "some-cdn.example"
	resp, err := s.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	assertStreamHead(t, resp)
	// The head is out before the bind; the held SYN-ACK comes with it.
	if f := readFrame(t, resp.Body); !f.SYN || f.ConnID != id {
		t.Fatalf("first frame %+v, want the held SYN-ACK of the conn", f)
	}
	if !d.bound() {
		t.Fatal("the downlink is not bound after a verified GET")
	}
	sendFrames(t, d, hubData(id, 0, "first"), hubData(id, 5, "second"))
	for i, want := range []string{"first", "second"} {
		f := readFrame(t, resp.Body)
		if string(f.Payload) != want || f.Off != uint64(5*i) {
			t.Fatalf("frame %d: off %d payload %q, want off %d payload %q", i, f.Off, f.Payload, 5*i, want)
		}
	}
	// The client goes away: the handler returns and closes the downlink.
	resp.Body.Close()
	dlWaitClosed(t, d)
	if dead.count() != 0 {
		t.Fatalf("%d downlink death(s) on a client disconnect, want a close", dead.count())
	}
	if _, held := s.src.heldFor(id); held {
		t.Fatal("a GET for a known conn was held")
	}
}

// TestHTTPGetFirst is the GET-first flow: the GET arrives before its SYN
// and is held — 200 and headers at once, body open — until the listener
// brings the conn up and binds the registered writer; then the held
// SYN-ACK and the later frames reach the client.
func TestHTTPGetFirst(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(2)
	tok, err := newBindToken(btKeys[0], id)
	if err != nil {
		t.Fatalf("newBindToken: %v", err)
	}
	resp := s.get(t, s.url(tok))
	assertStreamHead(t, resp)
	held := s.src.waitHeld(t)
	if held.id != id || held.keyIdx != 0 || held.token != tok {
		t.Fatalf("held %+v, want conn %x key 0 with the GET's token", held, id[:4])
	}
	// The SYN comes: the listener opens the conn with the held token and
	// binds the held writer.
	dead := newDlDeadLog()
	d := newTestDownlink(t, id, dead.call)
	s.src.add(&connEntry{keyIdx: 0, token: tok, downlink: d}, id)
	sendFrames(t, d, synAckFrame(id))
	if err := d.bind(held.w); err != nil {
		t.Fatalf("binding the held writer: %v", err)
	}
	if f := readFrame(t, resp.Body); !f.SYN {
		t.Fatalf("first frame %+v, want the SYN-ACK", f)
	}
	sendFrames(t, d, hubData(id, 0, "after bind"))
	if f := readFrame(t, resp.Body); string(f.Payload) != "after bind" {
		t.Fatalf("payload %q, want the frame sent after the bind", f.Payload)
	}
	resp.Body.Close()
	dlWaitClosed(t, d)
	if dead.count() != 0 {
		t.Fatalf("%d downlink death(s), want a close", dead.count())
	}
}

// TestHTTPHeldTimeout404 holds a GET whose SYN never comes: on the fake
// clock, bindTimeout after its arrival the handler returns — the client
// sees the 200 head and the end of the body — one warning names the class
// and the conn, never the token, and a late bind of the held writer
// writes nothing.
func TestHTTPHeldTimeout404(t *testing.T) {
	oldTimeout := bindTimeout
	bindTimeout = 100 * time.Millisecond
	t.Cleanup(func() { bindTimeout = oldTimeout })
	warns := recordWarnings(t)
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(3)
	tok, err := newBindToken(btKeys[2], id)
	if err != nil {
		t.Fatalf("newBindToken: %v", err)
	}
	resp := s.get(t, s.url(tok))
	assertStreamHead(t, resp)
	held := s.src.waitHeld(t)
	s.clk.Advance(bindTimeout + time.Millisecond)
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading a released held GET: %v", err)
	}
	if len(body) != 0 {
		t.Fatalf("a released held GET carried %d body bytes, want none", len(body))
	}
	if got := warns.count("without a SYN for conn " + connIDTag(id)); got != 1 {
		t.Fatalf("%d release warning(s), want 1", got)
	}
	if got := warns.count(tok.String()); got != 0 {
		t.Fatalf("the token is in %d warning(s)", got)
	}
	// The held writer is inert: a SYN that comes now binds nothing that
	// reaches the client.
	if n, err := held.w.Write([]byte("late")); !errors.Is(err, ErrClosed) || n != 0 {
		t.Fatalf("a late write on the released held GET: n=%d err=%v, want 0, ErrClosed", n, err)
	}
}

// TestHTTPBadToken404 refuses a garbage token and a well-formed token no
// key signed, each with a 404 and one warning of its class, before the
// registry is looked at; the garbage never reaches the log.
func TestHTTPBadToken404(t *testing.T) {
	warns := recordWarnings(t)
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	for name, path := range map[string]string{
		"garbage":          "/ymq/not-a-token",
		"empty":            "/ymq/",
		"signed by no key": "/ymq/" + mustToken(t, []byte("no-listener-key-of-32-bytes-xxxxx"), httpID(4)).String(),
	} {
		resp, err := s.srv.Client().Get(s.srv.URL + path)
		if err != nil {
			t.Fatalf("%s: GET: %v", name, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("%s: status %d, want 404", name, resp.StatusCode)
		}
	}
	if got := warns.count("malformed bind token"); got != 2 {
		t.Errorf("%d malformed-token warning(s), want 2", got)
	}
	if got := warns.count("no up queue key signed"); got != 1 {
		t.Errorf("%d unsigned-token warning(s), want 1", got)
	}
	if got := warns.count("not-a-token"); got != 0 {
		t.Errorf("the garbage token is in %d warning(s)", got)
	}
	if got := s.src.lookupCount(); got != 0 {
		t.Errorf("%d registry lookup(s) for unverified GETs, want none", got)
	}
}

func mustToken(t *testing.T, key []byte, id [16]byte) BindToken {
	t.Helper()
	tok, err := newBindToken(key, id)
	if err != nil {
		t.Fatalf("newBindToken: %v", err)
	}
	return tok
}

// TestHTTPBindWrongQueueKey404 refuses a verified GET whose key is that of
// another queue than the conn's: the conn of queue 0 is not bound by a
// token signed with the key of queue 1.
func TestHTTPBindWrongQueueKey404(t *testing.T) {
	warns := recordWarnings(t)
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(5)
	tok := mustToken(t, btKeys[1], id)
	dead := newDlDeadLog()
	d := newTestDownlink(t, id, dead.call)
	s.src.add(&connEntry{keyIdx: 0, token: tok, downlink: d}, id)
	resp := s.get(t, s.url(tok))
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status %d, want 404", resp.StatusCode)
	}
	if d.bound() {
		t.Fatal("the downlink bound a GET signed by another queue's key")
	}
	if got := warns.count("signed by the key of queue 1, the conn is on queue 0"); got != 1 {
		t.Fatalf("%d wrong-queue warning(s), want 1", got)
	}
	if got := warns.count(tok.String()); got != 0 {
		t.Fatalf("the token is in %d warning(s)", got)
	}
}

// TestHTTPTokenOwnership covers the entry's token: an entry that recorded
// a GET's token refuses another verified token of the same queue, and an
// entry no GET named yet — a SYN that came first — takes the first
// verified GET.
func TestHTTPTokenOwnership(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(6)
	recorded := mustToken(t, btKeys[0], id)
	other := mustToken(t, btKeys[0], id)
	dead := newDlDeadLog()
	d := newTestDownlink(t, id, dead.call)
	s.src.add(&connEntry{keyIdx: 0, token: recorded, downlink: d}, id)
	resp := s.get(t, s.url(other))
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || d.bound() {
		t.Fatalf("another token of the same key: status %d bound %v, want 404 and no bind", resp.StatusCode, d.bound())
	}

	id2 := httpID(7)
	tok2 := mustToken(t, btKeys[0], id2)
	d2 := newTestDownlink(t, id2, dead.call)
	s.src.add(&connEntry{keyIdx: 0, downlink: d2}, id2)
	resp2 := s.get(t, s.url(tok2))
	assertStreamHead(t, resp2)
	sendFrames(t, d2, hubData(id2, 0, "unnamed"))
	if f := readFrame(t, resp2.Body); string(f.Payload) != "unnamed" {
		t.Fatalf("an entry no GET named did not take the verified GET: %+v", f)
	}
	resp2.Body.Close()
	dlWaitClosed(t, d2)
}

// TestHTTPDuplicateGet403 answers the second GET of a bound conn with 403
// and one warning, while the first stream keeps going.
func TestHTTPDuplicateGet403(t *testing.T) {
	warns := recordWarnings(t)
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(8)
	tok := mustToken(t, btKeys[1], id)
	d := newTestDownlink(t, id, func(error) {})
	s.src.add(&connEntry{keyIdx: 1, token: tok, downlink: d}, id)
	first := s.get(t, s.url(tok))
	assertStreamHead(t, first)
	sendFrames(t, d, hubData(id, 0, "one"))
	if f := readFrame(t, first.Body); string(f.Payload) != "one" {
		t.Fatalf("payload %q before the duplicate", f.Payload)
	}
	second := s.get(t, s.url(tok))
	second.Body.Close()
	if second.StatusCode != http.StatusForbidden {
		t.Fatalf("duplicate GET: status %d, want 403", second.StatusCode)
	}
	if got := warns.count("duplicate download stream GET for conn " + connIDTag(id)); got != 1 {
		t.Fatalf("%d duplicate warning(s), want 1", got)
	}
	// The duplicate is a valid token of the conn: refused on no other
	// ground.
	if got := warns.count("malformed bind token"); got != 0 {
		t.Fatalf("%d malformed-token warning(s) on a valid duplicate, want 0", got)
	}
	sendFrames(t, d, hubData(id, 3, "two"))
	if f := readFrame(t, first.Body); string(f.Payload) != "two" {
		t.Fatalf("payload %q after the duplicate, want the first stream to go on", f.Payload)
	}
	first.Body.Close()
}

// TestHTTPHeldCap503 holds heldGETCap GETs ahead of their SYNs; the next
// one is refused with 503 and a warning, and is not held.
func TestHTTPHeldCap503(t *testing.T) {
	warns := recordWarnings(t)
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	var over *http.Response
	var overID [16]byte
	for i := 0; i <= heldGETCap; i++ {
		id := httpID(byte(i + 1))
		tok := mustToken(t, btKeys[0], id)
		resp := s.get(t, s.url(tok))
		if i < heldGETCap {
			assertStreamHead(t, resp)
			if held := s.src.waitHeld(t); held.id != id {
				t.Fatalf("held conn %x, want %x", held.id[:2], id[:2])
			}
			continue
		}
		over, overID = resp, id
	}
	over.Body.Close()
	if over.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET %d over the cap: status %d, want 503", heldGETCap+1, over.StatusCode)
	}
	if got := warns.count("GETs are held already"); got != 1 {
		t.Fatalf("%d cap warning(s), want 1", got)
	}
	if got := s.src.heldCount(); got != heldGETCap {
		t.Fatalf("%d GETs held, want %d", got, heldGETCap)
	}
	if _, held := s.src.heldFor(overID); held {
		t.Fatal("the GET over the cap was held")
	}
}

// TestHTTPNonGET405 answers a POST with 405 and Allow: GET, and nothing
// is verified or bound.
func TestHTTPNonGET405(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(9)
	tok := mustToken(t, btKeys[0], id)
	resp, err := s.srv.Client().Post(s.url(tok), "application/octet-stream", strings.NewReader("x"))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST: status %d, want 405", resp.StatusCode)
	}
	if got := resp.Header.Get("Allow"); got != http.MethodGet {
		t.Fatalf("Allow: %q, want GET", got)
	}
	if n := s.src.lookupCount(); n != 0 {
		t.Fatalf("%d registry lookup(s) for a POST, want none", n)
	}
	if _, held := s.src.heldFor(id); held {
		t.Fatal("a POST was held")
	}
}

// TestHTTPTrailersAfterToken404 refuses a path with something after the
// token — a trailing segment, a query — and a token outside the
// configured prefix, each as a malformed or foreign path; a valid token
// with nothing after it binds.
func TestHTTPTrailersAfterToken404(t *testing.T) {
	warns := recordWarnings(t)
	s := newHTTPTestServer(t, &Config{Path: "/p/"}, btKeys...)
	id := httpID(10)
	tok := mustToken(t, btKeys[0], id)
	for name, url := range map[string]string{
		"trailing segment": s.srv.URL + bindPath("/p/", tok) + "/extra",
		"trailing slash":   s.srv.URL + bindPath("/p/", tok) + "/",
		"query":            s.srv.URL + bindPath("/p/", tok) + "?x=1",
		"other prefix":     s.srv.URL + bindPath(DefaultPath, tok),
	} {
		resp, err := s.srv.Client().Get(url)
		if err != nil {
			t.Fatalf("%s: GET: %v", name, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("%s: status %d, want 404", name, resp.StatusCode)
		}
	}
	if got := warns.count("malformed bind token"); got != 2 {
		t.Errorf("%d malformed-token warning(s), want 2", got)
	}
	if got := warns.count("outside the configured path"); got != 2 {
		t.Errorf("%d foreign-path warning(s), want 2", got)
	}
	if _, held := s.src.heldFor(id); held {
		t.Fatal("a GET with something after the token was held")
	}
	// The configured prefix serves the plain token.
	resp := s.get(t, s.srv.URL+bindPath("/p/", tok))
	assertStreamHead(t, resp)
	if held := s.src.waitHeld(t); held.id != id || held.keyIdx != 0 {
		t.Fatalf("held %+v, want conn %x of queue 0", held, id[:2])
	}
}

// TestHTTPNoTLSWarning runs the real listener: a loopback TCP listener
// without TLS draws no warning and serves the handler; so does a unix
// socket; the plain-listen decision warns for a non-loopback host without
// TLS only.
func TestHTTPNoTLSWarning(t *testing.T) {
	warns := recordWarnings(t)
	for name, c := range map[string]struct {
		addr  xnet.Address
		port  xnet.Port
		tls   bool
		warns bool
	}{
		"loopback":             {xnet.LocalHostIP, 443, false, false},
		"loopback with TLS":    {xnet.LocalHostIP, 443, true, false},
		"any address":          {xnet.AnyIP, 443, false, true},
		"any address with TLS": {xnet.AnyIP, 443, true, false},
		"domain":               {xnet.DomainAddress("stream.example"), 443, false, true},
		"unix socket":          {xnet.DomainAddress("/tmp/ymq.sock"), 0, false, false},
	} {
		var tlsConfig *gotls.Config
		if c.tls {
			tlsConfig = &gotls.Config{}
		}
		if got := plainListen(c.addr, c.port, tlsConfig); got != c.warns {
			t.Errorf("%s: plainListen = %v, want %v", name, got, c.warns)
		}
	}

	src := newFakeBindSource(btKeys...)
	cfg := &Config{UpQueues: []*UpQueue{{Queue: "c1", HmacKey: "k1"}}}
	ss := streamSettingsOf(cfg)
	port := freeTCPPort(t)
	closer, err := openHTTP(context.Background(), xnet.LocalHostIP, xnet.Port(port), ss, src)
	if err != nil {
		t.Fatalf("openHTTP on loopback: %v", err)
	}
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/ymq/not-a-token", port))
	if err != nil {
		t.Fatalf("GET through the real listener: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("real listener: status %d for a garbage token, want 404", resp.StatusCode)
	}
	if err := closer.Close(); err != nil {
		t.Errorf("closer: %v", err)
	}
	if got := warns.count("has no TLS"); got != 0 {
		t.Fatalf("%d no-TLS warning(s) on loopback, want none", got)
	}

	sock := filepath.Join(t.TempDir(), "ymq.sock")
	unixCloser, err := openHTTP(context.Background(), xnet.ParseAddress(sock), 0, ss, src)
	if err != nil {
		t.Fatalf("openHTTP on a unix socket: %v", err)
	}
	client := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dial net.Dialer
			return dial.DialContext(ctx, "unix", sock)
		},
	}}
	resp, err = client.Get("http://ymq/ymq/not-a-token")
	if err != nil {
		t.Fatalf("GET over the unix socket: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unix listener: status %d for a garbage token, want 404", resp.StatusCode)
	}
	if err := unixCloser.Close(); err != nil {
		t.Errorf("unix closer: %v", err)
	}
	if got := warns.count("has no TLS"); got != 0 {
		t.Fatalf("%d no-TLS warning(s) for a unix socket, want none", got)
	}
}

// freeTCPPort returns a TCP port nobody listens on.
func freeTCPPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for a free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// TestHTTPClientGoneNoLeak disconnects mid-stream and mid-hold: the bound
// stream's downlink is closed and the held GET's writer goes inert once
// its handler returns, and with the client's idle connections closed every
// goroutine of both requests is gone.
func TestHTTPClientGoneNoLeak(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(11)
	d := newTestDownlink(t, id, func(error) {})
	baseline := runtime.NumGoroutine()

	// Mid-stream.
	tok := mustToken(t, btKeys[0], id)
	s.src.add(&connEntry{keyIdx: 0, token: tok, downlink: d}, id)
	stream := s.get(t, s.url(tok))
	assertStreamHead(t, stream)
	sendFrames(t, d, hubData(id, 0, "x"))
	readFrame(t, stream.Body)
	stream.Body.Close()
	dlWaitClosed(t, d)

	// Mid-hold.
	id2 := httpID(12)
	tok2 := mustToken(t, btKeys[0], id2)
	heldResp := s.get(t, s.url(tok2))
	assertStreamHead(t, heldResp)
	held := s.src.waitHeld(t)
	heldResp.Body.Close()
	waitInert(t, held.w)

	s.srv.Client().CloseIdleConnections()
	waitGoroutines(t, baseline)
}

// waitInert waits, for at most 5 s, until w refuses a write with ErrClosed:
// the handler that owned w has returned. A write that still goes through
// lands on the connection the client already left.
func waitInert(t *testing.T, w streamWriter) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		n, err := w.Write([]byte("x"))
		if errors.Is(err, ErrClosed) {
			if n != 0 {
				t.Fatalf("an inert writer wrote %d bytes", n)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the handler still writes after the client left: n=%d err=%v", n, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitGoroutines waits, for at most 5 s, until no more than baseline
// goroutines are alive.
func waitGoroutines(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines after the disconnects, want at most %d", runtime.NumGoroutine(), baseline)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestHTTPCurlTranscript drives the real listener with curl and prints the
// exchange verbatim for the evidence file: a valid token gets 200 with
// the three stream headers and the held frames, over HTTP/1.1 and h2c; a
// garbage token gets 404. The stream of a live conn stays open, so curl
// is cut by --max-time (exit 28) after what it received.
func TestHTTPCurlTranscript(t *testing.T) {
	curl, err := exec.LookPath("curl")
	if err != nil {
		t.Skip("curl is not installed")
	}
	src := newFakeBindSource(btKeys...)
	cfg := &Config{UpQueues: []*UpQueue{{Queue: "c1", HmacKey: "k1"}}}
	port := freeTCPPort(t)
	closer, err := openHTTP(context.Background(), xnet.LocalHostIP, xnet.Port(port), streamSettingsOf(cfg), src)
	if err != nil {
		t.Fatalf("openHTTP: %v", err)
	}
	defer closer.Close()

	dead := newDlDeadLog()
	streams := map[string][16]byte{}
	for _, c := range []struct {
		name string
		n    byte
	}{{"h1", 21}, {"h2c", 22}} {
		id := httpID(c.n)
		tok := mustToken(t, btKeys[0], id)
		d := newTestDownlink(t, id, dead.call)
		src.add(&connEntry{keyIdx: 0, token: tok, downlink: d}, id)
		sendFrames(t, d, synAckFrame(id), hubData(id, 0, "hello from the ymq download stream"))
		streams[c.name] = id
	}
	valid := map[string]string{}
	for name, id := range streams {
		valid[name] = fmt.Sprintf("http://127.0.0.1:%d%s", port, bindPath(DefaultPath, src.entry(id).token))
	}

	fmt.Printf("\n=== curl transcript: ymq download stream listener on 127.0.0.1:%d ===\n", port)
	cases := []struct {
		name string
		args []string
		url  string
		code int
	}{
		{"valid token, HTTP/1.1", []string{"-sS", "-i", "--max-time", "1"}, valid["h1"], 28},
		{"valid token, h2c prior knowledge", []string{"-sS", "-i", "--http2-prior-knowledge", "--max-time", "1"}, valid["h2c"], 28},
		{"garbage token", []string{"-sS", "-i"}, fmt.Sprintf("http://127.0.0.1:%d/ymq/not-a-token", port), 0},
	}
	for _, c := range cases {
		out, code := curlRun(t, curl, append(c.args, c.url)...)
		if code != c.code {
			t.Errorf("%s: curl exit %d, want %d; output:\n%s", c.name, code, c.code, out)
		}
		fmt.Printf("\n$ curl %s %s\n%s\n(exit %d)\n", strings.Join(c.args, " "), c.url, out, code)
	}
	// Each stream carried its held frames, and curl's cut ended it with a
	// close, not a death.
	for name, id := range streams {
		dlWaitClosed(t, src.entry(id).downlink)
		if dead.count() != 0 {
			t.Errorf("%d downlink death(s) over the %s stream, want closes: %v", dead.count(), name, dead.last())
		}
	}
}

// curlRun runs curl with a deadline and returns its stdout with the body's
// non-printable bytes escaped, and its exit code.
func curlRun(t *testing.T, curl string, args ...string) (string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, curl, args...)
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("curl %v: %v", args, err)
		}
		code = exit.ExitCode()
	}
	return escapeBody(string(out)), code
}

// escapeBody leaves the head as it is and quotes the body, so the binary
// frames show up in a text transcript.
func escapeBody(out string) string {
	head, body, ok := strings.Cut(out, "\r\n\r\n")
	if !ok {
		return strconv.Quote(out)
	}
	return head + "\r\n\r\n" + strconv.Quote(body)
}
