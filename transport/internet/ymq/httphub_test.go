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

// fakeBindSource is the listener's stand-in for the HTTP hub: its keys, a
// registry of entries by conn id, and the held GETs under heldGETCap. Every
// hold is reported on held, so tests wait on a channel instead of guessing.
// missOnce makes the next lookup of a conn miss it — the SYN landing between
// the handler's lookup and its hold — and close shuts it like a closed
// listener.
type fakeBindSource struct {
	keyList [][]byte
	held    chan *heldStream
	lookups int // entry calls, under mu

	mu      sync.Mutex
	entries map[[16]byte]*connEntry
	heldMap map[[16]byte]*heldStream
	misses  map[[16]byte]bool
	closed  bool
}

func newFakeBindSource(keys ...[]byte) *fakeBindSource {
	return &fakeBindSource{
		keyList: keys,
		// Roomy: a test may hold and release far more than the cap over its
		// course, and the report goes out under the mutex.
		held:    make(chan *heldStream, 4*heldGETCap),
		entries: make(map[[16]byte]*connEntry),
		heldMap: make(map[[16]byte]*heldStream),
		misses:  make(map[[16]byte]bool),
	}
}

func (s *fakeBindSource) keys() [][]byte { return s.keyList }

func (s *fakeBindSource) entry(id [16]byte) *connEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups++
	if s.misses[id] {
		delete(s.misses, id)
		return nil
	}
	return s.entries[id]
}

func (s *fakeBindSource) holdGet(id [16]byte, keyIdx int, token BindToken) (*heldStream, *connEntry, holdRefusal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil, holdClosed
	}
	if e := s.entries[id]; e != nil {
		return nil, e, holdConnLive
	}
	if len(s.heldMap) >= heldGETCap {
		return nil, nil, holdCap
	}
	if old := s.heldMap[id]; old != nil {
		close(old.bound)
	}
	hs := &heldStream{keyIdx: keyIdx, token: token, bound: make(chan *connEntry, 1)}
	s.heldMap[id] = hs
	s.held <- hs
	return hs, nil, holdOK
}

func (s *fakeBindSource) unhold(id [16]byte, token BindToken) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hs := s.heldMap[id]
	if hs == nil || hs.token != token {
		return
	}
	delete(s.heldMap, id)
	close(hs.bound)
}

func (s *fakeBindSource) add(e *connEntry, id [16]byte) {
	s.mu.Lock()
	s.entries[id] = e
	s.mu.Unlock()
}

// missOnce makes the next lookup of id miss its conn, like a SYN landing
// between the handler's lookup and its hold.
func (s *fakeBindSource) missOnce(id [16]byte) {
	s.mu.Lock()
	s.misses[id] = true
	s.mu.Unlock()
}

// synArrives is openSynOn's handoff: the hold of id, if any, is consumed
// and handed e when the hold's queue is e's, or ended otherwise. It reports
// whether a hold was consumed.
func (s *fakeBindSource) synArrives(id [16]byte, e *connEntry) bool {
	s.mu.Lock()
	hs := s.heldMap[id]
	delete(s.heldMap, id)
	s.mu.Unlock()
	if hs == nil {
		return false
	}
	if hs.keyIdx != e.keyIdx {
		close(hs.bound)
		return true
	}
	hs.bound <- e
	return true
}

// drop forgets the conn like l.drop, without ending its downlink: the
// handler must end that itself.
func (s *fakeBindSource) drop(id [16]byte) {
	s.mu.Lock()
	delete(s.entries, id)
	s.mu.Unlock()
}

// close shuts the source like a closed listener: no hold from now on.
func (s *fakeBindSource) close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

func (s *fakeBindSource) heldFor(id [16]byte) (*heldStream, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hs, ok := s.heldMap[id]
	return hs, ok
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

func (s *fakeBindSource) waitHeld(t *testing.T) *heldStream {
	t.Helper()
	select {
	case hs := <-s.held:
		return hs
	case <-time.After(5 * time.Second):
		t.Fatal("no GET was held")
		return nil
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
// looked at. The client's disconnect ends the handler, which kills the
// downlink as the client's going — the conn tears down on it, and the
// death carries the cause.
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
	// The client goes away: the handler returns and the downlink dies with
	// it, of the client's going.
	resp.Body.Close()
	if err := dead.wait(t); !errors.Is(err, ErrClientGone) || dead.count() != 1 {
		t.Fatalf("%d downlink death(s) on a client disconnect, last %v; want one of ErrClientGone", dead.count(), err)
	}
	if _, held := s.src.heldFor(id); held {
		t.Fatal("a GET for a known conn was held")
	}
}

// TestHTTPGetFirst is the GET-first flow: the GET arrives before its SYN
// and is held — 200 and headers at once, body open — until the listener
// hands the held GET the conn and the handler binds its own writer; then
// the held SYN-ACK and the later frames reach the client.
func TestHTTPGetFirst(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(2)
	tok, err := newBindToken(btKeys[0], id)
	if err != nil {
		t.Fatalf("newBindToken: %v", err)
	}
	resp := s.get(t, s.url(tok))
	assertStreamHead(t, resp)
	hs := s.src.waitHeld(t)
	if hs.keyIdx != 0 || hs.token != tok {
		t.Fatalf("held %+v, want queue 0 with the GET's token", hs)
	}
	// The SYN comes: the listener opens the conn with the held token and
	// hands the held GET the entry; the handler binds its writer to it.
	dead := newDlDeadLog()
	d := newTestDownlink(t, id, dead.call)
	e := &connEntry{keyIdx: 0, token: tok, downlink: d}
	sendFrames(t, d, synAckFrame(id))
	s.src.synArrives(id, e)
	waitUntil(t, "the held stream bound", func() bool { return d.bound() })
	if f := readFrame(t, resp.Body); !f.SYN {
		t.Fatalf("first frame %+v, want the SYN-ACK", f)
	}
	sendFrames(t, d, hubData(id, 0, "after bind"))
	if f := readFrame(t, resp.Body); string(f.Payload) != "after bind" {
		t.Fatalf("payload %q, want the frame sent after the bind", f.Payload)
	}
	resp.Body.Close()
	if err := dead.wait(t); !errors.Is(err, ErrClientGone) || dead.count() != 1 {
		t.Fatalf("%d downlink death(s), last %v; want one of ErrClientGone", dead.count(), err)
	}
}

// TestHTTPHeldTimeout404 holds a GET whose SYN never comes: on the fake
// clock, bindTimeout after its arrival the handler returns — the client
// sees the 200 head and the end of the body — one warning names the class
// and the conn, never the token, and the hold is released with it: a SYN
// that comes now finds no hold and binds nothing of this GET.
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
	s.src.waitHeld(t)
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
	// The hold went with the GET: a SYN now binds nothing to it, and the
	// conn's stream stays unbound.
	if _, held := s.src.heldFor(id); held {
		t.Fatal("the released GET is still held")
	}
	d := newTestDownlink(t, id, func(error) {})
	if s.src.synArrives(id, &connEntry{keyIdx: 2, token: tok, downlink: d}) {
		t.Fatal("a hold was consumed after its GET was released")
	}
	if d.bound() {
		t.Fatal("the stream of a conn whose GET was released bound something")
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
			if hs := s.src.waitHeld(t); hs.keyIdx != 0 || hs.token != tok {
				t.Fatalf("held %+v, want the GET of conn %x of queue 0", hs, id[:2])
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
	if hs := s.src.waitHeld(t); hs.keyIdx != 0 || hs.token != tok {
		t.Fatalf("held %+v, want the GET of conn %x of queue 0", hs, id[:2])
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
// stream's downlink is closed and the held GET's hold is released — its
// channel ended — once its handler returns, and with the client's idle
// connections closed every goroutine of both requests is gone.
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
	hs := s.src.waitHeld(t)
	heldResp.Body.Close()
	waitUntil(t, "the abandoned hold released", func() bool { _, held := s.src.heldFor(id2); return !held })
	select {
	case _, ok := <-hs.bound:
		if ok {
			t.Fatal("the released hold's channel still delivers entries")
		}
	default:
		t.Fatal("the released hold's channel is still open")
	}

	s.srv.Client().CloseIdleConnections()
	waitGoroutines(t, baseline)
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

// curlHas tells whether the installed curl knows flag: an unknown option
// makes curl exit 2 before it even reads --help.
func curlHas(t *testing.T, curl, flag string) bool {
	t.Helper()
	out, code := curlRun(t, curl, flag, "--help")
	if code != 0 {
		t.Logf("curl without %s (exit %d): %s", flag, code, strings.TrimSpace(out))
	}
	return code == 0
}

// TestHTTPCurlTranscript drives the real listener with curl and prints the
// exchange verbatim for the evidence file: a valid token gets 200 with
// the three stream headers and the held frames, over HTTP/1.1 and h2c (h2c
// only where the installed curl has --http2-prior-knowledge); a garbage
// token gets 404. The stream of a live conn stays open, so curl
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

	deaths := map[string]*dlDeadLog{}
	streams := map[string][16]byte{}
	variants := []struct {
		name string
		n    byte
	}{{"h1", 21}}
	if curlHas(t, curl, "--http2-prior-knowledge") {
		variants = append(variants, struct {
			name string
			n    byte
		}{"h2c", 22})
	}
	for _, c := range variants {
		id := httpID(c.n)
		tok := mustToken(t, btKeys[0], id)
		dead := newDlDeadLog()
		deaths[c.name] = dead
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
	type curlCase struct {
		name string
		args []string
		url  string
		code int
	}
	cases := []curlCase{{"valid token, HTTP/1.1", []string{"-sS", "-i", "--max-time", "1"}, valid["h1"], 28}}
	if _, ok := streams["h2c"]; ok {
		cases = append(cases, curlCase{"valid token, h2c prior knowledge", []string{"-sS", "-i", "--http2-prior-knowledge", "--max-time", "1"}, valid["h2c"], 28})
	}
	cases = append(cases, curlCase{"garbage token", []string{"-sS", "-i"}, fmt.Sprintf("http://127.0.0.1:%d/ymq/not-a-token", port), 0})
	for _, c := range cases {
		out, code := curlRun(t, curl, append(c.args, c.url)...)
		if code != c.code {
			t.Errorf("%s: curl exit %d, want %d; output:\n%s", c.name, code, c.code, out)
		}
		fmt.Printf("\n$ curl %s %s\n%s\n(exit %d)\n", strings.Join(c.args, " "), c.url, out, code)
	}
	// Each stream carried its held frames, and curl's cut — the client going
	// away — ended it with one death of that cause, not a write error.
	for name, id := range streams {
		dlWaitClosed(t, src.entry(id).downlink)
		dead := deaths[name]
		if err := dead.wait(t); !errors.Is(err, ErrClientGone) || dead.count() != 1 {
			t.Errorf("%d downlink death(s) over the %s stream, last %v; want one of ErrClientGone", dead.count(), name, err)
		}
	}
}

// TestHTTPHeldGetReleasedOnCancel abandons a GET-first dial before its SYN
// — the client cancels the request — heldGETCap+1 times over: each
// abandoned hold is released with its handler, so the cap never fills, and
// a fresh GET-first dial is held and answered 200, never 503.
func TestHTTPHeldGetReleasedOnCancel(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	for i := 0; i <= heldGETCap; i++ {
		id := httpID(byte(0x80 + i))
		tok := mustToken(t, btKeys[0], id)
		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url(tok), nil)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		resp, err := s.srv.Client().Do(req)
		if err != nil {
			t.Fatalf("GET %d: %v", i, err)
		}
		if resp.StatusCode != http.StatusOK {
			cancel()
			resp.Body.Close()
			t.Fatalf("abandoned dial %d: status %d, want 200", i, resp.StatusCode)
		}
		s.src.waitHeld(t)
		cancel() // the dial is abandoned before its SYN
		waitUntil(t, "the abandoned hold released", func() bool { _, held := s.src.heldFor(id); return !held })
		resp.Body.Close()
		if got := s.src.heldCount(); got != 0 {
			t.Fatalf("%d GET(s) held after abandoned dial %d, want none", got, i)
		}
	}
	// A fresh GET-first dial finds room: held and answered 200, not 503.
	fresh := httpID(0x7F)
	tok := mustToken(t, btKeys[0], fresh)
	resp := s.get(t, s.url(tok))
	assertStreamHead(t, resp)
	if hs := s.src.waitHeld(t); hs.keyIdx != 0 || hs.token != tok {
		t.Fatalf("held %+v, want the GET of conn %x of queue 0 with its token", hs, fresh[:2])
	}
	if got := s.src.heldCount(); got != 1 {
		t.Fatalf("%d GET(s) held after the fresh dial, want 1", got)
	}

	// The cancel and the SYN in the same instant: the SYN consumed the hold —
	// the entry is on its way — and awaitEntry, released with the context
	// gone, hands the entry back for the caller to end that conn's stream
	// rather than lose it. Both select cases are ready here and both end the
	// same way.
	race := httpID(0x7D)
	rtok := mustToken(t, btKeys[0], race)
	hub := newHTTPHub(s.src, &Config{}, context.Background())
	hs, _, refused := s.src.holdGet(race, 0, rtok)
	if refused != holdOK {
		t.Fatalf("holdGet refused a GET with room: %v", refused)
	}
	d := newTestDownlink(t, race, func(error) {})
	e := &connEntry{keyIdx: 0, token: rtok, downlink: d}
	s.src.synArrives(race, e)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if got := hub.awaitEntry(req, race, hs, bindTimeout, time.Now()); got != e {
		t.Fatalf("awaitEntry after a cancel handed back %v, want the entry the SYN consumed the hold for", got)
	}
	if _, held := s.src.heldFor(race); held {
		t.Fatal("the hold the SYN consumed is still held after the cancel")
	}
}

// TestHTTPNoGoroutineLeakOnDroppedEntry is the wave-4 leak: a GET-first
// dial's stream is bound, the server conn's grace ends and the registry
// drops its entry while the client is still there, and then the client goes
// away. The handler holds the entry from the hold's handoff, so it serves
// on after the drop and its exit ends the downlink — a death of the
// client's going — and the downlink's goroutines end with the handler: the
// goroutine count is back at the baseline once the handler returned, with
// no registry entry left to close anything.
func TestHTTPNoGoroutineLeakOnDroppedEntry(t *testing.T) {
	s := newHTTPTestServer(t, &Config{}, btKeys...)
	id := httpID(13)
	tok := mustToken(t, btKeys[0], id)
	baseline := runtime.NumGoroutine()
	resp := s.get(t, s.url(tok))
	assertStreamHead(t, resp)
	s.src.waitHeld(t)

	// The SYN comes: the conn's downlink holds the SYN-ACK, and the hold
	// hands the handler the entry, which binds its stream to it.
	dead := newDlDeadLog()
	d := newTestDownlink(t, id, dead.call)
	e := &connEntry{keyIdx: 0, token: tok, downlink: d}
	sendFrames(t, d, synAckFrame(id))
	s.src.synArrives(id, e)
	waitUntil(t, "the held stream bound", func() bool { return d.bound() })
	if f := readFrame(t, resp.Body); !f.SYN || f.ConnID != id {
		t.Fatalf("first frame %+v, want the held SYN-ACK of the conn", f)
	}

	// The conn ends and the registry forgets it while the client is still
	// there: the handler keeps the stream open on the entry it holds.
	s.src.drop(id)
	dlAssertOpen(t, d, "with the client still connected")
	sendFrames(t, d, hubData(id, 0, "after the drop"))
	if f := readFrame(t, resp.Body); string(f.Payload) != "after the drop" {
		t.Fatalf("payload %q after the registry dropped the conn, want the frame served on", f.Payload)
	}

	// The client goes away: the handler returns and the downlink dies with
	// it, and no goroutine of the downlink outlives the handler.
	resp.Body.Close()
	if err := dead.wait(t); !errors.Is(err, ErrClientGone) || dead.count() != 1 {
		t.Fatalf("%d downlink death(s), last %v; want one of ErrClientGone", dead.count(), err)
	}
	waitGoroutines(t, baseline)
}

// TestHTTPHoldGetReasons maps every refusal of a GET that found no conn to
// its own status and warning. The hold hands back a conn that came up
// between the handler's lookup and the hold, and the GET is refused with
// the classes of a GET that found it — 404 for a key of another queue than
// the conn's and for a token that is not the conn's own, 403 for the conn's
// own GET again — while a full hold and a closed listener are 503, with a
// warning each. No warning carries the token.
func TestHTTPHoldGetReasons(t *testing.T) {
	warns := recordWarnings(t)
	s := newHTTPTestServer(t, &Config{}, btKeys...)

	// Another queue's key, in the race: 404, the wrong-queue class.
	id := httpID(31)
	tok := mustToken(t, btKeys[1], id)
	d := newTestDownlink(t, id, func(error) {})
	s.src.add(&connEntry{keyIdx: 0, downlink: d}, id)
	s.src.missOnce(id)
	resp := s.get(t, s.url(tok))
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || d.bound() {
		t.Fatalf("a cross-queue GET in the race: status %d bound %v, want 404 and no bind", resp.StatusCode, d.bound())
	}
	if got := warns.count("signed by the key of queue 1, the conn is on queue 0"); got != 1 {
		t.Fatalf("%d wrong-queue warning(s), want 1", got)
	}
	if got := s.src.heldCount(); got != 0 {
		t.Fatalf("%d GET(s) held for a refused GET, want none", got)
	}

	// Not the conn's own token, in the race: 404.
	id2 := httpID(32)
	recorded, other := mustToken(t, btKeys[0], id2), mustToken(t, btKeys[0], id2)
	d2 := newTestDownlink(t, id2, func(error) {})
	s.src.add(&connEntry{keyIdx: 0, token: recorded, downlink: d2}, id2)
	s.src.missOnce(id2)
	resp2 := s.get(t, s.url(other))
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound || d2.bound() {
		t.Fatalf("another token of the same key in the race: status %d bound %v, want 404 and no bind", resp2.StatusCode, d2.bound())
	}
	if got := warns.count("with a token that is not the conn's own"); got != 1 {
		t.Fatalf("%d not-own warning(s), want 1", got)
	}

	// The conn's own GET again, in the race: 403, the duplicate class.
	if err := d2.bind(newDlWriter()); err != nil {
		t.Fatalf("bind: %v", err)
	}
	s.src.missOnce(id2)
	resp3 := s.get(t, s.url(recorded))
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusForbidden {
		t.Fatalf("the conn's own GET again in the race: status %d, want 403", resp3.StatusCode)
	}
	if got := warns.count("duplicate download stream GET for conn " + connIDTag(id2)); got != 1 {
		t.Fatalf("%d duplicate warning(s), want 1", got)
	}

	// The cap: 503, the cap's warning.
	for i := 0; i < heldGETCap; i++ {
		if _, _, refused := s.src.holdGet(httpID(byte(0x40+i)), 0, BindToken{}); refused != holdOK {
			t.Fatalf("holdGet refused GET %d with room: %v", i, refused)
		}
	}
	over := s.get(t, s.url(mustToken(t, btKeys[0], httpID(0x3F))))
	over.Body.Close()
	if over.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a GET over the cap: status %d, want 503", over.StatusCode)
	}
	if got := warns.count("GETs are held already"); got != 1 {
		t.Fatalf("%d cap warning(s), want 1", got)
	}
	if got := s.src.heldCount(); got != heldGETCap {
		t.Fatalf("%d GET(s) held, want %d", got, heldGETCap)
	}

	// A closed listener: 503, its own warning, before the cap is consulted.
	s.src.close()
	closed := s.get(t, s.url(mustToken(t, btKeys[0], httpID(0x3E))))
	closed.Body.Close()
	if closed.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a GET on a closed listener: status %d, want 503", closed.StatusCode)
	}
	if got := warns.count("the listener is closed"); got != 1 {
		t.Fatalf("%d closed warning(s), want 1", got)
	}
	if got := warns.count("GETs are held already"); got != 1 {
		t.Fatalf("%d cap warning(s) after the closed one, want still 1", got)
	}
	for _, tok := range []BindToken{tok, other, recorded} {
		if got := warns.count(tok.String()); got != 0 {
			t.Fatalf("a token is in %d warning(s)", got)
		}
	}
}

// TestHTTPClientGoneTearsDownConn binds a real server conn's stream through
// the loopback download stream listener, with the downlink's clock frozen so
// no keepalive can end the stream, and then the client disconnects: the
// handler kills the downlink as the client's going, and the conn tears down
// with it at once — no timer is involved — instead of living to its next
// failed send or its 300 s idle timeout. The teardown is logged with the
// cause, and the conn's reader gets errReset.
func TestHTTPClientGoneTearsDownConn(t *testing.T) {
	warns := recordWarnings(t)
	rig := serveHybridLoopback(t, btKeys[0])
	a := testID(0x9A)
	tok := mustToken(t, btKeys[0], a)
	sendFrame(t, rig.queue.FakeQueue, hybridQueueURL(0), clientSyn(a, ""))
	ca := waitConn(t, rig.serverConns).(*Conn)
	e := rig.listener.entry(a)
	dlSetClock(e.downlink, newFakeClock()) // frozen: only the handler can end this stream
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d%s", rig.dest.Port.Value(), bindPath(DefaultPath, tok)))
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	assertStreamHead(t, resp)
	if f := readFrame(t, resp.Body); !f.SYN || f.ConnID != a {
		t.Fatalf("first frame %+v, want the held SYN-ACK of the conn", f)
	}
	if !e.downlink.bound() {
		t.Fatal("the stream is not bound after a verified GET")
	}
	dlAssertOpen(t, e.downlink, "with the client connected")
	if ca.isTorn() {
		t.Fatal("the conn is torn down while its client is connected")
	}

	// The client goes away: the handler dies the downlink, and the conn
	// tears down with it.
	resp.Body.Close()
	waitUntil(t, "the server conn torn down by the client's going", func() bool { return ca.isTorn() })
	dlWaitClosed(t, e.downlink)
	// The teardown's warning names the cause; it is logged right after the
	// torn flag, so it is waited for like the bind line.
	waitUntil(t, "the teardown warning of the conn", func() bool {
		return warns.count("conn "+connIDTag(a)+" is torn down") == 1
	})
	if got := warns.count("the client's download stream ended"); got == 0 {
		t.Fatal("the teardown does not name the client's going as its cause")
	}
	readReset(t, ca, 2*time.Second)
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
