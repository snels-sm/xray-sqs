package ymq

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/log"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// hybridQueueURL is the URL of up queue i in the hybrid listener tests.
func hybridQueueURL(i int) string {
	return fmt.Sprintf("fake://up%d", i)
}

// hybridServerConfig is a hybrid server config with one up queue per key, given
// by URL so that provision off resolves them without an admin call, and
// the transport knobs of transportConfig.
func hybridServerConfig(keys ...[]byte) *Config {
	cfg := transportConfig()
	cfg.Up, cfg.Down = "", ""
	for i, key := range keys {
		cfg.UpQueues = append(cfg.UpQueues, &UpQueue{Queue: hybridQueueURL(i), HmacKey: string(key)})
	}
	return cfg
}

// fakeHTTPCloser stands in for the download stream listener: it counts how
// often the OpenHTTP seam was called and how often the closer was closed.
type fakeHTTPCloser struct {
	opened atomic.Int32
	closes atomic.Int32
}

func (c *fakeHTTPCloser) Close() error {
	c.closes.Add(1)
	return nil
}

// swapOpenHTTP points the OpenHTTP seam at a counting closer for the test.
func swapOpenHTTP(t *testing.T) *fakeHTTPCloser {
	t.Helper()
	c := &fakeHTTPCloser{}
	old := OpenHTTP
	OpenHTTP = func(context.Context, xnet.Address, xnet.Port, *internet.MemoryStreamConfig, bindSource) (io.Closer, error) {
		c.opened.Add(1)
		return c, nil
	}
	t.Cleanup(func() { OpenHTTP = old })
	return c
}

// serveHybridFor serves cfg over a fake queue with the counting stream
// listener closer; the conns the handler receives land on the returned
// channel, and the listener is closed at cleanup.
func serveHybridFor(t *testing.T, cfg *Config) (*FakeQueue, *fakeHTTPCloser, *Listener, chan stat.Connection) {
	t.Helper()
	fake := NewFakeQueue()
	swapSeams(t, fake)
	http := swapOpenHTTP(t)
	serverConns := make(chan stat.Connection, unboundCap+8)
	listener, err := Serve(context.Background(), xnet.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	return fake, http, listener.(*Listener), serverConns
}

// infoRecorder is a warningRecorder at Info severity: the listener's bind
// line is an Info, which a handler at Warning drops before it is recorded.
// line returns the first recorded line containing s.
type infoRecorder struct {
	*warningRecorder
}

func (infoRecorder) Severity() log.Severity { return log.Severity_Info }

func (h *infoRecorder) line(s string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, line := range h.lines {
		if strings.Contains(line, s) {
			return line
		}
	}
	return ""
}

// waitBindLine waits for the listener's bind line of the conn and returns
// it: the line is logged right after the stream bound, which the client
// can observe first, so the test waits for it like it waits for frames.
func waitBindLine(t *testing.T, logs *infoRecorder, id [16]byte) string {
	t.Helper()
	want := "conn " + connIDTag(id) + " bound on queue 0"
	waitUntil(t, "the bind line of "+want, func() bool { return logs.count(want) == 1 })
	return logs.line(want)
}

// recordInfo installs an infoRecorder and restores the package's plain test
// handler at cleanup.
func recordInfo(t *testing.T) *infoRecorder {
	t.Helper()
	h := &infoRecorder{warningRecorder: &warningRecorder{}}
	log.RegisterHandler(h)
	t.Cleanup(func() { log.RegisterHandler(testLogHandler{}) })
	return h
}

// sendFrame encodes f and puts it on the fake's queueURL.
func sendFrame(t *testing.T, fake *FakeQueue, queueURL string, f *Frame) {
	t.Helper()
	body, err := Encode(f)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if err := fake.SendMessage(context.Background(), queueURL, body); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
}

// clientSyn is a client's SYN of a conn, with the stream's first payload
// when the client wrote before its SYN went out.
func clientSyn(id [16]byte, payload string) *Frame {
	return &Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0, Payload: []byte(payload)}
}

// waitServerConns returns n conns the handler received, by conn id.
func waitServerConns(t *testing.T, ch chan stat.Connection, n int) map[[16]byte]*Conn {
	t.Helper()
	conns := make(map[[16]byte]*Conn, n)
	for len(conns) < n {
		c := waitConn(t, ch).(*Conn)
		conns[c.id] = c
	}
	return conns
}

// listenerCounts is the size of each of the listener's tables.
type listenerCounts struct{ conns, pending, held, unbound int }

func snapshotCounts(l *Listener) listenerCounts {
	l.mu.Lock()
	defer l.mu.Unlock()
	return listenerCounts{conns: len(l.conns), pending: len(l.pending), held: len(l.held), unbound: len(l.unbound)}
}

// decodeWrites decodes every write of the recording stream writer: the
// downlink writes one encoded frame per Write.
func decodeWrites(t *testing.T, w *dlWriter) []*Frame {
	t.Helper()
	writes, _ := w.snapshot()
	frames := make([]*Frame, 0, len(writes))
	for _, b := range writes {
		f, err := DecodeBinary(bytes.NewReader(b))
		if err != nil {
			t.Fatalf("DecodeBinary of a stream write: %v", err)
		}
		frames = append(frames, f)
	}
	return frames
}

// readPayload reads stream frames until the data frame carrying payload,
// skipping the ACKs and keepalives ahead of it, and fails on another data
// frame.
func readPayload(t *testing.T, body io.Reader, payload string) *Frame {
	t.Helper()
	for range 16 {
		f := readFrame(t, body)
		if len(f.Payload) == 0 {
			continue
		}
		if string(f.Payload) != payload {
			t.Fatalf("the stream carried %q, want %q", f.Payload, payload)
		}
		return f
	}
	t.Fatalf("no data frame %q on the stream", payload)
	return nil
}

// TestServeHybridMultiQueue serves two clients on two up queues with two
// HMAC keys: each queue gets its own poller, in the registry under the
// pair's key; a SYN on each queue opens its own conn on that queue, and a
// queue's frames reach only the conn opened from it. The SYN-ACKs go to no
// queue: they wait in the conns' downlinks for the clients' GETs.
func TestServeHybridMultiQueue(t *testing.T) {
	cfg := hybridServerConfig(btKeys[0], btKeys[1])
	fake, http, l, serverConns := serveHybridFor(t, cfg)
	if len(l.pollers) != 2 || l.pollers[0] != registeredPoller(hybridQueueURL(0)) || l.pollers[1] != registeredPoller(hybridQueueURL(1)) {
		t.Fatalf("the listener has %d poller(s), want one per up queue, each the registry's", len(l.pollers))
	}
	keys := l.keys()
	if len(keys) != 2 || !bytes.Equal(keys[0], btKeys[0]) || !bytes.Equal(keys[1], btKeys[1]) {
		t.Fatalf("keys %x, want the up queues' HMAC keys in order", keys)
	}
	if got := http.opened.Load(); got != 1 {
		t.Fatalf("the download stream listener was opened %d time(s), want 1", got)
	}

	a, b := testID(0x30), testID(0x31)
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, "hello-a"))
	sendFrame(t, fake, hybridQueueURL(1), clientSyn(b, "hello-b"))
	conns := waitServerConns(t, serverConns, 2)
	ca, cb := conns[a], conns[b]
	if ca == nil || cb == nil {
		t.Fatalf("conns opened: %s, want %x and %x", idsOf(conns), a[:4], b[:4])
	}

	// Each queue's frames reach the conn opened from it.
	sendFrame(t, fake, hybridQueueURL(0), dataFrame(a, DirClientToServer, 7, []byte("world-a")))
	sendFrame(t, fake, hybridQueueURL(1), dataFrame(b, DirClientToServer, 7, []byte("world-b")))
	for _, c := range []struct {
		conn *Conn
		want string
	}{{ca, "hello-aworld-a"}, {cb, "hello-bworld-b"}} {
		if got := string(readN(t, c.conn, len(c.want), 3*time.Second)); got != c.want {
			t.Fatalf("conn %x read %q, want %q", c.conn.id[:4], got, c.want)
		}
	}
	// The entries name the queue the SYN came from; the SYN-ACKs sit in the
	// downlinks, unbound, and went to no queue.
	for id, queue := range map[[16]byte]int{a: 0, b: 1} {
		e := l.entry(id)
		if e.keyIdx != queue || e.downlink.bound() {
			t.Fatalf("conn %x is on queue %d bound %v, want queue %d unbound", id[:4], e.keyIdx, e.downlink.bound(), queue)
		}
	}
	waitUntil(t, "both queues drained", func() bool {
		return len(fake.Bodies(hybridQueueURL(0))) == 0 && len(fake.Bodies(hybridQueueURL(1))) == 0
	})
	if l.queues.Down != "" {
		t.Fatalf("a hybrid listener has down queue %q", l.queues.Down)
	}
}

func idsOf(conns map[[16]byte]*Conn) string {
	var s strings.Builder
	for id := range conns {
		fmt.Fprintf(&s, "%x ", id[:4])
	}
	return s.String()
}

// TestServeCrossQueueRefused sends a data frame for conn A on queue 1,
// where conn B lives, and one for B on queue 0: both are dropped with a
// warning naming the conn and both queues, neither reaches its conn, and
// each conn still takes its own queue's frames.
func TestServeCrossQueueRefused(t *testing.T) {
	warns := recordWarnings(t)
	cfg := hybridServerConfig(btKeys[0], btKeys[1])
	fake, _, l, serverConns := serveHybridFor(t, cfg)
	a, b := testID(0x40), testID(0x41)
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, ""))
	sendFrame(t, fake, hybridQueueURL(1), clientSyn(b, ""))
	conns := waitServerConns(t, serverConns, 2)
	ca, cb := conns[a], conns[b]

	sendFrame(t, fake, hybridQueueURL(1), dataFrame(a, DirClientToServer, 0, []byte("cross")))
	sendFrame(t, fake, hybridQueueURL(0), dataFrame(b, DirClientToServer, 0, []byte("cross")))
	waitUntil(t, "both cross-queue frames deleted", func() bool {
		return len(fake.Bodies(hybridQueueURL(0))) == 0 && len(fake.Bodies(hybridQueueURL(1))) == 0
	})
	for _, c := range []struct {
		id    [16]byte
		conn  *Conn
		queue int // the queue the frame arrived on
		lives int // the queue the conn is on
	}{{a, ca, 1, 0}, {b, cb, 0, 1}} {
		want := "dropped a frame of conn " + connIDTag(c.id) + " that arrived on queue " + strconv.Itoa(c.queue) +
			": the conn is on queue " + strconv.Itoa(c.lives)
		if got := warns.count(want); got != 1 {
			t.Errorf("%d warning(s) %q, want 1", got, want)
		}
		if st := c.conn.Stats(); st.BytesIn != 0 || st.FramesIn != 1 {
			t.Errorf("conn %x took %d byte(s) in %d frame(s), want only its SYN", c.id[:4], st.BytesIn, st.FramesIn)
		}
	}
	if got := snapshotCounts(l); got.pending != 0 {
		t.Fatalf("%d pre-SYN hold(s) left by cross-queue frames, want none", got.pending)
	}

	// Each conn still takes its own queue's frames.
	sendFrame(t, fake, hybridQueueURL(0), dataFrame(a, DirClientToServer, 0, []byte("cross")))
	if got := string(readN(t, ca, 5, 2*time.Second)); got != "cross" {
		t.Fatalf("conn %x read %q from its own queue, want %q", a[:4], got, "cross")
	}

	// A SYN of a live conn from another queue is refused the same way: no
	// second conn opens on that queue and the entry stays where it is.
	sendFrame(t, fake, hybridQueueURL(1), clientSyn(a, ""))
	waitUntil(t, "the cross-queue SYN deleted", func() bool { return len(fake.Bodies(hybridQueueURL(1))) == 0 })
	if got := warns.count("dropped a SYN of conn " + connIDTag(a) + " that arrived on queue 1: the conn is on queue 0"); got != 1 {
		t.Fatalf("%d cross-queue SYN warning(s), want 1", got)
	}
	select {
	case c := <-serverConns:
		t.Fatalf("a cross-queue SYN opened a second conn: %v", c)
	default:
	}
	if e := l.entry(a); e.keyIdx != 0 || e.conn != ca {
		t.Fatalf("conn %x is on queue %d after a cross-queue SYN, want queue 0 and the same conn", a[:4], e.keyIdx)
	}

	// A frame for a conn nobody opened is nobody's to refuse yet: it is
	// held for a SYN like any pre-SYN frame, whatever queue it came on.
	c := testID(0x42)
	sendFrame(t, fake, hybridQueueURL(1), dataFrame(c, DirClientToServer, 0, []byte("early")))
	waitUntil(t, "the unknown conn's frame held", func() bool {
		frames, _ := pendingSnapshot(l, c)
		return len(frames) == 1
	})
	if got := warns.count("dropped a frame of conn " + connIDTag(c)); got != 0 {
		t.Fatalf("%d refusal warning(s) for a conn that does not live, want none", got)
	}
}

// TestServeSynAckOnBind is the SYN-first flow through the real download
// stream listener on loopback: the SYN opens the conn and its SYN-ACK is
// held in the downlink, on no queue; a verified GET binds the stream and
// the held SYN-ACK is its first frame, then whatever the conn writes. Addr
// names the stream listener. The client going away ends the stream.
func TestServeSynAckOnBind(t *testing.T) {
	logs := recordInfo(t)
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := hybridServerConfig(btKeys[0])
	port := freeTCPPort(t)
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), xnet.LocalHostIP, xnet.Port(port), streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	l := listener.(*Listener)
	if got, want := l.Addr().String(), fmt.Sprintf("127.0.0.1:%d", port); got != want {
		t.Fatalf("Addr %q, want the download stream listener's %q", got, want)
	}

	a := testID(0x50)
	tok := mustToken(t, btKeys[0], a)
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, ""))
	ca := waitConn(t, serverConns).(*Conn)
	e := l.entry(a)
	waitUntil(t, "the SYN claimed", func() bool { return len(fake.Bodies(hybridQueueURL(0))) == 0 })
	if e.downlink.bound() {
		t.Fatal("the stream is bound before any GET")
	}

	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d%s", port, bindPath(DefaultPath, tok)))
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	assertStreamHead(t, resp)
	if f := readFrame(t, resp.Body); !f.SYN || f.ConnID != a || f.Dir != DirServerToClient {
		t.Fatalf("first frame %+v, want the held SYN-ACK of the conn", f)
	}
	if !e.downlink.bound() {
		t.Fatal("the stream is not bound after a verified GET")
	}
	t.Logf("captured %s", waitBindLine(t, logs, a))
	if _, err := ca.Write([]byte("down")); err != nil {
		t.Fatalf("server conn write: %v", err)
	}
	if f := readPayload(t, resp.Body, "down"); f.Off != 0 || f.ConnID != a {
		t.Fatalf("data frame %+v after the bind, want conn %x at off 0", f, a[:4])
	}
	// The client goes away: the handler returns and closes the downlink.
	resp.Body.Close()
	dlWaitClosed(t, e.downlink)
}

// TestServeGetFirstBindsHeld is the GET-first flow through the real
// download stream listener: the GET is answered 200 at once and held, the
// conn's pre-SYN frames are held like the pair's, and the SYN binds the
// held stream — the SYN-ACK is the stream's first frame, the held payload
// reaches the conn in order, and the bind is logged for the conn's queue.
func TestServeGetFirstBindsHeld(t *testing.T) {
	logs := recordInfo(t)
	fake := NewFakeQueue()
	swapSeams(t, fake)
	cfg := hybridServerConfig(btKeys[0])
	port := freeTCPPort(t)
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), xnet.LocalHostIP, xnet.Port(port), streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	l := listener.(*Listener)

	a := testID(0x51)
	tok := mustToken(t, btKeys[0], a)
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d%s", port, bindPath(DefaultPath, tok)))
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	assertStreamHead(t, resp)
	waitUntil(t, "the GET held for its SYN", func() bool { return snapshotCounts(l).held == 1 })

	sendFrame(t, fake, hybridQueueURL(0), dataFrame(a, DirClientToServer, 0, []byte("held-0")))
	sendFrame(t, fake, hybridQueueURL(0), dataFrame(a, DirClientToServer, 6, []byte("held-1")))
	waitUntil(t, "the two pre-SYN frames held", func() bool {
		frames, _ := pendingSnapshot(l, a)
		return len(frames) == 2
	})

	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, ""))
	ca := waitConn(t, serverConns).(*Conn)
	if f := readFrame(t, resp.Body); !f.SYN || f.ConnID != a {
		t.Fatalf("first frame %+v, want the SYN-ACK of the bound held stream", f)
	}
	if got := string(readN(t, ca, 12, 3*time.Second)); got != "held-0held-1" {
		t.Fatalf("the held frames arrived as %q, want %q", got, "held-0held-1")
	}
	t.Logf("captured %s", waitBindLine(t, logs, a))
	if got := snapshotCounts(l); got.held != 0 || got.pending != 0 {
		t.Fatalf("%d held GET(s) and %d pre-SYN hold(s) left after the SYN, want none", got.held, got.pending)
	}
	// What the conn writes later follows on the stream.
	if _, err := ca.Write([]byte("after")); err != nil {
		t.Fatalf("server conn write: %v", err)
	}
	readPayload(t, resp.Body, "after")
	resp.Body.Close()
	dlWaitClosed(t, l.entry(a).downlink)
}

// TestServeDuplicateSynResendsSynAck holds a GET before the SYN, so the
// SYN hands the held GET's handler the conn, and binds the handler's stream
// to it; then it sends the SYN again: the live conn answers with the
// SYN-ACK again through the downlink — the hybrid dialer resends its SYN
// until the SYN-ACK reaches it over the stream — and the repeated SYN's
// payload is ordinary input, as in the pair; no second conn opens.
func TestServeDuplicateSynResendsSynAck(t *testing.T) {
	cfg := hybridServerConfig(btKeys[0])
	fake, _, l, serverConns := serveHybridFor(t, cfg)
	a := testID(0x52)
	hs, _, refused := l.holdGet(a, 0, mustToken(t, btKeys[0], a))
	if refused != holdOK {
		t.Fatalf("holdGet refused a GET with room: %v", refused)
	}
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, ""))
	waitConn(t, serverConns)
	// The SYN hands the held GET its conn; the handler binds the stream.
	var e *connEntry
	select {
	case e = <-hs.bound:
	case <-time.After(5 * time.Second):
		t.Fatal("the SYN did not hand the held GET its conn")
	}
	w := newDlWriter()
	if err := e.downlink.bind(w); err != nil {
		t.Fatalf("binding the held stream: %v", err)
	}
	waitUntil(t, "the SYN-ACK on the held stream", func() bool {
		writes, _ := w.snapshot()
		return len(writes) >= 1
	})

	ca := l.entry(a).conn
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, "dup"))
	if got := string(readN(t, ca, 3, 2*time.Second)); got != "dup" {
		t.Fatalf("the repeated SYN's payload arrived as %q, want %q", got, "dup")
	}
	waitUntil(t, "the repeated SYN's SYN-ACK on the stream", func() bool {
		writes, _ := w.snapshot()
		return len(writes) >= 2
	})
	synAcks := 0
	for _, f := range decodeWrites(t, w) {
		if f.SYN {
			synAcks++
		}
	}
	if synAcks != 2 {
		t.Fatalf("%d SYN-ACK(s) on the stream, want one per SYN", synAcks)
	}
	select {
	case c := <-serverConns:
		t.Fatalf("the repeated SYN opened a second conn: %v", c)
	default:
	}
	// The bind line itself is the handler's to log: see TestServeGetFirstBindsHeld.
}

// TestServeUnboundCap sends one SYN over the cap with no GET behind any:
// the first unboundCap conns open and reach the handler, the next SYN is
// dropped with one warning and no conn, and once a stream binds the dropped
// SYN is admitted when it comes again.
func TestServeUnboundCap(t *testing.T) {
	warns := recordWarnings(t)
	cfg := hybridServerConfig(btKeys[0])
	fake, _, l, serverConns := serveHybridFor(t, cfg)
	ids := make([][16]byte, unboundCap+1)
	for i := range ids {
		ids[i] = testID(byte(0x60 + i))
		sendFrame(t, fake, hybridQueueURL(0), clientSyn(ids[i], ""))
	}
	waitUntil(t, "every SYN claimed", func() bool { return len(fake.Bodies(hybridQueueURL(0))) == 0 })
	waitUntil(t, "the admitted conns in the registry", func() bool { return snapshotCounts(l).conns == unboundCap })
	opened := waitServerConns(t, serverConns, unboundCap)
	var dropped [16]byte
	for _, id := range ids {
		if opened[id] == nil {
			dropped = id
		}
	}
	if got := warns.count("dropped the SYN of conn " + connIDTag(dropped) + ": " + strconv.Itoa(unboundCap) +
		" conn(s) of this listener already wait for a download stream"); got != 1 {
		t.Fatalf("%d cap warning(s) for conn %x, want 1", got, dropped[:4])
	}

	// A stream binding frees room: the dropped SYN is admitted again.
	if err := l.entry(ids[0]).downlink.bind(newDlWriter()); err != nil {
		t.Fatalf("bind: %v", err)
	}
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(dropped, ""))
	waitConn(t, serverConns)
	waitUntil(t, "the dropped SYN admitted after a bind", func() bool {
		got := snapshotCounts(l)
		return got.conns == unboundCap+1 && got.unbound == unboundCap
	})
}

// TestServeUnboundScanLockFree binds the stream of a conn the unbound set
// still lists and stalls a write on it: the downlink's mutex stays held by
// the write for as long as the client reads. A SYN on another queue scans
// the unbound set before its admission and must not wait on that mutex:
// the SYN is admitted while the write is still stalled, and the stalled
// stream carries its frame once the client reads. Under -race.
func TestServeUnboundScanLockFree(t *testing.T) {
	cfg := hybridServerConfig(btKeys[0], btKeys[1])
	fake, _, l, serverConns := serveHybridFor(t, cfg)
	a := testID(0x90)
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, ""))
	ca := waitConn(t, serverConns).(*Conn)
	waitUntil(t, "the SYN claimed", func() bool { return len(fake.Bodies(hybridQueueURL(0))) == 0 })
	e := l.entry(a)
	w := newDlWriter()
	if err := e.downlink.bind(w); err != nil {
		t.Fatalf("bind: %v", err)
	}
	release := w.blockWrites()
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	if _, err := ca.Write([]byte("stalled")); err != nil {
		t.Fatalf("server conn write: %v", err)
	}
	// The write is inside the downlink now, holding its mutex until released.
	dlWaitEntered(t, w)

	// A SYN on the other queue scans the unbound set, sees A bound, and is
	// admitted at once: the scan never waits for A's write.
	b := testID(0x91)
	sendFrame(t, fake, hybridQueueURL(1), clientSyn(b, ""))
	cb := waitConn(t, serverConns).(*Conn)
	if cb.id != b {
		t.Fatalf("the SYN on queue 1 opened conn %x, want %x", cb.id[:4], b[:4])
	}
	if got := snapshotCounts(l); got.conns != 2 || got.unbound != 1 {
		t.Fatalf("%d conn(s) and %d unbound after the scan, want 2 conns with A pruned and B alone unbound", got.conns, got.unbound)
	}
	if eb := l.entry(b); eb.keyIdx != 1 {
		t.Fatalf("conn %x opened on queue %d, want queue 1", b[:4], eb.keyIdx)
	}
	unblock()
	waitUntil(t, "the stalled frame written after the release", func() bool {
		writes, _ := w.snapshot()
		return len(writes) >= 2
	})
	frames := decodeWrites(t, w)
	if string(frames[1].Payload) != "stalled" {
		t.Fatalf("the stalled stream carried %+v, want the data frame", frames[1])
	}
}

// TestServeDropEndsDownlink ends the grace of two conns, one whose stream
// was never bound and one bound: drop ends the unbound downlink with its
// registry entry — no handler holds it, so nobody else would — and leaves
// the bound one to its handler: a bound stream ends by the client's going,
// never by the server's grace, so a clean close stays clean on the client.
func TestServeDropEndsDownlink(t *testing.T) {
	cfg := hybridServerConfig(btKeys[0])
	fake, _, l, serverConns := serveHybridFor(t, cfg)
	a, b := testID(0xA0), testID(0xA1)
	for _, id := range [][16]byte{a, b} {
		sendFrame(t, fake, hybridQueueURL(0), clientSyn(id, ""))
	}
	waitServerConns(t, serverConns, 2)
	ea, eb := l.entry(a), l.entry(b)
	if err := eb.downlink.bind(newDlWriter()); err != nil {
		t.Fatalf("bind: %v", err)
	}
	dlAssertOpen(t, ea.downlink, "before the drop")
	dlAssertOpen(t, eb.downlink, "before the drop")
	l.drop(a)
	l.drop(b)
	dlWaitClosed(t, ea.downlink)
	dlAssertOpen(t, eb.downlink, "after the drop: a bound stream is its handler's to end")
	if l.entry(a) != nil || l.entry(b) != nil {
		t.Fatal("a dropped conn is still in the registry")
	}
	if got := snapshotCounts(l); got.conns != 0 || got.unbound != 0 {
		t.Fatalf("%d conn(s) and %d unbound after the drops, want none", got.conns, got.unbound)
	}
}

// TestServeHybridCloseDuringSyn races Close against a burst of SYNs on
// both queues and of GETs held ahead of them: whichever side wins per
// conn, Close leaves no poller in the registry, no loop running and every
// table empty, and the stream listener's closer ran once; under -race.
func TestServeHybridCloseDuringSyn(t *testing.T) {
	cfg := hybridServerConfig(btKeys[0], btKeys[1])
	fake := NewFakeQueue()
	swapSeams(t, fake)
	http := swapOpenHTTP(t)
	serverConns := make(chan stat.Connection, 8*unboundCap)
	listener, err := Serve(context.Background(), xnet.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	l := listener.(*Listener)
	type syn struct {
		queue int
		body  string
	}
	syns := make([]syn, 0, 2*unboundCap)
	for i := range 2 * unboundCap {
		body, err := Encode(clientSyn(testID(byte(0x80+i/2)), ""))
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		syns = append(syns, syn{queue: i % 2, body: body})
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for _, s := range syns {
			if err := fake.SendMessage(context.Background(), hybridQueueURL(s.queue), s.body); err != nil {
				t.Errorf("SendMessage: %v", err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range unboundCap {
			l.holdGet(testID(byte(0xC0+i/2)), i%2, BindToken{})
		}
	}()
	go func() {
		defer wg.Done()
		listener.Close()
	}()
	wg.Wait()

	if got := http.closes.Load(); got != 1 {
		t.Fatalf("the download stream listener's closer ran %d time(s), want 1", got)
	}
	waitUntil(t, "the registry empty", func() bool { return registryLen() == 0 })
	for i, p := range l.pollers {
		select {
		case <-p.done:
		default:
			t.Fatalf("released poller %d's loop is still running", i)
		}
	}
	if got := snapshotCounts(l); got != (listenerCounts{}) {
		t.Fatalf("tables left after Close: %+v", got)
	}
	for {
		select {
		case c := <-serverConns:
			c.Close()
		default:
			return
		}
	}
}

// TestServeHeldGetCap holds heldGETCap GETs ahead of their SYNs; the next
// one is refused with holdCap, a hold its handler releases frees room and
// only its own — a wrong token releases nothing, and a hold the SYN took
// is nobody's to release — a SYN of another queue ends the hold it
// consumes, Close ends the wait of every hold left, and a closed listener
// holds nothing.
func TestServeHeldGetCap(t *testing.T) {
	cfg := hybridServerConfig(btKeys[0], btKeys[1])
	fake, _, l, serverConns := serveHybridFor(t, cfg)
	for i := 0; i < heldGETCap; i++ {
		if _, _, refused := l.holdGet(testID(byte(0x10+i)), 0, BindToken{}); refused != holdOK {
			t.Fatalf("holdGet refused GET %d with room: %v", i, refused)
		}
	}
	if _, _, refused := l.holdGet(testID(0x7F), 0, BindToken{}); refused != holdCap {
		t.Fatalf("a GET over the cap was refused with %v, want holdCap", refused)
	}
	if got := snapshotCounts(l).held; got != heldGETCap {
		t.Fatalf("%d GET(s) held, want %d", got, heldGETCap)
	}

	// unhold releases a hold only by its own token.
	tok := mustToken(t, btKeys[0], testID(0x10))
	l.unhold(testID(0x10), tok) // the hold of 0x10 is BindToken{}'s, not tok's
	if got := snapshotCounts(l).held; got != heldGETCap {
		t.Fatalf("a wrong token released a hold: %d held, want %d", got, heldGETCap)
	}
	l.unhold(testID(0x10), BindToken{})
	if got := snapshotCounts(l).held; got != heldGETCap-1 {
		t.Fatalf("%d held after the release, want %d", got, heldGETCap-1)
	}
	// The freed slot is taken again, and a hold consumed by a SYN of another
	// queue ends for its handler instead of lingering.
	id, tok := testID(0x7E), mustToken(t, btKeys[0], testID(0x7E))
	hs, _, refused := l.holdGet(id, 0, tok) // queue 0's key, room for one
	if refused != holdOK {
		t.Fatalf("holdGet refused a GET with room after a release: %v", refused)
	}
	sendFrame(t, fake, hybridQueueURL(1), clientSyn(id, ""))
	waitConn(t, serverConns)
	select {
	case e, ok := <-hs.bound:
		if ok {
			t.Fatalf("a SYN of another queue handed the held GET conn %x", e.conn.id[:4])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the SYN of another queue did not end the hold it consumed")
	}
	if got := snapshotCounts(l).held; got != heldGETCap-1 {
		t.Fatalf("%d held after the consumed hold, want %d", got, heldGETCap-1)
	}
	l.unhold(id, tok) // gone with the SYN: nothing to release, nothing closed twice
	if got := snapshotCounts(l).held; got != heldGETCap-1 {
		t.Fatalf("%d held after unholding a consumed hold, want %d", got, heldGETCap-1)
	}

	// Close ends the wait of every held GET: its channel closes, and the
	// listener holds nothing from now on.
	kept, _, refused := l.holdGet(testID(0x7C), 0, BindToken{})
	if refused != holdOK {
		t.Fatalf("holdGet refused a GET with room: %v", refused)
	}
	l.Close()
	select {
	case _, ok := <-kept.bound:
		if ok {
			t.Fatal("Close handed a held GET a conn instead of ending its wait")
		}
	default:
		t.Fatal("Close left a held GET's channel open")
	}
	if _, _, refused := l.holdGet(testID(0x7D), 0, BindToken{}); refused != holdClosed {
		t.Fatalf("a closed listener refused a GET with %v, want holdClosed", refused)
	}
}

// TestServeHybridServeContextCancel cancels the Serve context right after
// the listener is up: xray cancels it freely, so the listener must outlive
// it — a SYN still opens its conn, and Close still tears everything down.
func TestServeHybridServeContextCancel(t *testing.T) {
	cfg := hybridServerConfig(btKeys[0])
	fake := NewFakeQueue()
	swapSeams(t, fake)
	http := swapOpenHTTP(t)
	ctx, cancel := context.WithCancel(context.Background())
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(ctx, xnet.LocalHostIP, 443, streamSettingsOf(cfg), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	cancel()

	a := testID(0x53)
	sendFrame(t, fake, hybridQueueURL(0), clientSyn(a, "late"))
	ca := waitConn(t, serverConns).(*Conn)
	if got := string(readN(t, ca, 4, 2*time.Second)); got != "late" {
		t.Fatalf("conn %x read %q after the Serve context was cancelled, want %q", a[:4], got, "late")
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := http.closes.Load(); got != 1 {
		t.Fatalf("the download stream listener's closer ran %d time(s), want 1", got)
	}
	waitUntil(t, "the registry empty", func() bool { return registryLen() == 0 })
}

// TestServeHybridClientConfigRejected serves a hybrid client config — up
// with hmac_key, no down, the dialer's form — and gets an error before
// anything starts: no poller, no receive, no stream listener.
func TestServeHybridClientConfigRejected(t *testing.T) {
	fake := NewFakeQueue()
	swapSeams(t, fake)
	http := swapOpenHTTP(t)
	cfg := &Config{Up: "fake://up", HmacKey: "k", Provision: ProvisionOff}
	listener, err := Serve(context.Background(), xnet.LocalHostIP, 443, streamSettingsOf(cfg), func(stat.Connection) {})
	if err == nil || !strings.Contains(err.Error(), "hybrid client") {
		t.Fatalf("Serve with a hybrid client config: listener %v, err %v; want the hybrid client error", listener, err)
	}
	if listener != nil {
		t.Fatal("Serve returned a listener for a hybrid client config")
	}
	if registryLen() != 0 || fake.ReceiveCalls() != 0 || http.opened.Load() != 0 {
		t.Fatalf("registry %d, receives %d, stream listener opened %d time(s); want nothing started",
			registryLen(), fake.ReceiveCalls(), http.opened.Load())
	}
}
