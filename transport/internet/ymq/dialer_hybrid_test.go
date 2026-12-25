// The hybrid Dial against a real hybrid listener: the listener's up queue
// is the fake queue, its download stream listener a loopback TCP server
// behind the OpenHTTP seam, and the client dials the port it bound with the
// hybrid client form of the config, without TLS.
package ymq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// sendRecord is one plain send through the hook queue — a SYN, a resent SYN
// or an RST — decoded, with its time and whether the queue lost it.
type sendRecord struct {
	frame   *Frame
	at      time.Time
	dropped bool
}

// hookQueue is the fake queue of the hybrid dialer tests with the hooks the
// dial needs, synchronized because the dialer's goroutines send while the
// test arms them: on request the next plain send (a SYN or an RST) or the
// next batch (data) is lost — the call succeeds and the queue stays empty,
// which is what a lost message looks like to the sender —; the first plain
// send can be held on a gate the test opens later, so the GET reaches the
// listener before the SYN; and every plain send is recorded with its time.
type hookQueue struct {
	*FakeQueue
	dropSend  atomic.Bool
	dropBatch atomic.Bool
	// hold makes the first plain send wait on gate; set before the dial.
	hold    atomic.Bool
	gate    chan struct{}
	release sync.Once

	t0      time.Time
	mu      sync.Mutex
	records []sendRecord
}

func newHookQueue(fake *FakeQueue) *hookQueue {
	return &hookQueue{FakeQueue: fake, gate: make(chan struct{}), t0: time.Now()}
}

// holdFirstSend makes the next plain send wait for openGate. Call it before
// the dial starts.
func (q *hookQueue) holdFirstSend() {
	q.hold.Store(true)
}

// SendMessage implements QueueClient: gated and droppable, and recorded.
func (q *hookQueue) SendMessage(ctx context.Context, queueURL, body string) error {
	at := time.Now()
	if q.hold.CompareAndSwap(true, false) {
		select {
		case <-q.gate:
		case <-ctx.Done():
		}
	}
	dropped := q.dropSend.CompareAndSwap(true, false)
	if !dropped {
		if err := q.FakeQueue.SendMessage(ctx, queueURL, body); err != nil {
			return err
		}
	}
	f, _ := Decode(body)
	q.mu.Lock()
	q.records = append(q.records, sendRecord{frame: f, at: at, dropped: dropped})
	q.mu.Unlock()
	return nil
}

// SendMessageBatch implements QueueClient: droppable.
func (q *hookQueue) SendMessageBatch(ctx context.Context, queueURL string, bodies []string) error {
	if q.dropBatch.CompareAndSwap(true, false) {
		return nil
	}
	return q.FakeQueue.SendMessageBatch(ctx, queueURL, bodies)
}

// openGate lets the held send through, once.
func (q *hookQueue) openGate() {
	q.release.Do(func() { close(q.gate) })
}

func (q *hookQueue) sends(keep func(*Frame) bool) []sendRecord {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []sendRecord
	for _, r := range q.records {
		if r.frame != nil && keep(r.frame) {
			out = append(out, r)
		}
	}
	return out
}

func (q *hookQueue) synSends() []sendRecord {
	return q.sends(func(f *Frame) bool { return f.SYN })
}

func (q *hookQueue) rsts() []sendRecord {
	return q.sends(func(f *Frame) bool { return f.RST })
}

// describeSends renders sends for a failure message.
func (q *hookQueue) describeSends(sends []sendRecord) string {
	var s strings.Builder
	for _, r := range sends {
		fmt.Fprintf(&s, "[syn=%v rst=%v at +%v dropped=%v] ", r.frame.SYN, r.frame.RST,
			r.at.Sub(q.t0).Round(time.Millisecond), r.dropped)
	}
	return s.String()
}

// loopbackHTTP is the OpenHTTP seam of the hybrid dialer tests: it serves
// the hub's handler from a loopback TCP listener with no TLS — the real
// openHTTP on a loopback address, minus the fixed port — and records the
// port it bound, so the client dials that.
type loopbackHTTP struct {
	port atomic.Int32
}

func swapOpenHTTPLoopback(t *testing.T) *loopbackHTTP {
	t.Helper()
	h := &loopbackHTTP{}
	old := OpenHTTP
	OpenHTTP = func(ctx context.Context, _ xnet.Address, _ xnet.Port, ss *internet.MemoryStreamConfig, src bindSource) (io.Closer, error) {
		cfg, err := streamConfig(ss)
		if err != nil {
			return nil, err
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		h.port.Store(int32(ln.Addr().(*net.TCPAddr).Port))
		protocols := new(http.Protocols)
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		server := &http.Server{
			Handler:           newHTTPHub(src, cfg, ctx),
			ReadHeaderTimeout: 4 * time.Second,
			Protocols:         protocols,
		}
		go func() { _ = server.Serve(ln) }()
		return &httpCloser{server: server}, nil
	}
	t.Cleanup(func() { OpenHTTP = old })
	return h
}

// hybridRig is a hybrid listener on the fake queue with its download stream
// listener on loopback, and what its client dials with.
type hybridRig struct {
	queue       *hookQueue
	listener    *Listener
	serverConns chan stat.Connection
	dest        xnet.Destination
}

// serveHybridLoopback stands the hybrid listener up on the fake queue, one
// up queue signed with key, its download stream listener on a loopback port
// behind the OpenHTTP seam; the conns the handler receives land on
// serverConns, and the client dials dest. The listener is closed at
// cleanup, before a held send is let through.
func serveHybridLoopback(t *testing.T, key []byte) *hybridRig {
	t.Helper()
	queue := newHookQueue(NewFakeQueue())
	swapSeams(t, queue)
	t.Cleanup(queue.openGate)
	http := swapOpenHTTPLoopback(t)
	serverConns := make(chan stat.Connection, 8)
	listener, err := Serve(context.Background(), xnet.LocalHostIP, 443, streamSettingsOf(hybridServerConfig(key)), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	port := http.port.Load()
	if port == 0 {
		t.Fatal("the download stream listener bound no port")
	}
	return &hybridRig{
		queue:       queue,
		listener:    listener.(*Listener),
		serverConns: serverConns,
		dest:        xnet.TCPDestination(xnet.LocalHostIP, xnet.Port(port)),
	}
}

// dial dials rig with the hybrid client config cfg and returns the conn,
// closed at cleanup.
func (r *hybridRig) dial(t *testing.T, ctx context.Context, cfg *Config) *hybridDialConn {
	t.Helper()
	conn, err := Dial(ctx, r.dest, streamSettingsOf(cfg))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	hc, ok := conn.(*hybridDialConn)
	if !ok {
		t.Fatalf("Dial returned a %T, want a *hybridDialConn", conn)
	}
	t.Cleanup(func() { hc.Close() })
	return hc
}

// hybridClientConfig is the dialer's form: one up queue by URL, signed with
// the listener's key for that queue; provision off, so no admin call is
// made; the transport knobs of transportConfig and a short ack timeout, so
// the SYN resend and the uplink retransmission come quickly.
func hybridClientConfig(key []byte) *Config {
	cfg := transportConfig()
	cfg.Up, cfg.Down = hybridQueueURL(0), ""
	cfg.HmacKey = string(key)
	cfg.AckTimeoutMs = 100
	return cfg
}

// hybridDialResult is one Dial's outcome on a channel.
type hybridDialResult struct {
	conn *hybridDialConn
	err  error
}

// waitDial waits for the dial on ch, bounded.
func waitDial(t *testing.T, ch chan hybridDialResult) *hybridDialConn {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("Dial: %v", r.err)
		}
		t.Cleanup(func() { r.conn.Close() })
		return r.conn
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the dial")
		return nil
	}
}

// settleGoroutines waits, for at most bound, until no more than baseline
// goroutines are alive: the conn goroutines end after connGrace.
func settleGoroutines(t *testing.T, baseline int, bound time.Duration) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines alive, want at most the baseline %d", runtime.NumGoroutine(), baseline)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitStreamEnded waits, for at most bound, for the downlink of a closed
// client conn to close: the stream ends when the client conn is done, one
// grace period after everything it sent was acknowledged.
func waitStreamEnded(t *testing.T, d *downlink, bound time.Duration) {
	t.Helper()
	select {
	case <-d.closed():
	case <-time.After(bound):
		t.Fatal("the client's stream did not end after its Close")
	}
}

// assertBound checks that the server opened conn id on queue 0 with its
// download stream bound, and returns the entry.
func assertBound(t *testing.T, l *Listener, id [16]byte) *connEntry {
	t.Helper()
	e := l.entry(id)
	if e == nil {
		t.Fatalf("conn %x is not in the listener's registry", id[:4])
	}
	if e.keyIdx != 0 || !e.downlink.bound() {
		t.Fatalf("conn %x is on queue %d with its stream bound %v, want queue 0 and a bound stream", id[:4], e.keyIdx, e.downlink.bound())
	}
	return e
}

// TestHybridDialRoundTrip dials the hybrid listener: the SYN opens the
// server conn through the queue, the GET binds the conn's download stream
// and the SYN-ACK on the stream ends the dial. The uplink is acknowledged
// over the stream; a data frame the queue loses is retransmitted and
// delivered; the server's echo comes back over the stream. The client
// builds no poller: the registry holds the listener's alone.
func TestHybridDialRoundTrip(t *testing.T) {
	rig := serveHybridLoopback(t, btKeys[0])
	conn := rig.dial(t, context.Background(), hybridClientConfig(btKeys[0]))
	sconn := waitConn(t, rig.serverConns).(*Conn)
	if sconn.id != conn.id {
		t.Fatalf("the server opened conn %x, the dial's SYN was for %x", sconn.id[:4], conn.id[:4])
	}
	assertBound(t, rig.listener, conn.id)
	if got := registryLen(); got != 1 {
		t.Fatalf("%d pollers registered after a hybrid dial, want the listener's alone", got)
	}

	// The first segment goes through the queue and its ACK comes back on
	// the stream.
	a := payloadOf(t, 4096, 0x10)
	if _, err := conn.Write(a); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := readN(t, sconn, len(a), 5*time.Second); !bytes.Equal(got, a) {
		t.Fatal("the first segment did not arrive whole")
	}
	waitUntil(t, "the ACK of the first segment on the stream", func() bool { return conn.Stats().AcksIn >= 1 })

	// The queue loses the second segment: the retransmit timer sends it
	// again, and the server reads it — the only way it could arrive.
	b := payloadOf(t, 4096, 0x20)
	rig.queue.dropBatch.Store(true)
	if _, err := conn.Write(b); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := readN(t, sconn, len(b), 5*time.Second); !bytes.Equal(got, b) {
		t.Fatal("the lost segment was not retransmitted")
	}
	// The retransmit counter moves once the resend returned, which the
	// fake queue's instant delivery can outrun.
	waitUntil(t, "the retransmission counted", func() bool { return conn.Stats().Retransmits >= 1 })

	// The other direction: the server's echo travels on the stream.
	c := payloadOf(t, 8192, 0x30)
	if _, err := conn.Write(c); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := readN(t, sconn, len(c), 5*time.Second); !bytes.Equal(got, c) {
		t.Fatal("the third segment did not arrive whole")
	}
	want := append(append(append([]byte{}, a...), b...), c...)
	if _, err := sconn.Write(want); err != nil {
		t.Fatalf("server conn write: %v", err)
	}
	if got := readN(t, conn.Conn, len(want), 5*time.Second); !bytes.Equal(got, want) {
		t.Fatal("the echo over the stream differs from what was sent")
	}
	waitUntil(t, "every uplink frame acknowledged", func() bool { return conn.Stats().Unacked == 0 })
	// The server coalesces ACKs within AckCoalesceMs, so how many came is
	// not fixed; that they came, and covered everything, is.
	if st := conn.Stats(); st.AcksIn < 1 {
		t.Fatalf("%d ACKs came on the stream, want at least one", st.AcksIn)
	}
}

// TestHybridDialNon200 dials with a key no up queue of the listener has:
// the GET is answered 404 before anything binds, the dial fails naming the
// status well within the SYN-ACK timeout, the RST for the conn the SYN
// opened is on the queue and tears the server conn down, and once the
// listener is closed no goroutine of the dial or the listener is left.
func TestHybridDialNon200(t *testing.T) {
	baseline := runtime.NumGoroutine()
	rig := serveHybridLoopback(t, btKeys[0])
	oldTimeout := synAckTimeout
	synAckTimeout = 5 * time.Second
	t.Cleanup(func() { synAckTimeout = oldTimeout })

	started := time.Now()
	got, err := Dial(context.Background(), rig.dest, streamSettingsOf(hybridClientConfig(btKeys[1])))
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("Dial with a key no up queue has: conn %v, err %v; want the 404 named", got, err)
	}
	if got != nil {
		t.Fatal("Dial returned a conn on a refused stream")
	}
	// The error is the status, so it came with the listener's answer and
	// not with the handshake's timeout; the bound guards a stall.
	if took := time.Since(started); took >= synAckTimeout {
		t.Fatalf("the refused dial took %v, want its error well within the SYN-ACK timeout %v", took, synAckTimeout)
	}
	// The SYN opened a server conn; the RST ended it.
	sconn := waitConn(t, rig.serverConns).(*Conn)
	readReset(t, sconn, 5*time.Second)
	if rsts := rig.queue.rsts(); len(rsts) != 1 {
		t.Fatalf("%d RST(s) on the up queue, want the one for the conn the SYN opened", len(rsts))
	}
	if got := registryLen(); got != 1 {
		t.Fatalf("%d pollers registered, want the listener's alone", got)
	}
	// The server conn's grace ends and every goroutine of the dial and the
	// closed listener is gone.
	rig.listener.Close()
	settleGoroutines(t, baseline, connGrace+5*time.Second)
	if got := registryLen(); got != 0 {
		t.Fatalf("%d pollers registered after the listener closed", got)
	}
}

// TestHybridDialSynResend loses the first SYN in the queue: the dial sends
// it again after the ack timeout — not before — and the resent SYN binds
// the GET the listener held meanwhile, so the dial completes and the conn
// carries data.
func TestHybridDialSynResend(t *testing.T) {
	rig := serveHybridLoopback(t, btKeys[0])
	cfg := hybridClientConfig(btKeys[0])
	ackTimeout := time.Duration(cfg.AckTimeoutMs) * time.Millisecond
	rig.queue.dropSend.Store(true)

	conn := rig.dial(t, context.Background(), cfg)
	syns := rig.queue.synSends()
	// Further resends are legitimate when the SYN-ACK takes more than one
	// ack timeout to come back under load; the first two tell the story.
	if len(syns) < 2 || !syns[0].dropped || syns[1].dropped {
		t.Fatalf("SYN sends %s, want the first lost and the second delivered", rig.queue.describeSends(syns))
	}
	// The ticker that resends starts after the first send returned, so the
	// second cannot come earlier than one ack timeout after it.
	if gap := syns[1].at.Sub(syns[0].at); gap < ackTimeout {
		t.Fatalf("the SYN was resent %v after the lost one, want at least the ack timeout %v", gap, ackTimeout)
	}
	assertBound(t, rig.listener, conn.id)
	sconn := waitConn(t, rig.serverConns).(*Conn)
	if _, err := conn.Write([]byte("resent")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := string(readN(t, sconn, 6, 5*time.Second)); got != "resent" {
		t.Fatalf("the server read %q, want resent", got)
	}
	if _, err := sconn.Write([]byte("twice")); err != nil {
		t.Fatalf("server conn write: %v", err)
	}
	if got := string(readN(t, conn.Conn, 5, 5*time.Second)); got != "twice" {
		t.Fatalf("the client read %q over the bound stream, want twice", got)
	}
}

// TestHybridDialGetFirst holds the SYN back until the listener has the GET:
// the GET is answered 200 and held, and no conn exists yet; the SYN then
// binds the held stream, whose SYN-ACK completes the dial, and the conn
// carries data both ways.
func TestHybridDialGetFirst(t *testing.T) {
	rig := serveHybridLoopback(t, btKeys[0])
	rig.queue.holdFirstSend()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	dials := make(chan hybridDialResult, 1)
	go func() {
		got, err := Dial(ctx, rig.dest, streamSettingsOf(hybridClientConfig(btKeys[0])))
		if err != nil {
			dials <- hybridDialResult{err: err}
			return
		}
		hc, ok := got.(*hybridDialConn)
		if !ok {
			got.Close()
			dials <- hybridDialResult{err: fmt.Errorf("Dial returned a %T, want a *hybridDialConn", got)}
			return
		}
		dials <- hybridDialResult{conn: hc}
	}()
	waitUntil(t, "the GET held for its SYN", func() bool { return snapshotCounts(rig.listener).held == 1 })
	if got := snapshotCounts(rig.listener); got.conns != 0 || got.unbound != 0 {
		t.Fatalf("listener tables %+v before the SYN, want the held GET alone", got)
	}
	if syns := rig.queue.synSends(); len(syns) != 0 {
		t.Fatalf("%d SYN(s) went out before the gate, want none", len(syns))
	}
	select {
	case r := <-dials:
		t.Fatalf("the dial finished before its SYN went out: %v", r.err)
	default:
	}

	rig.queue.openGate()
	conn := waitDial(t, dials)
	e := assertBound(t, rig.listener, conn.id)
	sconn := waitConn(t, rig.serverConns).(*Conn)
	if _, err := conn.Write([]byte("after the gate")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := string(readN(t, sconn, 14, 5*time.Second)); got != "after the gate" {
		t.Fatalf("the server read %q, want the payload after the gate", got)
	}
	if _, err := sconn.Write([]byte("bound")); err != nil {
		t.Fatalf("server conn write: %v", err)
	}
	if got := string(readN(t, conn.Conn, 5, 5*time.Second)); got != "bound" {
		t.Fatalf("the client read %q over the bound stream, want bound", got)
	}
	// The dial's context is cancelled at cleanup; end the conn here, so
	// the FIN goes out and the stream ends before that cut.
	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitStreamEnded(t, e.downlink, connGrace+3*time.Second)
}

// swapOpenHTTPBlackhole is the OpenHTTP seam of a listener whose download
// stream never answers: it accepts the GET and holds it until the client
// goes away, so the dial sees neither a status nor a SYN-ACK.
func swapOpenHTTPBlackhole(t *testing.T) xnet.Destination {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the black hole: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	old := OpenHTTP
	OpenHTTP = func(ctx context.Context, _ xnet.Address, _ xnet.Port, _ *internet.MemoryStreamConfig, _ bindSource) (io.Closer, error) {
		protocols := new(http.Protocols)
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		server := &http.Server{
			Handler:           http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-ctx.Done() }),
			ReadHeaderTimeout: 4 * time.Second,
			Protocols:         protocols,
		}
		go func() { _ = server.Serve(ln) }()
		return &httpCloser{server: server}, nil
	}
	t.Cleanup(func() { OpenHTTP = old })
	return xnet.TCPDestination(xnet.LocalHostIP, xnet.Port(ln.Addr().(*net.TCPAddr).Port))
}

// TestHybridDialNoSynAck dials a listener whose download stream never
// answers: the SYN opens a server conn but no SYN-ACK can come, and the
// dial fails at the SYN-ACK timeout — ahead of the stream's own header
// timeout — with the RST on the queue, which resets the server conn.
func TestHybridDialNoSynAck(t *testing.T) {
	fake := NewFakeQueue()
	queue := newHookQueue(fake)
	swapSeams(t, queue)
	dest := swapOpenHTTPBlackhole(t)
	oldTimeout := synAckTimeout
	synAckTimeout = 500 * time.Millisecond
	t.Cleanup(func() { synAckTimeout = oldTimeout })
	serverConns := make(chan stat.Connection, 4)
	listener, err := Serve(context.Background(), xnet.LocalHostIP, 443, streamSettingsOf(hybridServerConfig(btKeys[0])), captureConns(serverConns))
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	started := time.Now()
	got, err := Dial(context.Background(), dest, streamSettingsOf(hybridClientConfig(btKeys[0])))
	if err == nil || !strings.Contains(err.Error(), "no SYN-ACK from server within 500ms") {
		t.Fatalf("Dial against a silent stream: conn %v, err %v; want the SYN-ACK timeout error", got, err)
	}
	if took := time.Since(started); took < synAckTimeout || took > 5*time.Second {
		t.Fatalf("the dial failed after %v, want at the SYN-ACK timeout %v and well ahead of the header timeout", took, synAckTimeout)
	}
	if got != nil {
		t.Fatal("Dial returned a conn without a SYN-ACK")
	}
	// The conn the SYN opened is reset by the RST.
	sconn := waitConn(t, serverConns).(*Conn)
	readReset(t, sconn, 5*time.Second)
	if rsts := queue.rsts(); len(rsts) != 1 {
		t.Fatalf("%d RST(s) on the up queue, want the one ending the dial's conn", len(rsts))
	}
}

// TestHybridDialContextCancel cancels the dial's context while its SYN is
// held back — the dial returns an error wrapping context.Canceled at once
// and sends no SYN — and then cancels the context of a live hybrid conn:
// the conn is torn down, its stream ends and the server's handler returns,
// and Close stays idempotent; with the listener closed, every goroutine
// is gone.
func TestHybridDialContextCancel(t *testing.T) {
	baseline := runtime.NumGoroutine()
	rig := serveHybridLoopback(t, btKeys[0])

	rig.queue.holdFirstSend()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	dials := make(chan hybridDialResult, 1)
	go func() {
		_, err := Dial(ctx, rig.dest, streamSettingsOf(hybridClientConfig(btKeys[0])))
		dials <- hybridDialResult{err: err}
	}()
	waitUntil(t, "the GET held for its SYN", func() bool { return snapshotCounts(rig.listener).held == 1 })
	cancel()
	select {
	case r := <-dials:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("the cancelled dial returned %v, want an error wrapping context.Canceled", r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled dial did not return")
	}
	if syns := rig.queue.synSends(); len(syns) != 0 {
		t.Fatalf("%d SYN(s) went out after the cancel, want none", len(syns))
	}
	// The server's hold of the abandoned GET outlives its handler: that is
	// the listener's business (hub.go), recorded here for the evidence.
	t.Logf("listener tables after the cancelled dial: %+v", snapshotCounts(rig.listener))

	liveCtx, cancelLive := context.WithCancel(context.Background())
	t.Cleanup(cancelLive)
	conn := rig.dial(t, liveCtx, hybridClientConfig(btKeys[0]))
	e := assertBound(t, rig.listener, conn.id)
	sconn := waitConn(t, rig.serverConns).(*Conn)
	cancelLive()
	waitUntil(t, "the live conn torn down by its cancelled context", func() bool { return conn.isTorn() })
	dlWaitClosed(t, e.downlink)
	readReset(t, conn.Conn, 2*time.Second)
	if err := conn.Close(); err != nil {
		t.Fatalf("Close after the cancel: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	sconn.Close()
	rig.listener.Close()
	settleGoroutines(t, baseline, connGrace+5*time.Second)
}

// TestHybridDialCloseCancelsStream closes a live hybrid conn: the FIN goes
// out and is acknowledged while the stream stays, so the server app reads
// it to EOF and its own FIN comes back over the stream; once the client
// conn is done the stream ends — the request cancelled, the server's
// handler returns and closes the downlink — and the client conn is torn
// down with it. The server conn ends after its grace; Close is idempotent;
// and once the listener is closed the goroutine count is back at the
// baseline.
func TestHybridDialCloseCancelsStream(t *testing.T) {
	baseline := runtime.NumGoroutine()
	rig := serveHybridLoopback(t, btKeys[0])
	conn := rig.dial(t, context.Background(), hybridClientConfig(btKeys[0]))
	sconn := waitConn(t, rig.serverConns).(*Conn)
	e := assertBound(t, rig.listener, conn.id)
	dlAssertOpen(t, e.downlink, "after the dial")

	payload := payloadOf(t, 4096, 0x50)
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := readN(t, sconn, len(payload), 5*time.Second); !bytes.Equal(got, payload) {
		t.Fatal("the server did not read the payload whole")
	}
	if _, err := sconn.Write(payload); err != nil {
		t.Fatalf("server conn write: %v", err)
	}
	readN(t, conn.Conn, len(payload), 5*time.Second)

	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// The FIN reaches the server first: its reader drains to EOF, and the
	// server app's own FIN comes back over the stream to the client before
	// the stream ends.
	readUntilEOF(t, sconn, 5*time.Second)
	sconn.Close()
	if got := readUntilEOF(t, conn.Conn, 5*time.Second); len(got) != 0 {
		t.Fatalf("%d trailing bytes on the client after the echo", len(got))
	}
	// The client conn is done one grace period after the FIN's ACK: now the
	// request is cancelled, the handler returns, the downlink closes, and
	// the ended stream tears the client conn down (its reader stays at the
	// EOF it already reached). The bound is generous so a loaded runner
	// never turns scheduling delay into a failure; the stream must still
	// end, and the teardown must still happen for the test to pass.
	waitStreamEnded(t, e.downlink, connGrace+15*time.Second)
	waitUntil(t, "the client conn torn down by its ended stream", func() bool { return conn.isTorn() })

	// The server conn is done after its grace, and with the listener
	// closed every goroutine of the dial, the conn and the listener is gone.
	select {
	case <-sconn.Done():
	case <-time.After(connGrace + 15*time.Second):
		t.Fatal("the server conn outlived its grace after the client closed")
	}
	rig.listener.Close()
	settleGoroutines(t, baseline, connGrace+5*time.Second)
	if got := registryLen(); got != 0 {
		t.Fatalf("%d pollers registered after the listener closed", got)
	}
}
