// The listener side of the transport: Serve accepts streams that arrive as
// SYN frames on the UP queue and registers the transport in the internet
// registry, next to the other transports. The queue pair keeps one poller on
// its UP queue and answers on the DOWN queue. The hybrid server polls one up
// queue per client and answers over the download stream each client GETs
// from its HTTP listener (httphub.go): the frames of a conn go through a
// downlink that holds them until the client's GET, verified by a bind token
// signed with the queue's key, binds the stream. Every server conn is
// tracked by id and torn down with the listener.
package ymq

import (
	"context"
	goerrors "errors"
	"io"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
)

func init() {
	common.Must(internet.RegisterTransportDialer(protocolName, Dial))
	common.Must(internet.RegisterTransportListener(protocolName, Serve))
}

// synGrace is how long the listener holds the pre-SYN frames of one conn
// id. The client sends SYN and the stream's first data frames as separate
// queue messages and the queue does not promise their order, so the hub
// can see data of a brand-new conn first; holding it for the grace turns
// that race from a lost stream head (a TLS ClientHello) into a delayed
// delivery. It also bounds the hold's wait and memory: frames nobody
// claims within the grace are dropped.
const synGrace = 3 * time.Second

// synGraceTimeout defaults to synGrace; a var so tests run the grace in
// milliseconds, like synAckTimeout.
var synGraceTimeout = synGrace

// unboundCap bounds the hybrid conns of one listener whose download stream
// is not bound yet. A SYN costs its sender a queue write and nothing more,
// and every conn holds its frames — up to holdBytes — until a GET binds its
// stream: without the cap, anyone who may write to an up queue could hold
// the listener's memory with SYNs nobody answers. A conn whose GET arrived
// before its SYN binds at once and never counts.
const unboundCap = 64

// preSynBuffer holds one conn id's frames that arrived before its SYN,
// with their total payload bytes and the grace timer. grace snapshots
// synGraceTimeout at hold time: the timer goroutine must not read the
// package var after the test that shrank it has restored it.
type preSynBuffer struct {
	frames []*Frame
	bytes  int
	grace  time.Duration
	timer  *time.Timer
}

// heldGET is a download stream GET that arrived before the SYN of its conn:
// the handler's stream writer, held for openSynOn to bind to the conn's
// downlink, with the queue the token was verified against and the token
// itself, which becomes the conn's so that no other GET can take it.
type heldGET struct {
	keyIdx int
	token  BindToken
	w      streamWriter
}

// Listener is the server side of the transport. Its pollers route the up
// queues' frames here — the pair's one, the hybrid server's one per
// client — and a SYN for an unknown conn id opens a new server conn
// through the ConnHandler. The registry entry of a conn names the queue its
// SYN came from: frames for it on another queue are refused, and a
// download stream GET binds it only when its token was signed with that
// queue's key.
type Listener struct {
	ctx     context.Context
	cancel  context.CancelFunc
	client  QueueClient
	queues  *ResolvedQueues
	cfg     *Config
	addConn internet.ConnHandler
	logCtx  context.Context
	addr    net.Addr

	// pollers polls the up queues in the configured order: the pair's
	// single up queue, or the hybrid server's one queue per client. Each
	// poller's unrouted hook knows its index, so a frame the listener
	// claims knows the queue it came from.
	pollers []*poller
	// httpCloser stops the hybrid server's download stream listener; nil
	// for the pair, which answers on the down queue.
	httpCloser io.Closer

	mu sync.Mutex
	// conns is the registry of the live server conns by id, each with the
	// index of its up queue and, in the hybrid server, its download
	// stream. The HTTP hub looks conns up here to bind their streams.
	conns map[[16]byte]*connEntry
	// pending holds the pre-SYN frames per conn id. It is guarded by mu
	// together with conns: the receive loops claim unclaimed frames through
	// openOn, so one mutex decides who owns an id.
	pending map[[16]byte]*preSynBuffer
	// held holds the hybrid server's download stream GETs that arrived
	// before the SYN of their conn, for openSynOn to bind; see holdGet.
	held map[[16]byte]heldGET
	// unbound holds the ids of the hybrid conns admitted by a SYN before
	// any GET, until their stream is seen bound; it bounds what SYNs nobody
	// binds cost the listener, see unboundCap.
	unbound map[[16]byte]struct{}
	closed  bool
}

// Serve accepts streams over the queues of the stream settings. address and
// port name the listener for Addr: the queue pair binds no socket, a queue
// transport has nothing to listen on; the hybrid server binds its download
// stream listener there.
func Serve(ctx context.Context, address xnet.Address, port xnet.Port, streamSettings *internet.MemoryStreamConfig, addConn internet.ConnHandler) (internet.Listener, error) {
	cfg, err := streamConfig(streamSettings)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.HybridClient() {
		// The dialer's form: a listener built on it would poll the client's
		// own up queue with no queue to answer on.
		return nil, errors.New(protocolName, ": a hybrid client config (up with hmac_key, without down) cannot be served; configure up and down, or up_queues")
	}
	clientCfg := clientConfigOf(cfg)
	queues, err := resolveQueuesFor(ctx, cfg, clientCfg, streamSettings)
	if err != nil {
		return nil, err
	}
	client, err := newQueueClientFn(ctx, clientCfg, streamSettings)
	if err != nil {
		return nil, errors.New("ymq: failed to build the queue client").Base(err)
	}
	if cfg.HybridServer() {
		return serveHybrid(ctx, cfg, clientCfg, client, queues, address, port, streamSettings, addConn)
	}
	key := pollerKey{endpoint: clientCfg.Endpoint, region: clientCfg.Region, accessKey: clientCfg.AccessKey, queueURL: queues.Up}
	l := newListener(ctx, cfg, client, queues, addConn, address, port)
	l.addPoller(0, key, queues.Up, client)
	// The loops run only now that the listener is wired: earlier, a loop
	// could route a SYN into openSynOn while l.pollers was still empty.
	for _, p := range l.pollers {
		p.start()
	}
	return l, nil
}

// serveHybrid is the hybrid server's listener: one poller per up queue of
// the config, all on the queue client, and the download stream listener the
// clients GET their frames from, with this listener as its bindSource. The
// pollers start only once the stream listener is up, and nothing is left
// behind when it fails.
func serveHybrid(ctx context.Context, cfg *Config, clientCfg ClientConfig, client QueueClient, queues *ResolvedQueues, address xnet.Address, port xnet.Port, streamSettings *internet.MemoryStreamConfig, addConn internet.ConnHandler) (internet.Listener, error) {
	l := newListener(ctx, cfg, client, queues, addConn, address, port)
	for i, q := range queues.UpQueues {
		key := pollerKey{endpoint: clientCfg.Endpoint, region: clientCfg.Region, accessKey: clientCfg.AccessKey, queueURL: q.URL}
		l.addPoller(i, key, q.URL, client)
	}
	closer, err := OpenHTTP(ctx, address, port, streamSettings, l)
	if err != nil {
		// No loop runs yet: Close releases the pollers from the registry.
		l.Close()
		return nil, errors.New("ymq: failed to open the download stream listener").Base(err)
	}
	l.httpCloser = closer
	for _, p := range l.pollers {
		p.start()
	}
	return l, nil
}

// newListener builds a listener on the queue client, logging to ctx, with
// nothing polled yet: its pollers are added by the caller, which starts
// them once the listener is wired. The listener and its conns outlive the
// Serve context, which xray cancels freely; they live on their own context
// and die on Close.
func newListener(logCtx context.Context, cfg *Config, client QueueClient, queues *ResolvedQueues, addConn internet.ConnHandler, address xnet.Address, port xnet.Port) *Listener {
	listenerCtx, cancel := context.WithCancel(context.Background())
	var addr net.Addr = &net.TCPAddr{IP: address.IP(), Port: int(port)}
	if port == xnet.Port(0) {
		addr = &net.UnixAddr{Name: address.Domain(), Net: "unix"}
	}
	return &Listener{
		ctx:     listenerCtx,
		cancel:  cancel,
		client:  client,
		queues:  queues,
		cfg:     cfg,
		addConn: addConn,
		logCtx:  logCtx,
		addr:    addr,
		conns:   make(map[[16]byte]*connEntry),
		pending: make(map[[16]byte]*preSynBuffer),
		held:    make(map[[16]byte]heldGET),
		unbound: make(map[[16]byte]struct{}),
	}
}

// addPoller takes the poller of queue i's URL from the registry — shared
// with every other user of the same endpoint, credentials and queue, so no
// queue ever gets two pollers — with the listener's unrouted hook for that
// queue. No loop runs until start.
func (l *Listener) addPoller(i int, key pollerKey, queueURL string, client QueueClient) {
	l.pollers = append(l.pollers, getPoller(key, client, queueURL, l.cfg, DirClientToServer, l.openFrom(i), l.logCtx))
}

// openFrom returns the unrouted hook of queue i: openOn, bound to the queue
// its frames arrive on.
func (l *Listener) openFrom(i int) func(f *Frame, body string) bool {
	return func(f *Frame, body string) bool { return l.openOn(i, f, body) }
}

// openOn claims a frame no sink on queue i wanted. The poller only routes
// the queue's own direction here (wrong-direction frames are deleted before
// the lookup). A SYN opens a server conn and feeds it the id's held pre-SYN
// frames; a data or FIN frame of a conn whose SYN has not been processed
// yet is held for synGraceTimeout, and one of a conn that lives on another
// queue is refused; a control frame of an unknown conn has nobody to serve
// and is dropped. The poller deletes every message after the claim either
// way: the hub owns the frame from here on.
func (l *Listener) openOn(i int, f *Frame, body string) bool {
	if f.SYN {
		return l.openSynOn(f, i)
	}
	if f.RST || f.PING || f.PONG {
		errors.LogDebug(l.logCtx, "ymq: dropped a control frame for unknown conn ", connIDTag(f.ConnID))
		return false
	}
	return l.holdPreSyn(f, i)
}

// openSyn is openSynOn on queue 0, the pair's only up queue.
func (l *Listener) openSyn(f *Frame) bool {
	return l.openSynOn(f, 0)
}

// openSynOn consumes the id's held pre-SYN frames, if any, and opens the
// server conn on queue i, under the unboundCap admission of the hybrid
// server. The listener mutex covers the conn table, the pending map and the
// held GETs, so the receive loops and the HTTP handlers agree on who owns an
// id; the SYN-ACK send, the bind, the enqueue and the handler call run
// after the mutex is released, they are safe on their own.
//
// In the pair the SYN-ACK goes to the down queue. In the hybrid server the
// conn answers through a downlink — the download stream the client GETs,
// bound by a token signed with the queue's key — which holds the SYN-ACK
// until the GET binds it; a GET the listener holds for this conn is bound
// now, and its token becomes the conn's, so no other GET of the queue can
// take it.
func (l *Listener) openSynOn(f *Frame, i int) bool {
	hybrid := l.cfg.HybridServer()
	var prune [][16]byte
	if hybrid {
		l.mu.Lock()
		held, ok := l.held[f.ConnID]
		l.mu.Unlock()
		if !ok || held.keyIdx != i {
			prune = l.scanUnbound()
		}
	}

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false
	}
	if e := l.conns[f.ConnID]; e != nil {
		// The conn is live: its sink routes a repeated SYN of its own queue
		// to it, so a SYN reaching this claim is one the sink lookup missed
		// ahead of the register, or a SYN from another queue — a client of
		// queue i has no business reopening the conn of queue e.keyIdx.
		l.mu.Unlock()
		if e.keyIdx != i {
			errors.LogWarning(l.logCtx, "ymq: dropped a SYN of conn ", connIDTag(f.ConnID),
				" that arrived on queue ", i, ": the conn is on queue ", e.keyIdx)
			return true
		}
		return false
	}
	for _, id := range prune {
		delete(l.unbound, id)
	}
	held, hasHeld := l.held[f.ConnID]
	if hasHeld {
		// The SYN consumes the hold whatever its queue: a GET signed with
		// another queue's key binds nothing, and nothing else would claim it.
		delete(l.held, f.ConnID)
		hasHeld = held.keyIdx == i
	}
	if hybrid && !hasHeld && len(l.unbound) >= unboundCap {
		l.mu.Unlock()
		errors.LogWarning(l.logCtx, "ymq: dropped the SYN of conn ", connIDTag(f.ConnID), ": ", unboundCap,
			" conn(s) of this listener already wait for a download stream")
		return false
	}
	heldFrames := l.pending[f.ConnID]
	delete(l.pending, f.ConnID)
	if heldFrames != nil {
		heldFrames.timer.Stop()
	}
	var token BindToken
	if hasHeld {
		token = held.token
	}
	var conn *Conn
	var sink frameSink
	var down *downlink
	if hybrid {
		down = newDownlink(f.ConnID, l.cfg, func(cause error) { l.downlinkDied(f.ConnID, cause) }, l.logCtx)
		conn = NewConn(l.ctx, f.ConnID, DirServerToClient, l.cfg, down.Send, true, false, l.logCtx)
		sink = &hybridSink{conn: conn, downlink: down, synAck: &Frame{SYN: true, Dir: DirServerToClient, ConnID: f.ConnID, Off: 0}}
	} else {
		conn = NewConn(l.ctx, f.ConnID, DirServerToClient, l.cfg, queueSender(l.client, l.queues.Down), false, false, l.logCtx)
		sink = &connSink{conn: conn}
	}
	if !l.pollers[i].register(f.ConnID, sink) {
		// A conn with this id is already tracked: the second SYN of a
		// batch raced ahead of the register, the poller routes to the
		// live sink once it is in.
		l.mu.Unlock()
		if down != nil {
			down.close()
		}
		conn.teardown(errors.New("ymq: duplicate conn id ", connIDTag(f.ConnID)))
		return false
	}
	e := &connEntry{conn: conn, keyIdx: i, token: token, downlink: down}
	l.conns[f.ConnID] = e
	if hybrid && !hasHeld {
		l.unbound[f.ConnID] = struct{}{}
	}
	l.mu.Unlock()

	synAck := &Frame{SYN: true, Dir: DirServerToClient, ConnID: f.ConnID, Off: 0}
	if hybrid {
		// The SYN-ACK is the downlink's first held frame: it goes out when
		// the GET binds the stream, and so does a stream held for this conn
		// already — its handler is waiting on the bind.
		if err := down.Send(l.ctx, []*Frame{synAck}); err != nil {
			errors.LogWarningInner(l.logCtx, err, "ymq: failed to send the SYN-ACK of conn ", conn.tag())
		}
		if hasHeld {
			l.bindHeld(e, held.w)
		}
	} else if body, err := Encode(synAck); err != nil {
		errors.LogWarningInner(l.logCtx, err, "ymq: failed to encode SYN-ACK for conn ", conn.tag())
	} else if err := l.client.SendMessage(l.ctx, l.queues.Down, body); err != nil {
		errors.LogWarningInner(l.logCtx, err, "ymq: failed to send SYN-ACK to conn ", conn.tag())
	}
	// A SYN may carry the stream's first payload; the conn ignores the SYN
	// bit itself. The handler gets the conn before the payload goes in:
	// feeding blocks on the conn's bounded read pipe while the application
	// is not reading, and that must not delay its view of the conn.
	go func() {
		<-conn.Done()
		l.drop(f.ConnID)
	}()
	if conn.isTorn() {
		// A held stream that went inert before its bind: the conn is torn
		// down and has nobody to serve.
		return true
	}
	l.addConn(conn)
	conn.enqueueFrame(f)
	if heldFrames != nil {
		// The held frames hit the hub before the SYN but carry arbitrary
		// offsets; the conn's reorder buffer puts them in stream order.
		frames := heldFrames.frames
		sort.SliceStable(frames, func(i, j int) bool { return frames[i].Off < frames[j].Off })
		for _, hf := range frames {
			conn.enqueueFrame(hf)
		}
	}
	return true
}

// scanUnbound reports the ids of the unbound set whose stream is bound now,
// or whose conn is gone, for the caller to prune under l.mu. bound takes the
// downlink's mutex, which a stream write holds for as long as the client
// reads, so the scan runs outside l.mu: a stalled stream delays the SYN
// being admitted, and never the listener's other work.
func (l *Listener) scanUnbound() [][16]byte {
	l.mu.Lock()
	ids := make([][16]byte, 0, len(l.unbound))
	entries := make([]*connEntry, 0, len(l.unbound))
	for id := range l.unbound {
		ids = append(ids, id)
		entries = append(entries, l.conns[id])
	}
	l.mu.Unlock()
	var bound [][16]byte
	for k, e := range entries {
		if e == nil || e.downlink.bound() {
			bound = append(bound, ids[k])
		}
	}
	return bound
}

// bindHeld binds a held download stream to the conn's downlink and says so
// in the log: the GET's handler waits for it. A bind that fails tears the
// conn down through the downlink; the warning names the cause.
func (l *Listener) bindHeld(e *connEntry, w streamWriter) {
	if err := e.downlink.bind(w); err != nil {
		if goerrors.Is(err, ErrAlreadyBound) {
			return
		}
		errors.LogWarningInner(l.logCtx, err, "ymq: conn ", e.conn.tag(), ": a held download stream did not bind")
		return
	}
	errors.LogInfo(l.logCtx, "ymq: conn ", e.conn.tag(), " bound on queue ", e.keyIdx)
}

// downlinkDied is the onDead hook of a hybrid conn's downlink: the stream
// died for good — no bind within bindTimeout, the hold overflowed, a write
// failed — so the conn tears down rather than keep receiving for a client
// that reads nothing. The entry stays until the conn's grace ends: a GET
// for it finds a dead downlink and binds nothing.
func (l *Listener) downlinkDied(id [16]byte, cause error) {
	l.mu.Lock()
	e := l.conns[id]
	l.mu.Unlock()
	if e != nil {
		e.conn.teardown(errors.New("ymq: the download stream died").Base(cause))
	}
}

// holdPreSyn buffers one pre-SYN frame of a conn id that arrived on queue
// i, bounded by the conn's reorder cap in bytes: when the buffer is full
// the NEW frame is dropped with a warning and the held ones stay. The
// grace timer drops the whole buffer when no SYN arrives in time. A frame
// whose conn already exists goes straight to it — the SYN opened the conn
// between the poller's sink lookup and this claim, and holding would strand
// the frame until the grace expires — unless the conn lives on another
// queue: the client of queue i has no business with it, and the frame is
// dropped with a warning naming both queues.
func (l *Listener) holdPreSyn(f *Frame, i int) bool {
	l.mu.Lock()
	if e := l.conns[f.ConnID]; e != nil {
		l.mu.Unlock()
		if e.keyIdx != i {
			errors.LogWarning(l.logCtx, "ymq: dropped a frame of conn ", connIDTag(f.ConnID),
				" that arrived on queue ", i, ": the conn is on queue ", e.keyIdx)
			return true
		}
		e.conn.enqueueFrame(f)
		return true
	}
	if l.closed {
		l.mu.Unlock()
		return false
	}
	capBytes := int(l.cfg.GetReorderCapBytesOrDefault())
	buf := l.pending[f.ConnID]
	if buf == nil {
		buf = &preSynBuffer{grace: synGraceTimeout}
		l.pending[f.ConnID] = buf
		buf.timer = time.AfterFunc(buf.grace, func() { l.expirePreSyn(f.ConnID) })
	}
	held := buf.bytes
	if held+len(f.Payload) > capBytes {
		l.mu.Unlock()
		errors.LogWarning(l.logCtx, "ymq: dropped a pre-SYN frame of conn ", connIDTag(f.ConnID),
			": the grace buffer holds ", held, " bytes, over the reorder cap ", capBytes)
		return true
	}
	buf.frames = append(buf.frames, f)
	buf.bytes += len(f.Payload)
	l.mu.Unlock()
	return true
}

// expirePreSyn drops the held frames of one conn id whose SYN never came.
// The entry is gone when the SYN consumed it first or the listener closed:
// then there is nothing left to report.
func (l *Listener) expirePreSyn(id [16]byte) {
	l.mu.Lock()
	buf, ok := l.pending[id]
	if !ok {
		l.mu.Unlock()
		return
	}
	delete(l.pending, id)
	count := len(buf.frames)
	grace := buf.grace
	l.mu.Unlock()
	errors.LogWarning(l.logCtx, "ymq: dropped ", count,
		" pre-SYN frame(s) of conn ", connIDTag(id), ": no SYN within ", grace)
}

// drop forgets a conn whose grace period ended.
func (l *Listener) drop(id [16]byte) {
	l.mu.Lock()
	e, ok := l.conns[id]
	delete(l.conns, id)
	delete(l.unbound, id)
	l.mu.Unlock()
	if ok {
		l.pollers[e.keyIdx].unregister(id)
	}
}

// keys returns the HMAC keys of the up queues in their configured order;
// the HTTP hub verifies the GETs' bind tokens against them.
func (l *Listener) keys() [][]byte {
	keys := make([][]byte, len(l.queues.UpQueues))
	for i, q := range l.queues.UpQueues {
		keys[i] = q.Key
	}
	return keys
}

// entry returns the registry entry of the conn id, or nil.
func (l *Listener) entry(id [16]byte) *connEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.conns[id]
}

// holdGet keeps the download stream of a GET that arrived before the SYN
// of its conn, for openSynOn to bind, under heldGETCap. A SYN that landed
// between the handler's lookup and this hold left the conn up already: the
// stream binds to it now, on its own goroutine — the handler lets no frame
// through before this returns — and the GET's token becomes the conn's. A
// closed listener holds nothing.
func (l *Listener) holdGet(id [16]byte, keyIdx int, token BindToken, w streamWriter) bool {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false
	}
	if e := l.conns[id]; e != nil {
		if e.keyIdx != keyIdx || e.token != (BindToken{}) {
			l.mu.Unlock()
			return false
		}
		e.token = token
		l.mu.Unlock()
		go l.bindHeld(e, w)
		return true
	}
	if len(l.held) >= heldGETCap {
		l.mu.Unlock()
		return false
	}
	l.held[id] = heldGET{keyIdx: keyIdx, token: token, w: w}
	l.mu.Unlock()
	return true
}

// hybridSink is the frameSink of one hybrid server conn. It feeds the conn
// its frames like the pair's connSink, and answers a SYN of the live conn
// with the SYN-ACK again through the downlink: the hybrid dialer resends
// its SYN until the SYN-ACK reaches it over the download stream, and one
// held for a late bind is no answer yet. The conn ignores the SYN bit, so
// the frame is ordinary input, as in the pair.
type hybridSink struct {
	conn     *Conn
	downlink *downlink
	synAck   *Frame
}

func (s *hybridSink) accept(body string) bool {
	f, err := Decode(body)
	if err != nil || f.ConnID != s.conn.id || f.Dir != s.conn.wantDir {
		return false
	}
	if f.SYN {
		if err := s.downlink.Send(context.Background(), []*Frame{s.synAck}); err != nil {
			errors.LogDebug(s.conn.logCtx, "ymq: conn ", s.conn.tag(), ": the SYN-ACK of a repeated SYN did not go out: ", err)
		}
	}
	s.conn.enqueueFrame(f)
	return true
}

// Addr returns the address the listener was named with: the hybrid
// server's download stream listener is bound there.
func (l *Listener) Addr() net.Addr {
	return l.addr
}

// Close tears the listener down: the download stream listener stops first,
// so every stream handler returns and closes its downlink; then every live
// server conn gets its teardown and Close — over the pair's down queue with
// a best-effort RST ahead of them — every sink is unregistered, every
// poller is released and its loops are waited for. Idempotent.
func (l *Listener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	ids := make([][16]byte, 0, len(l.conns))
	entries := make([]*connEntry, 0, len(l.conns))
	for id, e := range l.conns {
		ids = append(ids, id)
		entries = append(entries, e)
	}
	l.conns = make(map[[16]byte]*connEntry)
	l.held = make(map[[16]byte]heldGET)
	l.unbound = make(map[[16]byte]struct{})
	heldFrames := 0
	for id, buf := range l.pending {
		buf.timer.Stop()
		heldFrames += len(buf.frames)
		delete(l.pending, id)
	}
	l.mu.Unlock()
	if heldFrames > 0 {
		errors.LogDebug(l.logCtx, "ymq: listener closed with ", heldFrames, " held pre-SYN frame(s) dropped")
	}

	// The download stream listener goes first: Server.Close cuts every
	// stream connection at once, so every handler returns before its conn
	// is torn below, no frame reaches a dead stream, and the clients see
	// their streams break instead of waiting on a server that is gone.
	if l.httpCloser != nil {
		if err := l.httpCloser.Close(); err != nil {
			errors.LogDebugInner(l.logCtx, err, "ymq: closing the download stream listener")
		}
	}

	for k, e := range entries {
		if e.downlink == nil {
			sendRSTServer(l.ctx, l.client, l.queues.Down, ids[k])
		} else {
			// The downlink goes with the conn whether its stream is bound
			// or not: a bound one is closed by its handler as the listener
			// stops, and the timers of an unbound one end here.
			e.downlink.close()
		}
		l.pollers[e.keyIdx].unregister(ids[k])
		// The RST replaces the FIN of Close: the peer learns the stream is
		// gone, and the conn's readers get errReset instead of hanging.
		e.conn.teardown(errors.New("ymq: the listener is closed"))
		e.conn.Close()
	}
	for _, p := range l.pollers {
		p.release()
	}
	l.cancel()
	return nil
}

// sendRSTServer is the server's RST to the DOWN queue; see sendRST.
func sendRSTServer(ctx context.Context, client QueueClient, queueURL string, id [16]byte) {
	body, err := Encode(&Frame{RST: true, Dir: DirServerToClient, ConnID: id})
	if err != nil {
		errors.LogDebug(ctx, "ymq: failed to encode RST: ", err)
		return
	}
	rstCtx, cancel := context.WithTimeout(ctx, finSendBound)
	defer cancel()
	if err := client.SendMessage(rstCtx, queueURL, body); err != nil {
		errors.LogDebug(ctx, "ymq: an RST did not go out: ", err)
	}
}
