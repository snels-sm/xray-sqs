// The listener side of the transport: Serve accepts streams that arrive as
// SYN frames on the UP queue and registers the transport in the internet
// registry, next to the other transports. The listener keeps one poller
// reference for its lifetime; every server conn it opens is tracked by id
// and torn down with it.
package ymq

import (
	"context"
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

// Listener holds the server side of the queue pair: the poller of the UP
// queue routes frames here, and a SYN for an unknown conn id opens a new
// server conn through the ConnHandler.
type Listener struct {
	ctx     context.Context
	cancel  context.CancelFunc
	client  QueueClient
	queues  *ResolvedQueues
	cfg     *Config
	poller  *poller
	addConn internet.ConnHandler
	logCtx  context.Context
	addr    net.Addr

	mu    sync.Mutex
	conns map[[16]byte]*Conn
	// pending holds the pre-SYN frames per conn id. It is guarded by mu
	// together with conns: both receive loops claim unclaimed frames
	// through open, so one mutex decides who owns an id.
	pending map[[16]byte]*preSynBuffer
	closed  bool
}

// Serve accepts streams over the queue pair of the stream settings.
// address and port name the listener for Addr; no socket is bound, a queue
// transport has nothing to listen on.
func Serve(ctx context.Context, address xnet.Address, port xnet.Port, streamSettings *internet.MemoryStreamConfig, addConn internet.ConnHandler) (internet.Listener, error) {
	cfg, err := streamConfig(streamSettings)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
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
	key := pollerKey{endpoint: clientCfg.Endpoint, region: clientCfg.Region, accessKey: clientCfg.AccessKey, queueURL: queues.Up}

	// The listener and its conns outlive the Serve context, which xray
	// cancels freely; they live on their own context and die on Close.
	listenerCtx, cancel := context.WithCancel(context.Background())
	var addr net.Addr = &net.TCPAddr{IP: address.IP(), Port: int(port)}
	if port == xnet.Port(0) {
		addr = &net.UnixAddr{Name: address.Domain(), Net: "unix"}
	}
	l := &Listener{
		ctx:     listenerCtx,
		cancel:  cancel,
		client:  client,
		queues:  queues,
		cfg:     cfg,
		addConn: addConn,
		logCtx:  ctx,
		addr:    addr,
		conns:   make(map[[16]byte]*Conn),
		pending: make(map[[16]byte]*preSynBuffer),
	}
	l.poller = getPoller(key, client, queues.Up, cfg, DirClientToServer, l.open, ctx)
	// The loops run only now that the listener is wired: earlier, a loop
	// could route a SYN into openSyn while l.poller was still nil.
	l.poller.start()
	return l, nil
}

// open claims a frame no sink wanted. The poller only routes the queue's
// own direction here (wrong-direction frames are deleted before the
// lookup). A SYN opens a server conn and feeds it the id's held pre-SYN
// frames; a data or FIN frame of a conn whose SYN has not been processed
// yet is held for synGraceTimeout; a control frame of an unknown conn has
// nobody to serve and is dropped. The poller deletes every message after
// the claim either way: the hub owns the frame from here on.
func (l *Listener) open(f *Frame, body string) bool {
	if f.SYN {
		return l.openSyn(f)
	}
	if f.RST || f.PING || f.PONG {
		errors.LogDebug(l.logCtx, "ymq: dropped a control frame for unknown conn ", connIDTag(f.ConnID))
		return false
	}
	return l.holdPreSyn(f)
}

// openSyn consumes the id's held pre-SYN frames, if any, and opens the
// server conn. The listener mutex covers both the conn table and the
// pending map, so the two receive loops agree on who owns an id; enqueue
// and the SYN-ACK send run after the mutex is released, they are safe on
// their own.
func (l *Listener) openSyn(f *Frame) bool {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false
	}
	held := l.pending[f.ConnID]
	delete(l.pending, f.ConnID)
	if held != nil {
		held.timer.Stop()
	}
	conn := NewConn(l.ctx, f.ConnID, DirServerToClient, l.cfg, queueSender(l.client, l.queues.Down), false, false, l.logCtx)
	sink := &connSink{conn: conn}
	if !l.poller.register(f.ConnID, sink) {
		// A conn with this id is already tracked: the second SYN of a
		// batch raced ahead of the register, the poller routes to the
		// live sink once it is in.
		l.mu.Unlock()
		conn.teardown(errors.New("ymq: duplicate conn id ", connIDTag(f.ConnID)))
		return false
	}
	l.conns[f.ConnID] = conn
	l.mu.Unlock()

	synAck, err := Encode(&Frame{SYN: true, Dir: DirServerToClient, ConnID: f.ConnID, Off: 0})
	if err != nil {
		errors.LogWarningInner(l.logCtx, err, "ymq: failed to encode SYN-ACK for conn ", conn.tag())
	} else if err := l.client.SendMessage(l.ctx, l.queues.Down, synAck); err != nil {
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
	l.addConn(conn)
	conn.enqueueFrame(f)
	if held != nil {
		// The held frames hit the hub before the SYN but carry arbitrary
		// offsets; the conn's reorder buffer puts them in stream order.
		frames := held.frames
		sort.SliceStable(frames, func(i, j int) bool { return frames[i].Off < frames[j].Off })
		for _, hf := range frames {
			conn.enqueueFrame(hf)
		}
	}
	return true
}

// holdPreSyn buffers one pre-SYN frame of a conn id, bounded by the conn's
// reorder cap in bytes: when the buffer is full the NEW frame is dropped
// with a warning and the held ones stay. The grace timer drops the whole
// buffer when no SYN arrives in time. A frame whose conn already exists
// goes straight to it: the SYN opened the conn between the poller's sink
// lookup and this claim, and holding would strand the frame until the
// grace expires.
func (l *Listener) holdPreSyn(f *Frame) bool {
	l.mu.Lock()
	if conn := l.conns[f.ConnID]; conn != nil {
		l.mu.Unlock()
		conn.enqueueFrame(f)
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
	_, ok := l.conns[id]
	delete(l.conns, id)
	l.mu.Unlock()
	if ok {
		l.poller.unregister(id)
	}
}

// Addr returns the address the listener was named with.
func (l *Listener) Addr() net.Addr {
	return l.addr
}

// Close tears the listener down: every live server conn gets a best-effort
// RST and its Close, every sink is unregistered, the poller is released
// and its loop is waited for. Idempotent.
func (l *Listener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	ids := make([][16]byte, 0, len(l.conns))
	conns := make([]*Conn, 0, len(l.conns))
	for id, conn := range l.conns {
		ids = append(ids, id)
		conns = append(conns, conn)
	}
	l.conns = make(map[[16]byte]*Conn)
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

	for i, conn := range conns {
		sendRSTServer(l.ctx, l.client, l.queues.Down, ids[i])
		l.poller.unregister(ids[i])
		// The RST replaces the FIN of Close: the peer learns the stream is
		// gone, and the conn's readers get errReset instead of hanging.
		conn.teardown(errors.New("ymq: the listener is closed"))
		conn.Close()
	}
	l.poller.release()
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
