// The listener side of the transport: Serve accepts streams that arrive as
// SYN frames on the UP queue and registers the transport in the internet
// registry, next to the other transports. The listener keeps one poller
// reference for its lifetime; every server conn it opens is tracked by id
// and torn down with it.
package ymq

import (
	"context"
	"net"
	"sync"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
)

func init() {
	common.Must(internet.RegisterTransportDialer(protocolName, Dial))
	common.Must(internet.RegisterTransportListener(protocolName, Serve))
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

	mu     sync.Mutex
	conns  map[[16]byte]*Conn
	closed bool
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
	}
	l.poller = getPoller(key, client, queues.Up, cfg, DirClientToServer, l.open, ctx)
	return l, nil
}

// open claims a frame no sink wanted. Only a SYN opens a server conn;
// anything else for an unknown conn id is dropped, and the poller deletes
// it.
func (l *Listener) open(f *Frame, body string) bool {
	if !f.SYN || f.Dir != DirClientToServer {
		errors.LogDebug(l.logCtx, "ymq: dropped a non-SYN frame for unknown conn ", connIDTag(f.ConnID))
		return false
	}
	conn := NewConn(l.ctx, f.ConnID, DirServerToClient, l.cfg, queueSender(l.client, l.queues.Down), l.logCtx)
	sink := &connSink{p: l.poller, conn: conn}
	conn.SetPauseCallbacks(sink.onPause, sink.onResume)
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		conn.teardown(errors.New("ymq: listener is closed"))
		return false
	}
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
	// bit itself.
	conn.enqueue(f)

	go func() {
		<-conn.Done()
		l.drop(f.ConnID)
	}()
	l.addConn(conn)
	return true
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
	l.mu.Unlock()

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
