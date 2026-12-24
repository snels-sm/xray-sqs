// The dialer side of the transport: Dial opens one client stream over the
// queue pair. It provisions nothing itself — ResolveQueues runs once per
// Dial and is idempotent — builds or joins the poller of the DOWN queue,
// registers a sink for a fresh conn id, sends SYN on the UP queue and
// waits for the server's SYN-ACK, so a routing failure surfaces as an
// error instead of a half-open stream.
package ymq

import (
	"context"
	"crypto/rand"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// The seams the tests replace with the in-memory fake queue: everything
// below the queue client is exercised through them.
var (
	newQueueClientFn = NewQueueClient
	newAdminClientFn = newAdminClient
)

// synAckTimeout bounds the SYN handshake; a dial that gets no SYN-ACK
// fails instead of returning a stream the server never opened. A var so
// tests run the handshake in milliseconds.
var synAckTimeout = 15 * time.Second

// clientConfigOf reads the queue credentials out of the proto config and
// fills the service defaults, so the poller registry key is stable whether
// or not the config spells region and endpoint out.
func clientConfigOf(cfg *Config) ClientConfig {
	return ClientConfig{
		Region:    cfg.GetRegion(),
		Endpoint:  cfg.GetEndpoint(),
		AccessKey: cfg.GetAccessKey(),
		SecretKey: cfg.GetSecretKey(),
	}.WithDefaults()
}

// queueSender is a Conn's SendFunc for one outgoing queue: it encodes the
// frames and sends the bodies in batch calls of at most sqsBatchMaxEntries
// entries; the client chunks again by bytes as a second guard.
func queueSender(client QueueClient, queueURL string) SendFunc {
	return func(ctx context.Context, frames []*Frame) error {
		for start := 0; start < len(frames); start += sqsBatchMaxEntries {
			end := min(start+sqsBatchMaxEntries, len(frames))
			bodies := make([]string, 0, end-start)
			for _, f := range frames[start:end] {
				body, err := Encode(f)
				if err != nil {
					return err
				}
				bodies = append(bodies, body)
			}
			if err := client.SendMessageBatch(ctx, queueURL, bodies); err != nil {
				return err
			}
		}
		return nil
	}
}

// resolveLogFn hands the provisioning's report to the session log.
func resolveLogFn(ctx context.Context) func(level string, msg string) {
	return func(level, msg string) {
		if level == LogWarning {
			errors.LogWarning(ctx, msg)
			return
		}
		errors.LogInfo(ctx, msg)
	}
}

func randomConnID() ([16]byte, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return id, errors.New("ymq: failed to generate a conn id").Base(err)
	}
	return id, nil
}

// resolveQueuesFor resolves the config's queue pair through the admin
// seam; the dialer and the listener share it.
func resolveQueuesFor(ctx context.Context, cfg *Config, clientCfg ClientConfig, streamSettings *internet.MemoryStreamConfig) (*ResolvedQueues, error) {
	admin, err := newAdminClientFn(ctx, clientCfg, streamSettings)
	if err != nil {
		return nil, errors.New("ymq: failed to build the queue admin client").Base(err)
	}
	queues, err := ResolveQueues(ctx, cfg, admin, resolveLogFn(ctx))
	if err != nil {
		return nil, err
	}
	return queues, nil
}

// Dial opens one client stream to the server through the queue pair of
// the stream settings. dest is accepted for the transport dialer signature
// and otherwise unused: a queue transport has no socket address to dial.
func Dial(ctx context.Context, dest net.Destination, streamSettings *internet.MemoryStreamConfig) (stat.Connection, error) {
	cfg, err := streamConfig(streamSettings)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	clientCfg := clientConfigOf(cfg)
	resolveAt := time.Now()
	queues, err := resolveQueuesFor(ctx, cfg, clientCfg, streamSettings)
	if err != nil {
		return nil, err
	}
	// The provisioning's own lines name the queues; this line carries the
	// cost of resolving them, part of the first dial's latency.
	errors.LogInfo(ctx, "ymq: dial: queues resolved in ", time.Since(resolveAt).Milliseconds(), " ms")
	client, err := newQueueClientFn(ctx, clientCfg, streamSettings)
	if err != nil {
		return nil, errors.New("ymq: failed to build the queue client").Base(err)
	}
	key := pollerKey{endpoint: clientCfg.Endpoint, region: clientCfg.Region, accessKey: clientCfg.AccessKey, queueURL: queues.Down}
	poller := getPoller(key, client, queues.Down, cfg, DirServerToClient, nil, ctx)
	// The loops run only now that the poller is back on this stack; the
	// sink of the conn is registered before the SYN goes out below, so a
	// loop can never see the SYN before its sink.
	poller.start()

	// The conn owns ctx: Xray cancels it when the stream ends. The poller
	// outlives it on its own context.
	for range 3 {
		id, err := randomConnID()
		if err != nil {
			poller.release()
			return nil, err
		}
		conn := NewConn(ctx, id, DirClientToServer, cfg, queueSender(client, queues.Up), false, false, ctx)
		sink := &connSink{conn: conn, syn: make(chan struct{}, 1)}
		if !poller.register(id, sink) {
			// Random 16 bytes colliding with a live conn: drop this one,
			// the loop tries a fresh id.
			conn.teardown(errors.New("ymq: conn id collision"))
			continue
		}

		if err := sendSYN(ctx, client, queues.Up, id); err != nil {
			poller.unregister(id)
			conn.teardown(errors.New("ymq: failed to send SYN").Base(err))
			poller.release()
			return nil, errors.New("ymq: failed to send SYN").Base(err)
		}

		synSentAt := time.Now()
		errors.LogInfo(ctx, "ymq: SYN sent for conn ", connIDTag(id), ", waiting for the SYN-ACK")
		synAck := false
		timer := time.NewTimer(synAckTimeout)
		select {
		case <-sink.syn:
			synAck = true
			errors.LogInfo(ctx, "ymq: SYN-ACK for conn ", connIDTag(id), " after ", time.Since(synSentAt).Milliseconds(), " ms")
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()

		if !synAck {
			poller.unregister(id)
			sendRST(ctx, client, queues.Up, id)
			conn.Close()
			poller.release()
			if ctx.Err() != nil {
				return nil, errors.New("ymq: dial cancelled while waiting for SYN-ACK").Base(ctx.Err())
			}
			return nil, errors.New("ymq: no SYN-ACK from server within ", synAckTimeout)
		}
		return &dialConn{Conn: conn, poller: poller, id: id}, nil
	}
	poller.release()
	return nil, errors.New("ymq: could not allocate a free conn id")
}

// sendSYN opens the stream on the UP queue. The SYN carries offset 0 and
// no payload: nothing has been written when Dial returns.
func sendSYN(ctx context.Context, client QueueClient, queueURL string, id [16]byte) error {
	body, err := Encode(&Frame{SYN: true, Dir: DirClientToServer, ConnID: id, Off: 0})
	if err != nil {
		return err
	}
	return client.SendMessage(ctx, queueURL, body)
}

// sendRST tells the server a conn is gone. Best-effort and bounded: on a
// cancelled context it silently does not arrive, and the server's idle
// timer closes its side instead.
func sendRST(ctx context.Context, client QueueClient, queueURL string, id [16]byte) {
	body, err := Encode(&Frame{RST: true, Dir: DirClientToServer, ConnID: id})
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

// dialConn is the conn Dial returns: the stream conn plus the poller
// reference it borrowed during the handshake. Close unregisters the sink
// and releases the poller, so the last closed conn of a queue stops its
// loop.
type dialConn struct {
	*Conn
	poller *poller
	id     [16]byte

	closeOnce sync.Once
}

func (c *dialConn) Close() error {
	err := c.Conn.Close()
	c.closeOnce.Do(func() {
		c.poller.unregister(c.id)
		c.poller.release()
	})
	return err
}
