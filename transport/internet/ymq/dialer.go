// The dialer side of the transport. Over the queue pair, Dial opens one
// client stream: it provisions nothing itself — ResolveQueues runs once per
// Dial and is idempotent —, builds or joins the poller of the DOWN queue,
// registers a sink for a fresh conn id, sends SYN on the UP queue and waits
// for the server's SYN-ACK, so a routing failure surfaces as an error
// instead of a half-open stream. In the hybrid mode (dialHybrid) the up
// queue carries the SYN and the client's frames alike, but the server's
// frames come over the download stream the client GETs from the HTTP
// listener, bound to the conn by a token signed with the queue's key: the
// GET and the SYN go out together, and the SYN-ACK that ends the handshake
// is the stream's first frame.
package ymq

import (
	"context"
	"crypto/rand"
	"io"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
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

// resolveQueuesFor resolves the config's queues through the admin seam;
// the dialer and the listener share it. A hybrid client with provision off
// and its up queue given by URL makes no admin call at all (ResolveQueues
// returns the URL as is), so no admin client is built for it: its service
// account may hold nothing beyond the writer role. Every other form builds
// one, as before.
func resolveQueuesFor(ctx context.Context, cfg *Config, clientCfg ClientConfig, streamSettings *internet.MemoryStreamConfig) (*ResolvedQueues, error) {
	var admin AdminClient
	if !(cfg.HybridClient() && cfg.GetProvisionOrDefault() == ProvisionOff && isQueueURL(cfg.Up)) {
		var err error
		admin, err = newAdminClientFn(ctx, clientCfg, streamSettings)
		if err != nil {
			return nil, errors.New("ymq: failed to build the queue admin client").Base(err)
		}
	}
	queues, err := ResolveQueues(ctx, cfg, admin, resolveLogFn(ctx))
	if err != nil {
		return nil, err
	}
	return queues, nil
}

// Dial opens one client stream to the server through the queues of the
// stream settings: the queue pair below, or, for a hybrid client config,
// the up queue with the download stream (dialHybrid). dest is accepted for
// the transport dialer signature and unused by the pair — a queue transport
// has no socket address to dial — and names the download stream's listener
// in the hybrid mode.
func Dial(ctx context.Context, dest net.Destination, streamSettings *internet.MemoryStreamConfig) (stat.Connection, error) {
	cfg, err := streamConfig(streamSettings)
	if err != nil {
		return nil, err
	}
	if cfg.HybridClient() {
		return dialHybrid(ctx, cfg, dest, streamSettings)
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

// download is the outcome of the GET of a hybrid dial on dl: the 200 body
// the stream reader takes over, or the error that names why there is none.
type download struct {
	body io.ReadCloser
	err  error
}

// dialHybrid opens one client stream of the hybrid mode: the client's frames
// go to its up queue and the server's come over the download stream the
// HTTP listener at dest serves, bound to this conn by the token in the GET
// path. The GET and the SYN go out together — the server holds whichever it
// sees first for the other — and the SYN goes out again every ack timeout,
// at most MaxRetransmits times, until the SYN-ACK arrives on the stream: one
// the server is holding for a late bind is no answer yet. The dial returns
// once the stream answered 200 and its SYN-ACK came, within synAckTimeout. A
// stream that answers anything else is an error naming the status, with an
// RST on the queue for the conn the SYN opened. No poller is built: a hybrid
// client has no down queue.
func dialHybrid(ctx context.Context, cfg *Config, dest net.Destination, streamSettings *internet.MemoryStreamConfig) (stat.Connection, error) {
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
	id, err := randomConnID()
	if err != nil {
		return nil, err
	}
	token, err := newBindToken([]byte(cfg.HmacKey), id)
	if err != nil {
		return nil, err
	}
	url := streamURL(dest, streamSettings) + bindPath(cfg.GetPathOrDefault(), token)

	// The GET runs on its own context: ending the stream cancels it, and
	// with it the server's handler. giveUp ends it for good: once it returns
	// the goroutine behind the GET is gone and a 200 it delivered anyway is
	// closed, never left for nobody to read.
	reqCtx, cancelReq := context.WithCancel(ctx)
	dl := make(chan download, 1)
	dlDone := make(chan struct{})
	go func() {
		defer close(dlDone)
		resp, err := openDownloadFn(reqCtx, dest, streamSettings, url)
		var d download
		if err != nil {
			d.err = err
		} else {
			d.body = resp.Body
		}
		select {
		case dl <- d:
		case <-reqCtx.Done():
			if d.body != nil {
				d.body.Close()
			}
		}
	}()
	giveUp := func() {
		cancelReq()
		<-dlDone
		select {
		case d := <-dl:
			if d.body != nil {
				d.body.Close()
			}
		default:
		}
	}
	if err := sendSYN(ctx, client, queues.Up, id); err != nil {
		giveUp()
		return nil, errors.New("ymq: failed to send SYN").Base(err)
	}

	synSentAt := time.Now()
	errors.LogInfo(ctx, "ymq: SYN sent for conn ", connIDTag(id), ", waiting for the download stream and its SYN-ACK")
	ackTimeout := time.Duration(cfg.GetAckTimeoutMsOrDefault()) * time.Millisecond
	resend := time.NewTicker(ackTimeout)
	defer resend.Stop()
	bound := time.NewTimer(synAckTimeout)
	defer bound.Stop()
	resends := 0
	// syn carries the stream's SYN-ACK from the stream reader, once.
	syn := make(chan struct{}, 1)
	var conn *Conn
	var si *streamInput
	var cause error
waitForSynAck:
	for {
		// nil until the stream is up: a nil channel is never ready.
		var streamDone <-chan struct{}
		if si != nil {
			streamDone = si.done
		}
		select {
		case d := <-dl:
			if d.err != nil {
				// The listener refused the token or the stream never opened.
				// The SYN opened a conn on the server all the same: tell it
				// to go.
				sendRST(ctx, client, queues.Up, id)
				giveUp()
				return nil, d.err
			}
			conn = NewConn(ctx, id, DirClientToServer, cfg, queueSender(client, queues.Up), false, true, ctx)
			si = newStreamInput(d.body, conn, syn, time.Duration(cfg.GetStreamKeepaliveSecsOrDefault())*time.Second)
			go si.run(reqCtx)
		case <-syn:
			errors.LogInfo(ctx, "ymq: SYN-ACK for conn ", connIDTag(id), " after ", time.Since(synSentAt).Milliseconds(), " ms")
			return &hybridDialConn{Conn: conn, stream: si, cancelReq: cancelReq}, nil
		case <-streamDone:
			// The stream ended before the SYN-ACK. Its reader names why,
			// unless the server's FIN ended it cleanly: no handshake either.
			cause = si.err
			if cause == nil {
				cause = errors.New("ymq: the download stream ended before the SYN-ACK")
			}
			break waitForSynAck
		case <-resend.C:
			if resends >= MaxRetransmits {
				resend.Stop()
				continue
			}
			resends++
			errors.LogInfo(ctx, "ymq: SYN resent for conn ", connIDTag(id), ", the ", resends, ". of at most ", MaxRetransmits)
			if err := sendSYN(ctx, client, queues.Up, id); err != nil {
				// An earlier SYN may still be answered on the stream.
				errors.LogDebug(ctx, "ymq: a resent SYN did not go out: ", err)
			}
		case <-ctx.Done():
			cause = errors.New("ymq: dial cancelled while waiting for the SYN-ACK").Base(ctx.Err())
			break waitForSynAck
		case <-bound.C:
			cause = errors.New("ymq: no SYN-ACK from server within ", synAckTimeout)
			break waitForSynAck
		}
	}
	// Give up on the conn: the RST tells the server, the teardown ends
	// whatever the stream started, and the cancelled request closes the
	// stream.
	sendRST(ctx, client, queues.Up, id)
	if conn != nil {
		conn.teardown(cause)
	}
	giveUp()
	return nil, cause
}

// streamURL is the base URL of a hybrid client's download stream: the
// scheme the stream settings' security calls for — https under their TLS
// config, http otherwise, which openDownload allows to loopback only — and
// the host and port of dest, the listener the client is configured with.
func streamURL(dest net.Destination, streamSettings *internet.MemoryStreamConfig) string {
	scheme := "http"
	if xtls.ConfigFromStreamSettings(streamSettings) != nil {
		scheme = "https"
	}
	return scheme + "://" + dest.NetAddr()
}

// hybridDialConn is the conn a hybrid Dial returns: the stream conn, its
// download stream reader and the request context of the GET. Close sends the
// FIN like the pair's and leaves the stream to the conn's grace: the FIN and
// any tail go out and are retransmitted until the server acknowledges them,
// and the server's frames keep arriving meanwhile, so its FIN still ends the
// reader cleanly. Once the conn is done, the download stream ends — the
// request cancelled and the body closed, which is what makes the server's
// stream handler return. Close itself does not wait for that.
type hybridDialConn struct {
	*Conn
	stream    *streamInput
	cancelReq context.CancelFunc

	closeOnce sync.Once
}

func (c *hybridDialConn) Close() error {
	err := c.Conn.Close()
	c.closeOnce.Do(func() { go c.endStream() })
	return err
}

// endStream ends the download stream once the conn is done: cut any earlier
// and the stream's teardown races the pump's FIN, cut later and nothing is
// gained, since the grace already covered the acknowledgement of everything
// sent (see startGrace).
func (c *hybridDialConn) endStream() {
	<-c.Done()
	c.cancelReq()
	c.stream.closeBody()
}
