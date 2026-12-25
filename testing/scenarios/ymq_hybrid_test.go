package scenarios

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/transport/internet/ymq"
)

// The hybrid form of the ymq transport end to end: the server polls one up
// queue per client on the fake queue service and serves every download
// stream on its inbound's port; each client sends into its own up queue and
// takes the server's frames from a download stream it GETs from that port,
// the way it would through a CDN. Every scenario runs an HTTP request
// through a dokodemo-door and the VLESS native mux as TestYMQ does: a 1 MiB
// body byte-identical; a download stream a CDN cuts mid-response, a bounded
// error on the client and a new request through the mux; an uplink message
// the queue loses and the client retransmits; two clients on two queues at
// once.
//
// The listener's OpenHTTP seam cannot be rebuilt from this package: its
// type names the unexported bindSource, and the hub's handler is unexported
// too, so a replacement could never serve a stream. The download streams
// are served by the real listener on a picked loopback port, which the
// clients dial, and the CDN that cuts a stream is a TCP proxy in front of
// that port.
const (
	// The HMAC keys of the clients' up queues: a queue's key, as the server
	// lists it, signs the bind token in the GET of every download stream of
	// that queue's conns; at least 16 bytes.
	ymqHybridKeyA = "hybrid-client-a-hmac-key-0123456789abcdef"
	ymqHybridKeyB = "hybrid-client-b-hmac-key-fedcba9876543210"
	// ymqHybridPath is the clients' download stream path, the server's default.
	ymqHybridPath   = "/ymq/"
	ymqHybridRegion = "ru-central1"
	ymqHybridSmall  = "hello over hybrid ymq"

	// ymqHybridCutBodySize is the response a CDN cuts its download stream
	// inside of, and ymqHybridCutAfter how many bytes of it have passed the
	// CDN when it does.
	ymqHybridCutBodySize = 5 << 20
	ymqHybridCutAfter    = 1 << 20
	// ymqHybridCutBound is how long after the CDN closed a download stream
	// the client may take to see the cut, and the server to drop the origin
	// it was reading: a torn conn is at once, so this only guards a stall.
	ymqHybridCutBound = 5 * time.Second
)

// hybridClient is one hybrid client: its up queue on the fake, by name, and
// the key the server lists for that queue, which signs its bind tokens.
type hybridClient struct {
	name string
	key  string
}

var (
	ymqHybridClientA = hybridClient{name: "up-a", key: ymqHybridKeyA}
	ymqHybridClientB = hybridClient{name: "up-b", key: ymqHybridKeyB}
)

func (c hybridClient) queueURL(fake *fakeYMQ) string {
	return fake.queueURL(c.name)
}

// hybridDoor is one client's dokodemo-door and an HTTP client that dials it
// directly, so every request of that client goes through the proxy outbound
// behind its door.
type hybridDoor struct {
	client    hybridClient
	transport *http.Transport
	via       *http.Client
}

// get issues a GET of http://ymq.test<p> through the door, bounded by
// timeout: the status and the whole body, or the error that ended either.
func (d *hybridDoor) get(p string, timeout time.Duration) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://ymq.test"+p, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := d.via.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

// cutEnd is how the origin's /cut ended: how much of the body its Write
// pushed out and with what error. The handler waits for the server side to
// drop the connection before it returns, so the test sees a teardown reach
// the origin.
type cutEnd struct {
	written int64
	err     error
}

// hybridRig is one e2e hybrid pair: the fake queue service, an HTTP origin
// serving /small, /big (1 MiB of random bytes) and /cut (5 MiB), the hybrid
// server polling the clients' up queues and serving the download streams
// on streamPort, and the client instance with one outbound per client,
// behind its own door, dialing the stream address it was started with.
type hybridRig struct {
	fake       *fakeYMQ
	tap        *queueTap // when a test asked for one
	origin     *httptest.Server
	big, cut   []byte
	cutEnded   chan cutEnd
	server     *core.Instance
	client     *core.Instance
	streamPort int
	clients    []hybridClient
	doors      []*hybridDoor
}

// newHybridRig starts the fake, the origin and the hybrid server, polling
// the clients' up queues with provision off and listening for download
// streams on a picked loopback port. tapQueue, when not empty, wraps the
// fake's handler for that queue before anything knows the fake's URL: a
// queueTap records what the client sends there and can lose a message.
// Both instances close at cleanup.
func newHybridRig(t *testing.T, tapQueue string, clients ...hybridClient) *hybridRig {
	t.Helper()
	rig := &hybridRig{clients: clients, cutEnded: make(chan cutEnd, 1)}
	rig.fake = newFakeYMQ(t)
	if tapQueue != "" {
		rig.tap = newQueueTap(rig.fake, tapQueue)
	}
	rig.big = randomBody(t, ymqBigBodySize)
	rig.cut = randomBody(t, ymqHybridCutBodySize)
	rig.origin = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/big":
			_, _ = w.Write(rig.big)
		case "/small":
			_, _ = io.WriteString(w, ymqHybridSmall)
		case "/cut":
			n, err := w.Write(rig.cut)
			<-r.Context().Done()
			rig.cutEnded <- cutEnd{written: int64(n), err: err}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(rig.origin.Close)

	rig.streamPort = int(pickPort(t))
	rig.server = startYMQInstance(t, ymqHybridServerConfig(rig.fake, rig.streamPort, clients...))
	t.Cleanup(func() {
		_ = rig.server.Close()
		if rig.client != nil {
			_ = rig.client.Close()
		}
	})
	return rig
}

// streamAddr is the server's download stream listener, where the clients
// dial unless a test puts a CDN in between.
func (r *hybridRig) streamAddr() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(r.streamPort))
}

// startClient starts the client instance: one dokodemo-door to the origin
// and one VLESS outbound per client, each dialing streamAddr for its
// download stream into its own up queue, routed by the door's tag.
func (r *hybridRig) startClient(t *testing.T, streamAddr string) {
	t.Helper()
	originPort := r.origin.Listener.Addr().(*net.TCPAddr).Port
	doors := make([]int, len(r.clients))
	for i := range r.clients {
		doors[i] = int(pickPort(t))
	}
	r.client = startYMQInstance(t, ymqHybridClientConfig(r.fake, streamAddr, originPort, r.clients, doors))
	for i, c := range r.clients {
		door := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: doors[i]}
		transport := &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) {
				return net.DialTCP("tcp", nil, door)
			},
		}
		t.Cleanup(transport.CloseIdleConnections)
		r.doors = append(r.doors, &hybridDoor{client: c, transport: transport, via: &http.Client{Transport: transport}})
	}
}

// assertQueues checks that every client's queue carried its SYN and was
// received and drained by the server, with no delete refused for a reason
// other than a handle a second receive had already replaced, and logs the
// counters.
func (r *hybridRig) assertQueues(t *testing.T) {
	t.Helper()
	for _, c := range r.clients {
		calls := r.fake.calls(c.name)
		if calls["SendMessage"] == 0 || calls["ReceiveMessage"] == 0 || calls["DeleteMessageBatch"] == 0 {
			t.Errorf("queue %s: no SYN sent, or nothing received or deleted: %v", c.name, calls)
		}
		for code, n := range r.fake.failedDeletes(c.name) {
			if code != receiptHandleIsInvalid {
				t.Errorf("queue %s: %d deletes failed with %s", c.name, n, code)
			}
		}
		t.Logf("queue %s: SendMessage=%d SendMessageBatch=%d ReceiveMessage=%d DeleteMessageBatch=%d failedDeletes=%v",
			c.name, calls["SendMessage"], calls["SendMessageBatch"], calls["ReceiveMessage"], calls["DeleteMessageBatch"], r.fake.failedDeletes(c.name))
	}
}

// closeAndCheck closes the client first, while the server still polls, so
// its FINs go out, get acknowledged over the streams and are deleted from
// the queues; then the server. After both, no data frame is left in any up
// queue.
func (r *hybridRig) closeAndCheck(t *testing.T) {
	t.Helper()
	if err := r.client.Close(); err != nil {
		t.Errorf("client Close: %v", err)
	}
	if err := r.fake.waitIdle(10 * time.Second); err != nil {
		t.Error("after the client closed, the up queues did not drain: ", err)
	}
	if err := r.server.Close(); err != nil {
		t.Errorf("server Close: %v", err)
	}
	for _, c := range r.clients {
		for _, body := range ymqUndelivered(r.fake, c.name) {
			if f, err := ymq.Decode(body); err != nil {
				t.Errorf("queue %s: an undecodable message is left behind: %q", c.name, body)
			} else {
				t.Errorf("queue %s: a data frame of %d bytes at offset %d is left behind", c.name, len(f.Payload), f.Off)
			}
		}
		for _, body := range r.fake.leftovers(c.name) {
			if f, err := ymq.Decode(body); err == nil {
				t.Logf("queue %s: a control frame is left behind, SYN=%v FIN=%v RST=%v PING=%v PONG=%v", c.name, f.SYN, f.FIN, f.RST, f.PING, f.PONG)
			}
		}
	}
}

// randomBody returns n random bytes.
func randomBody(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// ymqHybridServerConfig is the hybrid server: VLESS on the ymq transport
// without TLS on a loopback port, which is where it serves the download
// streams, polling every client's up queue by URL with its HMAC key, and
// provisioning off so no admin call is made.
func ymqHybridServerConfig(fake *fakeYMQ, port int, clients ...hybridClient) string {
	queues := make([]string, 0, len(clients))
	for _, c := range clients {
		queues = append(queues, `{"queue": "`+c.queueURL(fake)+`", "hmacKey": "`+c.key+`"}`)
	}
	return `{
		"log": {"loglevel": "warning"},
		"inbounds": [{
			"tag": "ymq-in", "listen": "127.0.0.1", "port": ` + strconv.Itoa(port) + `,
			"protocol": "vless",
			"settings": {"clients": [{"id": "` + ymqVLESSID + `"}], "decryption": "` + ymqVLESSDecryption + `"},
			"streamSettings": {"network": "ymq", "security": "none", "ymqSettings": {
				"endpoint": "` + fake.URL + `", "region": "` + ymqHybridRegion + `", "accessKey": "test", "secretKey": "test",
				"upQueues": [` + strings.Join(queues, `, `) + `], "provision": "off"}}
		}],
		"outbounds": [{"tag": "direct", "protocol": "freedom", "settings": {"firewall": [{"action": "allow"}]}}]
	}`
}

// ymqHybridClientConfig is the client: a dokodemo-door to the origin and a
// hybrid VLESS outbound per client, the flat VLESS settings naming
// streamAddr as the destination the download stream is GET from, the
// client's up queue by URL signed with the key the server lists for it,
// and provisioning off.
func ymqHybridClientConfig(fake *fakeYMQ, streamAddr string, originPort int, clients []hybridClient, doors []int) string {
	host, port, err := net.SplitHostPort(streamAddr)
	if err != nil {
		panic(err)
	}
	var inbounds, outbounds, rules []string
	for i, c := range clients {
		inbounds = append(inbounds, `{
			"tag": "door-`+c.name+`", "listen": "127.0.0.1", "port": `+strconv.Itoa(doors[i])+`,
			"protocol": "dokodemo-door",
			"settings": {"address": "127.0.0.1", "port": `+strconv.Itoa(originPort)+`, "network": "tcp"}}`)
		outbounds = append(outbounds, `{
			"tag": "proxy-`+c.name+`", "protocol": "vless",
			"settings": {"address": "`+host+`", "port": `+port+`, "id": "`+ymqVLESSID+`", "encryption": "`+ymqVLESSEncryption+`"},
			"streamSettings": {"network": "ymq", "security": "none", "ymqSettings": {
				"endpoint": "`+fake.URL+`", "region": "`+ymqHybridRegion+`", "accessKey": "test", "secretKey": "test",
				"up": "`+c.queueURL(fake)+`", "hmacKey": "`+c.key+`", "path": "`+ymqHybridPath+`", "provision": "off"}}}`)
		rules = append(rules, `{"type": "field", "inboundTag": ["door-`+c.name+`"], "outboundTag": "proxy-`+c.name+`"}`)
	}
	return `{
		"log": {"loglevel": "warning"},
		"inbounds": [` + strings.Join(inbounds, `, `) + `],
		"outbounds": [` + strings.Join(outbounds, `, `) + `],
		"routing": {"rules": [` + strings.Join(rules, `, `) + `]}
	}`
}

// TestYMQHybridHappy runs a 1 MiB and a small request through the hybrid
// path: the mux session's dial sends the SYN up the client's queue and GETs
// its download stream from the server's port, and the body comes back over
// that stream byte-identical; the queue carried the SYN and was drained.
func TestYMQHybridHappy(t *testing.T) {
	rig := newHybridRig(t, "", ymqHybridClientA)
	rig.startClient(t, rig.streamAddr())
	door := rig.doors[0]

	start := time.Now()
	status, body, err := door.get("/big", 60*time.Second)
	if err != nil || status != http.StatusOK {
		t.Fatalf("GET /big over hybrid ymq: status %d, %v", status, err)
	}
	if !bytes.Equal(body, rig.big) {
		t.Fatalf("GET /big over hybrid ymq returned %d bytes that differ from the origin's %d", len(body), len(rig.big))
	}
	t.Logf("GET /big over hybrid ymq: status %d, %d bytes equal the origin's, in %s", status, len(body), time.Since(start).Round(time.Millisecond))

	if status, body, err = door.get("/small", 30*time.Second); err != nil || status != http.StatusOK || string(body) != ymqHybridSmall {
		t.Fatalf("GET /small over hybrid ymq: status %d, body %q, %v", status, body, err)
	}
	t.Logf("GET /small over hybrid ymq: status %d, body %q", status, body)

	rig.assertQueues(t)
	rig.closeAndCheck(t)
}

// TestYMQHybridCutTearsDown runs a request with a CDN in front of the
// server's download stream listener, then a 5 MiB one whose stream the CDN
// closes after 1 MiB: the client's request ends with an error at once, the
// server's stream handler returns and the teardown reaches the origin, and
// the next request through the mux dials a fresh stream and succeeds.
func TestYMQHybridCutTearsDown(t *testing.T) {
	rig := newHybridRig(t, ymqHybridClientA.name, ymqHybridClientA)
	cdn := newCDNProxy(t, rig.streamAddr())
	rig.startClient(t, cdn.addr)
	door, tap := rig.doors[0], rig.tap

	// The mux session, and its download stream through the CDN, are up
	// from a first request.
	if status, body, err := door.get("/small", 30*time.Second); err != nil || status != http.StatusOK || string(body) != ymqHybridSmall {
		t.Fatalf("GET /small over hybrid ymq: status %d, body %q, %v", status, body, err)
	}
	synsBefore := tap.count(func(f *ymq.Frame) bool { return f.SYN })

	cdn.arm(ymqHybridCutAfter)
	started := time.Now()
	status, body, err := door.get("/cut", 60*time.Second)
	ended := time.Now()
	if err == nil {
		t.Fatalf("GET /cut over hybrid ymq: status %d, %d bytes and no error, want the cut download stream to end it", status, len(body))
	}
	cutAt, ok := cdn.cutAt()
	if !ok {
		t.Fatal("GET /cut over hybrid ymq failed without the CDN cutting a stream: ", err)
	}
	if took := ended.Sub(cutAt); took > ymqHybridCutBound {
		t.Fatalf("the client saw the cut %v after the CDN closed its stream, want within %v: %v", took, ymqHybridCutBound, err)
	}
	t.Logf("GET /cut over hybrid ymq: the CDN cut the download stream after %d of %d bytes; the client's request ended %v later with %v, %d bytes in, %s after it started",
		ymqHybridCutAfter, ymqHybridCutBodySize, ended.Sub(cutAt).Round(time.Millisecond), err, len(body), ended.Sub(started).Round(time.Millisecond))

	// The server side: the stream handler saw the client go away and
	// returned, the conn was torn down and the origin it read was dropped.
	select {
	case end := <-rig.cutEnded:
		t.Logf("the origin's /cut: %d of %d bytes written, %v; the server dropped the connection %s after the cut",
			end.written, ymqHybridCutBodySize, end.err, time.Since(cutAt).Round(time.Millisecond))
	case <-time.After(ymqHybridCutBound):
		t.Fatal("the server side kept the origin's /cut open after the CDN cut its stream")
	}

	// A new request through the mux: the dead session admits nothing, so
	// the client dials a fresh stream, with a fresh SYN up the queue.
	if status, body, err = door.get("/small", 30*time.Second); err != nil || status != http.StatusOK || string(body) != ymqHybridSmall {
		t.Fatalf("GET /small over hybrid ymq after the cut: status %d, body %q, %v", status, body, err)
	}
	synsAfter := tap.count(func(f *ymq.Frame) bool { return f.SYN })
	if synsAfter <= synsBefore {
		t.Fatalf("%d SYN(s) on queue %s after the cut, want more than the %d before: the mux did not dial a fresh stream", synsAfter, ymqHybridClientA.name, synsBefore)
	}
	t.Logf("GET /small over hybrid ymq after the cut: status %d, body %q, dialed with a fresh SYN (%d before the cut, %d after)", status, body, synsBefore, synsAfter)

	rig.assertQueues(t)
	rig.closeAndCheck(t)
}

// TestYMQHybridLoss loses the first data message the client sends up its
// queue — the one that carries the request — after the service answered
// that it took it: the server never sees it, nothing acknowledges it, and
// the client sends the same frames again after its ack timeout; the request
// completes with the body byte-identical.
func TestYMQHybridLoss(t *testing.T) {
	rig := newHybridRig(t, ymqHybridClientA.name, ymqHybridClientA)
	rig.startClient(t, rig.streamAddr())
	door, tap := rig.doors[0], rig.tap

	tap.arm()
	started := time.Now()
	status, body, err := door.get("/big", 60*time.Second)
	took := time.Since(started)
	if err != nil || status != http.StatusOK {
		t.Fatalf("GET /big over hybrid ymq after a lost uplink message: status %d, %v", status, err)
	}
	if !bytes.Equal(body, rig.big) {
		t.Fatalf("GET /big over hybrid ymq returned %d bytes that differ from the origin's %d", len(body), len(rig.big))
	}
	lost, lostAt := tap.lost()
	if len(lost) == 0 {
		t.Fatal("no data message was lost on queue ", ymqHybridClientA.name)
	}
	var resent []string
	for _, body := range lost {
		f, _ := ymq.Decode(body)
		if tap.sentAfter(body, lostAt) == 0 {
			t.Errorf("the lost frame (%s) was never sent again", describeFrame(f))
			continue
		}
		resent = append(resent, describeFrame(f))
	}
	t.Logf("GET /big over hybrid ymq: status %d, %d bytes equal the origin's, in %s; the queue lost the message with %s, sent again later",
		status, len(body), took.Round(time.Millisecond), strings.Join(resent, ", "))

	rig.assertQueues(t)
	rig.closeAndCheck(t)
}

// TestYMQHybridTwoClients runs two clients at once, each on its own up
// queue with its own key, both download streams from the same server port:
// both requests complete byte-identical and both queues carried their SYN
// and were drained.
func TestYMQHybridTwoClients(t *testing.T) {
	rig := newHybridRig(t, "", ymqHybridClientA, ymqHybridClientB)
	rig.startClient(t, rig.streamAddr())

	type result struct {
		client hybridClient
		status int
		body   []byte
		err    error
		took   time.Duration
	}
	results := make(chan result, len(rig.doors))
	for _, door := range rig.doors {
		go func() {
			started := time.Now()
			status, body, err := door.get("/big", 60*time.Second)
			results <- result{client: door.client, status: status, body: body, err: err, took: time.Since(started)}
		}()
	}
	for range rig.doors {
		r := <-results
		if r.err != nil || r.status != http.StatusOK {
			t.Errorf("client %s: GET /big over hybrid ymq: status %d, %v", r.client.name, r.status, r.err)
			continue
		}
		if !bytes.Equal(r.body, rig.big) {
			t.Errorf("client %s: GET /big over hybrid ymq returned %d bytes that differ from the origin's %d", r.client.name, len(r.body), len(rig.big))
			continue
		}
		t.Logf("client %s: GET /big over hybrid ymq: status %d, %d bytes equal the origin's, in %s", r.client.name, r.status, len(r.body), r.took.Round(time.Millisecond))
	}

	rig.assertQueues(t)
	rig.closeAndCheck(t)
}

// sentFrame is one body a client sent to a queue, decoded with its time;
// frame is nil for a body that did not decode.
type sentFrame struct {
	body  string
	frame *ymq.Frame
	at    time.Time
}

// queueTap wraps the fake's handler for one queue: it records every body
// sent to that queue, decoded with its time, and once armed it loses the
// next message there that carries data — answered as the service answers a
// send, with the MD5s of the bodies, but never queued — which is what a
// lost message looks like to the sender. Installed right after the fake
// starts, before anything knows its URL, the swap of the handler races no
// request.
type queueTap struct {
	inner http.Handler
	queue string

	mu         sync.Mutex
	armed      bool
	sent       []sentFrame
	lostFrames []sentFrame // the bodies of the lost message
	lostAt     time.Time
}

func newQueueTap(fake *fakeYMQ, queue string) *queueTap {
	q := &queueTap{inner: fake.server.Handler, queue: queue}
	fake.server.Handler = q
	return q
}

// arm loses the next message with data on the queue.
func (q *queueTap) arm() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.armed = true
}

// count returns how many recorded frames keep accepts.
func (q *queueTap) count(keep func(*ymq.Frame) bool) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, s := range q.sent {
		if s.frame != nil && keep(s.frame) {
			n++
		}
	}
	return n
}

// lost returns the bodies of the data frames of the lost message and when
// it was lost; nothing when no message was lost.
func (q *queueTap) lost() ([]string, time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var bodies []string
	for _, s := range q.lostFrames {
		if isDataFrame(s.frame) {
			bodies = append(bodies, s.body)
		}
	}
	return bodies, q.lostAt
}

// sentAfter returns how often body was sent to the queue after at.
func (q *queueTap) sentAfter(body string, at time.Time) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, s := range q.sent {
		if s.body == body && s.at.After(at) {
			n++
		}
	}
	return n
}

func (q *queueTap) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	action := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.")
	var req struct {
		QueueUrl    string `json:"QueueUrl"`
		MessageBody string `json:"MessageBody"`
		Entries     []struct {
			Id          string `json:"Id"`
			MessageBody string `json:"MessageBody"`
		} `json:"Entries"`
	}
	if err != nil || json.Unmarshal(body, &req) != nil || queueName(req.QueueUrl) != q.queue ||
		(action != "SendMessage" && action != "SendMessageBatch") {
		r.Body = io.NopCloser(bytes.NewReader(body))
		q.inner.ServeHTTP(w, r)
		return
	}
	bodies := []string{req.MessageBody}
	if action == "SendMessageBatch" {
		bodies = bodies[:0]
		for _, e := range req.Entries {
			bodies = append(bodies, e.MessageBody)
		}
	}
	q.mu.Lock()
	now := time.Now()
	lose := q.armed && hasData(bodies)
	target := &q.sent
	if lose {
		q.armed = false
		q.lostAt = now
		target = &q.lostFrames
	}
	for _, b := range bodies {
		f, _ := ymq.Decode(b)
		*target = append(*target, sentFrame{body: b, frame: f, at: now})
	}
	q.mu.Unlock()
	if !lose {
		r.Body = io.NopCloser(bytes.NewReader(body))
		q.inner.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	if action == "SendMessage" {
		_ = json.NewEncoder(w).Encode(map[string]any{"MD5OfMessageBody": md5Body(req.MessageBody), "MessageId": "lost"})
		return
	}
	ok := make([]map[string]any, 0, len(req.Entries))
	for i, e := range req.Entries {
		ok = append(ok, map[string]any{"Id": e.Id, "MessageId": "lost-" + strconv.Itoa(i), "MD5OfMessageBody": md5Body(e.MessageBody)})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"Successful": ok, "Failed": []any{}})
}

// queueName is the queue a message action names: the last element of its
// URL, the way the fake resolves it.
func queueName(queueURL string) string {
	return path.Base(strings.TrimRight(queueURL, "/"))
}

func md5Body(body string) string {
	sum := md5.Sum([]byte(body))
	return hex.EncodeToString(sum[:])
}

// isDataFrame reports whether f carries payload and nothing else: a
// segment, as opposed to a SYN, FIN, RST, PING, PONG or ACK frame, whose
// payload is a SACK report.
func isDataFrame(f *ymq.Frame) bool {
	return f != nil && len(f.Payload) > 0 && !f.SYN && !f.FIN && !f.RST && !f.PING && !f.PONG && !f.ACK
}

func hasData(bodies []string) bool {
	for _, b := range bodies {
		if f, err := ymq.Decode(b); err == nil && isDataFrame(f) {
			return true
		}
	}
	return false
}

func describeFrame(f *ymq.Frame) string {
	if f == nil {
		return "an undecodable body"
	}
	return "data of " + strconv.Itoa(len(f.Payload)) + " bytes at offset " + strconv.FormatUint(f.Off, 10) + " for conn " + hex.EncodeToString(f.ConnID[:4])
}

// cdnProxy stands between the hybrid clients and the server's download
// stream listener the way a CDN does: every connection is piped to the
// listener, the bytes from the listener are counted per connection, and
// once the proxy is armed, the first connection to carry that many bytes
// from the listener since the arming is closed on both sides — a response
// cut mid-stream, whichever response it is. One cut per arming: the next
// dial gets a fresh connection that passes whole.
type cdnProxy struct {
	addr   string
	target string

	mu      sync.Mutex
	conns   map[*cdnConn]struct{}
	armed   bool
	after   int64
	cut     chan struct{}
	cutTime time.Time
}

// cdnConn is one piped connection; toClient counts the bytes written to
// the client since base, both under the proxy's lock.
type cdnConn struct {
	client, origin net.Conn
	toClient       int64
	base           int64
}

func newCDNProxy(t *testing.T, target string) *cdnProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the CDN: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	p := &cdnProxy{addr: ln.Addr().String(), target: target, conns: make(map[*cdnConn]struct{}), cut: make(chan struct{})}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(conn)
		}
	}()
	return p
}

func (p *cdnProxy) serve(client net.Conn) {
	origin, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	c := &cdnConn{client: client, origin: origin}
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.conns, c)
		p.mu.Unlock()
		_ = client.Close()
		_ = origin.Close()
	}()
	go func() {
		_, _ = io.Copy(origin, client)
		_ = origin.Close()
	}()
	buf := make([]byte, 64<<10)
	for {
		n, err := origin.Read(buf)
		if n > 0 {
			if _, werr := client.Write(buf[:n]); werr != nil {
				return
			}
			if p.progress(c, int64(n)) {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// progress counts n bytes from the listener on c and reports whether the
// armed cut landed on it; the caller closes both sides.
func (p *cdnProxy) progress(c *cdnConn, n int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	c.toClient += n
	if !p.armed || c.toClient-c.base < p.after {
		return false
	}
	p.armed = false
	p.cutTime = time.Now()
	close(p.cut)
	return true
}

// arm cuts the first connection that carries after bytes from the listener
// from now on; a connection open at the arming counts from where it is.
func (p *cdnProxy) arm(after int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		c.base = c.toClient
	}
	p.after = after
	p.armed = true
}

// cutAt returns when the cut happened, false when none did.
func (p *cdnProxy) cutAt() (time.Time, bool) {
	select {
	case <-p.cut:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.cutTime, true
	default:
		return time.Time{}, false
	}
}
