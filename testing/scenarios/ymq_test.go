package scenarios

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	core "github.com/xtls/xray-core/core"
	confserial "github.com/xtls/xray-core/infra/conf/serial"
	"github.com/xtls/xray-core/transport/internet/ymq"
)

// A VLESS encryption pair of one "xray vlessenc" run, the client's
// "encryption" and the server's "decryption"; ".native." is the multiplexing
// the ymq transport defaults to.
const (
	ymqVLESSID         = "27848739-7e62-4138-9fd3-098a63964b6b"
	ymqVLESSEncryption = "mlkem768x25519plus.native.0rtt.XKbaq1BuzJKKKPxZbwgRpn-gYQbnhrYketgezASCL1I"
	ymqVLESSDecryption = "mlkem768x25519plus.native.600s.UKfUEMDdjlEnycTMBP0a08acky8vRRKSrM1MRnaYk3s"
)

const ymqBigBodySize = 1 << 20

// TestYMQ runs a client and a server instance, both configured from JSON
// with the ymq transport, against the in-process queue service: a 1 MiB and
// a small HTTP request through the client's dokodemo-door, then the queue
// service's counters; then the service stops mid-session, the next request
// fails within a bound while the client keeps running, and the service's
// restart lets the next request through again. After both instances close,
// no data frame is left in either queue.
func TestYMQ(t *testing.T) {
	t.Parallel()
	fake := newFakeYMQ(t)

	big := make([]byte, ymqBigBodySize)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/big":
			_, _ = w.Write(big)
		case "/small":
			_, _ = io.WriteString(w, "hello over ymq")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(origin.Close)
	originPort := origin.Listener.Addr().(*net.TCPAddr).Port

	server := startYMQInstance(t, ymqServerConfig(fake))
	doorPort := pickPort(t)
	client := startYMQInstance(t, ymqClientConfig(fake, int(doorPort), originPort))
	// Instance.Close is idempotent; the second close here is the test of that.
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})

	door := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(doorPort)}
	transport := &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return net.DialTCP("tcp", nil, door)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	viaDoor := &http.Client{Transport: transport}
	get := func(path string, timeout time.Duration) (int, []byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://ymq.test"+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := viaDoor.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return resp.StatusCode, body, err
	}

	start := time.Now()
	status, body, err := get("/big", 60*time.Second)
	if err != nil || status != http.StatusOK {
		t.Fatalf("GET /big over ymq: status %d, %v", status, err)
	}
	if !bytes.Equal(body, big) {
		t.Fatalf("GET /big over ymq returned %d bytes that differ from the origin's %d", len(body), len(big))
	}
	t.Logf("GET /big over ymq: status %d, %d bytes equal the origin's, in %s", status, len(body), time.Since(start).Round(time.Millisecond))

	if status, body, err = get("/small", 30*time.Second); err != nil || status != http.StatusOK || string(body) != "hello over ymq" {
		t.Fatalf("GET /small over ymq: status %d, body %q, %v", status, body, err)
	}
	t.Logf("GET /small over ymq: status %d, body %q", status, body)

	for _, queue := range []string{"up", "down"} {
		calls := fake.calls(queue)
		if calls["SendMessage"]+calls["SendMessageBatch"] == 0 || calls["ReceiveMessage"] == 0 || calls["DeleteMessageBatch"] == 0 {
			t.Errorf("queue %s: sent nothing or received or deleted nothing: %v", queue, calls)
		}
		for code, n := range fake.failedDeletes(queue) {
			if code != receiptHandleIsInvalid {
				t.Errorf("queue %s: %d deletes failed with %s", queue, n, code)
			}
		}
		t.Logf("queue %s: SendMessage=%d SendMessageBatch=%d ReceiveMessage=%d DeleteMessageBatch=%d failedDeletes=%v",
			queue, calls["SendMessage"], calls["SendMessageBatch"], calls["ReceiveMessage"], calls["DeleteMessageBatch"], fake.failedDeletes(queue))
	}
	if err := fake.waitIdle(10 * time.Second); err != nil {
		t.Error("after the requests: ", err)
	}

	fake.stop()
	start = time.Now()
	if _, _, err = get("/small", 30*time.Second); err == nil {
		t.Fatal("GET over ymq succeeded while the queue service is down")
	}
	t.Logf("GET over ymq with the queue service down failed in %s: %v", time.Since(start).Round(time.Millisecond), err)
	if !client.IsRunning() {
		t.Error("the client instance is not running after the queue service went down")
	}

	// The server's poller backs off while the service is down; once it receives
	// again, the SYN of the next dial is read at once.
	received := fake.calls("up")["ReceiveMessage"]
	fake.restart()
	if err := fake.waitFor(func() bool { return fake.calls("up")["ReceiveMessage"] > received }, 70*time.Second); err != nil {
		t.Fatal("the server's poller did not come back: ", err)
	}
	start = time.Now()
	if status, body, err = get("/small", 30*time.Second); err != nil || status != http.StatusOK || string(body) != "hello over ymq" {
		t.Fatalf("GET /small over ymq after the queue service came back: status %d, body %q, %v", status, body, err)
	}
	t.Logf("GET /small over ymq after the queue service came back: status %d, body %q, in %s", status, body, time.Since(start).Round(time.Millisecond))

	if err := server.Close(); err != nil {
		t.Errorf("server Close: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Errorf("client Close: %v", err)
	}
	// Close sends the FINs and RSTs of the sessions to queues nobody polls
	// any more; data frames, though, must all have been consumed.
	if err := fake.waitFor(func() bool { return len(ymqUndelivered(fake, "up"))+len(ymqUndelivered(fake, "down")) == 0 }, 5*time.Second); err != nil {
		t.Error("after the instances closed: ", err)
	}
	for _, queue := range []string{"up", "down"} {
		for _, body := range ymqUndelivered(fake, queue) {
			if f, err := ymq.Decode(body); err != nil {
				t.Errorf("queue %s: an undecodable message is left behind: %q", queue, body)
			} else {
				t.Errorf("queue %s: a data frame of %d bytes at offset %d is left behind", queue, len(f.Payload), f.Off)
			}
		}
		for _, body := range fake.leftovers(queue) {
			if f, err := ymq.Decode(body); err == nil {
				t.Logf("queue %s: a control frame is left behind, SYN=%v FIN=%v RST=%v PING=%v PONG=%v", queue, f.SYN, f.FIN, f.RST, f.PING, f.PONG)
			}
		}
	}

	for _, action := range []string{"SendMessage", "SendMessageBatch", "ReceiveMessage", "DeleteMessageBatch", "GetQueueUrl", "GetQueueAttributes"} {
		if first := fake.requestBody(action); first != "" {
			if len(first) > 240 {
				first = first[:240] + "..."
			}
			t.Logf("AmazonSQS.%s as the transport sent it: %s", action, first)
		}
	}
}

// ymqUndelivered returns the bodies left in a queue that carry a payload or
// do not decode as a frame; a control frame is fine to leave behind.
func ymqUndelivered(fake *fakeYMQ, queue string) []string {
	var out []string
	for _, body := range fake.leftovers(queue) {
		if f, err := ymq.Decode(body); err != nil || len(f.Payload) > 0 {
			out = append(out, body)
		}
	}
	return out
}

// startYMQInstance loads a JSON config, the way "xray run" does, and starts
// the instance in this process.
func startYMQInstance(t *testing.T, jsonConfig string) *core.Instance {
	t.Helper()
	config, err := confserial.LoadJSONConfig(strings.NewReader(jsonConfig))
	if err != nil {
		t.Fatalf("LoadJSONConfig: %v\n%s", err, jsonConfig)
	}
	instance, err := core.New(config)
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	if err := instance.Start(); err != nil {
		_ = instance.Close()
		t.Fatalf("Start: %v", err)
	}
	return instance
}

// ymqQueueSettings is the ymqSettings both sides share: the queue pair on
// the fake, reached over plain HTTP on the loopback, no provisioning.
func ymqQueueSettings(fake *fakeYMQ) string {
	return `{"up": "` + fake.queueURL("up") + `", "down": "` + fake.queueURL("down") +
		`", "endpoint": "` + fake.URL + `", "accessKey": "test", "secretKey": "test", "provision": "off"}`
}

func ymqServerConfig(fake *fakeYMQ) string {
	return `{
		"log": {"loglevel": "warning"},
		"inbounds": [{
			"tag": "ymq-in", "listen": "127.0.0.1", "port": 443,
			"protocol": "vless",
			"settings": {"clients": [{"id": "` + ymqVLESSID + `"}], "decryption": "` + ymqVLESSDecryption + `"},
			"streamSettings": {"network": "ymq", "ymqSettings": ` + ymqQueueSettings(fake) + `}
		}],
		"outbounds": [{"tag": "direct", "protocol": "freedom", "settings": {"firewall": [{"action": "allow"}]}}]
	}`
}

func ymqClientConfig(fake *fakeYMQ, doorPort, originPort int) string {
	return `{
		"log": {"loglevel": "warning"},
		"inbounds": [{
			"tag": "door", "listen": "127.0.0.1", "port": ` + strconv.Itoa(doorPort) + `,
			"protocol": "dokodemo-door",
			"settings": {"address": "127.0.0.1", "port": ` + strconv.Itoa(originPort) + `, "network": "tcp"}
		}],
		"outbounds": [{
			"tag": "proxy", "protocol": "vless",
			"settings": {"address": "127.0.0.1", "port": 443, "id": "` + ymqVLESSID + `", "encryption": "` + ymqVLESSEncryption + `"},
			"streamSettings": {"network": "ymq", "ymqSettings": ` + ymqQueueSettings(fake) + `}
		}],
		"routing": {"rules": [{"type": "field", "inboundTag": ["door"], "outboundTag": "proxy"}]}
	}`
}
