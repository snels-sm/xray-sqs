// The live test against the real Yandex Message Queue pair. It is env-gated:
// without YMQ_ACCESS_KEY, YMQ_SECRET_KEY, YMQ_UP_URL and YMQ_DOWN_URL in the
// environment it skips, so the package stays green offline. The credentials
// come from outside the repository (the operator sources
// ~/.config/xray-ymq/ymq.env before the run); nothing here hardcodes or logs
// a secret.
package ymq

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// liveOverallTimeout bounds the whole live test: real queues can stall, and
// a hung test is worse than a failed one.
const liveOverallTimeout = 120 * time.Second

// liveEnvConfig reads the live pair from the environment; it skips the test
// when any of the four required variables is missing.
func liveEnvConfig(t *testing.T) *Config {
	t.Helper()
	up := os.Getenv("YMQ_UP_URL")
	down := os.Getenv("YMQ_DOWN_URL")
	access := os.Getenv("YMQ_ACCESS_KEY")
	secret := os.Getenv("YMQ_SECRET_KEY")
	if up == "" || down == "" || access == "" || secret == "" {
		t.Skip("set YMQ_ACCESS_KEY, YMQ_SECRET_KEY, YMQ_UP_URL and YMQ_DOWN_URL to run the live queue test")
	}
	region := os.Getenv("YMQ_REGION")
	if region == "" {
		region = DefaultRegion
	}
	// ensure on this pair makes only GetQueueAttributes calls: both queues
	// exist and their retention is already 86400, so nothing is mutated.
	return &Config{
		Up:            up,
		Down:          down,
		Region:        region,
		AccessKey:     access,
		SecretKey:     secret,
		Provision:     ProvisionEnsure,
		RetentionSecs: 86400,
	}
}

// liveTimeout wraps fn in the overall live timeout; exceeding it is fatal
// from the test goroutine itself.
func liveTimeout(t *testing.T, name string, fn func(ctx context.Context)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), liveOverallTimeout)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(ctx)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("%s exceeded the overall live timeout of %v", name, liveOverallTimeout)
	}
}

// readFullCtx reads exactly len(b) bytes and gives up when ctx expires.
func readFullCtx(ctx context.Context, c io.Reader, b []byte) error {
	type result struct {
		n   int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		n, err := io.ReadFull(c, b)
		ch <- result{n, err}
	}()
	select {
	case r := <-ch:
		return r.err
	case <-ctx.Done():
		return fmt.Errorf("read timed out: %w", ctx.Err())
	}
}

// writeCtx writes b and gives up when ctx expires.
func writeCtx(ctx context.Context, c io.Writer, b []byte) error {
	errCh := make(chan error, 1)
	go func() {
		_, err := c.Write(b)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return fmt.Errorf("write timed out: %w", ctx.Err())
	}
}

// drainLiveQueue empties one queue with raw receive+delete calls and waits
// for ApproximateNumberOfMessages to reach 0. It fails the test when the
// queue does not drain.
func drainLiveQueue(t *testing.T, ctx context.Context, client QueueClient, admin AdminClient, role, queueURL string) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		msgs, err := client.ReceiveMessage(ctx, queueURL, 10, 1, 1)
		if err != nil {
			t.Fatalf("cleanup %s: ReceiveMessage: %v", role, err)
		}
		if len(msgs) > 0 {
			handles := make([]string, len(msgs))
			for i, m := range msgs {
				handles[i] = m.ReceiptHandle
			}
			if err := client.DeleteMessageBatch(ctx, queueURL, handles); err != nil {
				t.Fatalf("cleanup %s: DeleteMessageBatch: %v", role, err)
			}
		}
		attrs, err := admin.GetQueueAttributes(ctx, queueURL, []string{attrRetention, "ApproximateNumberOfMessages"})
		if err != nil {
			t.Fatalf("cleanup %s: GetQueueAttributes: %v", role, err)
		}
		if attrs["ApproximateNumberOfMessages"] == "0" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cleanup %s: the queue still holds %s messages after the deadline", role, attrs["ApproximateNumberOfMessages"])
		}
		select {
		case <-ctx.Done():
			t.Fatalf("cleanup %s: %v", role, ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

// drainLiveQueues is the cleanup receipt of the live test: both queues end
// empty, whatever frames the run left behind.
func drainLiveQueues(t *testing.T, ctx context.Context, client QueueClient, admin AdminClient, up, down string) {
	t.Helper()
	drainLiveQueue(t, ctx, client, admin, "up", up)
	drainLiveQueue(t, ctx, client, admin, "down", down)
	t.Logf("cleanup: up=0 down=0")
}

// liveRawProbe sends one raw binary body (256 crypto/rand bytes, NOT
// base64) to the up queue through the raw SQS client, receives it back and
// deletes it. It is informational: the outcome is reported, never fatal.
//
// Recorded outcome (2026-12-22, live run): REJECTED — YMQ refuses the raw
// body with "message checksum validation failed ... has invalid checksum"
// (an SDK-side MD5 mismatch of the body, no HTTP status reported). The
// transport stays on base64 encoding for the wire. Full probe output lives
// in .omo/evidence/task-6-live.txt.
func liveRawProbe(t *testing.T, ctx context.Context, clientCfg ClientConfig, up string) string {
	t.Helper()
	raw, err := newSqsClient(ctx, clientCfg, &internet.MemoryStreamConfig{})
	if err != nil {
		t.Logf("raw-binary probe: could not build the raw client: %v", err)
		return "error"
	}
	body := make([]byte, 256)
	if _, err := rand.Read(body); err != nil {
		t.Logf("raw-binary probe: rand: %v", err)
		return "error"
	}
	sent := string(body)
	sum := md5.Sum(body)
	out, err := raw.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    aws.String(up),
		MessageBody: aws.String(sent),
	})
	if err != nil {
		code, status := apiError(err)
		t.Logf("raw-binary probe: REJECTED on send: HTTP %d code %s err %v", status, code, err)
		return "REJECTED"
	}
	recv, err := raw.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(up),
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     5,
		VisibilityTimeout:   5,
	})
	if err != nil {
		code, status := apiError(err)
		t.Logf("raw-binary probe: send ACCEPTED (message id %s) but the receive failed: HTTP %d code %s err %v",
			deref(out.MessageId), status, code, err)
		return "ACCEPTED"
	}
	verdict := "ACCEPTED"
	for _, m := range recv.Messages {
		md5ok := deref(m.MD5OfBody) == hex.EncodeToString(sum[:])
		equal := deref(m.Body) == sent
		if !md5ok || !equal {
			verdict = "CORRUPTED"
		}
		t.Logf("raw-binary probe: %s (MD5OfMessageBody matched=%v body byte-equal=%v)", verdict, md5ok, equal)
		if h := deref(m.ReceiptHandle); h != "" {
			if _, err := raw.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(up), ReceiptHandle: aws.String(h)}); err != nil {
				code, status := apiError(err)
				t.Logf("raw-binary probe: delete failed: HTTP %d code %s err %v", status, code, err)
			}
		}
	}
	if len(recv.Messages) == 0 {
		t.Logf("raw-binary probe: send ACCEPTED (message id %s) but the message did not come back within the wait",
			deref(out.MessageId))
	}
	return verdict
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func TestYMQLiveRoundTrip(t *testing.T) {
	cfg := liveEnvConfig(t)
	clientCfg := clientConfigOf(cfg)

	liveTimeout(t, "TestYMQLiveRoundTrip", func(ctx context.Context) {
		client, err := NewQueueClient(ctx, clientCfg, &internet.MemoryStreamConfig{})
		if err != nil {
			t.Fatalf("NewQueueClient: %v", err)
		}
		admin, err := newAdminClient(ctx, clientCfg, &internet.MemoryStreamConfig{})
		if err != nil {
			t.Fatalf("newAdminClient: %v", err)
		}

		// The run starts and ends with empty queues.
		drainLiveQueues(t, ctx, client, admin, cfg.Up, cfg.Down)

		ss := &internet.MemoryStreamConfig{ProtocolName: protocolName, ProtocolSettings: cfg}
		serverConns := make(chan stat.Connection, 16)
		listener, err := internet.ListenTCP(ctx, net.LocalHostIP, 443, ss, func(c stat.Connection) {
			serverConns <- c
			go func(c stat.Connection) {
				defer c.Close()
				echo := make([]byte, 4096)
				for {
					n, err := c.Read(echo)
					if n > 0 {
						if werr := writeCtx(ctx, c, echo[:n]); werr != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}(c)
		})
		if err != nil {
			t.Fatalf("ListenTCP: %v", err)
		}

		start := time.Now()
		conn, err := internet.Dial(ctx, net.TCPDestination(net.LocalHostIP, 443), ss)
		if err != nil {
			listener.Close()
			t.Fatalf("Dial: %v", err)
		}

		// ---- Throughput: 256 KiB in 4 KiB chunks, echoed back. ----
		const totalBytes = 256 * 1024
		const chunkBytes = 4096
		payload := make([]byte, totalBytes)
		if _, err := rand.Read(payload); err != nil {
			t.Fatalf("rand: %v", err)
		}
		thrStart := time.Now()
		for s := 0; s < totalBytes; s += chunkBytes {
			if err := writeCtx(ctx, conn, payload[s:s+chunkBytes]); err != nil {
				listener.Close()
				t.Fatalf("Write at %d: %v", s, err)
			}
		}
		got := make([]byte, totalBytes)
		if err := readFullCtx(ctx, conn, got); err != nil {
			listener.Close()
			t.Fatalf("ReadFull of the echoed payload: %v", err)
		}
		thrElapsed := time.Since(thrStart)
		sentSum := sha256.Sum256(payload)
		gotSum := sha256.Sum256(got)
		sentHex, gotHex := hex.EncodeToString(sentSum[:]), hex.EncodeToString(gotSum[:])
		if sentHex != gotHex {
			listener.Close()
			t.Fatalf("sha256 mismatch: sent %s got %s", sentHex, gotHex)
		}
		t.Logf("sha256: %s (equal)", sentHex)
		t.Logf("throughput: %d bytes in %v (%.1f KiB/s)", totalBytes, thrElapsed, float64(totalBytes)/1024/thrElapsed.Seconds())

		// ---- Latency: 20 sequential 1 KiB echo round trips. ----
		const latencyRuns = 20
		const latencyBytes = 1024
		msg := bytes.Repeat([]byte("y"), latencyBytes)
		rtts := make([]float64, 0, latencyRuns)
		for i := 0; i < latencyRuns; i++ {
			one := make([]byte, latencyBytes)
			at := time.Now()
			if err := writeCtx(ctx, conn, msg); err != nil {
				listener.Close()
				t.Fatalf("latency write %d: %v", i, err)
			}
			if err := readFullCtx(ctx, conn, one); err != nil {
				listener.Close()
				t.Fatalf("latency read %d: %v", i, err)
			}
			if !bytes.Equal(one, msg) {
				listener.Close()
				t.Fatalf("latency echo %d differs", i)
			}
			rtts = append(rtts, time.Since(at).Seconds()*1000/2) // one-way RTT: half the echo time
		}
		p := func(q float64) float64 {
			s := append([]float64(nil), rtts...)
			sort.Float64s(s)
			return s[int(float64(len(s)-1)*q)]
		}
		t.Logf("latency: p50 %.1f ms, p95 %.1f ms one-way over %d echoes", p(0.50), p(0.95), latencyRuns)

		dc := conn.(*dialConn)
		cs := dc.Stats()
		t.Logf("client stats: FramesIn=%d FramesOut=%d BytesIn=%d BytesOut=%d", cs.FramesIn, cs.FramesOut, cs.BytesIn, cs.BytesOut)

		sconn := (<-serverConns).(*Conn)
		ss2 := sconn.Stats()
		t.Logf("server stats: FramesIn=%d FramesOut=%d BytesIn=%d BytesOut=%d", ss2.FramesIn, ss2.FramesOut, ss2.BytesIn, ss2.BytesOut)
		t.Logf("elapsed wall time: %v", time.Since(start))

		// Close the client, then the listener.
		conn.Close()
		listener.Close()

		// Cleanup receipt: leftover frames (e.g. shutdown RSTs stranded in
		// the down queue once the client poller is gone) are drained raw.
		drainLiveQueues(t, ctx, client, admin, cfg.Up, cfg.Down)

		// ensure must have changed nothing: retention is still 86400.
		attrs, err := admin.GetQueueAttributes(ctx, cfg.Up, []string{attrRetention, attrVisibility})
		if err != nil {
			t.Fatalf("GetQueueAttributes(up): %v", err)
		}
		if attrs[attrRetention] != "86400" {
			t.Fatalf("up queue MessageRetentionPeriod changed to %s, want 86400", attrs[attrRetention])
		}
		t.Logf("up queue MessageRetentionPeriod after the run: %s seconds (unchanged)", attrs[attrRetention])
		downAttrs, err := admin.GetQueueAttributes(ctx, cfg.Down, []string{attrRetention})
		if err != nil {
			t.Fatalf("GetQueueAttributes(down): %v", err)
		}
		if downAttrs[attrRetention] != "86400" {
			t.Fatalf("down queue MessageRetentionPeriod changed to %s, want 86400", downAttrs[attrRetention])
		}
		t.Logf("down queue MessageRetentionPeriod after the run: %s seconds (unchanged)", downAttrs[attrRetention])

		// ---- Raw-binary probe: informational. ----
		verdict := liveRawProbe(t, ctx, clientCfg, cfg.Up)
		t.Logf("raw-binary verdict: %s", verdict)
		// The probe leaves nothing behind either.
		drainLiveQueues(t, ctx, client, admin, cfg.Up, cfg.Down)

		// ---- Invalid key negative: a clean auth-type error, no panic. ----
		badCfg := &Config{
			Up:            cfg.Up,
			Down:          cfg.Down,
			Region:        cfg.Region,
			AccessKey:     cfg.AccessKey,
			SecretKey:     "invalid",
			Provision:     ProvisionEnsure,
			RetentionSecs: 86400,
		}
		badSS := &internet.MemoryStreamConfig{ProtocolName: protocolName, ProtocolSettings: badCfg}
		dialDone := make(chan error, 1)
		go func() {
			_, derr := Dial(ctx, net.TCPDestination(net.LocalHostIP, 443), badSS)
			dialDone <- derr
		}()
		select {
		case derr := <-dialDone:
			if derr == nil {
				t.Fatal("Dial with an invalid secret key succeeded, want an auth-type error")
			}
			code, status := apiError(derr)
			t.Logf("invalid key: Dial failed within the timeout: HTTP %d code %s: %v", status, code, derr)
			if !strings.Contains(strings.ToLower(derr.Error()), "accessdenied") && status != 403 {
				t.Fatalf("Dial with an invalid secret key failed with a non-auth error: %v", derr)
			}
		case <-ctx.Done():
			t.Fatalf("Dial with an invalid secret key did not return in time: %v", ctx.Err())
		}
		// The failed dial leaves no messages behind.
		drainLiveQueues(t, ctx, client, admin, cfg.Up, cfg.Down)
	})
}
