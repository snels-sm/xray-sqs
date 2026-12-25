package ymq

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
)

func TestClient(t *testing.T) {
	ctx := context.Background()

	t.Run("defaults", func(t *testing.T) {
		q, err := NewQueueClient(ctx, ClientConfig{AccessKey: "ak", SecretKey: "sk"}, nil)
		if err != nil {
			t.Fatalf("NewQueueClient: %v", err)
		}
		opts := q.(*sqsQueue).client.Options()
		if opts.Region != DefaultRegion {
			t.Errorf("Region = %q, want %q", opts.Region, DefaultRegion)
		}
		if got := opts.BaseEndpoint; got == nil || *got != DefaultEndpoint {
			t.Errorf("BaseEndpoint = %v, want %q", got, DefaultEndpoint)
		}
		creds, err := opts.Credentials.Retrieve(ctx)
		if err != nil {
			t.Fatalf("Retrieve credentials: %v", err)
		}
		if creds.AccessKeyID != "ak" || creds.SecretAccessKey != "sk" || creds.SessionToken != "" {
			t.Errorf("credentials = %q/%q/%q, want ak/sk/empty", creds.AccessKeyID, creds.SecretAccessKey, creds.SessionToken)
		}
		if opts.HTTPClient == nil {
			t.Error("HTTPClient = nil, want the xdrive service client")
		}
	})

	t.Run("given values win", func(t *testing.T) {
		cfg := ClientConfig{
			Region:    "my-region",
			Endpoint:  "https://queues.example.com",
			AccessKey: "ak",
			SecretKey: "sk",
		}
		if filled := cfg.WithDefaults(); filled.Region != "my-region" || filled.Endpoint != "https://queues.example.com" {
			t.Errorf("WithDefaults changed given values: %+v", filled)
		}
		q, err := NewQueueClient(ctx, cfg, nil)
		if err != nil {
			t.Fatalf("NewQueueClient: %v", err)
		}
		opts := q.(*sqsQueue).client.Options()
		if opts.Region != "my-region" {
			t.Errorf("Region = %q, want my-region", opts.Region)
		}
		if got := opts.BaseEndpoint; got == nil || *got != "https://queues.example.com" {
			t.Errorf("BaseEndpoint = %v, want https://queues.example.com", got)
		}
	})

	t.Run("empty access key", func(t *testing.T) {
		if _, err := NewQueueClient(ctx, ClientConfig{SecretKey: "sk"}, nil); err == nil {
			t.Error("NewQueueClient with empty accessKey succeeded, want an error")
		}
	})

	t.Run("empty secret key", func(t *testing.T) {
		if _, err := NewQueueClient(ctx, ClientConfig{AccessKey: "ak"}, nil); err == nil {
			t.Error("NewQueueClient with empty secretKey succeeded, want an error")
		}
	})

	t.Run("no response header timeout under the long poll", func(t *testing.T) {
		q, err := NewQueueClient(ctx, ClientConfig{AccessKey: "ak", SecretKey: "sk"}, nil)
		if err != nil {
			t.Fatalf("NewQueueClient: %v", err)
		}
		tr := q.(*sqsQueue).httpClient.Transport
		if tr == nil {
			t.Fatal("Transport = nil")
		}
		timeouts := headerTimeouts(tr)
		if len(timeouts) == 0 {
			t.Fatal("no *http.Transport found under the client's transport")
		}
		for _, to := range timeouts {
			if to != 0 && to < 25*time.Second {
				t.Errorf("ResponseHeaderTimeout = %v under the transport, want unset or >= 25s: a 20s long poll is quiet for its whole wait", to)
			}
		}
	})
}

// headerTimeouts walks a transport, through pointers, interfaces and struct
// fields, and collects the ResponseHeaderTimeout of every *http.Transport it
// reaches. The service client wraps its transports in unexported types, so a
// type assert cannot reach them from this package.
func headerTimeouts(tr http.RoundTripper) []time.Duration {
	httpTransportType := reflect.TypeOf((*http.Transport)(nil))
	seen := make(map[uintptr]bool)
	var walk func(v reflect.Value, depth int) []time.Duration
	walk = func(v reflect.Value, depth int) []time.Duration {
		var out []time.Duration
		if depth > 8 || !v.IsValid() {
			return out
		}
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return out
			}
			return walk(v.Elem(), depth+1)
		case reflect.Ptr:
			if v.Type() == httpTransportType {
				if p := v.Pointer(); seen[p] {
					return out
				} else {
					seen[p] = true
				}
				return []time.Duration{time.Duration(v.Elem().FieldByName("ResponseHeaderTimeout").Int())}
			}
			if v.IsNil() {
				return out
			}
			if p := v.Pointer(); seen[p] {
				return out
			} else {
				seen[p] = true
			}
			return walk(v.Elem(), depth+1)
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				out = append(out, walk(v.Field(i), depth+1)...)
			}
		}
		return out
	}
	return walk(reflect.ValueOf(tr), 0)
}

func TestFakeQueue(t *testing.T) {
	const url = "https://queue/up"

	t.Run("round trip", func(t *testing.T) {
		f := NewFakeQueue()
		ctx := context.Background()
		if err := f.SendMessage(ctx, url, "a"); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
		if err := f.SendMessageBatch(ctx, url, []string{"b", "c"}); err != nil {
			t.Fatalf("SendMessageBatch: %v", err)
		}
		if got, want := f.Bodies(url), []string{"a", "b", "c"}; !equal(got, want) {
			t.Fatalf("Bodies = %v, want %v", got, want)
		}
		// Visibility 0 keeps the messages re-receivable; hiding is its own
		// subtest on the fake clock.
		msgs, err := f.ReceiveMessage(ctx, url, 10, 0, 0)
		if err != nil {
			t.Fatalf("ReceiveMessage: %v", err)
		}
		if len(msgs) != 3 {
			t.Fatalf("received %d messages, want 3", len(msgs))
		}
		for i, want := range []string{"a", "b", "c"} {
			if msgs[i].Body != want {
				t.Errorf("message %d = %q, want %q (FIFO)", i, msgs[i].Body, want)
			}
			if msgs[i].ReceiveCount != 1 {
				t.Errorf("message %d ReceiveCount = %d, want 1", i, msgs[i].ReceiveCount)
			}
		}
		if err := f.DeleteMessageBatch(ctx, url, []string{msgs[0].ReceiptHandle, msgs[2].ReceiptHandle}); err != nil {
			t.Fatalf("DeleteMessageBatch: %v", err)
		}
		if got, want := f.Bodies(url), []string{"b"}; !equal(got, want) {
			t.Fatalf("Bodies after delete = %v, want %v", got, want)
		}
		msgs, err = f.ReceiveMessage(ctx, url, 10, 0, 0)
		if err != nil {
			t.Fatalf("ReceiveMessage: %v", err)
		}
		if len(msgs) != 1 || msgs[0].Body != "b" {
			t.Fatalf("received %v, want only b", msgs)
		}
		// A deleted handle deletes again without error, and an unknown handle
		// never fails the batch.
		if err := f.DeleteMessageBatch(ctx, url, []string{msgs[0].ReceiptHandle, "rh-unknown", msgs[0].ReceiptHandle}); err != nil {
			t.Fatalf("DeleteMessageBatch with stale and unknown handles: %v", err)
		}
		if got := f.Bodies(url); len(got) != 0 {
			t.Fatalf("Bodies = %v, want empty", got)
		}
	})

	t.Run("visibility on the fake clock", func(t *testing.T) {
		f := NewFakeQueue()
		now := time.Unix(1000, 0)
		f.Now = func() time.Time { return now }
		ctx := context.Background()
		if err := f.SendMessage(ctx, url, "m"); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
		msgs, err := f.ReceiveMessage(ctx, url, 10, 20, 30)
		if err != nil {
			t.Fatalf("ReceiveMessage: %v", err)
		}
		if len(msgs) != 1 {
			t.Fatalf("received %d messages, want 1", len(msgs))
		}
		for _, step := range []struct {
			advance time.Duration
			want    int
		}{{10 * time.Second, 0}, {19 * time.Second, 0}, {2 * time.Second, 1}} {
			now = now.Add(step.advance)
			msgs, err := f.ReceiveMessage(ctx, url, 10, 20, 30)
			if err != nil {
				t.Fatalf("ReceiveMessage: %v", err)
			}
			if len(msgs) != step.want {
				t.Errorf("after +%s received %d messages, want %d", step.advance, len(msgs), step.want)
			}
			if step.want == 1 && msgs[0].ReceiveCount != 2 {
				t.Errorf("ReceiveCount = %d, want 2 after the second receive", msgs[0].ReceiveCount)
			}
		}
	})

	t.Run("maxNumberOfMessages caps the batch", func(t *testing.T) {
		f := NewFakeQueue()
		ctx := context.Background()
		if err := f.SendMessageBatch(ctx, url, []string{"1", "2", "3", "4", "5"}); err != nil {
			t.Fatalf("SendMessageBatch: %v", err)
		}
		msgs, err := f.ReceiveMessage(ctx, url, 2, 0, 30)
		if err != nil {
			t.Fatalf("ReceiveMessage: %v", err)
		}
		if len(msgs) != 2 || msgs[0].Body != "1" || msgs[1].Body != "2" {
			t.Fatalf("received %v, want the first 2 in FIFO order", msgs)
		}
	})

	t.Run("drop", func(t *testing.T) {
		f := NewFakeQueue()
		ctx := context.Background()
		f.DropNext = true
		if err := f.SendMessage(ctx, url, "lost"); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
		f.DropNext = true
		if err := f.SendMessageBatch(ctx, url, []string{"lost", "also lost"}); err != nil {
			t.Fatalf("SendMessageBatch: %v", err)
		}
		if got := f.Bodies(url); len(got) != 0 {
			t.Fatalf("Bodies = %v, want empty after drops", got)
		}
		if err := f.SendMessage(ctx, url, "kept"); err != nil {
			t.Fatalf("SendMessage after the hook was consumed: %v", err)
		}
		if got, want := f.Bodies(url), []string{"kept"}; !equal(got, want) {
			t.Fatalf("Bodies = %v, want %v", got, want)
		}
	})

	t.Run("duplicate", func(t *testing.T) {
		f := NewFakeQueue()
		ctx := context.Background()
		f.DuplicateNext = true
		if err := f.SendMessage(ctx, url, "x"); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}
		if got, want := f.Bodies(url), []string{"x", "x"}; !equal(got, want) {
			t.Fatalf("Bodies = %v, want %v", got, want)
		}
		f.DuplicateNext = true
		if err := f.SendMessageBatch(ctx, url, []string{"y", "z"}); err != nil {
			t.Fatalf("SendMessageBatch: %v", err)
		}
		if got, want := f.Bodies(url), []string{"x", "x", "y", "y", "z", "z"}; !equal(got, want) {
			t.Fatalf("Bodies = %v, want %v", got, want)
		}
	})

	t.Run("reorder", func(t *testing.T) {
		f := NewFakeQueue()
		ctx := context.Background()
		f.ReorderNext = []int{2, 0, 1}
		if err := f.SendMessageBatch(ctx, url, []string{"a", "b", "c"}); err != nil {
			t.Fatalf("SendMessageBatch: %v", err)
		}
		if got, want := f.Bodies(url), []string{"c", "a", "b"}; !equal(got, want) {
			t.Fatalf("Bodies = %v, want %v", got, want)
		}
		f.ReorderNext = []int{0, 0}
		if err := f.SendMessageBatch(ctx, url, []string{"a", "b"}); err == nil {
			t.Error("SendMessageBatch with a broken permutation succeeded, want an error")
		}
	})

	t.Run("failing send", func(t *testing.T) {
		f := NewFakeQueue()
		ctx := context.Background()
		wantErr := context.DeadlineExceeded
		f.FailNextSend = wantErr
		if err := f.SendMessage(ctx, url, "a"); err != wantErr {
			t.Fatalf("SendMessage error = %v, want %v", err, wantErr)
		}
		f.FailNextSend = wantErr
		if err := f.SendMessageBatch(ctx, url, []string{"b"}); err != wantErr {
			t.Fatalf("SendMessageBatch error = %v, want %v", err, wantErr)
		}
		if got := f.Bodies(url); len(got) != 0 {
			t.Fatalf("Bodies = %v, want empty after failed sends", got)
		}
		if err := f.SendMessage(ctx, url, "kept"); err != nil {
			t.Fatalf("SendMessage after the hook was consumed: %v", err)
		}
		if got, want := f.Bodies(url), []string{"kept"}; !equal(got, want) {
			t.Fatalf("Bodies = %v, want %v", got, want)
		}
	})

	t.Run("on send", func(t *testing.T) {
		f := NewFakeQueue()
		ctx := context.Background()
		var seen []string
		f.OnSend = func(queueURL, body string) {
			if queueURL != url {
				t.Errorf("OnSend queueURL = %q, want %q", queueURL, url)
			}
			seen = append(seen, body)
			if got := f.Bodies(url); len(got) == 0 {
				t.Error("OnSend ran before the body was in the queue")
			}
		}
		if err := f.SendMessageBatch(ctx, url, []string{"a", "b"}); err != nil {
			t.Fatalf("SendMessageBatch: %v", err)
		}
		if !equal(seen, []string{"a", "b"}) {
			t.Fatalf("OnSend saw %v, want [a b]", seen)
		}
	})

	t.Run("cancelled context returns promptly", func(t *testing.T) {
		f := NewFakeQueue()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := f.ReceiveMessage(ctx, url, 10, 20, 30); err == nil {
			t.Error("ReceiveMessage on a cancelled context succeeded, want an error")
		}
		if err := f.SendMessage(ctx, url, "a"); err == nil {
			t.Error("SendMessage on a cancelled context succeeded, want an error")
		}
		if err := f.DeleteMessageBatch(ctx, url, []string{"rh-1"}); err == nil {
			t.Error("DeleteMessageBatch on a cancelled context succeeded, want an error")
		}
	})
}

// fakeSqsBridge stands in for the SQS-compatible service on the wire: it
// speaks enough of the JSON protocol (the pattern of provision_test.go) for
// the SDK client to drive a FakeQueue, so a test exercises the real
// SendMessageBatch chunking of sqsQueue with the fake behind the transport.
// A batch the fake rejects comes back as the modeled BatchRequestTooLong
// error, the code the service returns for a batch whose bodies pass the
// queue's size limit. observe, when not nil, sees every wire batch with its
// entry count and cumulative body bytes, accepted or rejected.
func fakeSqsBridge(t *testing.T, f *FakeQueue, observe func(entries, bytes int)) *sqsQueue {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		if !strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".SendMessageBatch") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#UnsupportedOperation"}`))
			return
		}
		body, _ := io.ReadAll(r.Body)
		var in struct {
			QueueUrl string `json:"QueueUrl"`
			Entries  []struct {
				Id          string `json:"Id"`
				MessageBody string `json:"MessageBody"`
			} `json:"Entries"`
		}
		if err := json.Unmarshal(body, &in); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#InvalidParameterValue"}`))
			return
		}
		bodies := make([]string, len(in.Entries))
		total := 0
		for i, e := range in.Entries {
			bodies[i] = e.MessageBody
			total += len(e.MessageBody)
		}
		if observe != nil {
			observe(len(in.Entries), total)
		}
		if err := f.SendMessageBatch(r.Context(), in.QueueUrl, bodies); err != nil {
			w.Header().Set("X-Amzn-Query-Error", "AWS.SimpleQueueService.BatchRequestTooLong;Sender")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintf(w, `{"__type":"com.amazonaws.sqs#BatchRequestTooLong","message":%q}`, err.Error())
			return
		}
		successful := make([]map[string]string, len(in.Entries))
		for i, e := range in.Entries {
			sum := md5.Sum([]byte(e.MessageBody))
			successful[i] = map[string]string{"Id": e.Id, "MD5OfMessageBody": hex.EncodeToString(sum[:])}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"Successful": successful})
	}))
	t.Cleanup(srv.Close)
	return &sqsQueue{
		client: sqs.New(sqs.Options{
			Region:       DefaultRegion,
			BaseEndpoint: aws.String(srv.URL),
			Credentials:  credentials.NewStaticCredentialsProvider("ak", "sk", ""),
			HTTPClient:   srv.Client(),
		}),
		httpClient: srv.Client(),
	}
}

// TestBatchCumulativeCap pushes 20 bodies of 64 KiB of crypto/rand through
// the real SendMessageBatch chunking with the fake service behind the wire.
// The bodies are base64 like every body this transport puts on the wire
// (frame.Encode), which also keeps them byte-exact across the bridge's JSON.
//
// Limit semantics relied on: a queue's MaximumMessageSize caps one message
// at 262144 bytes (Yandex Message Queue: the attribute accepts 1024..262144,
// default 262144, and the deployed pair reports 262144), and the batch total
// shares that cap: AWS documents SendMessageBatch's individual and total
// payload size as one shared limit and returns BatchRequestTooLong ("The
// length of all the messages put together is more than the limit"). Ten of
// these bodies are 873,840 bytes of body alone, so the service rejects such
// a batch: the transport must chunk by cumulative bytes, not only by the
// 10-entry limit.
func TestBatchCumulativeCap(t *testing.T) {
	const (
		url     = "https://queue/up"
		n       = 20
		bodyLen = 64 * 1024
	)
	f := NewFakeQueue()
	f.MaxBatchBytes = 262144 // the service's MaximumMessageSize
	q := fakeSqsBridge(t, f, nil)

	bodies := make([]string, n)
	for i := range bodies {
		b := make([]byte, bodyLen)
		if _, err := rand.Read(b); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		bodies[i] = base64.StdEncoding.EncodeToString(b)
	}

	if err := q.SendMessageBatch(context.Background(), url, bodies); err != nil {
		t.Fatalf("SendMessageBatch: %v", err)
	}

	// Every wire batch stayed inside the service cap, however the chunking
	// picked its sizes.
	if seen := f.MaxBatchSizeSeen(); seen > 262144 {
		t.Errorf("largest batch = %d bytes, over the 262144-byte service cap", seen)
	}
	// All bodies arrived, in order: the adapter sends its batch calls
	// serially and the fake keeps arrival order.
	got := f.Bodies(url)
	if len(got) != len(bodies) {
		t.Fatalf("the queue holds %d bodies, want %d", len(got), len(bodies))
	}
	for i := range bodies {
		if got[i] != bodies[i] {
			t.Fatalf("queue body %d is not the body sent (len %d, want %d)", i, len(got[i]), len(bodies[i]))
		}
	}
}

// wireBatch is one batch call the bridge saw on the wire.
type wireBatch struct {
	entries int
	bytes   int
}

// TestBatchMixedSizes sends bodies of 1 B, 200 KB, 64 KB, 64 KB and 10 B
// through the real chunking: both limits must hold on every wire call and
// every body must come out in order. The bodies are printable ASCII, which
// survives the bridge's JSON byte-exact.
func TestBatchMixedSizes(t *testing.T) {
	const url = "https://queue/up"
	fill := func(n int) string {
		b := make([]byte, n)
		if _, err := rand.Read(b); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		for i := range b {
			b[i] = 'a' + b[i]%26
		}
		return string(b)
	}
	bodies := []string{fill(1), fill(200 * 1024), fill(64 * 1024), fill(64 * 1024), fill(10)}

	f := NewFakeQueue()
	f.MaxBatchBytes = 262144 // the service's MaximumMessageSize
	var mu sync.Mutex
	var wire []wireBatch
	q := fakeSqsBridge(t, f, func(entries, bytes int) {
		mu.Lock()
		wire = append(wire, wireBatch{entries, bytes})
		mu.Unlock()
	})

	if err := q.SendMessageBatch(context.Background(), url, bodies); err != nil {
		t.Fatalf("SendMessageBatch: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	// Expected grouping: the 200 KB body stays with the 1 B one (200001 ≤
	// 245760), but a 64 KB body beside it would pass the byte cap, so the
	// three small bodies travel together in the second call.
	wantSizes := []int{1 + 200*1024, 64*1024 + 64*1024 + 10}
	wantEntries := []int{2, 3}
	if len(wire) != len(wantSizes) {
		t.Fatalf("%d wire batches, want %d: %+v", len(wire), len(wantSizes), wire)
	}
	for i, w := range wire {
		if w.entries != wantEntries[i] || w.bytes != wantSizes[i] {
			t.Errorf("batch %d = %d entries / %d bytes, want %d / %d", i, w.entries, w.bytes, wantEntries[i], wantSizes[i])
		}
		if w.entries > sqsBatchMaxEntries {
			t.Errorf("batch %d carries %d entries, over the entry cap", i, w.entries)
		}
		if w.bytes > 262144 {
			t.Errorf("batch %d = %d bytes, over the service cap", i, w.bytes)
		}
	}
	if seen := f.MaxBatchSizeSeen(); seen > sqsBatchMaxBytes {
		t.Errorf("largest batch = %d bytes, over the %d-byte chunk cap", seen, sqsBatchMaxBytes)
	}

	got := f.Bodies(url)
	if len(got) != len(bodies) {
		t.Fatalf("the queue holds %d bodies, want %d", len(got), len(bodies))
	}
	for i := range bodies {
		if got[i] != bodies[i] {
			t.Fatalf("queue body %d is not the body sent (len %d, want %d)", i, len(got[i]), len(bodies[i]))
		}
	}
}

func equal(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// TestLiveProbe checks the real Yandex endpoint: without the credentials in
// the environment it skips; with them, one long poll against YMQ_UP_URL must
// come back without an error. The credentials are never printed.
func TestLiveProbe(t *testing.T) {
	access, secret, up := os.Getenv("YMQ_ACCESS_KEY"), os.Getenv("YMQ_SECRET_KEY"), os.Getenv("YMQ_UP_URL")
	if access == "" || secret == "" || up == "" {
		t.Skip("YMQ_ACCESS_KEY, YMQ_SECRET_KEY and YMQ_UP_URL are needed for the live probe")
	}
	endpoint := os.Getenv("YMQ_ENDPOINT")
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	ctx := context.Background()
	q, err := NewQueueClient(ctx, ClientConfig{
		Endpoint:  endpoint,
		AccessKey: access,
		SecretKey: secret,
	}, nil)
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	msgs, err := q.ReceiveMessage(ctx, up, 1, 1, 1)
	if err != nil {
		t.Fatalf("live ReceiveMessage failed: %v", err)
	}
	t.Logf("live probe: long poll answered, %d message(s) received", len(msgs))
}

// TestQueueClientStreamTLS builds the queue client the way the hybrid dial
// does, from the outbound's stream settings under security tls, against an
// httptest TLS server whose certificate names its own host, trusted through
// a certificate of the same settings. The stream's peer is another host:
// its server name, its pinned certificate hashes and the fronting
// destination must not reach the queue connection, which verifies the
// service under the service's own name, so SendMessage succeeds. The
// settings handed in are not modified.
func TestQueueClientStreamTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		var in struct {
			QueueUrl    string `json:"QueueUrl"`
			MessageBody string `json:"MessageBody"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		sum := md5.Sum([]byte(in.MessageBody))
		_ = json.NewEncoder(w).Encode(map[string]string{"MessageId": "id", "MD5OfMessageBody": hex.EncodeToString(sum[:])})
	}))
	defer srv.Close()
	ca := &xtls.Certificate{
		Certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}),
		Usage:       xtls.Certificate_AUTHORITY_VERIFY,
	}
	sock := &internet.SocketConfig{Mark: 33}
	fronting := xnet.TCPDestination(xnet.LocalHostIP, 1)
	wrongPin := [][]byte{make([]byte, 32)}
	for _, tc := range []struct {
		name string
		tls  *xtls.Config
		dest *xnet.Destination
	}{
		{"server name of the stream's host", &xtls.Config{ServerName: "cdn.example.org", Certificate: []*xtls.Certificate{ca}}, nil},
		{"pin of the stream's host", &xtls.Config{PinnedPeerCertSha256: wrongPin, Certificate: []*xtls.Certificate{ca}}, nil},
		{"fronting destination of the stream", &xtls.Config{Certificate: []*xtls.Certificate{ca}}, &fronting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ss := &internet.MemoryStreamConfig{Destination: tc.dest, SecurityType: "tls", SecuritySettings: tc.tls, SocketSettings: sock}
			name, pins := tc.tls.ServerName, len(tc.tls.PinnedPeerCertSha256)
			q, err := NewQueueClient(context.Background(), ClientConfig{Endpoint: srv.URL, AccessKey: "ak", SecretKey: "sk"}, ss)
			if err != nil {
				t.Fatalf("NewQueueClient: %v", err)
			}
			if err := q.SendMessage(context.Background(), srv.URL+"/q", "body"); err != nil {
				t.Fatalf("SendMessage under the stream's peer identity: %v", err)
			}
			if tc.tls.ServerName != name || len(tc.tls.PinnedPeerCertSha256) != pins || ss.Destination != tc.dest {
				t.Errorf("the settings handed in were modified: ServerName %q, %d pin(s), Destination %v", tc.tls.ServerName, len(tc.tls.PinnedPeerCertSha256), ss.Destination)
			}
		})
	}
}
