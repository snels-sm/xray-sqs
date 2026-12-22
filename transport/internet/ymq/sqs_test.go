package ymq

import (
	"context"
	"net/http"
	"os"
	"reflect"
	"testing"
	"time"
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
