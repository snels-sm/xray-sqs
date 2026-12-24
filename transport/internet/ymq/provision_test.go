package ymq

import (
	"context"
	"encoding/json"
	goerrors "errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	testUpURL   = "https://message-queue.api.cloud.yandex.net/b1g/folder-up/test-queue"
	testDownURL = "https://message-queue.api.cloud.yandex.net/b1g/folder-down/test-queue-down"
)

// fakeQueueURL is the URL fakeAdmin hands out for a queue it creates.
func fakeQueueURL(name string) string {
	return "https://message-queue.api.cloud.yandex.net/fake-folder/" + name
}

// adminQueue is what fakeAdmin keeps per queue name.
type adminQueue struct {
	url   string
	attrs map[string]string
}

// createRecord and setRecord are the mutating calls fakeAdmin answered, as
// they came in.
type createRecord struct {
	name  string
	attrs map[string]string
}

type setRecord struct {
	queueURL string
	attrs    map[string]string
}

// fakeAdmin is an in-memory AdminClient: queues by name, a counter per
// method, one injectable error per method that the next call consumes, and a
// hold per method that keeps its next call until the call's context ends.
// Every call honours its context. CreateQueue on a name the fake already has
// answers QueueNameExists, as the service does for a queue with other
// attributes.
type fakeAdmin struct {
	mu      sync.Mutex
	queues  map[string]*adminQueue
	counts  map[string]int
	nextErr map[string]error
	held    map[string]chan struct{}

	creates []createRecord
	sets    []setRecord
}

func newFakeAdmin() *fakeAdmin {
	return &fakeAdmin{
		queues:  make(map[string]*adminQueue),
		counts:  make(map[string]int),
		nextErr: make(map[string]error),
		held:    make(map[string]chan struct{}),
	}
}

// add queues by name with its URL and attributes; the fake keeps its own
// copy of the attributes.
func (f *fakeAdmin) add(name, url string, attrs map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queues[name] = &adminQueue{url: url, attrs: maps.Clone(attrs)}
}

// failOnce makes the next call of method return err.
func (f *fakeAdmin) failOnce(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextErr[method] = err
}

// hold keeps the next call of method until its context ends; the returned
// channel closes once that call is being held.
func (f *fakeAdmin) hold(method string) <-chan struct{} {
	ch := make(chan struct{})
	f.mu.Lock()
	defer f.mu.Unlock()
	f.held[method] = ch
	return ch
}

// called returns how often method was called.
func (f *fakeAdmin) called(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.counts[method]
}

// total returns how many calls of any method were made.
func (f *fakeAdmin) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.counts {
		n += c
	}
	return n
}

// begin counts the call and returns what it should fail with, if anything:
// the injected error, or the context's error once a held call is released.
func (f *fakeAdmin) begin(ctx context.Context, method string) error {
	f.mu.Lock()
	f.counts[method]++
	err := f.nextErr[method]
	delete(f.nextErr, method)
	held := f.held[method]
	delete(f.held, method)
	f.mu.Unlock()
	if held != nil {
		close(held)
		<-ctx.Done()
		return ctx.Err()
	}
	if err != nil {
		return err
	}
	return ctx.Err()
}

// queueByURLLocked looks a queue up by its URL, as the service does.
func (f *fakeAdmin) queueByURLLocked(queueURL string) *adminQueue {
	for _, q := range f.queues {
		if q.url == queueURL {
			return q
		}
	}
	return nil
}

// GetQueueUrl implements AdminClient.
func (f *fakeAdmin) GetQueueUrl(ctx context.Context, queueName string) (string, error) {
	if err := f.begin(ctx, "GetQueueUrl"); err != nil {
		return "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if q, ok := f.queues[queueName]; ok {
		return q.url, nil
	}
	return "", notFoundErr()
}

// GetQueueAttributes implements AdminClient.
func (f *fakeAdmin) GetQueueAttributes(ctx context.Context, queueURL string, attributeNames []string) (map[string]string, error) {
	if err := f.begin(ctx, "GetQueueAttributes"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.queueByURLLocked(queueURL)
	if q == nil {
		return nil, notFoundErr()
	}
	attrs := make(map[string]string, len(attributeNames))
	for _, name := range attributeNames {
		if v, ok := q.attrs[name]; ok {
			attrs[name] = v
		}
	}
	return attrs, nil
}

// CreateQueue implements AdminClient.
func (f *fakeAdmin) CreateQueue(ctx context.Context, queueName string, attributes map[string]string) (string, error) {
	if err := f.begin(ctx, "CreateQueue"); err != nil {
		return "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.queues[queueName]; ok {
		return "", &types.QueueNameExists{Message: aws.String("A queue with this name already exists.")}
	}
	url := fakeQueueURL(queueName)
	f.queues[queueName] = &adminQueue{url: url, attrs: maps.Clone(attributes)}
	f.creates = append(f.creates, createRecord{name: queueName, attrs: maps.Clone(attributes)})
	return url, nil
}

// SetQueueAttributes implements AdminClient.
func (f *fakeAdmin) SetQueueAttributes(ctx context.Context, queueURL string, attributes map[string]string) error {
	if err := f.begin(ctx, "SetQueueAttributes"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.queueByURLLocked(queueURL)
	if q == nil {
		return notFoundErr()
	}
	maps.Copy(q.attrs, attributes)
	f.sets = append(f.sets, setRecord{queueURL: queueURL, attrs: maps.Clone(attributes)})
	return nil
}

// serviceErr is an error as the SDK hands one over: the operation error
// wrapping the HTTP response error around the API error.
func serviceErr(operation, code string, status int, message string) error {
	return &smithy.OperationError{
		ServiceID:     "SQS",
		OperationName: operation,
		Err: &awshttp.ResponseError{
			RequestID: "req-" + code,
			ResponseError: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
				Err:      &smithy.GenericAPIError{Code: code, Message: message, Fault: smithy.FaultClient},
			},
		},
	}
}

func notFoundErr() error {
	return serviceErr("GetQueueUrl", "AWS.SimpleQueueService.NonExistentQueue", http.StatusBadRequest, "The specified queue does not exist.")
}

func deniedErr(operation string) error {
	return serviceErr(operation, "AccessDenied", http.StatusForbidden, "Access to the resource is denied.")
}

type logLine struct {
	level string
	msg   string
}

// resolve runs ResolveQueues against admin with a log collector.
func resolve(ctx context.Context, admin AdminClient, cfg *Config) (*ResolvedQueues, []logLine, error) {
	var lines []logLine
	res, err := ResolveQueues(ctx, cfg, admin, func(level, msg string) {
		lines = append(lines, logLine{level: level, msg: msg})
	})
	return res, lines, err
}

// logged counts the lines of a level whose message contains substr.
func logged(lines []logLine, level, substr string) int {
	n := 0
	for _, l := range lines {
		if l.level == level && strings.Contains(strings.ToLower(l.msg), strings.ToLower(substr)) {
			n++
		}
	}
	return n
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestProvision(t *testing.T) {
	ctx := context.Background()
	inOrder := map[string]string{attrRetention: "86400", attrVisibility: "30"}
	lowRetention := map[string]string{attrRetention: "60", attrVisibility: "30"}

	t.Run("url references with provision off make no admin call", func(t *testing.T) {
		admin := newFakeAdmin()
		res, lines, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL, Provision: ProvisionOff})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL || res.Down != testDownURL {
			t.Errorf("resolved %q / %q, want the references as they are", res.Up, res.Down)
		}
		if n := admin.total(); n != 0 {
			t.Errorf("admin calls = %d, want 0: provision off must not touch the service", n)
		}
		if len(lines) != 0 {
			t.Errorf("logged %v, want silence", lines)
		}
	})

	t.Run("url references in ensure with the configured retention only read the attributes", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, inOrder)
		admin.add("test-queue-down", testDownURL, inOrder)
		res, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL || res.Down != testDownURL {
			t.Errorf("resolved %q / %q, want the references as they are", res.Up, res.Down)
		}
		if n := admin.called("GetQueueAttributes"); n != 2 {
			t.Errorf("GetQueueAttributes = %d, want 2", n)
		}
		for _, m := range []string{"GetQueueUrl", "CreateQueue", "SetQueueAttributes"} {
			if n := admin.called(m); n != 0 {
				t.Errorf("%s = %d, want 0", m, n)
			}
		}
	})

	t.Run("url references in ensure raise a low retention once", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, lowRetention)
		admin.add("test-queue-down", testDownURL, lowRetention)
		res, lines, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL || res.Down != testDownURL {
			t.Errorf("resolved %q / %q, want the references as they are", res.Up, res.Down)
		}
		want := map[string]string{attrRetention: "86400"}
		if len(admin.sets) != 2 {
			t.Fatalf("SetQueueAttributes calls = %d, want 2", len(admin.sets))
		}
		for _, s := range admin.sets {
			if !reflect.DeepEqual(s.attrs, want) {
				t.Errorf("SetQueueAttributes(%s) = %v, want %v", s.queueURL, s.attrs, want)
			}
		}
		if got := logged(lines, LogInfo, "15 minutes"); got != 2 {
			t.Errorf("raised messages = %d, want 2: %v", got, lines)
		}
		if _, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL}); err != nil {
			t.Fatalf("second ResolveQueues: %v", err)
		}
		if len(admin.sets) != 2 {
			t.Errorf("SetQueueAttributes calls after the second run = %d, want 2", len(admin.sets))
		}
		if n := admin.called("GetQueueAttributes"); n != 4 {
			t.Errorf("GetQueueAttributes = %d after the second run, want 4", n)
		}
	})

	t.Run("url references in warn report a low retention and change nothing", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, lowRetention)
		admin.add("test-queue-down", testDownURL, lowRetention)
		_, lines, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL, Provision: ProvisionWarn})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if n := admin.called("SetQueueAttributes"); n != 0 {
			t.Errorf("SetQueueAttributes = %d, want 0", n)
		}
		if got := logged(lines, LogWarning, "retention"); got != 2 {
			t.Errorf("retention warnings = %d, want 2: %v", got, lines)
		}
	})

	t.Run("a queue with a retention above the configured one is left alone", func(t *testing.T) {
		admin := newFakeAdmin()
		high := map[string]string{attrRetention: "1209600", attrVisibility: "30"}
		admin.add("test-queue", testUpURL, high)
		admin.add("test-queue-down", testDownURL, high)
		_, lines, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if len(admin.sets) != 0 {
			t.Errorf("SetQueueAttributes calls = %d, want 0", len(admin.sets))
		}
		if got := logged(lines, LogWarning, "retention"); got != 0 {
			t.Errorf("retention warnings = %d, want 0: %v", got, lines)
		}
		if got := admin.queues["test-queue"].attrs[attrRetention]; got != "1209600" {
			t.Errorf("retention = %s, want 1209600: never lowered", got)
		}
	})

	t.Run("name references in ensure create the missing queues with the transport's attributes", func(t *testing.T) {
		admin := newFakeAdmin()
		res, lines, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: "test-queue-down"})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		want := map[string]string{
			"VisibilityTimeout":             "30",
			"MessageRetentionPeriod":        "86400",
			"MaximumMessageSize":            "262144",
			"ReceiveMessageWaitTimeSeconds": "20",
		}
		if len(admin.creates) != 2 {
			t.Fatalf("CreateQueue calls = %d, want 2", len(admin.creates))
		}
		for i, name := range []string{"test-queue", "test-queue-down"} {
			if c := admin.creates[i]; c.name != name || !reflect.DeepEqual(c.attrs, want) {
				t.Errorf("CreateQueue #%d = %s %v, want %s %v", i, c.name, c.attrs, name, want)
			}
		}
		if res.Up != fakeQueueURL("test-queue") || res.Down != fakeQueueURL("test-queue-down") {
			t.Errorf("resolved %q / %q, want the URLs of the created queues", res.Up, res.Down)
		}
		if got := logged(lines, LogInfo, "created queue"); got != 2 {
			t.Errorf("created messages = %d, want 2: %v", got, lines)
		}
		if _, _, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: "test-queue-down"}); err != nil {
			t.Fatalf("second ResolveQueues: %v", err)
		}
		if n := admin.called("CreateQueue"); n != 2 {
			t.Errorf("CreateQueue = %d after the second run, want 2", n)
		}
		if n := admin.called("GetQueueUrl"); n != 4 {
			t.Errorf("GetQueueUrl = %d after the second run, want 4", n)
		}
		if n := admin.called("SetQueueAttributes"); n != 0 {
			t.Errorf("SetQueueAttributes = %d, want 0", n)
		}
	})

	t.Run("name references with provision off fail on a missing queue without creating it", func(t *testing.T) {
		admin := newFakeAdmin()
		_, _, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: "test-queue-down", Provision: ProvisionOff})
		if err == nil || !strings.Contains(errText(err), "provision is off") {
			t.Errorf("err = %v, want a complaint that provision is off", err)
		}
		if n := admin.called("CreateQueue"); n != 0 {
			t.Errorf("CreateQueue = %d, want 0", n)
		}
	})

	t.Run("name references with provision off resolve existing queues through GetQueueUrl only", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, lowRetention)
		admin.add("test-queue-down", testDownURL, lowRetention)
		res, lines, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: "test-queue-down", Provision: ProvisionOff})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL || res.Down != testDownURL {
			t.Errorf("resolved %q / %q, want the URLs from the service", res.Up, res.Down)
		}
		if n := admin.called("GetQueueUrl"); n != 2 {
			t.Errorf("GetQueueUrl = %d, want 2", n)
		}
		if admin.called("GetQueueAttributes") != 0 || len(admin.sets) != 0 || len(lines) != 0 {
			t.Errorf("provision off read attributes %d times, set %d times and logged %v", admin.called("GetQueueAttributes"), len(admin.sets), lines)
		}
	})

	t.Run("CreateQueue on a name taken by a different queue is a configuration error", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.failOnce("CreateQueue", serviceErr("CreateQueue", "QueueNameExists", http.StatusBadRequest, "A queue with this name already exists."))
		_, _, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: testDownURL})
		if err == nil || !strings.Contains(errText(err), "exists with different attributes") || !strings.Contains(errText(err), "align the config") {
			t.Errorf("err = %v, want the configuration error", err)
		}
	})

	t.Run("CreateQueue rejected with HTTP 400 is a configuration error", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.failOnce("CreateQueue", serviceErr("CreateQueue", "InvalidAttributeValue", http.StatusBadRequest, "Value for parameter MessageRetentionPeriod is invalid"))
		_, _, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: testDownURL})
		if err == nil || !strings.Contains(errText(err), "exists with different attributes") || !strings.Contains(errText(err), "InvalidAttributeValue") {
			t.Errorf("err = %v, want the configuration error naming the code", err)
		}
	})

	t.Run("a denied administration names the role the service account needs", func(t *testing.T) {
		withQueues := func(admin *fakeAdmin) {
			admin.add("test-queue", testUpURL, lowRetention)
			admin.add("test-queue-down", testDownURL, lowRetention)
		}
		cases := []struct {
			name   string
			method string
			cfg    *Config
			prep   func(admin *fakeAdmin)
		}{
			{"GetQueueAttributes in ensure", "GetQueueAttributes", &Config{Up: testUpURL, Down: testDownURL}, withQueues},
			{"GetQueueAttributes in warn", "GetQueueAttributes", &Config{Up: testUpURL, Down: testDownURL, Provision: ProvisionWarn}, withQueues},
			{"GetQueueUrl", "GetQueueUrl", &Config{Up: "test-queue", Down: testDownURL}, withQueues},
			{"CreateQueue on a missing queue", "CreateQueue", &Config{Up: "test-queue", Down: testDownURL}, func(*fakeAdmin) {}},
			{"SetQueueAttributes", "SetQueueAttributes", &Config{Up: testUpURL, Down: testDownURL}, withQueues},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				admin := newFakeAdmin()
				c.prep(admin)
				admin.failOnce(c.method, deniedErr(c.method))
				_, _, err := resolve(ctx, admin, c.cfg)
				if err == nil || !strings.Contains(errText(err), "ymq.admin") || !strings.Contains(errText(err), `provision: "off"`) {
					t.Errorf("err = %v, want the ymq.admin remedy", err)
				}
				if n := admin.called(c.method); n != 1 {
					t.Errorf("%s = %d, want exactly the denied call", c.method, n)
				}
			})
		}
	})

	t.Run("a denied GetQueueUrl with provision off is a plain error", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.failOnce("GetQueueUrl", deniedErr("GetQueueUrl"))
		_, _, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: testDownURL, Provision: ProvisionOff})
		if err == nil {
			t.Fatal("ResolveQueues succeeded, want the denial")
		}
		if strings.Contains(errText(err), "ymq.admin") {
			t.Errorf("err = %v, want no ymq.admin remedy when provision is off", err)
		}
		if !strings.Contains(errText(err), "AccessDenied") {
			t.Errorf("err = %v, want the service's code", err)
		}
	})

	t.Run("an invalid name is rejected before any call", func(t *testing.T) {
		for _, name := range []string{"bad name!", "тест-queue", "a.fifo", strings.Repeat("q", 81), ""} {
			t.Run(strconv.Quote(name), func(t *testing.T) {
				admin := newFakeAdmin()
				_, _, err := resolve(ctx, admin, &Config{Up: name, Down: testDownURL})
				if err == nil {
					t.Fatalf("name %q accepted", name)
				}
				if name != "" && !strings.Contains(errText(err), "queue name") {
					t.Errorf("err = %v, want the name rejected", err)
				}
				if n := admin.total(); n != 0 {
					t.Errorf("admin calls = %d, want 0", n)
				}
			})
		}
	})

	t.Run("the same reference for up and down is a misconfiguration", func(t *testing.T) {
		admin := newFakeAdmin()
		_, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testUpURL})
		if err == nil || !strings.Contains(errText(err), "same queue") {
			t.Errorf("err = %v, want the same-queue complaint", err)
		}
		if n := admin.total(); n != 0 {
			t.Errorf("admin calls = %d, want 0", n)
		}
	})

	t.Run("two references to one queue are a misconfiguration", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, inOrder)
		_, _, err := resolve(ctx, admin, &Config{Up: "test-queue", Down: testUpURL})
		if err == nil || !strings.Contains(errText(err), "resolve to the same queue") {
			t.Errorf("err = %v, want the resolved same-queue complaint", err)
		}
	})

	t.Run("an unknown provision mode is rejected before any call", func(t *testing.T) {
		admin := newFakeAdmin()
		_, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL, Provision: "maybe"})
		if err == nil || !strings.Contains(errText(err), "unknown provision mode") {
			t.Errorf("err = %v, want the mode rejected", err)
		}
		if n := admin.total(); n != 0 {
			t.Errorf("admin calls = %d, want 0", n)
		}
	})

	t.Run("a retention outside the service's range is rejected before any call", func(t *testing.T) {
		for _, retention := range []int64{30, 2000000} {
			admin := newFakeAdmin()
			_, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL, RetentionSecs: retention})
			if err == nil || !strings.Contains(errText(err), "retentionSecs") {
				t.Errorf("retention %d: err = %v, want the range complaint", retention, err)
			}
			if n := admin.total(); n != 0 {
				t.Errorf("retention %d: admin calls = %d, want 0", retention, n)
			}
		}
	})

	t.Run("a queue that does not report its retention is not touched", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, map[string]string{attrVisibility: "30"})
		_, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL})
		if err == nil || !strings.Contains(errText(err), "does not report") {
			t.Errorf("err = %v, want the missing-attribute complaint", err)
		}
		if len(admin.sets) != 0 {
			t.Errorf("SetQueueAttributes calls = %d, want 0", len(admin.sets))
		}
	})

	t.Run("a cancelled context ends a held call promptly", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, lowRetention)
		admin.add("test-queue-down", testDownURL, lowRetention)
		held := admin.hold("GetQueueAttributes")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL})
			done <- err
		}()
		select {
		case <-held:
		case <-time.After(5 * time.Second):
			t.Fatal("GetQueueAttributes was never called")
		}
		cancel()
		select {
		case err := <-done:
			if !goerrors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want context.Canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("ResolveQueues did not return after the context ended")
		}
		if len(admin.sets) != 0 || len(admin.creates) != 0 {
			t.Errorf("sets = %d, creates = %d after the cancel, want none", len(admin.sets), len(admin.creates))
		}
	})

	t.Run("a context cancelled up front fails before any change", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("test-queue", testUpURL, lowRetention)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := resolve(ctx, admin, &Config{Up: testUpURL, Down: testDownURL})
		if !goerrors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		if len(admin.sets) != 0 {
			t.Errorf("SetQueueAttributes calls = %d, want 0", len(admin.sets))
		}
	})
}

// upQueueList builds the up_queues of a hybrid-server config: one entry
// per reference, each with a distinct hmac key derived from the reference.
func upQueueList(refs ...string) []*UpQueue {
	list := make([]*UpQueue, 0, len(refs))
	for _, ref := range refs {
		list = append(list, &UpQueue{Queue: ref, HmacKey: "key-of-" + ref})
	}
	return list
}

// callsSnapshot returns the fake's per-method call counters as they stand.
func callsSnapshot(admin *fakeAdmin) map[string]int {
	admin.mu.Lock()
	defer admin.mu.Unlock()
	return maps.Clone(admin.counts)
}

// TestProvisionHybridList runs the hybrid-server form: one up queue per
// client, each resolved like a pair's queue with the entry's hmac_key
// copied beside the URL, in the config's order.
func TestProvisionHybridList(t *testing.T) {
	ctx := context.Background()
	inOrder := map[string]string{attrRetention: "86400", attrVisibility: "30"}
	lowRetention := map[string]string{attrRetention: "60", attrVisibility: "30"}
	const (
		clientBURL = "https://message-queue.api.cloud.yandex.net/fake-folder/client-b"
		keyA       = "0123456789abcdef0123456789abcdef"
		keyB       = "key-of-client-b-000000000001"
	)

	t.Run("a URL, a queue with a low retention and a missing one", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("client-a", testUpURL, inOrder)
		admin.add("client-b", clientBURL, lowRetention)
		// The key length is Build's check: the list copies a short key as is.
		cfg := &Config{UpQueues: []*UpQueue{
			{Queue: testUpURL, HmacKey: keyA},     // by URL, in order: only read
			{Queue: "client-b", HmacKey: keyB},    // by name, low retention: raised
			{Queue: "client-c", HmacKey: "short"}, // missing: created
		}}
		res, lines, err := resolve(ctx, admin, cfg)
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != "" || res.Down != "" {
			t.Errorf("pair fields %q / %q, want both empty in the hybrid-server form", res.Up, res.Down)
		}
		wantURLs := []string{testUpURL, clientBURL, fakeQueueURL("client-c")}
		wantKeys := []string{keyA, keyB, "short"}
		if len(res.UpQueues) != len(wantURLs) {
			t.Fatalf("UpQueues = %v, want %d entries in the config's order", res.UpQueues, len(wantURLs))
		}
		for i, q := range res.UpQueues {
			if q.URL != wantURLs[i] {
				t.Errorf("UpQueues[%d].URL = %q, want %q", i, q.URL, wantURLs[i])
			}
			if string(q.Key) != wantKeys[i] {
				t.Errorf("UpQueues[%d].Key = %q, want the entry's hmac_key %q", i, q.Key, wantKeys[i])
			}
		}
		wantCalls := map[string]int{"GetQueueUrl": 2, "GetQueueAttributes": 3, "CreateQueue": 1, "SetQueueAttributes": 1}
		if got := callsSnapshot(admin); !reflect.DeepEqual(got, wantCalls) {
			t.Errorf("admin calls = %v, want exactly %v", got, wantCalls)
		}
		wantAttrs := map[string]string{
			"VisibilityTimeout":             "30",
			"MessageRetentionPeriod":        "86400",
			"MaximumMessageSize":            "262144",
			"ReceiveMessageWaitTimeSeconds": "20",
		}
		if len(admin.creates) != 1 || admin.creates[0].name != "client-c" || !reflect.DeepEqual(admin.creates[0].attrs, wantAttrs) {
			t.Errorf("CreateQueue calls = %+v, want one for client-c with %v", admin.creates, wantAttrs)
		}
		wantSet := map[string]string{attrRetention: "86400"}
		if len(admin.sets) != 1 || admin.sets[0].queueURL != clientBURL || !reflect.DeepEqual(admin.sets[0].attrs, wantSet) {
			t.Errorf("SetQueueAttributes calls = %+v, want one raising %s to %v", admin.sets, clientBURL, wantSet)
		}
		if got := logged(lines, LogInfo, "created queue"); got != 1 {
			t.Errorf("created messages = %d, want 1: %v", got, lines)
		}
		if got := logged(lines, LogInfo, "raised from"); got != 1 {
			t.Errorf("raised messages = %d, want 1: %v", got, lines)
		}

		if _, _, err := resolve(ctx, admin, cfg); err != nil {
			t.Fatalf("second ResolveQueues: %v", err)
		}
		wantCalls = map[string]int{"GetQueueUrl": 4, "GetQueueAttributes": 6, "CreateQueue": 1, "SetQueueAttributes": 1}
		if got := callsSnapshot(admin); !reflect.DeepEqual(got, wantCalls) {
			t.Errorf("admin calls after the second run = %v, want exactly %v", got, wantCalls)
		}
	})

	t.Run("an invalid name in the list is rejected before any call", func(t *testing.T) {
		admin := newFakeAdmin()
		_, _, err := resolve(ctx, admin, &Config{UpQueues: upQueueList("bad name!", "client-b")})
		if err == nil || !strings.Contains(errText(err), "queue name") || !strings.Contains(errText(err), "up_queues[0]") {
			t.Errorf("err = %v, want the first entry's name rejected", err)
		}
		if n := admin.total(); n != 0 {
			t.Errorf("admin calls = %d, want 0", n)
		}
	})

	t.Run("the shared checks reject both hybrid forms before any call", func(t *testing.T) {
		cases := []struct {
			name string
			cfg  *Config
			want string
		}{
			{"server: unknown mode", &Config{UpQueues: upQueueList("client-a"), Provision: "maybe"}, "unknown provision mode"},
			{"server: retention below the range", &Config{UpQueues: upQueueList("client-a"), RetentionSecs: 30}, "retentionSecs"},
			{"client: unknown mode", &Config{Up: testUpURL, Provision: "maybe"}, "unknown provision mode"},
			{"client: retention below the range", &Config{Up: testUpURL, RetentionSecs: 30}, "retentionSecs"},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				admin := newFakeAdmin()
				_, _, err := resolve(ctx, admin, c.cfg)
				if err == nil || !strings.Contains(errText(err), c.want) {
					t.Errorf("err = %v, want the %q complaint", err, c.want)
				}
				if n := admin.total(); n != 0 {
					t.Errorf("admin calls = %d, want 0", n)
				}
			})
		}
	})
}

// TestProvisionHybridDuplicateURL runs the one misconfiguration of the list
// the service cannot catch: two entries that resolve to one queue, by name
// or by URL in any mix, so the clients would read back each other's frames.
// The list stops at the second entry; a third one is never touched.
func TestProvisionHybridDuplicateURL(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		mode string
		refs []string
		want map[string]int
	}{
		{"two names, provision off", ProvisionOff, []string{"client-a", "client-a", "client-c"}, map[string]int{"GetQueueUrl": 2}},
		{"a name and a URL, provision off", ProvisionOff, []string{"client-a", testUpURL, "client-c"}, map[string]int{"GetQueueUrl": 1}},
		{"two URLs, provision off", ProvisionOff, []string{testUpURL, testUpURL, "client-c"}, map[string]int{}},
		{"a name and a URL in ensure", ProvisionEnsure, []string{"client-a", testUpURL, "client-c"}, map[string]int{"GetQueueUrl": 1, "GetQueueAttributes": 2}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			admin := newFakeAdmin()
			admin.add("client-a", testUpURL, map[string]string{attrRetention: "86400", attrVisibility: "30"})
			_, _, err := resolve(ctx, admin, &Config{UpQueues: upQueueList(c.refs...), Provision: c.mode})
			if err == nil || !strings.Contains(errText(err), "two up queues resolve to the same URL") || !strings.Contains(errText(err), testUpURL) {
				t.Errorf("err = %v, want the duplicate-URL complaint naming %s", err, testUpURL)
			}
			if got := callsSnapshot(admin); !reflect.DeepEqual(got, c.want) {
				t.Errorf("admin calls = %v, want exactly %v: nothing beyond the two references, client-c never touched", got, c.want)
			}
		})
	}
}

// TestProvisionHybridClientOffURL runs the hybrid-client form with provision
// off and up given by URL: nothing is called, so admin may be nil.
func TestProvisionHybridClientOffURL(t *testing.T) {
	ctx := context.Background()
	cfg := &Config{Up: testUpURL, HmacKey: "0123456789abcdef", Provision: ProvisionOff}

	t.Run("a nil admin is fine", func(t *testing.T) {
		res, lines, err := resolve(ctx, nil, cfg)
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL || res.Down != "" || len(res.UpQueues) != 0 {
			t.Errorf("resolved %+v, want up alone as given", res)
		}
		if len(lines) != 0 {
			t.Errorf("logged %v, want silence", lines)
		}
	})

	t.Run("a fake admin is not called", func(t *testing.T) {
		admin := newFakeAdmin()
		res, _, err := resolve(ctx, admin, cfg)
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL {
			t.Errorf("resolved %q, want the URL as given", res.Up)
		}
		if n := admin.total(); n != 0 {
			t.Errorf("admin calls = %d, want 0", n)
		}
	})
}

// TestProvisionHybridClientEnsureResolvesUp runs the hybrid-client form in
// ensure: up is resolved and repaired like a pair's queue, and the absence
// of a down queue means nothing else is touched.
func TestProvisionHybridClientEnsureResolvesUp(t *testing.T) {
	ctx := context.Background()
	lowRetention := map[string]string{attrRetention: "60", attrVisibility: "30"}

	t.Run("ensure raises a low retention of up", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("client-up", testUpURL, lowRetention)
		res, lines, err := resolve(ctx, admin, &Config{Up: "client-up", HmacKey: "0123456789abcdef"})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL || res.Down != "" || len(res.UpQueues) != 0 {
			t.Errorf("resolved %+v, want up alone with the service's URL", res)
		}
		want := map[string]int{"GetQueueUrl": 1, "GetQueueAttributes": 1, "SetQueueAttributes": 1}
		if got := callsSnapshot(admin); !reflect.DeepEqual(got, want) {
			t.Errorf("admin calls = %v, want exactly %v", got, want)
		}
		if len(admin.sets) != 1 || admin.sets[0].queueURL != testUpURL {
			t.Errorf("SetQueueAttributes calls = %+v, want one raising %s", admin.sets, testUpURL)
		}
		if got := logged(lines, LogInfo, "raised from"); got != 1 {
			t.Errorf("raised messages = %d, want 1: %v", got, lines)
		}
	})

	t.Run("a name with provision off goes through GetQueueUrl only", func(t *testing.T) {
		admin := newFakeAdmin()
		admin.add("client-up", testUpURL, lowRetention)
		res, lines, err := resolve(ctx, admin, &Config{Up: "client-up", HmacKey: "0123456789abcdef", Provision: ProvisionOff})
		if err != nil {
			t.Fatalf("ResolveQueues: %v", err)
		}
		if res.Up != testUpURL {
			t.Errorf("resolved %q, want the URL from the service", res.Up)
		}
		if want := map[string]int{"GetQueueUrl": 1}; !reflect.DeepEqual(callsSnapshot(admin), want) || len(lines) != 0 {
			t.Errorf("admin calls = %v and logged %v, want exactly GetQueueUrl once and silence", callsSnapshot(admin), lines)
		}
		if got := admin.queues["client-up"].attrs[attrRetention]; got != "60" {
			t.Errorf("retention = %s, want 60: provision off never raises it", got)
		}
	})
}

func TestProvisionAdminClient(t *testing.T) {
	ctx := context.Background()

	t.Run("the raw client shares the queue client's construction", func(t *testing.T) {
		client, err := newSqsClient(ctx, ClientConfig{AccessKey: "ak", SecretKey: "sk"}, nil)
		if err != nil {
			t.Fatalf("newSqsClient: %v", err)
		}
		opts := client.Options()
		if opts.Region != DefaultRegion || aws.ToString(opts.BaseEndpoint) != DefaultEndpoint {
			t.Errorf("region/endpoint = %q/%q, want the defaults", opts.Region, aws.ToString(opts.BaseEndpoint))
		}
		if _, err := newSqsClient(ctx, ClientConfig{}, nil); err == nil {
			t.Error("newSqsClient without keys succeeded, want an error")
		}
		admin, err := newAdminClient(ctx, ClientConfig{AccessKey: "ak", SecretKey: "sk"}, nil)
		if err != nil {
			t.Fatalf("newAdminClient: %v", err)
		}
		if _, ok := admin.(*sqsAdmin); !ok {
			t.Errorf("newAdminClient returned %T, want *sqsAdmin", admin)
		}
	})

	// The service speaks JSON with the SDK; this stands in for it with the
	// responses its error paths give and checks what the adapter sends.
	t.Run("the sqs-backed client makes the four calls and surfaces the service's errors", func(t *testing.T) {
		var mu sync.Mutex
		var targets []string
		var bodies []map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			var v map[string]any
			_ = json.Unmarshal(body, &v)
			mu.Lock()
			targets = append(targets, r.Header.Get("X-Amz-Target"))
			bodies = append(bodies, v)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/x-amz-json-1.0")
			switch {
			case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".GetQueueUrl"):
				if v["QueueName"] == "missing" {
					w.Header().Set("X-Amzn-Query-Error", "AWS.SimpleQueueService.NonExistentQueue;Sender")
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"The specified queue does not exist."}`))
					return
				}
				_, _ = w.Write([]byte(`{"QueueUrl":"https://message-queue.api.cloud.yandex.net/b1g/folder/test-queue"}`))
			case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".GetQueueAttributes"):
				_, _ = w.Write([]byte(`{"Attributes":{"MessageRetentionPeriod":"60","VisibilityTimeout":"30"}}`))
			case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".CreateQueue"):
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#QueueNameExists","message":"A queue with this name already exists."}`))
			case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".SetQueueAttributes"):
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"__type":"AccessDenied","message":"Access to the resource is denied."}`))
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		admin := &sqsAdmin{client: sqs.New(sqs.Options{
			Region:       DefaultRegion,
			BaseEndpoint: aws.String(srv.URL),
			Credentials:  credentials.NewStaticCredentialsProvider("ak", "sk", ""),
			HTTPClient:   srv.Client(),
		})}

		const queueURL = "https://message-queue.api.cloud.yandex.net/b1g/folder/test-queue"
		got, err := admin.GetQueueUrl(ctx, "test-queue")
		if err != nil || got != queueURL {
			t.Errorf("GetQueueUrl = %q, %v, want %s", got, err, queueURL)
		}
		attrs, err := admin.GetQueueAttributes(ctx, queueURL, []string{attrRetention, attrVisibility})
		if want := map[string]string{"MessageRetentionPeriod": "60", "VisibilityTimeout": "30"}; err != nil || !reflect.DeepEqual(attrs, want) {
			t.Errorf("GetQueueAttributes = %v, %v, want %v", attrs, err, want)
		}

		_, err = admin.GetQueueUrl(ctx, "missing")
		if !isQueueNotFound(err) {
			t.Errorf("GetQueueUrl(missing) = %v, want NonExistentQueue", err)
		}
		if code, status := apiError(err); status != http.StatusBadRequest || !strings.Contains(code, "NonExistentQueue") && code != "QueueDoesNotExist" {
			t.Errorf("code/status = %q/%d, want the NonExistentQueue code with 400", code, status)
		}

		_, err = admin.CreateQueue(ctx, "test-queue", queueAttributes(86400))
		if code, status := apiError(err); code != queueNameExistsCode || status != http.StatusBadRequest {
			t.Errorf("CreateQueue code/status = %q/%d, want %s with 400", code, status, queueNameExistsCode)
		}
		if err := admin.SetQueueAttributes(ctx, queueURL, map[string]string{attrRetention: "86400"}); !isPermissionDenied(err) {
			t.Errorf("SetQueueAttributes = %v, want AccessDenied recognised", err)
		}

		mu.Lock()
		defer mu.Unlock()
		wantTargets := []string{"AmazonSQS.GetQueueUrl", "AmazonSQS.GetQueueAttributes", "AmazonSQS.GetQueueUrl", "AmazonSQS.CreateQueue", "AmazonSQS.SetQueueAttributes"}
		if !reflect.DeepEqual(targets, wantTargets) {
			t.Errorf("targets = %v, want %v", targets, wantTargets)
		}
		wantAttrs := map[string]any{
			"VisibilityTimeout":             "30",
			"MessageRetentionPeriod":        "86400",
			"MaximumMessageSize":            "262144",
			"ReceiveMessageWaitTimeSeconds": "20",
		}
		if created, _ := bodies[3]["Attributes"].(map[string]any); !reflect.DeepEqual(created, wantAttrs) {
			t.Errorf("CreateQueue attributes = %v, want %v", created, wantAttrs)
		}
		if set, _ := bodies[4]["Attributes"].(map[string]any); !reflect.DeepEqual(set, map[string]any{"MessageRetentionPeriod": "86400"}) {
			t.Errorf("SetQueueAttributes attributes = %v, want the retention alone", set)
		}
	})
}

// countingAdmin wraps an AdminClient and counts its calls per method.
type countingAdmin struct {
	AdminClient
	mu     sync.Mutex
	counts map[string]int
}

func newCountingAdmin(inner AdminClient) *countingAdmin {
	return &countingAdmin{AdminClient: inner, counts: make(map[string]int)}
}

func (c *countingAdmin) count(method string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counts[method]++
}

// GetQueueUrl implements AdminClient.
func (c *countingAdmin) GetQueueUrl(ctx context.Context, queueName string) (string, error) {
	c.count("GetQueueUrl")
	return c.AdminClient.GetQueueUrl(ctx, queueName)
}

// GetQueueAttributes implements AdminClient.
func (c *countingAdmin) GetQueueAttributes(ctx context.Context, queueURL string, attributeNames []string) (map[string]string, error) {
	c.count("GetQueueAttributes")
	return c.AdminClient.GetQueueAttributes(ctx, queueURL, attributeNames)
}

// CreateQueue implements AdminClient.
func (c *countingAdmin) CreateQueue(ctx context.Context, queueName string, attributes map[string]string) (string, error) {
	c.count("CreateQueue")
	return c.AdminClient.CreateQueue(ctx, queueName, attributes)
}

// SetQueueAttributes implements AdminClient.
func (c *countingAdmin) SetQueueAttributes(ctx context.Context, queueURL string, attributes map[string]string) error {
	c.count("SetQueueAttributes")
	return c.AdminClient.SetQueueAttributes(ctx, queueURL, attributes)
}

func (c *countingAdmin) called(method string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[method]
}

// TestProvisionLive runs ResolveQueues against the real service with the
// queue URLs from the environment, read-only: provision is warn, and the
// counting wrapper fails the test on any mutating call.
func TestProvisionLive(t *testing.T) {
	upURL, downURL := os.Getenv("YMQ_UP_URL"), os.Getenv("YMQ_DOWN_URL")
	accessKey, secretKey := os.Getenv("YMQ_ACCESS_KEY"), os.Getenv("YMQ_SECRET_KEY")
	if accessKey == "" || secretKey == "" || upURL == "" || downURL == "" {
		t.Skip("set YMQ_ACCESS_KEY, YMQ_SECRET_KEY, YMQ_UP_URL and YMQ_DOWN_URL for the live check")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, err := newAdminClient(ctx, ClientConfig{Region: os.Getenv("YMQ_REGION"), AccessKey: accessKey, SecretKey: secretKey}, nil)
	if err != nil {
		t.Fatalf("newAdminClient: %v", err)
	}
	counting := newCountingAdmin(admin)
	res, err := ResolveQueues(ctx, &Config{Up: upURL, Down: downURL, Provision: ProvisionWarn, RetentionSecs: DefaultRetentionSecs}, counting, func(level, msg string) {
		t.Logf("%s: %s", level, msg)
	})
	if err != nil {
		t.Fatalf("ResolveQueues: %v", err)
	}
	if res.Up != upURL || res.Down != downURL {
		t.Errorf("resolved %q / %q, want the URLs from the environment", res.Up, res.Down)
	}
	t.Logf("admin calls: GetQueueUrl=%d GetQueueAttributes=%d CreateQueue=%d SetQueueAttributes=%d",
		counting.called("GetQueueUrl"), counting.called("GetQueueAttributes"), counting.called("CreateQueue"), counting.called("SetQueueAttributes"))
	if created, set := counting.called("CreateQueue"), counting.called("SetQueueAttributes"); created != 0 || set != 0 {
		t.Errorf("the live check must never mutate the account: CreateQueue=%d SetQueueAttributes=%d", created, set)
	}
	if n := counting.called("GetQueueAttributes"); n != 2 {
		t.Errorf("GetQueueAttributes = %d, want 2", n)
	}
}
