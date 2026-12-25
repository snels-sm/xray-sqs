package scenarios

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	goerrors "errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	smithy "github.com/aws/smithy-go"

	"github.com/xtls/xray-core/common/errors"
)

// fakeYMQ stands in for Yandex Message Queue inside the test process. It
// speaks the protocol the aws-sdk-go-v2 service/sqs client sends: one POST
// per call with X-Amz-Target: AmazonSQS.<Action> and a JSON body
// (Content-Type application/x-amz-json-1.0), JSON answers, and errors as an
// HTTP 400/403 with {"__type": ..., "message": ...}. The SDK checks the MD5
// of every body it sends or receives against the service's
// MD5OfMessageBody/MD5OfBody, so the fake computes real MD5s. Queues live in
// memory and are created on first use; a received message is hidden for the
// visibility timeout and is deleted only with its current receipt handle.
// Every action is counted per queue for the test's assertions.
type fakeYMQ struct {
	t                *testing.T
	URL              string // a queue named n lives at URL + "/" + n
	addr             net.Addr
	listener         net.Listener
	server           *http.Server
	mu               sync.Mutex
	queues           map[string]*fakeQueue
	counts           map[string]map[string]int64 // queue name -> action -> calls
	failed           map[string]map[string]int64 // queue name -> delete failure code -> entries
	firstRequestBody map[string]string
	nextID           int64
	changed          chan struct{} // closed and replaced on every state change
}

type fakeMessage struct {
	id        string
	seq       int64 // the message's position in the queue, part of every receipt handle
	body      string
	md5       string
	sentAt    int64 // milliseconds
	handle    string
	visibleAt time.Time
	recvCount int
}

type fakeQueue struct {
	name    string
	url     string
	msgs    []*fakeMessage
	nextSeq int64
}

// The queue attributes the fake reports: what the transport provisions.
const (
	fakeRetentionSecs      = "86400"
	fakeVisibilitySecs     = 30
	fakeReceiveWaitSecs    = "20"
	fakeMaxMessageSize     = "262144"
	fakeMaxReceiveWait     = 50 * time.Millisecond
	receiptHandleIsInvalid = "ReceiptHandleIsInvalid"
)

func newFakeYMQ(t *testing.T) *fakeYMQ {
	t.Helper()
	f := &fakeYMQ{
		t:                t,
		queues:           make(map[string]*fakeQueue),
		counts:           make(map[string]map[string]int64),
		failed:           make(map[string]map[string]int64),
		firstRequestBody: make(map[string]string),
		changed:          make(chan struct{}),
	}
	f.start()
	t.Cleanup(f.stop)
	return f
}

// start serves the fake, on its previous address after a stop.
func (f *fakeYMQ) start() {
	addr := "127.0.0.1:0"
	if f.addr != nil {
		addr = f.addr.String()
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		f.t.Fatalf("fakeYMQ: listen %s: %v", addr, err)
	}
	f.addr = ln.Addr()
	f.URL = "http://" + f.addr.String()
	f.server = &http.Server{Handler: http.HandlerFunc(f.serve)}
	go func() { _ = f.server.Serve(ln) }()
}

// stop drops the listener and every connection at once, like a service
// outage: in-flight long polls fail. Idempotent.
func (f *fakeYMQ) stop() {
	if f.server != nil {
		_ = f.server.Close()
		f.server = nil
	}
}

// restart serves the fake again on the same address; the queues keep their
// messages.
func (f *fakeYMQ) restart() {
	if f.server == nil {
		f.start()
	}
}

func (f *fakeYMQ) queueURL(name string) string {
	return f.URL + "/" + name
}

func (f *fakeYMQ) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	action := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.")
	var req map[string]any
	if err != nil || json.Unmarshal(body, &req) != nil {
		f.answer(w, http.StatusBadRequest, fakeError("MalformedQueryString", "the request body is not JSON"))
		return
	}
	f.mu.Lock()
	if _, seen := f.firstRequestBody[action]; !seen {
		f.firstRequestBody[action] = string(body)
	}
	f.mu.Unlock()

	var status int
	var resp any
	switch action {
	case "GetQueueUrl":
		resp, status = f.getQueueUrl(req)
	case "GetQueueAttributes":
		resp, status = f.getQueueAttributes(req)
	case "SendMessage":
		resp, status = f.sendMessage(req)
	case "SendMessageBatch":
		resp, status = f.sendMessageBatch(req)
	case "ReceiveMessage":
		resp, status = f.receiveMessage(req)
	case "DeleteMessageBatch":
		resp, status = f.deleteMessageBatch(req)
	default:
		status, resp = http.StatusBadRequest, fakeError("UnknownOperation", "the fake knows no action AmazonSQS."+action)
	}
	f.answer(w, status, resp)
}

func (f *fakeYMQ) answer(w http.ResponseWriter, status int, resp any) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	if status != 0 {
		w.WriteHeader(status)
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func fakeError(typ, message string) map[string]any {
	return map[string]any{"__type": typ, "message": message}
}

func str(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func num(m map[string]any, key string) int64 {
	if v, ok := m[key].(float64); ok {
		return int64(v)
	}
	return 0
}

func strs(m map[string]any, key string) []string {
	list, _ := m[key].([]any)
	out := make([]string, 0, len(list))
	for _, v := range list {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func (f *fakeYMQ) count(queue, action string) {
	if f.counts[queue] == nil {
		f.counts[queue] = make(map[string]int64)
	}
	f.counts[queue][action]++
	f.fireLocked()
}

// queueLocked returns the named queue, created on first use.
func (f *fakeYMQ) queueLocked(name string) *fakeQueue {
	q := f.queues[name]
	if q == nil {
		q = &fakeQueue{name: name, url: f.queueURL(name)}
		f.queues[name] = q
	}
	return q
}

// byRequest resolves the QueueUrl of a message action: the queue's name is
// the last path element of the URL, so any URL the client believes in works.
func (f *fakeYMQ) byRequest(req map[string]any, action string) *fakeQueue {
	name := path.Base(strings.TrimRight(str(req, "QueueUrl"), "/"))
	f.count(name, action)
	return f.queueLocked(name)
}

// fireLocked wakes the waiters of a state change; called with mu held.
func (f *fakeYMQ) fireLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fakeYMQ) getQueueUrl(req map[string]any) (any, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := str(req, "QueueName")
	f.count(name, "GetQueueUrl")
	return map[string]any{"QueueUrl": f.queueLocked(name).url}, 0
}

func (f *fakeYMQ) getQueueAttributes(req map[string]any) (any, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.byRequest(req, "GetQueueAttributes")
	visible, hidden := q.pending()
	all := map[string]string{
		"MessageRetentionPeriod":                fakeRetentionSecs,
		"VisibilityTimeout":                     strconv.Itoa(fakeVisibilitySecs),
		"ReceiveMessageWaitTimeSeconds":         fakeReceiveWaitSecs,
		"MaximumMessageSize":                    fakeMaxMessageSize,
		"ApproximateNumberOfMessages":           strconv.Itoa(visible),
		"ApproximateNumberOfMessagesNotVisible": strconv.Itoa(hidden),
	}
	attrs := make(map[string]string)
	for _, n := range strs(req, "AttributeNames") {
		if n == "All" {
			return map[string]any{"Attributes": all}, 0
		}
		if v, ok := all[n]; ok {
			attrs[n] = v
		}
	}
	return map[string]any{"Attributes": attrs}, 0
}

func (f *fakeYMQ) sendMessage(req map[string]any) (any, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.byRequest(req, "SendMessage")
	m := f.append(q, str(req, "MessageBody"))
	f.fireLocked()
	return map[string]any{"MD5OfMessageBody": m.md5, "MessageId": m.id}, 0
}

func (f *fakeYMQ) sendMessageBatch(req map[string]any) (any, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.byRequest(req, "SendMessageBatch")
	entries, _ := req["Entries"].([]any)
	ok := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		entry, _ := e.(map[string]any)
		m := f.append(q, str(entry, "MessageBody"))
		ok = append(ok, map[string]any{"Id": str(entry, "Id"), "MessageId": m.id, "MD5OfMessageBody": m.md5})
	}
	if len(ok) > 0 {
		f.fireLocked()
	}
	return map[string]any{"Successful": ok, "Failed": []any{}}, 0
}

// receiveMessage returns up to MaxNumberOfMessages visible messages at once
// and, when there are none, waits for one up to min(WaitTimeSeconds, 50ms):
// a long poll that never sleeps long. Every returned message gets a fresh
// receipt handle and is hidden for VisibilityTimeout seconds; the system
// attributes asked for are returned, ApproximateReceiveCount included.
func (f *fakeYMQ) receiveMessage(req map[string]any) (any, int) {
	f.mu.Lock()
	q := f.byRequest(req, "ReceiveMessage")
	msgs := q.visible(time.Now())
	f.mu.Unlock()
	if len(msgs) == 0 {
		if wait := time.Duration(num(req, "WaitTimeSeconds")) * time.Second; wait > 0 {
			wait = min(wait, fakeMaxReceiveWait)
			f.mu.Lock()
			changed := f.changed
			f.mu.Unlock()
			timer := time.NewTimer(wait)
			select {
			case <-changed:
				timer.Stop()
			case <-timer.C:
			}
		}
		f.mu.Lock()
		msgs = q.visible(time.Now())
		f.mu.Unlock()
	}

	visibility := num(req, "VisibilityTimeout")
	if visibility <= 0 {
		visibility = fakeVisibilitySecs
	}
	now := time.Now()
	out := make([]map[string]any, 0, len(msgs))
	f.mu.Lock()
	for _, m := range msgs {
		m.recvCount++
		m.handle = fmt.Sprintf("%s-%d-%d", q.name, m.seq, m.recvCount)
		m.visibleAt = now.Add(time.Duration(visibility) * time.Second)
		out = append(out, m.message(strs(req, "AttributeNames"), strs(req, "MessageSystemAttributeNames")))
	}
	if len(out) > 0 {
		f.fireLocked()
	}
	f.mu.Unlock()
	if len(out) == 0 {
		return map[string]any{}, 0
	}
	return map[string]any{"Messages": out}, 0
}

// message renders a message as ReceiveMessage returns it, with the asked-for
// attribute names only.
func (m *fakeMessage) message(attributeNames, systemAttributeNames []string) map[string]any {
	out := map[string]any{
		"MessageId":     m.id,
		"ReceiptHandle": m.handle,
		"MD5OfBody":     m.md5,
		"Body":          m.body,
	}
	attrs := map[string]string{
		"ApproximateReceiveCount": strconv.Itoa(m.recvCount),
		"SentTimestamp":           strconv.FormatInt(m.sentAt, 10),
		"SenderId":                "fake",
	}
	got := make(map[string]string)
	for n, v := range attrs {
		if n == "All" || n == ".*" || contains(systemAttributeNames, n) || contains(attributeNames, n) {
			got[n] = v
		}
	}
	if len(got) > 0 {
		out["Attributes"] = got
	}
	return out
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// A handle the queue no longer knows, because the message is deleted or was
// received again since, is refused as ReceiptHandleIsInvalid.
func (f *fakeYMQ) deleteMessageBatch(req map[string]any) (any, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.byRequest(req, "DeleteMessageBatch")
	entries, _ := req["Entries"].([]any)
	successful := []map[string]any{}
	failed := []map[string]any{}
	for _, e := range entries {
		entry, _ := e.(map[string]any)
		id, handle := str(entry, "Id"), str(entry, "ReceiptHandle")
		if m := q.byHandle(handle); m != nil {
			q.remove(m)
			successful = append(successful, map[string]any{"Id": id})
			continue
		}
		if f.failed[q.name] == nil {
			f.failed[q.name] = make(map[string]int64)
		}
		f.failed[q.name][receiptHandleIsInvalid]++
		failed = append(failed, map[string]any{
			"Id":          id,
			"Code":        receiptHandleIsInvalid,
			"Message":     "The receipt handle provided is not valid.",
			"SenderFault": false,
		})
	}
	if len(successful) > 0 {
		f.fireLocked()
	}
	return map[string]any{"Successful": successful, "Failed": failed}, 0
}

// append adds a message to the queue, visible at once; called with mu held.
func (f *fakeYMQ) append(q *fakeQueue, body string) *fakeMessage {
	f.nextID++
	q.nextSeq++
	sum := md5.Sum([]byte(body))
	m := &fakeMessage{
		id:     strconv.FormatInt(f.nextID, 10),
		seq:    q.nextSeq,
		body:   body,
		md5:    hex.EncodeToString(sum[:]),
		sentAt: time.Now().UnixMilli(),
	}
	m.handle = fmt.Sprintf("%s-%d-0", q.name, m.seq)
	q.msgs = append(q.msgs, m)
	return m
}

// visible returns the messages whose visibility timeout passed, in order.
func (q *fakeQueue) visible(now time.Time) []*fakeMessage {
	var out []*fakeMessage
	for _, m := range q.msgs {
		if !now.Before(m.visibleAt) {
			out = append(out, m)
		}
	}
	return out
}

// byHandle finds the message a receipt handle currently names.
func (q *fakeQueue) byHandle(handle string) *fakeMessage {
	for _, m := range q.msgs {
		if m.handle != "" && m.handle == handle {
			return m
		}
	}
	return nil
}

func (q *fakeQueue) remove(m *fakeMessage) {
	for i, other := range q.msgs {
		if other == m {
			q.msgs = append(q.msgs[:i], q.msgs[i+1:]...)
			return
		}
	}
}

// pending counts the visible and the hidden messages of the queue.
func (q *fakeQueue) pending() (visible, hidden int) {
	now := time.Now()
	for _, m := range q.msgs {
		if now.Before(m.visibleAt) {
			hidden++
		} else {
			visible++
		}
	}
	return
}

// calls returns a copy of the per-action call counts of one queue.
func (f *fakeYMQ) calls(queue string) map[string]int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int64, len(f.counts[queue]))
	for k, v := range f.counts[queue] {
		out[k] = v
	}
	return out
}

// failedDeletes returns a copy of the delete failure codes of one queue.
func (f *fakeYMQ) failedDeletes(queue string) map[string]int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int64, len(f.failed[queue]))
	for k, v := range f.failed[queue] {
		out[k] = v
	}
	return out
}

// leftovers returns the bodies of the messages left in one queue, visible
// or hidden.
func (f *fakeYMQ) leftovers(queue string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.queueLocked(queue)
	out := make([]string, 0, len(q.msgs))
	for _, m := range q.msgs {
		out = append(out, m.body)
	}
	return out
}

// waitFor waits, bounded, until pred holds; it wakes on the fake's state
// changes, never on a timer alone. pred runs without the fake's lock and
// may read the fake's accessors.
func (f *fakeYMQ) waitFor(pred func() bool, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if pred() {
			return nil
		}
		f.mu.Lock()
		changed := f.changed
		f.mu.Unlock()
		if remaining := time.Until(deadline); remaining > 0 {
			timer := time.NewTimer(remaining)
			select {
			case <-changed:
				timer.Stop()
				continue
			case <-timer.C:
			}
		}
		return errors.New("the condition did not hold within ", timeout)
	}
}

// waitIdle waits, bounded, until every queue is empty.
func (f *fakeYMQ) waitIdle(timeout time.Duration) error {
	return f.waitFor(func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, q := range f.queues {
			if len(q.msgs) > 0 {
				return false
			}
		}
		return true
	}, timeout)
}

// requestBody returns the first body the fake saw for an action, "" if none.
func (f *fakeYMQ) requestBody(action string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.firstRequestBody[action]
}

// TestYMQFakeSQSProtocol drives the fake with the SQS client the transport
// uses, so the fake's JSON stays what the SDK sends and parses: MD5s it
// checks, attribute names it asks for, the error shape it surfaces.
func TestYMQFakeSQSProtocol(t *testing.T) {
	t.Parallel()
	fake := newFakeYMQ(t)
	client := sqs.New(sqs.Options{
		Region:       "ru-central1",
		BaseEndpoint: aws.String(fake.URL),
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		HTTPClient:   &http.Client{},
	})
	ctx := context.Background()
	const up = "up"

	got, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(up)})
	if err != nil || aws.ToString(got.QueueUrl) != fake.queueURL(up) {
		t.Fatalf("GetQueueUrl = %q, %v; want %s", aws.ToString(got.QueueUrl), err, fake.queueURL(up))
	}
	queueAttrs := func() map[string]string {
		out, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
			QueueUrl:       aws.String(fake.queueURL(up)),
			AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameAll},
		})
		if err != nil {
			t.Fatalf("GetQueueAttributes: %v", err)
		}
		return out.Attributes
	}
	attrs := queueAttrs()
	if attrs["MessageRetentionPeriod"] != fakeRetentionSecs || attrs["VisibilityTimeout"] != "30" || attrs["ApproximateNumberOfMessages"] != "0" {
		t.Errorf("fresh queue attributes: %v", attrs)
	}

	sent, err := client.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(fake.queueURL(up)), MessageBody: aws.String("one")})
	if err != nil || aws.ToString(sent.MessageId) == "" {
		t.Fatalf("SendMessage = %+v, %v", sent, err)
	}
	batch, err := client.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
		QueueUrl: aws.String(fake.queueURL(up)),
		Entries: []types.SendMessageBatchRequestEntry{
			{Id: aws.String("0"), MessageBody: aws.String("two")},
			{Id: aws.String("1"), MessageBody: aws.String("three")},
		},
	})
	if err != nil || len(batch.Successful) != 2 || len(batch.Failed) != 0 {
		t.Fatalf("SendMessageBatch = %d successful, %d failed, %v", len(batch.Successful), len(batch.Failed), err)
	}
	if attrs = queueAttrs(); attrs["ApproximateNumberOfMessages"] != "3" {
		t.Errorf("queue with three messages reports %v", attrs)
	}

	receive := func() []types.Message {
		out, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:                    aws.String(fake.queueURL(up)),
			MaxNumberOfMessages:         10,
			VisibilityTimeout:           30,
			MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameApproximateReceiveCount},
		})
		if err != nil {
			t.Fatalf("ReceiveMessage: %v", err)
		}
		return out.Messages
	}
	msgs := receive()
	if len(msgs) != 3 {
		t.Fatalf("ReceiveMessage returned %d messages, want 3", len(msgs))
	}
	for i, want := range []string{"one", "two", "three"} {
		if aws.ToString(msgs[i].Body) != want || msgs[i].Attributes["ApproximateReceiveCount"] != "1" {
			t.Errorf("message %d = %q with attributes %v, want %q received once", i, aws.ToString(msgs[i].Body), msgs[i].Attributes, want)
		}
	}
	if again := receive(); len(again) != 0 {
		t.Errorf("ReceiveMessage returned %d hidden messages, want none", len(again))
	}
	if attrs = queueAttrs(); attrs["ApproximateNumberOfMessagesNotVisible"] != "3" {
		t.Errorf("queue with three hidden messages reports %v", attrs)
	}

	handles := make([]types.DeleteMessageBatchRequestEntry, 0, 3)
	for _, m := range msgs {
		handles = append(handles, types.DeleteMessageBatchRequestEntry{Id: aws.String(aws.ToString(m.MessageId)), ReceiptHandle: m.ReceiptHandle})
	}
	deleted, err := client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: aws.String(fake.queueURL(up)), Entries: handles})
	if err != nil || len(deleted.Successful) != 3 || len(deleted.Failed) != 0 {
		t.Fatalf("DeleteMessageBatch = %d successful, %d failed, %v", len(deleted.Successful), len(deleted.Failed), err)
	}
	stale, err := client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: aws.String(fake.queueURL(up)), Entries: handles})
	if err != nil || len(stale.Successful) != 0 || len(stale.Failed) != 3 {
		t.Fatalf("DeleteMessageBatch of stale handles = %d successful, %d failed, %v", len(stale.Successful), len(stale.Failed), err)
	}
	for _, f := range stale.Failed {
		if aws.ToString(f.Code) != receiptHandleIsInvalid {
			t.Errorf("stale handle %s failed with %s, want %s", aws.ToString(f.Id), aws.ToString(f.Code), receiptHandleIsInvalid)
		}
	}
	if failed := fake.failedDeletes(up); failed[receiptHandleIsInvalid] != 3 || len(failed) != 1 {
		t.Errorf("failed deletes = %v, want three %s", failed, receiptHandleIsInvalid)
	}

	_, err = client.ListQueues(ctx, &sqs.ListQueuesInput{})
	var apiErr smithy.APIError
	if !goerrors.As(err, &apiErr) || apiErr.ErrorCode() != "UnknownOperation" {
		t.Errorf("ListQueues against the fake = %v, want an UnknownOperation API error", err)
	}

	calls := fake.calls(up)
	if calls["GetQueueUrl"] != 1 || calls["GetQueueAttributes"] != 3 || calls["SendMessage"] != 1 || calls["SendMessageBatch"] != 1 || calls["ReceiveMessage"] != 2 || calls["DeleteMessageBatch"] != 2 {
		t.Errorf("calls of queue %s = %v", up, calls)
	}
	for _, action := range []string{"GetQueueUrl", "GetQueueAttributes", "SendMessage", "SendMessageBatch", "ReceiveMessage", "DeleteMessageBatch"} {
		t.Logf("AmazonSQS.%s first body: %s", action, fake.requestBody(action))
	}
}
