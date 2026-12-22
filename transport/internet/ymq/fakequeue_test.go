package ymq

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// fakeMsg is one message sitting in a fake queue.
type fakeMsg struct {
	id            int64
	body          string
	receiveCount  int32
	visibleUntil  time.Time
	receiptHandle string
	deleted       bool
}

// FakeQueue is an in-memory QueueClient for the tests of the transport: per
// queue FIFO, visibility on the fake clock, and fault hooks for the reorder,
// duplicate and loss injections the conn and dialer tests need.
//
// The fault hooks apply to the next send and are consumed by it:
//
//   - ReorderNext permutes the entries of the next SendMessageBatch; it must
//     be a permutation of the batch's indexes and is not consumed by a plain
//     SendMessage.
//   - DuplicateNext enqueues the sent bodies twice.
//   - DropNext loses the sent bodies: the call succeeds, the queue stays
//     empty.
//   - FailNextSend makes the next send fail with that error.
//   - FailNextReceive makes the next ReceiveMessage fail with that error.
//
// OnSend runs after the bodies of a send are in the queue, once per body,
// while no lock of the fake is held; it must not block. Now returns the time
// visibility is judged against; tests replace it to move the clock instead of
// sleeping.
type FakeQueue struct {
	Now func() time.Time

	mu     sync.Mutex
	queues map[string][]*fakeMsg
	nextID int64

	ReorderNext   []int
	DuplicateNext bool
	DropNext      bool
	FailNextSend  error
	OnSend        func(queueURL, body string)

	// MaxBatchBytes, when positive, is the cumulative body-byte limit of one
	// SendMessageBatch call, enforced the way the service enforces its size
	// cap: an over-limit batch fails with the service's BatchRequestTooLong
	// error and nothing is enqueued. 0 turns enforcement off. The largest
	// batch seen is recorded either way (MaxBatchSizeSeen). Conn-level tests
	// drive the fake directly and leave this unset: coalescing several full
	// segments into one call is legal for the fake, since in production the
	// sqsQueue adapter chunks such a call by bytes before the service sees
	// it.
	MaxBatchBytes int

	maxBatchSizeSeen int

	// FailNextReceive is consumed by the next ReceiveMessage call, whether
	// or not the queue had messages. Tests arm and clear it through
	// SetFailNextReceive: a poller goroutine reads the field from another
	// goroutine, so a direct test write is a data race.
	FailNextReceive error

	// receiveCalls counts every ReceiveMessage call, empty ones included.
	receiveCalls int
}

// SetFailNextReceive arms or clears the FailNextReceive hook under the
// fake's mutex, so the write cannot race with a poller goroutine consuming
// it inside ReceiveMessage.
func (f *FakeQueue) SetFailNextReceive(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.FailNextReceive = err
}

// ReceiveCalls returns the number of ReceiveMessage calls the fake has
// served, empty ones included: tests assert the receive loop's liveness
// against it instead of sleeping.
func (f *FakeQueue) ReceiveCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.receiveCalls
}

// NewFakeQueue returns an empty fake whose clock is time.Now.
func NewFakeQueue() *FakeQueue {
	return &FakeQueue{
		Now:    time.Now,
		queues: make(map[string][]*fakeMsg),
	}
}

// Bodies returns the bodies still in the queue, not deleted, in arrival
// order, regardless of visibility.
func (f *FakeQueue) Bodies(queueURL string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.queues[queueURL]
	out := make([]string, 0, len(q))
	for _, m := range q {
		if !m.deleted {
			out = append(out, m.body)
		}
	}
	return out
}

// MaxBatchSizeSeen returns the largest cumulative body size of a single
// SendMessageBatch call, whether the fake accepted or rejected it.
func (f *FakeQueue) MaxBatchSizeSeen() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxBatchSizeSeen
}

// SendMessage implements QueueClient.
func (f *FakeQueue) SendMessage(ctx context.Context, queueURL, body string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	fail := f.FailNextSend
	f.FailNextSend = nil
	drop := f.DropNext
	f.DropNext = false
	dup := f.DuplicateNext
	f.DuplicateNext = false
	sent := make([]string, 0, 2)
	if fail == nil && !drop {
		n := 1
		if dup {
			n = 2
		}
		for range n {
			f.enqueueLocked(queueURL, body)
			sent = append(sent, body)
		}
	}
	f.mu.Unlock()
	f.runOnSend(queueURL, sent)
	return fail
}

// SendMessageBatch implements QueueClient. It enforces the service's
// per-batch size cap when MaxBatchBytes is set, rejecting like the real
// queue before touching any hook or queue state.
func (f *FakeQueue) SendMessageBatch(ctx context.Context, queueURL string, bodies []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	total := 0
	for _, body := range bodies {
		total += len(body)
	}
	if total > f.maxBatchSizeSeen {
		f.maxBatchSizeSeen = total
	}
	if f.MaxBatchBytes > 0 && total > f.MaxBatchBytes {
		f.mu.Unlock()
		return fmt.Errorf("BatchRequestTooLong: the batch bodies total %d bytes, over the %d-byte limit", total, f.MaxBatchBytes)
	}
	if perm := f.ReorderNext; perm != nil && !isPermutation(perm, len(bodies)) {
		f.mu.Unlock()
		return fmt.Errorf("ReorderNext %v is not a permutation of %d entries", perm, len(bodies))
	}
	fail := f.FailNextSend
	f.FailNextSend = nil
	drop := f.DropNext
	f.DropNext = false
	dup := f.DuplicateNext
	f.DuplicateNext = false
	perm := f.ReorderNext
	f.ReorderNext = nil
	sent := make([]string, 0, 2*len(bodies))
	if fail == nil && !drop {
		ordered := make([]string, len(bodies))
		copy(ordered, bodies)
		if perm != nil {
			for i, at := range perm {
				ordered[i] = bodies[at]
			}
		}
		for _, body := range ordered {
			f.enqueueLocked(queueURL, body)
			sent = append(sent, body)
			if dup {
				f.enqueueLocked(queueURL, body)
				sent = append(sent, body)
			}
		}
	}
	f.mu.Unlock()
	f.runOnSend(queueURL, sent)
	return fail
}

// ReceiveMessage implements QueueClient. It never waits: a long poll returns
// at once, possibly empty. A received message turns invisible for
// visibilityTimeout seconds on the fake clock and reports a fresh receipt
// handle and its receive count.
func (f *FakeQueue) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	fail := f.FailNextReceive
	f.FailNextReceive = nil
	f.mu.Unlock()
	if fail != nil {
		return nil, fail
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.receiveCalls++
	msgs := make([]Message, 0, maxNumberOfMessages)
	now := f.Now()
	for _, m := range f.queues[queueURL] {
		if len(msgs) >= int(maxNumberOfMessages) {
			break
		}
		if m.deleted || m.visibleUntil.After(now) {
			continue
		}
		m.receiveCount++
		m.visibleUntil = now.Add(time.Duration(visibilityTimeout) * time.Second)
		m.receiptHandle = fmt.Sprintf("rh-%d-%d", m.id, m.receiveCount)
		msgs = append(msgs, Message{
			Body:          m.body,
			ReceiptHandle: m.receiptHandle,
			ReceiveCount:  m.receiveCount,
		})
	}
	return msgs, nil
}

// DeleteMessageBatch implements QueueClient. Unknown and stale handles are a
// success, as ReceiptHandleIsInvalid is for SQS.
func (f *FakeQueue) DeleteMessageBatch(ctx context.Context, queueURL string, receiptHandles []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	handles := make(map[string]struct{}, len(receiptHandles))
	for _, h := range receiptHandles {
		handles[h] = struct{}{}
	}
	for _, m := range f.queues[queueURL] {
		if _, ok := handles[m.receiptHandle]; ok {
			m.deleted = true
		}
	}
	return nil
}

func (f *FakeQueue) enqueueLocked(queueURL, body string) {
	f.nextID++
	f.queues[queueURL] = append(f.queues[queueURL], &fakeMsg{id: f.nextID, body: body})
}

func (f *FakeQueue) runOnSend(queueURL string, sent []string) {
	if f.OnSend == nil {
		return
	}
	for _, body := range sent {
		f.OnSend(queueURL, body)
	}
}

func isPermutation(perm []int, n int) bool {
	if len(perm) != n {
		return false
	}
	seen := make([]bool, n)
	for _, at := range perm {
		if at < 0 || at >= n || seen[at] {
			return false
		}
		seen[at] = true
	}
	return true
}
