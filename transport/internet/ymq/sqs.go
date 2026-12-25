// Package ymq implements the ymq transport: a stream carried over a pair of
// queues of Yandex Message Queue, an SQS-compatible service. This file holds
// the queue side: the ClientConfig, the QueueClient the rest of the transport
// programs against, and its SQS implementation built on the service client
// xdrive builds from the transport stream settings.
package ymq

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/internet"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
	"github.com/xtls/xray-core/transport/internet/xdrive"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultRegion is the only region Yandex Message Queue has.
	DefaultRegion = "ru-central1"
	// DefaultEndpoint is the public endpoint of Yandex Message Queue.
	DefaultEndpoint = "https://message-queue.api.cloud.yandex.net"

	// A long poll is quiet for up to 20s by design, and xdrive's
	// serviceTransport ends a request that makes no progress for stall, so
	// stall stays well above the whole wait.
	ymqStall = 60 * time.Second
	// ymqMaxConns bounds the pool towards the queue endpoint. The pool is
	// built per QueueClient (newSqsQueue in sqs.go:129-144) and all N pollers
	// of a hybrid listener share one client, so 64 is sized as N×loops +
	// Σ(conns)×sendConcurrency + headroom.
	ymqMaxConns = 64

	// sqsBatchMaxEntries is the entry limit of an SQS batch call.
	sqsBatchMaxEntries = 10
	// sqsBatchMaxBytes caps the cumulative body bytes of one batch call.
	// The batch total shares the queue's per-message cap: the queue rejects
	// a batch whose bodies sum past MaximumMessageSize with
	// BatchRequestTooLong ("The length of all the messages put together is
	// more than the limit", AWS SendMessageBatch — AWS documents individual
	// and total size as one shared limit). Yandex Message Queue caps
	// MaximumMessageSize at 262144 bytes (default 262144; the deployed pair
	// reports 262144), so that is the limit that governs this transport.
	// 240 KiB of bodies leaves ≥16 KiB for the per-entry JSON overhead of a
	// full batch. A transport frame is at most 196608 bytes before base64,
	// 262144 after, so one body alone always fits the message cap.
	sqsBatchMaxBytes = 245760
	// A batch entry the service reports as failed is retried this many times
	// before the batch fails.
	sqsBatchSendRetries = 2
	sqsBatchRetryDelay  = 200 * time.Millisecond
)

// ClientConfig holds the settings that build the queue client. It is a plain
// struct on purpose: the proto Config belongs to the frame/config side of the
// package, and the glue between the two comes with the dialer.
type ClientConfig struct {
	Region    string
	Endpoint  string
	AccessKey string
	SecretKey string
}

// WithDefaults fills Region and Endpoint when they are empty and keeps the
// values that are given.
func (c ClientConfig) WithDefaults() ClientConfig {
	if c.Region == "" {
		c.Region = DefaultRegion
	}
	if c.Endpoint == "" {
		c.Endpoint = DefaultEndpoint
	}
	return c
}

// Message is a message received from a queue. ReceiveCount is the
// ApproximateReceiveCount system attribute, how often the queue reports the
// message as received; the transport warns when a message comes back too
// often.
type Message struct {
	Body          string
	ReceiptHandle string
	ReceiveCount  int32
}

// QueueClient is the queue abstraction the rest of the transport programs
// against, so the transport runs its tests against an in-memory fake and only
// this file talks to SQS. Queue provisioning (provision.go) adds its own
// admin interface on top of the same client; this interface is messaging only.
type QueueClient interface {
	SendMessage(ctx context.Context, queueURL, body string) error
	// SendMessageBatch sends the bodies in SQS batch calls of at most 10
	// entries and sqsBatchMaxBytes body bytes, retrying the entries the
	// service reports as failed; it errors only when an entry still fails
	// after the retries.
	SendMessageBatch(ctx context.Context, queueURL string, bodies []string) error
	// ReceiveMessage long-polls: the service holds the request up to
	// waitTimeSeconds. Received messages stay invisible to other receives for
	// visibilityTimeout seconds.
	ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error)
	// DeleteMessageBatch acknowledges consumed messages; a handle the queue no
	// longer knows (ReceiptHandleIsInvalid) counts as success, since the
	// message is gone, which is what the delete wanted.
	DeleteMessageBatch(ctx context.Context, queueURL string, receiptHandles []string) error
}

// NewQueueClient builds a QueueClient for Yandex Message Queue with static
// SigV4 credentials. The HTTP client is the one xdrive builds for its
// services out of the stream settings (sockopt, uTLS, finalmask, fronting);
// its connections close when ctx is done, so callers pass the context that
// owns the transport's lifetime, not one per request.
func NewQueueClient(ctx context.Context, cfg ClientConfig, streamSettings *internet.MemoryStreamConfig) (QueueClient, error) {
	q, err := newSqsQueue(ctx, cfg, streamSettings)
	if err != nil {
		return nil, err
	}
	return q, nil
}

// newSqsQueue validates cfg and builds the sqsQueue. It is the one place the
// raw SQS client is constructed: the admin client of provisioning
// (sqs_admin.go) takes its client from here, so both share the validation,
// the endpoint and the HTTP pool.
func newSqsQueue(ctx context.Context, cfg ClientConfig, streamSettings *internet.MemoryStreamConfig) (*sqsQueue, error) {
	if cfg.AccessKey == "" {
		return nil, errors.New("ymq needs an accessKey, the key id of the service account")
	}
	if cfg.SecretKey == "" {
		return nil, errors.New("ymq needs a secretKey, the secret of the service account")
	}
	cfg = cfg.WithDefaults()
	if ctx == nil {
		ctx = context.Background()
	}
	h1Hosts := new(sync.Map)
	httpClient := xdrive.NewServiceClient(ctx, h1Hosts, serviceSettings(streamSettings), ymqStall, ymqMaxConns)
	client := sqs.New(sqs.Options{
		Region:       cfg.Region,
		BaseEndpoint: aws.String(cfg.Endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
		HTTPClient:   httpClient,
	})
	return &sqsQueue{client: client, httpClient: httpClient}, nil
}

// serviceSettings returns the stream settings the queue client is built
// from: a copy of ss that keeps how to dial and drops who the stream's peer
// is. The socket options, the uTLS fingerprint, the ALPN list, the TLS
// versions and cipher suites, an explicit allowInsecure, the CA certificates
// of the settings and the final mask stay, so a queue service behind a
// private CA or a mark keeps working as in the pair mode; the TLS server
// name, the pinned certificate hashes, the verify-by-name list and the
// fronting destination go, because they name the host the download stream
// goes to (a hybrid client's CDN) while the queue service verifies under
// its own name: a request verified under the CDN's name fails the service's
// certificate. ss itself is not modified; nil gives an empty value, as the
// service client dereferences the settings.
func serviceSettings(ss *internet.MemoryStreamConfig) *internet.MemoryStreamConfig {
	if ss == nil {
		return &internet.MemoryStreamConfig{}
	}
	ret := *ss
	ret.Destination = nil
	if c, ok := ss.SecuritySettings.(*xtls.Config); ok && c != nil {
		cc := proto.Clone(c).(*xtls.Config)
		cc.ServerName = ""
		cc.PinnedPeerCertSha256 = nil
		cc.VerifyPeerCertByName = nil
		ret.SecuritySettings = cc
	}
	return &ret
}

// sqsQueue is the QueueClient backed by the SQS-compatible API of Yandex
// Message Queue.
type sqsQueue struct {
	client     *sqs.Client
	httpClient *http.Client
}

func (q *sqsQueue) SendMessage(ctx context.Context, queueURL, body string) error {
	_, err := q.client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    aws.String(queueURL),
		MessageBody: aws.String(body),
	})
	if err != nil {
		return errors.New("ymq: failed to send a message").Base(err)
	}
	return nil
}

func (q *sqsQueue) SendMessageBatch(ctx context.Context, queueURL string, bodies []string) error {
	for start := 0; start < len(bodies); {
		total := 0
		end := start
		for end < len(bodies) && end-start < sqsBatchMaxEntries && total+len(bodies[end]) <= sqsBatchMaxBytes {
			total += len(bodies[end])
			end++
		}
		if end == start {
			// One body over the byte cap still goes alone: bodies are
			// frames of at most 262144 base64 bytes, inside the service's
			// per-message limit.
			end = start + 1
		}
		if err := q.sendBatch(ctx, queueURL, bodies[start:end]); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// sendBatch sends one batch of at most 10 bodies and sqsBatchMaxBytes body
// bytes, retrying the entries the service reports as failed, and errors only
// when an entry still fails. A retry re-sends a subset of the batch's own
// entries, so it stays inside both limits.
func (q *sqsQueue) sendBatch(ctx context.Context, queueURL string, bodies []string) error {
	entries := make([]types.SendMessageBatchRequestEntry, len(bodies))
	for i, body := range bodies {
		entries[i] = types.SendMessageBatchRequestEntry{
			Id:          aws.String(strconv.Itoa(i)),
			MessageBody: aws.String(body),
		}
	}
	for attempt := 0; ; attempt++ {
		out, err := q.client.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
			QueueUrl: aws.String(queueURL),
			Entries:  entries,
		})
		if err != nil {
			return errors.New("ymq: failed to send a batch").Base(err)
		}
		if len(out.Failed) == 0 {
			return nil
		}
		if attempt == sqsBatchSendRetries {
			f := out.Failed[0]
			return errors.New("ymq: a batch entry still failed after ", sqsBatchSendRetries,
				" retries: ", aws.ToString(f.Code), " ", aws.ToString(f.Message))
		}
		failed := make(map[string]struct{}, len(out.Failed))
		for _, f := range out.Failed {
			failed[aws.ToString(f.Id)] = struct{}{}
		}
		retry := entries[:0]
		for _, e := range entries {
			if _, ok := failed[aws.ToString(e.Id)]; ok {
				retry = append(retry, e)
			}
		}
		entries = retry
		select {
		case <-ctx.Done():
			return errors.New("ymq: failed to send a batch").Base(ctx.Err())
		case <-time.After(sqsBatchRetryDelay):
		}
	}
}

func (q *sqsQueue) ReceiveMessage(ctx context.Context, queueURL string, maxNumberOfMessages, waitTimeSeconds, visibilityTimeout int32) ([]Message, error) {
	out, err := q.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:                    aws.String(queueURL),
		MaxNumberOfMessages:         maxNumberOfMessages,
		WaitTimeSeconds:             waitTimeSeconds,
		VisibilityTimeout:           visibilityTimeout,
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameApproximateReceiveCount},
	})
	if err != nil {
		return nil, errors.New("ymq: failed to receive messages").Base(err)
	}
	msgs := make([]Message, 0, len(out.Messages))
	for _, m := range out.Messages {
		msgs = append(msgs, Message{
			Body:          aws.ToString(m.Body),
			ReceiptHandle: aws.ToString(m.ReceiptHandle),
			ReceiveCount:  receiveCount(m),
		})
	}
	return msgs, nil
}

// receiveCount reads ApproximateReceiveCount from the system attributes; a
// queue that does not report it leaves the count at zero.
func receiveCount(m types.Message) int32 {
	v, ok := m.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)]
	if !ok {
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		return 0
	}
	return int32(n)
}

// receiptHandleIsInvalid is the per-entry failure code of a delete for a
// handle the queue no longer knows.
const receiptHandleIsInvalid = "ReceiptHandleIsInvalid"

func (q *sqsQueue) DeleteMessageBatch(ctx context.Context, queueURL string, receiptHandles []string) error {
	for start := 0; start < len(receiptHandles); start += sqsBatchMaxEntries {
		end := min(start+sqsBatchMaxEntries, len(receiptHandles))
		entries := make([]types.DeleteMessageBatchRequestEntry, 0, end-start)
		for i, handle := range receiptHandles[start:end] {
			entries = append(entries, types.DeleteMessageBatchRequestEntry{
				Id:            aws.String(strconv.Itoa(i)),
				ReceiptHandle: aws.String(handle),
			})
		}
		out, err := q.client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{
			QueueUrl: aws.String(queueURL),
			Entries:  entries,
		})
		if err != nil {
			return errors.New("ymq: failed to delete messages").Base(err)
		}
		for _, f := range out.Failed {
			if aws.ToString(f.Code) == receiptHandleIsInvalid {
				continue
			}
			return errors.New("ymq: failed to delete a message: ", aws.ToString(f.Code), " ", aws.ToString(f.Message))
		}
	}
	return nil
}
