// Queue provisioning: resolving the queue references of the config (the
// up and down pair, the hybrid server's up queue list, or the hybrid
// client's up queue) to queue URLs and bringing the queues to the
// configured retention. Nothing here deletes or purges a queue, lowers a
// retention, or builds a URL from parts: a URL comes from the config or
// from the service.
package ymq

import (
	"context"
	goerrors "errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/xtls/xray-core/common/errors"
)

// Levels ResolveQueues reports through its log function.
const (
	LogInfo    = "info"
	LogWarning = "warning"
)

// The range the service allows for MessageRetentionPeriod.
const (
	minRetentionSecs = 60
	maxRetentionSecs = 1209600
)

// maxQueueNameLen is the limit the service puts on a queue name; a name is
// unique per folder and carries letters, digits, _ and -.
const maxQueueNameLen = 80

// The fixed attributes of a queue the transport creates: the poller receives
// with a visibility timeout of 30s, a base64 frame fits in 256 KiB, and a
// long poll waits 20s.
const (
	provisionVisibilityTimeout = 30
	provisionMaxMessageSize    = 262144
	provisionReceiveWaitSecs   = 20
)

// Attribute names as the service spells them.
const (
	attrVisibility  = string(types.QueueAttributeNameVisibilityTimeout)
	attrRetention   = string(types.QueueAttributeNameMessageRetentionPeriod)
	attrMessageSize = string(types.QueueAttributeNameMaximumMessageSize)
	attrReceiveWait = string(types.QueueAttributeNameReceiveMessageWaitTimeSeconds)
)

// queueNameExistsCode is the error code of CreateQueue on a name that is
// taken by a queue with other attributes.
const queueNameExistsCode = "QueueNameExists"

// AdminClient is the queue administration the provisioning needs, a thin
// facade over four SQS calls; nothing else in the transport sees it. An
// implementation returns the service's error unwrapped or wrapped with
// Unwrap, since the provisioning reads the error code from it.
type AdminClient interface {
	// GetQueueUrl returns the URL of the named queue.
	GetQueueUrl(ctx context.Context, queueName string) (string, error)
	// GetQueueAttributes returns the requested attributes of the queue.
	GetQueueAttributes(ctx context.Context, queueURL string, attributeNames []string) (map[string]string, error)
	// CreateQueue creates the named queue with the attributes and returns
	// its URL.
	CreateQueue(ctx context.Context, queueName string, attributes map[string]string) (string, error)
	// SetQueueAttributes sets the attributes of the queue.
	SetQueueAttributes(ctx context.Context, queueURL string, attributes map[string]string) error
}

// ResolvedQueues holds the resolved queues, ready for the QueueClient
// calls. The queue pair fills Up (the client-to-server frames) and Down
// (the server-to-client ones); the hybrid server fills UpQueues and leaves
// both empty; the hybrid client fills Up alone.
type ResolvedQueues struct {
	Up   string
	Down string
	// UpQueues is the hybrid server's list, one per client, in the config's
	// order.
	UpQueues []ResolvedUpQueue
}

// ResolvedUpQueue is one client's up queue as the hybrid server polls it:
// the queue's URL and the key the bind tokens arriving on it are verified
// against.
type ResolvedUpQueue struct {
	URL string
	Key []byte
}

// ResolveQueues resolves the queue references of cfg to queue URLs and
// brings the queues to the configured retention, as far as the provision
// mode allows. The config takes one of three forms (see streamConfig):
//
//   - the queue pair: up and down are both resolved, and two references
//     that resolve to one queue are a misconfiguration, since each side
//     would read back its own frames;
//   - the hybrid server: every up_queues entry is resolved into UpQueues
//     with its hmac_key, and two entries that resolve to one queue are a
//     misconfiguration, since the clients would read back each other's
//     frames;
//   - the hybrid client: up alone is resolved; with provision off and up
//     given by URL nothing is called at all, so admin may be nil.
//
// The provision mode applies to every queue alike:
//
//   - ensure (the default): a missing queue is created with the transport's
//     attributes, and the retention of an existing one is raised to
//     retentionSecs when it is lower; it is never lowered.
//   - warn: a missing queue is created the same way, but a low retention
//     is only reported through logFn.
//   - off: no administration; a reference by URL is used as is and one by
//     name only goes through GetQueueUrl, since the URL comes from the
//     service and is never built from parts.
//
// A reference is a URL when it carries a scheme ("://"), otherwise a queue
// name of up to 80 letters, digits, _ and -. logFn receives LogInfo and
// LogWarning messages. The calls are idempotent: a second run on the same
// config finds every queue in order and changes nothing.
func ResolveQueues(ctx context.Context, cfg *Config, admin AdminClient, logFn func(level string, msg string)) (*ResolvedQueues, error) {
	if cfg == nil {
		return nil, errors.New(protocolName, ": missing protocol settings")
	}
	mode := cfg.GetProvisionOrDefault()
	switch mode {
	case ProvisionEnsure, ProvisionWarn, ProvisionOff:
	default:
		return nil, errors.New(protocolName, ": unknown provision mode ", strconv.Quote(mode), ", want ensure, warn or off")
	}
	retention := cfg.GetRetentionSecsOrDefault()
	if retention < minRetentionSecs || retention > maxRetentionSecs {
		return nil, errors.New(protocolName, ": retentionSecs ", retention, " is outside the service's range ", minRetentionSecs, "..", maxRetentionSecs)
	}
	switch {
	case cfg.HybridServer():
		return resolveUpQueues(ctx, cfg, admin, mode, retention, logFn)
	case cfg.HybridClient():
		up, err := resolveQueue(ctx, admin, cfg.Up, mode, retention, logFn)
		if err != nil {
			return nil, errors.New(protocolName, ": up queue: ").Base(err)
		}
		return &ResolvedQueues{Up: up}, nil
	}
	if cfg.Up == cfg.Down {
		return nil, errors.New(protocolName, ": up and down reference the same queue ", strconv.Quote(cfg.Up), ", so each side would read back its own frames")
	}
	up, err := resolveQueue(ctx, admin, cfg.Up, mode, retention, logFn)
	if err != nil {
		return nil, errors.New(protocolName, ": up queue: ").Base(err)
	}
	down, err := resolveQueue(ctx, admin, cfg.Down, mode, retention, logFn)
	if err != nil {
		return nil, errors.New(protocolName, ": down queue: ").Base(err)
	}
	if up == down {
		return nil, errors.New(protocolName, ": up and down resolve to the same queue ", up, ", so each side would read back its own frames")
	}
	return &ResolvedQueues{Up: up, Down: down}, nil
}

// resolveUpQueues resolves the hybrid server's up_queues in the config's
// order: each reference goes through resolveQueue like a pair's, and the
// entry's hmac_key is copied beside the URL as is; its length is checked at
// Build, not here. Two entries that resolve to one queue stop the list
// right there, before any further queue is touched.
func resolveUpQueues(ctx context.Context, cfg *Config, admin AdminClient, mode string, retentionSecs int64, logFn func(level string, msg string)) (*ResolvedQueues, error) {
	res := &ResolvedQueues{UpQueues: make([]ResolvedUpQueue, 0, len(cfg.UpQueues))}
	seen := make(map[string]int, len(cfg.UpQueues))
	for i, entry := range cfg.UpQueues {
		queueURL, err := resolveQueue(ctx, admin, entry.Queue, mode, retentionSecs, logFn)
		if err != nil {
			return nil, errors.New(protocolName, ": up_queues[", i, "]: ").Base(err)
		}
		if j, dup := seen[queueURL]; dup {
			return nil, errors.New(protocolName, ": two up queues resolve to the same URL ", queueURL, " (up_queues[", j, "] and up_queues[", i, "]), so the clients would read back each other's frames")
		}
		seen[queueURL] = i
		res.UpQueues = append(res.UpQueues, ResolvedUpQueue{URL: queueURL, Key: []byte(entry.HmacKey)})
	}
	return res, nil
}

// resolveQueue resolves one reference to the queue's URL and repairs the
// queue's retention as the mode says.
func resolveQueue(ctx context.Context, admin AdminClient, ref, mode string, retentionSecs int64, logFn func(level string, msg string)) (string, error) {
	queueURL := ref
	if !isQueueURL(ref) {
		if err := validateQueueName(ref); err != nil {
			return "", err
		}
		var err error
		queueURL, err = admin.GetQueueUrl(ctx, ref)
		switch {
		case err == nil:
		case isQueueNotFound(err) && mode == ProvisionOff:
			return "", errors.New("queue ", strconv.Quote(ref), " does not exist and provision is off: create it in the console or set provision to ensure")
		case isQueueNotFound(err):
			queueURL, err = admin.CreateQueue(ctx, ref, queueAttributes(retentionSecs))
			if err != nil {
				return "", createQueueError(ref, err, mode)
			}
			logTo(logFn, LogInfo, fmt.Sprintf("%s: created queue %s with a MessageRetentionPeriod of %d seconds", protocolName, ref, retentionSecs))
		default:
			return "", adminError("get the URL of queue "+strconv.Quote(ref), err, mode)
		}
	}
	if queueURL == "" {
		return "", errors.New("the service returned no URL for queue ", strconv.Quote(ref))
	}
	if mode == ProvisionOff {
		return queueURL, nil
	}
	attrs, err := admin.GetQueueAttributes(ctx, queueURL, []string{attrRetention, attrVisibility})
	if err != nil {
		return "", adminError("read the attributes of queue "+queueURL, err, mode)
	}
	current, err := retentionOf(attrs, queueURL)
	if err != nil {
		return "", err
	}
	if current >= retentionSecs {
		logTo(logFn, LogInfo, fmt.Sprintf("%s: queue %s: MessageRetentionPeriod %d seconds, VisibilityTimeout %s seconds", protocolName, queueURL, current, attributeOr(attrs, attrVisibility, "unknown")))
		return queueURL, nil
	}
	if mode == ProvisionWarn {
		logTo(logFn, LogWarning, fmt.Sprintf("%s: queue %s: MessageRetentionPeriod %d seconds is below retentionSecs %d; provision is warn, so it is not raised", protocolName, queueURL, current, retentionSecs))
		return queueURL, nil
	}
	if err := admin.SetQueueAttributes(ctx, queueURL, map[string]string{attrRetention: strconv.FormatInt(retentionSecs, 10)}); err != nil {
		return "", adminError("raise the retention of queue "+queueURL, err, mode)
	}
	logTo(logFn, LogInfo, fmt.Sprintf("%s: queue %s: MessageRetentionPeriod raised from %d to %d seconds; the service applies the change within 15 minutes", protocolName, queueURL, current, retentionSecs))
	return queueURL, nil
}

// queueAttributes returns the attributes of a queue the transport creates:
// the visibility window the poller asks for on every receive, the retention
// from the config, the message size a base64 frame needs, and the long poll.
func queueAttributes(retentionSecs int64) map[string]string {
	return map[string]string{
		attrVisibility:  strconv.Itoa(provisionVisibilityTimeout),
		attrRetention:   strconv.FormatInt(retentionSecs, 10),
		attrMessageSize: strconv.Itoa(provisionMaxMessageSize),
		attrReceiveWait: strconv.Itoa(provisionReceiveWaitSecs),
	}
}

// isQueueURL tells a queue URL from a queue name: a URL carries a scheme.
func isQueueURL(ref string) bool {
	return strings.Contains(ref, "://")
}

// validateQueueName checks a reference against the service's rules for a
// queue name: 1 to 80 of letters, digits, _ and -.
func validateQueueName(name string) error {
	if name == "" {
		return errors.New("queue reference is empty")
	}
	if len(name) > maxQueueNameLen {
		return errors.New("queue name ", strconv.Quote(name), " is ", len(name), " characters long, the limit is ", maxQueueNameLen)
	}
	for i, r := range name {
		if r >= 0x80 || !isNameByte(byte(r)) {
			return errors.New("queue name ", strconv.Quote(name), " has ", strconv.QuoteRune(r), " at ", i, "; a name is up to ", maxQueueNameLen, " letters, digits, _ and -")
		}
	}
	return nil
}

func isNameByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}

// retentionOf reads MessageRetentionPeriod out of the attributes; a queue
// that does not report it as a number cannot be judged, and its retention is
// left alone.
func retentionOf(attrs map[string]string, queueURL string) (int64, error) {
	v, ok := attrs[attrRetention]
	if !ok {
		return 0, errors.New("queue ", queueURL, " does not report ", attrRetention)
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, errors.New("queue ", queueURL, " reports ", attrRetention, " ", strconv.Quote(v), ", want a number of seconds")
	}
	return n, nil
}

func attributeOr(attrs map[string]string, name, fallback string) string {
	if v := attrs[name]; v != "" {
		return v
	}
	return fallback
}

// createQueueError names the one failure of CreateQueue that is a
// configuration problem: the name is taken by a queue with other attributes,
// which the service reports as QueueNameExists with HTTP 400.
func createQueueError(name string, err error, mode string) error {
	code, status := apiError(err)
	if code == queueNameExistsCode || status == http.StatusBadRequest {
		reason := code
		if reason == "" {
			reason = "HTTP " + strconv.Itoa(status)
		}
		return errors.New("queue ", strconv.Quote(name), " exists with different attributes (", reason, "); align the config with the queue or fix the queue in the console").Base(err)
	}
	return adminError("create queue "+strconv.Quote(name), err, mode)
}

// adminError wraps an administration failure with what it was doing; a
// denial of access in the ensure and warn modes names the remedy.
func adminError(doing string, err error, mode string) error {
	if isPermissionDenied(err) && mode != ProvisionOff {
		return errors.New("failed to ", doing, ": the service account needs the ymq.admin role, or set provision: \"off\" and reference the queues by URL").Base(err)
	}
	return errors.New("failed to ", doing).Base(err)
}

// isQueueNotFound reports whether err is the service's NonExistentQueue
// (AWS.SimpleQueueService.NonExistentQueue; QueueDoesNotExist for the URL of
// a deleted queue).
func isQueueNotFound(err error) bool {
	code, _ := apiError(err)
	return strings.Contains(code, "NonExistentQueue") || strings.Contains(code, "QueueDoesNotExist")
}

// isPermissionDenied reports whether err is the service refusing the call to
// the caller: an access or permission error, or HTTP 403.
func isPermissionDenied(err error) bool {
	code, status := apiError(err)
	code = strings.ToLower(code)
	return strings.Contains(code, "accessdenied") || strings.Contains(code, "permissiondenied") || status == http.StatusForbidden
}

// apiError returns the service error code and the HTTP status that err
// carries: an SDK error is a smithy.APIError and wraps the response its
// status came with; a plain error carries neither.
func apiError(err error) (code string, status int) {
	var apiErr smithy.APIError
	if goerrors.As(err, &apiErr) {
		code = apiErr.ErrorCode()
	}
	var httpErr interface{ HTTPStatusCode() int }
	if goerrors.As(err, &httpErr) {
		status = httpErr.HTTPStatusCode()
	}
	return code, status
}

// logTo hands a message to logFn; a nil logFn keeps the transport quiet.
func logTo(logFn func(level string, msg string), level, msg string) {
	if logFn != nil {
		logFn(level, msg)
	}
}
