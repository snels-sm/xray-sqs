package ymq

import (
	"math"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/internet"
)

const protocolName = "ymq"

const (
	DefaultSegmentBytes    int32 = 196576
	DefaultFlushIntervalMs int32 = 20
	DefaultSendConcurrency int32 = 4
	// DefaultReorderCapBytes is the hard cap of the reorder buffer: a hole
	// that keeps pending bytes over the cap resets the connection (RST)
	// instead of growing the buffer without bound. The default is 8 MiB,
	// above the ReorderCapFor of the default send concurrency, segment size
	// and ack timeout (40 segments, 7.5 MiB).
	DefaultReorderCapBytes int32 = 8388608
	// DefaultGapTimeoutMs is the gap timer before an unrecovered hole tears
	// the stream down. It must stay above the poller's worst-case wake
	// window: two long polls of pollerWaitSeconds staggered by half a wait,
	// plus the capped receive backoff, keep a delivered frame invisible to
	// the connection for up to that long, and a shorter timer would reset
	// healthy connections on merely-delayed frames.
	DefaultGapTimeoutMs    int32 = 30000
	DefaultIdleTimeoutSecs int32 = 300
	DefaultRetentionSecs   int64 = 86400

	// DefaultAckTimeoutMs is the retransmit timer of an unacknowledged uplink
	// frame of a hybrid client; an explicit value must lie within
	// MinAckTimeoutMs..MaxAckTimeoutMs (checked at Build).
	DefaultAckTimeoutMs int32 = 2000
	MinAckTimeoutMs     int32 = 500
	MaxAckTimeoutMs     int32 = 4000
	// DefaultPollers is the number of long polls kept in flight per queue;
	// an explicit value must lie within 1..MaxPollers (checked at Build).
	DefaultPollers int32 = 2
	MaxPollers     int32 = 10
	// DefaultAckWindowBytes is the unacknowledged uplink bytes a hybrid
	// client may have in flight before its sender blocks.
	DefaultAckWindowBytes int32 = 4194304
	// DefaultStreamKeepaliveSecs is the idle interval between PING frames on
	// the download stream of a hybrid connection.
	DefaultStreamKeepaliveSecs int32 = 20
	// DefaultPath is the URL path prefix of the download stream of a hybrid
	// client when path is unset.
	DefaultPath = "/ymq/"
)

const (
	CompressionNone  = "none"
	CompressionFlate = "flate"
)

const (
	ProvisionEnsure = "ensure"
	ProvisionWarn   = "warn"
	ProvisionOff    = "off"
)

// Reliability parameters of a hybrid connection: the server acknowledges
// every received frame range over the download stream and the client
// resends a frame that is unacknowledged after ack_timeout_ms.
const (
	// MaxRetransmits is the number of retransmissions of one uplink frame
	// before the connection is reset as unacknowledged.
	MaxRetransmits = 5
	// FastRtxGap is the minimum interval between fast retransmissions of one
	// frame triggered by SACK reports.
	FastRtxGap = 250 * time.Millisecond
	// AckCoalesceMs is the minimum interval in milliseconds between two ACK
	// frames the server sends for one connection; ACKs due meanwhile are
	// coalesced into the next one.
	AckCoalesceMs = 100
)

func init() {
	common.Must(internet.RegisterProtocolConfigCreator(protocolName, func() interface{} {
		return new(Config)
	}))
}

func (c *Config) GetSegmentBytesOrDefault() int32 {
	if c == nil || c.SegmentBytes == 0 {
		return DefaultSegmentBytes
	}
	return c.SegmentBytes
}

func (c *Config) GetFlushIntervalMsOrDefault() int32 {
	if c == nil || c.FlushIntervalMs == 0 {
		return DefaultFlushIntervalMs
	}
	return c.FlushIntervalMs
}

func (c *Config) GetSendConcurrencyOrDefault() int32 {
	if c == nil || c.SendConcurrency == 0 {
		return DefaultSendConcurrency
	}
	return c.SendConcurrency
}

// GetReorderCapBytesOrDefault returns the reorder cap: the explicit value,
// or DefaultReorderCapBytes when unset, raised to at least ReorderCapFor of
// the configured send concurrency, segment size and ack timeout, so that
// the buffer always holds the data the peer can have in flight while a
// hole is repaired.
func (c *Config) GetReorderCapBytesOrDefault() int32 {
	capBytes := DefaultReorderCapBytes
	if c != nil && c.ReorderCapBytes != 0 {
		capBytes = c.ReorderCapBytes
	}
	derived := ReorderCapFor(c.GetSendConcurrencyOrDefault(), c.GetSegmentBytesOrDefault(), c.GetAckTimeoutMsOrDefault())
	if derived > capBytes {
		return derived
	}
	return capBytes
}

// MinGapTimeoutMs is the smallest valid explicit gap timeout: it must
// exceed the poller's long-poll wait (pollerWaitSeconds), the window in
// which a delivered frame can stay invisible while a loop is parked in a
// receive. DefaultGapTimeoutMs additionally covers the capped receive
// backoff.
const MinGapTimeoutMs = int32(pollerWaitSeconds) * 1000

func (c *Config) GetGapTimeoutMsOrDefault() int32 {
	if c == nil || c.GapTimeoutMs == 0 {
		return DefaultGapTimeoutMs
	}
	return c.GapTimeoutMs
}

func (c *Config) GetIdleTimeoutSecsOrDefault() int32 {
	if c == nil || c.IdleTimeoutSecs == 0 {
		return DefaultIdleTimeoutSecs
	}
	return c.IdleTimeoutSecs
}

func (c *Config) GetRetentionSecsOrDefault() int64 {
	if c == nil || c.RetentionSecs == 0 {
		return DefaultRetentionSecs
	}
	return c.RetentionSecs
}

func (c *Config) GetCompressionOrDefault() string {
	if c == nil || c.Compression == "" {
		return CompressionNone
	}
	return c.Compression
}

func (c *Config) GetProvisionOrDefault() string {
	if c == nil || c.Provision == "" {
		return ProvisionEnsure
	}
	return c.Provision
}

// GetAckTimeoutMsOrDefault returns the uplink retransmit timer in
// milliseconds, DefaultAckTimeoutMs when unset.
func (c *Config) GetAckTimeoutMsOrDefault() int32 {
	if c == nil || c.AckTimeoutMs == 0 {
		return DefaultAckTimeoutMs
	}
	return c.AckTimeoutMs
}

// GetPollersOrDefault returns the long polls kept in flight per queue,
// DefaultPollers when unset.
func (c *Config) GetPollersOrDefault() int32 {
	if c == nil || c.Pollers == 0 {
		return DefaultPollers
	}
	return c.Pollers
}

// GetAckWindowBytesOrDefault returns the unacknowledged uplink bytes a
// hybrid client may have in flight before its sender blocks,
// DefaultAckWindowBytes when unset.
func (c *Config) GetAckWindowBytesOrDefault() int32 {
	if c == nil || c.AckWindowBytes == 0 {
		return DefaultAckWindowBytes
	}
	return c.AckWindowBytes
}

// GetStreamKeepaliveSecsOrDefault returns the idle interval between PING
// frames on the download stream in seconds, DefaultStreamKeepaliveSecs when
// unset.
func (c *Config) GetStreamKeepaliveSecsOrDefault() int32 {
	if c == nil || c.StreamKeepaliveSecs == 0 {
		return DefaultStreamKeepaliveSecs
	}
	return c.StreamKeepaliveSecs
}

// GetPathOrDefault returns the URL path prefix of the download stream,
// DefaultPath when unset.
func (c *Config) GetPathOrDefault() string {
	if c == nil || c.Path == "" {
		return DefaultPath
	}
	return c.Path
}

// ReorderCapFor returns the reorder buffer bytes a connection needs to hold
// every segment the peer can send while a hole is repaired: the peer
// retransmits after ackTimeoutMs plus a 600 ms allowance for the ack timer
// tick and ACK coalescing, and keeps sending sendConcurrency segments every
// 300 ms meanwhile, plus one extra batch in flight. sendConcurrency and
// segmentBytes must be positive.
func ReorderCapFor(sendConcurrency, segmentBytes, ackTimeoutMs int32) int32 {
	const (
		slackMs = 600
		batchMs = 300
	)
	batches := (int64(ackTimeoutMs)+slackMs+batchMs-1)/batchMs + 1
	total := batches * int64(sendConcurrency) * int64(segmentBytes)
	if total > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(total)
}

// HybridServer reports the hybrid-server form: the listener polls one up
// queue per client (UpQueues) instead of a queue pair.
func (c *Config) HybridServer() bool {
	return c != nil && len(c.UpQueues) > 0
}

// HybridClient reports the hybrid-client form: the dialer sends into Up and
// receives over the download stream, so there is no Down queue.
func (c *Config) HybridClient() bool {
	return c != nil && c.Up != "" && c.Down == ""
}

// streamConfig validates the protocol settings and accepts exactly one of
// the three forms a connection can take: the queue pair (up and down), the
// hybrid server (up_queues, no up or down) and the hybrid client (up with
// hmac_key, no down).
func streamConfig(streamSettings *internet.MemoryStreamConfig) (*Config, error) {
	if streamSettings == nil || streamSettings.ProtocolSettings == nil {
		return nil, errors.New(protocolName, ": missing protocol settings")
	}
	config, ok := streamSettings.ProtocolSettings.(*Config)
	if !ok || config == nil {
		return nil, errors.New(protocolName, ": invalid protocol settings")
	}
	switch {
	case config.Up != "" && config.Down != "":
		// Queue pair.
	case config.HybridServer() && config.Up == "" && config.Down == "":
		// Hybrid server.
	case config.HybridClient() && config.HmacKey != "":
		// Hybrid client.
	default:
		return nil, errors.New(protocolName, ": configure either up and down (queue pair), up_queues without up or down (hybrid server), or up with hmac_key and without down (hybrid client)")
	}
	return config, nil
}
