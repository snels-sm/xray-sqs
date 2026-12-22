package ymq

import (
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/internet"
)

const protocolName = "ymq"

const (
	DefaultSegmentBytes    int32 = 196576
	DefaultFlushIntervalMs int32 = 20
	DefaultSendConcurrency int32 = 4
	// DefaultReorderCapBytes is the advisory warning threshold of the
	// reorder buffer, not a pause or a drop limit: frames beyond it are
	// always kept and the poller never stops receiving. Reorder memory per
	// conn is bounded by the gap timeout times the receive throughput, not
	// by the cap: a hole blocks delivery until the gap timer tears the conn
	// down — ~30 s × ~170 KiB/s ≈ 5 MiB.
	DefaultReorderCapBytes int32 = 2097152
	// DefaultGapTimeoutMs is the gap timer before an unrecovered hole tears
	// the stream down. It must stay above the poller's worst-case wake
	// window: two long polls of pollerWaitSeconds staggered by half a wait,
	// plus the capped receive backoff, keep a delivered frame invisible to
	// the connection for up to that long, and a shorter timer would reset
	// healthy connections on merely-delayed frames.
	DefaultGapTimeoutMs    int32 = 30000
	DefaultIdleTimeoutSecs int32 = 300
	DefaultRetentionSecs   int64 = 86400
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

// GetReorderCapBytesOrDefault returns the advisory warning threshold of
// the reorder buffer. Crossing it logs one warning per conn and changes
// nothing else: frames are always kept and the poller keeps receiving, so
// a hole is filled by the next receive instead of deadlocking the queue.
// The per-conn memory this bounds is the gap timeout times the receive
// throughput (~30 s × ~170 KiB/s ≈ 5 MiB), not the cap itself.
func (c *Config) GetReorderCapBytesOrDefault() int32 {
	if c == nil || c.ReorderCapBytes == 0 {
		return DefaultReorderCapBytes
	}
	return c.ReorderCapBytes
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

func streamConfig(streamSettings *internet.MemoryStreamConfig) (*Config, error) {
	if streamSettings == nil || streamSettings.ProtocolSettings == nil {
		return nil, errors.New(protocolName, ": missing protocol settings")
	}
	config, ok := streamSettings.ProtocolSettings.(*Config)
	if !ok || config == nil {
		return nil, errors.New(protocolName, ": invalid protocol settings")
	}
	if config.Up == "" || config.Down == "" {
		return nil, errors.New(protocolName, ": up and down queue references must not be empty")
	}
	return config, nil
}
