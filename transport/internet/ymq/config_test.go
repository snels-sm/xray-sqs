package ymq

import (
	"math"
	"testing"

	"github.com/xtls/xray-core/transport/internet"
)

func TestGetGapTimeoutMsOrDefault(t *testing.T) {
	if got := (&Config{}).GetGapTimeoutMsOrDefault(); got != DefaultGapTimeoutMs {
		t.Fatalf("default gap timeout is %d, want %d", got, DefaultGapTimeoutMs)
	}
	if got := (*Config)(nil).GetGapTimeoutMsOrDefault(); got != DefaultGapTimeoutMs {
		t.Fatalf("nil config gap timeout is %d, want %d", got, DefaultGapTimeoutMs)
	}
	c := &Config{GapTimeoutMs: 45000}
	if got := c.GetGapTimeoutMsOrDefault(); got != 45000 {
		t.Fatalf("explicit gap timeout is %d, want 45000", got)
	}
	// The default must clear the poller's worst-case wake window with margin.
	if DefaultGapTimeoutMs <= MinGapTimeoutMs {
		t.Fatalf("default gap timeout %d does not exceed the poller wake floor %d", DefaultGapTimeoutMs, MinGapTimeoutMs)
	}
}

func TestConfigForms(t *testing.T) {
	settings := func(c interface{}) *internet.MemoryStreamConfig {
		return &internet.MemoryStreamConfig{ProtocolName: protocolName, ProtocolSettings: c}
	}
	accepted := map[string]*Config{
		"pair":          {Up: "up", Down: "down"},
		"hybrid server": {UpQueues: []*UpQueue{{Queue: "c1", HmacKey: "k1"}, {Queue: "c2", HmacKey: "k2"}}},
		"hybrid client": {Up: "c1", HmacKey: "k1", Path: "/p/"},
	}
	for name, c := range accepted {
		got, err := streamConfig(settings(c))
		if err != nil {
			t.Errorf("%s form rejected: %v", name, err)
			continue
		}
		if got != c {
			t.Errorf("%s form returned %v, want the settings back unchanged", name, got)
		}
	}
	rejected := map[string]*Config{
		"neither":                        {},
		"up_queues together with down":   {Down: "down", UpQueues: []*UpQueue{{Queue: "c1", HmacKey: "k1"}}},
		"hybrid client without hmac_key": {Up: "c1", Path: "/p/"},
	}
	for name, c := range rejected {
		_, err := streamConfig(settings(c))
		if err == nil {
			t.Errorf("%s accepted, want an error", name)
			continue
		}
		t.Logf("%s: %v", name, err)
	}
	for name, s := range map[string]*internet.MemoryStreamConfig{
		"nil settings":   nil,
		"no settings":    {},
		"nil config":     settings((*Config)(nil)),
		"foreign config": {ProtocolName: protocolName, ProtocolSettings: "ymq"},
	} {
		if _, err := streamConfig(s); err == nil {
			t.Errorf("%s accepted, want an error", name)
		}
	}
}

func TestConfigDefaults(t *testing.T) {
	check := func(name string, got, want interface{}) {
		t.Helper()
		if got != want {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
	}
	for _, c := range []*Config{nil, {}} {
		check("segment bytes", c.GetSegmentBytesOrDefault(), DefaultSegmentBytes)
		check("flush interval", c.GetFlushIntervalMsOrDefault(), DefaultFlushIntervalMs)
		check("send concurrency", c.GetSendConcurrencyOrDefault(), DefaultSendConcurrency)
		check("gap timeout", c.GetGapTimeoutMsOrDefault(), DefaultGapTimeoutMs)
		check("idle timeout", c.GetIdleTimeoutSecsOrDefault(), DefaultIdleTimeoutSecs)
		check("retention", c.GetRetentionSecsOrDefault(), DefaultRetentionSecs)
		check("compression", c.GetCompressionOrDefault(), CompressionNone)
		check("provision", c.GetProvisionOrDefault(), ProvisionEnsure)
		check("ack timeout", c.GetAckTimeoutMsOrDefault(), DefaultAckTimeoutMs)
		check("pollers", c.GetPollersOrDefault(), DefaultPollers)
		check("ack window", c.GetAckWindowBytesOrDefault(), DefaultAckWindowBytes)
		check("stream keepalive", c.GetStreamKeepaliveSecsOrDefault(), DefaultStreamKeepaliveSecs)
		check("path", c.GetPathOrDefault(), DefaultPath)
		check("reorder cap", c.GetReorderCapBytesOrDefault(), int32(8388608))
	}
	c := &Config{AckTimeoutMs: 3000, Pollers: 5, AckWindowBytes: 1 << 20, StreamKeepaliveSecs: 30, Path: "/p/"}
	check("explicit ack timeout", c.GetAckTimeoutMsOrDefault(), int32(3000))
	check("explicit pollers", c.GetPollersOrDefault(), int32(5))
	check("explicit ack window", c.GetAckWindowBytesOrDefault(), int32(1<<20))
	check("explicit keepalive", c.GetStreamKeepaliveSecsOrDefault(), int32(30))
	check("explicit path", c.GetPathOrDefault(), "/p/")
	derived := ReorderCapFor(DefaultSendConcurrency, DefaultSegmentBytes, DefaultAckTimeoutMs)
	check("cap below the derived floor is raised to it", (&Config{ReorderCapBytes: 2097152}).GetReorderCapBytesOrDefault(), derived)
	check("cap above the derived floor is kept", (&Config{ReorderCapBytes: 2 * DefaultReorderCapBytes}).GetReorderCapBytesOrDefault(), 2*DefaultReorderCapBytes)
	slower := ReorderCapFor(DefaultSendConcurrency, DefaultSegmentBytes, MaxAckTimeoutMs)
	check("cap floor follows a longer ack timeout", (&Config{AckTimeoutMs: MaxAckTimeoutMs}).GetReorderCapBytesOrDefault(), slower)
}

func TestReorderCapFor(t *testing.T) {
	if got := ReorderCapFor(4, 196576, 2000); got != 40*196576 {
		t.Fatalf("ReorderCapFor(4, 196576, 2000) = %d, want %d", got, 40*196576)
	}
	cases := []struct {
		sendConcurrency, segmentBytes, ackTimeoutMs int32
		want                                        int32
	}{
		{1, 1000, 0, 3000},                 // ceil(600/300) + 1 = 3 batches
		{2, 1000, 300, 8000},               // ceil(900/300) + 1 = 4, on the boundary
		{2, 1000, 301, 10000},              // ceil(901/300) + 1 = 5, one ms over
		{10, 1 << 30, 4000, math.MaxInt32}, // saturates instead of overflowing
	}
	for _, c := range cases {
		if got := ReorderCapFor(c.sendConcurrency, c.segmentBytes, c.ackTimeoutMs); got != c.want {
			t.Errorf("ReorderCapFor(%d, %d, %d) = %d, want %d", c.sendConcurrency, c.segmentBytes, c.ackTimeoutMs, got, c.want)
		}
	}
	if derived := ReorderCapFor(DefaultSendConcurrency, DefaultSegmentBytes, DefaultAckTimeoutMs); derived > DefaultReorderCapBytes {
		t.Fatalf("default cap %d is below the derived window %d", DefaultReorderCapBytes, derived)
	}
}
