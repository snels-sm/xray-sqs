package ymq_test

import (
	"testing"

	"github.com/xtls/xray-core/transport/internet/ymq"
)

func TestGetGapTimeoutMsOrDefault(t *testing.T) {
	if got := (&ymq.Config{}).GetGapTimeoutMsOrDefault(); got != ymq.DefaultGapTimeoutMs {
		t.Fatalf("default gap timeout is %d, want %d", got, ymq.DefaultGapTimeoutMs)
	}
	if got := (*ymq.Config)(nil).GetGapTimeoutMsOrDefault(); got != ymq.DefaultGapTimeoutMs {
		t.Fatalf("nil config gap timeout is %d, want %d", got, ymq.DefaultGapTimeoutMs)
	}
	c := &ymq.Config{GapTimeoutMs: 45000}
	if got := c.GetGapTimeoutMsOrDefault(); got != 45000 {
		t.Fatalf("explicit gap timeout is %d, want 45000", got)
	}
	// The default must clear the poller's worst-case wake window with margin.
	if ymq.DefaultGapTimeoutMs <= ymq.MinGapTimeoutMs {
		t.Fatalf("default gap timeout %d does not exceed the poller wake floor %d", ymq.DefaultGapTimeoutMs, ymq.MinGapTimeoutMs)
	}
}
