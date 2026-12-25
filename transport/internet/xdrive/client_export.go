package xdrive

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/xtls/xray-core/transport/internet"
)

// NewServiceClient is the exported form of newServiceClient: a client whose
// requests end after stall without progress, see serviceTransport.RoundTrip,
// and whose connections close when connCtx is done, built from the transport
// stream settings (sockopt, uTLS, finalmask, fronting). Other transports of
// the fork that talk to a service over HTTP reuse it instead of rebuilding
// that stack. It holds no logic of its own.
func NewServiceClient(connCtx context.Context, h1Hosts *sync.Map, streamSettings *internet.MemoryStreamConfig, stall time.Duration, maxConns int) *http.Client {
	return newServiceClient(connCtx, h1Hosts, streamSettings, stall, maxConns)
}
