// The env-gated live test of the hybrid mode: a real Yandex Message Queue
// up queue carries the client's frames while the download stream runs over
// the hybrid HTTP listener of this test, echoing like the pair live test's
// in-process server does. Without YMQ_ACCESS_KEY, YMQ_SECRET_KEY,
// YMQ_UP_URL, YMQ_HMAC_KEY and YMQ_STREAM_URL in the environment it skips,
// so the package stays green offline; the run against the deployed server
// happens in the deploy task. The credentials come from outside the
// repository (the operator sources ~/.config/xray-ymq/ymq.env before the
// run); nothing here hardcodes or logs a secret — only sizes and timings.
//
// Environment contract:
//
//	YMQ_ACCESS_KEY   static key id of the client's service account (required)
//	YMQ_SECRET_KEY   static key secret of the client's service account (required)
//	YMQ_REGION       Yandex Cloud region, ru-central1 by default
//	YMQ_UP_URL       the full URL of the client's up queue (required)
//	YMQ_HMAC_KEY     the shared bind key, at least 16 bytes (required)
//	YMQ_STREAM_URL   the base URL of the stream listener without the token,
//	                 e.g. https://cdn.example.com/ymq/ or, when the echo
//	                 listener runs on this host, http://127.0.0.1:PORT/ymq/
//	                 (required). The test derives dest host/port, the TLS
//	                 serverName and the path prefix from it.
//	YMQ_ECHO_BYTES   payload of one echo round, 65536 by default
//	YMQ_ECHO_ROUNDS  number of sequential echo rounds, 5 by default
//
// Like the pair live test, the server half lives in this process: Serve
// stands the hybrid listener up on the host and port YMQ_STREAM_URL names,
// echoing every payload back, and the hybrid Dial connects to that same
// address, so point YMQ_STREAM_URL at a loopback address of the host the
// test runs on (the deployed server host for the real run). For an https
// URL the listener serves a throwaway self-signed certificate for the URL
// host, which the client pins by its SHA-256, so no CA trust is involved.
package ymq

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	certpkg "github.com/xtls/xray-core/common/protocol/tls/cert"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	xtls "github.com/xtls/xray-core/transport/internet/tls"
)

// hybridLiveEnv is the gated environment of the live hybrid test: it skips
// the test when any required variable is missing and fails when a present
// value cannot serve the run.
func hybridLiveEnv(t *testing.T) (upURL, hmacKey string, stream *url.URL) {
	t.Helper()
	upURL = os.Getenv("YMQ_UP_URL")
	hmacKey = os.Getenv("YMQ_HMAC_KEY")
	access := os.Getenv("YMQ_ACCESS_KEY")
	secret := os.Getenv("YMQ_SECRET_KEY")
	rawStream := os.Getenv("YMQ_STREAM_URL")
	if upURL == "" || hmacKey == "" || access == "" || secret == "" || rawStream == "" {
		t.Skip("set YMQ_ACCESS_KEY, YMQ_SECRET_KEY, YMQ_UP_URL, YMQ_HMAC_KEY and YMQ_STREAM_URL to run the live hybrid test")
	}
	if len(hmacKey) < 16 {
		t.Fatalf("YMQ_HMAC_KEY is %d bytes, want at least 16", len(hmacKey))
	}
	stream, err := url.Parse(rawStream)
	if err != nil {
		t.Fatalf("YMQ_STREAM_URL: %v", err)
	}
	if stream.Scheme != "http" && stream.Scheme != "https" {
		t.Fatalf("YMQ_STREAM_URL scheme %q, want http or https", stream.Scheme)
	}
	if stream.Hostname() == "" {
		t.Fatal("YMQ_STREAM_URL carries no host")
	}
	if stream.Path == "" {
		stream.Path = DefaultPath
	}
	if !strings.HasSuffix(stream.Path, "/") {
		t.Fatalf("YMQ_STREAM_URL path %q must end with a slash: the token is appended to it", stream.Path)
	}
	return upURL, hmacKey, stream
}

// hybridLiveStreamPort is the port of YMQ_STREAM_URL: the explicit one, or
// the scheme's default when the URL carries none.
func hybridLiveStreamPort(t *testing.T, stream *url.URL) int {
	t.Helper()
	if p := stream.Port(); p != "" {
		port, err := strconv.Atoi(p)
		if err != nil {
			t.Fatalf("YMQ_STREAM_URL port: %v", err)
		}
		return port
	}
	if stream.Scheme == "https" {
		return 443
	}
	return 80
}

// hybridLiveClientConfig is the hybrid client form of the live environment:
// one up queue by URL, the shared bind key, provision off, so no admin
// call is made, and the path prefix from the stream URL.
func hybridLiveClientConfig(upURL, hmacKey string, stream *url.URL) *Config {
	return &Config{
		Up:        upURL,
		Down:      "",
		AccessKey: os.Getenv("YMQ_ACCESS_KEY"),
		SecretKey: os.Getenv("YMQ_SECRET_KEY"),
		Region:    os.Getenv("YMQ_REGION"),
		HmacKey:   hmacKey,
		Path:      stream.Path,
		Provision: ProvisionOff,
	}
}

// hybridLiveServerConfig is the hybrid server form of the live environment:
// one up queue by URL signed with the shared key, provision off, so the
// listener makes no admin call and mutates nothing — it polls and answers,
// nothing else.
func hybridLiveServerConfig(upURL, hmacKey string) *Config {
	return &Config{
		Up:        "",
		Down:      "",
		UpQueues:  []*UpQueue{{Queue: upURL, HmacKey: hmacKey}},
		AccessKey: os.Getenv("YMQ_ACCESS_KEY"),
		SecretKey: os.Getenv("YMQ_SECRET_KEY"),
		Region:    os.Getenv("YMQ_REGION"),
		Provision: ProvisionOff,
	}
}

// hybridLiveStreamSettings is the stream settings of one side: ymq with the
// side's config and, for an https stream URL, tls — on the client named by
// the URL host with the listener's leaf certificate pinned, on the server
// the throwaway self-signed certificate for that host.
func hybridLiveStreamSettings(cfg *Config, server bool, stream *url.URL, generated *certpkg.Certificate, hash [32]byte) *internet.MemoryStreamConfig {
	ss := &internet.MemoryStreamConfig{ProtocolName: protocolName, ProtocolSettings: cfg}
	if stream.Scheme != "https" {
		return ss
	}
	tc := &xtls.Config{ServerName: stream.Hostname()}
	if server {
		tc.Certificate = []*xtls.Certificate{xtls.ParseCertificate(generated)}
	} else {
		tc.PinnedPeerCertSha256 = [][]byte{hash[:]}
	}
	ss.SecuritySettings = tc
	return ss
}

// TestHybridLiveRoundTrip dials the hybrid mode against the live queue and
// stream listener: the SYN goes to the real up queue, the GET binds the
// download stream of the hybrid listener this test stands up — the same
// in-process echo server the pair live test uses — and the echo rounds run
// over the bound stream. It records the dial time and one round's one-way
// latency per round, with p50 over the rounds, and passes only when every
// round echoed the expected bytes.
func TestHybridLiveRoundTrip(t *testing.T) {
	upURL, hmacKey, stream := hybridLiveEnv(t)
	rounds := 5
	if v := os.Getenv("YMQ_ECHO_ROUNDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			t.Fatalf("YMQ_ECHO_ROUNDS %q, want a positive number", v)
		}
		rounds = n
	}
	echoBytes := 65536
	if v := os.Getenv("YMQ_ECHO_BYTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			t.Fatalf("YMQ_ECHO_BYTES %q, want a positive number", v)
		}
		echoBytes = n
	}
	port := hybridLiveStreamPort(t, stream)

	// An https stream needs a certificate this run controls: throwaway,
	// self-signed for the URL host, pinned on the client by its hash.
	var generated *certpkg.Certificate
	var hash [32]byte
	if stream.Scheme == "https" {
		generated, hash = certpkg.MustGenerate(nil, certpkg.CommonName(stream.Hostname()))
	}

	serverCfg := hybridLiveServerConfig(upURL, hmacKey)
	serverSS := hybridLiveStreamSettings(serverCfg, true, stream, generated, hash)
	clientSS := hybridLiveStreamSettings(hybridLiveClientConfig(upURL, hmacKey, stream), false, stream, generated, hash)

	liveTimeout(t, "TestHybridLiveRoundTrip", func(ctx context.Context) {
		// The server half, echoing like the pair live test's listener.
		serverConns := make(chan stat.Connection, 4)
		listener, err := Serve(ctx, xnet.LocalHostIP, xnet.Port(port), serverSS, func(c stat.Connection) {
			serverConns <- c
			go func(c stat.Connection) {
				defer c.Close()
				echo := make([]byte, 4096)
				for {
					n, err := c.Read(echo)
					if n > 0 {
						if werr := writeCtx(ctx, c, echo[:n]); werr != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}(c)
		})
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}

		dest := xnet.TCPDestination(xnet.DomainAddress(stream.Hostname()), xnet.Port(port))
		start := time.Now()
		conn, err := Dial(ctx, dest, clientSS)
		if err != nil {
			listener.Close()
			t.Fatalf("Dial: %v", err)
		}
		dialElapsed := time.Since(start)
		t.Logf("dial: %v (queue SYN + bound stream)", dialElapsed)

		// Echo rounds over the bound stream: crypto/rand payloads, each
		// verified byte-exact, one-way latency taken as half the echo time.
		latencies := make([]float64, 0, rounds)
		for i := 0; i < rounds; i++ {
			payload := make([]byte, echoBytes)
			if _, err := rand.Read(payload); err != nil {
				listener.Close()
				t.Fatalf("round %d: rand: %v", i, err)
			}
			at := time.Now()
			if err := writeCtx(ctx, conn, payload); err != nil {
				listener.Close()
				t.Fatalf("round %d write: %v", i, err)
			}
			got := make([]byte, echoBytes)
			if err := readFullCtx(ctx, conn, got); err != nil {
				listener.Close()
				t.Fatalf("round %d read: %v", i, err)
			}
			took := time.Since(at)
			if !bytes.Equal(got, payload) {
				listener.Close()
				sentSum := sha256.Sum256(payload)
				gotSum := sha256.Sum256(got)
				t.Fatalf("round %d: echo mismatch: sent %s got %s",
					i, hex.EncodeToString(sentSum[:]), hex.EncodeToString(gotSum[:]))
			}
			oneWay := took.Seconds() * 1000 / 2
			latencies = append(latencies, oneWay)
			t.Logf("round %d: %d bytes echoed in %v (one-way %.1f ms)", i, echoBytes, took.Round(time.Millisecond), oneWay)
		}
		sorted := append([]float64(nil), latencies...)
		sort.Float64s(sorted)
		p50 := sorted[int(float64(len(sorted)-1)*0.50)]
		t.Logf("latency: p50 %.1f ms one-way over %d rounds of %d bytes", p50, rounds, echoBytes)

		cs := conn.(*hybridDialConn)
		st := cs.Stats()
		t.Logf("client stats: FramesIn=%d FramesOut=%d BytesIn=%d BytesOut=%d AcksIn=%d Retransmits=%d",
			st.FramesIn, st.FramesOut, st.BytesIn, st.BytesOut, st.AcksIn, st.Retransmits)

		// The listener's conn echoes; its stats close the receipt.
		select {
		case sconn := <-serverConns:
			if sc, ok := sconn.(*Conn); ok {
				ss2 := sc.Stats()
				t.Logf("server stats: FramesIn=%d FramesOut=%d BytesIn=%d BytesOut=%d",
					ss2.FramesIn, ss2.FramesOut, ss2.BytesIn, ss2.BytesOut)
			}
		case <-time.After(time.Second):
			t.Log("no server conn captured")
		}

		if err := conn.Close(); err != nil {
			t.Logf("Close: %v", err)
		}
		listener.Close()
	})
}
