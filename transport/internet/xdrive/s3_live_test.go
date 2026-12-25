package xdrive

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// Env-gated live measurements of the "s3" storage backend against a real S3
// endpoint such as Yandex Object Storage. Nothing runs unless the endpoint,
// the bucket and both keys are set; the keys are read only from the
// environment and never logged.
//
//	XDRIVE_S3_LIVE_ENDPOINT  https://storage.yandexcloud.net
//	XDRIVE_S3_LIVE_BUCKET    bucket name
//	XDRIVE_S3_LIVE_REGION    signing region, optional
//	XDRIVE_S3_SESSION_TOKEN  optional session token
//	XDRIVE_S3_LIVE_PREFIX    object prefix, default "xdrive-live-test"; wiped by every run
//	XDRIVE_S3_LIVE_SEGMENT   segment bytes, default is the backend's (512 KiB)
//	XDRIVE_S3_LIVE_CONCURRENCY  parallel segments per direction, default is the backend's (8)
//	XRAY_XDRIVE_LIVE_BYTES   payload of the transport throughput run, default 8 MiB

const liveS3Prefix = "xdrive-live-test"

func liveS3Config(t *testing.T) *Config {
	t.Helper()

	endpoint := os.Getenv("XDRIVE_S3_LIVE_ENDPOINT")
	bucket := os.Getenv("XDRIVE_S3_LIVE_BUCKET")
	access := os.Getenv("XDRIVE_S3_ACCESS_KEY")
	secret := os.Getenv("XDRIVE_S3_SECRET_KEY")
	if endpoint == "" || bucket == "" || access == "" || secret == "" {
		t.Skip("set XDRIVE_S3_LIVE_ENDPOINT, XDRIVE_S3_LIVE_BUCKET, XDRIVE_S3_ACCESS_KEY and XDRIVE_S3_SECRET_KEY to run this test")
	}
	prefix := os.Getenv("XDRIVE_S3_LIVE_PREFIX")
	if prefix == "" {
		prefix = liveS3Prefix
	}
	secrets := []string{access, secret}
	if token := os.Getenv("XDRIVE_S3_SESSION_TOKEN"); token != "" {
		secrets = append(secrets, token)
	}
	return &Config{
		Service:           "s3",
		RemoteFolder:      prefix,
		Secrets:           secrets,
		S3:                &S3Config{Endpoint: endpoint, Region: os.Getenv("XDRIVE_S3_LIVE_REGION"), Bucket: bucket, PathStyle: true},
		SegmentBytes:      uint32(envIntOrZero(t, "XDRIVE_S3_LIVE_SEGMENT")),
		Concurrency:       uint32(envIntOrZero(t, "XDRIVE_S3_LIVE_CONCURRENCY")),
		SessionTtlSeconds: 120,
	}
}

// envInt returns 0 when the variable is unset so the backend default applies.
func envIntOrZero(t *testing.T, name string) int {
	t.Helper()

	raw := os.Getenv(name)
	if raw == "" {
		return 0
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return parsed
}

// liveS3Storage returns the backend over an empty prefix: the sessions and
// streams of earlier runs are removed first so listing lag is not polluted.
func liveS3Storage(t *testing.T, config *Config) *s3Storage {
	t.Helper()

	storage, err := newS3Storage(&internet.MemoryStreamConfig{}, config)
	if err != nil {
		t.Fatalf("newS3Storage: %v", err)
	}
	t.Cleanup(func() { storage.Close() })
	for _, dir := range []string{sessionsDir, streamsDir} {
		if err := storage.Delete(context.Background(), dir); err != nil {
			t.Fatalf("clearing %s: %v", dir, err)
		}
	}
	return storage
}

func TestLiveS3Storage(t *testing.T) {
	storage := liveS3Storage(t, liveS3Config(t))
	ctx := context.Background()
	name := "streams/livetest/c2s/000000000.seg"
	payload := []byte("xdrive over a real S3 service")
	defer storage.Delete(ctx, "streams/livetest")

	start := time.Now()
	if err := storage.Put(ctx, name, payload); err != nil {
		t.Fatalf("Put: %v", err)
	}
	t.Logf("Put took %v", time.Since(start))

	start = time.Now()
	names, err := storage.List(ctx, "streams/livetest/c2s")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	t.Logf("List took %v", time.Since(start))
	if len(names) != 1 || names[0].Name != "000000000.seg" {
		t.Fatalf("List returned %v, want one segment", names)
	}

	start = time.Now()
	got, err := storage.Get(ctx, name)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	t.Logf("Get took %v", time.Since(start))
	if !bytes.Equal(got, payload) {
		t.Fatalf("Get returned %q, want %q", got, payload)
	}
	if _, err := storage.Get(ctx, "streams/livetest/c2s/000000009.seg"); err != errNotFound {
		t.Fatalf("Get returned %v, want errNotFound", err)
	}

	start = time.Now()
	if err := storage.Delete(ctx, "streams/livetest"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	t.Logf("Delete took %v", time.Since(start))
	names, err = storage.List(ctx, "streams/livetest/c2s")
	if err != nil {
		t.Fatalf("List after delete: %v", err)
	}
	if len(names) != 0 {
		t.Fatalf("List after delete returned %v", names)
	}
}

func TestLiveS3ParallelPut(t *testing.T) {
	storage := liveS3Storage(t, liveS3Config(t))
	ctx := context.Background()
	defer storage.Delete(ctx, "streams/benchtest")

	chunk := make([]byte, 256*1024)
	if _, err := rand.Read(chunk); err != nil {
		t.Fatalf("rand: %v", err)
	}
	if err := storage.Put(ctx, "streams/benchtest/warmup", chunk); err != nil {
		t.Fatalf("warmup: %v", err)
	}

	start := time.Now()
	for i := 0; i < 4; i++ {
		if err := storage.Put(ctx, fmt.Sprintf("streams/benchtest/seq%d", i), chunk); err != nil {
			t.Fatalf("sequential put: %v", err)
		}
	}
	sequential := time.Since(start)
	t.Logf("4 sequential puts of 256 KiB: %v (%.1f KiB/s)", sequential, float64(4*len(chunk))/1024/sequential.Seconds())

	start = time.Now()
	var wg sync.WaitGroup
	failures := make([]error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			failures[i] = storage.Put(ctx, fmt.Sprintf("streams/benchtest/par%d", i), chunk)
		}(i)
	}
	wg.Wait()
	parallel := time.Since(start)
	for _, err := range failures {
		if err != nil {
			t.Fatalf("parallel put: %v", err)
		}
	}
	t.Logf("8 parallel puts of 256 KiB: %v (%.1f KiB/s)", parallel, float64(8*len(chunk))/1024/parallel.Seconds())

	start = time.Now()
	names, err := storage.List(ctx, "streams/benchtest")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	t.Logf("List of %d objects took %v", len(names), time.Since(start))

	start = time.Now()
	wg = sync.WaitGroup{}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			storage.Get(ctx, fmt.Sprintf("streams/benchtest/par%d", i))
		}(i)
	}
	wg.Wait()
	download := time.Since(start)
	t.Logf("8 parallel gets of 256 KiB: %v (%.1f KiB/s)", download, float64(8*len(chunk))/1024/download.Seconds())
}

func TestLiveS3SegmentSweep(t *testing.T) {
	storage := liveS3Storage(t, liveS3Config(t))
	ctx := context.Background()
	defer storage.Delete(ctx, "streams/sweeptest")

	const total = 1024 * 1024
	for _, size := range []int{64 * 1024, 128 * 1024, 256 * 1024, 512 * 1024} {
		chunk := make([]byte, size)
		if _, err := rand.Read(chunk); err != nil {
			t.Fatalf("rand: %v", err)
		}
		count := total / size

		start := time.Now()
		var wg sync.WaitGroup
		for i := 0; i < count; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if err := storage.Put(ctx, fmt.Sprintf("streams/sweeptest/s%d-%d", size, i), chunk); err != nil {
					t.Errorf("put %d/%d: %v", size, i, err)
				}
			}(i)
		}
		wg.Wait()
		elapsed := time.Since(start)
		t.Logf("%4d KiB x %2d = 1 MiB in %8v -> %6.1f KiB/s", size/1024, count, elapsed.Round(time.Millisecond), float64(total)/1024/elapsed.Seconds())
	}
}

// TestLiveS3ListLag measures how long a freshly put object takes to appear in
// a listing: the read path of the transport polls List, so this lag is a floor
// on one-way latency.
func TestLiveS3ListLag(t *testing.T) {
	storage := liveS3Storage(t, liveS3Config(t))
	ctx := context.Background()
	defer storage.Delete(ctx, "streams/lagtest")

	const rounds = 6
	var worst time.Duration
	lags := make([]time.Duration, 0, rounds)
	for i := 0; i < rounds; i++ {
		name := fmt.Sprintf("streams/lagtest/round%d/000000000.seg", i)
		if err := storage.Put(ctx, name, []byte("probe")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		start := time.Now()
		var lag time.Duration
		for {
			names, err := storage.List(ctx, fmt.Sprintf("streams/lagtest/round%d", i))
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(names) == 1 {
				lag = time.Since(start)
				break
			}
			if time.Since(start) > 30*time.Second {
				t.Fatalf("round %d: the object never showed up in a listing", i)
			}
		}
		lags = append(lags, lag)
		if lag > worst {
			worst = lag
		}
		t.Logf("round %d: the object became listable after %v", i, lag.Round(time.Millisecond))
	}
	t.Logf("worst listing lag: %v", worst.Round(time.Millisecond))
}

func liveS3Echo(t *testing.T, client, server stat.Connection, n int) []time.Duration {
	t.Helper()

	marker := []byte("xdrive-s3-echo-rtt")
	samples := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		if _, err := client.Write(marker); err != nil {
			t.Fatalf("client write: %v", err)
		}
		buf := make([]byte, len(marker))
		if err := server.SetReadDeadline(time.Now().Add(2 * time.Minute)); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		if _, err := io.ReadFull(server, buf); err != nil {
			t.Fatalf("server read: %v", err)
		}
		if _, err := server.Write(buf); err != nil {
			t.Fatalf("server write: %v", err)
		}
		if err := client.SetReadDeadline(time.Now().Add(2 * time.Minute)); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		if _, err := io.ReadFull(client, buf); err != nil {
			t.Fatalf("client read: %v", err)
		}
		samples = append(samples, time.Since(start))
	}
	return samples
}

func liveS3Bulk(t *testing.T, from, to stat.Connection, size int) time.Duration {
	t.Helper()

	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	if err := to.SetReadDeadline(time.Now().Add(10 * time.Minute)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	start := time.Now()
	go func() {
		if _, err := from.Write(payload); err != nil {
			t.Errorf("bulk write: %v", err)
		}
	}()
	first := make([]byte, 64<<10)
	if _, err := io.ReadFull(to, first); err != nil {
		t.Fatalf("ReadFull of the first 64 KiB: %v", err)
	}
	firstByte := time.Since(start)
	got := make([]byte, size)
	copy(got, first)
	if _, err := io.ReadFull(to, got[len(first):]); err != nil {
		t.Fatalf("ReadFull: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("payload mismatch")
	}
	t.Logf("first 64 KiB after %v", firstByte.Round(time.Millisecond))
	return time.Since(start)
}

func liveS3Bytes(t *testing.T) int {
	t.Helper()

	size := 8 << 20
	if raw := os.Getenv("XRAY_XDRIVE_LIVE_BYTES"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("XRAY_XDRIVE_LIVE_BYTES: %v", err)
		}
		size = parsed
	}
	return size
}

func TestLiveS3Transport(t *testing.T) {
	settings := &internet.MemoryStreamConfig{ProtocolName: protocolName, ProtocolSettings: liveS3Config(t)}

	start := time.Now()
	client, server, cleanup := pairWith(t, settings)
	defer cleanup()
	t.Logf("session established in %v", time.Since(start).Round(time.Millisecond))

	start = time.Now()
	if _, err := client.Write([]byte("ping")); err != nil {
		t.Fatalf("client write: %v", err)
	}
	expectRead(t, server, "ping")
	t.Logf("first client to server one-way: %v", time.Since(start).Round(time.Millisecond))
	start = time.Now()
	if _, err := server.Write([]byte("pong")); err != nil {
		t.Fatalf("server write: %v", err)
	}
	expectRead(t, client, "pong")
	t.Logf("first server to client one-way: %v", time.Since(start).Round(time.Millisecond))

	livePercentileReport(t, "echo RTT at idle (16 B)", liveS3Echo(t, client, server, 10))

	size := liveS3Bytes(t)
	elapsed := liveS3Bulk(t, client, server, size)
	t.Logf("upload %d bytes took %v (%.2f MiB/s)", size, elapsed.Round(time.Millisecond), float64(size)/(1<<20)/elapsed.Seconds())
	elapsed = liveS3Bulk(t, server, client, size)
	t.Logf("download %d bytes took %v (%.2f MiB/s)", size, elapsed.Round(time.Millisecond), float64(size)/(1<<20)/elapsed.Seconds())

	livePercentileReport(t, "echo RTT after bulk (16 B)", liveS3Echo(t, client, server, 5))
}

// TestLiveS3LatencyUnderLoad is the S3 counterpart of TestLiveDriveLatencyUnderLoad.
func TestLiveS3LatencyUnderLoad(t *testing.T) {
	config := liveS3Config(t)
	config.Concurrency = 64
	config.FlushIntervalMs = 10
	config.MaxPollIntervalMs = 200
	config.PollIntervalMs = 50
	settings := &internet.MemoryStreamConfig{ProtocolName: protocolName, ProtocolSettings: config}

	run := func(withBulk bool) []time.Duration {
		client, server, cleanup := pairWith(t, settings)
		defer cleanup()
		if err := server.SetReadDeadline(time.Now().Add(10 * time.Minute)); err != nil {
			t.Fatal(err)
		}

		var writeMu sync.Mutex
		writeFrame := func(kind byte, payload []byte) error {
			writeMu.Lock()
			defer writeMu.Unlock()
			var header [5]byte
			header[0] = kind
			binary.BigEndian.PutUint32(header[1:], uint32(len(payload)))
			if _, err := client.Write(header[:]); err != nil {
				return err
			}
			_, err := client.Write(payload)
			return err
		}
		readFrame := func() (byte, []byte, error) {
			var header [5]byte
			if _, err := io.ReadFull(server, header[:]); err != nil {
				return 0, nil, err
			}
			payload := make([]byte, binary.BigEndian.Uint32(header[1:]))
			if _, err := io.ReadFull(server, payload); err != nil {
				return 0, nil, err
			}
			return header[0], payload, nil
		}

		markers := make(chan time.Duration, 5)
		bulkTime := make(chan time.Duration, 1)
		go func() {
			var bulkRecv int
			var bulkStart time.Time
			for {
				kind, payload, err := readFrame()
				if err != nil {
					return
				}
				if kind == 1 {
					if bulkRecv == 0 {
						bulkStart = time.Now()
					}
					bulkRecv += len(payload)
					if bulkRecv == 8<<20 {
						bulkTime <- time.Since(bulkStart)
					}
				}
				if kind == 2 && len(payload) == 16 {
					sent := int64(binary.BigEndian.Uint64(payload[:8]))
					markers <- time.Since(time.Unix(0, sent))
				}
			}
		}()

		bulkDone := make(chan struct{})
		if withBulk {
			go func() {
				defer close(bulkDone)
				chunk := make([]byte, 64<<10)
				for i := 0; i < 128; i++ {
					if err := writeFrame(1, chunk); err != nil {
						t.Errorf("bulk frame: %v", err)
						return
					}
				}
			}()
			time.Sleep(3 * time.Second)
		}
		for i := 0; i < 5; i++ {
			var payload [16]byte
			binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
			if err := writeFrame(2, payload[:]); err != nil {
				t.Fatalf("marker frame: %v", err)
			}
			if i < 4 {
				time.Sleep(2 * time.Second)
			}
		}
		if withBulk {
			<-bulkDone
		}
		out := make([]time.Duration, 0, 5)
		for i := 0; i < 5; i++ {
			select {
			case d := <-markers:
				out = append(out, d)
			case <-time.After(30 * time.Second):
				t.Fatal("marker did not arrive")
			}
		}
		if withBulk {
			select {
			case d := <-bulkTime:
				t.Logf("bulk throughput: %.2f MiB/s", 8/d.Seconds())
			case <-time.After(60 * time.Second):
				t.Log("bulk throughput: bulk did not complete")
			}
		}
		return out
	}

	t.Log("marker one-way latency with no bulk:")
	for i, d := range run(false) {
		t.Logf("  marker %d: %v", i+1, d.Round(time.Millisecond))
	}
	t.Log("marker one-way latency under 8MiB bulk:")
	for i, d := range run(true) {
		t.Logf("  marker %d: %v", i+1, d.Round(time.Millisecond))
	}
}
