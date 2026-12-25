# Project X

[Project X](https://github.com/XTLS) originates from XTLS protocol, providing a set of network tools such as [Xray-core](https://github.com/XTLS/Xray-core) and [REALITY](https://github.com/XTLS/REALITY).

## License

[Mozilla Public License Version 2.0](https://github.com/XTLS/Xray-core/blob/main/LICENSE)

## Documentation

[Project X Official Website](https://xtls.github.io)

## Usage

- Example
  - [VLESS-XTLS-uTLS-REALITY](https://github.com/XTLS/REALITY#readme)
  - [VLESS-TCP-XTLS-Vision](https://github.com/XTLS/Xray-examples/tree/main/VLESS-TCP-XTLS-Vision)
  - [All-in-One-fallbacks-Nginx](https://github.com/XTLS/Xray-examples/tree/main/All-in-One-fallbacks-Nginx)
- Xray-examples
  - [XTLS/Xray-examples](https://github.com/XTLS/Xray-examples)
  - [lxhao61/integrated-examples](https://github.com/lxhao61/integrated-examples)

## Contributing

For code contributions, please read [CONTRIBUTING.md](CONTRIBUTING.md) and [Code of Conduct](https://github.com/XTLS/Xray-core/blob/main/CODE_OF_CONDUCT.md) before opening a pull request.

## Credits

- [Xray-core v1.0.0](https://github.com/XTLS/Xray-core/releases/tag/v1.0.0) was forked from [v2fly-core 9a03cc5](https://github.com/v2fly/v2ray-core/commit/9a03cc5c98d04cc28320fcee26dbc236b3291256), and we have made & accumulated a huge number of enhancements over time, check [the release notes for each version](https://github.com/XTLS/Xray-core/releases).
- For third-party projects used in [Xray-core](https://github.com/XTLS/Xray-core), check your local or [the latest go.mod](https://github.com/XTLS/Xray-core/blob/main/go.mod).

### Bundled Third-Party Components Redistribution

**Certain optional features dynamically load third-party components. These optional components are separate works distributed under their own licenses, and are bundled into the ZIP package for ease of use. Users may replace these components under the licenses from these components.**

These components include:

#### Wintun

This distribution contains unmodified official precompiled and pre-signed Wintun binaries.

- Project: Wintun
- Copyright: Copyright (C) 2018-2021 WireGuard LLC. All Rights Reserved.
- Redistribution License: Prebuilt Binaries License (PBL) bundled with official precompiled and pre-signed binaries from wintun.net
- Component(s): wintun.dll
- Source: https://www.wintun.net/
- Included in:
  - Windows x86 (windows-32, win7-32)
  - Windows x86-64 (windows-64, win7-64)
  - Windows AArch64 (windows-arm64)
- Notes: Wintun is an optional runtime-loaded component only used for TUN inbound functionality on supported Windows platforms.

## One-line Compilation

### Windows (PowerShell)

```powershell
$env:CGO_ENABLED=0
go build -o xray.exe -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -v ./main
```

### Linux / macOS

```bash
CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -v ./main
```

### Reproducible Releases

Make sure that you are using the same Go version, and remember to set the git commit id (7 bytes):

```bash
CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -gcflags="all=-l=4" -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
```

For Windows (x86-64 and AArch64, not win7):

```bash
GOOS=windows GOARCH=amd64 GOAMD64=v2 CGO_ENABLED=0 go build -o xray.exe -trimpath -buildvcs=false -gcflags="all=-l=4" -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
GOOS=windows GOARCH=arm64 GOARM64=v8.2 CGO_ENABLED=0 go build -o xray.exe -trimpath -buildvcs=false -gcflags="all=-l=4" -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
```

For macOS:

```bash
GOOS=darwin GOARCH=amd64 GOAMD64=v2 CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -gcflags="all=-l=4" -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
GOOS=darwin GOARCH=arm64 GOARM64=v8.4 CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -gcflags="all=-l=4" -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
```

For Android:

```bash
GOOS=android GOARCH=arm64 CGO_ENABLED=1 CC=/path/to/aarch64-linux-android24-clang go build -o xray -trimpath -buildvcs=false -gcflags="all=-l=4" -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid= -checklinkname=0 -extldflags=-Wl,--pack-dyn-relocs=android" -v ./main
GOOS=android GOARCH=amd64 CGO_ENABLED=1 CC=/path/to/x86_64-linux-android24-clang go build -o xray -trimpath -buildvcs=false -gcflags="all=-l=4" -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid= -checklinkname=0 -extldflags=-Wl,--pack-dyn-relocs=android" -v ./main
```

For Linux (MIPS32 and MIPS32LE):

```bash
GOOS=linux GOARCH=mips GOMIPS=hardfloat CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
GOOS=linux GOARCH=mips GOMIPS=softfloat CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
GOOS=linux GOARCH=mipsle GOMIPS=hardfloat CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
GOOS=linux GOARCH=mipsle GOMIPS=softfloat CGO_ENABLED=0 go build -o xray -trimpath -buildvcs=false -ldflags="-X github.com/xtls/xray-core/core.build=REPLACE -s -w -buildid=" -v ./main
```

## YMQ transport

YMQ is a VLESS transport that runs a connection over Yandex Message Queue, so the server never has an address the client could see: both sides only touch the queue service. It comes in two forms.

### Pair mode in ten lines

1. A pair of queues carries a VLESS connection: the client sends into one queue (`up`), the server sends into the other (`down`).
2. Both sides authenticate to the queue service with SigV4 static keys (`accessKey`/`secretKey` of a service account).
3. `provision` controls queue creation: `ensure` creates missing queues and repairs their retention, `warn` only warns, `off` assumes they exist.
4. Queue retention is configurable via `retentionSecs` (60 s to 14 days); `ensure` fixes a mismatched value.
5. The inbound is VLESS-only (`validateYMQ` enforces it) with its native mux, so many TCP connections multiplex over one YMQ connection.
6. Every message pays a queue round trip; the latency sits in that one hop, a few hundred milliseconds per queue hop (measured p50 ~0.6 s per queue hop, about 1.2 s per echo round trip).
7. Long polling keeps the download queue occupied, so an established connection wakes quickly after idle.
8. The client never learns the server's IP; the only endpoint it needs is the queue service.
9. The wire format is a fixed 32-byte frame header plus a payload, base64-encoded inside SQS-compatible messages.
10. Outside the mux, nothing else changes: proxies, routing and DNS behave as with any other Xray transport.

### Hybrid mode

Hybrid keeps the queue for the upload direction only and takes the download direction off the queue: the server serves each client's download over an HTTP GET stream on the inbound's own port (typically behind a CDN). Upload still goes through one queue per client.

- **What the server does.** It polls every client's `upQueues` entry (one poller per queue, running `pollers` long-poll loops each; default 2) and listens with HTTP on the inbound port. Frames arriving over a queue and a GET stream are bound into a single connection in whatever order they arrive.
- **What the client needs.** Its own `up` queue URL, the SigV4 keys, the shared `hmacKey` of its queue, and the CDN host as the VLESS destination (in the flat VLESS `settings` form this is `address`; the upstream `vnext` array form is not kept in this fork). `security` is usually `tls` toward the CDN, and `provision` is `off` - the client must not create queues.
- **Uplink TLS.** The queue connection verifies the queue service's own certificate: the stream's `tlsSettings.serverName`, its pinned certificate hashes and any fronting destination do not apply to it, while socket options, the uTLS fingerprint, the ALPN list and an explicit `allowInsecure` apply to both connections.
- **How binding works.** The client puts an HMAC token (`hmacKey` over the connection id and a nonce) into the GET path. The server verifies the token against every queue's key *before* it holds or binds anything: a wrong token gets a 404 and nothing is attached. A verified GET is answered with 200 and no-buffering headers immediately, and the server sends a keepalive PING down the stream every `streamKeepaliveSecs` so the CDN does not cut an idle response. The token is single-use; after the bind it is worthless.
- **Reliability.** The server ACKs everything it receives, with SACK ranges, *on the stream only* - the client-to-server queue messages carry no acknowledgements. The client retransmits unacknowledged segments after `ackTimeoutMs`, keeps at most `ackWindowBytes` in flight, and repairs a lost segment faster from SACK. A hard reorder cap (`reorderCapBytes`) bounds the reorder buffer; exceeding it resets the connection instead of buffering forever.
- **No resume.** A cut stream is a dead connection: the client tears it down and the mux re-dials, the same way XHTTP does. There is no stream resumption.

### Config examples

All three examples pass `xray run -test -c <file>` on this tree. The VLESS `id` and `encryption`/`decryption` values are placeholders; generate real ones with `xray vlessenc`. Note that this fork keeps `vnext` removed, so the client example uses the flat VLESS `settings` form (`address`, `port`, `id`, `encryption`).

A server with a queue pair:

```json
{
  "log": {
    "loglevel": "warning"
  },
  "inbounds": [
    {
      "tag": "ymq-in",
      "port": 443,
      "protocol": "vless",
      "settings": {
        "clients": [
          {
            "id": "27848739-7e62-4138-9fd3-098a63964b6b"
          }
        ],
        "decryption": "mlkem768x25519plus.native.600s.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
      },
      "streamSettings": {
        "network": "ymq",
        "security": "tls",
        "tlsSettings": {
          "serverName": "ymq.example.com"
        },
        "ymqSettings": {
          "up": "https://example.invalid/up",
          "down": "https://example.invalid/down",
          "accessKey": "a",
          "secretKey": "b"
        }
      }
    }
  ],
  "outbounds": [
    {
      "tag": "direct",
      "protocol": "freedom"
    }
  ]
}
```

Replace the queue URLs, the SigV4 keys, the VLESS id/decryption and the TLS server name.

A hybrid server with one queue per client:

```json
{
  "log": {
    "loglevel": "warning"
  },
  "inbounds": [
    {
      "tag": "ymq-in",
      "port": 443,
      "protocol": "vless",
      "settings": {
        "clients": [
          {
            "id": "27848739-7e62-4138-9fd3-098a63964b6b"
          }
        ],
        "decryption": "mlkem768x25519plus.native.600s.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
      },
      "streamSettings": {
        "network": "ymq",
        "security": "tls",
        "tlsSettings": {
          "serverName": "ymq.example.com"
        },
        "ymqSettings": {
          "region": "ru-central1",
          "accessKey": "<service-account-key-id>",
          "secretKey": "<service-account-secret>",
          "upQueues": [
            {
              "queue": "https://message-queue.api.cloud.yandex.net/<folder-id>/ymq-client-1",
              "hmacKey": "0123456789abcdef0123456789abcdef"
            },
            {
              "queue": "https://message-queue.api.cloud.yandex.net/<folder-id>/ymq-client-2",
              "hmacKey": "fedcba9876543210fedcba9876543210"
            }
          ]
        }
      }
    }
  ],
  "outbounds": [
    {
      "tag": "direct",
      "protocol": "freedom"
    }
  ]
}
```

Replace the SigV4 keys of the server's service account and, in every `upQueues` entry, the queue URL and the client's `hmacKey` (at least 16 bytes).

A hybrid client (client 2 of the server above):

```json
{
  "log": {
    "loglevel": "warning"
  },
  "inbounds": [
    {
      "tag": "socks-in",
      "listen": "127.0.0.1",
      "port": 1080,
      "protocol": "socks",
      "settings": {
        "udp": true
      }
    }
  ],
  "outbounds": [
    {
      "tag": "proxy",
      "protocol": "vless",
      "settings": {
        "address": "ymq.example.com",
        "port": 443,
        "id": "27848739-7e62-4138-9fd3-098a63964b6b",
        "encryption": "mlkem768x25519plus.native.0rtt.ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8"
      },
      "streamSettings": {
        "network": "ymq",
        "security": "tls",
        "tlsSettings": {
          "serverName": "ymq.example.com"
        },
        "ymqSettings": {
          "up": "https://message-queue.api.cloud.yandex.net/<folder-id>/ymq-client-2",
          "hmacKey": "fedcba9876543210fedcba9876543210",
          "path": "/ymq/",
          "provision": "off",
          "region": "ru-central1",
          "accessKey": "<service-account-key-id>",
          "secretKey": "<service-account-secret>"
        }
      }
    },
    {
      "tag": "direct",
      "protocol": "freedom"
    }
  ]
}
```

Replace the client's queue URL, its SigV4 keys, its `hmacKey` (the same value the server lists for this queue) and the VLESS id/encryption.

### IAM recipe

Each client gets its own cloud folder, so the isolation boundary is the folder. Per client:

1. `yc resource-manager folder create ymq-<client>` - a folder per client.
2. `yc iam service-account create ymq-<client>` - a service account in that folder.
3. `yc resource-manager folder add-access-binding --role ymq.writer --service-account-id <sa-id> <folder-id>` - the client's SA may write to (and create) queues in its own folder, nothing else.
4. `yc iam access-key create --service-account-id <sa-id>` - a static access key for the client's SigV4 credentials.
5. An `hmacKey` per client: `openssl rand -base64 32`; it goes into the client's config and into the matching `upQueues` entry on the server.
6. The queue `up` in the client folder is created either by the server's `provision: "ensure"` or by hand.

The server's service account gets `ymq.admin` on every client folder so `ensure` can create and inspect the `up` queues (with `provision: "off"`, read access on every folder is enough).

Per the Yandex docs, `ymq.writer` grants write, create and list, but no read; confirm with the isolation probe before relying on it. With a client key, run the probe against its `probe` queue: `SendMessage` and `ReceiveMessage`. Note that YMQ reports authorization failures as HTTP 400 with an `AccessDeniedException` payload, not as HTTP 403.

### CDN requirements

The download stream is one long HTTP GET response, so the CDN or reverse proxy in front of the server must:

- pass the request path through untouched - the bind token lives in the path;
- never buffer the response: the server answers with `X-Accel-Buffering: no` and `Content-Type: text/event-stream` already sent, and the CDN must honor that;
- keep idle connections open for at least 60 s - or at least the configured `streamKeepaliveSecs` keepalive interval;
- wait at least 15 s for the first byte, to cover the GET-before-SYN order in which the client opens the stream before its queue SYN arrives.

Origin TLS is either terminated by xray itself (`security: "tls"` with `tlsSettings` and a certificate on the inbound) or by a reverse proxy, in which case the inbound uses `security: "none"` on a loopback or firewalled listener. On a reverse proxy, disable or scrub path logging: the bind token appears in the path. It is single-use and useless after the bind, but it still ties a download to a connection.

### Cost model

Polling dominates: with the default of 2 poll loops per queue, two 20 s loops make 8,640 calls per day per queue (about 1.3 M calls per month for 5 queues). Keepalive adds one PONG per live connection per 20 s (one queue call). The client sends no acknowledgements: ACKs ride the free stream. The knobs are `pollers` (1..10) and `streamKeepaliveSecs`; the per-million price is left to the operator to fill in from the current Yandex Message Queue tariff.

### Operational notes

Log lines to expect: `conn <id> bound on queue <i>` when a GET stream binds; warning lines for the 404 classes (bad token, token signed with the wrong queue's key, unknown connection id); and `reorder buffer over reorderCapBytes` followed by a reset when the hard cap is hit.

Intentional pair-visible changes: the reorder buffer is capped hard (reset instead of buffering forever), with the default raised from 2 MiB to 8 MiB; the poller issues its next receive before handling the last batch; and `Build` rejects an explicit `reorderCapBytes` below what the peer can have in flight while a hole is repaired.

Limitations: no HTTP/3, no REALITY, no stream resume.

