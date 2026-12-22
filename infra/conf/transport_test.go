package conf_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/log"
	. "github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/outbound"
	"github.com/xtls/xray-core/transport/internet"
	finalmaskcustom "github.com/xtls/xray-core/transport/internet/finalmask/header/custom"
	"github.com/xtls/xray-core/transport/internet/splithttp"
	"github.com/xtls/xray-core/transport/internet/xdrive"
	"github.com/xtls/xray-core/transport/internet/ymq"
	"google.golang.org/protobuf/proto"
)

func TestSocketConfig(t *testing.T) {
	createParser := func() func(string) (proto.Message, error) {
		return func(s string) (proto.Message, error) {
			config := new(SocketConfig)
			if err := json.Unmarshal([]byte(s), config); err != nil {
				return nil, err
			}
			return config.Build()
		}
	}

	// test "tcpFastOpen": true, queue length 256 is expected. other parameters are tested here too
	expectedOutput := &internet.SocketConfig{
		Mark:           1,
		Tfo:            256,
		DomainStrategy: internet.DomainStrategy_USE_IP,
		DialerProxy:    "tag",
		HappyEyeballs:  &internet.HappyEyeballsConfig{Interleave: 1, TryDelayMs: 0, PrioritizeIpv6: false, MaxConcurrentTry: 4},
	}
	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"mark": 1,
				"tcpFastOpen": true,
				"domainStrategy": "UseIP",
				"dialerProxy": "tag"
			}`,
			Parser: createParser(),
			Output: expectedOutput,
		},
	})
	if expectedOutput.ParseTFOValue() != 256 {
		t.Fatalf("unexpected parsed TFO value, which should be 256")
	}

	// test "tcpFastOpen": false, disabled TFO is expected
	expectedOutput = &internet.SocketConfig{
		Mark:          0,
		Tfo:           -1,
		HappyEyeballs: &internet.HappyEyeballsConfig{Interleave: 1, TryDelayMs: 0, PrioritizeIpv6: false, MaxConcurrentTry: 4},
	}
	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"tcpFastOpen": false
			}`,
			Parser: createParser(),
			Output: expectedOutput,
		},
	})
	if expectedOutput.ParseTFOValue() != 0 {
		t.Fatalf("unexpected parsed TFO value, which should be 0")
	}

	// test "tcpFastOpen": 65535, queue length 65535 is expected
	expectedOutput = &internet.SocketConfig{
		Mark:          0,
		Tfo:           65535,
		HappyEyeballs: &internet.HappyEyeballsConfig{Interleave: 1, TryDelayMs: 0, PrioritizeIpv6: false, MaxConcurrentTry: 4},
	}
	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"tcpFastOpen": 65535
			}`,
			Parser: createParser(),
			Output: expectedOutput,
		},
	})
	if expectedOutput.ParseTFOValue() != 65535 {
		t.Fatalf("unexpected parsed TFO value, which should be 65535")
	}

	// test "tcpFastOpen": -65535, disable TFO is expected
	expectedOutput = &internet.SocketConfig{
		Mark:          0,
		Tfo:           -65535,
		HappyEyeballs: &internet.HappyEyeballsConfig{Interleave: 1, TryDelayMs: 0, PrioritizeIpv6: false, MaxConcurrentTry: 4},
	}
	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"tcpFastOpen": -65535
			}`,
			Parser: createParser(),
			Output: expectedOutput,
		},
	})
	if expectedOutput.ParseTFOValue() != 0 {
		t.Fatalf("unexpected parsed TFO value, which should be 0")
	}

	// test "tcpFastOpen": 0, no operation is expected
	expectedOutput = &internet.SocketConfig{
		Mark:          0,
		Tfo:           0,
		HappyEyeballs: &internet.HappyEyeballsConfig{Interleave: 1, TryDelayMs: 0, PrioritizeIpv6: false, MaxConcurrentTry: 4},
	}
	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"tcpFastOpen": 0
			}`,
			Parser: createParser(),
			Output: expectedOutput,
		},
	})
	if expectedOutput.ParseTFOValue() != -1 {
		t.Fatalf("unexpected parsed TFO value, which should be -1")
	}

	// test omit "tcpFastOpen", no operation is expected
	expectedOutput = &internet.SocketConfig{
		Mark:          0,
		Tfo:           0,
		HappyEyeballs: &internet.HappyEyeballsConfig{Interleave: 1, TryDelayMs: 0, PrioritizeIpv6: false, MaxConcurrentTry: 4},
	}
	runMultiTestCase(t, []TestCase{
		{
			Input:  `{}`,
			Parser: createParser(),
			Output: expectedOutput,
		},
	})
	if expectedOutput.ParseTFOValue() != -1 {
		t.Fatalf("unexpected parsed TFO value, which should be -1")
	}

	// test "tcpFastOpen": null, no operation is expected
	expectedOutput = &internet.SocketConfig{
		Mark:          0,
		Tfo:           0,
		HappyEyeballs: &internet.HappyEyeballsConfig{Interleave: 1, TryDelayMs: 0, PrioritizeIpv6: false, MaxConcurrentTry: 4},
	}
	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"tcpFastOpen": null
			}`,
			Parser: createParser(),
			Output: expectedOutput,
		},
	})
	if expectedOutput.ParseTFOValue() != -1 {
		t.Fatalf("unexpected parsed TFO value, which should be -1")
	}
}

func TestHeaderCustomUDPBuild(t *testing.T) {
	parser := loadJSON(func() Buildable { return new(HeaderCustomUDP) })

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"client": [
					{
						"type": "hex",
						"packet": "aabb"
					},
					{
						"rand": 2,
						"capture": "seed",
						"randRange": "16-32"
					}
				],
				"server": [
					{
						"capture": "txid",
						"transform": {
							"op": "concat",
							"args": [
								{"reuse": "seed"},
								{"u64": 258},
								{"type": "hex", "bytes": "c0de"}
							]
						}
					},
					{
						"reuse": "txid"
					}
				],
				"mode": "standalone"
			}`,
			Parser: parser,
			Output: &finalmaskcustom.UDPStandaloneConfig{
				Client: []*finalmaskcustom.UDPItem{
					{
						RandMax: 255,
						Packet:  []byte{0xAA, 0xBB},
					},
					{
						Rand:    2,
						RandMin: 16,
						RandMax: 32,
						Save:    "seed",
					},
				},
				Server: []*finalmaskcustom.UDPItem{
					{
						RandMax: 255,
						Save:    "txid",
						Expr: &finalmaskcustom.Expr{
							Op: "concat",
							Args: []*finalmaskcustom.ExprArg{
								{
									Value: &finalmaskcustom.ExprArg_Var{
										Var: "seed",
									},
								},
								{
									Value: &finalmaskcustom.ExprArg_U64{
										U64: 258,
									},
								},
								{
									Value: &finalmaskcustom.ExprArg_Bytes{
										Bytes: []byte{0xC0, 0xDE},
									},
								},
							},
						},
					},
					{
						RandMax: 255,
						Var:     "txid",
					},
				},
			},
		},
	})
}

func TestHeaderCustomTCPBuildRejectsMixedItemKinds(t *testing.T) {
	parser := loadJSON(func() Buildable { return new(HeaderCustomTCP) })

	_, err := parser(`{
		"clients": [[
			{
				"packet": [1, 2],
				"reuse": "txid"
			}
		]]
	}`)
	if err == nil || !strings.Contains(err.Error(), "exactly one item kind") {
		t.Fatalf("expected mixed item kind rejection, got %v", err)
	}
}

func TestHeaderCustomUDPBuildRejectsInvalidVariableNames(t *testing.T) {
	parser := loadJSON(func() Buildable { return new(HeaderCustomUDP) })

	_, err := parser(`{
		"client": [
			{
				"capture": "bad-name",
				"rand": 4
			}
		]
	}`)
	if err == nil || !strings.Contains(err.Error(), "invalid variable name") {
		t.Fatalf("expected invalid variable name rejection, got %v", err)
	}
}

func TestHeaderCustomUDPBuildRejectsExprWithoutArgs(t *testing.T) {
	parser := loadJSON(func() Buildable { return new(HeaderCustomUDP) })

	_, err := parser(`{
		"client": [
			{
				"transform": {
					"op": "concat"
				}
			}
		]
	}`)
	if err == nil || !strings.Contains(err.Error(), "transform args") {
		t.Fatalf("expected transform arg rejection, got %v", err)
	}
}

func TestXDriveStreamConfig(t *testing.T) {
	config := new(StreamConfig)
	if err := json.Unmarshal([]byte(`{
		"method": "xdrive",
		"xdriveSettings": {
			"remoteFolder": "/tmp/xdrive",
			"service": "local"
		}
	}`), config); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	built, err := config.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if built.ProtocolName != "xdrive" {
		t.Fatalf("ProtocolName is %q, want %q", built.ProtocolName, "xdrive")
	}
	if len(built.TransportSettings) != 1 || built.TransportSettings[0].ProtocolName != "xdrive" {
		t.Fatalf("TransportSettings is %v, want a single xdrive entry", built.TransportSettings)
	}
}

func TestXDriveRejectsUnknownService(t *testing.T) {
	config := new(XDriveConfig)
	if err := json.Unmarshal([]byte(`{"remoteFolder": "/tmp/xdrive", "service": "Dropbox"}`), config); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if _, err := config.Build(); err == nil || !strings.Contains(err.Error(), `use "google-drive", "template", "s3" or "local"`) {
		t.Fatalf("expected an unknown service error, got %v", err)
	}
}

func TestXDriveGoogleDriveName(t *testing.T) {
	for _, service := range []string{"google-drive", "Google Drive"} {
		config := &XDriveConfig{RemoteFolder: "folder-id", Service: service, Secrets: []string{"a", "b", "c"}}
		built, err := config.Build()
		if err != nil {
			t.Fatalf("%s: %v", service, err)
		}
		if got := built.(*xdrive.Config).Service; got != "google-drive" {
			t.Errorf("%s: service is %q, want google-drive", service, got)
		}
		config = &XDriveConfig{RemoteFolder: "folder-id", Service: service, Secrets: []string{"a", "b"}}
		if _, err := config.Build(); err == nil {
			t.Errorf("%s: accepted two secrets", service)
		}
	}
}

func TestXDriveTemplateStreamConfig(t *testing.T) {
	config := new(StreamConfig)
	if err := json.Unmarshal([]byte(`{
		"method": "xdrive",
		"xdriveSettings": {
			"remoteFolder": "folder",
			"service": "template",
			"secrets": ["user", "pass"],
			"template": {
				"flatten": true,
				"auth": {"type": "basic", "username": "{secret0}", "password": "{secret1}"},
				"put": {"method": "PUT", "url": "https://dav.example/{folder}/{name}"},
				"get": {"method": "GET", "url": "https://dav.example/{folder}/{name}"},
				"delete": {"method": "DELETE", "url": "https://dav.example/{folder}/{name}"},
				"list": {"method": "PROPFIND", "url": "https://dav.example/{folder}/", "namesRegex": "<d:href>/folder/([^<]+)</d:href>"}
			}
		}
	}`), config); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	built, err := config.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if built.ProtocolName != "xdrive" {
		t.Fatalf("ProtocolName is %q, want xdrive", built.ProtocolName)
	}
}

type logLines []string

func (l *logLines) Handle(msg log.Message) {
	*l = append(*l, msg.String())
}

// "alpn" ["http/1.1"] is warned about where the hello does not carry it, which
// is outside ECH with a fingerprint that has an ALPN of its own
func TestXDriveHTTP1ALPNWarning(t *testing.T) {
	var lines logLines
	log.RegisterHandler(&lines)

	for _, c := range []struct {
		method, tlsSettings string
		warn                bool
	}{
		{"xdrive", `{}`, false},
		{"xdrive", `{"alpn": ["http/1.1"]}`, true},
		{"xdrive", `{"alpn": ["http/1.1"], "fingerprint": "Firefox"}`, true},
		{"raw", `{"alpn": ["http/1.1"]}`, false},
		{"xdrive", `{"alpn": ["h2", "http/1.1"]}`, false},
		{"xdrive", `{"alpn": ["http/1.1"], "echConfigList": "udp://1.1.1.1"}`, false},
		{"xdrive", `{"alpn": ["http/1.1"], "fingerprint": "unsafe"}`, false},
		{"xdrive", `{"alpn": ["http/1.1"], "fingerprint": "hellogolang"}`, false},
		{"xdrive", `{"alpn": ["http/1.1"], "fingerprint": "randomized"}`, false},
		{"xdrive", `{"alpn": ["http/1.1"], "fingerprint": "hellorandomizednoalpn"}`, false},
	} {
		lines = nil
		config := new(StreamConfig)
		if err := json.Unmarshal([]byte(`{
			"method": "`+c.method+`",
			"security": "tls",
			"tlsSettings": `+c.tlsSettings+`,
			"xdriveSettings": {"remoteFolder": "/tmp/xdrive", "service": "local"}
		}`), config); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if _, err := config.Build(); err != nil {
			t.Fatalf("%s %s: %v", c.method, c.tlsSettings, err)
		}
		warned := false
		for _, line := range lines {
			warned = warned || strings.HasPrefix(line, "[Warning]") && strings.Contains(line, `"alpn"`)
		}
		if warned != c.warn {
			t.Errorf("%s %s: warned %v, want %v", c.method, c.tlsSettings, warned, c.warn)
		}
	}
}

// over h3 Google Drive takes only the noise mask, and no service takes brutal
func TestXDriveH3Checks(t *testing.T) {
	const (
		drive       = `"method": "xdrive", "xdriveSettings": {"remoteFolder": "f", "service": "google-drive", "secrets": ["a", "b", "c"]}`
		local       = `"method": "xdrive", "xdriveSettings": {"remoteFolder": "/tmp/xdrive", "service": "local"}`
		noise       = `{"type": "Noise", "settings": {"noise": [{"rand": "50-100"}]}}`
		salamander  = `{"type": "salamander", "settings": {"password": "p"}}`
		forceBrutal = `{"quicParams": {"congestion": "force-brutal", "brutalUp": "10 mbps"}}`
	)
	for _, c := range []struct {
		alpn, transport, finalmask string
		ok                         bool
	}{
		{`["h3"]`, drive, `{"udp": [` + noise + `]}`, true},
		{`["h3"]`, drive, `{"udp": [` + salamander + `]}`, false},
		{`["h3"]`, drive, `{"udp": [` + noise + `, ` + salamander + `]}`, false},
		{`["h3"]`, local, `{"udp": [` + salamander + `]}`, true},
		{`["h3"]`, `"method": "xdrive"`, `{"udp": [` + salamander + `]}`, true},
		{`["h2"]`, drive, `{"udp": [` + salamander + `]}`, true},
		{`null`, drive, `{"udp": [` + salamander + `]}`, true},
		{`["h3"]`, drive, `null`, true},
		{`["h3"]`, drive, `{"quicParams": {"congestion": "bbr"}}`, true},
		{`["h3"]`, drive, `{"quicParams": {"congestion": "brutal"}}`, false},
		{`["h3"]`, local, forceBrutal, false},
		{`["h3", "h2"]`, drive, `{"quicParams": {"congestion": "brutal"}}`, true},
		{`["h3"]`, `"method": "xhttp"`, forceBrutal, true},
	} {
		config := new(StreamConfig)
		if err := json.Unmarshal([]byte(`{
			`+c.transport+`,
			"security": "tls",
			"tlsSettings": {"alpn": `+c.alpn+`},
			"finalmask": `+c.finalmask+`
		}`), config); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if _, err := config.Build(); (err == nil) != c.ok {
			t.Errorf("alpn %s, %s, finalmask %s: %v", c.alpn, c.transport, c.finalmask, err)
		}
	}
}

// one h3 connection is not held back by a window like h2, so h3 takes one by default
func TestXDriveH3Connections(t *testing.T) {
	for _, c := range []struct {
		alpn string
		want int32
	}{
		{`["h3"]`, 1},
		{`["h2"]`, 4},
		{`null`, 4},
	} {
		config := new(StreamConfig)
		if err := json.Unmarshal([]byte(`{
			"method": "xdrive",
			"xdriveSettings": {"remoteFolder": "f", "service": "google-drive", "secrets": ["a", "b", "c"]},
			"security": "tls",
			"tlsSettings": {"alpn": `+c.alpn+`}
		}`), config); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		built, err := config.Build()
		if err != nil {
			t.Fatalf("alpn %s: %v", c.alpn, err)
		}
		xs, err := built.TransportSettings[0].Settings.GetInstance()
		if err != nil {
			t.Fatalf("alpn %s: %v", c.alpn, err)
		}
		if got := xs.(*xdrive.Config).Xmux.MaxConnections; got.From != c.want || got.To != c.want {
			t.Errorf("alpn %s: maxConnections is %d-%d, want %d", c.alpn, got.From, got.To, c.want)
		}
	}
}

func TestXDriveTemplateNeedsTemplate(t *testing.T) {
	config := new(XDriveConfig)
	if err := json.Unmarshal([]byte(`{"remoteFolder": "f", "service": "template"}`), config); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if _, err := config.Build(); err == nil {
		t.Fatal("Build accepted a template service without a template")
	}
}

const (
	xdriveStream = `"streamSettings": {"network": "xdrive", "xdriveSettings": {"remoteFolder": "f", "service": "local"}}`
	xdriveID     = `"id": "27848739-7e62-4138-9fd3-098a63964b6b"`
	xdriveServer = `"address": "127.0.0.1", "port": 443, ` + xdriveID
	xdriveEnc    = `"encryption": "mlkem768x25519plus.native.0rtt.XKbaq1BuzJKKKPxZbwgRpn-gYQbnhrYketgezASCL1I"`
	xdriveDec    = `"decryption": "mlkem768x25519plus.native.600s.UKfUEMDdjlEnycTMBP0a08acky8vRRKSrM1MRnaYk3s"`
)

func TestXDriveOutboundConfig(t *testing.T) {
	build := func(s string) error {
		c := new(OutboundDetourConfig)
		if err := json.Unmarshal([]byte(s), c); err != nil {
			return err
		}
		_, err := c.Build()
		return err
	}

	for _, input := range []string{
		`{"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc + `, "multiplex": {"concurrency": 8}}, ` + xdriveStream + `}`,
		`{"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc + `, "multiplex": {"concurrency": 8, "xudpConcurrency": 8, "xudpProxyUDP443": "allow"}}, ` + xdriveStream + `}`,
		`{"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc + `, "reverse": {"tag": "r"}}, ` + xdriveStream + `}`,
		`{"protocol": "vless", "settings": {"address": "127.0.0.1", "port": 443, ` + xdriveID + `, ` + xdriveEnc + `, "multiplex": {"concurrency": 8}}, ` + xdriveStream + `}`,
	} {
		if err := build(input); err != nil {
			t.Errorf("%s: %v", input, err)
		}
	}
	for _, c := range []struct{ input, err string }{
		{`{"protocol": "vless", "settings": {` + xdriveServer + `, "encryption": "none", "multiplex": {"concurrency": 8}}, ` + xdriveStream + `}`, `"encryption"`},
		{`{"protocol": "vless", "settings": {"address": "example.com", "port": 443, ` + xdriveID + `, "encryption": "none", "multiplex": {"concurrency": 8}}, ` + xdriveStream + `}`, `"encryption"`},
		{`{"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc + `, "multiplex": {"concurrency": 8, "xudpProxyUDP443": "skip"}}, ` + xdriveStream + `}`, `"xudpProxyUDP443":"skip"`},
		{`{"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc + `, "flow": "xtls-rprx-vision", "multiplex": {"concurrency": 8}}, ` + xdriveStream + `}`, `"flow"`},
		{`{"protocol": "vless", "settings": {"address": "127.0.0.1", "port": 443, ` + xdriveID + `, ` + xdriveEnc + `, "flow": "xtls-rprx-vision", "multiplex": {"concurrency": 8}}, ` + xdriveStream + `}`, `"flow"`},
		{`{"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc + `, "testpre": 1, "multiplex": {"concurrency": 8}}, ` + xdriveStream + `}`, `"testpre"`},
		{`{"protocol": "vmess", "settings": {` + xdriveServer + `}, ` + xdriveStream + `, "mux": {"enabled": true}}`, "VLESS"},
		{`{"protocol": "trojan", "settings": {"address": "example.com", "port": 443, "password": "p"}, ` + xdriveStream + `, "mux": {"enabled": true}}`, "VLESS"},
		{`{"protocol": "freedom", ` + xdriveStream + `}`, "VLESS"},
	} {
		if err := build(c.input); err == nil || !strings.Contains(err.Error(), "xdrive transport") || !strings.Contains(err.Error(), c.err) {
			t.Errorf("expected an xdrive error about %s for %s, got %v", c.err, c.input, err)
		}
	}
}

func TestXDriveInboundConfig(t *testing.T) {
	build := func(s string) error {
		c := new(InboundDetourConfig)
		if err := json.Unmarshal([]byte(s), c); err != nil {
			return err
		}
		_, err := c.Build()
		return err
	}

	for _, input := range []string{
		`{"protocol": "vless", "port": 443, "settings": {"clients": [{` + xdriveID + `}], ` + xdriveDec + `}, ` + xdriveStream + `}`,
		`{"protocol": "vless", "listen": "@xdrive", "settings": {"clients": [{` + xdriveID + `}], ` + xdriveDec + `}, ` + xdriveStream + `}`,
	} {
		if err := build(input); err != nil {
			t.Errorf("%s: %v", input, err)
		}
	}
	for _, c := range []struct{ input, err string }{
		{`{"protocol": "vless", "port": 443, "settings": {"clients": [{` + xdriveID + `}], "decryption": "none"}, ` + xdriveStream + `}`, `"decryption"`},
		{`{"protocol": "vless", "port": 443, "settings": {"clients": [{` + xdriveID + `}], ` + xdriveDec + `, "flow": "xtls-rprx-vision"}, ` + xdriveStream + `}`, `"flow"`},
		{`{"protocol": "vless", "port": 443, "settings": {"clients": [{` + xdriveID + `, "flow": "xtls-rprx-vision"}], ` + xdriveDec + `}, ` + xdriveStream + `}`, `"flow"`},
		{`{"protocol": "vmess", "port": 443, "settings": {"clients": [{` + xdriveID + `}]}, ` + xdriveStream + `}`, "VLESS"},
		{`{"protocol": "vless", "port": "10800-10803", "settings": {"clients": [{` + xdriveID + `}], ` + xdriveDec + `}, ` + xdriveStream + `}`, "one port"},
	} {
		if err := build(c.input); err == nil || !strings.Contains(err.Error(), "xdrive transport") || !strings.Contains(err.Error(), c.err) {
			t.Errorf("expected an xdrive error about %s for %s, got %v", c.err, c.input, err)
		}
	}
}

func TestXDriveXmux(t *testing.T) {
	defaults := func(connections int32) *splithttp.XmuxConfig {
		return &splithttp.XmuxConfig{
			MaxConcurrency:   &splithttp.RangeConfig{},
			MaxConnections:   &splithttp.RangeConfig{From: connections, To: connections},
			CMaxReuseTimes:   &splithttp.RangeConfig{},
			HMaxRequestTimes: &splithttp.RangeConfig{},
			HMaxReusableSecs: &splithttp.RangeConfig{From: 1800, To: 3000},
		}
	}
	for _, c := range []struct {
		input string
		want  *splithttp.XmuxConfig
	}{
		{`{"service": "google-drive", "secrets": ["a", "b", "c"]}`, defaults(4)},
		{`{"service": "template", "template": {}}`, defaults(1)},
		{`{"service": "google-drive", "secrets": ["a", "b", "c"], "xmux": {"maxConcurrency": "1-2", "hMaxRequestTimes": 100, "hKeepAlivePeriod": -1}}`, &splithttp.XmuxConfig{
			MaxConcurrency:   &splithttp.RangeConfig{From: 1, To: 2},
			MaxConnections:   &splithttp.RangeConfig{},
			CMaxReuseTimes:   &splithttp.RangeConfig{},
			HMaxRequestTimes: &splithttp.RangeConfig{From: 100, To: 100},
			HMaxReusableSecs: &splithttp.RangeConfig{},
			HKeepAlivePeriod: -1,
		}},
	} {
		config := new(XDriveConfig)
		if err := json.Unmarshal([]byte(c.input), config); err != nil {
			t.Fatalf("%s: Unmarshal: %v", c.input, err)
		}
		built, err := config.Build()
		if err != nil {
			t.Fatalf("%s: Build: %v", c.input, err)
		}
		if got := built.(*xdrive.Config).Xmux; !proto.Equal(got, c.want) {
			t.Errorf("%s: xmux is %v, want %v", c.input, got, c.want)
		}
	}

	config := new(XDriveConfig)
	if err := json.Unmarshal([]byte(`{"service": "template", "template": {}, "xmux": {"maxConnections": 2, "maxConcurrency": 8}}`), config); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if _, err := config.Build(); err == nil {
		t.Error("Build accepted maxConnections with maxConcurrency")
	}
}

const (
	ymqStream = `"streamSettings": {"network": "ymq", "ymqSettings": {"up": "https://example.invalid/up", "down": "https://example.invalid/down", "accessKey": "a", "secretKey": "b"}}`
	ymqVless  = `"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc
)

// ymqBuilt builds a StreamConfig with the given ymqSettings and returns the ymq Config
// after its real round trip through the typed message.
func ymqBuilt(t *testing.T, settings string) *ymq.Config {
	t.Helper()
	config := new(StreamConfig)
	if err := json.Unmarshal([]byte(`{"method": "ymq", "ymqSettings": `+settings+`}`), config); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	built, err := config.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if built.ProtocolName != "ymq" {
		t.Fatalf("ProtocolName is %q, want %q", built.ProtocolName, "ymq")
	}
	if len(built.TransportSettings) != 1 || built.TransportSettings[0].ProtocolName != "ymq" {
		t.Fatalf("TransportSettings is %v, want a single ymq entry", built.TransportSettings)
	}
	s, err := built.TransportSettings[0].Settings.GetInstance()
	if err != nil {
		t.Fatalf("GetInstance: %v", err)
	}
	return s.(*ymq.Config)
}

func TestYMQStreamConfig(t *testing.T) {
	got := ymqBuilt(t, `{"up": "https://example.invalid/up", "down": "test-queue-down", "endpoint": "https://message-queue.api.cloud.yandex.net", "region": "ru-central1", "accessKey": "a", "secretKey": "b", "segmentBytes": 65536, "flushIntervalMs": 50, "sendConcurrency": 2, "reorderCapBytes": 4194304, "gapTimeoutMs": 30000, "idleTimeoutSecs": 60, "compression": "flate", "provision": "warn", "retentionSecs": 3600}`)
	want := &ymq.Config{
		Up:              "https://example.invalid/up",
		Down:            "test-queue-down",
		Endpoint:        "https://message-queue.api.cloud.yandex.net",
		Region:          "ru-central1",
		AccessKey:       "a",
		SecretKey:       "b",
		SegmentBytes:    65536,
		FlushIntervalMs: 50,
		SendConcurrency: 2,
		ReorderCapBytes: 4194304,
		GapTimeoutMs:    30000,
		IdleTimeoutSecs: 60,
		Compression:     "flate",
		Provision:       "warn",
		RetentionSecs:   3600,
	}
	if !proto.Equal(got, want) {
		t.Errorf("built %v, want %v", got, want)
	}
}

// zero values reach the proto Config as zero, so the defaults live only in its getters
func TestYMQStreamConfigDefaults(t *testing.T) {
	got := ymqBuilt(t, `{"up": "https://example.invalid/up", "down": "https://example.invalid/down", "compression": "none", "provision": "ensure"}`)
	if want := (&ymq.Config{Up: "https://example.invalid/up", Down: "https://example.invalid/down", Compression: "none", Provision: "ensure"}); !proto.Equal(got, want) {
		t.Errorf("built %v, want %v", got, want)
	}
	for _, c := range []struct {
		name string
		got  int64
		want int64
	}{
		{"segmentBytes", int64(got.SegmentBytes), 0},
		{"flushIntervalMs", int64(got.FlushIntervalMs), 0},
		{"sendConcurrency", int64(got.SendConcurrency), 0},
		{"reorderCapBytes", int64(got.ReorderCapBytes), 0},
		{"gapTimeoutMs", int64(got.GapTimeoutMs), 0},
		{"idleTimeoutSecs", int64(got.IdleTimeoutSecs), 0},
		{"retentionSecs", got.RetentionSecs, 0},
		{"SegmentBytesOrDefault", int64(got.GetSegmentBytesOrDefault()), int64(ymq.DefaultSegmentBytes)},
		{"FlushIntervalMsOrDefault", int64(got.GetFlushIntervalMsOrDefault()), int64(ymq.DefaultFlushIntervalMs)},
		{"SendConcurrencyOrDefault", int64(got.GetSendConcurrencyOrDefault()), int64(ymq.DefaultSendConcurrency)},
		{"ReorderCapBytesOrDefault", int64(got.GetReorderCapBytesOrDefault()), int64(ymq.DefaultReorderCapBytes)},
		{"GapTimeoutMsOrDefault", int64(got.GetGapTimeoutMsOrDefault()), int64(ymq.DefaultGapTimeoutMs)},
		{"IdleTimeoutSecsOrDefault", int64(got.GetIdleTimeoutSecsOrDefault()), int64(ymq.DefaultIdleTimeoutSecs)},
		{"RetentionSecsOrDefault", got.GetRetentionSecsOrDefault(), ymq.DefaultRetentionSecs},
	} {
		if c.got != c.want {
			t.Errorf("%s is %d, want %d", c.name, c.got, c.want)
		}
	}
	if got.GetCompressionOrDefault() != ymq.CompressionNone || got.GetProvisionOrDefault() != ymq.ProvisionEnsure {
		t.Errorf("compression/provision default is %q/%q, want %q/%q", got.GetCompressionOrDefault(), got.GetProvisionOrDefault(), ymq.CompressionNone, ymq.ProvisionEnsure)
	}

	// "compression" and "provision" may be omitted altogether, the result is the same
	bare := ymqBuilt(t, `{"up": "https://example.invalid/up", "down": "https://example.invalid/down"}`)
	if want := (&ymq.Config{Up: "https://example.invalid/up", Down: "https://example.invalid/down"}); !proto.Equal(bare, want) {
		t.Errorf("built %v, want %v", bare, want)
	}
	if bare.GetCompressionOrDefault() != ymq.CompressionNone || bare.GetProvisionOrDefault() != ymq.ProvisionEnsure {
		t.Errorf("omitted compression/provision default is %q/%q, want %q/%q", bare.GetCompressionOrDefault(), bare.GetProvisionOrDefault(), ymq.CompressionNone, ymq.ProvisionEnsure)
	}
}

func TestYMQOutboundConfig(t *testing.T) {
	build := func(s string) (proto.Message, error) {
		c := new(OutboundDetourConfig)
		if err := json.Unmarshal([]byte(s), c); err != nil {
			return nil, err
		}
		built, err := c.Build()
		if err != nil {
			return nil, err
		}
		return built.ProxySettings.GetInstance()
	}
	for _, input := range []string{
		`{` + ymqVless + `}, ` + ymqStream + `}`,
		`{` + ymqVless + `, "multiplex": {"concurrency": 8}}, ` + ymqStream + `}`,
		`{` + ymqVless + `, "multiplex": {"concurrency": 8, "xudpConcurrency": 8, "xudpProxyUDP443": "allow"}}, ` + ymqStream + `}`,
		`{` + ymqVless + `, "reverse": {"tag": "r"}}, ` + ymqStream + `}`,
		`{"protocol": "vless", "settings": {"address": "127.0.0.1", "port": 443, ` + xdriveID + `, ` + xdriveEnc + `, "multiplex": {"concurrency": 8}}, ` + ymqStream + `}`,
	} {
		if _, err := build(input); err != nil {
			t.Errorf("%s: %v", input, err)
		}
	}
	// without "multiplex" every connection gets native multiplex, like on xdrive
	for _, c := range []struct {
		input string
		want  *vless.Multiplex
	}{
		{`{` + ymqVless + `}, ` + ymqStream + `}`, &vless.Multiplex{Concurrency: 128}},
		{`{` + ymqVless + `, "multiplex": {"concurrency": 8}}, ` + ymqStream + `}`, &vless.Multiplex{Concurrency: 8, XudpProxyUDP443: "reject"}},
	} {
		ts, err := build(c.input)
		if err != nil {
			t.Errorf("%s: %v", c.input, err)
			continue
		}
		if got := ts.(*outbound.Config).Multiplex; !proto.Equal(got, c.want) {
			t.Errorf("%s: multiplex is %v, want %v", c.input, got, c.want)
		}
	}
	for _, c := range []struct{ input, err string }{
		{`{"protocol": "vless", "settings": {"address": "127.0.0.1", "port": 443, ` + xdriveID + `, "encryption": "none", "multiplex": {"concurrency": 8}}, ` + ymqStream + `}`, `"encryption"`},
		{`{` + ymqVless + `, "multiplex": {"concurrency": 8, "xudpProxyUDP443": "skip"}}, ` + ymqStream + `}`, `"xudpProxyUDP443":"skip"`},
		{`{` + ymqVless + `, "testpre": 1, "multiplex": {"concurrency": 8}}, ` + ymqStream + `}`, `"testpre"`},
		{`{"protocol": "vmess", "settings": {` + xdriveServer + `}, ` + ymqStream + `, "mux": {"enabled": true}}`, "VLESS"},
		{`{"protocol": "trojan", "settings": {"address": "example.com", "port": 443, "password": "p"}, ` + ymqStream + `, "mux": {"enabled": true}}`, "VLESS"},
		{`{"protocol": "freedom", ` + ymqStream + `}`, "VLESS"},
	} {
		if _, err := build(c.input); err == nil || !strings.Contains(err.Error(), "ymq transport") || !strings.Contains(err.Error(), c.err) {
			t.Errorf("expected a ymq error about %s for %s, got %v", c.err, c.input, err)
		}
	}
}

func TestYMQInboundConfig(t *testing.T) {
	build := func(s string) error {
		c := new(InboundDetourConfig)
		if err := json.Unmarshal([]byte(s), c); err != nil {
			return err
		}
		_, err := c.Build()
		return err
	}
	for _, input := range []string{
		`{"protocol": "vless", "listen": "127.0.0.1", "port": 443, "settings": {"clients": [{` + xdriveID + `}], ` + xdriveDec + `}, ` + ymqStream + `}`,
	} {
		if err := build(input); err != nil {
			t.Errorf("%s: %v", input, err)
		}
	}
	for _, c := range []struct{ input, err string }{
		{`{"protocol": "vless", "listen": "127.0.0.1", "port": 443, "settings": {"clients": [{` + xdriveID + `}], "decryption": "none"}, ` + ymqStream + `}`, `"decryption"`},
		{`{"protocol": "vless", "listen": "127.0.0.1", "port": 443, "settings": {"clients": [{` + xdriveID + `}], ` + xdriveDec + `, "flow": "xtls-rprx-vision"}, ` + ymqStream + `}`, `"flow"`},
		{`{"protocol": "vless", "listen": "127.0.0.1", "port": 443, "settings": {"clients": [{` + xdriveID + `, "flow": "xtls-rprx-vision"}], ` + xdriveDec + `}, ` + ymqStream + `}`, `"flow"`},
		{`{"protocol": "vmess", "listen": "127.0.0.1", "port": 443, "settings": {"clients": [{` + xdriveID + `}]}, ` + ymqStream + `}`, "VLESS"},
		{`{"protocol": "vless", "listen": "127.0.0.1", "port": "10800-10803", "settings": {"clients": [{` + xdriveID + `}], ` + xdriveDec + `}, ` + ymqStream + `}`, "one port"},
	} {
		if err := build(c.input); err == nil || !strings.Contains(err.Error(), "ymq transport") || !strings.Contains(err.Error(), c.err) {
			t.Errorf("expected a ymq error about %s for %s, got %v", c.err, c.input, err)
		}
	}
}

func TestYMQValidationErrors(t *testing.T) {
	outboundConfig := func(s string) error {
		c := new(OutboundDetourConfig)
		if err := json.Unmarshal([]byte(s), c); err != nil {
			return err
		}
		_, err := c.Build()
		return err
	}
	for _, c := range []struct{ input, err string }{
		{`{"protocol": "vless", "settings": {` + xdriveServer + `, ` + xdriveEnc + `, "flow": "xtls-rprx-vision", "multiplex": {"concurrency": 8}}, ` + ymqStream + `}`, `"flow"`},
		{`{"protocol": "vless", "settings": {` + xdriveServer + `, "encryption": "none", "multiplex": {"concurrency": 8}}, ` + ymqStream + `}`, `"encryption"`},
	} {
		if err := outboundConfig(c.input); err == nil || !strings.Contains(err.Error(), "ymq transport") || !strings.Contains(err.Error(), c.err) {
			t.Errorf("expected a ymq error about %s for %s, got %v", c.err, c.input, err)
		}
	}
	for _, c := range []struct{ settings, err string }{
		{`{"up": "u", "down": "d", "compression": "zstd"}`, `unknown "compression": "zstd"`},
		{`{"up": "u", "down": "d", "provision": "yolo"}`, `unknown "provision": "yolo"`},
		{`{"up": "u", "down": "d", "segmentBytes": 300000}`, `"segmentBytes"`},
		{`{"up": "u", "down": "d", "segmentBytes": -1}`, `"segmentBytes"`},
		{`{"up": "u"}`, `"down"`},
		{`{"down": "d"}`, `"up"`},
		{`{"up": "u", "down": "d", "endpoint": "http://message-queue.api.cloud.yandex.net"}`, `"endpoint"`},
		{`{"up": "u", "down": "d", "endpoint": "http://example.com"}`, `"endpoint"`},
		{`{"up": "u", "down": "d", "endpoint": "message-queue.api.cloud.yandex.net"}`, `"endpoint"`},
		{`{"up": "u", "down": "d", "region": "  "}`, `"region"`},
		{`{"up": "u", "down": "d", "flushIntervalMs": -1}`, `"flushIntervalMs"`},
		{`{"up": "u", "down": "d", "sendConcurrency": -1}`, `"sendConcurrency"`},
		{`{"up": "u", "down": "d", "reorderCapBytes": 1000}`, `"reorderCapBytes"`},
		{`{"up": "u", "down": "d", "gapTimeoutMs": -1}`, `"gapTimeoutMs"`},
		{`{"up": "u", "down": "d", "gapTimeoutMs": 5000}`, `"gapTimeoutMs" (5000) must exceed the poller's worst-case wake window: "pollerWaitSeconds" is 20 s`},
		{`{"up": "u", "down": "d", "gapTimeoutMs": 20000}`, `"pollerWaitSeconds" is 20 s`},
		{`{"up": "u", "down": "d", "idleTimeoutSecs": -1}`, `"idleTimeoutSecs"`},
		{`{"up": "u", "down": "d", "retentionSecs": 30}`, `"retentionSecs"`},
		{`{"up": "u", "down": "d", "retentionSecs": 1209601}`, `"retentionSecs"`},
	} {
		config := new(StreamConfig)
		if err := json.Unmarshal([]byte(`{"method": "ymq", "ymqSettings": `+c.settings+`}`), config); err != nil {
			t.Errorf("%s: Unmarshal: %v", c.settings, err)
			continue
		}
		_, err := config.Build()
		if err == nil || !strings.Contains(err.Error(), "Failed to build YMQ config.") || !strings.Contains(err.Error(), c.err) {
			t.Errorf("expected a YMQ config error about %s for %s, got %v", c.err, c.settings, err)
		}
	}
	// the lower bounds are exclusive only for zero, the values around them are accepted
	for _, settings := range []string{
		`{"up": "u", "down": "d", "segmentBytes": 1}`,
		`{"up": "u", "down": "d", "segmentBytes": 196576}`,
		`{"up": "u", "down": "d", "reorderCapBytes": 196576}`,
		`{"up": "u", "down": "d", "sendConcurrency": 1, "gapTimeoutMs": 30000, "idleTimeoutSecs": 1, "flushIntervalMs": 0}`,
		`{"up": "u", "down": "d", "retentionSecs": 60}`,
		`{"up": "u", "down": "d", "retentionSecs": 1209600}`,
		`{"up": "u", "down": "d", "compression": "none", "provision": "off"}`,
		`{"up": "u", "down": "d", "endpoint": "http://127.0.0.1:4566"}`,
	} {
		ymqBuilt(t, settings)
	}
}
