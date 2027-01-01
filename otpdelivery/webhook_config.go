package otpdelivery

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// WebhookConfig is one committed database snapshot. Never serialize the
// signing key, including in an administrative response or diagnostic.
type WebhookConfig struct {
	Enabled        bool
	URL            string
	Secret         string `json:"-"`
	TimeoutSeconds int
	Revision       int64
}

func (WebhookConfig) String() string { return "OTP webhook (redacted)" }

type WebhookLoader func(context.Context) (WebhookConfig, error)

// Resolve takes a fresh snapshot for each delivery. A failed database read or
// broken enabled route must not silently send credentials via another channel.
func Resolve(ctx context.Context, smtp Sender, load WebhookLoader) (Sender, error) {
	if load == nil {
		return smtp, nil
	}
	cfg, err := load(ctx)
	if err != nil {
		return nil, errors.New("email delivery settings unavailable")
	}
	if !cfg.Enabled {
		return smtp, nil
	}
	sender, err := newWebhook(cfg)
	if err != nil {
		return nil, err
	}
	return sender, nil
}

var errWebhookAddress = errors.New("请填写公网 HTTPS 地址，不能包含凭据、查询参数或片段")

func (cfg WebhookConfig) Validate() error {
	if cfg.TimeoutSeconds < 1 || cfg.TimeoutSeconds > 60 {
		return errors.New("超时时间须为 1 到 60 秒")
	}
	if len(cfg.Secret) > 512 || !utf8.ValidString(cfg.Secret) || strings.IndexFunc(cfg.Secret, unicode.IsControl) >= 0 ||
		(cfg.Secret != "" && strings.TrimSpace(cfg.Secret) == "") {
		return errors.New("签名密钥不能全为空白、含控制字符或超过 512 字节")
	}
	if cfg.URL == "" && !cfg.Enabled {
		return nil
	}
	if len(cfg.URL) > 2048 || strings.ContainsAny(cfg.URL, "?#\\") || strings.IndexFunc(cfg.URL, unicode.IsSpace) >= 0 {
		return errWebhookAddress
	}
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return errWebhookAddress
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return errWebhookAddress
		}
	}
	host := strings.ToLower(u.Hostname())
	if ip, err := netip.ParseAddr(host); err == nil {
		if !publicWebhookIP(ip) {
			return errWebhookAddress
		}
		return nil
	}
	if len(host) > 253 || !strings.Contains(host, ".") || strings.Trim(host, "0123456789.") == "" ||
		strings.HasSuffix(host, ".localhost") || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
		return errWebhookAddress
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' ||
			strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
			return errWebhookAddress
		}
	}
	return nil
}

// Exclude non-public special-use networks that IsGlobalUnicast alone accepts,
// including shared space and IPv6 transition ranges embedding IPv4 addresses.
var webhookIPv6Global = netip.MustParsePrefix("2000::/3")
var webhookSpecial = []netip.Prefix{
	netip.MustParsePrefix("168.63.129.16/32"), // Azure platform virtual IP
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

func publicWebhookIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Zone() != "" || (ip.Is6() && !webhookIPv6Global.Contains(ip)) {
		return false
	}
	for _, prefix := range webhookSpecial {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

// Resolve once per connection and dial only a checked numeric address. TLS
// still verifies the configured host. Never use a process-wide HTTP proxy.
func webhookDialer(lookup func(context.Context, string, string) ([]netip.Addr, error),
	dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, errWebhookAddress
		}
		var ips []netip.Addr
		if ip, err := netip.ParseAddr(host); err == nil {
			ips = []netip.Addr{ip}
		} else {
			ips, err = lookup(ctx, "ip", host+".")
			if err != nil || len(ips) == 0 {
				return nil, errWebhookAddress
			}
		}
		for _, ip := range ips {
			if !publicWebhookIP(ip) {
				return nil, errWebhookAddress
			}
		}
		for _, ip := range ips {
			conn, err := dial(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
			if err == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				break
			}
		}
		return nil, errors.New("webhook connection failed")
	}
}

var webhookTransport = &http.Transport{
	DialContext:            webhookDialer(net.DefaultResolver.LookupNetIP, (&net.Dialer{Timeout: 10 * time.Second}).DialContext),
	TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
	DisableKeepAlives:      true,
	MaxResponseHeaderBytes: 32 << 10,
}
