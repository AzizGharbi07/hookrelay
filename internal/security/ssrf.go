package security

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

var (
	// ErrSSRFBlocked indicates a target URL or resolved IP violated SSRF policy.
	ErrSSRFBlocked = errors.New("target blocked by SSRF policy")

	blockedPrefixes = mustParsePrefixes([]string{
		"0.0.0.0/8",
		"10.0.0.0/8",
		"100.64.0.0/10",
		"127.0.0.0/8",
		"169.254.0.0/16",
		"172.16.0.0/12",
		"192.0.0.0/24",
		"192.168.0.0/16",
		"198.18.0.0/15",
		"224.0.0.0/4",
		"240.0.0.0/4",
		"::/128",
		"::1/128",
		"fc00::/7",
		"fe80::/10",
		"ff00::/8",
	})
)

func mustParsePrefixes(raw []string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(raw))
	for _, s := range raw {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}

// SSRFPolicy configures allowed outbound webhook schemes and IP ranges.
type SSRFPolicy struct {
	AllowPrivateTargets bool
	AllowHTTPTargets    bool
	AllowedCIDRs        []netip.Prefix
	Resolver            *net.Resolver
}

// ValidateAddr checks whether a single IP address is allowed by the policy.
func (p SSRFPolicy) ValidateAddr(addr netip.Addr) error {
	addr = addr.Unmap()
	if !addr.IsValid() {
		return fmt.Errorf("%w: invalid IP address", ErrSSRFBlocked)
	}
	if p.AllowPrivateTargets {
		return nil
	}
	for _, allowed := range p.AllowedCIDRs {
		if allowed.Contains(addr) {
			return nil
		}
	}
	if addr.IsLoopback() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() || addr.IsPrivate() || addr.IsUnspecified() {
		return fmt.Errorf("%w: non-public IP %s", ErrSSRFBlocked, addr)
	}
	for _, prefix := range blockedPrefixes {
		if prefix.Contains(addr) {
			return fmt.Errorf("%w: restricted IP %s", ErrSSRFBlocked, addr)
		}
	}
	return nil
}

// ValidateURL validates the URL scheme, host format, and (when literal IP) IP policy.
func (p SSRFPolicy) ValidateURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid URL: %v", ErrSSRFBlocked, err)
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
	case "http":
		if !p.AllowHTTPTargets && !p.AllowPrivateTargets {
			return nil, fmt.Errorf("%w: plaintext http scheme disallowed", ErrSSRFBlocked)
		}
	default:
		return nil, fmt.Errorf("%w: unsupported scheme %q", ErrSSRFBlocked, u.Scheme)
	}

	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("%w: empty hostname", ErrSSRFBlocked)
	}

	if addr, err := netip.ParseAddr(host); err == nil {
		if err := p.ValidateAddr(addr); err != nil {
			return nil, err
		}
		return u, nil
	}

	if !p.AllowPrivateTargets && (strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost")) {
		return nil, fmt.Errorf("%w: localhost disallowed", ErrSSRFBlocked)
	}

	return u, nil
}

// ValidateURLAndResolve validates the URL and resolves its DNS records to block private targets at registration time.
func (p SSRFPolicy) ValidateURLAndResolve(ctx context.Context, rawURL string) (*url.URL, error) {
	u, err := p.ValidateURL(rawURL)
	if err != nil {
		return nil, err
	}
	host := u.Hostname()
	if _, err := netip.ParseAddr(host); err == nil {
		return u, nil
	}
	if p.AllowPrivateTargets {
		return u, nil
	}

	res := p.Resolver
	if res == nil {
		res = net.DefaultResolver
	}
	addrs, err := res.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, fmt.Errorf("%w: dns lookup failed for %q: %v", ErrSSRFBlocked, host, err)
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("%w: no IP addresses resolved for %q", ErrSSRFBlocked, host)
	}
	for _, addr := range addrs {
		if err := p.ValidateAddr(addr); err != nil {
			return nil, err
		}
	}
	return u, nil
}

// NewSafeHTTPClient returns an http.Client that blocks DNS rebinding and unsafe redirects.
func NewSafeHTTPClient(timeout time.Duration, policy SSRFPolicy) *http.Client {
	dialer := &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return fmt.Errorf("%w: invalid peer address %q", ErrSSRFBlocked, address)
			}
			addr, err := netip.ParseAddr(host)
			if err != nil {
				return fmt.Errorf("%w: unparseable peer IP %q", ErrSSRFBlocked, host)
			}
			return policy.ValidateAddr(addr)
		},
	}

	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   minDuration(timeout, 5*time.Second),
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			// Do not follow redirects automatically for webhook delivery to prevent SSRF pivots.
			return http.ErrUseLastResponse
		},
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
