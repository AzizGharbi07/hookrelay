package security

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

func TestSSRFPolicyBlocksPrivateAndMetadataIPs(t *testing.T) {
	policy := SSRFPolicy{}
	blocked := []string{
		"https://127.0.0.1/hook",
		"https://localhost/hook",
		"https://169.254.169.254/latest/meta-data/",
		"https://10.0.0.5/hook",
		"https://172.16.1.2/hook",
		"https://192.168.1.10/hook",
		"https://100.64.0.1/hook",
		"https://0.0.0.0/hook",
		"https://[::1]/hook",
		"https://[fc00::1]/hook",
		"https://[fe80::1]/hook",
		"http://example.com/hook",
		"file:///etc/passwd",
	}
	for _, raw := range blocked {
		if _, err := policy.ValidateURL(raw); !errors.Is(err, ErrSSRFBlocked) {
			t.Errorf("ValidateURL(%q) = %v, want ErrSSRFBlocked", raw, err)
		}
	}

	if _, err := policy.ValidateURL("https://example.com/webhook"); err != nil {
		t.Fatalf("expected public https URL to pass, got %v", err)
	}
}

func TestSSRFPolicyAllowedCIDROverride(t *testing.T) {
	policy := SSRFPolicy{
		AllowHTTPTargets: true,
		AllowedCIDRs:     []netip.Prefix{netip.MustParsePrefix("10.20.0.0/16")},
	}
	if _, err := policy.ValidateURL("http://10.20.1.5:8080/hook"); err != nil {
		t.Fatalf("expected allowlisted CIDR to pass, got %v", err)
	}
	if _, err := policy.ValidateURL("http://10.30.1.5:8080/hook"); !errors.Is(err, ErrSSRFBlocked) {
		t.Fatalf("expected non-allowlisted private IP to be blocked, got %v", err)
	}
}

func TestSafeHTTPClientBlocksLoopbackAtConnectTime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	blockedClient := NewSafeHTTPClient(2*time.Second, SSRFPolicy{AllowHTTPTargets: true})
	if _, err := blockedClient.Get(srv.URL); !errors.Is(err, ErrSSRFBlocked) {
		t.Fatalf("expected connect-time SSRF block against loopback, got %v", err)
	}

	allowedClient := NewSafeHTTPClient(2*time.Second, SSRFPolicy{AllowPrivateTargets: true})
	resp, err := allowedClient.Get(srv.URL)
	if err != nil {
		t.Fatalf("expected allow-private client to succeed, got %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
}

func TestAPIKeyHashAndVerify(t *testing.T) {
	key, err := GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	hash := HashAPIKey(key)
	if hash == key {
		t.Fatal("hash must not equal raw key")
	}
	if !VerifyAPIKey(key, hash) {
		t.Fatal("expected valid API key to verify")
	}
	if VerifyAPIKey(key+"x", hash) {
		t.Fatal("expected tampered API key to fail")
	}
	if VerifyAPIKey("", hash) || VerifyAPIKey(key, "") {
		t.Fatal("expected empty inputs to fail")
	}
}
