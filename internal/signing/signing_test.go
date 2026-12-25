package signing

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestGenerateAndMaskSecret(t *testing.T) {
	s, err := GenerateSecret()
	if err != nil {
		t.Fatalf("GenerateSecret() error: %v", err)
	}
	if !strings.HasPrefix(s, "whsec_") || len(s) != 6+64 {
		t.Fatalf("unexpected generated secret format: len=%d", len(s))
	}
	masked := MaskSecret(s)
	if !strings.HasPrefix(masked, "whsec_****...****") || masked == s {
		t.Fatalf("unexpected masked output: %q", masked)
	}
	if MaskSecret("short") != "****" {
		t.Fatalf("expected short secret to be fully masked")
	}
}

func TestSignAndVerifyHappyPath(t *testing.T) {
	key, err := GenerateSecret()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1735000000, 0)
	payload := []byte(`{"event":"invoice.paid","amount":4200}`)
	hdr := Sign(key, now, payload)

	if err := Verify([]string{key}, hdr, payload, now.Add(30*time.Second), 5*time.Minute); err != nil {
		t.Fatalf("Verify() failed: %v", err)
	}
}

func TestVerifyDualSecretRotation(t *testing.T) {
	oldKey, _ := GenerateSecret()
	newKey, _ := GenerateSecret()
	now := time.Unix(1735000000, 0)
	payload := []byte(`{"ok":true}`)

	hdr := Sign(oldKey, now, payload)
	if err := Verify([]string{newKey, oldKey}, hdr, payload, now, 5*time.Minute); err != nil {
		t.Fatalf("expected rotated previous key to verify: %v", err)
	}
}

func TestVerifyRejectsReplayTamperAndMalformed(t *testing.T) {
	key, _ := GenerateSecret()
	now := time.Unix(1735000000, 0)
	payload := []byte(`{"id":"1"}`)
	hdr := Sign(key, now, payload)

	if err := Verify([]string{key}, hdr, payload, now.Add(6*time.Minute), 5*time.Minute); !errors.Is(err, ErrReplayDetected) {
		t.Fatalf("expected ErrReplayDetected (past), got %v", err)
	}
	if err := Verify([]string{key}, hdr, payload, now.Add(-6*time.Minute), 5*time.Minute); !errors.Is(err, ErrReplayDetected) {
		t.Fatalf("expected ErrReplayDetected (future), got %v", err)
	}
	if err := Verify([]string{key}, hdr, []byte(`{"id":"2"}`), now, 5*time.Minute); !errors.Is(err, ErrSignatureMismatch) {
		t.Fatalf("expected ErrSignatureMismatch on tampered payload, got %v", err)
	}
	if err := Verify([]string{key}, "not-a-header", payload, now, 5*time.Minute); !errors.Is(err, ErrMalformedHeader) {
		t.Fatalf("expected ErrMalformedHeader, got %v", err)
	}
	if err := Verify([]string{key}, "t=abc,v1=deadbeef", payload, now, 5*time.Minute); !errors.Is(err, ErrMalformedHeader) {
		t.Fatalf("expected ErrMalformedHeader on bad timestamp, got %v", err)
	}
}

func BenchmarkSign(b *testing.B) {
	key, _ := GenerateSecret()
	now := time.Unix(1735000000, 0)
	payload := []byte(`{"event":"order.created","order_id":"ord_123456","total_cents":9900}`)
	b.ResetTimer()
	for range b.N {
		_ = Sign(key, now, payload)
	}
}

func BenchmarkVerify(b *testing.B) {
	key, _ := GenerateSecret()
	now := time.Unix(1735000000, 0)
	payload := []byte(`{"event":"order.created","order_id":"ord_123456","total_cents":9900}`)
	hdr := Sign(key, now, payload)
	keys := []string{key}
	b.ResetTimer()
	for range b.N {
		if err := Verify(keys, hdr, payload, now, 5*time.Minute); err != nil {
			b.Fatal(err)
		}
	}
}
