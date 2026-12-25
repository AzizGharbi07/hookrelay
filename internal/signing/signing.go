package signing

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	// HeaderWebhookID uniquely identifies the webhook event delivery.
	HeaderWebhookID = "X-HookRelay-Id"
	// HeaderTimestamp carries the Unix epoch seconds when the payload was signed.
	HeaderTimestamp = "X-HookRelay-Timestamp"
	// HeaderSignature carries the versioned HMAC-SHA256 signature ("t=<unix>,v1=<hex>").
	HeaderSignature = "X-HookRelay-Signature"

	secretPrefix = "whsec_"
	secretBytes  = 32
)

var (
	// ErrMalformedHeader indicates the signature header could not be parsed.
	ErrMalformedHeader = errors.New("malformed signature header")
	// ErrReplayDetected indicates the signature timestamp is outside the allowed tolerance window.
	ErrReplayDetected = errors.New("signature timestamp outside replay tolerance")
	// ErrSignatureMismatch indicates no candidate secret produced a matching HMAC-SHA256 signature.
	ErrSignatureMismatch = errors.New("signature verification failed")
)

// GenerateSecret creates a cryptographically random webhook signing secret.
func GenerateSecret() (string, error) {
	buf := make([]byte, secretBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate signing secret: %w", err)
	}
	return secretPrefix + hex.EncodeToString(buf), nil
}

// MaskSecret returns a non-reversible hint suitable for logs and API views.
func MaskSecret(secret string) string {
	if secret == "" {
		return ""
	}
	if len(secret) <= 10 {
		return "****"
	}
	prefix := secret[:6]
	if !strings.HasPrefix(secret, secretPrefix) {
		prefix = secret[:2]
	}
	return prefix + "****...****" + secret[len(secret)-4:]
}

// Sign computes the versioned HMAC-SHA256 signature header value for payload at ts.
func Sign(secret string, ts time.Time, payload []byte) string {
	unix := strconv.FormatInt(ts.Unix(), 10)
	sig := computeHMAC(secret, unix, payload)
	return "t=" + unix + ",v1=" + sig
}

// Verify validates sigHeader against payload using any of the provided candidate secrets
// (e.g. current and previous rotated secrets) within the replay tolerance window.
func Verify(secrets []string, sigHeader string, payload []byte, now time.Time, tolerance time.Duration) error {
	if len(secrets) == 0 {
		return ErrSignatureMismatch
	}
	if tolerance <= 0 {
		tolerance = 5 * time.Minute
	}

	tsStr, v1Sigs, err := parseHeader(sigHeader)
	if err != nil {
		return err
	}

	unix, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: invalid timestamp", ErrMalformedHeader)
	}

	signedAt := time.Unix(unix, 0)
	diff := now.Sub(signedAt)
	if diff < 0 {
		diff = -diff
	}
	if diff > tolerance {
		return ErrReplayDetected
	}

	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		expectedHex := computeHMAC(secret, tsStr, payload)
		expectedBytes, err := hex.DecodeString(expectedHex)
		if err != nil {
			continue
		}
		for _, candidate := range v1Sigs {
			candBytes, err := hex.DecodeString(candidate)
			if err != nil {
				continue
			}
			if hmac.Equal(expectedBytes, candBytes) {
				return nil
			}
		}
	}

	return ErrSignatureMismatch
}

func computeHMAC(secret, unixTS string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(unixTS))
	mac.Write([]byte("."))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

func parseHeader(header string) (string, []string, error) {
	if strings.TrimSpace(header) == "" {
		return "", nil, ErrMalformedHeader
	}
	var ts string
	var v1s []string
	for _, part := range strings.Split(header, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			return "", nil, ErrMalformedHeader
		}
		k, v := strings.TrimSpace(kv[0]), strings.TrimSpace(kv[1])
		switch k {
		case "t":
			if ts == "" && v != "" {
				ts = v
			}
		case "v1":
			if v != "" {
				v1s = append(v1s, v)
			}
		}
	}
	if ts == "" || len(v1s) == 0 {
		return "", nil, ErrMalformedHeader
	}
	return ts, v1s, nil
}
