// Package auth implements the minimal HMAC-SHA256 dev token used by the
// executable slice. Tokens are minted by test/fixture helpers only; the API
// exposes no issuance or refresh endpoint.
package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// ErrUnauthenticated is returned for missing, malformed, badly signed, or
// expired tokens.
var ErrUnauthenticated = errors.New("unauthenticated")

// Claims are the JWT-like dev token claims defined by the executable slice.
type Claims struct {
	Subject string `json:"sub"`
	Tenant  string `json:"tenant"`
	Expiry  int64  `json:"exp"`
}

// Sign mints a compact HS256 token carrying the given claims. It exists for
// test and fixture helpers; there is no HTTP token issuance endpoint.
func Sign(secret []byte, claims Claims) (string, error) {
	if len(secret) == 0 {
		return "", errors.New("auth: empty hmac secret")
	}
	if claims.Subject == "" || claims.Tenant == "" {
		return "", errors.New("auth: sub and tenant claims are required")
	}
	if claims.Expiry <= 0 {
		return "", errors.New("auth: exp claim is required")
	}
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signingInput := header + "." + base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(signingInput))
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return signingInput + "." + signature, nil
}

// Verifier validates HMAC-SHA256 dev tokens against the shared secret.
type Verifier struct {
	secret []byte
}

// NewVerifier creates a token verifier for the given HMAC secret.
func NewVerifier(secret []byte) *Verifier {
	return &Verifier{secret: append([]byte(nil), secret...)}
}

// Verify validates a compact token and returns its claims. Every failure is
// reported as ErrUnauthenticated so callers fail closed without detail leaks.
func (v *Verifier) Verify(token string) (Claims, error) {
	if v == nil || len(v.secret) == 0 {
		return Claims{}, ErrUnauthenticated
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Claims{}, ErrUnauthenticated
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Claims{}, ErrUnauthenticated
	}
	mac := hmac.New(sha256.New, v.secret)
	_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return Claims{}, ErrUnauthenticated
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Claims{}, ErrUnauthenticated
	}
	var header struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return Claims{}, ErrUnauthenticated
	}
	if header.Alg != "HS256" || (header.Typ != "" && header.Typ != "JWT") {
		return Claims{}, ErrUnauthenticated
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrUnauthenticated
	}
	var claims Claims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return Claims{}, ErrUnauthenticated
	}
	if claims.Subject == "" || claims.Tenant == "" || claims.Expiry <= 0 {
		return Claims{}, ErrUnauthenticated
	}
	if time.Now().Unix() >= claims.Expiry {
		return Claims{}, ErrUnauthenticated
	}
	return claims, nil
}

type contextKey struct{}

// WithClaims stores validated claims on the request context.
func WithClaims(ctx context.Context, claims Claims) context.Context {
	return context.WithValue(ctx, contextKey{}, claims)
}

// ClaimsFromContext returns validated claims previously stored by the auth
// middleware.
func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	claims, ok := ctx.Value(contextKey{}).(Claims)
	return claims, ok
}
