package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
)

var testSecret = []byte("unit-test-secret")

func TestSignAndVerify(t *testing.T) {
	expiry := time.Now().Add(time.Hour).Unix()
	token, err := Sign(testSecret, Claims{Subject: "user_1", Tenant: "alpha", Expiry: expiry})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	claims, err := NewVerifier(testSecret).Verify(token)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if claims.Subject != "user_1" || claims.Tenant != "alpha" || claims.Expiry != expiry {
		t.Errorf("claims = %+v", claims)
	}
}

func TestSignValidatesClaims(t *testing.T) {
	tests := []struct {
		name   string
		secret []byte
		claims Claims
	}{
		{name: "empty secret", secret: nil, claims: Claims{Subject: "u", Tenant: "t", Expiry: 1}},
		{name: "missing subject", secret: testSecret, claims: Claims{Tenant: "t", Expiry: 1}},
		{name: "missing tenant", secret: testSecret, claims: Claims{Subject: "u", Expiry: 1}},
		{name: "missing expiry", secret: testSecret, claims: Claims{Subject: "u", Tenant: "t"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Sign(tt.secret, tt.claims); err == nil {
				t.Fatal("Sign() error = nil, want error")
			}
		})
	}
}

func signRaw(headerJSON, payloadJSON string, secret []byte) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(headerJSON))
	payload := base64.RawURLEncoding.EncodeToString([]byte(payloadJSON))
	input := header + "." + payload
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestVerifyRejectsInvalidTokens(t *testing.T) {
	validToken, err := Sign(testSecret, Claims{Subject: "user_1", Tenant: "alpha", Expiry: time.Now().Add(time.Hour).Unix()})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	parts := strings.Split(validToken, ".")
	tamperedPayload := parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"user_2","tenant":"alpha","exp":9999999999}`)) + "." + parts[2]

	tests := []struct {
		name  string
		token string
	}{
		{name: "empty", token: ""},
		{name: "malformed", token: "not-a-token"},
		{name: "two parts", token: parts[0] + "." + parts[1]},
		{name: "tampered payload", token: tamperedPayload},
		{name: "wrong secret", token: mustSign(t, []byte("other-secret"), Claims{Subject: "u", Tenant: "t", Expiry: time.Now().Add(time.Hour).Unix()})},
		{name: "expired", token: mustSign(t, testSecret, Claims{Subject: "u", Tenant: "t", Expiry: time.Now().Add(-time.Minute).Unix()})},
		{name: "alg none", token: signRaw(`{"alg":"none","typ":"JWT"}`, `{"sub":"u","tenant":"t","exp":9999999999}`, testSecret)},
		{name: "alg RS256", token: signRaw(`{"alg":"RS256","typ":"JWT"}`, `{"sub":"u","tenant":"t","exp":9999999999}`, testSecret)},
		{name: "missing subject", token: signRaw(`{"alg":"HS256","typ":"JWT"}`, `{"tenant":"t","exp":9999999999}`, testSecret)},
		{name: "missing tenant", token: signRaw(`{"alg":"HS256","typ":"JWT"}`, `{"sub":"u","exp":9999999999}`, testSecret)},
		{name: "missing expiry", token: signRaw(`{"alg":"HS256","typ":"JWT"}`, `{"sub":"u","tenant":"t"}`, testSecret)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewVerifier(testSecret).Verify(tt.token); !errors.Is(err, ErrUnauthenticated) {
				t.Fatalf("Verify() error = %v, want ErrUnauthenticated", err)
			}
		})
	}
}

func mustSign(t *testing.T, secret []byte, claims Claims) string {
	t.Helper()
	token, err := Sign(secret, claims)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return token
}

func TestClaimsContextRoundTrip(t *testing.T) {
	claims := Claims{Subject: "user_1", Tenant: "alpha", Expiry: 123}
	ctx := WithClaims(context.Background(), claims)
	got, ok := ClaimsFromContext(ctx)
	if !ok || got != claims {
		t.Fatalf("ClaimsFromContext = %+v, %v", got, ok)
	}
	if _, ok := ClaimsFromContext(context.Background()); ok {
		t.Fatal("ClaimsFromContext on empty context = ok, want false")
	}
}
