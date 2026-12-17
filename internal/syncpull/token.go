package syncpull

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"
)

const tokenVersion = 1

const (
	modePull     = "sync"
	modeSnapshot = "snapshot"
)

type position struct {
	Done      bool   `json:"done,omitempty"`
	TimeMicro int64  `json:"time_us,omitempty"`
	UID       string `json:"uid,omitempty"`
}

type tokenData struct {
	Version     int      `json:"v"`
	Mode        string   `json:"mode"`
	Tenant      string   `json:"tenant"`
	Subject     string   `json:"sub"`
	CursorMicro int64    `json:"cursor_us"`
	LowMicro    *int64   `json:"low_us,omitempty"`
	Limit       int      `json:"limit"`
	ExpiryMicro int64    `json:"exp_us"`
	Records     position `json:"records"`
	Tombstones  position `json:"tombstones,omitempty"`
}

// TokenCodec seals and opens opaque, signed, stateless page tokens.
type TokenCodec struct {
	key []byte
}

// NewTokenCodec creates a page token codec using the given secret.
func NewTokenCodec(secret []byte) *TokenCodec {
	return &TokenCodec{key: append([]byte(nil), secret...)}
}

func (c *TokenCodec) seal(data tokenData) (string, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	body := base64.RawURLEncoding.EncodeToString(raw)
	signature := c.sign(body)
	return body + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

func (c *TokenCodec) open(token string) (tokenData, error) {
	if strings.Count(token, ".") != 1 {
		return tokenData{}, ErrInvalidPageToken
	}
	body, encodedSignature, _ := strings.Cut(token, ".")
	if body == "" || encodedSignature == "" {
		return tokenData{}, ErrInvalidPageToken
	}
	signature, err := base64.RawURLEncoding.DecodeString(encodedSignature)
	if err != nil {
		return tokenData{}, ErrInvalidPageToken
	}
	if !hmac.Equal(signature, c.sign(body)) {
		return tokenData{}, ErrInvalidPageToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return tokenData{}, ErrInvalidPageToken
	}
	var data tokenData
	if err := json.Unmarshal(raw, &data); err != nil {
		return tokenData{}, ErrInvalidPageToken
	}
	if data.Version != tokenVersion {
		return tokenData{}, ErrInvalidPageToken
	}
	return data, nil
}

func (c *TokenCodec) sign(body string) []byte {
	mac := hmac.New(sha256.New, c.key)
	_, _ = mac.Write([]byte("page-token:v1."))
	_, _ = mac.Write([]byte(body))
	return mac.Sum(nil)
}

// validateToken checks token binding, expiry, retention window, and structural
// invariants against the validated caller and PostgreSQL server time.
func validateToken(data tokenData, mode, tenantID, subject string, dbNow time.Time, retention time.Duration) error {
	if data.Mode != mode || data.Tenant != tenantID || data.Subject != subject {
		return ErrInvalidPageToken
	}
	if data.Limit < 1 || data.Limit > MaxLimit {
		return ErrInvalidPageToken
	}
	if data.CursorMicro == 0 || data.ExpiryMicro == 0 {
		return ErrInvalidPageToken
	}
	if data.ExpiryMicro <= dbNow.UnixMicro() {
		return ErrInvalidPageToken
	}
	cursor := time.UnixMicro(data.CursorMicro).UTC()
	if cursor.Before(dbNow.Add(-retention)) {
		return ErrInvalidPageToken
	}
	if mode == modePull {
		if data.LowMicro == nil {
			return ErrInvalidPageToken
		}
		low := time.UnixMicro(*data.LowMicro).UTC()
		if low.After(cursor) {
			return ErrInvalidPageToken
		}
	}
	return nil
}

// validateSince implements the first-page cursor rules: reject future cursors
// beyond 5s skew, require cursors within tombstone retention, and return the
// effective lower bound widened by the fixed 60s overlap.
func validateSince(since, dbNow time.Time, retention time.Duration, retentionDays int) (time.Time, error) {
	if since.After(dbNow.Add(FutureCursorSkew)) {
		return time.Time{}, ErrInvalidRequest
	}
	if since.Before(dbNow.Add(-retention)) {
		return time.Time{}, &ResyncRequiredError{RetentionDays: retentionDays}
	}
	return since.Add(-OverlapWindow).UTC(), nil
}
