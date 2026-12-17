package syncpull

import (
	"encoding/base64"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestParsePullQuery(t *testing.T) {
	since := "2026-04-15T10:00:00Z"
	sinceTime := time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		query     string
		wantErr   error
		wantLimit int
		wantToken string
		wantSince time.Time
	}{
		{name: "defaults", query: "since=" + since, wantLimit: DefaultLimit, wantSince: sinceTime},
		{name: "custom limit", query: "since=" + since + "&limit=500", wantLimit: 500, wantSince: sinceTime},
		{name: "minimum limit", query: "since=" + since + "&limit=1", wantLimit: 1, wantSince: sinceTime},
		{name: "missing since", query: "", wantErr: ErrInvalidRequest},
		{name: "empty since", query: "since=", wantErr: ErrInvalidRequest},
		{name: "unparseable since", query: "since=not-a-timestamp", wantErr: ErrInvalidRequest},
		{name: "limit zero", query: "since=" + since + "&limit=0", wantErr: ErrInvalidRequest},
		{name: "limit too high", query: "since=" + since + "&limit=501", wantErr: ErrInvalidRequest},
		{name: "limit not integer", query: "since=" + since + "&limit=abc", wantErr: ErrInvalidRequest},
		{name: "limit empty", query: "since=" + since + "&limit=", wantErr: ErrInvalidRequest},
		{name: "page token alone", query: "page_token=opaque", wantToken: "opaque"},
		{name: "empty page token", query: "page_token=", wantErr: ErrInvalidPageToken},
		{name: "page token with since", query: "page_token=opaque&since=" + since, wantErr: ErrInvalidPageToken},
		{name: "page token with limit", query: "page_token=opaque&limit=10", wantErr: ErrInvalidPageToken},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatalf("ParseQuery: %v", err)
			}
			got, err := ParsePullQuery(values)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("ParsePullQuery() error = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParsePullQuery() error = %v", err)
			}
			if got.PageToken != tt.wantToken {
				t.Errorf("PageToken = %q, want %q", got.PageToken, tt.wantToken)
			}
			if got.Limit != tt.wantLimit {
				t.Errorf("Limit = %d, want %d", got.Limit, tt.wantLimit)
			}
			if tt.wantToken == "" && !got.Since.Equal(tt.wantSince) {
				t.Errorf("Since = %v, want %v", got.Since, tt.wantSince)
			}
		})
	}
}

func TestParseSnapshotQuery(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		wantErr   error
		wantLimit int
		wantToken string
	}{
		{name: "defaults", query: "", wantLimit: DefaultLimit},
		{name: "custom limit", query: "limit=500", wantLimit: 500},
		{name: "limit zero", query: "limit=0", wantErr: ErrInvalidRequest},
		{name: "limit too high", query: "limit=501", wantErr: ErrInvalidRequest},
		{name: "since rejected", query: "since=2026-04-15T10:00:00Z", wantErr: ErrInvalidRequest},
		{name: "page token alone", query: "page_token=opaque", wantToken: "opaque"},
		{name: "empty page token", query: "page_token=", wantErr: ErrInvalidPageToken},
		{name: "page token with limit", query: "page_token=opaque&limit=10", wantErr: ErrInvalidPageToken},
		{name: "page token with since", query: "page_token=opaque&since=2026-04-15T10:00:00Z", wantErr: ErrInvalidPageToken},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatalf("ParseQuery: %v", err)
			}
			got, err := ParseSnapshotQuery(values)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("ParseSnapshotQuery() error = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseSnapshotQuery() error = %v", err)
			}
			if got.PageToken != tt.wantToken {
				t.Errorf("PageToken = %q, want %q", got.PageToken, tt.wantToken)
			}
			if got.Limit != tt.wantLimit {
				t.Errorf("Limit = %d, want %d", got.Limit, tt.wantLimit)
			}
		})
	}
}

func TestValidateSince(t *testing.T) {
	now := time.Date(2026, 4, 15, 10, 5, 0, 123456000, time.UTC)
	since := time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC)

	t.Run("normal window subtracts overlap", func(t *testing.T) {
		low, err := validateSince(since, now, DefaultRetention, DefaultRetentionDays)
		if err != nil {
			t.Fatalf("validateSince: %v", err)
		}
		want := since.Add(-60 * time.Second)
		if !low.Equal(want) {
			t.Errorf("low = %v, want %v", low, want)
		}
	})

	t.Run("future within skew allowed", func(t *testing.T) {
		future := now.Add(FutureCursorSkew)
		if _, err := validateSince(future, now, DefaultRetention, DefaultRetentionDays); err != nil {
			t.Fatalf("validateSince future within skew: %v", err)
		}
	})

	t.Run("future beyond skew invalid", func(t *testing.T) {
		future := now.Add(FutureCursorSkew + time.Microsecond)
		if _, err := validateSince(future, now, DefaultRetention, DefaultRetentionDays); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("validateSince future error = %v, want ErrInvalidRequest", err)
		}
	})

	t.Run("expired cursor requires resync", func(t *testing.T) {
		old := now.Add(-DefaultRetention - time.Microsecond)
		_, err := validateSince(old, now, DefaultRetention, DefaultRetentionDays)
		var resync *ResyncRequiredError
		if !errors.As(err, &resync) || resync.RetentionDays != DefaultRetentionDays {
			t.Fatalf("validateSince old error = %v, want ResyncRequiredError(%d)", err, DefaultRetentionDays)
		}
	})

	t.Run("exact retention boundary allowed", func(t *testing.T) {
		boundary := now.Add(-DefaultRetention)
		if _, err := validateSince(boundary, now, DefaultRetention, DefaultRetentionDays); err != nil {
			t.Fatalf("validateSince boundary: %v", err)
		}
	})
}

func TestTokenCodecRoundTripAndTamper(t *testing.T) {
	codec := NewTokenCodec([]byte("page-secret"))
	low := time.Date(2026, 4, 15, 9, 59, 0, 0, time.UTC).UnixMicro()
	data := tokenData{
		Version:     tokenVersion,
		Mode:        modePull,
		Tenant:      "alpha",
		Subject:     "user_1",
		CursorMicro: time.Date(2026, 4, 15, 10, 5, 0, 0, time.UTC).UnixMicro(),
		LowMicro:    &low,
		Limit:       100,
		ExpiryMicro: time.Date(2026, 4, 15, 10, 20, 0, 0, time.UTC).UnixMicro(),
		Records:     position{TimeMicro: low, UID: "ord_1"},
		Tombstones:  position{TimeMicro: low, UID: "ord_old"},
	}
	token, err := codec.seal(data)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	got, err := codec.open(token)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if got.Tenant != data.Tenant || got.Subject != data.Subject || got.Limit != data.Limit ||
		got.Records != data.Records || got.Tombstones != data.Tombstones ||
		got.LowMicro == nil || *got.LowMicro != low {
		t.Errorf("open = %+v, want %+v", got, data)
	}

	t.Run("wrong secret", func(t *testing.T) {
		if _, err := NewTokenCodec([]byte("other-secret")).open(token); !errors.Is(err, ErrInvalidPageToken) {
			t.Fatalf("open wrong secret error = %v, want ErrInvalidPageToken", err)
		}
	})

	t.Run("tampered body", func(t *testing.T) {
		body, sig, _ := strings.Cut(token, ".")
		flipped := "A" + body[1:]
		if flipped == body {
			flipped = "B" + body[1:]
		}
		if _, err := codec.open(flipped + "." + sig); !errors.Is(err, ErrInvalidPageToken) {
			t.Fatalf("open tampered body error = %v, want ErrInvalidPageToken", err)
		}
	})

	t.Run("tampered signature", func(t *testing.T) {
		body, sig, _ := strings.Cut(token, ".")
		rawSig, err := base64.RawURLEncoding.DecodeString(sig)
		if err != nil {
			t.Fatalf("decode signature: %v", err)
		}
		rawSig[0] ^= 0xff
		tampered := body + "." + base64.RawURLEncoding.EncodeToString(rawSig)
		if _, err := codec.open(tampered); !errors.Is(err, ErrInvalidPageToken) {
			t.Fatalf("open tampered signature error = %v, want ErrInvalidPageToken", err)
		}
	})

	for _, bad := range []string{"", "no-dot", "a.b.c", ".sig", "body."} {
		t.Run("malformed "+bad, func(t *testing.T) {
			if _, err := codec.open(bad); !errors.Is(err, ErrInvalidPageToken) {
				t.Fatalf("open(%q) error = %v, want ErrInvalidPageToken", bad, err)
			}
		})
	}

	t.Run("unsupported version", func(t *testing.T) {
		badVersion := data
		badVersion.Version = 2
		badToken, err := codec.seal(badVersion)
		if err != nil {
			t.Fatalf("seal: %v", err)
		}
		if _, err := codec.open(badToken); !errors.Is(err, ErrInvalidPageToken) {
			t.Fatalf("open unsupported version error = %v, want ErrInvalidPageToken", err)
		}
	})
}

func TestValidateToken(t *testing.T) {
	now := time.Date(2026, 4, 15, 10, 5, 0, 123456000, time.UTC)
	cursor := now.Add(-time.Hour)
	low := cursor.Add(-OverlapWindow).UnixMicro()
	validPull := func() tokenData {
		return tokenData{
			Version:     tokenVersion,
			Mode:        modePull,
			Tenant:      "alpha",
			Subject:     "user_1",
			CursorMicro: cursor.UnixMicro(),
			LowMicro:    &low,
			Limit:       100,
			ExpiryMicro: now.Add(PageTokenTTL).UnixMicro(),
			Records:     position{Done: true},
			Tombstones:  position{Done: true},
		}
	}
	validSnapshot := func() tokenData {
		return tokenData{
			Version:     tokenVersion,
			Mode:        modeSnapshot,
			Tenant:      "alpha",
			Subject:     "user_1",
			CursorMicro: cursor.UnixMicro(),
			Limit:       100,
			ExpiryMicro: now.Add(PageTokenTTL).UnixMicro(),
			Records:     position{Done: true},
		}
	}

	if err := validateToken(validPull(), modePull, "alpha", "user_1", now, DefaultRetention); err != nil {
		t.Fatalf("valid pull token rejected: %v", err)
	}
	if err := validateToken(validSnapshot(), modeSnapshot, "alpha", "user_1", now, DefaultRetention); err != nil {
		t.Fatalf("valid snapshot token rejected: %v", err)
	}

	tests := []struct {
		name string
		mode string
		data func() tokenData
	}{
		{name: "wrong mode", mode: modeSnapshot, data: validPull},
		{name: "cross tenant", mode: modePull, data: func() tokenData {
			d := validPull()
			d.Tenant = "beta"
			return d
		}},
		{name: "cross caller", mode: modePull, data: func() tokenData {
			d := validPull()
			d.Subject = "user_2"
			return d
		}},
		{name: "invalid limit zero", mode: modePull, data: func() tokenData {
			d := validPull()
			d.Limit = 0
			return d
		}},
		{name: "invalid limit high", mode: modePull, data: func() tokenData {
			d := validPull()
			d.Limit = MaxLimit + 1
			return d
		}},
		{name: "zero cursor", mode: modePull, data: func() tokenData {
			d := validPull()
			d.CursorMicro = 0
			return d
		}},
		{name: "zero expiry", mode: modePull, data: func() tokenData {
			d := validPull()
			d.ExpiryMicro = 0
			return d
		}},
		{name: "expired", mode: modePull, data: func() tokenData {
			d := validPull()
			d.ExpiryMicro = now.UnixMicro()
			return d
		}},
		{name: "cursor outside retention", mode: modePull, data: func() tokenData {
			d := validPull()
			old := now.Add(-DefaultRetention - time.Microsecond)
			d.CursorMicro = old.UnixMicro()
			oldLow := old.Add(-OverlapWindow).UnixMicro()
			d.LowMicro = &oldLow
			return d
		}},
		{name: "pull missing low", mode: modePull, data: func() tokenData {
			d := validPull()
			d.LowMicro = nil
			return d
		}},
		{name: "pull low after cursor", mode: modePull, data: func() tokenData {
			d := validPull()
			badLow := cursor.Add(time.Second).UnixMicro()
			d.LowMicro = &badLow
			return d
		}},
		{name: "snapshot expired", mode: modeSnapshot, data: func() tokenData {
			d := validSnapshot()
			d.ExpiryMicro = now.Add(-time.Second).UnixMicro()
			return d
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := tt.data()
			err := validateToken(data, tt.mode, "alpha", "user_1", now, DefaultRetention)
			if !errors.Is(err, ErrInvalidPageToken) {
				t.Fatalf("validateToken() error = %v, want ErrInvalidPageToken", err)
			}
		})
	}
}

func TestTimestampFormatting(t *testing.T) {
	ts := time.Date(2026, 4, 15, 10, 5, 0, 123456000, time.UTC)
	if got := FormatTimestamp(ts); got != "2026-04-15T10:05:00.123456Z" {
		t.Errorf("FormatTimestamp = %q", got)
	}
	parsed, err := ParseTimestamp("2026-04-15T12:05:00.123456+02:00")
	if err != nil {
		t.Fatalf("ParseTimestamp: %v", err)
	}
	if !parsed.Equal(ts) || parsed.Location() != time.UTC {
		t.Errorf("ParseTimestamp = %v (%v), want %v UTC", parsed, parsed.Location(), ts)
	}
}
