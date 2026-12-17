package syncpush

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
)

// ParseRegisterRequest validates a POST /sync/batches/register body and header
// and returns the typed request plus its canonical payload fingerprint.
func ParseRegisterRequest(body []byte, idempotencyKey string) (RegisterRequest, string, error) {
	var raw struct {
		RequestID string   `json:"request_id"`
		DeviceID  string   `json:"device_id"`
		UIDs      []string `json:"uids"`
	}
	if err := decodeStrict(body, &raw); err != nil {
		return RegisterRequest{}, "", err
	}
	if raw.RequestID == "" || idempotencyKey == "" || idempotencyKey != raw.RequestID {
		return RegisterRequest{}, "", ErrInvalidRequest
	}
	if len(raw.UIDs) < 1 || len(raw.UIDs) > MaxBatchUIDs {
		return RegisterRequest{}, "", ErrInvalidRequest
	}
	seen := make(map[string]struct{}, len(raw.UIDs))
	for _, uid := range raw.UIDs {
		if uid == "" {
			return RegisterRequest{}, "", ErrInvalidRequest
		}
		if _, dup := seen[uid]; dup {
			return RegisterRequest{}, "", ErrInvalidRequest
		}
		seen[uid] = struct{}{}
	}
	req := RegisterRequest{
		RequestID: raw.RequestID,
		DeviceID:  raw.DeviceID,
		UIDs:      append([]string(nil), raw.UIDs...),
	}
	fingerprint, err := FingerprintRegister(req)
	if err != nil {
		return RegisterRequest{}, "", ErrInvalidRequest
	}
	return req, fingerprint, nil
}

// ParseCommitRequest validates a POST /sync/batches/commit body and header and
// returns the typed request plus its canonical payload fingerprint.
func ParseCommitRequest(body []byte, idempotencyKey string) (CommitRequest, string, error) {
	var raw struct {
		RequestID string `json:"request_id"`
		Records   []struct {
			UID     string          `json:"uid"`
			Version *int64          `json:"version"`
			Status  *string         `json:"status"`
			Payload json.RawMessage `json:"payload"`
		} `json:"records"`
	}
	if err := decodeStrict(body, &raw); err != nil {
		return CommitRequest{}, "", err
	}
	if raw.RequestID == "" || idempotencyKey == "" || idempotencyKey != raw.RequestID {
		return CommitRequest{}, "", ErrInvalidRequest
	}
	if len(raw.Records) < 1 || len(raw.Records) > MaxBatchRecords {
		return CommitRequest{}, "", ErrInvalidRequest
	}
	seen := make(map[string]struct{}, len(raw.Records))
	records := make([]CommitRecord, 0, len(raw.Records))
	for _, r := range raw.Records {
		if r.UID == "" || r.Version == nil || *r.Version < 0 {
			return CommitRequest{}, "", ErrInvalidRequest
		}
		status := ""
		if r.Status != nil {
			if *r.Status == "" {
				return CommitRequest{}, "", ErrInvalidRequest
			}
			status = *r.Status
		}
		trimmed := bytes.TrimSpace(r.Payload)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return CommitRequest{}, "", ErrInvalidRequest
		}
		if _, err := decodeJSONValue(trimmed); err != nil {
			return CommitRequest{}, "", ErrInvalidRequest
		}
		if _, dup := seen[r.UID]; dup {
			return CommitRequest{}, "", ErrInvalidRequest
		}
		seen[r.UID] = struct{}{}
		records = append(records, CommitRecord{
			UID:     r.UID,
			Version: *r.Version,
			Status:  status,
			Payload: append([]byte(nil), trimmed...),
		})
	}
	req := CommitRequest{RequestID: raw.RequestID, Records: records}
	fingerprint, err := FingerprintCommit(req)
	if err != nil {
		return CommitRequest{}, "", ErrInvalidRequest
	}
	return req, fingerprint, nil
}

// FingerprintRegister hashes canonical JSON of the register operation payload.
func FingerprintRegister(req RegisterRequest) (string, error) {
	uids := make([]any, len(req.UIDs))
	for i, uid := range req.UIDs {
		uids[i] = uid
	}
	return hashCanonical(map[string]any{
		"operation":  "register",
		"request_id": req.RequestID,
		"device_id":  req.DeviceID,
		"uids":       uids,
	})
}

// FingerprintCommit hashes canonical JSON of the commit operation payload.
func FingerprintCommit(req CommitRequest) (string, error) {
	records := make([]any, 0, len(req.Records))
	for _, record := range req.Records {
		payload, err := decodeJSONValue(record.Payload)
		if err != nil {
			return "", err
		}
		entry := map[string]any{
			"uid":     record.UID,
			"version": json.Number(strconv.FormatInt(record.Version, 10)),
			"payload": payload,
		}
		if record.Status != "" {
			entry["status"] = record.Status
		}
		records = append(records, entry)
	}
	return hashCanonical(map[string]any{
		"operation":  "commit",
		"request_id": req.RequestID,
		"records":    records,
	})
}

func hashCanonical(v any) (string, error) {
	raw, err := canonicalJSON(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func decodeStrict(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return ErrInvalidRequest
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return ErrInvalidRequest
	}
	return nil
}

func decodeJSONValue(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing json value")
	}
	return value, nil
}

func canonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeCanonical(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonical(buf *bytes.Buffer, v any) error {
	switch value := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if value {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		buf.Write(encoded)
	case json.Number:
		buf.WriteString(value.String())
	case []any:
		buf.WriteByte('[')
		for i, item := range value {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonical(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(value))
		for key := range value {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			encodedKey, err := json.Marshal(key)
			if err != nil {
				return err
			}
			buf.Write(encodedKey)
			buf.WriteByte(':')
			if err := writeCanonical(buf, value[key]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("unsupported canonical json type %T", v)
	}
	return nil
}
