package uploads

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
)

var checksumPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ValidChecksum reports whether s matches sha256:<64 lowercase hex>.
func ValidChecksum(s string) bool {
	return checksumPattern.MatchString(s)
}

// CanonicalContentType returns the allowed image content type in canonical
// lowercase form.
func CanonicalContentType(raw string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if idx := strings.IndexByte(normalized, ';'); idx >= 0 {
		normalized = strings.TrimSpace(normalized[:idx])
	}
	switch normalized {
	case "image/jpeg", "image/png":
		return normalized, true
	default:
		return "", false
	}
}

// ParseAuthorizeRequest validates the structural shape of a POST
// /uploads/authorize body. File-level policy validation happens in the service
// so failures can map to 422 UPLOAD_VALIDATION_FAILED.
func ParseAuthorizeRequest(body []byte) (AuthorizeRequest, error) {
	var raw struct {
		RecordUID string `json:"record_uid"`
		Files     []struct {
			Name        string  `json:"name"`
			ContentType string  `json:"content_type"`
			SizeBytes   *int64  `json:"size_bytes"`
			Checksum    *string `json:"checksum"`
		} `json:"files"`
	}
	if err := decodeStrict(body, &raw); err != nil {
		return AuthorizeRequest{}, err
	}
	if strings.TrimSpace(raw.RecordUID) == "" || len(raw.Files) == 0 {
		return AuthorizeRequest{}, ErrInvalidRequest
	}
	files := make([]AuthorizeFile, 0, len(raw.Files))
	for _, file := range raw.Files {
		if strings.TrimSpace(file.Name) == "" || strings.TrimSpace(file.ContentType) == "" || file.SizeBytes == nil {
			return AuthorizeRequest{}, ErrInvalidRequest
		}
		var checksum *string
		if file.Checksum != nil {
			value := *file.Checksum
			checksum = &value
		}
		files = append(files, AuthorizeFile{
			Name:        file.Name,
			ContentType: file.ContentType,
			SizeBytes:   *file.SizeBytes,
			Checksum:    checksum,
		})
	}
	return AuthorizeRequest{RecordUID: raw.RecordUID, Files: files}, nil
}

// ParseConfirmRequest validates the shape of a POST /uploads/confirm body.
func ParseConfirmRequest(body []byte) (ConfirmRequest, error) {
	var raw struct {
		RecordUID string  `json:"record_uid"`
		FileKey   string  `json:"file_key"`
		Checksum  *string `json:"checksum"`
	}
	if err := decodeStrict(body, &raw); err != nil {
		return ConfirmRequest{}, err
	}
	if strings.TrimSpace(raw.RecordUID) == "" || strings.TrimSpace(raw.FileKey) == "" {
		return ConfirmRequest{}, ErrInvalidRequest
	}
	checksum := ""
	if raw.Checksum != nil {
		if !ValidChecksum(*raw.Checksum) {
			return ConfirmRequest{}, ErrInvalidRequest
		}
		checksum = *raw.Checksum
	}
	return ConfirmRequest{RecordUID: raw.RecordUID, FileKey: raw.FileKey, Checksum: checksum}, nil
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
