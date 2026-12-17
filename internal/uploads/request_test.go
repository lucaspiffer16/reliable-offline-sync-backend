package uploads

import (
	"strings"
	"testing"
)

func TestParseAuthorizeRequest(t *testing.T) {
	body := `{"record_uid":"ord_1","files":[{"name":"photo.jpg","content_type":"image/jpeg","size_bytes":100,"checksum":"sha256:` + strings.Repeat("a", 64) + `"}]}`
	req, err := ParseAuthorizeRequest([]byte(body))
	if err != nil {
		t.Fatalf("ParseAuthorizeRequest: %v", err)
	}
	if req.RecordUID != "ord_1" || len(req.Files) != 1 || req.Files[0].Checksum == nil {
		t.Fatalf("req = %+v", req)
	}

	invalid := []string{
		`not-json`,
		`{"record_uid":"ord_1","files":[]}`,
		`{"record_uid":"","files":[{"name":"a.jpg","content_type":"image/jpeg","size_bytes":1}]}`,
		`{"record_uid":"ord_1","files":[{"name":"a.jpg","content_type":"image/jpeg"}]}`,
		`{"record_uid":"ord_1","files":[{"name":"a.jpg","content_type":"image/jpeg","size_bytes":1,"extra":1}]}`,
		`{"record_uid":"ord_1","files":[{"content_type":"image/jpeg","size_bytes":1}]}`,
	}
	for _, raw := range invalid {
		if _, err := ParseAuthorizeRequest([]byte(raw)); err != ErrInvalidRequest {
			t.Errorf("ParseAuthorizeRequest(%s) err = %v, want ErrInvalidRequest", raw, err)
		}
	}
}

func TestParseConfirmRequest(t *testing.T) {
	checksum := "sha256:" + strings.Repeat("b", 64)
	req, err := ParseConfirmRequest([]byte(`{"record_uid":"ord_1","file_key":"k","checksum":"` + checksum + `"}`))
	if err != nil {
		t.Fatalf("ParseConfirmRequest: %v", err)
	}
	if req.RecordUID != "ord_1" || req.FileKey != "k" || req.Checksum != checksum {
		t.Fatalf("req = %+v", req)
	}
	req, err = ParseConfirmRequest([]byte(`{"record_uid":"ord_1","file_key":"k"}`))
	if err != nil || req.Checksum != "" {
		t.Fatalf("confirm without checksum: req=%+v err=%v", req, err)
	}
	for _, raw := range []string{
		`{"record_uid":"ord_1"}`,
		`{"record_uid":"ord_1","file_key":"k","checksum":"sha256:short"}`,
		`{"record_uid":"ord_1","file_key":"k","checksum":"` + strings.Repeat("c", 64) + `"}`,
		`{"record_uid":"ord_1","file_key":"k","unknown":true}`,
	} {
		if _, err := ParseConfirmRequest([]byte(raw)); err != ErrInvalidRequest {
			t.Errorf("ParseConfirmRequest(%s) err = %v, want ErrInvalidRequest", raw, err)
		}
	}
}

func TestChecksumAndContentTypeValidation(t *testing.T) {
	if !ValidChecksum("sha256:" + strings.Repeat("0", 64)) {
		t.Error("expected valid checksum")
	}
	for _, bad := range []string{
		"",
		"sha256:abc",
		"sha256:" + strings.Repeat("A", 64),
		"md5:" + strings.Repeat("0", 64),
		"sha256:" + strings.Repeat("0", 63),
	} {
		if ValidChecksum(bad) {
			t.Errorf("ValidChecksum(%q) = true, want false", bad)
		}
	}
	if ct, ok := CanonicalContentType("IMAGE/JPEG; charset=binary"); !ok || ct != "image/jpeg" {
		t.Errorf("CanonicalContentType = %q,%v", ct, ok)
	}
	if _, ok := CanonicalContentType("image/gif"); ok {
		t.Error("image/gif should not be allowed")
	}
}

func TestSanitizeName(t *testing.T) {
	cases := map[string]string{
		"photo.jpg":        "photo.jpg",
		"../../etc/passwd": "passwd",
		"my photo (1).png": "my_photo__1_.png",
		"..":               "file",
		"":                 "file",
	}
	for input, want := range cases {
		if got := sanitizeName(input); got != want {
			t.Errorf("sanitizeName(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestNewULID(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		id, err := newULID()
		if err != nil {
			t.Fatalf("newULID: %v", err)
		}
		if len(id) != 26 {
			t.Fatalf("ULID length = %d, want 26", len(id))
		}
		if id[0] > '7' {
			t.Fatalf("ULID first char = %c, want <= 7", id[0])
		}
		for _, r := range id {
			if !strings.ContainsRune(ulidAlphabet, r) {
				t.Fatalf("ULID %q contains invalid rune %q", id, r)
			}
		}
		if seen[id] {
			t.Fatalf("duplicate ULID %q", id)
		}
		seen[id] = true
	}
}
