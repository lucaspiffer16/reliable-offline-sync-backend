package syncpush

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestParseRegisterRequestFingerprint(t *testing.T) {
	bodyA := []byte(`{"request_id":"req_1","device_id":"dev_1","uids":["ord_a","ord_b"]}`)
	bodyB := []byte(`{ "uids": ["ord_a", "ord_b"], "device_id": "dev_1", "request_id": "req_1" }`)
	reqA, fpA, err := ParseRegisterRequest(bodyA, "req_1")
	if err != nil {
		t.Fatalf("parse A: %v", err)
	}
	_, fpB, err := ParseRegisterRequest(bodyB, "req_1")
	if err != nil {
		t.Fatalf("parse B: %v", err)
	}
	if fpA != fpB {
		t.Errorf("fingerprints differ for semantically identical bodies: %s vs %s", fpA, fpB)
	}
	if len(fpA) != 64 {
		t.Errorf("fingerprint length = %d, want 64 hex chars", len(fpA))
	}
	if fpA == "" || strings.Contains(fpA, "sha256:") {
		t.Errorf("fingerprint = %q, want raw sha256 hex", fpA)
	}

	reordered := []byte(`{"request_id":"req_1","device_id":"dev_1","uids":["ord_b","ord_a"]}`)
	_, fpReordered, err := ParseRegisterRequest(reordered, "req_1")
	if err != nil {
		t.Fatalf("parse reordered: %v", err)
	}
	if fpReordered == fpA {
		t.Error("fingerprint did not change when uid order changed")
	}
	otherDevice, err := FingerprintRegister(RegisterRequest{
		RequestID: "req_1", DeviceID: "dev_2", UIDs: reqA.UIDs,
	})
	if err != nil {
		t.Fatalf("FingerprintRegister: %v", err)
	}
	if otherDevice == fpA {
		t.Error("fingerprint did not change when device_id changed")
	}
}

func TestParseCommitRequestFingerprintCanonicalPayload(t *testing.T) {
	bodyA := []byte(`{"request_id":"req_1","records":[{"uid":"ord_a","version":0,"payload":{"b":2,"a":1}}]}`)
	bodyB := []byte(`{"request_id":"req_1","records":[{"payload":{"a":1,"b":2},"version":0,"uid":"ord_a"}]}`)
	_, fpA, err := ParseCommitRequest(bodyA, "req_1")
	if err != nil {
		t.Fatalf("parse A: %v", err)
	}
	_, fpB, err := ParseCommitRequest(bodyB, "req_1")
	if err != nil {
		t.Fatalf("parse B: %v", err)
	}
	if fpA != fpB {
		t.Errorf("canonical payload fingerprints differ: %s vs %s", fpA, fpB)
	}

	changed := []byte(`{"request_id":"req_1","records":[{"uid":"ord_a","version":0,"payload":{"a":1,"b":3}}]}`)
	_, fpChanged, err := ParseCommitRequest(changed, "req_1")
	if err != nil {
		t.Fatalf("parse changed: %v", err)
	}
	if fpChanged == fpA {
		t.Error("fingerprint did not change when payload changed")
	}

	withStatus := []byte(`{"request_id":"req_1","records":[{"uid":"ord_a","version":0,"status":"confirmed","payload":{"a":1,"b":2}}]}`)
	_, fpStatus, err := ParseCommitRequest(withStatus, "req_1")
	if err != nil {
		t.Fatalf("parse with status: %v", err)
	}
	if fpStatus == fpA {
		t.Error("fingerprint did not change when explicit status added")
	}
}

func TestFingerprintScopedPerOperation(t *testing.T) {
	registerReq := RegisterRequest{RequestID: "shared", DeviceID: "d", UIDs: []string{"ord_a"}}
	commitReq := CommitRequest{RequestID: "shared", Records: []CommitRecord{{
		UID: "ord_a", Version: 0, Payload: []byte(`{"a":1}`),
	}}}
	registerFP, err := FingerprintRegister(registerReq)
	if err != nil {
		t.Fatalf("FingerprintRegister: %v", err)
	}
	commitFP, err := FingerprintCommit(commitReq)
	if err != nil {
		t.Fatalf("FingerprintCommit: %v", err)
	}
	if registerFP == commitFP {
		t.Error("register and commit fingerprints for same request_id must differ")
	}
}

func TestParseRegisterRequestValidation(t *testing.T) {
	manyUIDs := make([]string, MaxBatchUIDs+1)
	for i := range manyUIDs {
		manyUIDs[i] = fmt.Sprintf("u%d", i)
	}
	manyJSON := `{"request_id":"r","device_id":"d","uids":["` + strings.Join(manyUIDs, `","`) + `"]}`

	tests := []struct {
		name string
		body string
		key  string
	}{
		{name: "malformed json", body: `{`, key: "r"},
		{name: "empty body", body: ``, key: "r"},
		{name: "trailing json", body: `{"request_id":"r","uids":["a"]}{}`, key: "r"},
		{name: "unknown field", body: `{"request_id":"r","uids":["a"],"extra":true}`, key: "r"},
		{name: "missing request_id", body: `{"uids":["a"]}`, key: "r"},
		{name: "missing idempotency key", body: `{"request_id":"r","uids":["a"]}`, key: ""},
		{name: "key mismatch", body: `{"request_id":"r","uids":["a"]}`, key: "other"},
		{name: "empty uids", body: `{"request_id":"r","uids":[]}`, key: "r"},
		{name: "missing uids", body: `{"request_id":"r","device_id":"d"}`, key: "r"},
		{name: "empty uid", body: `{"request_id":"r","uids":["a",""]}`, key: "r"},
		{name: "duplicate uid", body: `{"request_id":"r","uids":["a","a"]}`, key: "r"},
		{name: "too many uids", body: manyJSON, key: "r"},
		{name: "wrong uid type", body: `{"request_id":"r","uids":["a",1]}`, key: "r"},
		{name: "wrong device type", body: `{"request_id":"r","device_id":1,"uids":["a"]}`, key: "r"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := ParseRegisterRequest([]byte(tt.body), tt.key)
			if !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("err = %v, want ErrInvalidRequest", err)
			}
		})
	}
}

func TestParseCommitRequestValidation(t *testing.T) {
	manyRecords := make([]string, MaxBatchRecords+1)
	for i := range manyRecords {
		manyRecords[i] = fmt.Sprintf(`{"uid":"u%d","version":0,"payload":{}}`, i)
	}
	manyJSON := `{"request_id":"r","records":[` + strings.Join(manyRecords, ",") + `]}`

	tests := []struct {
		name string
		body string
		key  string
	}{
		{name: "malformed json", body: `{`, key: "r"},
		{name: "unknown field", body: `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{},"extra":1}]}`, key: "r"},
		{name: "top-level unknown field", body: `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{}}],"extra":1}`, key: "r"},
		{name: "missing request_id", body: `{"records":[{"uid":"a","version":0,"payload":{}}]}`, key: "r"},
		{name: "key mismatch", body: `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{}}]}`, key: "other"},
		{name: "empty records", body: `{"request_id":"r","records":[]}`, key: "r"},
		{name: "missing version", body: `{"request_id":"r","records":[{"uid":"a","payload":{}}]}`, key: "r"},
		{name: "negative version", body: `{"request_id":"r","records":[{"uid":"a","version":-1,"payload":{}}]}`, key: "r"},
		{name: "fractional version", body: `{"request_id":"r","records":[{"uid":"a","version":1.5,"payload":{}}]}`, key: "r"},
		{name: "empty uid", body: `{"request_id":"r","records":[{"uid":"","version":0,"payload":{}}]}`, key: "r"},
		{name: "missing payload", body: `{"request_id":"r","records":[{"uid":"a","version":0}]}`, key: "r"},
		{name: "null payload", body: `{"request_id":"r","records":[{"uid":"a","version":0,"payload":null}]}`, key: "r"},
		{name: "empty status", body: `{"request_id":"r","records":[{"uid":"a","version":0,"status":"","payload":{}}]}`, key: "r"},
		{name: "duplicate uid", body: `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{}},{"uid":"a","version":0,"payload":{}}]}`, key: "r"},
		{name: "too many records", body: manyJSON, key: "r"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := ParseCommitRequest([]byte(tt.body), tt.key)
			if !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("err = %v, want ErrInvalidRequest", err)
			}
		})
	}
}

func TestParseCommitRequestAcceptsOptionalStatusAndZeroVersion(t *testing.T) {
	body := []byte(`{"request_id":"r","records":[{"uid":"a","version":0,"status":"approved","payload":{"total":149.90}}]}`)
	req, _, err := ParseCommitRequest(body, "r")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(req.Records) != 1 || req.Records[0].Status != "approved" || req.Records[0].Version != 0 {
		t.Errorf("records = %+v", req.Records)
	}
	omitted := []byte(`{"request_id":"r","records":[{"uid":"a","version":2,"payload":{"total":1}}]}`)
	req, _, err = ParseCommitRequest(omitted, "r")
	if err != nil {
		t.Fatalf("parse omitted status: %v", err)
	}
	if req.Records[0].Status != "" || req.Records[0].Version != 2 {
		t.Errorf("record = %+v, want omitted status", req.Records[0])
	}
}
