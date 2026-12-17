package media

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

type fakePublisher struct {
	retryBodies [][]byte
	retryDelays []time.Duration
	dlqBodies   [][]byte
}

func (f *fakePublisher) PublishRetry(_ context.Context, body []byte, delay time.Duration) error {
	f.retryBodies = append(f.retryBodies, append([]byte(nil), body...))
	f.retryDelays = append(f.retryDelays, delay)
	return nil
}

func (f *fakePublisher) PublishDLQ(_ context.Context, body []byte) error {
	f.dlqBodies = append(f.dlqBodies, append([]byte(nil), body...))
	return nil
}

func TestHandleMessageRoutesMalformedJobToDLQ(t *testing.T) {
	pub := &fakePublisher{}
	worker := NewWorker(nil, nil, pub, DefaultConfig())

	cases := [][]byte{
		[]byte("not-json"),
		[]byte(`{"tenant_id":"Bad Slug","record_uid":"ord_1","file_key":"k"}`),
		[]byte(`{"tenant_id":"acme","record_uid":"","file_key":"k"}`),
		[]byte(`{"tenant_id":"acme","record_uid":"ord_1","file_key":""}`),
	}
	for _, body := range cases {
		if err := worker.HandleMessage(context.Background(), body); err != nil {
			t.Fatalf("HandleMessage(%s): %v", body, err)
		}
	}
	if len(pub.dlqBodies) != len(cases) {
		t.Fatalf("dlq messages = %d, want %d", len(pub.dlqBodies), len(cases))
	}
	for i, raw := range pub.dlqBodies {
		var env DLQEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("decode dlq %d: %v", i, err)
		}
		if env.Reason != ReasonMalformedJob {
			t.Errorf("dlq %d reason = %q, want %q", i, env.Reason, ReasonMalformedJob)
		}
	}
}
