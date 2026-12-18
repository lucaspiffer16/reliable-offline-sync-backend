// Package media implements asynchronous image processing: bounded retries,
// poison detection, dead-letter envelopes, and deterministic thumbnail output.
package media

import "time"

const (
	// StatusAuthorized is the initial untrusted asset state.
	StatusAuthorized = "authorized"
	// StatusValidated marks a confirmed upload waiting for processing.
	StatusValidated = "validated"
	// StatusProcessing marks an asset a worker has started.
	StatusProcessing = "processing"
	// StatusReady marks an asset whose thumbnail was stored and recorded.
	StatusReady = "ready"
	// StatusFailed marks a terminal failure (validation or worker).
	StatusFailed = "failed"
)

const (
	// ReasonImageDecodeFailed marks invalid or unsupported image bytes.
	ReasonImageDecodeFailed = "IMAGE_DECODE_FAILED"
	// ReasonImageEncodeFailed marks a thumbnail encoding failure.
	ReasonImageEncodeFailed = "IMAGE_ENCODE_FAILED"
	// ReasonRetryExhausted marks a job whose transient retry budget ran out.
	ReasonRetryExhausted = "RETRY_EXHAUSTED"
	// ReasonAssetNotFound marks a job for an unknown media asset.
	ReasonAssetNotFound = "ASSET_NOT_FOUND"
	// ReasonAssetNotValidated marks a job for an asset not yet validated.
	ReasonAssetNotValidated = "ASSET_NOT_VALIDATED"
	// ReasonMalformedJob marks an unreadable job envelope.
	ReasonMalformedJob = "MALFORMED_JOB"
	// ReasonInvalidFileKey marks an object key without the expected layout.
	ReasonInvalidFileKey = "INVALID_FILE_KEY"
	// ReasonObjectNotFound marks a missing original object during processing.
	ReasonObjectNotFound = "OBJECT_NOT_FOUND"
	// ReasonStorageUnavailable marks a transient storage failure.
	ReasonStorageUnavailable = "STORAGE_UNAVAILABLE"
	// ReasonPostgresUnavailable marks a transient PostgreSQL failure.
	ReasonPostgresUnavailable = "POSTGRES_UNAVAILABLE"
)

// Job is the media.process envelope. Attempt counts attempts already performed.
type Job struct {
	TenantID  string `json:"tenant_id"`
	RecordUID string `json:"record_uid"`
	FileKey   string `json:"file_key"`
	Attempt   int    `json:"attempt,omitempty"`
}

// DLQEnvelope is the durable media.process.dlq payload.
type DLQEnvelope struct {
	TenantID  string `json:"tenant_id"`
	RecordUID string `json:"record_uid"`
	FileKey   string `json:"file_key"`
	Attempt   int    `json:"attempt"`
	Reason    string `json:"reason"`
}

// Config controls the worker retry budget, backoff schedule, and metrics
// sampling interval.
type Config struct {
	MaxAttempts     int
	RetryDelays     []time.Duration
	Jitter          float64
	MetricsInterval time.Duration
}

// DefaultConfig returns the slice defaults: 5 attempts with 1s, 5s, 30s, 2m
// delays, +/-20% jitter, and 10s queue metric sampling.
func DefaultConfig() Config {
	return Config{
		MaxAttempts:     5,
		RetryDelays:     []time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute},
		Jitter:          0.2,
		MetricsInterval: 10 * time.Second,
	}
}

func (c Config) normalized() Config {
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 1
	}
	if len(c.RetryDelays) == 0 {
		c.RetryDelays = DefaultConfig().RetryDelays
	}
	if c.Jitter < 0 {
		c.Jitter = 0
	}
	if c.Jitter > 1 {
		c.Jitter = 1
	}
	if c.MetricsInterval <= 0 {
		c.MetricsInterval = DefaultConfig().MetricsInterval
	}
	return c
}
