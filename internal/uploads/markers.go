package uploads

import (
	"context"
	"encoding/json"
	"fmt"

	goredis "github.com/redis/go-redis/v9"
)

type uploadMarker struct {
	Checksum         *string `json:"checksum"`
	ProcessingStatus string  `json:"processing_status"`
	QueuedAt         *string `json:"queued_at"`
}

type markerStore struct {
	client *goredis.Client
}

func newMarkerStore(client *goredis.Client) *markerStore {
	if client == nil {
		return nil
	}
	return &markerStore{client: client}
}

func uploadFileKey(tenantID, recordUID, fileKey string) string {
	return fmt.Sprintf("t:%s:upload:file:%s:%s", tenantID, recordUID, fileKey)
}

func (m *markerStore) set(ctx context.Context, tenantID, recordUID, fileKey string, marker uploadMarker) error {
	if m == nil {
		return nil
	}
	raw, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	return m.client.Set(ctx, uploadFileKey(tenantID, recordUID, fileKey), raw, UploadMarkerTTL).Err()
}
