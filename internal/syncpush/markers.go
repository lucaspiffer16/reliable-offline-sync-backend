package syncpush

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	opRegister = "register"
	opCommit   = "commit"

	stateInProgress = "in_progress"
	stateComplete   = "complete"
)

type uidMarker struct {
	Status    string `json:"status"`
	RequestID string `json:"request_id"`
	Reason    string `json:"reason,omitempty"`
	ExpiresAt string `json:"expires_at"`
}

type requestOp struct {
	PayloadHash string          `json:"payload_hash"`
	State       string          `json:"state"`
	Result      json.RawMessage `json:"result,omitempty"`
	ExpiresAt   string          `json:"expires_at,omitempty"`
}

type requestDoc struct {
	Register *requestOp `json:"register,omitempty"`
	Commit   *requestOp `json:"commit,omitempty"`
}

func (d *requestDoc) get(op string) *requestOp {
	if op == opRegister {
		return d.Register
	}
	return d.Commit
}

func (d *requestDoc) set(op string, value *requestOp) {
	if op == opRegister {
		d.Register = value
		return
	}
	d.Commit = value
}

type commitStored struct {
	CommittedUIDs []string `json:"committed_uids"`
}

type beginOutcome int

const (
	beginAcquired beginOutcome = iota
	beginReplay
	beginMismatch
	beginInProgress
)

type markerStore struct {
	client *goredis.Client
}

func newMarkerStore(client *goredis.Client) *markerStore {
	if client == nil {
		return nil
	}
	return &markerStore{client: client}
}

func reqKey(tenantID, requestID string) string {
	return fmt.Sprintf("t:%s:sync:req:%s", tenantID, requestID)
}

func uidKey(tenantID, uid string) string {
	return fmt.Sprintf("t:%s:sync:uid:%s", tenantID, uid)
}

func syncedKey(tenantID, uid string) string {
	return fmt.Sprintf("t:%s:sync:synced:orders:%s", tenantID, uid)
}

func (m *markerStore) retryWatch(ctx context.Context, key string, fn func(*goredis.Tx) error) error {
	var err error
	for attempt := 0; attempt < 8; attempt++ {
		err = m.client.Watch(ctx, fn, key)
		if !errors.Is(err, goredis.TxFailedErr) {
			return err
		}
	}
	return err
}

func readDoc(ctx context.Context, tx *goredis.Tx, key string) (requestDoc, error) {
	raw, err := tx.Get(ctx, key).Bytes()
	if errors.Is(err, goredis.Nil) {
		return requestDoc{}, nil
	}
	if err != nil {
		return requestDoc{}, err
	}
	var doc requestDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		// Treat a corrupt marker as absent; the next writer replaces it.
		return requestDoc{}, nil
	}
	return doc, nil
}

func (m *markerStore) begin(ctx context.Context, tenantID, requestID, op, hash string) (beginOutcome, []byte, error) {
	key := reqKey(tenantID, requestID)
	var outcome beginOutcome
	var stored []byte
	err := m.retryWatch(ctx, key, func(tx *goredis.Tx) error {
		outcome = beginAcquired
		stored = nil
		doc, err := readDoc(ctx, tx, key)
		if err != nil {
			return err
		}
		if existing := doc.get(op); existing != nil {
			if existing.PayloadHash != hash {
				outcome = beginMismatch
				return nil
			}
			if existing.State == stateInProgress {
				outcome = beginInProgress
				return nil
			}
			outcome = beginReplay
			stored = append([]byte(nil), existing.Result...)
			return nil
		}
		doc.set(op, &requestOp{PayloadHash: hash, State: stateInProgress})
		encoded, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			pipe.Set(ctx, key, encoded, inProgressMarkerTTL)
			return nil
		})
		return err
	})
	return outcome, stored, err
}

func (m *markerStore) complete(ctx context.Context, tenantID, requestID, op, hash string, result []byte, expiresAt time.Time) error {
	key := reqKey(tenantID, requestID)
	return m.retryWatch(ctx, key, func(tx *goredis.Tx) error {
		doc, err := readDoc(ctx, tx, key)
		if err != nil {
			return err
		}
		if existing := doc.get(op); existing != nil && existing.PayloadHash != hash {
			return nil
		}
		doc.set(op, &requestOp{
			PayloadHash: hash,
			State:       stateComplete,
			Result:      json.RawMessage(append([]byte(nil), result...)),
			ExpiresAt:   FormatTimestamp(expiresAt),
		})
		encoded, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			pipe.Set(ctx, key, encoded, RequestMarkerTTL)
			return nil
		})
		return err
	})
}

func (m *markerStore) release(ctx context.Context, tenantID, requestID, op, hash string) error {
	key := reqKey(tenantID, requestID)
	return m.retryWatch(ctx, key, func(tx *goredis.Tx) error {
		doc, err := readDoc(ctx, tx, key)
		if err != nil {
			return err
		}
		existing := doc.get(op)
		if existing == nil || existing.PayloadHash != hash || existing.State != stateInProgress {
			return nil
		}
		doc.set(op, nil)
		if doc.Register == nil && doc.Commit == nil {
			_, err = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
				pipe.Del(ctx, key)
				return nil
			})
			return err
		}
		pttl, err := tx.PTTL(ctx, key).Result()
		if err != nil {
			return err
		}
		if pttl == -2 {
			return nil
		}
		ttl := pttl
		if ttl <= 0 {
			ttl = RequestMarkerTTL
		}
		encoded, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			pipe.Set(ctx, key, encoded, ttl)
			return nil
		})
		return err
	})
}

func (m *markerStore) setUIDMarkers(ctx context.Context, tenantID string, markers map[string]uidMarker) error {
	if len(markers) == 0 {
		return nil
	}
	_, err := m.client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for uid, marker := range markers {
			raw, err := json.Marshal(marker)
			if err != nil {
				return err
			}
			pipe.Set(ctx, uidKey(tenantID, uid), raw, UIDMarkerTTL)
		}
		return nil
	})
	return err
}

func (m *markerStore) getUIDMarkers(ctx context.Context, tenantID string, uids []string) ([]*uidMarker, error) {
	keys := make([]string, len(uids))
	for i, uid := range uids {
		keys[i] = uidKey(tenantID, uid)
	}
	values, err := m.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	markers := make([]*uidMarker, len(uids))
	for i, value := range values {
		if value == nil {
			continue
		}
		raw, ok := value.(string)
		if !ok {
			continue
		}
		var marker uidMarker
		if err := json.Unmarshal([]byte(raw), &marker); err != nil {
			continue
		}
		markers[i] = &marker
	}
	return markers, nil
}

func (m *markerStore) writeSyncedMarkers(ctx context.Context, tenantID string, uids []string) error {
	if len(uids) == 0 {
		return nil
	}
	_, err := m.client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for _, uid := range uids {
			pipe.Set(ctx, syncedKey(tenantID, uid), "1", SyncedMarkerTTL)
		}
		return nil
	})
	return err
}

func (m *markerStore) ensureSyncedMarkers(ctx context.Context, tenantID string, uids []string) (int, error) {
	if len(uids) == 0 {
		return 0, nil
	}
	cmds, err := m.client.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
		for _, uid := range uids {
			pipe.SetNX(ctx, syncedKey(tenantID, uid), "1", SyncedMarkerTTL)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	missing := 0
	for _, cmd := range cmds {
		if setCmd, ok := cmd.(*goredis.BoolCmd); ok && setCmd.Val() {
			missing++
		}
	}
	return missing, nil
}

func (m *markerStore) ensureCommitMarker(ctx context.Context, tenantID, requestID, payloadHash string, committed []string, expiresAt time.Time, ttl time.Duration) (bool, error) {
	if ttl < time.Second {
		return false, nil
	}
	result, err := json.Marshal(commitStored{CommittedUIDs: nonNilStrings(committed)})
	if err != nil {
		return false, err
	}
	key := reqKey(tenantID, requestID)
	inserted := false
	err = m.retryWatch(ctx, key, func(tx *goredis.Tx) error {
		inserted = false
		doc, err := readDoc(ctx, tx, key)
		if err != nil {
			return err
		}
		if doc.Commit != nil {
			return nil
		}
		doc.Commit = &requestOp{
			PayloadHash: payloadHash,
			State:       stateComplete,
			Result:      result,
			ExpiresAt:   FormatTimestamp(expiresAt),
		}
		encoded, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			pipe.Set(ctx, key, encoded, ttl)
			return nil
		})
		if err == nil {
			inserted = true
		}
		return err
	})
	if err != nil {
		return false, err
	}
	return inserted, nil
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
