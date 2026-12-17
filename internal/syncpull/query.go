package syncpull

import (
	"net/url"
	"strconv"
)

// ParsePullQuery validates GET /sync query parameters according to the
// executable slice contract.
func ParsePullQuery(values url.Values) (PullQuery, error) {
	if values.Has("page_token") {
		token := values.Get("page_token")
		if token == "" || values.Has("since") || values.Has("limit") {
			return PullQuery{}, ErrInvalidPageToken
		}
		return PullQuery{PageToken: token}, nil
	}
	sinceRaw := values.Get("since")
	if sinceRaw == "" {
		return PullQuery{}, ErrInvalidRequest
	}
	since, err := ParseTimestamp(sinceRaw)
	if err != nil {
		return PullQuery{}, ErrInvalidRequest
	}
	limit, err := parseLimit(values)
	if err != nil {
		return PullQuery{}, err
	}
	return PullQuery{Since: since, Limit: limit}, nil
}

// ParseSnapshotQuery validates GET /sync/snapshot query parameters according
// to the executable slice contract.
func ParseSnapshotQuery(values url.Values) (SnapshotQuery, error) {
	if values.Has("page_token") {
		token := values.Get("page_token")
		if token == "" || values.Has("since") || values.Has("limit") {
			return SnapshotQuery{}, ErrInvalidPageToken
		}
		return SnapshotQuery{PageToken: token}, nil
	}
	if values.Has("since") {
		return SnapshotQuery{}, ErrInvalidRequest
	}
	limit, err := parseLimit(values)
	if err != nil {
		return SnapshotQuery{}, err
	}
	return SnapshotQuery{Limit: limit}, nil
}

func parseLimit(values url.Values) (int, error) {
	if !values.Has("limit") {
		return DefaultLimit, nil
	}
	limit, err := strconv.Atoi(values.Get("limit"))
	if err != nil || limit < 1 || limit > MaxLimit {
		return 0, ErrInvalidRequest
	}
	return limit, nil
}
