package redis

import (
	"fmt"

	goredis "github.com/redis/go-redis/v9"
)

// NewClient builds a lazy Redis client from a redis:// URL. No network call is
// made until a command is issued, so health checks do not require Redis.
func NewClient(rawURL string) (*goredis.Client, error) {
	opts, err := goredis.ParseURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	return goredis.NewClient(opts), nil
}
