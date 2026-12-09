package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const renewLeaseScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
`

const releaseLeaseScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`

type redisLeaseManager struct {
	client redis.UniversalClient
}

func newLeaseToken() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", fmt.Errorf("create lease owner token: %w", err)
	}
	return hex.EncodeToString(bytes[:]), nil
}

func (manager redisLeaseManager) Acquire(
	ctx context.Context,
	key string,
	token string,
	ttl time.Duration,
) (bool, error) {
	if key == "" || token == "" || ttl < time.Millisecond {
		return false, fmt.Errorf("lease key, owner token and TTL of at least one millisecond are required")
	}
	return manager.client.SetNX(ctx, key, token, ttl).Result()
}

func (manager redisLeaseManager) Renew(
	ctx context.Context,
	key string,
	token string,
	ttl time.Duration,
) (bool, error) {
	if key == "" || token == "" || ttl < time.Millisecond {
		return false, fmt.Errorf("lease key, owner token and TTL of at least one millisecond are required")
	}
	result, err := manager.client.Eval(
		ctx,
		renewLeaseScript,
		[]string{key},
		token,
		ttl.Milliseconds(),
	).Int64()
	return result == 1, err
}

func (manager redisLeaseManager) Release(
	ctx context.Context,
	key string,
	token string,
) (bool, error) {
	if key == "" || token == "" {
		return false, fmt.Errorf("lease key and owner token are required")
	}
	result, err := manager.client.Eval(
		ctx,
		releaseLeaseScript,
		[]string{key},
		token,
	).Int64()
	return result == 1, err
}
