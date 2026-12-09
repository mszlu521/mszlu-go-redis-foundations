package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

const taskDetailCacheTTL = 30 * time.Second

type taskDetailCache interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Set(ctx context.Context, key, value string, expiration time.Duration) error
	Delete(ctx context.Context, key string) error
}

type redisTaskDetailCache struct {
	client redis.UniversalClient
}

func (cache redisTaskDetailCache) Get(ctx context.Context, key string) (string, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, taskCacheOperationTimeout)
	defer cancel()
	value, err := cache.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

func (cache redisTaskDetailCache) Set(ctx context.Context, key, value string, expiration time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, taskCacheOperationTimeout)
	defer cancel()
	return cache.client.Set(ctx, key, value, expiration).Err()
}

func (cache redisTaskDetailCache) Delete(ctx context.Context, key string) error {
	ctx, cancel := context.WithTimeout(ctx, taskCacheOperationTimeout)
	defer cancel()
	return cache.client.Del(ctx, key).Err()
}

func newRedisClientFromEnvironment() (*redis.Client, error) {
	address := os.Getenv("REDIS_ADDR")
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("REDIS_ADDR must contain a local IP address and port")
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return nil, fmt.Errorf("REDIS_ADDR must point to a loopback address")
	}
	return redis.NewClient(&redis.Options{
		Addr:                  address,
		DialTimeout:           800 * time.Millisecond,
		ReadTimeout:           800 * time.Millisecond,
		WriteTimeout:          800 * time.Millisecond,
		PoolSize:              8,
		PoolTimeout:           500 * time.Millisecond,
		MaxActiveConns:        16,
		DialerRetries:         1,
		MaxRetries:            -1,
		ContextTimeoutEnabled: true,
	}), nil
}

func taskDetailCacheKey(id uint64) string {
	return fmt.Sprintf("task:v1:%d", id)
}

const taskNotFoundCacheTTL = 5 * time.Second
const taskNotFoundCacheValue = "task-not-found:v1"

func taskNotFoundCacheKey(id uint64) string {
	return fmt.Sprintf("task:v1:not-found:%d", id)
}

func taskDetailCacheTTLWithJitter() time.Duration {
	// 结果范围为 25 秒到小于 35 秒。
	return taskDetailCacheTTL + time.Duration(rand.Int63n(int64(10*time.Second))) - 5*time.Second
}

const taskCacheOperationTimeout = 150 * time.Millisecond
