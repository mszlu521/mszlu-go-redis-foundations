package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func isolatedRedisForLease(t *testing.T) redis.UniversalClient {
	t.Helper()
	if os.Getenv("REDIS_ADDR") == "" {
		t.Skip("set REDIS_ADDR to the isolated course Redis to run this integration test")
	}
	client, err := newRedisClientFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestOnlyOneConcurrentWorkerAcquiresLease(t *testing.T) {
	client := isolatedRedisForLease(t)
	key := fmt.Sprintf("course:test:lease:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	manager := redisLeaseManager{client: client}
	const workers = 20
	var wins atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range workers {
		token, err := newLeaseToken()
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func(token string) {
			defer wg.Done()
			<-start
			acquired, err := manager.Acquire(context.Background(), key, token, time.Second)
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			if acquired {
				wins.Add(1)
			}
		}(token)
	}
	close(start)
	wg.Wait()
	if got := wins.Load(); got != 1 {
		t.Fatalf("lease winners=%d; want 1", got)
	}
}

func TestLeaseOwnerCanRenewAndRelease(t *testing.T) {
	client := isolatedRedisForLease(t)
	key := fmt.Sprintf("course:test:lease-owner:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	manager := redisLeaseManager{client: client}
	owner, err := newLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	other, err := newLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	if acquired, err := manager.Acquire(context.Background(), key, owner, 300*time.Millisecond); err != nil || !acquired {
		t.Fatalf("acquired=%t err=%v", acquired, err)
	}
	if renewed, err := manager.Renew(context.Background(), key, owner, time.Second); err != nil || !renewed {
		t.Fatalf("owner renewal=%t err=%v", renewed, err)
	}
	if renewed, err := manager.Renew(context.Background(), key, other, time.Minute); err != nil || renewed {
		t.Fatalf("different owner renewal=%t err=%v", renewed, err)
	}
	if released, err := manager.Release(context.Background(), key, other); err != nil || released {
		t.Fatalf("different owner release=%t err=%v", released, err)
	}
	if got, err := client.Get(context.Background(), key).Result(); err != nil || got != owner {
		t.Fatalf("current owner=%q err=%v", got, err)
	}
	if released, err := manager.Release(context.Background(), key, owner); err != nil || !released {
		t.Fatalf("owner release=%t err=%v", released, err)
	}
}

func TestExpiredOwnerCannotRenewOrReleaseSuccessorLease(t *testing.T) {
	client := isolatedRedisForLease(t)
	key := fmt.Sprintf("course:test:lease-expiry:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	manager := redisLeaseManager{client: client}
	ownerA, err := newLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	ownerB, err := newLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	if acquired, err := manager.Acquire(context.Background(), key, ownerA, 120*time.Millisecond); err != nil || !acquired {
		t.Fatalf("owner A acquired=%t err=%v", acquired, err)
	}
	time.Sleep(160 * time.Millisecond)
	if acquired, err := manager.Acquire(context.Background(), key, ownerB, time.Second); err != nil || !acquired {
		t.Fatalf("owner B acquired=%t err=%v", acquired, err)
	}
	if renewed, err := manager.Renew(context.Background(), key, ownerA, time.Minute); err != nil || renewed {
		t.Fatalf("stale owner A renewed successor lease=%t err=%v", renewed, err)
	}
	if released, err := manager.Release(context.Background(), key, ownerA); err != nil || released {
		t.Fatalf("stale owner A released successor lease=%t err=%v", released, err)
	}
	if owner, err := client.Get(context.Background(), key).Result(); err != nil || owner != ownerB {
		t.Fatalf("current owner=%q err=%v; want owner B token", owner, err)
	}
	if released, err := manager.Release(context.Background(), key, ownerB); err != nil || !released {
		t.Fatalf("owner B released its lease=%t err=%v", released, err)
	}
}
