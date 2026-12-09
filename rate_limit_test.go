package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

func isolatedRedisForRateLimit(t *testing.T) redis.UniversalClient {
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

func TestFixedWindowScriptIsAtomicAndExpires(t *testing.T) {
	client := isolatedRedisForRateLimit(t)
	key := fmt.Sprintf("course:test:rate:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	limiter := fixedWindowRateLimiter{client: client}
	const requests, limit = 20, int64(5)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var allowed int
	counts := make(map[int64]bool, requests)
	start := make(chan struct{})
	for range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			count, ttl, err := limiter.Increment(context.Background(), key, time.Second)
			if err != nil {
				t.Errorf("increment: %v", err)
				return
			}
			if ttl <= 0 || ttl > time.Second {
				t.Errorf("TTL=%s; want 0 < TTL <= 1s", ttl)
			}
			mu.Lock()
			defer mu.Unlock()
			if counts[count] {
				t.Errorf("duplicate atomic counter value %d", count)
			}
			counts[count] = true
			if count <= limit {
				allowed++
			}
		}()
	}
	close(start)
	wg.Wait()
	t.Logf("allowed=%d unique counts=%d", allowed, len(counts))
	if allowed != int(limit) || len(counts) != requests {
		t.Fatalf("allowed=%d unique counts=%d; want %d and %d", allowed, len(counts), limit, requests)
	}
	time.Sleep(1100 * time.Millisecond)
	count, _, err := limiter.Increment(context.Background(), key, time.Second)
	if err != nil || count != 1 {
		t.Fatalf("counter after window expiry=%d err=%v; want 1", count, err)
	}
}

func TestTaskCreateMiddlewareReturns429AndRetryAfter(t *testing.T) {
	gin.SetMode(gin.TestMode)
	client := isolatedRedisForRateLimit(t)
	prefix := fmt.Sprintf("course:test:create:%d:", time.Now().UnixNano())
	key := prefix + "192.0.2.1"
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	db := newTestDatabase(t)
	const limit int64 = 2
	const attempts = 3
	limiter := taskCreateRateLimitMiddleware(client, prefix, limit, time.Minute)
	router := newRouterWithTaskFlights(db, nil, &singleflight.Group{}, limiter)
	for index := 0; index < attempts; index++ {
		body := fmt.Sprintf(`{"title":"rate task %d"}`, index)
		request := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body))
		request.RemoteAddr = "192.0.2.1:1234"
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		if int64(index) < limit && response.Code != http.StatusCreated {
			t.Fatalf("request %d status=%d body=%s", index+1, response.Code, response.Body.String())
		}
		if int64(index) >= limit && (response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") == "") {
			t.Fatalf("limited request status=%d Retry-After=%q body=%s", response.Code, response.Header().Get("Retry-After"), response.Body.String())
		}
	}
	var taskCount int64
	if err := db.Model(&Task{}).Count(&taskCount).Error; err != nil || taskCount != limit {
		t.Fatalf("created tasks=%d err=%v; want %d", taskCount, err, limit)
	}
}
