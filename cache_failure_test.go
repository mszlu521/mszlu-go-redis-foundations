package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

func TestTaskDetailFallsBackToMySQLWhenCacheReadFails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	task := Task{Title: "MySQL remains available"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	cache := &memoryTaskCache{values: map[string]string{}, getErr: errors.New("simulated Redis timeout"), setErr: errors.New("simulated Redis timeout")}
	router := newRouter(db, cache)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/tasks/1", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), task.Title) {
		t.Fatalf("cache failure must fall back to MySQL: status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestRedisClientUsesBoundedDialAndNoCommandRetries(t *testing.T) {
	t.Setenv("REDIS_ADDR", "127.0.0.1:16379")
	client, err := newRedisClientFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	options := client.Options()
	if options.DialTimeout != 800*time.Millisecond || options.ReadTimeout != 800*time.Millisecond || options.WriteTimeout != 800*time.Millisecond {
		t.Fatalf("redis command deadlines = dial %s/read %s/write %s", options.DialTimeout, options.ReadTimeout, options.WriteTimeout)
	}
	if options.DialerRetries != 1 || options.MaxRetries != 0 || !options.ContextTimeoutEnabled {
		t.Fatalf("redis retry/context policy = dial retries %d, command retries %d, context deadlines %t", options.DialerRetries, options.MaxRetries, options.ContextTimeoutEnabled)
	}
}

func TestSlowRedisDoesNotConsumeMySQLFallbackBudget(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer connection.Close()
				<-stop
			}()
		}
	}()
	t.Setenv("REDIS_ADDR", listener.Addr().String())
	client, err := newRedisClientFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	db := newTestDatabase(t)
	task := Task{Title: "Read despite stalled cache"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	router := newRouter(db, redisTaskDetailCache{client: client})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/tasks/1", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), task.Title) {
		t.Fatalf("stalled Redis must leave time for MySQL: status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestPoolWaitIsNotCacheMiss(t *testing.T) {
	if os.Getenv("REDIS_ADDR") == "" {
		t.Skip("set REDIS_ADDR to the isolated course Redis")
	}
	configured, err := newRedisClientFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	options := *configured.Options()
	_ = configured.Close()
	options.PoolSize = 1
	options.MaxActiveConns = 1
	options.MaxRetries = -1
	options.PoolTimeout = 80 * time.Millisecond
	options.MinIdleConns = 0
	client := redis.NewClient(&options)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	held := client.Conn()
	defer held.Close()
	if err := held.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("course:pool:missing:%d", time.Now().UnixNano())
	started := time.Now()
	_, err = client.Get(ctx, key).Result()
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("occupied pool unexpectedly returned a value")
	}
	stats := client.PoolStats()
	t.Logf("occupied pool: error=%v wait_ms=%d timeouts=%d wait_count=%d", err, elapsed.Milliseconds(), stats.Timeouts, stats.WaitCount)
	if elapsed < options.PoolTimeout*3/4 {
		t.Fatalf("pool wait=%s; want close to PoolTimeout=%s", elapsed, options.PoolTimeout)
	}
	if stats.Timeouts == 0 {
		t.Fatal("expected a connection pool timeout")
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = client.Get(ctx, key).Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("released pool: err=%v; want redis.Nil for the missing key", err)
	}
	t.Log("released pool: redis.Nil; the key does not exist")
}
