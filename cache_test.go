package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

type memoryTaskCache struct {
	mu        sync.Mutex
	values    map[string]string
	expires   map[string]time.Time
	getErr    error
	setErr    error
	deleteErr error
}

func (cache *memoryTaskCache) Get(_ context.Context, key string) (string, bool, error) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.getErr != nil {
		return "", false, cache.getErr
	}
	value, ok := cache.values[key]
	if ok && !cache.expires[key].IsZero() && !time.Now().Before(cache.expires[key]) {
		delete(cache.values, key)
		delete(cache.expires, key)
		return "", false, nil
	}
	return value, ok, nil
}

func (cache *memoryTaskCache) Set(_ context.Context, key, value string, expiration time.Duration) error {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.setErr != nil {
		return cache.setErr
	}
	cache.values[key] = value
	if expiration > 0 {
		if cache.expires == nil {
			cache.expires = make(map[string]time.Time)
		}
		cache.expires[key] = time.Now().Add(expiration)
	} else {
		delete(cache.expires, key)
	}
	return nil
}

func (cache *memoryTaskCache) Delete(_ context.Context, key string) error {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.deleteErr != nil {
		return cache.deleteErr
	}
	delete(cache.values, key)
	delete(cache.expires, key)
	return nil
}

func TestTaskDetailMissReadsMySQLAndFillsCache(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	task := Task{Title: "Read from MySQL"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	cache := &memoryTaskCache{values: map[string]string{}}
	router := newRouter(db, cache)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/tasks/1", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "Read from MySQL") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if !strings.Contains(cache.values[taskDetailCacheKey(1)], `"title":"Read from MySQL"`) {
		t.Fatalf("task detail was not cached: %v", cache.values)
	}
}

func TestTaskDetailHitReturnsCachedValue(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	task := Task{Title: "MySQL title"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	cache := &memoryTaskCache{values: map[string]string{
		taskDetailCacheKey(uint64(task.ID)): `{"id":1,"title":"Cached title","done":false}`,
	}}
	router := newRouter(db, cache)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/tasks/1", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "Cached title") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestCompleteTaskDeletesCacheAfterDatabaseCommit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	task := Task{Title: "Complete once"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	cache := &memoryTaskCache{values: map[string]string{
		taskDetailCacheKey(uint64(task.ID)): `{"id":1,"title":"Complete once","done":false}`,
	}}
	router := newRouter(db, cache)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPatch, "/tasks/1/done", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if _, exists := cache.values[taskDetailCacheKey(uint64(task.ID))]; exists {
		t.Fatal("detail cache entry remains after successful update")
	}
	var stored Task
	if err := db.First(&stored, task.ID).Error; err != nil || !stored.Done {
		t.Fatalf("task was not committed before invalidation: task=%+v err=%v", stored, err)
	}
}

func TestCacheDeleteFailureReportsCommittedMySQLUpdate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	task := Task{Title: "Retry invalidation"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	cache := &memoryTaskCache{
		values:    map[string]string{},
		deleteErr: errors.New("simulated Redis timeout"),
	}
	router := newRouter(db, cache)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPatch, "/tasks/1/done", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var stored Task
	if err := db.First(&stored, task.ID).Error; err != nil || !stored.Done {
		t.Fatalf("MySQL update was not committed: task=%+v err=%v", stored, err)
	}
	var completedEvents int64
	if err := db.Model(&TaskEvent{}).Where("task_id = ? AND action = ?", task.ID, "completed").Count(&completedEvents).Error; err != nil || completedEvents != 1 {
		t.Fatalf("completed event count=%d err=%v", completedEvents, err)
	}
}

func TestRedisBackedTaskDetailCacheMissHitAndInvalidation(t *testing.T) {
	if os.Getenv("REDIS_ADDR") == "" {
		t.Skip("set REDIS_ADDR to the isolated course Redis to run this integration test")
	}
	client, err := newRedisClientFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	db := newTestDatabase(t)
	task := Task{Title: "Redis integration"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	key := taskDetailCacheKey(uint64(task.ID))
	if err := client.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	router := newRouter(db, redisTaskDetailCache{client: client})
	request := func(method, path string) *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(method, path, nil))
		return response
	}

	first := request(http.MethodGet, "/tasks/1")
	if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), "Redis integration") {
		t.Fatalf("miss response status=%d body=%s", first.Code, first.Body.String())
	}
	if _, err := client.Get(ctx, key).Result(); err != nil {
		t.Fatalf("cache was not filled after miss: %v", err)
	}
	if err := db.Model(&Task{}).Where("id = ?", task.ID).Update("title", "Changed in MySQL").Error; err != nil {
		t.Fatal(err)
	}
	hit := request(http.MethodGet, "/tasks/1")
	if hit.Code != http.StatusOK || !strings.Contains(hit.Body.String(), "Redis integration") || strings.Contains(hit.Body.String(), "Changed in MySQL") {
		t.Fatalf("cache hit did not return the cached value: status=%d body=%s", hit.Code, hit.Body.String())
	}

	completed := request(http.MethodPatch, "/tasks/1/done")
	if completed.Code != http.StatusOK {
		t.Fatalf("completion status=%d body=%s", completed.Code, completed.Body.String())
	}
	if exists, err := client.Exists(ctx, key).Result(); err != nil || exists != 0 {
		t.Fatalf("cache key was not deleted: exists=%d err=%v", exists, err)
	}
	refilled := request(http.MethodGet, "/tasks/1")
	if refilled.Code != http.StatusOK || !strings.Contains(refilled.Body.String(), "Changed in MySQL") || !strings.Contains(refilled.Body.String(), `"done":true`) {
		t.Fatalf("refilled response status=%d body=%s", refilled.Code, refilled.Body.String())
	}
}

type observedTaskFlights struct {
	group    singleflight.Group
	joined   atomic.Int32
	expected int32
	allReady chan struct{}
}

func (flights *observedTaskFlights) DoChan(key string, fn func() (interface{}, error)) <-chan singleflight.Result {
	result := flights.group.DoChan(key, fn)
	if flights.joined.Add(1) == flights.expected {
		close(flights.allReady)
	}
	return result
}
func installTaskQueryBarrier(t *testing.T, db *gorm.DB, expected int) (<-chan struct{}, func(), *atomic.Int32) {
	t.Helper()
	entered := make(chan struct{}, expected)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseQueries := func() { releaseOnce.Do(func() { close(release) }) }
	count := &atomic.Int32{}
	err := db.Callback().Query().Before("gorm:query").Register("test:task-query-barrier", func(tx *gorm.DB) {
		if tx.Statement.Table != "tasks" {
			return
		}
		count.Add(1)
		entered <- struct{}{}
		<-release
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		releaseQueries()
		_ = db.Callback().Query().Remove("test:task-query-barrier")
	})
	return entered, releaseQueries, count
}

func newConcurrentTestDatabase(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := openDatabase(filepath.Join(t.TempDir(), "concurrent.db"))
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(16)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func TestDirectSameKeyMissRepeatsMySQLQuery(t *testing.T) {
	db := newConcurrentTestDatabase(t)
	task := Task{Title: "Uncoalesced detail"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	const readers = 8
	entered, release, queryCount := installTaskQueryBarrier(t, db, readers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := loadTaskFromDatabase(context.Background(), db, uint64(task.ID)); err != nil {
				t.Errorf("load task: %v", err)
			}
		}()
	}
	close(start)
	for range readers {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			release()
			wg.Wait()
			t.Fatal("not every direct query reached the barrier")
		}
	}
	release()
	wg.Wait()
	if got := queryCount.Load(); got != readers {
		t.Fatalf("MySQL query count=%d; want %d without coalescing", got, readers)
	}
}

func TestSameKeyMissUsesOneMySQLQuery(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newConcurrentTestDatabase(t)
	task := Task{Title: "Concurrent detail"}
	if err := db.Create(&task).Error; err != nil {
		t.Fatal(err)
	}
	const readers = 8
	entered, release, queryCount := installTaskQueryBarrier(t, db, readers)
	flights := &observedTaskFlights{expected: readers, allReady: make(chan struct{})}
	router := newRouterWithTaskFlights(db, &memoryTaskCache{values: map[string]string{}}, flights)
	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, readers)
	for range readers {
		go func() {
			<-start
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/tasks/1", nil))
			responses <- response
		}()
	}
	close(start)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no MySQL query reached the barrier")
	}
	select {
	case <-flights.allReady:
	case <-time.After(3 * time.Second):
		t.Fatal("all requests did not join singleflight")
	}
	release()
	for range readers {
		response := <-responses
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "Concurrent detail") {
			t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
	}
	if got := queryCount.Load(); got != 1 {
		t.Fatalf("MySQL query count=%d; want 1", got)
	}
}

func TestDetailTTLJitterStaysWithinConfiguredRange(t *testing.T) {
	for range 1000 {
		ttl := taskDetailCacheTTLWithJitter()
		if ttl < 25*time.Second || ttl >= 35*time.Second {
			t.Fatalf("TTL=%s; want 25s <= TTL < 35s", ttl)
		}
	}
}

func TestMissingTaskIsCachedBrieflyAndCreationClearsMarker(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	cache := &memoryTaskCache{values: map[string]string{}}
	router := newRouter(db, cache)
	missing := httptest.NewRecorder()
	router.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/tasks/1", nil))
	if missing.Code != http.StatusNotFound || cache.values[taskNotFoundCacheKey(1)] != taskNotFoundCacheValue {
		t.Fatalf("first missing response=%d marker=%q", missing.Code, cache.values[taskNotFoundCacheKey(1)])
	}
	created := httptest.NewRecorder()
	router.ServeHTTP(created, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"title":"Created after miss"}`)))
	if created.Code != http.StatusCreated || cache.values[taskNotFoundCacheKey(1)] != "" {
		t.Fatalf("create status=%d stale marker=%q body=%s", created.Code, cache.values[taskNotFoundCacheKey(1)], created.Body.String())
	}
	read := httptest.NewRecorder()
	router.ServeHTTP(read, httptest.NewRequest(http.MethodGet, "/tasks/1", nil))
	if read.Code != http.StatusOK || !strings.Contains(read.Body.String(), "Created after miss") {
		t.Fatalf("read after create status=%d body=%s", read.Code, read.Body.String())
	}
}

func TestMissingTaskNegativeCacheSuppressesAndExpiresQueries(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	var queries atomic.Int32
	if err := db.Callback().Query().Before("gorm:query").Register("test:count-missing-task-query", func(tx *gorm.DB) {
		if tx.Statement.Table == "tasks" {
			queries.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	cache := &memoryTaskCache{values: map[string]string{}}
	router := newRouter(db, cache)
	requestMissing := func() *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/tasks/9", nil))
		return response
	}
	if response := requestMissing(); response.Code != http.StatusNotFound {
		t.Fatalf("first status=%d body=%s", response.Code, response.Body.String())
	}
	if got := queries.Load(); got != 1 {
		t.Fatalf("queries after first miss=%d; want 1", got)
	}
	if response := requestMissing(); response.Code != http.StatusNotFound {
		t.Fatalf("cached status=%d body=%s", response.Code, response.Body.String())
	}
	if got := queries.Load(); got != 1 {
		t.Fatalf("queries before negative TTL expires=%d; want 1", got)
	}
	time.Sleep(taskNotFoundCacheTTL + 25*time.Millisecond)
	if response := requestMissing(); response.Code != http.StatusNotFound {
		t.Fatalf("expired-marker status=%d body=%s", response.Code, response.Body.String())
	}
	if got := queries.Load(); got != 2 {
		t.Fatalf("queries after negative TTL expires=%d; want 2", got)
	}
}
