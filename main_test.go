package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func openDatabase(path string) (*gorm.DB, error) {
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), TranslateError: true})
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(1)
	if err := db.AutoMigrate(&Task{}, &TaskEvent{}); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	return db, nil
}

func TestTaskAPI(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := newTestDatabase(t)
	router := newRouter(db, nil)

	create := httptest.NewRecorder()
	router.ServeHTTP(create, httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"title":"  Write tests  "}`)))
	if create.Code != http.StatusCreated {
		t.Fatalf("create status = %d; body=%s", create.Code, create.Body.String())
	}
	var task Task
	if err := json.Unmarshal(create.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	if task.ID == 0 || task.Title != "Write tests" || task.Done {
		t.Fatalf("created task = %+v", task)
	}
	var createdEvents int64
	if err := db.Model(&TaskEvent{}).Where("task_id = ? AND action = ?", task.ID, "created").Count(&createdEvents).Error; err != nil || createdEvents != 1 {
		t.Fatalf("create event count=%d err=%v", createdEvents, err)
	}

	list := httptest.NewRecorder()
	router.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/tasks", nil))
	var page taskPage
	if list.Code != http.StatusOK || json.Unmarshal(list.Body.Bytes(), &page) != nil || page.Total != 1 || len(page.Items) != 1 || page.Items[0].Title != "Write tests" {
		t.Fatalf("list status = %d; body=%s", list.Code, list.Body.String())
	}

	complete := httptest.NewRecorder()
	router.ServeHTTP(complete, httptest.NewRequest(http.MethodPatch, "/tasks/1/done", nil))
	if complete.Code != http.StatusOK || !strings.Contains(complete.Body.String(), `"done":true`) {
		t.Fatalf("complete status = %d; body=%s", complete.Code, complete.Body.String())
	}

	missing := httptest.NewRecorder()
	router.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/tasks/999", nil))
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing task status = %d; body=%s", missing.Code, missing.Body.String())
	}
}

func TestCreateTaskRejectsInvalidTitlesWithoutWriting(t *testing.T) {
	router := newTestRouter(t)
	for _, title := range []string{"", "   ", strings.Repeat("x", 121)} {
		recorder := httptest.NewRecorder()
		body, err := json.Marshal(map[string]string{"title": title})
		if err != nil {
			t.Fatal(err)
		}
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewReader(body)))
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("title length %d: status=%d body=%s", len(title), recorder.Code, recorder.Body.String())
		}
	}
	list := httptest.NewRecorder()
	router.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/tasks", nil))
	if list.Code != http.StatusOK || !strings.Contains(list.Body.String(), `"items":[]`) || !strings.Contains(list.Body.String(), `"total":0`) {
		t.Fatalf("invalid requests wrote rows: status=%d body=%s", list.Code, list.Body.String())
	}
}

func newTestRouter(t *testing.T) *gin.Engine {
	t.Helper()
	return newRouter(newTestDatabase(t), nil)
}

func newTestDatabase(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := openDatabase(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func TestJSONBodyContract(t *testing.T) {
	for _, body := range []string{`{`, `null`, `[]`, `{"title":"ok","extra":true}`, `{"title":"one"}{"title":"two"}`, `{"title":"ok"}garbage`, `{"title":"ok"}` + strings.Repeat(" ", maxRequestBytes)} {
		t.Run(body[:min(len(body), 30)], func(t *testing.T) {
			router := newTestRouter(t)
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body)))
			if response.Code != http.StatusBadRequest {
				t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
			}
			list := httptest.NewRecorder()
			router.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/tasks", nil))
			if list.Code != http.StatusOK || !strings.Contains(list.Body.String(), `"items":[]`) || !strings.Contains(list.Body.String(), `"total":0`) {
				t.Fatalf("invalid request wrote rows: %s", list.Body.String())
			}
		})
	}
	router := newTestRouter(t)
	body := `{"title":"ok"}`
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body+strings.Repeat(" ", maxRequestBytes-len(body)))))
	if response.Code != http.StatusCreated {
		t.Fatalf("exact limit status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestMethodContract(t *testing.T) {
	router := newTestRouter(t)
	for _, tc := range []struct{ method, path, allow string }{
		{"POST", "/health", "GET"},
		{"DELETE", "/tasks", "GET, POST"},
		{"POST", "/tasks/123", "GET"},
		{"GET", "/tasks/123/done", "PATCH"},
	} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, nil))
		if response.Code != 405 || response.Header().Get("Allow") != tc.allow ||
			strings.TrimSpace(response.Body.String()) != `{"error":"method not allowed"}` {
			t.Fatalf("%s %s: %d %v %s", tc.method, tc.path, response.Code, response.Header(), response.Body)
		}
	}
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest("DELETE", "/no-route", nil))
	if response.Code != 404 || response.Header().Get("Allow") != "" {
		t.Fatalf("unknown route: %d %v", response.Code, response.Header())
	}
}

func TestNormalizedTitleBoundary(t *testing.T) {
	router := newTestRouter(t)
	for _, tc := range []struct {
		title  string
		status int
	}{
		{strings.Repeat("课", 121), 400},
		{" \t" + strings.Repeat("课", 120) + "\n ", 201},
	} {
		body, _ := json.Marshal(map[string]string{"title": tc.title})
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest("POST", "/tasks", bytes.NewReader(body)))
		if response.Code != tc.status {
			t.Fatalf("status=%d body=%s", response.Code, response.Body)
		}
		if tc.status == 201 {
			var task Task
			if err := json.Unmarshal(response.Body.Bytes(), &task); err != nil {
				t.Fatal(err)
			}
			if task.ID != 1 || task.Title != strings.Repeat("课", 120) {
				t.Fatalf("normalization/invalid write: %+v", task)
			}
		}
	}
}

func TestRepeatedCompletionAndInvalidIDs(t *testing.T) {
	db := newTestDatabase(t)
	router := newRouter(db, nil)
	created := httptest.NewRecorder()
	router.ServeHTTP(created, httptest.NewRequest("POST", "/tasks", strings.NewReader(`{"title":"test"}`)))
	if created.Code != 201 {
		t.Fatal(created.Body)
	}
	for i := 0; i < 2; i++ {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest("PATCH", "/tasks/1/done", nil))
		if response.Code != 200 || !strings.Contains(response.Body.String(), `"done":true`) {
			t.Fatalf("repeat %d: %d %s", i, response.Code, response.Body)
		}
	}
	for _, id := range []string{"0", "-1", "abc", "18446744073709551616", "999"} {
		for _, method := range []string{"GET", "PATCH"} {
			path := "/tasks/" + id
			if method == "PATCH" {
				path += "/done"
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(method, path, nil))
			if response.Code != 404 {
				t.Fatalf("%s %s: %d", method, path, response.Code)
			}
		}
	}
	list := httptest.NewRecorder()
	router.ServeHTTP(list, httptest.NewRequest("GET", "/tasks", nil))
	var result taskPage
	if err := json.Unmarshal(list.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Items) != 1 || result.Total != 1 {
		t.Fatalf("missing update created rows: %+v", result)
	}
	var events int64
	if err := db.Model(&TaskEvent{}).Where("task_id = ? AND action = ?", 1, "completed").Count(&events).Error; err != nil || events != 1 {
		t.Fatalf("completion events=%d err=%v", events, err)
	}
}

func TestPaginationAndPageBounds(t *testing.T) {
	router := newTestRouter(t)
	for i := 0; i < 7; i++ {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"title":"item"}`)))
		if response.Code != http.StatusCreated {
			t.Fatalf("create %d: %d %s", i, response.Code, response.Body)
		}
	}
	for _, tc := range []struct {
		target            string
		page, size, count int
	}{
		{"/tasks?page=1&pageSize=3", 1, 3, 3},
		{"/tasks?page=2&pageSize=3", 2, 3, 3},
		{"/tasks?page=3&pageSize=3", 3, 3, 1},
	} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, tc.target, nil))
		var result taskPage
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if response.Code != http.StatusOK || result.Page != tc.page || result.PageSize != tc.size || result.Total != 7 || len(result.Items) != tc.count {
			t.Fatalf("%s: %d %+v", tc.target, response.Code, result)
		}
	}
	for _, target := range []string{"/tasks?page=0", "/tasks?page=-1", "/tasks?page=x", "/tasks?pageSize=0", "/tasks?pageSize=51"} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, target, nil))
		if response.Code != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", target, response.Code, response.Body)
		}
	}
}

func TestCompleteTaskRollsBackWhenEventConstraintFails(t *testing.T) {
	db := newTestDatabase(t)
	router := newRouter(db, nil)
	created := httptest.NewRecorder()
	router.ServeHTTP(created, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"title":"transaction"}`)))
	if created.Code != http.StatusCreated {
		t.Fatal(created.Body)
	}
	if err := db.Create(&TaskEvent{TaskID: 1, Action: "completed"}).Error; err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPatch, "/tasks/1/done", nil))
	if response.Code != http.StatusConflict {
		t.Fatalf("conflict: %d %s", response.Code, response.Body)
	}
	var task Task
	if err := db.First(&task, 1).Error; err != nil {
		t.Fatal(err)
	}
	if task.Done {
		t.Fatal("task state escaped the failed transaction")
	}
}

func TestDatabaseFailuresAreStableAndSanitized(t *testing.T) {
	db := newTestDatabase(t)
	router := newRouter(db, nil)
	sqlDB, _ := db.DB()
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for _, tc := range []struct{ method, path, body, message string }{
		{"GET", "/tasks", "", "could not load tasks"},
		{"POST", "/tasks", `{"title":"private-title-456"}`, "could not create task"},
		{"GET", "/tasks/123", "", "could not load task"},
		{"PATCH", "/tasks/123/done", "", "could not update task"},
	} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		var payload map[string]string
		if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		if response.Code != 500 || payload["error"] != tc.message {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, response.Code, response.Body)
		}
	}
	if strings.Count(logs.String(), "database operation failed") != 4 {
		t.Fatal(logs.String())
	}
	for _, secret := range []string{"private-title-456", "database is closed", "/tasks/123", "INSERT", "SELECT"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("log leaked %q: %s", secret, logs.String())
		}
	}
}

func TestCanceledRequestDoesNotWrite(t *testing.T) {
	router := newTestRouter(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest("POST", "/tasks", strings.NewReader(`{"title":"canceled"}`)).WithContext(ctx)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != 500 {
		t.Fatalf("canceled request: %d %s", response.Code, response.Body)
	}
	list := httptest.NewRecorder()
	router.ServeHTTP(list, httptest.NewRequest("GET", "/tasks", nil))
	if list.Code != 200 || !strings.Contains(list.Body.String(), `"items":[]`) || !strings.Contains(list.Body.String(), `"total":0`) {
		t.Fatal(list.Body)
	}
}

func TestFileDatabaseSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	db, err := openDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	created := Task{Title: "持久化练习", Done: true}
	if err := db.Create(&created).Error; err != nil {
		t.Fatal(err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	reopenedSQL, _ := reopened.DB()
	t.Cleanup(func() { _ = reopenedSQL.Close() })
	var tasks []Task
	if err := reopened.Order("id ASC").Find(&tasks).Error; err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || tasks[0] != created {
		t.Fatalf("reopened: %+v", tasks)
	}
}
