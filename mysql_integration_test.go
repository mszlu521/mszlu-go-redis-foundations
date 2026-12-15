package main

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	mysqlDriver "github.com/go-sql-driver/mysql"
)

// This opt-in suite creates and drops one uniquely named schema on an isolated
// local test instance. It refuses the common host MySQL port 3306.
func TestMySQLTaskAPIIntegration(t *testing.T) {
	address, user, password := os.Getenv("MSZLU_MYSQL_TEST_ADDR"), os.Getenv("MSZLU_MYSQL_TEST_USER"), os.Getenv("MSZLU_MYSQL_TEST_PASSWORD")
	if address == "" || user == "" || password == "" || os.Getenv("MSZLU_MYSQL_TEST_ALLOW_SCHEMA_CREATE") != "yes" {
		t.Skip("set the four MSZLU_MYSQL_TEST_* values to run against a disposable local MySQL instance")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || (host != "127.0.0.1" && host != "::1") || port == "3306" || port == "33060" {
		t.Fatalf("integration suite requires an isolated loopback MySQL listener on a non-default port; refusing %q", address)
	}
	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	database := "go_task_api_test_" + hex.EncodeToString(suffix[:])
	admin := mysqlDriver.NewConfig()
	admin.User, admin.Passwd, admin.Net, admin.Addr, admin.DBName, admin.ParseTime = user, password, "tcp", address, "mysql", true
	adminDB, err := sql.Open("mysql", admin.FormatDSN())
	if err != nil {
		t.Fatal("open isolated test instance")
	}
	if err := adminDB.Ping(); err != nil {
		adminDB.Close()
		t.Fatal("isolated test instance did not respond")
	}
	created := false
	defer func() {
		if created {
			_, _ = adminDB.Exec("DROP DATABASE `" + database + "`")
		}
		_ = adminDB.Close()
	}()
	var exists int
	if err := adminDB.QueryRow("SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?", database).Scan(&exists); err != nil || exists != 0 {
		t.Fatalf("generated schema already exists or cannot be checked: %s", database)
	}
	if _, err := adminDB.Exec("CREATE DATABASE `" + database + "` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"); err != nil {
		t.Fatal("create isolated test schema")
	}
	created = true
	config := mysqlDriver.NewConfig()
	config.User, config.Passwd, config.Net, config.Addr, config.DBName = user, password, "tcp", address, database
	config.Params = map[string]string{"charset": "utf8mb4"}
	config.ParseTime = true
	db, err := openMySQLWithConfig(config)
	if err != nil {
		t.Fatal("migrate isolated test schema")
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	router := newRouter(db, nil)
	defer sqlDB.Close()
	for i := 0; i < 7; i++ {
		response := performTaskRequest(router, http.MethodPost, "/tasks", `{"title":"mysql item"}`)
		if response.Code != http.StatusCreated {
			t.Fatalf("create %d: %d %s", i, response.Code, response.Body)
		}
	}
	pageResponse := performTaskRequest(router, http.MethodGet, "/tasks?page=2&pageSize=3", "")
	var page taskPage
	if err := json.Unmarshal(pageResponse.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if pageResponse.Code != http.StatusOK || page.Total != 7 || len(page.Items) != 3 || page.Items[0].ID != 4 {
		t.Fatalf("MySQL pagination: %d %+v", pageResponse.Code, page)
	}
	responses := make(chan *httptest.ResponseRecorder, 2)
	for i := 0; i < 2; i++ {
		go func() { responses <- performTaskRequest(router, http.MethodPatch, "/tasks/1/done", "") }()
	}
	for i := 0; i < 2; i++ {
		if response := <-responses; response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"done":true`) {
			t.Fatalf("concurrent completion: %d %s", response.Code, response.Body)
		}
	}
	var completedEvents int64
	if err := db.Model(&TaskEvent{}).Where("task_id = ? AND action = ?", 1, "completed").Count(&completedEvents).Error; err != nil || completedEvents != 1 {
		t.Fatalf("completion events=%d err=%v", completedEvents, err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openMySQLWithConfig(config)
	if err != nil {
		t.Fatal("reopen isolated schema")
	}
	var restored Task
	if err := reopened.First(&restored, 1).Error; err != nil || !restored.Done {
		t.Fatalf("reopened task=%+v err=%v", restored, err)
	}
	reopenedSQL, _ := reopened.DB()
	_ = reopenedSQL.Close()
}

func performTaskRequest(router http.Handler, method, target, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	return response
}
