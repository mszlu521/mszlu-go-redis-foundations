//go:build descriptionexercise

package main

import (
	"encoding/json"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestDescriptionRoundTrip(t *testing.T) {
	router := newTestRouter(t)
	created := httptest.NewRecorder()
	router.ServeHTTP(created, httptest.NewRequest("POST", "/tasks", strings.NewReader("{\"title\":\"检查日志\",\"description\":\"  只记录路由和操作，不记录正文。  \"}")))
	if created.Code != 201 {
		t.Fatalf("create: %d %s", created.Code, created.Body)
	}
	var task struct {
		ID          uint   `json:"id"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	if task.Description != "只记录路由和操作，不记录正文。" {
		t.Fatalf("description=%q", task.Description)
	}
	read := httptest.NewRecorder()
	router.ServeHTTP(read, httptest.NewRequest("GET", "/tasks/"+strconv.FormatUint(uint64(task.ID), 10), nil))
	if read.Code != 200 {
		t.Fatal(read.Body)
	}
	if err := json.Unmarshal(read.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	if task.Description != "只记录路由和操作，不记录正文。" {
		t.Fatal(read.Body)
	}
	for _, n := range []int{200, 201} {
		body, _ := json.Marshal(map[string]string{"title": "边界", "description": strings.Repeat("课", n)})
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest("POST", "/tasks", strings.NewReader(string(body))))
		want := 201
		if n == 201 {
			want = 400
		}
		if response.Code != want {
			t.Fatalf("length=%d: %d %s", n, response.Code, response.Body)
		}
	}
	list := httptest.NewRecorder()
	router.ServeHTTP(list, httptest.NewRequest("GET", "/tasks", nil))
	var tasks []map[string]any
	if err := json.Unmarshal(list.Body.Bytes(), &tasks); err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 2 {
		t.Fatalf("invalid description wrote a row: %s", list.Body)
	}
}
