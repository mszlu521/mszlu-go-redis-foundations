package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"
)

func TestShutdownWaitsForActiveRequest(t *testing.T) {
	testShutdown(t, false)
}

func TestShutdownDeadlineClosesActiveConnection(t *testing.T) {
	testShutdown(t, true)
}

func testShutdown(t *testing.T, timeout bool) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	releaseHandler := func() { once.Do(func() { close(release) }) }
	defer releaseHandler()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		defer close(finished)
		select {
		case <-release:
		case <-r.Context().Done():
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "finished"})
	})
	stop := make(chan os.Signal, 1)
	result := make(chan error, 1)
	grace := 2 * time.Second
	if timeout {
		grace = 50 * time.Millisecond
	}
	go func() { result <- serveUntilStopped(listener, handler, stop, grace) }()
	defer listener.Close()
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	requestDone := make(chan error, 1)
	go func() {
		response, err := client.Get("http://" + address + "/held")
		if err == nil {
			_, err = io.Copy(io.Discard, response.Body)
			response.Body.Close()
		}
		requestDone <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("request did not start")
	}
	stop <- os.Interrupt
	if !timeout {
		select {
		case err := <-result:
			t.Fatalf("shutdown returned before active request completed: %v", err)
		case <-time.After(30 * time.Millisecond):
		}
		releaseHandler()
	}
	select {
	case err := <-result:
		if timeout && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("shutdown error=%v", err)
		}
		if !timeout && err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("shutdown did not finish")
	}
	select {
	case err := <-requestDone:
		if !timeout && err != nil {
			t.Fatalf("active request failed: %v", err)
		}
		if timeout && err == nil {
			t.Fatal("forced connection close must interrupt response")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("client did not finish")
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("handler did not exit")
	}
	rebound, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("listener not released: %v", err)
	}
	rebound.Close()
}
