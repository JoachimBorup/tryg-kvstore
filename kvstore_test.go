package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.etcd.io/bbolt"
)

func TestPutThenGetExactTimestamp(t *testing.T) {
	db := openTestDB(t)

	// PUT
	put := func(w http.ResponseWriter, r *http.Request) { servePut(db, w, r) }
	rr := doJSON(t, put, http.MethodPut, putReq{Key: "mykey", Value: "value1", Timestamp: 100})
	if rr.Code != http.StatusNoContent {
		t.Fatalf("put status = %d, body=%s", rr.Code, rr.Body.String())
	}

	// GET exact
	get := func(w http.ResponseWriter, r *http.Request) { serveGet(db, w, r) }
	rr = doJSON(t, get, http.MethodGet, getReq{Key: "mykey", Timestamp: 100})
	if rr.Code != http.StatusOK {
		t.Fatalf("get status = %d, body=%s", rr.Code, rr.Body.String())
	}
	var resp getResp
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !resp.Found || resp.Value != "value1" {
		t.Fatalf("unexpected resp: %+v", resp)
	}
}

func TestGetFloorLookup(t *testing.T) {
	db := openTestDB(t)
	put := func(w http.ResponseWriter, r *http.Request) { servePut(db, w, r) }
	get := func(w http.ResponseWriter, r *http.Request) { serveGet(db, w, r) }

	// two versions
	_ = doJSON(t, put, http.MethodPut, putReq{Key: "k", Value: "v1", Timestamp: 100})
	_ = doJSON(t, put, http.MethodPut, putReq{Key: "k", Value: "v2", Timestamp: 101})

	// t=99 -> not found
	rr := doJSON(t, get, http.MethodGet, getReq{Key: "k", Timestamp: 99})
	if rr.Code != http.StatusOK {
		t.Fatalf("status: %d", rr.Code)
	}
	var resp getResp
	_ = json.NewDecoder(rr.Body).Decode(&resp)
	if resp.Found {
		t.Fatalf("expected not found, got: %+v", resp)
	}

	// t=101 -> v2
	rr = doJSON(t, get, http.MethodGet, getReq{Key: "k", Timestamp: 101})
	_ = json.NewDecoder(rr.Body).Decode(&resp)
	if !resp.Found || resp.Value != "v2" {
		t.Fatalf("expected v2, got: %+v", resp)
	}
}

func TestValidationErrors(t *testing.T) {
	db := openTestDB(t)
	put := func(w http.ResponseWriter, r *http.Request) { servePut(db, w, r) }
	get := func(w http.ResponseWriter, r *http.Request) { serveGet(db, w, r) }

	rr := doJSON(t, put, http.MethodPut, putReq{Key: "", Value: "x", Timestamp: 1})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing key, got %d", rr.Code)
	}

	rr = doJSON(t, get, http.MethodGet, getReq{Key: "k", Timestamp: 0})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad timestamp, got %d", rr.Code)
	}
}

func TestConcurrentPuts_LastWriteWinsForSameTimestamp(t *testing.T) {
	db := openTestDB(t)
	put := func(w http.ResponseWriter, r *http.Request) { servePut(db, w, r) }
	get := func(w http.ResponseWriter, r *http.Request) { serveGet(db, w, r) }

	// Two PUTs on the same (key, ts) in parallel.
	const ts = 123
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = doJSON(t, put, http.MethodPut, putReq{Key: "k", Value: "A", Timestamp: ts})
	}()
	go func() {
		defer wg.Done()
		_ = doJSON(t, put, http.MethodPut, putReq{Key: "k", Value: "B", Timestamp: ts})
	}()
	wg.Wait()

	// Read back -> either A or B depending on commit order; we only assert Found.
	rr := doJSON(t, get, http.MethodGet, getReq{Key: "k", Timestamp: ts})
	if rr.Code != http.StatusOK {
		t.Fatalf("status: %d", rr.Code)
	}
	var resp getResp
	_ = json.NewDecoder(rr.Body).Decode(&resp)
	if !resp.Found {
		t.Fatalf("expected found, got: %+v", resp)
	}
}

func TestServerShutdownIsGraceful(t *testing.T) {
	// Spins a real server and shuts it down quickly; ensures it doesn't panic.
	db := openTestDB(t)

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { serveGet(db, w, r) })
	srv := &http.Server{Addr: "127.0.0.1:0", Handler: logging(mux)}

	go func() { _ = srv.ListenAndServe() }()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func openTestDB(t *testing.T) *bbolt.DB {
	t.Helper()
	dir := t.TempDir()
	db, err := bbolt.Open(filepath.Join(dir, "test.db"), 0o600, &bbolt.Options{Timeout: 1 * time.Second})
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := ensureRootBucketExists(db); err != nil {
		t.Fatalf("ensure root bucket: %v", err)
	}
	return db
}

func doJSON(t *testing.T, handler http.HandlerFunc, method string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(method, "/", &buf)
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	return rr
}
