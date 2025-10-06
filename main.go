// Build & run:
//   go build -o kvstore
//   ./kvstore -addr :8080 -db ./data.db
//
// Example:
//   curl -X PUT http://localhost:8080 -H 'Content-Type: application/json' -d '{"key":"mykey","value":"myvalue","timestamp":1673524092123456}'
//   curl -X GET http://localhost:8080 -H 'Content-Type: application/json' -d '{"key":"mykey","timestamp":1673524092123456}'
//
// Database structure:
//     kv (root bucket)
//     └── "mykey" (sub-bucket)
//         ├── 100 → "value1"
//         ├── 101 → "value2"
//         └── 102 → "value3"
//     └── "anotherkey" (sub-bucket)
//         └── 300 → "othervalue"

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.etcd.io/bbolt"
)

type putReq struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	Timestamp int64  `json:"timestamp"` // Microseconds since epoch
}

type getReq struct {
	Key       string `json:"key"`
	Timestamp int64  `json:"timestamp"`
}

type getResp struct {
	Found bool   `json:"found"`
	Value string `json:"value,omitempty"`
}

const bucketRoot = "kv"

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dbPath := flag.String("db", "./data.db", "path to bbolt database file")
	flag.Parse()

	const dbFileMode = 0o600 // owner read/write only
	db, err := bbolt.Open(*dbPath, dbFileMode, &bbolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Printf("error closing database: %v", err)
		}
	}()

	if err := ensureRootBucketExists(db); err != nil {
		log.Fatalf("create root bucket: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(writer http.ResponseWriter, request *http.Request) {
		switch request.Method {
		case http.MethodPut:
			servePut(db, writer, request)
		case http.MethodGet:
			serveGet(db, writer, request)
		default:
			writer.Header().Set("Allow", "GET, PUT")
			http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	server := &http.Server{Addr: *addr, Handler: logging(mux)}
	go func() {
		log.Printf("listening on %s\n", *addr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
	<-sigc
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
	log.Println("shutdown complete")
}

func ensureRootBucketExists(db *bbolt.DB) error {
	return db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(bucketRoot))
		return err
	})
}

func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s (%s)", r.Method, r.URL.Path, time.Since(start))
	})
}

func servePut(db *bbolt.DB, writer http.ResponseWriter, request *http.Request) {
	if ct := request.Header.Get("Content-Type"); ct != "application/json" {
		writer.Header().Set("X-Warn", "Content-Type should be application/json")
	}

	var req putReq
	if err := decodeJSON(request.Body, &req); err != nil {
		http.Error(writer, fmt.Sprintf("invalid json: %v", err), http.StatusBadRequest)
		return
	}
	if req.Key == "" {
		http.Error(writer, "missing key", http.StatusBadRequest)
		return
	}
	if req.Timestamp <= 0 {
		http.Error(writer, "timestamp must be > 0 (microseconds since epoch)", http.StatusBadRequest)
		return
	}

	err := db.Update(func(tx *bbolt.Tx) error {
		root := tx.Bucket([]byte(bucketRoot))
		if root == nil {
			return fmt.Errorf("root bucket missing")
		}

		bucket, err := root.CreateBucketIfNotExists([]byte(req.Key))
		if err != nil {
			return err
		}

		return bucket.Put(timestampKey(req.Timestamp), []byte(req.Value))
	})
	if err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}

	writer.WriteHeader(http.StatusNoContent)
}

func serveGet(db *bbolt.DB, writer http.ResponseWriter, request *http.Request) {
	if ct := request.Header.Get("Content-Type"); ct != "application/json" {
		writer.Header().Set("X-Warn", "Content-Type should be application/json")
	}

	var req getReq
	if err := decodeJSON(request.Body, &req); err != nil {
		http.Error(writer, fmt.Sprintf("invalid json: %v", err), http.StatusBadRequest)
		return
	}
	if req.Key == "" {
		http.Error(writer, "missing key", http.StatusBadRequest)
		return
	}
	if req.Timestamp <= 0 {
		http.Error(writer, "timestamp must be > 0 (microseconds since epoch)", http.StatusBadRequest)
		return
	}

	var out getResp
	err := db.View(func(tx *bbolt.Tx) error {
		root := tx.Bucket([]byte(bucketRoot))
		if root == nil {
			return fmt.Errorf("root bucket missing")
		}

		bkt := root.Bucket([]byte(req.Key))
		if bkt == nil {
			out.Found = false
			return nil
		}

		c := bkt.Cursor()
		k, v := c.Seek(timestampKey(req.Timestamp))
		if k == nil {
			// Seeked past end; step back to last
			k, v = c.Last()
		} else if bytes.Compare(k, timestampKey(req.Timestamp)) > 0 {
			// Found first ts greater than requested; step back one
			k, v = c.Prev()
		}
		if k == nil {
			out.Found = false
			return nil
		}
		out.Found = true
		out.Value = string(v)
		return nil
	})
	if err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(writer, http.StatusOK, out)
}

func timestampKey(timestamp int64) []byte {
	// big-endian so byte-sorted order == chronological order
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(timestamp))
	return b
}

func decodeJSON(reader io.Reader, v any) error {
	dec := json.NewDecoder(reader)
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func writeJSON(writer http.ResponseWriter, code int, v any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(code)
	if err := json.NewEncoder(writer).Encode(v); err != nil {
		log.Printf("could not encode json: %v", err)
	}
}
