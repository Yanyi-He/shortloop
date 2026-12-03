//go:build integration

// Package testutil provisions throwaway MySQL databases for integration tests.
// Run `make up` first; tests use the Compose MySQL on 127.0.0.1:13306.
package testutil

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"io/fs"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/objstore"
)

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// MySQL creates a fresh database, applies migrations and drops it when the test ends.
func MySQL(t *testing.T, migrations fs.FS) *sql.DB {
	t.Helper()
	root := env("TEST_MYSQL_ROOT", "root:shortloop-root-dev@tcp(127.0.0.1:13306)/")
	admin, err := sql.Open("mysql", root+"?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.Ping(); err != nil {
		t.Skipf("MySQL not reachable (run `make up`): %v", err)
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	name := "sl_test_" + hex.EncodeToString(b)
	if _, err = admin.Exec("CREATE DATABASE " + name + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"); err != nil {
		t.Fatal(err)
	}
	conn, err := db.Open(root+name+"?parseTime=true&loc=UTC&multiStatements=true&interpolateParams=true", 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close()
		_, _ = admin.Exec("DROP DATABASE " + name)
		admin.Close()
	})
	if err = db.Migrate(context.Background(), conn, migrations); err != nil {
		t.Fatal(err)
	}
	return conn
}

func Redis(t *testing.T) redis.UniversalClient {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: env("TEST_REDIS", "127.0.0.1:16379"), DB: 9})
	if err := c.Ping(context.Background()).Err(); err != nil {
		t.Skipf("Redis not reachable (run `make up`): %v", err)
	}
	c.FlushDB(context.Background())
	t.Cleanup(func() { c.FlushDB(context.Background()); c.Close() })
	return c
}

// Store is an in-memory objstore.Store with S3's multipart semantics, plus counters so
// tests can assert how often storage was touched.
type Store struct {
	mu        sync.Mutex
	objects   map[string]int64
	uploads   map[string]string // upload id → key
	parts     map[string]map[int32]int64
	Completes int
	Delay     time.Duration
}

func NewStore() *Store {
	return &Store{objects: map[string]int64{}, uploads: map[string]string{}, parts: map[string]map[int32]int64{}}
}

func (s *Store) Put(key string, size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = size
}

func (s *Store) PutPart(uploadID string, n int32, size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.parts[uploadID] == nil {
		s.parts[uploadID] = map[int32]int64{}
	}
	s.parts[uploadID][n] = size
}

func (s *Store) BeginMultipart(_ context.Context, key, _ string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := "up-" + key
	s.uploads[id] = key
	return id, nil
}

func (s *Store) PresignPart(_ context.Context, key, uploadID string, n int32, _ time.Duration) (string, error) {
	return "https://objects.test/" + key + "?part=" + string(rune('0'+n)), nil
}

func (s *Store) ListParts(_ context.Context, _, uploadID string) ([]objstore.Part, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []objstore.Part
	for n, size := range s.parts[uploadID] {
		out = append(out, objstore.Part{Number: n, ETag: "etag", Bytes: size})
	}
	return out, nil
}

func (s *Store) CompleteMultipart(_ context.Context, key, uploadID string, _ []objstore.Part) error {
	time.Sleep(s.Delay) // widen race windows
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Completes++
	var total int64
	for _, size := range s.parts[uploadID] {
		total += size
	}
	s.objects[key] = total
	return nil
}

func (s *Store) AbortMultipart(context.Context, string, string) error { return nil }

func (s *Store) Head(_ context.Context, key string) (*objstore.Head, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if size, ok := s.objects[key]; ok {
		return &objstore.Head{Bytes: size, ETag: `"etag"`}, nil
	}
	return nil, nil
}

func (s *Store) PresignGet(_ context.Context, key string, _ time.Duration) (string, error) {
	return "https://objects.test/" + key, nil
}
