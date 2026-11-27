// Package testdb gives each integration test an isolated PostgreSQL schema.
// It never drops the caller's database or uses production DATABASE_URL.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
)

func Config(t *testing.T) database.Config {
	t.Helper()
	raw := os.Getenv("SIS3_TEST_DATABASE_URL")
	if raw == "" {
		t.Skip("PostgreSQL integration test: set SIS3_TEST_DATABASE_URL (see README)")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("SIS3_TEST_DATABASE_URL must be a PostgreSQL URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := database.Open(ctx, database.Config{URL: raw, MaxOpen: 1, MaxIdle: 1})
	if err != nil {
		t.Fatal(err)
	}
	var random [12]byte
	if _, err := rand.Read(random[:]); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	// Only a fixed prefix and hex digits enter this SQL identifier.
	schema := "test_" + hex.EncodeToString(random[:])
	if _, err := admin.ExecContext(ctx, `CREATE SCHEMA `+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Error(err)
		}
		admin.Close()
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	cfg := database.Config{URL: u.String(), MaxOpen: 8, MaxIdle: 8}
	db, err := database.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := database.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	// Legacy protocol tests deliberately use this known owner ID. It is now a
	// real FK target; production callers must create users through the API.
	if _, err := db.ExecContext(ctx, `INSERT INTO users(user_id,username) VALUES('owner','test-owner')`); err != nil {
		t.Fatal(err)
	}
	return cfg
}
