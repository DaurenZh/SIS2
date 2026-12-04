package database_test

import (
	"context"
	"strings"
	"testing"

	"github.com/DaurenZh/SIS2/internal/database"
	"github.com/DaurenZh/SIS2/internal/testdb"
)

func TestMigrationsRepeatAndRejectChangedHistory(t *testing.T) {
	cfg := testdb.Config(t)
	db, err := database.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := database.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM schema_migrations`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("migration count=%d error=%v", count, err)
	}
	if _, err := db.Exec(`UPDATE schema_migrations SET checksum='changed' WHERE version='002_async_images.sql'`); err != nil {
		t.Fatal(err)
	}
	if err := database.Migrate(context.Background(), db); err == nil || !strings.Contains(err.Error(), "changed after") {
		t.Fatalf("modified migration accepted: %v", err)
	}
}

func TestSchemaRejectsInvalidRows(t *testing.T) {
	db, err := database.Open(context.Background(), testdb.Config(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, query := range []string{
		`INSERT INTO images(image_id,owner_id) VALUES('orphan','missing')`,
		`INSERT INTO images(image_id,owner_id,likes_count) VALUES('negative','owner',-1)`,
		`INSERT INTO images(image_id,owner_id,status) VALUES('state','owner','UNKNOWN')`,
		`INSERT INTO images(image_id,owner_id,status) VALUES('deleted','owner','DELETED')`,
		`INSERT INTO images(image_id,owner_id,status) VALUES('empty-object','owner','READY')`,
		`INSERT INTO idempotency(key,fingerprint,response,expires_at) VALUES('bad',decode('01','hex'),decode('','hex'),now())`,
	} {
		if _, err := db.Exec(query); err == nil {
			t.Fatalf("invalid row accepted: %s", query)
		}
	}
}
