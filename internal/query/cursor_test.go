package query_test

import (
	"context"
	"database/sql"
	"slices"
	"testing"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
	"github.com/DaurenZh/SIS2/internal/query"
	"github.com/DaurenZh/SIS2/internal/testdb"
)

// Keep the old predicate here as a comparison oracle while production uses the
// row comparison. Explicit expected IDs also check filtering and strict bounds.
const legacyCursorQuery = `SELECT ` + query.ImageColumns + ` FROM images WHERE owner_id=$1 AND status='READY' AND (created_at < $2 OR (created_at = $2 AND image_id < $3)) ORDER BY created_at DESC, image_id DESC LIMIT $4`

type cursorRow struct {
	ID        string
	CreatedAt time.Time
}

func TestCursorPredicatePreservesPages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := database.Open(ctx, testdb.Config(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO users(user_id,username) VALUES('other-owner','other-owner')`); err != nil {
		t.Fatal(err)
	}
	oldest := time.Date(2026, 11, 1, 12, 0, 0, 123456000, time.UTC)
	middle := oldest.Add(time.Hour)
	newest := middle.Add(time.Hour)
	fixtures := []struct {
		id, owner, status string
		created           time.Time
	}{
		{"img-b", "owner", "READY", middle},
		{"img-a", "owner", "READY", oldest},
		{"img-f", "owner", "READY", newest},
		{"img-pending", "owner", "PENDING", newest},
		{"img-e", "owner", "READY", middle},
		{"img-d", "owner", "READY", oldest},
		{"img-3", "owner", "READY", newest},
		{"img-deleted", "owner", "DELETED", newest},
		{"img-2", "owner", "READY", middle},
		{"img-other", "other-owner", "READY", newest},
	}
	for _, row := range fixtures {
		_, err := db.ExecContext(ctx, `INSERT INTO images(image_id,owner_id,status,created_at,object_key,deleted_at)
            VALUES($1,$2,$3,$4,$5,CASE WHEN $3='DELETED' THEN $4::timestamptz END)`,
			row.id, row.owner, row.status, row.created, "fixture/"+row.id)
		if err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name    string
		created time.Time
		id      string
		want    []string
	}{
		{"before newest", newest.Add(time.Hour), "img-0", []string{"img-f", "img-3", "img-e", "img-b", "img-2", "img-d", "img-a"}},
		{"at newest", newest, "img-f", []string{"img-3", "img-e", "img-b", "img-2", "img-d", "img-a"}},
		{"at tied middle", middle, "img-b", []string{"img-2", "img-d", "img-a"}},
		{"between tied IDs", middle, "img-c", []string{"img-b", "img-2", "img-d", "img-a"}},
		{"at oldest", oldest, "img-a", nil},
		{"beyond oldest", oldest.Add(-time.Hour), "img-z", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacy := cursorPage(t, ctx, db, legacyCursorQuery, tc.created, tc.id, 100)
			current := cursorPage(t, ctx, db, query.ListOwnerImagesCursor, tc.created, tc.id, 100)
			if !slices.EqualFunc(legacy, current, sameCursorRow) {
				t.Fatalf("predicate changed results: legacy=%v current=%v", legacy, current)
			}
			if ids := cursorIDs(current); !slices.Equal(ids, tc.want) {
				t.Fatalf("page IDs=%v; want %v", ids, tc.want)
			}
		})
	}

	// Traverse two rows at a time so a timestamp tie crosses a page boundary.
	// Each returned last row becomes the next exclusive cursor.
	for _, statement := range []string{legacyCursorQuery, query.ListOwnerImagesCursor} {
		created, id := newest.Add(time.Hour), "img-0"
		var got []string
		for pageNumber := 0; ; pageNumber++ {
			if pageNumber > len(fixtures) {
				t.Fatal("pagination failed to advance")
			}
			page := cursorPage(t, ctx, db, statement, created, id, 2)
			if len(page) == 0 {
				break
			}
			got = append(got, cursorIDs(page)...)
			last := page[len(page)-1]
			created, id = last.CreatedAt, last.ID
		}
		if !slices.Equal(got, cases[0].want) {
			t.Fatalf("complete traversal=%v; want %v", got, cases[0].want)
		}
	}
}

func cursorPage(t *testing.T, ctx context.Context, db *sql.DB, statement string, created time.Time, id string, limit int) []cursorRow {
	t.Helper()
	rows, err := db.QueryContext(ctx, statement, "owner", created, id, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []cursorRow
	for rows.Next() {
		var row cursorRow
		var owner, caption, status, objectKey string
		var likes, comments, shares int64
		if err := rows.Scan(&row.ID, &owner, &caption, &status, &likes, &comments, &shares, &objectKey, &row.CreatedAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func cursorIDs(rows []cursorRow) []string {
	ids := make([]string, len(rows))
	for n, row := range rows {
		ids[n] = row.ID
	}
	return ids
}

func sameCursorRow(left, right cursorRow) bool {
	return left.ID == right.ID && left.CreatedAt.Equal(right.CreatedAt)
}
