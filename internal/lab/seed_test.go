package lab_test

import (
	"context"
	"testing"

	"github.com/DaurenZh/SIS2/internal/database"
	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"github.com/DaurenZh/SIS2/internal/lab"
	"github.com/DaurenZh/SIS2/internal/service"
	"github.com/DaurenZh/SIS2/internal/testdb"
)

func TestSeedCountsCountersReplayAndPlans(t *testing.T) {
	cfg := testdb.Config(t)
	ctx := context.Background()
	db, err := database.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`DELETE FROM users WHERE user_id='owner'`); err != nil {
		t.Fatal(err)
	}
	d := lab.DefaultDataset()
	d.Users = 1000
	d.Images = 2000
	d.LargeOwner = 500
	d.Likes = 6000
	d.Comments = 2000
	d.Shares = 200
	d.Replays = 500
	if err := lab.Seed(ctx, db, cfg.URL, d); err != nil {
		t.Fatal(err)
	}
	if _, err := lab.Inspect(ctx, db, d); err != nil {
		t.Fatal(err)
	}
	if err := lab.Seed(ctx, db, cfg.URL, d); err == nil {
		t.Fatal("populated database was accepted for seeding")
	}
	s, err := service.NewPostgresServer(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r := &pb.CreateImageRequest{IdempotencyKey: "seed-key-1", OwnerId: lab.UserID(1), Caption: d.Caption(1), ObjectKey: d.ObjectKey(1)}
	replay, err := s.CreateImage(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if replay.Image.ImageId != lab.ImageID(1) {
		t.Fatalf("invalid replay fixture: %v", replay)
	}
	targets, err := lab.LoadTargets(ctx, db, 100)
	if err != nil {
		t.Fatal(err)
	}
	page, err := s.ListUserImages(ctx, &pb.ListUserImagesRequest{OwnerId: lab.UserID(1), Cursor: targets.Cursor, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 20 {
		t.Fatalf("bad deep cursor: %d items", len(page.Items))
	}
	if err := lab.CapturePlans(ctx, db, d, targets, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	// The DELETE plan was rolled back; no seeded replay records were lost.
	if _, err := lab.Inspect(ctx, db, d); err != nil {
		t.Fatal(err)
	}
}

func TestFreshLikePairsAndTrafficSkew(t *testing.T) {
	d := lab.DefaultDataset()
	pairs := make(map[[2]int]bool)
	hot := 0
	for n := uint64(0); n < 10000; n++ {
		image, user := d.NewLike(n)
		pair := [2]int{image, user}
		if pairs[pair] {
			t.Fatal("duplicate new-like pair")
		}
		pairs[pair] = true
		ordinal := d.ReadyOrdinal(image)
		for round := 0; round < 4; round++ {
			if user == d.LikeUser(ordinal, round) {
				t.Fatal("new like repeats a seed pair")
			}
		}
		if d.ReadyOrdinal(d.ReadTarget(n)) <= d.ReadyCount()/5 {
			hot++
		}
	}
	if hot != 8000 {
		t.Fatalf("hot requests=%d; want 8000", hot)
	}
}
