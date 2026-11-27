// dblab seeds and inspects an explicitly selected, dedicated lab database.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
	"github.com/DaurenZh/SIS2/internal/lab"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
func run() error {
	action := flag.String("action", "inspect", "seed, inspect or plans")
	out := flag.String("out", "sis3/results/baseline", "artifact directory")
	small := flag.Bool("small", false, "small dataset for integration testing only")
	flag.Parse()
	url := os.Getenv("SIS3_DATABASE_URL")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	db, err := database.Open(ctx, database.Config{URL: url, MaxOpen: 1, MaxIdle: 1})
	if err != nil {
		return err
	}
	defer db.Close()
	if err := database.Migrate(ctx, db); err != nil {
		return err
	}
	if err := os.MkdirAll(*out, 0755); err != nil {
		return err
	}
	if *action == "seed" {
		d := lab.DefaultDataset()
		if *small {
			d.Users = 1000
			d.Images = 2000
			d.LargeOwner = 500
			d.Likes = 6000
			d.Comments = 2000
			d.Shares = 200
			d.Replays = 500
		}
		if err := lab.Seed(ctx, db, url, d); err != nil {
			return err
		}
		// Refresh planner statistics and visibility maps before baseline evidence.
		if _, err := db.ExecContext(ctx, `VACUUM (ANALYZE)`); err != nil {
			return err
		}
		if err := lab.SaveJSON(filepath.Join(*out, "dataset.json"), d); err != nil {
			return err
		}
		return nil
	}
	d, err := lab.LoadDataset(ctx, db)
	if err != nil {
		return err
	}
	switch *action {
	case "inspect":
		record, err := lab.Inspect(ctx, db, d)
		if err != nil {
			return err
		}
		return lab.SaveJSON(filepath.Join(*out, "inspection.json"), record)
	case "plans":
		depth := 10000
		if *small {
			depth = 100
		}
		t, err := lab.LoadTargets(ctx, db, depth)
		if err != nil {
			return err
		}
		if err := lab.SaveJSON(filepath.Join(*out, "targets.json"), t); err != nil {
			return err
		}
		return lab.CapturePlans(ctx, db, d, t, filepath.Join(*out, "plans"))
	default:
		return fmt.Errorf("unknown action %q", *action)
	}
}
