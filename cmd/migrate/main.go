package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := database.Open(ctx, database.Config{URL: os.Getenv("DATABASE_URL"), MaxOpen: 1, MaxIdle: 1})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err := database.Migrate(ctx, db); err != nil {
		log.Fatal(err)
	}
	log.Print("PostgreSQL migrations applied")
}
