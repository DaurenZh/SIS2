package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
	"github.com/DaurenZh/SIS2/internal/jobs"
	"github.com/DaurenZh/SIS2/internal/storage"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	start, cancel := context.WithTimeout(ctx, 30*time.Second)
	db, err := database.Open(start, database.Config{
		URL: os.Getenv("DATABASE_URL"), MaxOpen: 4, MaxIdle: 4,
	})
	if err != nil {
		cancel()
		return err
	}
	defer db.Close()
	err = database.Migrate(start, db)
	cancel()
	if err != nil {
		return err
	}
	var objects storage.Store
	if endpoint := os.Getenv("MINIO_ENDPOINT"); endpoint != "" {
		ssl, err := strconv.ParseBool(env("MINIO_USE_SSL", "false"))
		if err != nil {
			return err
		}
		objects, err = storage.NewMinIO(endpoint, os.Getenv("MINIO_ACCESS_KEY"),
			os.Getenv("MINIO_SECRET_KEY"), os.Getenv("MINIO_BUCKET"), ssl)
		if err != nil {
			return err
		}
	} else {
		objects, err = storage.NewLocal(env("OBJECT_ROOT", "objects"), "")
		if err != nil {
			return err
		}
	}
	var brokers []string
	for _, broker := range strings.Split(os.Getenv("KAFKA_BROKERS"), ",") {
		if address := strings.TrimSpace(broker); address != "" {
			brokers = append(brokers, address)
		}
	}
	cfg := jobs.Config{
		Brokers: brokers, Topic: env("KAFKA_TOPIC", jobs.DefaultTopic),
		Group: env("KAFKA_GROUP", jobs.DefaultGroup),
	}
	log.Printf("image worker: Kafka topic %s, group %s", cfg.Topic, cfg.Group)
	return jobs.Run(ctx, db, objects, cfg)
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
