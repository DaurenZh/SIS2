package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/DaurenZh/SIS2/internal/storage"
	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
)

const (
	DefaultTopic = "sis4-image-jobs-v1"
	DefaultGroup = "sis4-image-workers-v1"
)

type Config struct {
	Brokers []string
	Topic   string
	Group   string
}

// Run keeps the publisher and consumer running independently. A broker outage
// leaves queued jobs in PostgreSQL while the publisher waits to retry.
func Run(ctx context.Context, db *sql.DB, objects storage.Store, cfg Config) error {
	if len(cfg.Brokers) == 0 || cfg.Topic == "" || cfg.Group == "" {
		return fmt.Errorf("Kafka brokers, topic and consumer group are required")
	}
	writer := &kafka.Writer{
		Addr: kafka.TCP(cfg.Brokers...), Topic: cfg.Topic, Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, BatchSize: 1, MaxAttempts: 1,
		ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
	}
	defer writer.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: cfg.Brokers, Topic: cfg.Topic, GroupID: cfg.Group,
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 1 << 20,
		MaxWait: 500 * time.Millisecond,
	})
	defer reader.Close()
	group, work := errgroup.WithContext(ctx)
	group.Go(func() error { return runPublisher(work, db, writer) })
	group.Go(func() error { return consume(work, db, objects, reader) })
	return group.Wait()
}

func consume(ctx context.Context, db *sql.DB, objects storage.Store, reader *kafka.Reader) error {
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			log.Printf("image worker fetch: %v", err)
			if !wait(ctx, time.Second) {
				return nil
			}
			continue
		}
		var job event
		err = json.Unmarshal(message.Value, &job)
		if err != nil || job.Version != 1 || job.ImageID == "" || string(message.Key) != job.ImageID {
			// A malformed record cannot become valid through retry. Report its
			// position and commit it so it does not stall the partition.
			log.Printf("invalid image job at %s/%d offset %d", message.Topic, message.Partition, message.Offset)
		} else if err := process(ctx, db, objects, job.ImageID); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Stop before committing any later offset. The next worker instance
			// retries from the last committed Kafka offset.
			return fmt.Errorf("process image %s: %w", job.ImageID, err)
		}
		commitCtx, cancelCommit := context.WithTimeout(ctx, 5*time.Second)
		err = reader.CommitMessages(commitCtx, message)
		cancelCommit()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("commit image worker offset: %w", err)
		}
	}
	return nil
}
