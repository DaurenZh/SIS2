package service

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
)

const (
	replicaPollInterval = 500 * time.Millisecond
	replicaCheckTimeout = 200 * time.Millisecond
	replicaMaxSampleAge = 1500 * time.Millisecond
	replicaQueryTimeout = 150 * time.Millisecond
)

type replicaHealth struct {
	checkedAt time.Time
	healthy   bool
	lagBytes  int64
}

type readReplica struct {
	db        *sql.DB
	cancel    context.CancelFunc
	done      chan struct{}
	health    atomic.Pointer[replicaHealth]
	lists     atomic.Uint64
	fallbacks atomic.Uint64
}

type ReplicaStats struct {
	Ready     bool
	LagBytes  int64 // -1 means the latest check could not determine replay lag.
	Lists     uint64
	Fallbacks uint64
}

// EnableReplica opts ListUserImages into reads that may be stale. Call it
// during server startup, before publishing the service to its handlers.
func (s *Server) EnableReplica(cfg database.Config, maxLagBytes int64) error {
	if s.replica != nil {
		return fmt.Errorf("read replica already configured")
	}
	if maxLagBytes < 0 {
		return fmt.Errorf("maximum replica lag must be nonnegative")
	}
	db, err := database.NewPool(cfg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	replica := &readReplica{db: db, cancel: cancel, done: make(chan struct{})}
	replica.health.Store(&replicaHealth{lagBytes: -1})
	s.replica = replica
	go replica.monitor(ctx, s.db, maxLagBytes)
	return nil
}

func (s *Server) ReplicaStats() ReplicaStats {
	replica := s.replica
	if replica == nil {
		return ReplicaStats{LagBytes: -1}
	}
	health := replica.health.Load()
	return ReplicaStats{
		Ready:     health.healthy && time.Since(health.checkedAt) <= replicaMaxSampleAge,
		LagBytes:  health.lagBytes,
		Lists:     replica.lists.Load(),
		Fallbacks: replica.fallbacks.Load(),
	}
}

func (r *readReplica) ready() bool {
	health := r.health.Load()
	return health.healthy && time.Since(health.checkedAt) <= replicaMaxSampleAge
}

func (r *readReplica) monitor(ctx context.Context, primary *sql.DB, maxLagBytes int64) {
	defer close(r.done)
	ticker := time.NewTicker(replicaPollInterval)
	defer ticker.Stop()
	for {
		check, cancel := context.WithTimeout(ctx, replicaCheckTimeout)
		health := r.check(check, primary, maxLagBytes)
		cancel()
		r.health.Store(&health)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *readReplica) check(ctx context.Context, primary *sql.DB, maxLagBytes int64) replicaHealth {
	health := replicaHealth{checkedAt: time.Now(), lagBytes: -1}
	var primaryDB, flushLSN string
	if err := primary.QueryRowContext(ctx, `SELECT current_database(), pg_current_wal_flush_lsn()::text`).Scan(&primaryDB, &flushLSN); err != nil {
		return health
	}
	var replicaDB string
	var replaying bool
	var lag sql.NullInt64
	// Compare the byte positions even when PostgreSQL has had no recent writes.
	// A replay timestamp alone would look old on an idle, caught-up standby.
	err := r.db.QueryRowContext(ctx, `
		SELECT current_database(),
		       CASE WHEN pg_is_in_recovery() THEN
		           pg_get_wal_replay_pause_state() = 'not paused'
		           AND EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE status = 'streaming')
		       ELSE false END,
		       pg_wal_lsn_diff($1::pg_lsn, pg_last_wal_replay_lsn())::bigint
	`, flushLSN).Scan(&replicaDB, &replaying, &lag)
	if err != nil || !lag.Valid {
		return health
	}
	// The replica can advance past the sampled primary position during the check.
	health.lagBytes = max(0, lag.Int64)
	health.healthy = primaryDB == replicaDB && replaying && health.lagBytes <= maxLagBytes
	return health
}
