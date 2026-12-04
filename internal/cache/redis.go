// Package cache stores short-lived, shared GetImage results in Redis.
package cache

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	DefaultNamespace = "sis4:images:v1"
	DefaultTTL       = 30 * time.Second
	DefaultTimeout   = 20 * time.Millisecond
)

type Config struct {
	URL       string
	Namespace string
	TTL       time.Duration
	Timeout   time.Duration
}

type Redis struct {
	client    *redis.Client
	namespace string
	ttl       time.Duration
	timeout   time.Duration
}

// Open validates configuration and builds the client without a network check.
// Redis can become available after the API has started serving from PostgreSQL.
func Open(cfg Config) (*Redis, error) {
	if cfg.Namespace == "" {
		cfg.Namespace = DefaultNamespace
	}
	if cfg.TTL == 0 {
		cfg.TTL = DefaultTTL
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.TTL < time.Millisecond || cfg.Timeout < time.Millisecond {
		return nil, errors.New("cache TTL and timeout must be at least 1ms")
	}
	options, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, errors.New("invalid Redis URL")
	}
	options.ContextTimeoutEnabled = true
	options.MaxRetries = -1
	options.DialerRetries = 1
	options.DialTimeout = cfg.Timeout
	options.ReadTimeout = cfg.Timeout
	options.WriteTimeout = cfg.Timeout
	options.PoolTimeout = cfg.Timeout
	return &Redis{client: redis.NewClient(options), namespace: cfg.Namespace, ttl: cfg.TTL, timeout: cfg.Timeout}, nil
}

func (r *Redis) key(imageID string) string {
	digest := sha256.Sum256([]byte(imageID))
	return r.namespace + ":" + hex.EncodeToString(digest[:])
}

// The entry starts as a random generation followed by an empty payload. Both
// generation and payload expire together. Install the generation atomically
// before starting the database read, so a later DEL can retire that loader.
var lookupScript = redis.NewScript(`
local value = redis.call('GET', KEYS[1])
local token_size = #ARGV[1]
if not value then
    redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
    return {ARGV[1], ''}
end
return {string.sub(value, 1, token_size), string.sub(value, token_size + 1)}
`)

func (r *Redis) Lookup(ctx context.Context, imageID string) ([]byte, string, error) {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return nil, "", err
	}
	token := hex.EncodeToString(entropy[:])
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	values, err := lookupScript.Run(ctx, r.client, []string{r.key(imageID)}, token, r.ttl.Milliseconds()).StringSlice()
	if err != nil {
		return nil, "", err
	}
	if len(values) != 2 || len(values[0]) != len(token) {
		return nil, "", errors.New("invalid Redis image entry")
	}
	return []byte(values[1]), values[0], nil
}

// Install only into the still-empty generation observed by Lookup. A reader
// cannot refill after invalidation, expiry, eviction, or a competing fill.
var fillScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return 0
end
redis.call('SET', KEYS[1], ARGV[1] .. ARGV[2], 'KEEPTTL')
return 1
`)

func (r *Redis) Fill(ctx context.Context, imageID, generation string, payload []byte) (bool, error) {
	if len(generation) != 32 || len(payload) == 0 {
		return false, errors.New("image cache fill requires a generation and payload")
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	stored, err := fillScript.Run(ctx, r.client, []string{r.key(imageID)}, generation, payload).Int64()
	return stored == 1, err
}

func (r *Redis) Invalidate(ctx context.Context, imageID string) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	return r.client.Del(ctx, r.key(imageID)).Err()
}

func (r *Redis) Close() error { return r.client.Close() }
