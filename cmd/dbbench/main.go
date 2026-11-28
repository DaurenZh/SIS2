// dbbench measures the SIS3 dataset through the real gRPC service. Two labelled
// SQL-only probes separately measure maintenance and partition access patterns.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/DaurenZh/SIS2/internal/client"
	"github.com/DaurenZh/SIS2/internal/database"
	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"github.com/DaurenZh/SIS2/internal/lab"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type poolSample struct {
	WaitCount   int64   `json:"wait_count"`
	WaitSeconds float64 `json:"wait_seconds"`
	Open        int     `json:"open"`
	InUse       int     `json:"in_use"`
	Limit       int     `json:"limit"`
}
type summary struct {
	Requests int     `json:"requests"`
	Errors   int     `json:"errors"`
	P50      float64 `json:"p50_ms"`
	P95      float64 `json:"p95_ms"`
	P99      float64 `json:"p99_ms"`
	Max      float64 `json:"max_ms"`
}
type observation struct {
	duration  time.Duration
	operation string
	err       error
}
type phaseResult struct {
	samples []observation
	elapsed time.Duration
}
type result struct {
	Workload         string             `json:"workload"`
	Layer            string             `json:"layer"`
	RunID            string             `json:"run_id"`
	Started          time.Time          `json:"started_at"`
	DatasetVersion   string             `json:"dataset_version"`
	Concurrency      int                `json:"concurrency"`
	WarmupSeconds    float64            `json:"warmup_seconds"`
	RequestedSeconds float64            `json:"requested_seconds"`
	ElapsedSeconds   float64            `json:"elapsed_seconds"`
	TimeoutSeconds   float64            `json:"timeout_seconds"`
	Attempts         int64              `json:"attempts"`
	Retries          int64              `json:"retries"`
	RPS              float64            `json:"rps"`
	Summary          summary            `json:"summary"`
	Operations       map[string]summary `json:"operations"`
	ErrorCodes       map[string]int     `json:"error_codes"`
	PoolBefore       poolSample         `json:"pool_before"`
	PoolAfter        poolSample         `json:"pool_after"`
	PoolWaitCount    int64              `json:"pool_wait_count"`
	PoolWaitSeconds  float64            `json:"pool_wait_seconds"`
	SampledPeakOpen  int                `json:"sampled_peak_open"`
	SampledPeakInUse int                `json:"sampled_peak_in_use"`
	SamplingErrors   int                `json:"sampling_errors"`
	RowGrowth        map[string]int64   `json:"row_growth_including_warmup"`
	WarmupOperations map[string]summary `json:"warmup_operations"`
}

type benchmark struct {
	db                          *sql.DB
	api                         *client.Client
	dataset                     lab.Dataset
	targets                     lab.Targets
	workload, runID, metricsURL string
	concurrency                 int
	timeout                     time.Duration
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	address := flag.String("grpc-addr", "127.0.0.1:19090", "dedicated benchmark server")
	metrics := flag.String("metrics-url", "http://127.0.0.1:19095/metrics", "same server's pool metrics")
	workload := flag.String("workload", "get", "get, owner-first, owner-deep, mix, create, complete, like-insert, like-hot-duplicate, expiry-candidates or like-probe")
	concurrency := flag.Int("concurrency", 1, "closed-loop workers")
	warmup := flag.Duration("warmup", 10*time.Second, "untimed warmup duration")
	duration := flag.Duration("duration", 30*time.Second, "measurement start window; drain in-flight calls afterwards")
	timeout := flag.Duration("timeout", 2*time.Second, "per-operation timeout; one attempt")
	depth := flag.Int("cursor-depth", 10000, "deep cursor depth; production lab is 10000")
	pool := flag.Int("pool", 1, "pool limit for SQL-only probes; gRPC pool is set on server")
	out := flag.String("out", "trial.json", "result JSON")
	runID := flag.String("run-id", fmt.Sprint("trial-", time.Now().UnixNano()), "unique identity for this clone's writes")
	flag.Parse()
	if *concurrency < 1 || *warmup < 0 || *duration <= 0 || *timeout <= 0 {
		return fmt.Errorf("invalid timing/concurrency configuration")
	}
	valid := map[string]bool{"get": true, "owner-first": true, "owner-deep": true, "mix": true, "create": true, "complete": true, "like-insert": true, "like-hot-duplicate": true, "expiry-candidates": true, "like-probe": true}
	if !valid[*workload] {
		return fmt.Errorf("unknown workload %q", *workload)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	db, err := database.Open(ctx, database.Config{URL: os.Getenv("SIS3_DATABASE_URL"), MaxOpen: *pool, MaxIdle: *pool})
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()
	d, err := lab.LoadDataset(context.Background(), db)
	if err != nil {
		return err
	}
	targets, err := lab.LoadTargets(context.Background(), db, *depth)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(*address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	b := benchmark{db: db, api: client.New(conn, *timeout, 1), dataset: d, targets: targets, workload: *workload, runID: *runID, metricsURL: *metrics, concurrency: *concurrency, timeout: *timeout}
	warm := b.phase(*warmup, "warmup", 0)
	warmStats := summarizeOperations(warm.samples)
	for _, s := range warmStats {
		if s.Errors != 0 {
			return fmt.Errorf("warmup failed; no timed results accepted")
		}
	}
	before, err := b.poolSnapshot()
	if err != nil {
		return err
	}
	result := result{Workload: *workload, Layer: "grpc", RunID: *runID, Started: time.Now().UTC(), DatasetVersion: d.Version, Concurrency: *concurrency, WarmupSeconds: warm.elapsed.Seconds(), RequestedSeconds: duration.Seconds(), TimeoutSeconds: timeout.Seconds(), PoolBefore: before, WarmupOperations: warmStats}
	if b.sqlOnly() {
		result.Layer = "sql"
	}
	b.api.Attempts.Store(0)
	b.api.Retries.Store(0)
	stopSampling, cancelSampling := context.WithCancel(context.Background())
	samples := make(chan []poolSample, 1)
	samplingErrors := make(chan int, 1)
	go b.samplePool(stopSampling, samples, samplingErrors)
	// Separate user rounds avoid reusing likes inserted during warmup. The read
	// trace starts at a fixed index in every trial, independent of run throughput.
	offset := uint64(d.ReadyCount()) * 1000
	if *workload == "complete" {
		// Complete disjoint sets of seeded PENDING images in each phase.
		offset = uint64(d.Images / 40)
	}
	measured := b.phase(*duration, "measured", offset)
	cancelSampling()
	poolSamples := <-samples
	result.SamplingErrors = <-samplingErrors
	after, err := b.poolSnapshot()
	if err != nil {
		return err
	}
	result.PoolAfter = after
	result.PoolWaitCount = after.WaitCount - before.WaitCount
	result.PoolWaitSeconds = after.WaitSeconds - before.WaitSeconds
	for _, s := range append(poolSamples, before, after) {
		if s.Open > result.SampledPeakOpen {
			result.SampledPeakOpen = s.Open
		}
		if s.InUse > result.SampledPeakInUse {
			result.SampledPeakInUse = s.InUse
		}
	}
	result.Summary = summarize(measured.samples)
	result.Operations = summarizeOperations(measured.samples)
	result.ElapsedSeconds = measured.elapsed.Seconds()
	result.RPS = float64(len(measured.samples)) / measured.elapsed.Seconds()
	result.Attempts = b.api.Attempts.Load()
	result.Retries = b.api.Retries.Load()
	if b.sqlOnly() {
		result.Attempts = int64(len(measured.samples))
	}
	result.ErrorCodes = map[string]int{}
	for _, s := range measured.samples {
		if s.err != nil {
			result.ErrorCodes[status.Code(s.err).String()]++
		}
	}
	result.RowGrowth = map[string]int64{}
	if *workload == "complete" {
		var ready int64
		if err := db.QueryRow(`SELECT count(*) FROM images WHERE status='READY'`).Scan(&ready); err != nil {
			return err
		}
		result.RowGrowth["ready_images"] = ready - int64(d.ReadyCount())
	}
	for _, table := range []struct {
		name  string
		count int
	}{{"images", d.Images}, {"likes", d.Likes}, {"comments", d.Comments}, {"share_links", d.Shares}, {"idempotency", d.Replays}} {
		var count int64
		if err := db.QueryRow(`SELECT count(*) FROM ` + table.name).Scan(&count); err != nil {
			return err
		}
		result.RowGrowth[table.name] = count - int64(table.count)
	}
	if err := lab.SaveJSON(*out, result); err != nil {
		return err
	}
	fmt.Printf("%s c=%d: %d calls, p95=%.3f ms p99=%.3f ms, %.1f RPS, %d errors\n", *workload, *concurrency, result.Summary.Requests, result.Summary.P95, result.Summary.P99, result.RPS, result.Summary.Errors)
	if result.Summary.Errors != 0 {
		return fmt.Errorf("trial has errors; see %s", *out)
	}
	return nil
}

func (b *benchmark) sqlOnly() bool {
	return b.workload == "expiry-candidates" || b.workload == "like-probe"
}

func (b *benchmark) request(sequence uint64, phase string) (string, proto.Message, proto.Message) {
	chosen := b.workload
	if chosen == "mix" {
		switch n := sequence % 100; {
		case n < 85:
			chosen = "get"
		case n < 95:
			chosen = "owner-first"
		case n < 98:
			chosen = "like-insert"
		case n < 99:
			chosen = "comment"
		default:
			chosen = "create"
		}
	}
	key := fmt.Sprintf("%s-%s-%d", b.runID, phase, sequence)
	switch chosen {
	case "get":
		return "GetImage", &pb.GetImageRequest{ImageId: lab.ImageID(b.dataset.ReadTarget(sequence))}, &pb.GetImageResponse{}
	case "owner-first":
		owner := 1
		if b.workload == "mix" {
			owner = b.dataset.Owner(b.dataset.ReadTarget(sequence))
		}
		return "ListUserImages", &pb.ListUserImagesRequest{OwnerId: lab.UserID(owner), Limit: 20}, &pb.ListUserImagesResponse{}
	case "owner-deep":
		return "ListUserImages", &pb.ListUserImagesRequest{OwnerId: lab.UserID(1), Limit: 20, Cursor: b.targets.Cursor}, &pb.ListUserImagesResponse{}
	case "complete":
		// Seed places one PENDING image at position 19 in each block of 20.
		image := int(sequence)*20 + 19
		return "CompleteUpload", &pb.CompleteUploadRequest{ImageId: lab.ImageID(image)}, &pb.GetImageResponse{}
	case "like-insert":
		image, user := b.dataset.NewLike(sequence)
		return "LikeImage", &pb.LikeImageRequest{ImageId: lab.ImageID(image), UserId: lab.UserID(user)}, &pb.LikeImageResponse{}
	case "like-hot-duplicate":
		return "LikeImage", &pb.LikeImageRequest{ImageId: lab.ImageID(1), UserId: lab.UserID(b.dataset.LikeUser(1, 0))}, &pb.LikeImageResponse{}
	case "comment":
		return "CreateComment", &pb.CreateCommentRequest{ImageId: lab.ImageID(b.dataset.ReadTarget(sequence)), UserId: lab.UserID(1 + int(sequence%uint64(b.dataset.Users))), Text: strings.Repeat("c", 80), IdempotencyKey: key}, &pb.CreateCommentResponse{}
	default:
		return "CreateImage", &pb.CreateImageRequest{OwnerId: lab.UserID(1 + int(sequence%uint64(b.dataset.Users))), Caption: strings.Repeat("a", 80), IdempotencyKey: key}, &pb.CreateImageResponse{}
	}
}

func (b *benchmark) phase(duration time.Duration, phase string, offset uint64) phaseResult {
	if duration == 0 {
		return phaseResult{}
	}
	var next atomic.Uint64
	parts := make(chan []observation, b.concurrency)
	start := time.Now()
	end := start.Add(duration)
	for worker := 0; worker < b.concurrency; worker++ {
		go func() {
			var observations []observation
			for time.Now().Before(end) {
				sequence := offset + next.Add(1) - 1
				var name string
				var duration time.Duration
				var err error
				if b.sqlOnly() {
					name = b.workload
					began := time.Now()
					err = b.sqlCall()
					duration = time.Since(began)
				} else {
					method, request, response := b.request(sequence, phase)
					name = method
					began := time.Now()
					err = b.api.Call(context.Background(), method, request, response)
					duration = time.Since(began)
				}
				observations = append(observations, observation{duration: duration, operation: name, err: err})
			}
			parts <- observations
		}()
	}
	result := phaseResult{}
	for worker := 0; worker < b.concurrency; worker++ {
		result.samples = append(result.samples, (<-parts)...)
	}
	result.elapsed = time.Since(start)
	return result
}

func (b *benchmark) sqlCall() error {
	ctx, cancel := context.WithTimeout(context.Background(), b.timeout)
	defer cancel()
	if b.workload == "like-probe" {
		var one int
		return b.db.QueryRowContext(ctx, lab.LikeProbe, lab.ImageID(1), lab.UserID(b.dataset.LikeUser(1, 0))).Scan(&one)
	}
	rows, err := b.db.QueryContext(ctx, lab.ExpiryCandidates, b.dataset.Anchor)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var expiry time.Time
		if err := rows.Scan(&key, &expiry); err != nil {
			return err
		}
	}
	return rows.Err()
}

func summarize(samples []observation) summary {
	s := summary{Requests: len(samples)}
	if len(samples) == 0 {
		return s
	}
	times := make([]time.Duration, len(samples))
	for n, o := range samples {
		times[n] = o.duration
		if o.err != nil {
			s.Errors++
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	percentile := func(p float64) float64 {
		return float64(times[int(math.Ceil(p*float64(len(times))))-1]) / float64(time.Millisecond)
	}
	s.P50 = percentile(.5)
	s.P95 = percentile(.95)
	s.P99 = percentile(.99)
	s.Max = percentile(1)
	return s
}
func summarizeOperations(samples []observation) map[string]summary {
	groups := map[string][]observation{}
	for _, s := range samples {
		groups[s.operation] = append(groups[s.operation], s)
	}
	out := map[string]summary{}
	for name, samples := range groups {
		out[name] = summarize(samples)
	}
	return out
}

func (b *benchmark) poolSnapshot() (poolSample, error) {
	if b.sqlOnly() {
		s := b.db.Stats()
		return poolSample{s.WaitCount, s.WaitDuration.Seconds(), s.OpenConnections, s.InUse, s.MaxOpenConnections}, nil
	}
	client := http.Client{Timeout: 2 * time.Second}
	response, err := client.Get(b.metricsURL)
	if err != nil {
		return poolSample{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return poolSample{}, fmt.Errorf("pool metrics HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return poolSample{}, err
	}
	values := map[string]float64{}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && strings.HasPrefix(fields[0], "sis3_db_pool_") {
			v, err := strconv.ParseFloat(fields[1], 64)
			if err != nil {
				return poolSample{}, err
			}
			values[fields[0]] = v
		}
	}
	if len(values) != 5 {
		return poolSample{}, fmt.Errorf("expected five database pool metrics; got %d", len(values))
	}
	return poolSample{int64(values["sis3_db_pool_wait_total"]), values["sis3_db_pool_wait_seconds_total"], int(values["sis3_db_pool_open"]), int(values["sis3_db_pool_in_use"]), int(values["sis3_db_pool_limit"])}, nil
}
func (b *benchmark) samplePool(ctx context.Context, out chan<- []poolSample, errors chan<- int) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var samples []poolSample
	failures := 0
	for {
		select {
		case <-ctx.Done():
			out <- samples
			errors <- failures
			return
		case <-ticker.C:
			s, err := b.poolSnapshot()
			if err != nil {
				failures++
			} else {
				samples = append(samples, s)
			}
		}
	}
}
