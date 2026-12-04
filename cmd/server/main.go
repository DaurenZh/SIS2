package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
	"github.com/DaurenZh/SIS2/internal/observability"
	"github.com/DaurenZh/SIS2/internal/service"
	"github.com/DaurenZh/SIS2/internal/storage"
	"github.com/DaurenZh/SIS2/internal/transport"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
func run() error {
	grpcAddr := flag.String("grpc-addr", ":9090", "gRPC address")
	restAddr := flag.String("rest-addr", ":8080", "REST address")
	metricsAddr := flag.String("metrics-addr", "", "optional Prometheus HTTP address, e.g. :9095 (disabled by default)")
	readyFile := flag.String("ready-file", "", "optional PID file written after all listeners bind")
	databaseURL := flag.String("database-url", os.Getenv("DATABASE_URL"), "PostgreSQL URL (defaults to DATABASE_URL)")
	replicaURL := flag.String("replica-database-url", os.Getenv("REPLICA_DATABASE_URL"), "optional PostgreSQL standby for lists that tolerate lag")
	replicaMaxLag := flag.Int64("replica-max-lag-bytes", 1024*1024, "maximum sampled replay lag for standby reads")
	maxOpen := flag.Int("db-max-open", 1, "maximum database connections; baseline is 1")
	maxIdle := flag.Int("db-max-idle", 1, "maximum idle database connections")
	objectRoot := flag.String("objects", "objects", "local object directory if MINIO_ENDPOINT unset")
	faultMethod := flag.String("fault-method", "CreateImage", "operation to inject faults into")
	before := flag.Int64("fail-before", 0, "first N matching calls fail before execution")
	after := flag.Int64("fail-after", 0, "next N matching calls lose their response AFTER commit")
	delay := flag.Duration("delay", 0, "cancellable delay before each matching call")
	readCap := flag.Int("max-read-inflight", 0, "concurrent reads per process, 0 disables the cap")
	writeCap := flag.Int("max-write-inflight", 0, "concurrent mutations per process, 0 disables the cap")
	requestBudget := flag.Duration("request-budget", 0, "server request context budget, 0 disables the cap")
	drainDelay := flag.Duration("drain-delay", 0, "wait for readiness removal before shutting down")
	flag.Parse()
	admission, err := transport.NewAdmission(*readCap, *writeCap, *requestBudget)
	if err != nil {
		return err
	}
	if *drainDelay < 0 || *drainDelay > 20*time.Second {
		return fmt.Errorf("drain delay must be between 0 and 20 seconds")
	}
	startup, cancelStartup := context.WithTimeout(context.Background(), 30*time.Second)
	svc, err := service.NewPostgresServer(startup, database.Config{URL: *databaseURL, MaxOpen: *maxOpen, MaxIdle: *maxIdle})
	cancelStartup()
	if err != nil {
		return err
	}
	defer svc.Close()
	cacheEnabled, err := configureSIS4(svc)
	if err != nil {
		return err
	}
	if *replicaURL != "" {
		replica := database.Config{URL: *replicaURL, MaxOpen: *maxOpen, MaxIdle: *maxIdle}
		if err := svc.EnableReplica(replica, *replicaMaxLag); err != nil {
			return fmt.Errorf("configure replica reads: %w", err)
		}
		log.Print("list reads may use a PostgreSQL replica")
	}
	objects, err := configuredObjectStore(*objectRoot)
	if err != nil {
		return err
	}
	f := &transport.Faults{Method: *faultMethod, Delay: *delay, FailBefore: *before, FailAfter: *after}
	listener, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		return err
	}
	defer listener.Close()
	// Bind every port before declaring startup successful. A busy REST/metrics
	// port must fail the whole process rather than leave a partial deployment.
	restListener, err := net.Listen("tcp", *restAddr)
	if err != nil {
		return fmt.Errorf("bind REST: %w", err)
	}
	defer restListener.Close()
	var metricsListener net.Listener
	if *metricsAddr != "" {
		metricsListener, err = net.Listen("tcp", *metricsAddr)
		if err != nil {
			return fmt.Errorf("bind metrics: %w", err)
		}
		defer metricsListener.Close()
	}
	var metrics *observability.Metrics
	var metricsServer *http.Server
	var serving atomic.Bool
	var restHandler http.Handler = transport.NewRESTHandler(svc, objects, f)
	if *metricsAddr != "" {
		// A separate probe connection avoids queueing behind request traffic.
		probeDB, err := database.NewPool(database.Config{URL: *databaseURL, MaxOpen: 1, MaxIdle: 1})
		if err != nil {
			return err
		}
		defer probeDB.Close()
		metrics = observability.New()
		metrics.TrackPool(svc.PoolStats)
		if cacheEnabled {
			metrics.TrackCache(svc.CacheStats)
		}
		if admission != nil {
			metrics.TrackAdmission(admission.Rejected)
		}
		if *replicaURL != "" {
			metrics.TrackReplica(svc.ReplicaStats)
		}
		restHandler = metrics.HTTP(restHandler)
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", metrics.Handler())
		registerHealth(mux, probeDB, &serving)
		metricsServer = transport.NewHTTPServer(*metricsAddr, mux)
	}
	// Apply admission before the mux and let metrics observe the routed request.
	// Shed requests are counted directly by the admission lanes.
	restHandler = admission.HTTP(restHandler)
	gs := transport.NewGRPCServerWithMetrics(svc, f, metrics, admission)
	hs := transport.NewHTTPServer(*restAddr, restHandler)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errors := make(chan error, 3)
	if metricsServer != nil {
		go func() {
			log.Printf("Prometheus metrics %s/metrics", *metricsAddr)
			errors <- metricsServer.Serve(metricsListener)
		}()
	}
	go func() { log.Printf("gRPC %s (Protobuf)", *grpcAddr); errors <- gs.Serve(listener) }()
	go func() { log.Printf("REST %s (JSON)", *restAddr); errors <- hs.Serve(restListener) }()
	serving.Store(true)
	go func() {
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := svc.PruneIdempotency(ctx); err != nil {
					log.Printf("idempotency cleanup: %v", err)
				}
			}
		}
	}()
	var serveErr error
	if *readyFile != "" {
		// The benchmark uses a fresh directory and checks this exact child PID.
		// A different process serving the same URL cannot satisfy this handshake.
		if err := os.WriteFile(*readyFile, []byte(strconv.Itoa(os.Getpid())+"\n"), 0600); err != nil {
			serveErr = fmt.Errorf("write readiness: %w", err)
		} else {
			defer os.Remove(*readyFile)
		}
	}
	if serveErr == nil {
		select {
		case <-ctx.Done():
		case err := <-errors:
			serveErr = fmt.Errorf("listener stopped unexpectedly: %v", err)
		}
	}
	serving.Store(false)
	if ctx.Err() != nil && *drainDelay > 0 {
		time.Sleep(*drainDelay)
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if metricsServer != nil {
		metricsServer.Shutdown(shutdown)
	}
	hs.Shutdown(shutdown)
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-shutdown.Done():
		gs.Stop()
	}
	return serveErr
}
func configuredObjectStore(root string) (storage.Store, error) {
	if endpoint := os.Getenv("MINIO_ENDPOINT"); endpoint != "" {
		ssl, err := strconv.ParseBool(env("MINIO_USE_SSL", "false"))
		if err != nil {
			return nil, err
		}
		log.Printf("object storage: MinIO at %s, bucket %s", endpoint, os.Getenv("MINIO_BUCKET"))
		objects, err := storage.NewMinIO(endpoint, os.Getenv("MINIO_ACCESS_KEY"), os.Getenv("MINIO_SECRET_KEY"), os.Getenv("MINIO_BUCKET"), ssl)
		if err != nil {
			return nil, err
		}
		if os.Getenv("MINIO_CREATE_BUCKET") == "true" {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := objects.EnsureBucket(ctx); err != nil {
				return nil, err
			}
		}
		return objects, nil
	}
	log.Printf("object storage: local directory %s", root)
	return storage.NewLocal(root, env("PUBLIC_BASE_URL", "http://localhost:8080"))
}
func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
