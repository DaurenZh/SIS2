package main

import (
	"context"
	"database/sql"
	"net/http"
	"sync/atomic"
	"time"
)

func registerHealth(mux *http.ServeMux, probeDB *sql.DB, serving *atomic.Bool) {
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !serving.Load() {
			http.Error(w, "service is starting or draining", http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 250*time.Millisecond)
		defer cancel()
		if err := probeDB.PingContext(ctx); err != nil {
			http.Error(w, "primary database is unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
