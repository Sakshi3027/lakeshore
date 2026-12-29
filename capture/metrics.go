package main

import (
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"
)

// Metrics are counters a scraper can read while capture runs. They start at zero with
// every process, so restarts show up as resets, the way Prometheus expects.
type Metrics struct {
	started   time.Time
	txns      atomic.Int64
	changes   atomic.Int64
	skipped   atomic.Int64
	flushes   atomic.Int64
	confirmed atomic.Uint64
	serverEnd atomic.Uint64
}

func (m *Metrics) serve(addr string) {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		behind := int64(m.serverEnd.Load()) - int64(m.confirmed.Load())
		if behind < 0 {
			behind = 0
		}
		fmt.Fprintf(w, "# TYPE lakeshore_capture_transactions_total counter\nlakeshore_capture_transactions_total %d\n", m.txns.Load())
		fmt.Fprintf(w, "# TYPE lakeshore_capture_changes_total counter\nlakeshore_capture_changes_total %d\n", m.changes.Load())
		fmt.Fprintf(w, "# TYPE lakeshore_capture_resent_skipped_total counter\nlakeshore_capture_resent_skipped_total %d\n", m.skipped.Load())
		fmt.Fprintf(w, "# TYPE lakeshore_capture_flushes_total counter\nlakeshore_capture_flushes_total %d\n", m.flushes.Load())
		fmt.Fprintf(w, "# TYPE lakeshore_capture_confirmed_lsn gauge\nlakeshore_capture_confirmed_lsn %d\n", m.confirmed.Load())
		fmt.Fprintf(w, "# TYPE lakeshore_capture_server_wal_end_lsn gauge\nlakeshore_capture_server_wal_end_lsn %d\n", m.serverEnd.Load())
		fmt.Fprintf(w, "# TYPE lakeshore_capture_behind_bytes gauge\nlakeshore_capture_behind_bytes %d\n", behind)
		fmt.Fprintf(w, "# TYPE lakeshore_capture_start_time_seconds gauge\nlakeshore_capture_start_time_seconds %d\n", m.started.Unix())
	})
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Printf("metrics: %v", err)
		}
	}()
}
