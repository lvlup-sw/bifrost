package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
)

// The paced-latency workload, matching Shared/BenchLatency.cs: an open-loop producer offers jobs at a fixed rate,
// waking every 5 ms and enqueuing every job that has come due, and each job's latency counts from its due time.

func latencyRates() []int {
	spec := os.Getenv("BENCH_LATENCY_RATES")
	if spec == "" {
		spec = "100,1000,4000"
	}
	var rates []int
	for _, r := range strings.Split(spec, ",") {
		if strings.TrimSpace(r) != "" {
			rates = append(rates, mustAtoi(r))
		}
	}
	return rates
}

func envSeconds(name string, fallback float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(name), 64); err == nil {
		return v
	}
	return fallback
}

// runLatency offers rate jobs per second to the dbos-default queue through the official client (16 concurrent
// enqueues per wake) and writes each job's due-to-SUCCESS latency from dbos.workflow_status.updated_at.
func runLatency(ctx context.Context, workerURL string, harness *pgx.Conn, rate int) error {
	ramp := int(math.Round(float64(rate) * envSeconds("BENCH_LATENCY_RAMP_S", 3)))
	total := int(math.Round(float64(rate) * (envSeconds("BENCH_LATENCY_RAMP_S", 3) + envSeconds("BENCH_LATENCY_SECONDS", 20))))
	client, err := dbos.NewClient(ctx, dbos.ClientConfig{
		DatabaseURL: workerURL,
		AppName:     appName,
		Logger:      slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		return err
	}
	defer dbos.Shutdown(client, 10*time.Second)

	handled.Store(0)
	start := time.Now()
	sent := 0
	for sent < total {
		due := min(total, int(math.Floor(time.Since(start).Seconds()*float64(rate)))+1)
		if due > sent {
			if err := enqueueRange(client, sent, due); err != nil {
				return err
			}
			sent = due
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := waitSucceeded(ctx, harness, "lat-%", workflowName, total, 10*time.Minute); err != nil {
		return err
	}

	completeMs := make([]int64, total)
	rows, err := harness.Query(ctx, commentPrefix+`SELECT workflow_uuid, updated_at FROM dbos.workflow_status WHERE workflow_uuid LIKE 'lat-%' AND status = 'SUCCESS'`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id string
		var updated int64
		if err := rows.Scan(&id, &updated); err != nil {
			return err
		}
		if i, err := strconv.Atoi(strings.TrimPrefix(id, "lat-")); err == nil && i < total {
			completeMs[i] = updated
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}

	dir := os.Getenv("BENCH_LATENCY_DIR")
	if dir == "" {
		dir = "."
	}
	round := os.Getenv("BENCH_ROUND")
	if round == "" {
		round = "1"
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, fmt.Sprintf("DBOS__dbos-latency__%d__r%s.csv", rate, round)))
	if err != nil {
		return err
	}
	defer f.Close()
	fmt.Fprintln(f, "job,handler_ms,complete_ms")
	startNs := start.UnixNano()
	for i := ramp; i < total; i++ {
		dueNs := startNs + int64(float64(i)*1e9/float64(rate))
		complete := ""
		if completeMs[i] > 0 {
			complete = fmt.Sprintf("%.3f", float64(completeMs[i]*1_000_000-dueNs)/1e6)
		}
		fmt.Fprintf(f, "%d,,%s\n", i, complete)
	}
	return nil
}

func enqueueRange(client dbos.Client, first, end int) error {
	var wg sync.WaitGroup
	errs := make(chan error, end-first)
	work := make(chan int, end-first)
	for i := first; i < end; i++ {
		work <- i
	}
	close(work)
	for w := 0; w < min(16, end-first); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				if _, err := dbos.Enqueue[int](client, queueName, workflowName, i,
					dbos.WithEnqueueWorkflowID(fmt.Sprintf("lat-%d", i)),
					dbos.WithEnqueueApplicationVersion("bench-v1")); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	return <-errs
}
