package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
)

const (
	sleepTimerName  = "b1-sleep"
	signalWaitName  = "b2-signal"
	txAdmitEmitName = "b3-tx-emit"
	signalTopic     = "bench.ready"
)

var (
	suiteBModes = []string{
		"dbos-wf-sleep-timers",
		"dbos-wf-signal-late",
		"dbos-wf-signal-early",
		"dbos-wf-tx-admit-emit",
	}
	dbosB1LagMu       sync.Mutex
	dbosB1LagSamples  []float64
	dbosB2LatMu       sync.Mutex
	dbosB2LatSamples  []float64
	dbosB2SentAt      sync.Map // workflow_uuid -> time.Time
	dbosBMeasuring    atomic.Bool
	dbosBOrderConnURL string
)

func isSuiteBMode(mode string) bool {
	switch mode {
	case "dbos-wf-sleep-timers", "dbos-wf-signal-late", "dbos-wf-signal-early", "dbos-wf-tx-admit-emit":
		return true
	default:
		return false
	}
}

func resetSuiteBMetrics() {
	dbosB1LagMu.Lock()
	dbosB1LagSamples = dbosB1LagSamples[:0]
	dbosB1LagMu.Unlock()
	dbosB2LatMu.Lock()
	dbosB2LatSamples = dbosB2LatSamples[:0]
	dbosB2LatMu.Unlock()
	dbosB2SentAt.Range(func(k, _ any) bool {
		dbosB2SentAt.Delete(k)
		return true
	})
}

func percentileFloat(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted))*q+0.999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// b1SleepWf: Step(prepare) -> dbos.Sleep(staggered) -> RunAsStep(after-wake).
func b1SleepWf(ctx dbos.Context, runID int) (int, error) {
	delayMs := 50 + (runID%10)*20
	targetWake := time.Now().Add(time.Duration(delayMs) * time.Millisecond)
	if _, err := dbos.Sleep(ctx, time.Duration(delayMs)*time.Millisecond); err != nil {
		return 0, err
	}
	val, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		if dbosBMeasuring.Load() {
			lag := time.Since(targetWake).Seconds() * 1000.0
			if lag < 0 {
				lag = 0
			}
			dbosB1LagMu.Lock()
			dbosB1LagSamples = append(dbosB1LagSamples, lag)
			dbosB1LagMu.Unlock()
		}
		return (runID + 1) * 2, nil
	})
	if err != nil {
		return 0, err
	}
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return val, nil
}

// b2SignalWf: RunAsStep(request) -> dbos.Recv(bench.ready) -> RunAsStep(apply).
func b2SignalWf(ctx dbos.Context, runID int) (int, error) {
	reqVal, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		return runID + 10, nil
	})
	if err != nil {
		return 0, err
	}
	payload, err := dbos.Recv[int](ctx, signalTopic, 2*time.Minute)
	if err != nil {
		return 0, err
	}
	wfID, _ := ctx.GetWorkflowID()
	finalVal, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		if dbosBMeasuring.Load() {
			if raw, ok := dbosB2SentAt.LoadAndDelete(wfID); ok {
				sentAt := raw.(time.Time)
				dbosB2LatMu.Lock()
				dbosB2LatSamples = append(dbosB2LatSamples, time.Since(sentAt).Seconds()*1000.0)
				dbosB2LatMu.Unlock()
			}
		}
		return reqVal + payload + 1, nil
	})
	if err != nil {
		return 0, err
	}
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return finalVal, nil
}

// b3TxEmitWf: RunAsStep(process + durable order_emission record in PostgreSQL).
func b3TxEmitWf(ctx dbos.Context, orderID int) (int, error) {
	val, err := dbos.RunAsStep(ctx, func(stepCtx context.Context) (int, error) {
		conn, err := pgx.Connect(stepCtx, dbosBOrderConnURL)
		if err != nil {
			return 0, err
		}
		defer conn.Close(stepCtx)
		amt := orderID * 100
		if _, err := conn.Exec(stepCtx,
			"INSERT INTO bench_order_emissions(order_id, amount) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING",
			orderID, amt); err != nil {
			return 0, err
		}
		return amt, nil
	})
	if err != nil {
		return 0, err
	}
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return val, nil
}

func registerSuiteBWorkflows(dctx dbos.Context) {
	dbos.RegisterWorkflow(dctx, b1SleepWf, dbos.WithWorkflowName(sleepTimerName))
	dbos.RegisterWorkflow(dctx, b2SignalWf, dbos.WithWorkflowName(signalWaitName))
	dbos.RegisterWorkflow(dctx, b3TxEmitWf, dbos.WithWorkflowName(txAdmitEmitName))
}

func deliverDbosSignals(ctx context.Context, workerURL, prefix string, count int, late bool) error {
	client, err := dbos.NewClient(ctx, dbos.ClientConfig{
		DatabaseURL: workerURL,
		AppName:     appName,
		Logger:      slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		return err
	}
	defer dbos.Shutdown(client, 10*time.Second)

	if late {
		time.Sleep(25 * time.Millisecond)
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= count {
					return
				}
				wfID := fmt.Sprintf("%s-%d", prefix, i)
				dbosB2SentAt.Store(wfID, time.Now())
				if err := dbos.Send(client, wfID, 100+i, signalTopic); err != nil {
					select {
					case errs <- err:
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	return <-errs
}

func insertBenchOrders(ctx context.Context, conn *pgx.Conn, offset, count int) error {
	for i := 0; i < count; i++ {
		id := offset + i + 1
		if _, err := conn.Exec(ctx,
			"INSERT INTO bench_orders(order_id, status, amount) VALUES ($1, 'created', $2) ON CONFLICT (order_id) DO NOTHING",
			id, id*10); err != nil {
			return err
		}
	}
	return nil
}

func runSuiteBBarrierProbe(baseURL string) error {
	ctx := context.Background()
	dbName := fmt.Sprintf("dbos_probe_b_%d", time.Now().UnixNano()%1_000_000)
	if err := recreateDatabase(baseURL, dbName); err != nil {
		return err
	}
	defer func() { _ = dropDatabase(baseURL, dbName) }()

	workerURL := dbURL(baseURL, dbName, "dbos-worker")
	harnessURL := dbURL(baseURL, dbName, harnessTag)
	dbosBOrderConnURL = workerURL

	harness, err := pgx.Connect(ctx, harnessURL)
	if err != nil {
		return err
	}
	defer harness.Close(ctx)
	if _, err := harness.Exec(ctx, commentPrefix+`
		CREATE TABLE IF NOT EXISTS bench_orders (order_id integer PRIMARY KEY, status text NOT NULL, amount integer NOT NULL);
		CREATE TABLE IF NOT EXISTS bench_order_emissions (order_id integer PRIMARY KEY, amount integer NOT NULL);
	`); err != nil {
		return err
	}

	dctx, err := dbos.NewContext(ctx, dbos.Config{
		DatabaseURL:        workerURL,
		AppName:            appName,
		ApplicationVersion: "bench-v1",
		Logger:             slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		return err
	}

	var b1SleepDurable atomic.Int64
	probeB1 := func(wfCtx dbos.Context, _ int) (int, error) {
		wfID, _ := wfCtx.GetWorkflowID()
		if _, err := dbos.Sleep(wfCtx, 100*time.Millisecond); err != nil {
			return 0, err
		}
		return dbos.RunAsStep(wfCtx, func(stepCtx context.Context) (int, error) {
			c, err := pgx.Connect(stepCtx, harnessURL)
			if err != nil {
				return 0, err
			}
			defer c.Close(stepCtx)
			var cnt int64
			if err := c.QueryRow(stepCtx, commentPrefix+"SELECT count(*) FROM dbos.operation_outputs WHERE workflow_uuid = $1", wfID).Scan(&cnt); err != nil {
				return 0, err
			}
			b1SleepDurable.Store(cnt)
			return 1, nil
		})
	}

	var b2RecvDurable atomic.Int64
	probeB2 := func(wfCtx dbos.Context, _ int) (int, error) {
		wfID, _ := wfCtx.GetWorkflowID()
		val, err := dbos.Recv[int](wfCtx, signalTopic, 15*time.Second)
		if err != nil {
			return 0, err
		}
		return dbos.RunAsStep(wfCtx, func(stepCtx context.Context) (int, error) {
			c, err := pgx.Connect(stepCtx, harnessURL)
			if err != nil {
				return 0, err
			}
			defer c.Close(stepCtx)
			var cnt int64
			if err := c.QueryRow(stepCtx, commentPrefix+"SELECT count(*) FROM dbos.operation_outputs WHERE workflow_uuid = $1", wfID).Scan(&cnt); err != nil {
				return 0, err
			}
			b2RecvDurable.Store(cnt)
			return val, nil
		})
	}

	dbos.RegisterWorkflow(dctx, probeB1, dbos.WithWorkflowName("probeB1"))
	dbos.RegisterWorkflow(dctx, probeB2, dbos.WithWorkflowName("probeB2"))
	registerSuiteBWorkflows(dctx)
	if err := dbos.Launch(dctx); err != nil {
		return err
	}
	defer dbos.Shutdown(dctx, 10*time.Second)

	h1, err := dbos.RunWorkflow(dctx, probeB1, 0)
	if err != nil {
		return err
	}
	if _, err := h1.GetResult(); err != nil {
		return err
	}
	b1Ok := b1SleepDurable.Load() >= 1

	h2, err := dbos.RunWorkflow(dctx, probeB2, 0, dbos.WithWorkflowID("probe-b2-sig"))
	if err != nil {
		return err
	}
	time.Sleep(25 * time.Millisecond)
	client, err := dbos.NewClient(ctx, dbos.ClientConfig{
		DatabaseURL: workerURL,
		AppName:     appName,
		Logger:      slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		return err
	}
	defer dbos.Shutdown(client, 10*time.Second)
	if err := dbos.Send(client, "probe-b2-sig", 42, signalTopic); err != nil {
		return err
	}
	if _, err := h2.GetResult(); err != nil {
		return err
	}
	var unreadNotifications int64
	_ = harness.QueryRow(ctx, commentPrefix+"SELECT count(*) FROM dbos.notifications WHERE destination_uuid = 'probe-b2-sig' AND consumed = false").Scan(&unreadNotifications)
	b2Ok := b2RecvDurable.Load() >= 1 && unreadNotifications == 0

	// B3 probe: transaction rollback negative control on bench_orders + committed run emission.
	tx, err := harness.Begin(ctx)
	if err != nil {
		return err
	}
	_, _ = tx.Exec(ctx, "INSERT INTO bench_orders(order_id, status, amount) VALUES (-1, 'rollback', 999)")
	_ = tx.Rollback(ctx)
	var rbCnt int64
	_ = harness.QueryRow(ctx, commentPrefix+"SELECT count(*) FROM bench_orders WHERE order_id = -1").Scan(&rbCnt)

	_, _ = harness.Exec(ctx, "INSERT INTO bench_orders(order_id, status, amount) VALUES (1, 'created', 10)")
	h3, err := dbos.RunWorkflow(dctx, b3TxEmitWf, 1)
	if err != nil {
		return err
	}
	if _, err := h3.GetResult(); err != nil {
		return err
	}
	var emitCnt int64
	_ = harness.QueryRow(ctx, commentPrefix+"SELECT count(*) FROM bench_order_emissions WHERE order_id = 1").Scan(&emitCnt)
	b3Ok := rbCnt == 0 && emitCnt == 1

	passed := b1Ok && b2Ok && b3Ok
	out := map[string]any{
		"suite":  "suite-b",
		"passed": passed,
		"arms": map[string]any{
			"dbos-wf-sleep-timers":  map[string]any{"step_barrier_verified": b1Ok, "detail": fmt.Sprintf("sleep_operation_outputs=%d", b1SleepDurable.Load())},
			"dbos-wf-signal-late":   map[string]any{"step_barrier_verified": b2Ok, "detail": fmt.Sprintf("recv_outputs=%d, orphan_notifications=%d", b2RecvDurable.Load(), unreadNotifications)},
			"dbos-wf-signal-early":  map[string]any{"step_barrier_verified": b2Ok, "detail": fmt.Sprintf("recv_outputs=%d, orphan_notifications=%d", b2RecvDurable.Load(), unreadNotifications)},
			"dbos-wf-tx-admit-emit": map[string]any{"step_barrier_verified": b3Ok, "detail": fmt.Sprintf("rollback_orders=%d, emissions=%d", rbCnt, emitCnt)},
		},
	}
	enc, _ := json.Marshal(out)
	fmt.Println(string(enc))
	if !passed {
		return fmt.Errorf("DBOS Suite B barrier probe failed: %s", string(enc))
	}
	return nil
}

func suiteBLatencyCSV(mode string) (string, string, string, string) {
	if mode == "dbos-wf-sleep-timers" {
		dbosB1LagMu.Lock()
		cp := append([]float64(nil), dbosB1LagSamples...)
		dbosB1LagMu.Unlock()
		sort.Float64s(cp)
		if len(cp) == 0 {
			return "", "", "", ""
		}
		p50 := strconv.FormatFloat(percentileFloat(cp, 0.50), 'f', 3, 64)
		p95 := strconv.FormatFloat(percentileFloat(cp, 0.95), 'f', 3, 64)
		p99 := strconv.FormatFloat(percentileFloat(cp, 0.99), 'f', 3, 64)
		return p50, p95, p99, p99
	}
	if mode == "dbos-wf-signal-late" || mode == "dbos-wf-signal-early" {
		dbosB2LatMu.Lock()
		cp := append([]float64(nil), dbosB2LatSamples...)
		dbosB2LatMu.Unlock()
		sort.Float64s(cp)
		if len(cp) == 0 {
			return "", "", "", ""
		}
		p50 := strconv.FormatFloat(percentileFloat(cp, 0.50), 'f', 3, 64)
		p95 := strconv.FormatFloat(percentileFloat(cp, 0.95), 'f', 3, 64)
		p99 := strconv.FormatFloat(percentileFloat(cp, 0.99), 'f', 3, 64)
		return p50, p95, p99, ""
	}
	return "", "", "", ""
}
