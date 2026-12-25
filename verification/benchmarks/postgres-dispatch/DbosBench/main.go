// Command dbosbench measures DBOS Transact (official Go SDK) durable queue
// drains against the same PostgreSQL 16 container, cell protocol and counters
// the Bifrost, TickerQ and Hangfire arms use in compare.py.
//
// DBOS has no official .NET SDK, so this arm runs in a Go 1.26+ process instead
// of the .NET 10 worker host the other PostgreSQL arms use. Each cell:
//
//  1. creates a fresh database,
//  2. launches one DBOS executor (migrations, queue registration) and drains a
//     200-workflow warmup through the same queue configuration,
//  3. preloads N ENQUEUED workflows through the official DBOS client onto a
//     parked queue no executor polls,
//  4. runs VACUUM ANALYZE, forces a CHECKPOINT, resets pg_stat_statements and
//     reads counters,
//  5. moves the backlog onto the bench queue in one committed UPDATE, starting
//     the clock at that commit, and stops it once every workflow is durably
//     SUCCESS in dbos.workflow_status,
//  6. shuts DBOS down and reads counters again.
//
// The executor is running and warm when the clock starts, the same contract the
// Bifrost hosted, TickerQ and Hangfire arms use. Its pgx pool is sized to 128
// connections, the pool the .NET arms get (the SDK default is 20).
//
// Usage:
//
//	dbosbench <postgres-base-url> <modes|all> <depths> [out.csv]
//
// where postgres-base-url is postgres://user:password@host:port (no database).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
)

const (
	harnessTag    = "comparison-harness"
	commentPrefix = "/* " + harnessTag + " */ "
	appName       = "dbos-bench"
	queueName     = "bench"
	parkedQueue   = "parked"
	workflowName  = "noop"
	stepsName     = "steps3"
	workflowSteps = 3
	warmupJobs    = 200
	keyCount      = 8
	sdkVersion    = "dbos-transact-golang v1.10.0"
)

// allModes lists the arms in output order.
var allModes = []string{"dbos-default", "dbos-local-w4", "dbos-local-w32", "dbos-keyed-local", "dbos-keyed-poll10", "dbos-keyed", "dbos-workflow", "dbos-latency"}
var suiteAModes = []string{"dbos-wf-fork4", "dbos-wf-branch-loop", "dbos-wf-saga-0", "dbos-wf-saga-retry", "dbos-wf-saga-compensate"}

// queueOptions maps a mode to its DBOS queue configuration.
//
//   - dbos-default: RegisterQueue with no options (unbounded dequeue, 1 s base polling).
//   - dbos-local-w4, dbos-local-w32: per-executor WithWorkerConcurrency(4 / 32), 10 ms
//     polling, for the matched in-flight comparison.
//   - dbos-keyed: 8 partition keys, WithGlobalConcurrency(128) + WithPartitionConcurrency(32),
//     enforced in PostgreSQL across executors (the guarantee Bifrost Keyed* gives),
//     with the default 1 s base polling interval.
//   - dbos-keyed-poll10: dbos-keyed with WithQueueBasePollingInterval(10 ms).
//   - dbos-keyed-local: per-executor caps WithWorkerConcurrency(128) +
//     WithPartitionWorkerConcurrency(32), 10 ms polling. Cheaper (READ COMMITTED +
//     SKIP LOCKED dequeue) but the caps hold only inside one process.
//   - dbos-workflow: dbos-default's queue, running a workflow of three durable steps (RunAsStep) per run.
func queueOptions(mode string) ([]dbos.QueueOption, bool) {
	switch mode {
	case "dbos-default", "dbos-workflow", "dbos-latency",
		"dbos-wf-fork4", "dbos-wf-branch-loop", "dbos-wf-saga-0", "dbos-wf-saga-retry", "dbos-wf-saga-compensate",
		"dbos-wf-sleep-timers", "dbos-wf-signal-late", "dbos-wf-signal-early", "dbos-wf-tx-admit-emit":
		return nil, false
	case "dbos-local-w4":
		return []dbos.QueueOption{dbos.WithWorkerConcurrency(4), dbos.WithQueueBasePollingInterval(10 * time.Millisecond)}, false
	case "dbos-local-w32":
		return []dbos.QueueOption{dbos.WithWorkerConcurrency(32), dbos.WithQueueBasePollingInterval(10 * time.Millisecond)}, false
	case "dbos-keyed":
		return []dbos.QueueOption{dbos.WithGlobalConcurrency(128), dbos.WithPartitionConcurrency(32)}, true
	case "dbos-keyed-poll10":
		return []dbos.QueueOption{
			dbos.WithGlobalConcurrency(128),
			dbos.WithPartitionConcurrency(32),
			dbos.WithQueueBasePollingInterval(10 * time.Millisecond),
		}, true
	case "dbos-keyed-local":
		return []dbos.QueueOption{
			dbos.WithWorkerConcurrency(128),
			dbos.WithPartitionWorkerConcurrency(32),
			dbos.WithQueueBasePollingInterval(10 * time.Millisecond),
		}, true
	default:
		panic("unknown mode " + mode)
	}
}

var (
	handled      atomic.Int64
	lastHandleNs atomic.Int64
	clockStart   time.Time
)

// noop is the benchmark workflow: no steps, no I/O. DBOS still records the
// claim (ENQUEUED -> PENDING) and the terminal SUCCESS + output durably.
func noop(_ dbos.Context, _ int) (int, error) {
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return 0, nil
}

// steps3 is the workflow workload: three sequential durable steps, each checkpointed in dbos.operation_outputs before
// the next runs, then the terminal SUCCESS. The steps do no work, so only the engine is timed.
func steps3(ctx dbos.Context, input int) (int, error) {
	total := 0
	for i := 0; i < workflowSteps; i++ {
		v, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) { return input + i, nil })
		if err != nil {
			return 0, err
		}
		total += v
	}
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return total, nil
}

// workflowFor names the registered workflow a mode enqueues.
func workflowFor(mode string) string {
	switch mode {
	case "dbos-workflow":
		return stepsName
	case "dbos-wf-fork4":
		return fork4Name
	case "dbos-wf-branch-loop":
		return branchLoopName
	case "dbos-wf-saga-0":
		return saga0Name
	case "dbos-wf-saga-retry":
		return sagaRetryName
	case "dbos-wf-saga-compensate":
		return sagaCompName
	case "dbos-wf-sleep-timers":
		return sleepTimerName
	case "dbos-wf-signal-late", "dbos-wf-signal-early":
		return signalWaitName
	case "dbos-wf-tx-admit-emit":
		return txAdmitEmitName
	default:
		return workflowName
	}
}

func main() {
	if len(os.Args) > 2 && os.Args[1] == "--barrier-probe" {
		if err := runBarrierProbe(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "barrier probe failed:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 2 && os.Args[1] == "--barrier-probe-suite-a" {
		if err := runSuiteABarrierProbe(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "suite-a barrier probe failed:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 2 && os.Args[1] == "--barrier-probe-suite-b" {
		if err := runSuiteBBarrierProbe(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "suite-b barrier probe failed:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 2 && os.Args[1] == "--barrier-probe-suite-c" {
		if err := runSuiteCBarrierProbe(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "suite-c barrier probe failed:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "--child" {
		if err := runChild(os.Args[2], os.Args[3], os.Args[4], mustAtoi(os.Args[5])); err != nil {
			fmt.Fprintln(os.Stderr, "child failed:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) < 4 {
		fmt.Fprintln(os.Stderr, "usage: dbosbench <postgres-base-url> <modes|all> <depths> [out.csv]")
		os.Exit(2)
	}
	if err := runSuite(os.Args[1], os.Args[2], os.Args[3], optionalArg(4)); err != nil {
		fmt.Fprintln(os.Stderr, "dbosbench failed:", err)
		os.Exit(1)
	}
}

func runBarrierProbe(baseURL string) error {
	ctx := context.Background()
	dbName := fmt.Sprintf("dbos_probe_%d", time.Now().UnixNano()%1_000_000)
	if err := recreateDatabase(baseURL, dbName); err != nil {
		return err
	}
	defer func() { _ = dropDatabase(baseURL, dbName) }()

	workerURL := dbURL(baseURL, dbName, "dbos-worker")
	harnessURL := dbURL(baseURL, dbName, harnessTag)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	dctx, err := dbos.NewContext(ctx, dbos.Config{
		DatabaseURL:        workerURL,
		AppName:            appName,
		ApplicationVersion: "bench-v1",
		Logger:             logger,
	})
	if err != nil {
		return err
	}

	probeWf := func(wfCtx dbos.Context, _ int) (bool, error) {
		wfID, err := wfCtx.GetWorkflowID()
		if err != nil {
			return false, err
		}
		if _, err := dbos.RunAsStep(wfCtx, func(context.Context) (string, error) {
			return "step0-done", nil
		}); err != nil {
			return false, err
		}
		return dbos.RunAsStep(wfCtx, func(stepCtx context.Context) (bool, error) {
			conn, err := pgx.Connect(stepCtx, harnessURL)
			if err != nil {
				return false, err
			}
			defer conn.Close(stepCtx)
			var cnt int64
			if err := conn.QueryRow(stepCtx, commentPrefix+"SELECT count(1) FROM dbos.operation_outputs WHERE workflow_uuid = $1", wfID).Scan(&cnt); err != nil {
				return false, err
			}
			return cnt >= 1, nil
		})
	}
	dbos.RegisterWorkflow(dctx, probeWf, dbos.WithWorkflowName("barrierProbe"))
	if err := dbos.Launch(dctx); err != nil {
		return err
	}
	defer dbos.Shutdown(dctx, 10*time.Second)

	handle, err := dbos.RunWorkflow(dctx, probeWf, 0)
	if err != nil {
		return err
	}
	verified, err := handle.GetResult()
	if err != nil {
		return err
	}
	out, _ := json.Marshal(map[string]any{
		"arm":                   "dbos-workflow",
		"step_barrier_verified": verified,
		"worker_cpus":           runtime.GOMAXPROCS(0),
		"log_mode":              "error",
		"detail":                fmt.Sprintf("dbos.operation_outputs visible before step1: %v", verified),
	})
	fmt.Println(string(out))
	if !verified {
		return fmt.Errorf("dbos step0 was not durably committed in dbos.operation_outputs before step1 ran")
	}
	return nil
}

func optionalArg(i int) string {
	if len(os.Args) > i {
		return os.Args[i]
	}
	return ""
}

func mustAtoi(s string) int {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		panic(err)
	}
	return n
}

func runSuite(baseURL, modeFilter, depthsCSV, outPath string) error {
	var modes []string
	requested := strings.Split(modeFilter, ",")
	for _, m := range allModes {
		if (strings.EqualFold(modeFilter, "all") && m != "dbos-latency") || containsFold(requested, m) {
			modes = append(modes, m)
		}
	}
	for _, m := range suiteAModes {
		if strings.EqualFold(modeFilter, "suite-a") || containsFold(requested, m) {
			modes = append(modes, m)
		}
	}
	hasSuiteB := false
	for _, m := range suiteBModes {
		if strings.EqualFold(modeFilter, "suite-b") || containsFold(requested, m) {
			modes = append(modes, m)
			hasSuiteB = true
		}
	}
	suiteCModes := []string{"dbos-c1-partitioned-noisy-neighbor", "dbos-wf-payload-io-matrix"}
	var selectedC []string
	for _, m := range suiteCModes {
		if strings.EqualFold(modeFilter, "suite-c") || containsFold(requested, m) {
			selectedC = append(selectedC, m)
		}
	}
	var depths []int
	for _, d := range strings.Split(depthsCSV, ",") {
		if strings.TrimSpace(d) != "" {
			depths = append(depths, mustAtoi(d))
		}
	}
	if len(selectedC) > 0 && len(modes) == 0 {
		return runSuiteCSuite(baseURL, selectedC, depths, outPath)
	}

	var out io.Writer = os.Stdout
	if outPath != "" {
		f, err := os.Create(outPath)
		if err != nil {
			return err
		}
		defer f.Close()
		out = io.MultiWriter(os.Stdout, f)
	}
	if hasSuiteB {
		fmt.Fprintln(out, "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows,p50_ms,p95_ms,p99_ms,wake_lag_p99_ms")
	} else {
		fmt.Fprintln(out, "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows")
	}

	self, err := os.Executable()
	if err != nil {
		return err
	}
	seq := 0
	for _, mode := range modes {
		cells := depths
		if mode == "dbos-latency" {
			// A latency cell runs once per offered rate, passed in place of the depth; it writes per-job rows only.
			cells = latencyRates()
		}
		for _, jobs := range cells {
			seq++
			dbName := fmt.Sprintf("dbb_%s_%d_%d", strings.ReplaceAll(mode, "-", "_"), jobs, seq)
			if err := recreateDatabase(baseURL, dbName); err != nil {
				return err
			}
			cmd := exec.Command(self, "--child", baseURL, dbName, mode, strconv.Itoa(jobs))
			cmd.Stderr = os.Stderr
			stdout, err := cmd.Output()
			dropErr := dropDatabase(baseURL, dbName)
			if err != nil {
				return fmt.Errorf("cell %s/%d: %w\n%s", mode, jobs, err, stdout)
			}
			if dropErr != nil {
				return dropErr
			}
			if mode == "dbos-latency" {
				continue
			}
			row, err := taggedLine(string(stdout), "ROW:")
			if err != nil {
				return err
			}
			fmt.Fprintln(out, row)
		}
	}
	return nil
}

func containsFold(list []string, v string) bool {
	for _, s := range list {
		if strings.EqualFold(strings.TrimSpace(s), v) {
			return true
		}
	}
	return false
}

func taggedLine(output, prefix string) (string, error) {
	sc := bufio.NewScanner(strings.NewReader(output))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix), nil
		}
	}
	return "", fmt.Errorf("missing %q in output:\n%s", prefix, output)
}

func dbURL(baseURL, dbName, application string) string {
	url := fmt.Sprintf("%s/%s?application_name=%s", strings.TrimRight(baseURL, "/"), dbName, application)
	if application == harnessTag {
		// PG 18+ strips SQL comments from pg_stat_statements.query, so disable tracking on harness sessions directly.
		url += "&options=-c%20pg_stat_statements.track%3Dnone"
	}
	return url
}

// workerPoolConns matches the Maximum Pool Size the .NET arms' worker connections use.
const workerPoolConns = 128

func newDBOS(ctx context.Context, url, mode string) (dbos.Context, dbos.Queue, error) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	dctx, err := dbos.NewContext(ctx, dbos.Config{
		DatabaseURL:        url,
		AppName:            appName,
		ApplicationVersion: "bench-v1",
		Logger:             logger,
	})
	if err != nil {
		return nil, nil, err
	}
	dbos.RegisterWorkflow(dctx, noop, dbos.WithWorkflowName(workflowName))
	dbos.RegisterWorkflow(dctx, steps3, dbos.WithWorkflowName(stepsName))
	registerSuiteAWorkflows(dctx)
	registerSuiteBWorkflows(dctx)
	opts, _ := queueOptions(mode)
	opts = append(opts, dbos.WithQueueOnConflict(dbos.QueueConflictAlwaysUpdate))
	q, err := dbos.RegisterQueue(dctx, queueName, opts...)
	if err != nil {
		return nil, nil, err
	}
	activeQueue = q
	return dctx, q, nil
}

func runChild(baseURL, dbName, mode string, jobs int) error {
	ctx := context.Background()
	workerURL := dbURL(baseURL, dbName, "dbos-worker")
	harnessURL := dbURL(baseURL, dbName, harnessTag)
	monitorURL := dbURL(baseURL, "postgres", harnessTag)
	_, keyed := queueOptions(mode)

	harness, err := pgx.Connect(ctx, harnessURL)
	if err != nil {
		return err
	}
	defer harness.Close(ctx)

	if mode == "dbos-wf-tx-admit-emit" {
		dbosBOrderConnURL = workerURL
		if _, err := harness.Exec(ctx, commentPrefix+`
			CREATE TABLE IF NOT EXISTS bench_orders (order_id integer PRIMARY KEY, status text NOT NULL, amount integer NOT NULL);
			CREATE TABLE IF NOT EXISTS bench_order_emissions (order_id integer PRIMARY KEY, amount integer NOT NULL);
		`); err != nil {
			return err
		}
	}

	// One executor for the whole cell: migrations, queue registration, application
	// version, plan caches and the warm pool all carry into the measured drain.
	worker, _, err := newDBOS(ctx, fmt.Sprintf("%s&pool_max_conns=%d", workerURL, workerPoolConns), mode)
	if err != nil {
		return err
	}
	clockStart = time.Now()
	if err := dbos.Launch(worker); err != nil {
		return fmt.Errorf("launch: %w", err)
	}
	warmup := warmupJobs
	if isSuiteAMode(mode) || isSuiteBMode(mode) {
		warmup = 32
	}
	dbosBMeasuring.Store(false)
	resetSuiteBMetrics()
	if mode == "dbos-wf-tx-admit-emit" {
		if err := insertBenchOrders(ctx, harness, 1_000_000, warmup); err != nil {
			return fmt.Errorf("warmup orders: %w", err)
		}
	}
	if err := preload(ctx, workerURL, "warm", queueName, workflowFor(mode), warmup, keyed); err != nil {
		return fmt.Errorf("warmup preload: %w", err)
	}
	if mode == "dbos-wf-signal-late" || mode == "dbos-wf-signal-early" {
		if err := deliverDbosSignals(ctx, workerURL, "warm", warmup, mode == "dbos-wf-signal-late"); err != nil {
			return fmt.Errorf("warmup signals: %w", err)
		}
	}
	if err := waitSucceeded(ctx, harness, "warm-%", workflowFor(mode), warmup, 3*time.Minute); err != nil {
		return fmt.Errorf("warmup drain: %w", err)
	}

	if mode == "dbos-latency" {
		err := runLatency(ctx, workerURL, harness, jobs)
		if shutdownErr := dbos.Shutdown(worker, 10*time.Second); err == nil && shutdownErr != nil {
			err = shutdownErr
		}
		return err
	}

	liveWorkflow := mode == "dbos-workflow" || isSuiteAMode(mode) || isSuiteBMode(mode)
	if !liveWorkflow {
		// Preload the measured backlog through the official client onto a queue no
		// executor polls (outside the window).
		if err := preload(ctx, workerURL, "job", parkedQueue, workflowFor(mode), jobs, keyed); err != nil {
			return fmt.Errorf("preload: %w", err)
		}
		if n, err := countStatus(ctx, harness, "job-%", "ENQUEUED"); err != nil || n != int64(jobs) {
			return fmt.Errorf("expected %d ENQUEUED, got %d (%v)", jobs, n, err)
		}
	}
	if _, err := harness.Exec(ctx, commentPrefix+"VACUUM ANALYZE"); err != nil {
		return err
	}
	time.Sleep(1200 * time.Millisecond)

	monitor, err := pgx.Connect(ctx, monitorURL)
	if err != nil {
		return err
	}
	defer monitor.Close(ctx)
	if _, err := monitor.Exec(ctx, "CHECKPOINT"); err != nil {
		return err
	}
	if _, err := monitor.Exec(ctx, "SELECT pg_stat_statements_reset()"); err != nil {
		return err
	}
	before, err := readCounters(ctx, monitor, dbName)
	if err != nil {
		return err
	}
	cpuBefore, err := readCPU(ctx, monitor)
	if err != nil {
		return err
	}

	handled.Store(0)
	lastHandleNs.Store(0)
	resetSuiteBMetrics()
	dbosBMeasuring.Store(true)
	if liveWorkflow {
		clockStart = time.Now()
		if mode == "dbos-wf-tx-admit-emit" {
			if err := insertBenchOrders(ctx, harness, 0, jobs); err != nil {
				return fmt.Errorf("measured orders: %w", err)
			}
		}
		if err := preload(ctx, workerURL, "job", queueName, workflowFor(mode), jobs, keyed); err != nil {
			return fmt.Errorf("live workflow submit: %w", err)
		}
		if mode == "dbos-wf-signal-late" || mode == "dbos-wf-signal-early" {
			if err := deliverDbosSignals(ctx, workerURL, "job", jobs, mode == "dbos-wf-signal-late"); err != nil {
				return fmt.Errorf("measured signals: %w", err)
			}
		}
	} else {
		tx, err := harness.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, commentPrefix+"UPDATE dbos.workflow_status SET queue_name = $1 WHERE queue_name = $2", queueName, parkedQueue); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		clockStart = time.Now()
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	// Wait in-process until every workflow body ran, then confirm durable SUCCESS
	// rows with a 5 ms poll (the harness polls only the tail of the drain, so its
	// own read-only transactions add little to xact_commit).
	deadline := time.Now().Add(15 * time.Minute)
	for handled.Load() < int64(jobs) {
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out: %d/%d handled", handled.Load(), jobs)
		}
		time.Sleep(time.Millisecond)
	}
	if err := waitSucceeded(ctx, harness, "job-%", workflowFor(mode), jobs, 5*time.Minute); err != nil {
		return err
	}
	drain := time.Since(clockStart).Seconds()
	dbosBMeasuring.Store(false)
	handler := time.Duration(lastHandleNs.Load()).Seconds()
	cpuAfter, err := readCPU(ctx, monitor)
	if err != nil {
		return err
	}

	if err := dbos.Shutdown(worker, 10*time.Second); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	after, err := readCounters(ctx, monitor, dbName)
	if err != nil {
		return err
	}

	var count int64
	var eventSpan float64
	err = harness.QueryRow(ctx, commentPrefix+`
		SELECT count(*)::bigint, coalesce((max(updated_at) - min(updated_at))::float8 / 1000.0, 0)
		FROM dbos.workflow_status
		WHERE workflow_uuid LIKE 'job-%' AND name = $1 AND status = 'SUCCESS'`, workflowFor(mode)).Scan(&count, &eventSpan)
	if err != nil {
		return err
	}
	if count != int64(jobs) {
		return fmt.Errorf("expected %d SUCCESS rows, got %d", jobs, count)
	}
	if mode == "dbos-wf-signal-late" || mode == "dbos-wf-signal-early" {
		var unread int64
		if err := harness.QueryRow(ctx, commentPrefix+"SELECT count(*)::bigint FROM dbos.notifications WHERE consumed = false").Scan(&unread); err != nil {
			return err
		}
		if unread != 0 {
			return fmt.Errorf("expected 0 orphan DBOS notifications, got %d", unread)
		}
	}

	n := float64(jobs)
	drainRate := n / drain
	handlerRate := n / handler
	eventRate := drainRate
	if eventSpan > 0 {
		eventRate = n / eventSpan
	}
	completed := ""
	if mode == "dbos-workflow" || isSuiteAMode(mode) || isSuiteBMode(mode) {
		completed = strconv.FormatInt(count, 10)
	}
	if isSuiteBMode(mode) {
		p50, p95, p99, wakeLagP99 := suiteBLatencyCSV(mode)
		fmt.Printf("ROW:%s,DBOS-Go-1.10.0,%d,%.4f,%.1f,%.4f,%.1f,%.4f,%.1f,%.4f,%.3f,%.1f,%.3f,%.4f,%s,%s,%s,%s,%s,%s,%s\n",
			mode, jobs, drain, drainRate, handler, handlerRate, eventSpan, eventRate,
			float64(max64(0, after.commits-before.commits))/n,
			float64(max64(0, after.statements-before.statements))/n,
			float64(max64(0, after.walBytes-before.walBytes))/n,
			maxf(0, after.dbMs-before.dbMs)/n,
			float64(max64(0, after.walSyncs-before.walSyncs))/n,
			msPerJob(cpuBefore.storeNs, cpuAfter.storeNs, jobs),
			msPerJob(cpuBefore.workerNs, cpuAfter.workerNs, jobs), completed, p50, p95, p99, wakeLagP99)
		return nil
	}
	fmt.Printf("ROW:%s,DBOS-Go-1.10.0,%d,%.4f,%.1f,%.4f,%.1f,%.4f,%.1f,%.4f,%.3f,%.1f,%.3f,%.4f,%s,%s,%s\n",
		mode, jobs, drain, drainRate, handler, handlerRate, eventSpan, eventRate,
		float64(max64(0, after.commits-before.commits))/n,
		float64(max64(0, after.statements-before.statements))/n,
		float64(max64(0, after.walBytes-before.walBytes))/n,
		maxf(0, after.dbMs-before.dbMs)/n,
		float64(max64(0, after.walSyncs-before.walSyncs))/n,
		msPerJob(cpuBefore.storeNs, cpuAfter.storeNs, jobs),
		msPerJob(cpuBefore.workerNs, cpuAfter.workerNs, jobs), completed)
	return nil
}

// preload enqueues count workflows with IDs "<prefix>-<i>" through the DBOS client,
// using 16 concurrent enqueuers. Keyed modes spread work over partition keys k0..k7.
func preload(ctx context.Context, url, prefix, queue, workflow string, count int, keyed bool) error {
	client, err := dbos.NewClient(ctx, dbos.ClientConfig{
		DatabaseURL: url,
		AppName:     appName,
		Logger:      slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		return err
	}
	defer dbos.Shutdown(client, 10*time.Second)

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
				opts := []dbos.EnqueueOption{
					dbos.WithEnqueueWorkflowID(fmt.Sprintf("%s-%d", prefix, i)),
					dbos.WithEnqueueApplicationVersion("bench-v1"),
				}
				if keyed {
					opts = append(opts, dbos.WithEnqueueQueuePartitionKey(fmt.Sprintf("k%d", i%keyCount)))
				}
				if _, err := dbos.Enqueue[int](client, queue, workflow, i, opts...); err != nil {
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

func countStatus(ctx context.Context, conn *pgx.Conn, idLike, status string) (int64, error) {
	var n int64
	err := conn.QueryRow(ctx, commentPrefix+
		"SELECT count(*)::bigint FROM dbos.workflow_status WHERE workflow_uuid LIKE $1 AND status = $2",
		idLike, status).Scan(&n)
	return n, err
}

func waitSucceeded(ctx context.Context, conn *pgx.Conn, idLike, wfName string, expected int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var done, failed int64
		err := conn.QueryRow(ctx, commentPrefix+`
			SELECT count(*) FILTER (WHERE status = 'SUCCESS')::bigint,
			       count(*) FILTER (WHERE status IN ('ERROR', 'MAX_RECOVERY_ATTEMPTS_EXCEEDED', 'CANCELLED'))::bigint
			FROM dbos.workflow_status WHERE workflow_uuid LIKE $1 AND name = $2`, idLike, wfName).Scan(&done, &failed)
		if err != nil {
			return err
		}
		if failed > 0 {
			return fmt.Errorf("%d workflows failed", failed)
		}
		if done >= int64(expected) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for SUCCESS: %d/%d", done, expected)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type counters struct {
	statements int64
	walBytes   int64
	dbMs       float64
	commits    int64
	walSyncs   int64
}

func readCounters(ctx context.Context, monitor *pgx.Conn, dbName string) (counters, error) {
	if _, err := monitor.Exec(ctx, "SELECT pg_stat_force_next_flush()"); err != nil {
		return counters{}, err
	}
	var verNum int
	_ = monitor.QueryRow(ctx, commentPrefix+"SELECT current_setting('server_version_num')::int").Scan(&verNum)
	walSyncExpr := "(SELECT wal_sync::bigint FROM pg_stat_wal)"
	if verNum >= 180000 {
		walSyncExpr = "(SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal')"
	}
	var c counters
	err := monitor.QueryRow(ctx, `
		SELECT
		    (SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
		     WHERE d.datname = $1 AND s.query NOT LIKE '%`+harnessTag+`%'),
		    (SELECT coalesce(sum(wal_bytes), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
		     WHERE d.datname = $1 AND s.query NOT LIKE '%`+harnessTag+`%'),
		    (SELECT coalesce(sum(total_exec_time + total_plan_time), 0)::float8 FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
		     WHERE d.datname = $1 AND s.query NOT LIKE '%`+harnessTag+`%'),
		    (SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = $1),
		    `+walSyncExpr, dbName).
		Scan(&c.statements, &c.walBytes, &c.dbMs, &c.commits, &c.walSyncs)
	return c, err
}

func recreateDatabase(baseURL, dbName string) error {
	if err := dropDatabase(baseURL, dbName); err != nil {
		return err
	}
	return execMonitor(baseURL, fmt.Sprintf(`CREATE DATABASE "%s"`, dbName))
}

func dropDatabase(baseURL, dbName string) error {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dbURL(baseURL, "postgres", harnessTag))
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()", dbName); err != nil {
		return err
	}
	_, err = conn.Exec(ctx, fmt.Sprintf(`DROP DATABASE IF EXISTS "%s"`, dbName))
	return err
}

func execMonitor(baseURL, sql string) error {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dbURL(baseURL, "postgres", harnessTag))
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, sql)
	return err
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func maxf(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func init() {
	// compare.py sets GOMAXPROCS to the worker cpuset size, as it sets DOTNET_PROCESSOR_COUNT.
	if os.Getenv("GOMAXPROCS") == "" {
		runtime.GOMAXPROCS(4)
	}
}
