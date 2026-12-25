package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
)

const (
	c1WorkName      = "benchC1Work"
	c2PayloadIoName = "benchC2PayloadIo"
)

type c2Input struct {
	RunID   int    `json:"runId"`
	Payload string `json:"payload"`
	DelayMs int    `json:"delayMs"`
}

func buildC2Payload(runID, targetBytes int) string {
	prefix := fmt.Sprintf("run:%08d:", runID)
	if targetBytes <= len(prefix) {
		return prefix[:targetBytes]
	}
	fill := string(byte('a' + (runID % 26)))
	return prefix + strings.Repeat(fill, targetBytes-len(prefix))
}

func computeC2Checksum(payload string, runID, stepIndex int) int {
	h := sha256.Sum256([]byte(payload))
	v := int(binary.LittleEndian.Uint32(h[:4]) & 0x0FFFFFFF)
	return (v % 1_000_000) + (runID * 7) + stepIndex
}

func expectedC2Checksum(runID, payloadBytes int) int {
	return computeC2Checksum(buildC2Payload(runID, payloadBytes), runID, 3)
}

func c1WorkWf(ctx dbos.Context, _ int) (int, error) {
	return dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		time.Sleep(2 * time.Millisecond)
		return 1, nil
	})
}

func c2PayloadIoWf(ctx dbos.Context, in c2Input) (int, error) {
	payload := in.Payload
	checksum := 0
	for stepIdx := 1; stepIdx <= 3; stepIdx++ {
		sIdx := stepIdx
		res, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
			if in.DelayMs > 0 {
				time.Sleep(time.Duration(in.DelayMs) * time.Millisecond)
			}
			return computeC2Checksum(payload, in.RunID, sIdx), nil
		})
		if err != nil {
			return 0, err
		}
		checksum = res
	}
	return checksum, nil
}

func runSuiteCBarrierProbe(baseURL string) error {
	ctx := context.Background()
	dbName := fmt.Sprintf("dbos_probe_c_%d", time.Now().UnixNano()%1_000_000)
	if err := recreateDatabase(baseURL, dbName); err != nil {
		return err
	}
	defer func() { _ = dropDatabase(baseURL, dbName) }()

	workerURL := dbURL(baseURL, dbName, "dbos-worker")
	harnessURL := dbURL(baseURL, dbName, harnessTag)
	harness, err := pgx.Connect(ctx, harnessURL)
	if err != nil {
		return err
	}
	defer harness.Close(ctx)

	dctx, err := dbos.NewContext(ctx, dbos.Config{
		DatabaseURL:        workerURL,
		AppName:            appName,
		ApplicationVersion: "bench-v1",
		Logger:             slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		return err
	}

	c1ProbeQueue, err := dbos.RegisterQueue(
		dctx,
		"c1_probe_q",
		dbos.WithWorkerConcurrency(128),
		dbos.WithPartitionWorkerConcurrency(32),
		dbos.WithQueueBasePollingInterval(10*time.Millisecond),
	)
	if err != nil {
		return err
	}
	dbos.RegisterWorkflow(dctx, c1WorkWf, dbos.WithWorkflowName(c1WorkName))
	dbos.RegisterWorkflow(dctx, c2PayloadIoWf, dbos.WithWorkflowName(c2PayloadIoName))
	if err := dbos.Launch(dctx); err != nil {
		return err
	}
	defer dbos.Shutdown(dctx, 10*time.Second)

	// C1 probe: partitioned noisy + quiet execution
	hNoisy, err := dbos.RunWorkflow(dctx, c1WorkWf, 0, dbos.WithQueue(c1ProbeQueue), dbos.WithQueuePartitionKey("noisy-0"))
	if err != nil {
		return err
	}
	hQuiet, err := dbos.RunWorkflow(dctx, c1WorkWf, 0, dbos.WithQueue(c1ProbeQueue), dbos.WithQueuePartitionKey("quiet-0"))
	if err != nil {
		return err
	}
	r1, err := hNoisy.GetResult()
	if err != nil {
		return err
	}
	r2, err := hQuiet.GetResult()
	if err != nil {
		return err
	}
	c1Ok := r1 == 1 && r2 == 1

	// C2 probe: 32 KiB payload across 3 durable RunAsStep calls
	p32k := buildC2Payload(0, 32768)
	hC2, err := dbos.RunWorkflow(dctx, c2PayloadIoWf, c2Input{RunID: 0, Payload: p32k, DelayMs: 10}, dbos.WithWorkflowID("probe-dbos-c2-0"))
	if err != nil {
		return err
	}
	gotChecksum, err := hC2.GetResult()
	if err != nil {
		return err
	}
	var stepOutputs int64
	_ = harness.QueryRow(ctx, commentPrefix+"SELECT count(*) FROM dbos.operation_outputs WHERE workflow_uuid = 'probe-dbos-c2-0'").Scan(&stepOutputs)
	expChecksum := expectedC2Checksum(0, 32768)
	c2Ok := stepOutputs >= 3 && gotChecksum == expChecksum

	passed := c1Ok && c2Ok
	out := map[string]any{
		"suite":  "suite-c",
		"passed": passed,
		"arms": map[string]any{
			"dbos-c1-partitioned-noisy-neighbor": map[string]any{
				"step_barrier_verified": c1Ok,
				"detail":                fmt.Sprintf("partitioned_noisy_and_quiet_succeeded=%v", c1Ok),
			},
			"dbos-wf-payload-io-matrix": map[string]any{
				"step_barrier_verified": c2Ok,
				"detail":                fmt.Sprintf("step_outputs=%d>=3, checksum_match=%v", stepOutputs, gotChecksum == expChecksum),
			},
		},
	}
	enc, _ := json.Marshal(out)
	fmt.Println(string(enc))
	if !passed {
		return fmt.Errorf("DBOS Suite C barrier probe failed: %s", string(enc))
	}
	return nil
}

func parseIntEnvList(name string, fallback []int) []int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err == nil {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return fallback
	}
	return out
}

func computeJain(values []float64) float64 {
	if len(values) == 0 {
		return 1.0
	}
	sum, sumSq := 0.0, 0.0
	for _, v := range values {
		sum += v
		sumSq += v * v
	}
	if sumSq <= 0 {
		return 1.0
	}
	return (sum * sum) / (float64(len(values)) * sumSq)
}

func runSuiteCSuite(baseURL string, modes []string, depths []int, outPath string) error {
	header := "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s," +
		"commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job," +
		"store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows," +
		"payload_bytes,handler_delay_ms,p50_ms,p95_ms,p99_ms,quiet_tenant_p99_ms,recovery_takeover_ms,jain_fairness"
	lines := []string{header}
	fmt.Println(header)

	for _, mode := range modes {
		for _, depth := range depths {
			var rows []string
			var err error
			switch mode {
			case "dbos-c1-partitioned-noisy-neighbor":
				row, e := runDbosC1Partitioned(baseURL, depth)
				err = e
				if e == nil {
					rows = []string{row}
				}
			case "dbos-wf-payload-io-matrix":
				rows, err = runDbosC2Matrix(baseURL, depth)
			default:
				return fmt.Errorf("unknown DBOS Suite C mode %q", mode)
			}
			if err != nil {
				return err
			}
			for _, r := range rows {
				fmt.Println(r)
				lines = append(lines, r)
			}
		}
	}

	if outPath != "" {
		if err := os.WriteFile(outPath, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func runDbosC1Partitioned(baseURL string, depth int) (string, error) {
	ctx := context.Background()
	windowSec := 6
	if raw := os.Getenv("BENCH_C1_SECONDS"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			windowSec = v
		}
	}
	const quietTenants = 10
	quietPerTenant := 10 * windowSec
	if quietPerTenant < 8 {
		quietPerTenant = 8
	}
	totalQuiet := quietTenants * quietPerTenant
	noisyInitial := depth * 4
	if noisyInitial < 256 {
		noisyInitial = 256
	}

	dbName := fmt.Sprintf("dbos_c1_%d", time.Now().UnixNano()%1_000_000)
	if err := recreateDatabase(baseURL, dbName); err != nil {
		return "", err
	}
	defer func() { _ = dropDatabase(baseURL, dbName) }()

	monitorURL := dbURL(baseURL, "postgres", harnessTag)
	workerURL := dbURL(baseURL, dbName, "dbos-worker")
	harnessURL := dbURL(baseURL, dbName, harnessTag)

	dctx, err := dbos.NewContext(ctx, dbos.Config{
		DatabaseURL:        workerURL,
		AppName:            appName,
		ApplicationVersion: "bench-v1",
		Logger:             slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		return "", err
	}

	c1PartQueue, err := dbos.RegisterQueue(
		dctx,
		"c1_part_q",
		dbos.WithWorkerConcurrency(128),
		dbos.WithPartitionWorkerConcurrency(32),
		dbos.WithQueueBasePollingInterval(10*time.Millisecond),
	)
	if err != nil {
		return "", err
	}
	dbos.RegisterWorkflow(dctx, c1WorkWf, dbos.WithWorkflowName(c1WorkName))
	if err := dbos.Launch(dctx); err != nil {
		return "", err
	}
	defer dbos.Shutdown(dctx, 10*time.Second)

	monitor, err := pgx.Connect(ctx, monitorURL)
	if err != nil {
		return "", err
	}
	defer monitor.Close(ctx)
	harness, err := pgx.Connect(ctx, harnessURL)
	if err != nil {
		return "", err
	}
	defer harness.Close(ctx)

	// Warmup
	var warmHandles []dbos.WorkflowHandle[int]
	for i := 0; i < 16; i++ {
		h, e := dbos.RunWorkflow(dctx, c1WorkWf, i, dbos.WithQueue(c1PartQueue), dbos.WithQueuePartitionKey("warm-tenant"))
		if e != nil {
			return "", e
		}
		warmHandles = append(warmHandles, h)
	}
	for _, h := range warmHandles {
		if _, e := h.GetResult(); e != nil {
			return "", e
		}
	}

	_, _ = harness.Exec(ctx, commentPrefix+"VACUUM ANALYZE")
	time.Sleep(300 * time.Millisecond)
	_, _ = monitor.Exec(ctx, commentPrefix+"CHECKPOINT")
	_, _ = monitor.Exec(ctx, commentPrefix+"SELECT pg_stat_statements_reset()")

	before, err := readCounters(ctx, monitor, dbName)
	if err != nil {
		return "", err
	}
	cpuBefore, _ := readCPU(ctx, monitor)
	start := time.Now()

	var quietLatMu sync.Mutex
	quietLats := make([]float64, 0, totalQuiet)
	var noisyDone atomic.Int64
	var quietDone [quietTenants]atomic.Int64

	windowCtx, cancelWindow := context.WithTimeout(ctx, time.Duration(windowSec)*time.Second)
	defer cancelWindow()

	var wg sync.WaitGroup
	// Noisy tenant flood
	wg.Add(1)
	go func() {
		defer wg.Done()
		var nwg sync.WaitGroup
		var seq atomic.Int64
		for p := 0; p < 8; p++ {
			nwg.Add(1)
			go func() {
				defer nwg.Done()
				for {
					i := int(seq.Add(1) - 1)
					if i >= noisyInitial {
						return
					}
					h, e := dbos.RunWorkflow(dctx, c1WorkWf, i, dbos.WithQueue(c1PartQueue), dbos.WithQueuePartitionKey("noisy-0"))
					if e == nil {
						go func(handle dbos.WorkflowHandle[int]) {
							if _, ge := handle.GetResult(); ge == nil {
								noisyDone.Add(1)
							}
						}(h)
					}
				}
			}()
		}
		nwg.Wait()
		for windowCtx.Err() == nil {
			for k := 0; k < 16 && windowCtx.Err() == nil; k++ {
				h, e := dbos.RunWorkflow(dctx, c1WorkWf, k, dbos.WithQueue(c1PartQueue), dbos.WithQueuePartitionKey("noisy-0"))
				if e == nil {
					go func(handle dbos.WorkflowHandle[int]) {
						if _, ge := handle.GetResult(); ge == nil {
							noisyDone.Add(1)
						}
					}(h)
				}
			}
			time.Sleep(150 * time.Millisecond)
		}
	}()

	// 10 quiet tenants paced open-loop
	rate := math.Max(1, float64(quietPerTenant)/float64(windowSec))
	for t := 0; t < quietTenants; t++ {
		tenantIdx := t
		tenant := fmt.Sprintf("quiet-%d", t)
		wg.Add(1)
		go func() {
			defer wg.Done()
			tStart := time.Now()
			var qwg sync.WaitGroup
			for i := 0; i < quietPerTenant; i++ {
				target := time.Duration(float64(i)*1000.0/rate) * time.Millisecond
				if wait := target - time.Since(tStart); wait > time.Millisecond {
					time.Sleep(wait)
				}
				sent := time.Now()
				h, e := dbos.RunWorkflow(dctx, c1WorkWf, i, dbos.WithQueue(c1PartQueue), dbos.WithQueuePartitionKey(tenant))
				if e != nil {
					continue
				}
				qwg.Add(1)
				go func(handle dbos.WorkflowHandle[int], sentAt time.Time) {
					defer qwg.Done()
					if _, ge := handle.GetResult(); ge == nil {
						lat := time.Since(sentAt).Seconds() * 1000.0
						quietLatMu.Lock()
						quietLats = append(quietLats, lat)
						quietLatMu.Unlock()
						quietDone[tenantIdx].Add(1)
					}
				}(h, sent)
			}
			qwg.Wait()
		}()
	}

	wg.Wait()
	seconds := time.Since(start).Seconds()
	cpuAfter, _ := readCPU(ctx, monitor)
	after, err := readCounters(ctx, monitor, dbName)
	if err != nil {
		return "", err
	}

	if len(quietLats) != totalQuiet {
		return "", fmt.Errorf("DBOS C1 census mismatch: expected %d quiet runs, saw %d", totalQuiet, len(quietLats))
	}
	sort.Float64s(quietLats)
	p50 := percentileFloat(quietLats, 0.50)
	p95 := percentileFloat(quietLats, 0.95)
	p99 := percentileFloat(quietLats, 0.99)

	shares := make([]float64, quietTenants+1)
	totalCompleted := noisyDone.Load()
	for t := 0; t < quietTenants; t++ {
		c := quietDone[t].Load()
		totalCompleted += c
		shares[t] = float64(c) / float64(quietPerTenant)
	}
	shares[quietTenants] = math.Min(1.0, float64(noisyDone.Load())/float64(noisyInitial))
	jain := computeJain(shares)

	n := math.Max(1.0, float64(totalCompleted))
	row := fmt.Sprintf("dbos-c1-partitioned-noisy-neighbor,DBOS-Go-1.10.0,%d,%.4f,%.1f,%.4f,%.1f,%.4f,%.1f,%.4f,%.3f,%.1f,%.3f,%.4f,%s,%s,%d,64,2,%.3f,%.3f,%.3f,%.3f,,%.4f",
		depth, seconds, n/seconds, seconds, n/seconds, seconds, n/seconds,
		float64(after.commits-before.commits)/n, float64(after.statements-before.statements)/n, float64(after.walBytes-before.walBytes)/n,
		(after.dbMs-before.dbMs)/n, float64(after.walSyncs-before.walSyncs)/n,
		msPerJob(cpuBefore.storeNs, cpuAfter.storeNs, int(n)), msPerJob(cpuBefore.workerNs, cpuAfter.workerNs, int(n)), totalCompleted,
		p50, p95, p99, p99, jain)
	fmt.Fprintf(os.Stderr, "DBOS Suite C1 census OK: quiet=%d, noisy=%d, quiet_p99=%.1fms, jain=%.4f\n", len(quietLats), noisyDone.Load(), p99, jain)
	return row, nil
}

func runDbosC2Matrix(baseURL string, depth int) ([]string, error) {
	ctx := context.Background()
	payloadSizes := parseIntEnvList("BENCH_C2_PAYLOADS", []int{64, 4096, 32768})
	delaysMs := parseIntEnvList("BENCH_C2_DELAYS", []int{0, 10, 50})
	warmup := depth / 4
	if warmup < 4 {
		warmup = 4
	}
	if warmup > 16 {
		warmup = 16
	}
	rows := make([]string, 0, len(payloadSizes)*len(delaysMs))

	for _, payloadBytes := range payloadSizes {
		for _, delayMs := range delaysMs {
			dbName := fmt.Sprintf("dbos_c2_%d_%d_%d", payloadBytes, delayMs, time.Now().UnixNano()%1_000_000)
			if err := recreateDatabase(baseURL, dbName); err != nil {
				return nil, err
			}
			monitorURL := dbURL(baseURL, "postgres", harnessTag)
			workerURL := dbURL(baseURL, dbName, "dbos-worker")
			harnessURL := dbURL(baseURL, dbName, harnessTag)

			row, err := func() (string, error) {
				defer func() { _ = dropDatabase(baseURL, dbName) }()
				dctx, err := dbos.NewContext(ctx, dbos.Config{
					DatabaseURL:        workerURL,
					AppName:            appName,
					ApplicationVersion: "bench-v1",
					Logger:             slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
				})
				if err != nil {
					return "", err
				}
				dbos.RegisterWorkflow(dctx, c2PayloadIoWf, dbos.WithWorkflowName(c2PayloadIoName))
				if err := dbos.Launch(dctx); err != nil {
					return "", err
				}
				defer dbos.Shutdown(dctx, 10*time.Second)

				monitor, err := pgx.Connect(ctx, monitorURL)
				if err != nil {
					return "", err
				}
				defer monitor.Close(ctx)
				harness, err := pgx.Connect(ctx, harnessURL)
				if err != nil {
					return "", err
				}
				defer harness.Close(ctx)

				// Warmup
				wHandles := make([]dbos.WorkflowHandle[int], warmup)
				for i := 0; i < warmup; i++ {
					h, e := dbos.RunWorkflow(dctx, c2PayloadIoWf, c2Input{RunID: 100000 + i, Payload: buildC2Payload(100000+i, payloadBytes), DelayMs: delayMs})
					if e != nil {
						return "", e
					}
					wHandles[i] = h
				}
				for _, h := range wHandles {
					if _, e := h.GetResult(); e != nil {
						return "", e
					}
				}

				_, _ = harness.Exec(ctx, commentPrefix+"VACUUM ANALYZE")
				time.Sleep(300 * time.Millisecond)
				_, _ = monitor.Exec(ctx, commentPrefix+"CHECKPOINT")
				_, _ = monitor.Exec(ctx, commentPrefix+"SELECT pg_stat_statements_reset()")

				before, err := readCounters(ctx, monitor, dbName)
				if err != nil {
					return "", err
				}
				cpuBefore, _ := readCPU(ctx, monitor)
				start := time.Now()

				handles := make([]dbos.WorkflowHandle[int], depth)
				var swg sync.WaitGroup
				var nextIdx atomic.Int64
				var startErr atomic.Value
				for p := 0; p < 16; p++ {
					swg.Add(1)
					go func() {
						defer swg.Done()
						for {
							i := int(nextIdx.Add(1) - 1)
							if i >= depth {
								return
							}
							h, e := dbos.RunWorkflow(dctx, c2PayloadIoWf, c2Input{RunID: i, Payload: buildC2Payload(i, payloadBytes), DelayMs: delayMs})
							if e != nil {
								startErr.Store(e)
								return
							}
							handles[i] = h
						}
					}()
				}
				swg.Wait()
				if v := startErr.Load(); v != nil {
					return "", v.(error)
				}
				for i, h := range handles {
					got, e := h.GetResult()
					if e != nil {
						return "", e
					}
					exp := expectedC2Checksum(i, payloadBytes)
					if got != exp {
						return "", fmt.Errorf("DBOS C2 checksum mismatch for run %d: got %d, expected %d", i, got, exp)
					}
				}

				seconds := time.Since(start).Seconds()
				cpuAfter, _ := readCPU(ctx, monitor)
				after, err := readCounters(ctx, monitor, dbName)
				if err != nil {
					return "", err
				}

				n := float64(depth)
				r := fmt.Sprintf("dbos-wf-payload-io-matrix,DBOS-Go-1.10.0,%d,%.4f,%.1f,%.4f,%.1f,%.4f,%.1f,%.4f,%.3f,%.1f,%.3f,%.4f,%s,%s,%d,%d,%d,,,,,,",
					depth, seconds, n/seconds, seconds, n/seconds, seconds, n/seconds,
					float64(after.commits-before.commits)/n, float64(after.statements-before.statements)/n, float64(after.walBytes-before.walBytes)/n,
					(after.dbMs-before.dbMs)/n, float64(after.walSyncs-before.walSyncs)/n,
					msPerJob(cpuBefore.storeNs, cpuAfter.storeNs, depth), msPerJob(cpuBefore.workerNs, cpuAfter.workerNs, depth), depth,
					payloadBytes, delayMs)
				fmt.Fprintf(os.Stderr, "DBOS Suite C2 census OK (payload=%dB, delay=%dms): runs=%d, rps=%.1f\n", payloadBytes, delayMs, depth, n/seconds)
				return r, nil
			}()
			if err != nil {
				return nil, err
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}
