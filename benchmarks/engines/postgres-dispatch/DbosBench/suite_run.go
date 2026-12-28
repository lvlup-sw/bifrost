package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
)

// runSuiteCommand implements the two driver commands of ../CONTRACT.md, and the worker process of the crash arms.
func runSuiteCommand(command string, args []string) error {
	prof, err := loadProfile()
	if err != nil {
		return err
	}
	if command == "suite-worker" {
		return runWorkerProcess(prof, args)
	}
	paths := map[string]string{}
	for i := 0; i+1 < len(args); i += 2 {
		paths[args[i]] = args[i+1]
	}
	if len(args) != 6 || paths["--store"] == "" || paths["--cells"] == "" || paths["--out"] == "" {
		return fmt.Errorf("usage: dbosbench suite-probe|suite-run --store <store.json> --cells <cells.json> --out <file>")
	}
	var store suiteStore
	if err := readStrict(paths["--store"], &store); err != nil {
		return err
	}
	var cells []suiteCell
	if err := readStrict(paths["--cells"], &cells); err != nil {
		return err
	}
	switch command {
	case "suite-probe":
		return runSuiteProbe(prof, store.Postgres.URL, cells, paths["--out"])
	case "suite-run":
		return runSuiteCells(prof, store.Postgres.URL, cells, paths["--out"])
	}
	return fmt.Errorf("unknown command")
}

func runSuiteCells(prof *suiteProfile, baseURL string, cells []suiteCell, outPath string) error {
	// Check all cells first, so that a wrong cell list does not cost a partial session.
	for _, spec := range cells {
		if _, err := newEnv(prof, spec); err != nil {
			return err
		}
	}
	file, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer file.Close()
	out := io.MultiWriter(os.Stdout, file)
	if _, err := out.Write(csvLine(rowColumns)); err != nil {
		return err
	}
	for _, spec := range cells {
		row, err := runSuiteCell(prof, baseURL, spec)
		if err != nil {
			return fmt.Errorf("cell %s/%d/%s: %w", spec.Arm, spec.Depth, spec.Variant, err)
		}
		record, err := row.record()
		if err != nil {
			return err
		}
		if _, err := out.Write(csvLine(record)); err != nil {
			return err
		}
	}
	return file.Close()
}

// measure turns the verified store content into the columns of a load shape. It fails when a shape-specific rule of the
// census does not hold.
type measure func(suiteRow, *storeCensus) error

func runSuiteCell(prof *suiteProfile, baseURL string, spec suiteCell) (_ suiteRow, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(prof.Session.CellTimeoutS)*time.Second)
	defer cancel()
	env, err := newEnv(prof, spec)
	if err != nil {
		return nil, err
	}
	c, err := openCell(ctx, env, baseURL)
	if err != nil {
		return nil, err
	}
	defer c.close()
	defer func() { err = c.explain(ctx, err) }()
	if !c.arm.separate {
		if err := c.warm(ctx); err != nil {
			return nil, fmt.Errorf("warm-up: %w", err)
		}
		if err := c.beginCosts(ctx); err != nil {
			return nil, err
		}
	}
	finish, err := c.arm.drive(ctx, c)
	if err != nil {
		return nil, err
	}
	if !c.arm.separate {
		if err := c.endCosts(ctx); err != nil {
			return nil, err
		}
	}
	census, err := c.census(ctx)
	if err != nil {
		return nil, fmt.Errorf("census: %w", err)
	}
	started := float64(c.started)
	row := suiteRow{
		"arm": spec.Arm, "entry": spec.Entry, "engine": "dbos", "store": "postgres", "depth": spec.Depth, "variant": spec.Variant, "started": c.started,
		"commits_per_unit": float64(c.cost.commits) / started, "stmts_per_unit": float64(c.cost.statements) / started,
		"wal_b_per_unit": float64(c.cost.walBytes) / started, "db_ms_per_unit": c.cost.dbMs / started,
		"wal_syncs_per_unit": float64(c.cost.walSyncs) / started, "worker_cpu_ms_per_unit": float64(c.cost.workerNs) / 1e6 / started,
		"store_cpu_ms_per_unit": float64(c.cost.storeNs) / 1e6 / started,
		"retries":               census.retries, "compensations": census.compensations, "children": census.children,
		"re_executions": census.reExecutions, "peak_handlers": census.peakHandlers,
		"census_verified": true, "profile_sha256": prof.sha256,
	}
	if c.flow.signal != nil {
		row["resends"] = c.resends.Load()
	}
	if err := finish(row, census); err != nil {
		return nil, fmt.Errorf("census: %w", err)
	}
	return row, nil
}

// verify sets work_verified and prints the achieved load when it is not the declared one.
func (r suiteRow) verify(real bool, achieved string, args ...any) {
	r["work_verified"] = real
	if !real {
		fmt.Fprintf(os.Stderr, "cell %v/%v/%v: the load was not the declared load: %s\n", r["arm"], r["depth"], r["variant"], fmt.Sprintf(achieved, args...))
	}
}

// cleanUp is less than the 30 s after which the harness kills a driver that did not stop at the cell timeout.
const cleanUp = 25 * time.Second

// stopAtTimeout ends the process if the driver does not end by itself after the context passed its deadline. All waits of a
// cell use the context, but a call can ignore it.
func (c *cell) stopAtTimeout(ctx context.Context) {
	context.AfterFunc(ctx, func() {
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return
		}
		missing := c.missing()
		time.AfterFunc(cleanUp-missingTimeout, func() {
			fmt.Fprintf(os.Stderr, "the cell passed session.cell_timeout_s and its clean-up did not end: %s\n", missing)
			os.Exit(1)
		})
	})
}

// explain names the missing runs when the cell passed its timeout. A cell that ended later than that fails too.
func (c *cell) explain(ctx context.Context, err error) error {
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	return errors.Join(err, fmt.Errorf("the cell passed session.cell_timeout_s: %s", c.missing()))
}

const missingTimeout = 5 * time.Second

// readMissing names the runs that the driver started and that are not terminal in the store. It has its own connection,
// because the connection of the cell ends with the context.
func (c *cell) readMissing() string {
	ctx, cancel := context.WithTimeout(context.Background(), missingTimeout)
	defer cancel()
	c.callsMu.Lock()
	open := maps.Clone(c.issued)
	c.callsMu.Unlock()
	total := len(open)
	conn, err := connectHarness(ctx, c.baseURL, c.db)
	if err == nil {
		defer conn.conn.Close(ctx)
		var id string
		err = conn.each(ctx, "SELECT workflow_uuid FROM dbos.workflow_status WHERE status NOT IN ('ENQUEUED', 'PENDING', 'DELAYED')", nil, []any{&id}, func() error {
			delete(open, id)
			return nil
		})
	}
	if err != nil {
		return fmt.Sprintf("the store did not name the terminal ones of %d started runs: %v", total, err)
	}
	if len(open) == 0 {
		return fmt.Sprintf("all %d started runs are terminal", total)
	}
	ids := slices.SortedFunc(maps.Keys(open), func(a, b string) int { return cmp.Or(cmp.Compare(len(a), len(b)), cmp.Compare(a, b)) })
	const shown = 20
	if len(ids) > shown {
		ids = append(ids[:shown], fmt.Sprintf("and %d more", len(ids)-shown))
	}
	return fmt.Sprintf("%d of %d started runs are not terminal: %s", len(open), total, strings.Join(ids, " "))
}

type costs struct {
	counters
	storeNs, workerNs int64
}

// cell is one new database and, unless the arm kills it, its worker in this process.
type cell struct {
	suiteEnv
	baseURL, db string
	w           *worker
	harness     *harnessConn // on the database of the cell
	monitor     *pgx.Conn    // on the postgres database

	wakeAt  func(i int) time.Time
	started int
	resends atomic.Int64
	callsMu sync.Mutex
	calls   map[int]time.Time // the begin of the start call of each measured run
	issued  map[string]bool   // the ids of all started runs, with those of the warm-up
	missing func() string     // readMissing, once: at the cell timeout, before the clean-up drops the database
	applied suiteEffective

	cost         costs
	costStart    costs
	costCommits  int64 // harness commits at the start of the cost interval
	parked       int
	parkedSlots  int
	peakHandlers int64
	closedWorker bool
}

func openCell(ctx context.Context, env suiteEnv, baseURL string) (_ *cell, err error) {
	c := &cell{suiteEnv: env, calls: map[int]time.Time{}, issued: map[string]bool{}, baseURL: baseURL, db: fmt.Sprintf("dbs_%d", time.Now().UnixNano())}
	c.missing = sync.OnceValue(c.readMissing)
	c.stopAtTimeout(ctx)
	defer func() {
		if err != nil {
			c.close()
		}
	}()
	if err := recreateDatabase(baseURL, c.db); err != nil {
		return nil, err
	}
	if c.monitor, err = pgx.Connect(ctx, dbURL(baseURL, "postgres", harnessTag)); err != nil {
		return nil, err
	}
	if c.harness, err = connectHarness(ctx, baseURL, c.db); err != nil {
		return nil, err
	}
	if env.flow.ordered {
		if err := c.harness.exec(ctx, admitTables); err != nil {
			return nil, err
		}
	}
	if env.arm.separate {
		return c, c.harness.exec(ctx, crashTable)
	}
	if c.w, err = openWorker(ctx, env, baseURL, c.db, true); err != nil {
		return nil, err
	}
	if err := dbos.Launch(c.w.ctx); err != nil {
		return nil, err
	}
	return c, c.checkSettings(ctx)
}

// stopEngine shuts the worker down, so that its connections report the last counters.
func (c *cell) stopEngine() error {
	if c.w == nil || c.closedWorker {
		return nil
	}
	c.closedWorker = true
	return c.w.close()
}

func (c *cell) close() {
	err := c.stopEngine()
	ctx := context.Background()
	if c.harness != nil && c.harness.conn != nil {
		_ = c.harness.conn.Close(ctx)
	}
	if c.monitor != nil {
		_ = c.monitor.Close(ctx)
	}
	if err = errors.Join(err, dropDatabase(c.baseURL, c.db)); err != nil {
		fmt.Fprintln(os.Stderr, "cell clean-up:", err)
	}
}

// beginCosts starts a cost interval. The engine is idle, warm and settled, and a separate worker reported its counters.
func (c *cell) beginCosts(ctx context.Context) error {
	if c.w != nil {
		if err := flushStatistics(ctx, c.w.pool, c.prof.poll()); err != nil {
			return err
		}
		c.w.forget()
	}
	if err := c.harness.exec(ctx, flushSQL); err != nil {
		return err
	}
	if _, err := c.monitor.Exec(ctx, "SELECT pg_stat_statements_reset()"); err != nil {
		return err
	}
	c.costCommits = c.harness.commits
	var err error
	if c.costStart.counters, err = c.readCounters(ctx); err != nil {
		return err
	}
	cpu, err := c.readCPU(ctx)
	c.costStart.storeNs, c.costStart.workerNs = cpu.storeNs, cpu.workerNs
	return err
}

// readCounters leaves out the syncs of new WAL segment files, which PostgreSQL 18 and later count in the context init and
// earlier versions do not count.
func (c *cell) readCounters(ctx context.Context) (counters, error) {
	now, err := readCounters(ctx, c.monitor, c.db)
	if err != nil {
		return now, err
	}
	var version int
	if err := c.monitor.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil || version < 180000 {
		return now, err
	}
	err = c.monitor.QueryRow(ctx, "SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal' AND context = 'normal'").Scan(&now.walSyncs)
	return now, err
}

func (c *cell) readCPU(ctx context.Context) (cpuSnapshot, error) {
	cpu, err := readCPU(ctx, c.monitor)
	if err == nil && cpu.storeNs < 0 {
		err = fmt.Errorf("the CPU counter of the store container is not readable")
	}
	return cpu, err
}

// endCosts adds the interval since beginCosts. The CPU interval ends with the drain. The database counters are complete
// only when no connection of the engine is left.
func (c *cell) endCosts(ctx context.Context) error {
	cpu, err := c.readCPU(ctx)
	if err != nil {
		return err
	}
	c.cost.storeNs += cpu.storeNs - c.costStart.storeNs
	c.cost.workerNs += cpu.workerNs - c.costStart.workerNs
	if err := c.awaitOpenWork(ctx, time.Duration(c.prof.Contract.LeaseS)*time.Second/2, func() (int, error) { return len(c.w.gate), nil }); err != nil {
		return err
	}
	if err := c.stopEngine(); err != nil {
		return err
	}
	return c.endCounters(ctx)
}

// awaitNoBackends waits until the engine has no connection to the store.
func (c *cell) awaitNoBackends(ctx context.Context) error {
	for {
		var left int
		if err := c.monitor.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND application_name <> $2", c.db, harnessTag).Scan(&left); err != nil {
			return err
		}
		if left == 0 {
			return nil
		}
		if err := pause(ctx, c.prof.poll()); err != nil {
			return fmt.Errorf("%d backends of the engine are left: %w", left, err)
		}
	}
}

func (c *cell) endCounters(ctx context.Context) error {
	if err := c.awaitNoBackends(ctx); err != nil {
		return err
	}
	if err := c.harness.exec(ctx, flushSQL); err != nil {
		return err
	}
	end, err := c.readCounters(ctx)
	if err != nil {
		return err
	}
	var evictions int
	if err := c.monitor.QueryRow(ctx, "SELECT dealloc FROM pg_stat_statements_info").Scan(&evictions); err != nil {
		return err
	}
	if evictions != 0 {
		return fmt.Errorf("pg_stat_statements dropped entries %d times, so the statement totals are not complete", evictions)
	}
	start := c.costStart.counters
	c.cost.commits += end.commits - start.commits - (c.harness.commits - c.costCommits)
	c.cost.statements += end.statements - start.statements
	c.cost.walBytes += end.walBytes - start.walBytes
	c.cost.dbMs += end.dbMs - start.dbMs
	c.cost.walSyncs += end.walSyncs - start.walSyncs
	return nil
}

// awaitOpenWork waits for the slots that are still held when all runs are terminal.
func (c *cell) awaitOpenWork(ctx context.Context, limit time.Duration, held func() (int, error)) error {
	for end := time.Now().Add(limit); ; {
		slots, err := held()
		if err != nil || slots == 0 {
			return err
		}
		if time.Now().After(end) {
			return fmt.Errorf("%d slots are still held %v after the drain", slots, limit)
		}
		if err := pause(ctx, c.prof.poll()); err != nil {
			return err
		}
	}
}

func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// start starts run i of a scope and, if the signal is an early one, signals it.
func (c *cell) start(ctx context.Context, scope string, i int) error {
	c.issue(scope, i)
	input, err := c.flow.input(c, i)
	if err != nil {
		return err
	}
	if err := c.w.start(ctx, scope, i, input); err != nil || !c.flow.early {
		return err
	}
	return c.sendSignal(ctx, scope, i)
}

// issue records the begin of a start call.
func (c *cell) issue(scope string, i int) {
	c.callsMu.Lock()
	defer c.callsMu.Unlock()
	c.issued[runID(scope, i)] = true
	if scope == "run" {
		c.calls[i] = time.Now()
	}
}

func (c *cell) sendSignal(ctx context.Context, scope string, i int) error {
	for {
		err := c.w.signal(ctx, runID(scope, i), i)
		if !errors.Is(err, dbos.ErrNonExistentWorkflow) {
			return err
		}
		c.resends.Add(1)
		if err := pause(ctx, c.prof.poll()); err != nil {
			return err
		}
	}
}

// produce runs body in one goroutine for each client until it returns false or fails.
func produce(ctx context.Context, clients int, body func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			for {
				more, err := body(ctx)
				if err != nil {
					cancel(err)
				}
				if err != nil || !more {
					return
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

func (c *cell) startAll(ctx context.Context, clients int, scope string, first, end int) error {
	return each(ctx, clients, first, end, func(ctx context.Context, i int) error { return c.start(ctx, scope, i) })
}

// each calls body for the indexes from first to end-1 as fast as the clients can.
func each(ctx context.Context, clients, first, end int, body func(context.Context, int) error) error {
	var next atomic.Int64
	next.Store(int64(first))
	return produce(ctx, clients, func(ctx context.Context) (bool, error) {
		i := int(next.Add(1)) - 1
		if i >= end {
			return false, nil
		}
		return true, body(ctx, i)
	})
}

// paced calls body(i) at begin + i/perSecond and returns how late each call began, in milliseconds.
func paced(ctx context.Context, producers int, begin time.Time, perSecond float64, total int, body func(context.Context, int) error) ([]float64, error) {
	var next atomic.Int64
	late := make([]float64, total)
	return late, produce(ctx, producers, func(ctx context.Context) (bool, error) {
		i := int(next.Add(1)) - 1
		if i >= total {
			return false, nil
		}
		due := dueAt(begin, perSecond, i)
		if err := pause(ctx, time.Until(due)); err != nil {
			return false, err
		}
		late[i] = msBetween(due, time.Now())
		return true, body(ctx, i)
	})
}

func dueAt(begin time.Time, perSecond float64, i int) time.Time {
	return begin.Add(time.Duration(float64(i) * float64(time.Second) / perSecond))
}

// tooLate counts the calls that began more than 100 ms after their due time. An arm that sustains the load has at most 1% of them.
func tooLate(late []float64) int {
	count := 0
	for _, ms := range late {
		if ms > 100 {
			count++
		}
	}
	return count
}

// closed keeps depth runs in flight until the given time, or until limit runs are started when limit is positive. It has
// one client for each of them. The worker lets producers of their calls use the pool at the same time.
func (c *cell) closed(ctx context.Context, until time.Time, limit int) error {
	tokens := make(chan struct{}, c.spec.Depth)
	for range c.spec.Depth {
		tokens <- struct{}{}
	}
	c.w.tokens.Store(&tokens)
	load, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	var next atomic.Int64
	err := produce(ctx, c.spec.Depth, func(ctx context.Context) (bool, error) {
		select {
		case <-tokens:
		case <-load.Done():
		}
		if load.Err() != nil {
			return false, ctx.Err()
		}
		i := int(next.Add(1)) - 1
		if limit > 0 && i >= limit {
			next.Add(-1)
			tokens <- struct{}{}
			return false, nil
		}
		return true, c.start(ctx, "run", i)
	})
	c.started = int(next.Load())
	return err
}

func (c *cell) drain(ctx context.Context) error {
	for {
		var open int
		if err := c.harness.scan(ctx, "SELECT count(*) FROM dbos.workflow_status WHERE status IN ('ENQUEUED', 'PENDING', 'DELAYED')", nil, &open); err != nil {
			return err
		}
		if open == 0 {
			return nil
		}
		if err := pause(ctx, c.prof.poll()); err != nil {
			return fmt.Errorf("%d workflows are not terminal: %w", open, err)
		}
	}
}

func (c *cell) warm(ctx context.Context) error {
	if err := c.serve(ctx, "warm", c.warmupRuns); err != nil {
		return err
	}
	return c.settle(ctx)
}

// settle ends a warm-up. Each suite with a PostgreSQL store does one ANALYZE there, before the first counter read.
func (c *cell) settle(ctx context.Context) error {
	if err := pause(ctx, time.Duration(c.prof.Contract.SettleMs)*time.Millisecond); err != nil {
		return err
	}
	return c.harness.exec(ctx, "ANALYZE")
}

// serve does the given number of runs from start to end without a load shape.
func (c *cell) serve(ctx context.Context, scope string, runs int) error {
	c.wakeAt = func(int) time.Time { return time.Now().Add(time.Second) }
	if err := c.startAll(ctx, c.prof.Contract.Producers, scope, 0, runs); err != nil {
		return err
	}
	if c.flow.signal != nil && !c.flow.early {
		if err := c.awaitParked(ctx, scope, runs); err != nil {
			return err
		}
		if err := each(ctx, c.prof.Contract.Producers, 0, runs, func(ctx context.Context, i int) error { return c.sendSignal(ctx, scope, i) }); err != nil {
			return err
		}
	}
	return c.drain(ctx)
}

// awaitParked waits until the store shows that all runs of a scope wait. The SDK writes the DBOS.sleep row of a Recv
// after it subscribed and found no signal, so a later signal finds a parked run. A parked run is PENDING. It would hold
// an execution slot if it had come from a queue, or if one of its handlers still ran.
func (c *cell) awaitParked(ctx context.Context, scope string, runs int) error {
	for {
		slots := 0
		if err := c.harness.scan(ctx, `
			SELECT count(*) FILTER (WHERE s.waiting), count(*) FILTER (WHERE coalesce(w.queue_name, '') <> '')
			FROM dbos.workflow_status w
			CROSS JOIN LATERAL (
				SELECT coalesce(bool_or(o.function_name = 'DBOS.sleep'), false) AND NOT coalesce(bool_or(o.function_name IN ('DBOS.recv', 'after')), false)
				FROM dbos.operation_outputs o WHERE o.workflow_uuid = w.workflow_uuid) s(waiting)
			WHERE w.status = 'PENDING' AND w.workflow_uuid LIKE $1`, []any{scope + "-%"}, &c.parked, &slots); err != nil {
			return fmt.Errorf("%d of %d runs are parked: %w", c.parked, runs, err)
		}
		if c.parked == runs {
			c.parkedSlots = slots + int(c.w.bodies.now.Load())
			if c.parkedSlots != 0 {
				return fmt.Errorf("the parked runs hold %d execution slots", c.parkedSlots)
			}
			return nil
		}
		if err := pause(ctx, c.prof.poll()); err != nil {
			return fmt.Errorf("%d of %d runs are parked: %w", c.parked, runs, err)
		}
	}
}

type windowParams struct {
	RampS   float64 `json:"ramp_s"`
	WindowS float64 `json:"window_s"`
}

type window struct{ begin, from, to time.Time }

func (p windowParams) after(begin time.Time) window {
	from := begin.Add(seconds(p.RampS))
	return window{begin, from, from.Add(seconds(p.WindowS))}
}

func (w window) seconds() float64 { return w.to.Sub(w.from).Seconds() }

func (w window) contains(ms float64) bool { return ms >= unixMs(w.from) && ms < unixMs(w.to) }

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// unixMs is exact for a whole millisecond. Nanoseconds since the epoch do not fit in a float64.
func unixMs(t time.Time) float64 { return float64(t.UnixMicro()) / 1e3 }

// throughput sets the rate columns from the terminal timestamps in the window.
func (r suiteRow) throughput(w window, runs []storedRun) {
	finished := 0
	for _, run := range runs {
		if w.contains(run.completed) {
			finished++
		}
	}
	r["units"], r["window_s"], r["runs_per_s"] = finished, w.seconds(), float64(finished)/w.seconds()
}

func driveClosed(ctx context.Context, c *cell) (measure, error) {
	var p windowParams
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return nil, err
	}
	w := p.after(time.Now())
	if err := c.closed(ctx, w.to, 0); err != nil {
		return nil, err
	}
	return func(row suiteRow, census *storeCensus) error {
		row.throughput(w, census.runs)
		inFlight := 0.0
		for i, run := range census.runs {
			inFlight += max(0, min(run.completed, unixMs(w.to))-max(unixMs(c.calls[i]), unixMs(w.from)))
		}
		inFlight /= 1000 * w.seconds()
		row.verify(inFlight >= 0.9*float64(c.spec.Depth), "a mean of %.1f runs was in flight", inFlight)
		return nil
	}, c.drain(ctx)
}

func driveOpen(ctx context.Context, c *cell) (measure, error) {
	var p windowParams
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return nil, err
	}
	rate := float64(c.spec.Depth)
	c.started = int(math.Ceil((p.RampS + p.WindowS) * rate))
	w := p.after(time.Now())
	late, err := paced(ctx, c.prof.Contract.Producers, w.begin, rate, c.started, func(ctx context.Context, i int) error { return c.start(ctx, "run", i) })
	if err != nil {
		return nil, err
	}
	// The drain polls the store, so it begins after the window.
	if err := pause(ctx, time.Until(w.to)); err != nil {
		return nil, err
	}
	return func(row suiteRow, census *storeCensus) error {
		row.throughput(w, census.runs)
		row.verify(true, "")
		_, err := row.openLatency(c.prof, w, rate, census.runs, late)
		return err
	}, c.drain(ctx)
}

// openLatency takes the terminal timestamp minus the due time of the runs that are due in the window. The engine did not
// sustain the load if more than 1% of the start calls began too late, or if more than 5% of the runs did not end in the window.
func (r suiteRow) openLatency(p *suiteProfile, w window, perSecond float64, runs []storedRun, late []float64) ([]float64, error) {
	var samples []float64
	unfinished := 0
	for i, run := range runs {
		at := unixMs(dueAt(w.begin, perSecond, i))
		if !w.contains(at) {
			continue
		}
		samples = append(samples, run.completed-at)
		if run.completed >= unixMs(w.to) {
			unfinished++
		}
	}
	saturated := tooLate(late)*100 > len(late) || unfinished*20 > len(samples)
	if saturated {
		fmt.Fprintf(os.Stderr, "cell %v/%v/%v: the arm did not sustain the load: %d of %d start calls began too late, and %d of %d runs were open at the end of the window\n",
			r["arm"], r["depth"], r["variant"], tooLate(late), len(late), unfinished, len(samples))
	}
	r["units"], r["saturated"] = len(samples), saturated
	return samples, r.latency(p, samples)
}

func driveTimers(ctx context.Context, c *cell) (measure, error) {
	var p struct {
		ReleasePerS float64 `json:"release_per_s"`
		LeadS       float64 `json:"lead_s"`
	}
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return nil, err
	}
	first := time.Now().Add(seconds(p.LeadS)).Truncate(time.Millisecond)
	c.wakeAt = func(i int) time.Time { return dueAt(first, p.ReleasePerS, i).Truncate(time.Millisecond) }
	c.started = c.spec.Depth
	lead, cancel := context.WithDeadline(ctx, first)
	defer cancel()
	if err := c.startAll(lead, c.prof.Contract.Producers, "run", 0, c.started); err != nil {
		return nil, fmt.Errorf("the first timer was due before all runs were started: %w", err)
	}
	if err := c.awaitParked(lead, "run", c.started); err != nil {
		return nil, fmt.Errorf("the first timer was due before all runs were parked: %w", err)
	}
	if err := pause(ctx, time.Until(dueAt(first, p.ReleasePerS, c.started))); err != nil {
		return nil, err
	}
	return func(row suiteRow, census *storeCensus) error {
		entered := c.w.entryTimes("after")
		var wake, total []float64
		for i, run := range census.runs {
			// The SDK sleeps for a duration, so a delay of the worker between the two clock reads moves the deadline.
			due := unixMs(c.wakeAt(i))
			if run.deadline < due || run.deadline > due+100 {
				return fmt.Errorf("run %d has the deadline %.0f, not %.0f", i, run.deadline, due)
			}
			if run.lastStarted < run.deadline {
				return fmt.Errorf("run %d woke before its deadline", i)
			}
			wake = append(wake, unixMs(entered[i])-due)
			total = append(total, run.completed-due)
		}
		// The store has only the deadline of a timer and not the time at which it fired, so timer_lag stays blank.
		return row.parkedColumns(c, p.ReleasePerS, wake, total)
	}, c.drain(ctx)
}

func driveSignals(ctx context.Context, c *cell) (measure, error) {
	var p struct {
		ReleasePerS float64 `json:"release_per_s"`
	}
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return nil, err
	}
	c.started = c.spec.Depth
	if err := c.startAll(ctx, c.prof.Contract.Producers, "run", 0, c.started); err != nil {
		return nil, err
	}
	if err := c.awaitParked(ctx, "run", c.started); err != nil {
		return nil, err
	}
	first := time.Now()
	if _, err := paced(ctx, c.prof.Contract.Producers, first, p.ReleasePerS, c.started, func(ctx context.Context, i int) error { return c.sendSignal(ctx, "run", i) }); err != nil {
		return nil, err
	}
	if err := pause(ctx, time.Until(dueAt(first, p.ReleasePerS, c.started))); err != nil {
		return nil, err
	}
	return func(row suiteRow, census *storeCensus) error {
		entered := c.w.entryTimes("apply")
		var wake, total []float64
		for i, run := range census.runs {
			due := dueAt(first, p.ReleasePerS, i)
			wake = append(wake, msBetween(due, entered[i]))
			total = append(total, run.completed-unixMs(due))
		}
		return row.parkedColumns(c, p.ReleasePerS, wake, total)
	}, c.drain(ctx)
}

// parkedColumns reports lags from the due time of each wake. The window is the release, and the rate stays blank, because
// the release rate sets it.
func (r suiteRow) parkedColumns(c *cell, releasePerS float64, wake, total []float64) error {
	r["units"], r["window_s"] = c.spec.Depth, float64(c.spec.Depth)/releasePerS
	r["parked_peak"], r["parked_slots"] = c.parked, c.parkedSlots
	r.verify(c.parked == c.spec.Depth && c.parkedSlots == 0, "%d runs were parked and held %d slots", c.parked, c.parkedSlots)
	return errors.Join(r.percentiles(c.prof, "wake_lag_", "_ms", wake, 50, 99), r.latency(c.prof, total))
}

// driveTenants gives one tenant a backlog and sends the runs of the quiet tenants on an open loop at the same time.
func driveTenants(ctx context.Context, c *cell) (measure, error) {
	var p tenantParams
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return nil, err
	}
	quiet, rate, handled := p.quietRuns(), p.QuietRatePerS*float64(p.QuietTenants), &c.w.tenants[0].done
	if err := c.startAll(ctx, c.prof.Contract.Producers, "run", quiet, quiet+c.spec.Depth); err != nil {
		return nil, err
	}
	w := windowParams{p.RampS, p.WindowS}.after(time.Now())
	noisy := atomic.Int64{}
	noisy.Store(int64(c.spec.Depth))
	quietProducers := (c.prof.Contract.Producers + 1) / 2
	refilled := make(chan error, 1)
	go func() {
		var filling atomic.Bool
		refilled <- produce(ctx, c.prof.Contract.Producers-quietProducers, func(ctx context.Context) (bool, error) {
			if time.Now().After(w.to) {
				return false, nil
			}
			switch backlog := noisy.Load() - handled.Load(); {
			case backlog < int64(p.LowWater):
				filling.Store(true)
			case backlog >= int64(c.spec.Depth):
				filling.Store(false)
			}
			if !filling.Load() {
				return true, pause(ctx, c.prof.poll())
			}
			return true, c.start(ctx, "run", quiet+int(noisy.Add(1))-1)
		})
	}()
	late, err := paced(ctx, quietProducers, w.begin, rate, quiet, func(ctx context.Context, i int) error { return c.start(ctx, "run", i) })
	if err := errors.Join(err, <-refilled); err != nil {
		return nil, err
	}
	c.started = quiet + int(noisy.Load())
	return func(row suiteRow, census *storeCensus) error {
		for tenant, g := range c.w.tenants {
			if peak := g.peak.Load(); peak > int64(p.PerTenantCap) {
				return fmt.Errorf("tenant %d ran %d handlers at once", tenant, peak)
			}
		}
		// The open load of the cell is the quiet one.
		row.throughput(w, census.runs[:quiet])
		samples, err := row.openLatency(c.prof, w, rate, census.runs[:quiet], late)
		if err := errors.Join(err, row.percentiles(c.prof, "quiet_", "_ms", samples, 50, 95, 99)); err != nil {
			return err
		}
		noisyRow := suiteRow{}
		noisyRow.throughput(w, census.runs[quiet:])
		row["noisy_per_s"] = noisyRow["runs_per_s"]
		finished := make([]float64, p.QuietTenants)
		for i, run := range census.runs[:quiet] {
			if w.contains(unixMs(dueAt(w.begin, rate, i))) && run.completed < unixMs(w.to) {
				finished[i%p.QuietTenants]++
			}
		}
		if slices.Max(finished) > 0 {
			row["jain"] = jainIndex(finished) // the index has no value when no quiet run finished
		}
		backlog := smallestBacklog(w, census.runs[quiet:])
		row.verify(backlog >= p.PerTenantCap, "the noisy backlog fell to %d runs", backlog)
		return nil
	}, c.drain(ctx)
}

func jainIndex(values []float64) float64 {
	sum, squares := 0.0, 0.0
	for _, v := range values {
		sum += v
		squares += v * v
	}
	return sum * sum / (float64(len(values)) * squares)
}

// smallestBacklog is the least number of started and unfinished runs at any time in the window, from the store.
func smallestBacklog(w window, runs []storedRun) int {
	type change struct {
		at    float64
		delta int
	}
	changes := make([]change, 0, 2*len(runs))
	for _, run := range runs {
		changes = append(changes, change{run.created, 1}, change{run.completed, -1})
	}
	slices.SortFunc(changes, func(a, b change) int { return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(b.delta, a.delta)) })
	at, open := 0, 0
	for ; at < len(changes) && changes[at].at <= unixMs(w.from); at++ {
		open += changes[at].delta
	}
	least := open
	for ; at < len(changes) && changes[at].at < unixMs(w.to); at++ {
		open += changes[at].delta
		least = min(least, open)
	}
	return least
}

// driveMemoWrite does the fixed number of runs with depth runs in flight. A sample is the time of all turns of one run
// inside its handler, divided by the turns. The turns do no work, so it is the cost of one memoized sub-step.
func driveMemoWrite(ctx context.Context, c *cell) (measure, error) {
	var p struct {
		MinSamples int `json:"min_samples"`
	}
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return nil, err
	}
	begin := time.Now()
	if err := c.closed(ctx, begin.Add(time.Duration(c.prof.Session.CellTimeoutS)*time.Second), max(p.MinSamples, c.spec.Depth)); err != nil {
		return nil, err
	}
	return func(row suiteRow, census *storeCensus) error {
		var samples []float64
		for _, ms := range c.w.samples {
			samples = append(samples, ms)
		}
		row.verify(len(samples) >= p.MinSamples && len(samples) == c.started, "%d runs gave %d samples", c.started, len(samples))
		return row.fixed(c.prof, begin, samples, census.runs, "overhead_ms")
	}, c.drain(ctx)
}

// fixed sets the operation time and its median in the metric column.
func (r suiteRow) fixed(p *suiteProfile, begin time.Time, samples []float64, runs []storedRun, metric string) error {
	err := r.latency(p, samples)
	last := 0.0
	for _, run := range runs {
		last = max(last, run.completed)
	}
	r["units"], r["window_s"], r[metric] = len(samples), (last-unixMs(begin))/1000, r["p50_ms"]
	return err
}

// entryTimes maps each run index to the time at which its handler entered the step.
func (w *worker) entryTimes(step string) map[int]time.Time {
	at := map[int]time.Time{}
	for _, entry := range w.entries {
		if i, err := runIndex(entry.workflow); err == nil && entry.step == step {
			at[i] = entry.at
		}
	}
	return at
}

func runIndex(id string) (int, error) {
	var i int
	_, err := fmt.Sscanf(id, "run-%d", &i)
	return i, err
}

func processCPU(usage *syscall.Rusage) int64 { return usage.Utime.Nano() + usage.Stime.Nano() }
