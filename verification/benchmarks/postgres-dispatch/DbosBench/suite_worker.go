package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	benchVersion    = "bench-v1"
	benchExecutor   = "bench-worker"
	shutdownTimeout = 10 * time.Second
)

// suiteEnv is what a cell and its worker both know.
type suiteEnv struct {
	prof *suiteProfile
	spec suiteCell
	arm  suiteArm
	flow workload
	// warmupRuns comes from the cell, because a workload can set its own number.
	warmupRuns int
}

func newEnv(prof *suiteProfile, spec suiteCell) (suiteEnv, error) {
	arm, known := suiteArms[spec.Arm]
	if !known {
		return suiteEnv{}, fmt.Errorf("unknown arm %q", spec.Arm)
	}
	if spec.Entry != arm.entry || spec.Load != arm.load || spec.Depth < 1 {
		return suiteEnv{}, fmt.Errorf("arm %s runs entry %s with load %s, not %s with %s at depth %d", spec.Arm, arm.entry, arm.load, spec.Entry, spec.Load, spec.Depth)
	}
	var p struct {
		WarmupRuns int `json:"warmup_runs"`
	}
	if err := decodeStrict(spec.Params, &p); err != nil {
		return suiteEnv{}, err
	}
	env := suiteEnv{prof: prof, spec: spec, arm: arm, warmupRuns: p.WarmupRuns}
	var err error
	env.flow, err = arm.flow(&env)
	return env, err
}

// suiteLogger drops two kinds of messages that the SDK logs as errors in a correct run: each step retry, whose attempts
// the census reads from the store, and the queue poll that a shutdown cancels.
type suiteLogger struct{ slog.Handler }

func (h suiteLogger) Handle(ctx context.Context, r slog.Record) error {
	drop := r.Message == "step failed, retrying"
	r.Attrs(func(a slog.Attr) bool {
		err, isError := a.Value.Any().(error)
		drop = drop || isError && errors.Is(err, context.Canceled)
		return !drop
	})
	if drop {
		return nil
	}
	return h.Handler.Handle(ctx, r)
}
func (h suiteLogger) WithAttrs(a []slog.Attr) slog.Handler {
	return suiteLogger{h.Handler.WithAttrs(a)}
}
func (h suiteLogger) WithGroup(g string) slog.Handler { return suiteLogger{h.Handler.WithGroup(g)} }

func newSuiteLogger() *slog.Logger {
	return slog.New(suiteLogger{slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})})
}

// harnessConn runs the statements of the harness. They have no statement statistics, and each adds exactly one commit
// to the database, because the simple protocol needs no separate prepare. The cost columns leave those commits out.
type harnessConn struct {
	mu      sync.Mutex
	conn    *pgx.Conn
	commits int64
}

func connectHarness(ctx context.Context, baseURL, dbName string) (*harnessConn, error) {
	config, err := pgx.ParseConfig(dbURL(baseURL, dbName, harnessTag))
	if err != nil {
		return nil, err
	}
	config.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	config.RuntimeParams["max_parallel_workers_per_gather"] = "0" // a parallel worker adds commits of its own
	conn, err := pgx.ConnectConfig(ctx, config)
	return &harnessConn{conn: conn}, err
}

func (h *harnessConn) exec(ctx context.Context, sql string, args ...any) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.commits++
	_, err := h.conn.Exec(ctx, commentPrefix+sql, args...)
	return err
}

func (h *harnessConn) scan(ctx context.Context, sql string, args []any, into ...any) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.commits++
	return h.conn.QueryRow(ctx, commentPrefix+sql, args...).Scan(into...)
}

// each calls body for each row after it scanned the row into the targets.
func (h *harnessConn) each(ctx context.Context, sql string, args []any, into []any, body func() error) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.commits++
	rows, err := h.conn.Query(ctx, commentPrefix+sql, args...)
	if err != nil {
		return err
	}
	_, err = pgx.ForEachRow(rows, into, body)
	return err
}

func openPool(ctx context.Context, url string, size int, warm bool) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	config.MaxConns = int32(size)
	if warm {
		config.MinConns = config.MaxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil || !warm {
		return pool, err
	}
	// MinConns fills the pool in the background, so hold all connections once to make sure that they exist.
	conns := make([]*pgxpool.Conn, 0, size)
	for range size {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return nil, err
		}
		conns = append(conns, conn)
	}
	for _, conn := range conns {
		conn.Release()
	}
	return pool, nil
}

// flushSQL makes a connection report its counters. It reads a table, because PostgreSQL skips the report of a backend that
// has nothing but commits to report.
const flushSQL = "SELECT pg_stat_force_next_flush() FROM pg_database LIMIT 1"

// flushStatistics makes each connection of the pool report its counters now. PostgreSQL otherwise keeps the last counts of
// a connection back for 10 s or until its end, so the warm-up would leak into the measured cell. A connection that the
// engine uses at this moment gets its turn in a later round. Only the LISTEN connection of the SDK never returns to the
// pool. It has been idle since the launch, for more than a second, and can hold back only the commit of its LISTEN.
func flushStatistics(ctx context.Context, pool *pgxpool.Pool, poll time.Duration) error {
	reported := []uint32{}
	report := func(conn *pgxpool.Conn) error {
		defer conn.Release()
		pid := conn.Conn().PgConn().PID()
		if slices.Contains(reported, pid) {
			return nil
		}
		reported = append(reported, pid)
		_, err := conn.Exec(ctx, flushSQL)
		return err
	}
	for {
		var errs []error
		for _, conn := range pool.AcquireAllIdle(ctx) {
			errs = append(errs, report(conn))
		}
		if err := errors.Join(errs...); err != nil {
			return err
		}
		left := 0
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND application_name = current_setting('application_name') AND pid <> ALL($1::bigint[])
			AND NOT (state = 'idle' AND clock_timestamp() - state_change > interval '1 second')`, reported).Scan(&left); err != nil || left == 0 {
			return err
		}
		if err := pause(ctx, poll); err != nil {
			return err
		}
	}
}

type gauge struct{ now, peak, done atomic.Int64 }

func (g *gauge) enter() (leave func()) {
	now := g.now.Add(1)
	for peak := g.peak.Load(); now > peak && !g.peak.CompareAndSwap(peak, now); peak = g.peak.Load() {
	}
	return func() { g.now.Add(-1); g.done.Add(1) }
}

type handlerEntry struct {
	workflow, step string
	at             time.Time
}

// worker is one DBOS executor with the workflow of one arm, and the clients that start and signal its runs. Both use one
// pool. It records handler entries in memory. A worker process that the driver kills loses its memory, so there the entries
// go to a table through the log connection.
type worker struct {
	suiteEnv
	ctx     dbos.Context
	pool    *pgxpool.Pool
	data    *dbos.DataSource
	queues  map[string]dbos.Queue
	run     func(id string, input any) error // starts a run in this process
	clients chan struct{}                    // one slot for each client call that may use the pool
	abort   error                            // the probe sets it to roll the admission transactions back
	gate    chan struct{}                    // one slot for each executing handler; a harness limit, not a DBOS feature
	retry   retryPolicy
	bodies  gauge
	tenants map[int]*gauge

	mu       sync.Mutex
	entries  []handlerEntry
	samples  map[string]float64
	shortest map[string]time.Duration // the shortest body of each step that must take some time

	tokens atomic.Pointer[chan struct{}] // the refill signals of a closed load
	probe  atomic.Pointer[barrierProbe]

	log    *harnessConn
	victim bool
}

func openWorker(ctx context.Context, env suiteEnv, baseURL, dbName string, warm bool) (*worker, error) {
	limits := env.prof.Contract
	w := &worker{suiteEnv: env, queues: map[string]dbos.Queue{}, gate: make(chan struct{}, limits.MaxExecutingHandlers), clients: make(chan struct{}, limits.Producers),
		retry: retryPolicy{limits.Retry.MaxAttempts, limits.Retry.DelayMs}, tenants: map[int]*gauge{}, samples: map[string]float64{}, shortest: map[string]time.Duration{}}
	var err error
	if w.pool, err = openPool(ctx, dbURL(baseURL, dbName, "dbos-worker"), limits.WorkerDBConnections+limits.Producers, warm); err != nil {
		return nil, err
	}
	// The SDK stores the deadline of a context as the timeout of each run, so the engine does not get the one of the cell.
	if w.ctx, err = dbos.NewContext(context.WithoutCancel(ctx), dbos.Config{SystemDBPool: w.pool, AppName: appName, ApplicationVersion: benchVersion,
		ExecutorID: benchExecutor, Logger: newSuiteLogger()}); err != nil {
		return nil, err
	}
	if w.data, err = dbos.NewDataSource(w.ctx, w.pool); err != nil {
		return nil, err
	}
	for _, name := range env.arm.queues {
		options := append(env.queueOptions(name), dbos.WithQueueOnConflict(dbos.QueueConflictAlwaysUpdate))
		if w.queues[name], err = dbos.RegisterQueue(w.ctx, name, options...); err != nil {
			return nil, err
		}
	}
	// A queue that is added after the launch waits for the next one-second tick of the SDK.
	dbos.ListenQueues(w.ctx, env.arm.queues...)
	env.flow.register(w)
	return w, nil
}

func (w *worker) close() error {
	err := dbos.Shutdown(w.ctx, shutdownTimeout)
	w.pool.Close()
	return err
}

// client takes one of the slots for client calls. It waits for one without a time limit of its own.
func (w *worker) client(ctx context.Context) (done func(), err error) {
	select {
	case w.clients <- struct{}{}:
		return func() { <-w.clients }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// start starts run i of a scope. The scope of the measured runs is "run"; the census leaves "warm" out.
func (w *worker) start(ctx context.Context, scope string, i int, input any) error {
	done, err := w.client(ctx)
	if err != nil {
		return err
	}
	defer done()
	if len(w.arm.queues) == 0 {
		return w.run(runID(scope, i), input)
	}
	options := []dbos.EnqueueOption{dbos.WithEnqueueWorkflowID(runID(scope, i)), dbos.WithEnqueueApplicationVersion(benchVersion)}
	if w.flow.tenant != nil {
		options = append(options, dbos.WithEnqueueQueuePartitionKey(fmt.Sprintf("tenant-%d", w.flow.tenant(i))))
	}
	enqueue := func(input any, options ...dbos.EnqueueOption) error {
		_, err := dbos.Enqueue[any](w.ctx, w.arm.queues[0], runWorkflow, input, options...)
		return err
	}
	if !w.flow.ordered {
		return enqueue(input, options...)
	}
	order := i
	if scope != "run" {
		order = -1 - i
	}
	return pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO bench_order(order_id, amount, written_at) VALUES ($1, $2, clock_timestamp())", order, orderAmount(order)); err != nil {
			return err
		}
		return errors.Join(enqueue(order, append(options, dbos.WithEnqueueTransaction(tx))...), w.abort)
	})
}

// signal sends the signal of a run. An idempotency key makes a repeated send harmless.
func (w *worker) signal(ctx context.Context, id string, i int) error {
	done, err := w.client(ctx)
	if err != nil {
		return err
	}
	defer done()
	topic, message := w.flow.signal(i)
	return dbos.Send(w.ctx, id, message, topic, dbos.WithIdempotencyKey(id+"-signal"))
}

func runID(scope string, i int) string { return fmt.Sprintf("%s-%d", scope, i) }

// occupy takes a slot of the gate for an executing handler.
func (w *worker) occupy() (release func()) {
	w.gate <- struct{}{}
	leave := w.bodies.enter()
	return func() { leave(); <-w.gate }
}

// enter records that the body of a step starts in a slot of the gate. leave must follow when the body ends.
func (w *worker) enter(id, step string) (leave func(), err error) {
	release := w.occupy()
	if err := w.record(id, step); err != nil {
		release()
		return nil, err
	}
	begin := time.Now()
	return func() {
		w.took(step, time.Since(begin))
		release()
	}, nil
}

func (w *worker) record(id, step string) error {
	if err := w.logEntry(id, step, 0); err != nil {
		return err
	}
	w.mu.Lock()
	w.entries = append(w.entries, handlerEntry{id, step, time.Now()})
	w.mu.Unlock()
	if probe := w.probe.Load(); probe != nil {
		probe.entered(id, step)
	}
	return nil
}

func (w *worker) took(step string, body time.Duration) {
	if w.flow.delays[step] == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if least, timed := w.shortest[step]; !timed || body < least {
		w.shortest[step] = body
	}
}

// checkDelays compares the shortest bodies with the time that they must take. The tolerance covers the timer of the runtime.
func (f workload) checkDelays(shortest map[string]time.Duration) error {
	for step, delay := range f.delays {
		if least, timed := shortest[step]; delay > 0 && (!timed || least < delay-time.Millisecond) {
			return fmt.Errorf("a body of %s ended after %v, not after %v", step, least, delay)
		}
	}
	return nil
}

func (w *worker) logEntry(id, step string, elapsedMs float64) error {
	if w.log == nil || !measuredRun(id) {
		return nil
	}
	role := "replacement"
	if w.victim {
		role = "victim"
	}
	return w.log.exec(context.Background(), "INSERT INTO bench_entries(run_id, step, worker, elapsed_ms) VALUES ($1, $2, $3, $4)", id, step, role, elapsedMs)
}

// reached records that the workflow body got to a place, and holds a measured run there in the process that dies.
func (w *worker) reached(id, place string, elapsedMs float64) error {
	if err := w.logEntry(id, place, elapsedMs); err != nil {
		return err
	}
	w.holdVictim(id)
	return nil
}

// holdVictim does not return for a measured run of the process that dies.
func (w *worker) holdVictim(id string) {
	if w.victim && measuredRun(id) {
		select {}
	}
}

func (w *worker) returning(wf dbos.Context) {
	if probe := w.probe.Load(); probe != nil {
		probe.returned(workflowID(wf))
	}
}

// refill reports the return of the last handler of a run to a closed load.
func (w *worker) refill() {
	if tokens := w.tokens.Load(); tokens != nil {
		*tokens <- struct{}{}
	}
}

func (w *worker) sample(id string, ms float64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.samples[id] = ms
}

// forget drops what the warm-up recorded.
func (w *worker) forget() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.entries, w.samples, w.shortest = nil, map[string]float64{}, map[string]time.Duration{}
	w.bodies.peak.Store(0)
	for tenant := range w.tenants {
		w.tenants[tenant] = &gauge{}
	}
}

func msBetween(from, to time.Time) float64 { return float64(to.Sub(from)) / float64(time.Millisecond) }
