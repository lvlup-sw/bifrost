package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type verdict struct {
	Verified bool   `json:"step_barrier_verified"`
	Evidence string `json:"evidence"`
}

// runSuiteProbe proves the step durability barrier of each arm in the cells with the real code of that arm.
func runSuiteProbe(prof *suiteProfile, baseURL string, cells []suiteCell, outPath string) error {
	if err := checkPayloadVectors(); err != nil {
		return err
	}
	arms, seen, failed := map[string]verdict{}, map[string]bool{}, []string{}
	var effective *suiteEffective
	for _, spec := range cells {
		env, err := newEnv(prof, spec)
		if err != nil {
			return err
		}
		if key := spec.Arm + string(spec.Params); seen[key] {
			continue
		} else {
			seen[key] = true
		}
		evidence, applied, err := probeArm(env, baseURL)
		if applied != nil && effective == nil {
			effective = applied
		} else if err == nil && *applied != *effective {
			err = fmt.Errorf("the settings %+v differ from those of an earlier arm, %+v", *applied, *effective)
		}
		if err != nil {
			evidence = err.Error()
			failed = append(failed, spec.Arm)
			fmt.Fprintf(os.Stderr, "%s: %v\n", spec.Arm, err)
		}
		v := verdict{err == nil, evidence}
		if earlier, again := arms[spec.Arm]; again {
			v = verdict{earlier.Verified && v.Verified, earlier.Evidence + " | " + v.Evidence}
		}
		arms[spec.Arm] = v
	}
	raw, err := json.MarshalIndent(map[string]any{"profile_sha256": prof.sha256, "effective": effective, "arms": arms}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(outPath, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	if len(failed) > 0 {
		return fmt.Errorf("the step durability barrier is not proven for %s", strings.Join(slices.Compact(failed), ", "))
	}
	return nil
}

// suiteEffective holds the settings that are in effect: the slots of the clients, the connections of the pool that are left
// for the worker, the size of the gate, the queue in the store and the retry policy that the worker gives to a step.
type suiteEffective struct {
	Producers            int         `json:"producers"`
	MaxExecutingHandlers int         `json:"max_executing_handlers"`
	ClientPollMs         int         `json:"client_poll_ms"`
	WorkerDBConnections  int         `json:"worker_db_connections"`
	Retry                retryPolicy `json:"retry"`
}

// barrierProbe reads the store through a separate connection when a handler starts and when a workflow body returns.
// It thus sees committed rows only.
type barrierProbe struct {
	c    *cell
	ctx  context.Context
	want map[string][]wantOp

	mu       sync.Mutex
	attempts map[string]int
	entries  int
	returns  int
	err      error
	meeting  *meeting
}

// meeting holds the arms of one run until all of them are inside their bodies.
type meeting struct {
	inside atomic.Int64
	all    chan struct{}
}

// entered checks that the store has exactly the operations before the one that starts now.
func (p *barrierProbe) entered(id, step string) {
	if p.meeting != nil {
		if step == "arm" && int(p.meeting.inside.Add(1)) == p.c.flow.parallel {
			close(p.meeting.all)
		}
		if step == "arm" {
			select {
			case <-p.meeting.all:
			case <-p.ctx.Done():
			}
		}
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.entries++
	p.attempts[id+" "+step]++
	number := p.attempts[id+" "+step]
	for at, op := range p.want[id] {
		if op.name == step {
			if number -= op.entries; number <= 0 {
				p.compare(id, "at the entry of "+step, p.want[id][:at], op.parallel)
				return
			}
		}
	}
	p.err = errors.Join(p.err, fmt.Errorf("%s entered %s more often than declared", id, step))
}

// returned checks that all operations are stored while the run is not terminal.
func (p *barrierProbe) returned(id string) {
	if p.meeting != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.returns++
	p.compare(id, "at the return of the workflow", p.want[id], false)
}

func (p *barrierProbe) compare(id, when string, want []wantOp, parallel bool) {
	var status string
	var stored []string
	if err := p.c.harness.scan(p.ctx, `
		SELECT status, ARRAY(SELECT function_name FROM dbos.operation_outputs o WHERE o.workflow_uuid = w.workflow_uuid ORDER BY function_id)
		FROM dbos.workflow_status w WHERE workflow_uuid = $1`, []any{id}, &status, &stored); err != nil {
		p.err = errors.Join(p.err, err)
		return
	}
	var names []string
	for _, op := range want {
		if op.optional && !slices.Contains(stored, op.name) || parallel && op.parallel {
			continue
		}
		names = append(names, op.name)
	}
	if parallel {
		stored = slices.DeleteFunc(stored, func(name string) bool {
			return slices.ContainsFunc(p.want[id], func(op wantOp) bool { return op.parallel && op.name == name })
		})
	}
	if status != "PENDING" || !slices.Equal(names, stored) {
		p.err = errors.Join(p.err, fmt.Errorf("%s of %s the store has %s %v, not PENDING %v", when, id, status, stored, names))
	}
}

// probeArm returns the evidence and the settings that the arm ran with. The settings are nil if no cell opened.
func probeArm(env suiteEnv, baseURL string) (string, *suiteEffective, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(env.prof.Session.CellTimeoutS)*time.Second)
	defer cancel()
	// Ten consecutive indexes contain each branch, and fault_every of them contain a faulty run.
	runs := max(10, env.prof.Contract.Retry.FaultEvery)
	separate := env.arm.separate
	env.arm.separate = false
	evidence, applied, err := probeBarrier(ctx, env, baseURL, runs, separate)
	if err != nil || !separate {
		return evidence, applied, err
	}
	env.arm.separate, env.spec.Depth = true, runs
	crashed, err := probeCrash(ctx, env, baseURL)
	return evidence + "; " + crashed, applied, err
}

func probeBarrier(ctx context.Context, env suiteEnv, baseURL string, runs int, separate bool) (_ string, applied *suiteEffective, err error) {
	c, err := openCell(ctx, env, baseURL)
	if err != nil {
		return "", nil, err
	}
	defer c.close()
	defer func() { err = c.explain(ctx, err) }()
	applied = &c.applied
	probe := &barrierProbe{c: c, ctx: ctx, want: map[string][]wantOp{}, attempts: map[string]int{}}
	entries := 0
	for i := range runs {
		for _, want := range c.flow.want(i) {
			probe.want[fmt.Sprintf("run-%d%s", i, want.child)] = want.ops
			for _, op := range want.ops {
				entries += op.entries
				if separate && op.name == c.flow.hold {
					entries-- // no process dies here
				}
			}
		}
	}
	if c.flow.ordered {
		// The SDK runs the body of a transaction step in a savepoint, so xmin of the outbox row is a subtransaction id.
		if err := c.harness.exec(ctx, "ALTER TABLE bench_outbox ADD COLUMN writer xid8 DEFAULT pg_current_xact_id()"); err != nil {
			return "", applied, err
		}
	}
	c.w.probe.Store(probe)
	c.started = runs
	if err := c.serve(ctx, "run", runs); err != nil {
		return "", applied, err
	}
	if probe.err != nil {
		return "", applied, probe.err
	}
	if probe.entries != entries || probe.returns != len(probe.want) {
		return "", applied, fmt.Errorf("%d of %d handler entries and %d of %d returns were seen", probe.entries, entries, probe.returns, len(probe.want))
	}
	evidence := fmt.Sprintf("%d runs: at each of %d handler entries a second connection saw exactly the earlier operations of the workflow, "+
		"and at each of %d returns all of them, in state PENDING", runs, probe.entries, probe.returns)
	if !separate {
		if _, err := c.census(ctx); err != nil {
			return "", applied, fmt.Errorf("census: %w", err)
		}
	}
	if c.flow.ordered {
		if err := c.checkAtomicity(ctx, runs); err != nil {
			return "", applied, err
		}
		evidence += "; the outbox row and the checkpoint have one transaction id; a rolled back order left no order and no run"
	}
	if c.flow.parallel > 0 {
		if err := c.checkParallel(ctx, runs); err != nil {
			return "", applied, err
		}
		evidence += fmt.Sprintf("; the %d arms of a run were inside their bodies at the same time", c.flow.parallel)
	}
	return evidence, applied, nil
}

// checkParallel starts one more run whose arms do not end before all of them began.
func (c *cell) checkParallel(ctx context.Context, run int) error {
	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	probe := &barrierProbe{c: c, ctx: short, meeting: &meeting{all: make(chan struct{})}}
	c.w.probe.Store(probe)
	if err := errors.Join(c.start(ctx, "run", run), c.drain(ctx)); err != nil {
		return err
	}
	if inside := probe.meeting.inside.Load(); short.Err() != nil || int(inside) != c.flow.parallel {
		return fmt.Errorf("the arms of a run did not run at the same time: %d entered, %d expected", inside, c.flow.parallel)
	}
	return nil
}

// checkSettings compares the settings that are in effect with the profile.
func (c *cell) checkSettings(ctx context.Context) error {
	limits := c.prof.Contract
	c.applied = suiteEffective{cap(c.w.clients), cap(c.w.gate), limits.ClientPollMs, int(c.w.pool.Config().MaxConns) - cap(c.w.clients), c.w.retry}
	if c.applied.MaxExecutingHandlers != limits.MaxExecutingHandlers || c.applied.Producers != limits.Producers || c.applied.WorkerDBConnections != limits.WorkerDBConnections {
		return fmt.Errorf("the gate or the pool does not have the size of the profile: %+v", c.applied)
	}
	var durable string // on a connection of the engine, because a connection can have its own synchronous_commit
	if err := c.w.pool.QueryRow(ctx, "SELECT concat_ws(' ', current_setting('fsync'), current_setting('full_page_writes'), current_setting('synchronous_commit'))").Scan(&durable); err != nil {
		return err
	}
	if durable != "on on on" {
		return fmt.Errorf("a commit of the engine is not durable: fsync, full_page_writes and synchronous_commit are %s", durable)
	}
	seen := 0
	var name string
	var pollMs float64
	var have [4]int // the caps: global, worker, global for a partition, worker for a partition; only the tenant queues have one
	if err := c.harness.each(ctx, `SELECT name, polling_interval_sec * 1000, coalesce(concurrency, 0), coalesce(worker_concurrency, 0),
		coalesce(partition_concurrency, 0), coalesce(partition_worker_concurrency, 0) FROM dbos.queues`, nil,
		[]any{&name, &pollMs, &have[0], &have[1], &have[2], &have[3]}, func() error {
			seen++
			wantPoll, handlers, want := float64(limits.ClientPollMs), limits.MaxExecutingHandlers, [4]int{}
			switch name {
			case queueStock:
				wantPoll = 1000
			case queueTenantsGlobal:
				want = [4]int{handlers, 0, c.flow.tenantCap, 0}
			case queueTenantsWorker:
				want = [4]int{0, handlers, 0, c.flow.tenantCap}
			}
			if name != queueStock {
				c.applied.ClientPollMs = int(pollMs)
			}
			if pollMs != wantPoll || have != want {
				return fmt.Errorf("queue %s polls each %v ms with the caps %v, not each %v ms with %v", name, pollMs, have, wantPoll, want)
			}
			return nil
		}); err != nil {
		return err
	}
	if seen != len(c.arm.queues) {
		return fmt.Errorf("the store has %d queues, not %d", seen, len(c.arm.queues))
	}
	return nil
}

func (c *cell) checkAtomicity(ctx context.Context, runs int) error {
	var together int
	if err := c.harness.scan(ctx, `
		SELECT count(*) FROM bench_outbox x JOIN dbos.operation_outputs o ON o.workflow_uuid = 'run-' || x.order_id AND o.xmin = x.writer::xid
		WHERE x.order_id >= 0`, nil, &together); err != nil {
		return err
	}
	if together != runs {
		return fmt.Errorf("%d of %d outbox rows have the transaction of their checkpoint", together, runs)
	}
	c.w.abort = errors.New("rolled back by the probe")
	if err := c.start(ctx, "run", runs); !errors.Is(err, c.w.abort) {
		return fmt.Errorf("the admission did not roll back: %v", err)
	}
	var left int
	if err := c.harness.scan(ctx, `
		SELECT (SELECT count(*) FROM bench_order WHERE order_id = $1) + (SELECT count(*) FROM dbos.workflow_status WHERE workflow_uuid = 'run-' || $1::text)`,
		[]any{runs}, &left); err != nil {
		return err
	}
	if left != 0 {
		return fmt.Errorf("a rolled back admission left %d rows", left)
	}
	return nil
}

func probeCrash(ctx context.Context, env suiteEnv, baseURL string) (_ string, err error) {
	c, err := openCell(ctx, env, baseURL)
	if err != nil {
		return "", err
	}
	defer c.close()
	defer func() { err = c.explain(ctx, err) }()
	if _, err := c.crashTrial(ctx); err != nil {
		return "", err
	}
	if _, err := c.census(ctx); err != nil {
		return "", fmt.Errorf("census: %w", err)
	}
	return fmt.Sprintf("SIGKILL inside %s of %d runs left exactly the earlier operations, and the replacement ran none of them again", c.flow.hold, env.spec.Depth), nil
}
