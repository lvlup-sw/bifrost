package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"syscall"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
)

// The crash arms run the worker in its own process. The driver kills it with SIGKILL while each run is inside the hold
// step, and starts a replacement at once. DBOS has no lease and no heartbeat: only a process with the same executor id
// and application version recovers the runs, when it launches. So this is a supervised restart, not a takeover by a
// live peer. The launch puts runs without a queue on the internal queue of the SDK, and claims all of them in the first
// poll, which follows at once.

const crashTable = `
	CREATE TABLE bench_entries (run_id text NOT NULL, step text NOT NULL, worker text NOT NULL,
		elapsed_ms float8 NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp())`

// workerReport is what a worker process prints when it is launched and after each command.
type workerReport struct {
	CPUNs int64 `json:"cpu_ns"`
	Peak  int64 `json:"peak"`
	Held  int   `json:"held"` // slots of the gate

	Shortest map[string]time.Duration `json:"shortest"` // the shortest bodies
}

// startCommand makes a worker process start runs: the scope, the first index, the index after the last one, the clients.
const startCommand = "start %s %d %d %d"

// runWorkerProcess serves one cell until its standard input closes. It reads the commands "settle", "report" and
// startCommand.
func runWorkerProcess(prof *suiteProfile, args []string) error {
	if len(args) != 4 {
		return fmt.Errorf("usage: dbosbench suite-worker <postgres-url> <database> victim|replacement <cell>")
	}
	var spec suiteCell
	if err := decodeStrict([]byte(args[3]), &spec); err != nil {
		return err
	}
	env, err := newEnv(prof, spec)
	if err != nil {
		return err
	}
	ctx := context.Background()
	victim := args[2] == "victim"
	// The takeover starts at the kill, so the replacement opens no connection that it does not need. The replay time starts
	// in the workflow body, so there the pool is warm.
	w, err := openWorker(ctx, env, args[0], args[1], victim || env.arm.entry == "memo-replay")
	if err != nil {
		return err
	}
	w.victim = victim
	if w.log, err = connectHarness(ctx, args[0], args[1]); err != nil {
		return err
	}
	if err := dbos.Launch(w.ctx); err != nil {
		return err
	}
	report := func() error {
		var usage syscall.Rusage
		if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
			return err
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		return json.NewEncoder(os.Stdout).Encode(workerReport{processCPU(&usage), w.bodies.peak.Load(), len(w.gate), w.shortest})
	}
	if err := report(); err != nil {
		return err
	}
	for commands := bufio.NewScanner(os.Stdin); commands.Scan(); {
		if commands.Text() == "settle" {
			if err := flushStatistics(ctx, w.pool, prof.poll()); err != nil {
				return err
			}
			w.forget()
		}
		var scope string
		var first, end, clients int
		if read, _ := fmt.Sscanf(commands.Text(), startCommand, &scope, &first, &end, &clients); read == 4 {
			if err := each(ctx, clients, first, end, func(ctx context.Context, i int) error {
				input, err := env.flow.input(nil, i)
				if err != nil {
					return err
				}
				return w.start(ctx, scope, i, input)
			}); err != nil {
				return err
			}
		}
		if err := report(); err != nil {
			return err
		}
	}
	return errors.Join(w.close(), w.log.conn.Close(ctx))
}

type workerProcess struct {
	command *exec.Cmd
	input   io.WriteCloser
	output  *bufio.Reader
}

// startWorkerProcess returns when the worker is launched. A worker process ends when this process does, because its
// standard input closes then.
func (c *cell) startWorkerProcess(ctx context.Context, role string) (*workerProcess, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	spec, err := json.Marshal(c.spec)
	if err != nil {
		return nil, err
	}
	p := &workerProcess{command: exec.CommandContext(ctx, self, "suite-worker", c.baseURL, c.db, role, string(spec))}
	p.command.Stderr = os.Stderr
	if p.input, err = p.command.StdinPipe(); err != nil {
		return nil, err
	}
	stdout, err := p.command.StdoutPipe()
	if err != nil {
		return nil, err
	}
	p.output = bufio.NewReader(stdout)
	if err := p.command.Start(); err != nil {
		return nil, err
	}
	if _, err := p.report(); err != nil {
		_ = p.kill()
		return nil, fmt.Errorf("the %s did not launch: %w", role, err)
	}
	return p, nil
}

func (p *workerProcess) report() (workerReport, error) {
	var report workerReport
	line, err := p.output.ReadBytes('\n')
	if err != nil {
		return report, err
	}
	return report, json.Unmarshal(line, &report)
}

func (p *workerProcess) ask(command string) (workerReport, error) {
	if _, err := io.WriteString(p.input, command+"\n"); err != nil {
		return workerReport{}, err
	}
	return p.report()
}

// startIn makes a worker process start the runs from first to end-1.
func (c *cell) startIn(p *workerProcess, clients int, scope string, first, end int) error {
	for i := first; i < end; i++ {
		c.issue(scope, i)
	}
	_, err := p.ask(fmt.Sprintf(startCommand, scope, first, end, clients))
	return err
}

// kill returns when the process is gone. It fails if something else ended the process.
func (p *workerProcess) kill() error {
	_ = p.command.Process.Kill()
	_ = p.command.Wait()
	if status := p.command.ProcessState.Sys().(syscall.WaitStatus); status.Signal() != syscall.SIGKILL {
		return fmt.Errorf("the worker did not end by SIGKILL: %s", p.command.ProcessState)
	}
	return nil
}

func (p *workerProcess) stop() error { return errors.Join(p.input.Close(), p.command.Wait()) }

func driveCrash(ctx context.Context, c *cell) (measure, error) {
	var p struct {
		MinSamples int `json:"min_samples"`
	}
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return nil, err
	}
	if c.spec.Depth > c.prof.Contract.MaxExecutingHandlers {
		return nil, fmt.Errorf("%d runs cannot all be inside a handler", c.spec.Depth)
	}
	replay := c.arm.entry == "memo-replay"
	trials := 1
	if !replay {
		var t struct {
			Trials int `json:"trials"`
		}
		if err := decodeStrict(c.spec.Params, &t); err != nil {
			return nil, err
		}
		trials = t.Trials
	}
	begin := time.Now()
	var takeovers []float64
	for range trials {
		ms, err := c.crashTrial(ctx)
		if err != nil {
			return nil, fmt.Errorf("trial %d: %w", len(takeovers), err)
		}
		takeovers = append(takeovers, ms)
	}
	return func(row suiteRow, census *storeCensus) error {
		if replay {
			// The time from the entry of the workflow body in the replacement to the end of its replayed turns.
			samples, err := c.replayTimes(ctx)
			if err != nil {
				return err
			}
			row.verify(len(samples) >= p.MinSamples && len(samples) == c.started, "%d runs gave %d samples", c.started, len(samples))
			return row.fixed(c.prof, begin, samples, census.runs, "overhead_ms")
		}
		row.verify(len(takeovers) >= p.MinSamples, "%d trials gave %d samples", trials, len(takeovers))
		return row.fixed(c.prof, begin, takeovers, census.runs, "takeover_ms")
	}, nil
}

// crashTrial returns the time from the kill to the first handler that a replacement enters again.
func (c *cell) crashTrial(ctx context.Context) (float64, error) {
	var p struct {
		LeaseS int `json:"lease_s"`
	}
	if err := decodeStrict(c.spec.Params, &p); err != nil {
		return 0, err
	}
	victim, err := c.startWorkerProcess(ctx, "victim")
	if err != nil {
		return 0, err
	}
	defer func() { _ = victim.kill() }()
	// Each trial has its own warm-up ids, because a start with a known id starts nothing.
	first, warmups := c.started, c.prof.Contract.WarmupRuns
	trial := first / c.spec.Depth
	if err := errors.Join(c.startIn(victim, c.prof.Contract.Producers, "warm", trial*warmups, (trial+1)*warmups), c.drain(ctx), c.settle(ctx)); err != nil {
		return 0, fmt.Errorf("warm-up: %w", err)
	}
	settled, err := victim.ask("settle")
	if err != nil {
		return 0, err
	}
	if err := c.beginCosts(ctx); err != nil {
		return 0, err
	}
	c.started += c.spec.Depth
	if err := c.startIn(victim, c.spec.Depth, "run", first, c.started); err != nil {
		return 0, err
	}
	for held := 0; held < c.spec.Depth; {
		if err := c.harness.scan(ctx, "SELECT count(*) FROM bench_entries WHERE step = $1", []any{c.flow.hold}, &held); err != nil {
			return 0, err
		}
		held -= first * 2
		if err := pause(ctx, c.prof.poll()); err != nil {
			return 0, fmt.Errorf("%d of %d runs entered the hold step: %w", held, c.spec.Depth, err)
		}
	}
	if err := c.checkCheckpoints(ctx, first); err != nil {
		return 0, err
	}
	killed := time.Now()
	if err := victim.kill(); err != nil {
		return 0, err
	}
	c.cost.workerNs += processCPU(victim.command.ProcessState.SysUsage().(*syscall.Rusage)) - settled.CPUNs
	if c.flow.holdsBody {
		// The pool of a replay is warm, and the server does not have enough connections for two of them.
		if err := c.awaitNoBackends(ctx); err != nil {
			return 0, err
		}
	}
	replacement, err := c.startWorkerProcess(ctx, "replacement")
	if err != nil {
		return 0, err
	}
	defer func() { _ = replacement.kill() }()
	if err := c.drain(ctx); err != nil {
		return 0, err
	}
	report, err := replacement.ask("report")
	if err != nil {
		return 0, err
	}
	c.cost.workerNs += report.CPUNs
	cpu, err := c.readCPU(ctx)
	if err != nil {
		return 0, err
	}
	c.cost.storeNs += cpu.storeNs - c.costStart.storeNs
	if err := c.awaitOpenWork(ctx, 2*time.Duration(p.LeaseS)*time.Second, func() (int, error) {
		last, err := replacement.ask("report")
		report.Peak, report.Shortest = last.Peak, last.Shortest
		return last.Held, err
	}); err != nil {
		return 0, err
	}
	if err := c.flow.checkDelays(report.Shortest); err != nil {
		return 0, err
	}
	if err := replacement.stop(); err != nil {
		return 0, err
	}
	var entries int
	var reentered float64
	if err := c.harness.scan(ctx, `
		SELECT count(*), (min(extract(epoch FROM at) * 1000) FILTER (WHERE step = $1 AND worker = 'replacement'))::float8
		FROM bench_entries WHERE split_part(run_id, '-', 2)::int >= $2`, []any{c.flow.hold, first}, &entries, &reentered); err != nil {
		return 0, err
	}
	// All runs of the trial were held at the kill, which the poll above proves.
	c.peakHandlers = max(c.peakHandlers, int64(c.spec.Depth), report.Peak)
	if err := c.endCounters(ctx); err != nil {
		return 0, err
	}
	c.cost.commits -= int64(entries)
	return reentered - unixMs(killed), nil
}

// checkCheckpoints proves that the operations before the hold step are durable, and that the hold step and the run are
// not finished. It runs before the kill, so that it does not delay the replacement. The census finds a hold step that
// finished between the two, because the replacement then does not enter it.
func (c *cell) checkCheckpoints(ctx context.Context, first int) error {
	want := 0
	for _, op := range c.flow.want(first)[0].ops {
		if op.name == c.flow.hold {
			break
		}
		want++
	}
	var runs int
	if err := c.harness.scan(ctx, `
		SELECT count(*) FROM dbos.workflow_status w WHERE w.status = 'PENDING' AND w.workflow_uuid LIKE 'run-%'
		AND (SELECT count(*) FILTER (WHERE function_name <> $1) = $2 AND count(*) = $2 FROM dbos.operation_outputs o WHERE o.workflow_uuid = w.workflow_uuid)`,
		[]any{c.flow.hold, want}, &runs); err != nil {
		return err
	}
	if runs != c.spec.Depth {
		return fmt.Errorf("%d of %d runs were interrupted after %d checkpoints", runs, c.spec.Depth, want)
	}
	return nil
}

func (c *cell) replayTimes(ctx context.Context) ([]float64, error) {
	var samples []float64
	var ms float64
	err := c.harness.each(ctx, "SELECT elapsed_ms FROM bench_entries WHERE step = $1 AND worker = 'replacement'", []any{c.flow.hold}, []any{&ms}, func() error {
		samples = append(samples, ms)
		return nil
	})
	return samples, err
}
