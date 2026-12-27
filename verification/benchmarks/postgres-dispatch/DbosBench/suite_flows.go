package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
)

// Queues of the suite arms. An arm without a queue starts its runs with RunWorkflow in the worker process, which needs no
// claim and no poll. A cap of a queue counts a run from its claim to its end, also while the run waits. So a queue has no
// cap, which is the default of the vendor, and the gate of the worker limits the executing handlers of each arm. Only the
// queues of the tenants have caps, because the cap is their workload.
const (
	queueBench         = "bench"          // runs that start in the transaction of the caller, which needs a queue
	queueParent        = "parent"         // runs that wait for queued children
	queueWork          = "work"           // queued children
	queueStock         = "stock"          // SDK defaults: also no cap, but a poll each second
	queueTenantsGlobal = "tenants-global" // caps counted in PostgreSQL over all processes
	queueTenantsWorker = "tenants-worker" // caps counted in each process, as the vendor recommends
)

func (e *suiteEnv) queueOptions(name string) []dbos.QueueOption {
	handlers := e.prof.Contract.MaxExecutingHandlers
	poll := dbos.WithQueueBasePollingInterval(e.prof.poll())
	switch name {
	case queueBench, queueParent, queueWork:
		return []dbos.QueueOption{poll}
	case queueTenantsGlobal:
		return []dbos.QueueOption{dbos.WithGlobalConcurrency(handlers), dbos.WithPartitionConcurrency(e.flow.tenantCap), poll}
	case queueTenantsWorker:
		return []dbos.QueueOption{dbos.WithWorkerConcurrency(handlers), dbos.WithPartitionWorkerConcurrency(e.flow.tenantCap), poll}
	case queueStock:
		return nil
	}
	panic("unknown queue " + name)
}

// suiteArm is one arm of ../matrix.json. Runs start on the first queue, or directly in the worker if there is none.
type suiteArm struct {
	entry, load string
	queues      []string
	flow        func(*suiteEnv) (workload, error)
	drive       func(context.Context, *cell) (measure, error)
	separate    bool // the worker is its own process, which the driver kills
}

var suiteArms = map[string]suiteArm{
	"dbos-wf-fork4":              {"fork4", "closed", nil, forkFlow(4, directArms), driveClosed, false},
	"dbos-wf-fork4-queued":       {"fork4", "closed", []string{queueParent, queueWork}, forkFlow(4, queuedArms), driveClosed, false},
	"dbos-wf-fork4-steps":        {"fork4", "closed", nil, forkFlow(4, stepArms), driveClosed, false},
	"dbos-wf-fork8":              {"fork8", "closed", nil, forkFlow(8, directArms), driveClosed, false},
	"dbos-wf-fork8-steps":        {"fork8", "closed", nil, forkFlow(8, stepArms), driveClosed, false},
	"dbos-wf-branch-loop":        {"branch-loop", "closed", nil, branchLoopFlow, driveClosed, false},
	"dbos-wf-saga-0":             {"saga-0", "closed", nil, sagaFlow(noFault), driveClosed, false},
	"dbos-stock-wf-saga-0":       {"saga-0", "closed", []string{queueStock}, sagaFlow(noFault), driveClosed, false},
	"dbos-wf-saga-retry":         {"saga-retry", "closed", nil, sagaFlow(transientFault), driveClosed, false},
	"dbos-wf-saga-compensate":    {"saga-compensate", "closed", nil, sagaFlow(terminalFault), driveClosed, false},
	"dbos-wf-fork4-paced":        {"fork4-paced", "open", nil, forkFlow(4, directArms), driveOpen, false},
	"dbos-wf-fork4-paced-queued": {"fork4-paced", "open", []string{queueParent, queueWork}, forkFlow(4, queuedArms), driveOpen, false},
	"dbos-wf-branch-loop-paced":  {"branch-loop-paced", "open", nil, branchLoopFlow, driveOpen, false},
	"dbos-wf-saga-0-paced":       {"saga-0-paced", "open", nil, sagaFlow(noFault), driveOpen, false},

	"dbos-wf-sleep-timers":        {"sleep-timers", "parked", nil, sleepFlow, driveTimers, false},
	"dbos-wf-signal-late":         {"signal-late", "parked", nil, waitFlow("bench.ready", false, signalValue, applySignal), driveSignals, false},
	"dbos-wf-approval":            {"approval", "parked", nil, waitFlow("approve", false, approvalOf, applyApproval), driveSignals, false},
	"dbos-wf-signal-early":        {"signal-early", "closed", nil, waitFlow("bench.ready", true, signalValue, applySignal), driveClosed, false},
	"dbos-wf-tx-admit-emit":       {"tx-admit-emit", "closed", []string{queueBench}, admitFlow, driveClosed, false},
	"dbos-wf-tx-admit-emit-paced": {"tx-admit-emit-paced", "open", []string{queueBench}, admitFlow, driveOpen, false},

	"dbos-c1-global-partition-noisy-neighbor":   {"noisy-neighbor", "open", []string{queueTenantsGlobal}, tenantFlow, driveTenants, false},
	"dbos-c1-worker-partition-noisy-neighbor":   {"noisy-neighbor", "open", []string{queueTenantsWorker}, tenantFlow, driveTenants, false},
	"dbos-wf-payload-io-matrix":                 {"payload-io-matrix", "closed", nil, payloadFlow, driveClosed, false},
	"dbos-c3-supervised-restart-crash-takeover": {"crash-takeover", "fixed", nil, crashFlow, driveCrash, true},
	"dbos-wf-memo-write":                        {"memo-write", "fixed", nil, memoFlow(false), driveMemoWrite, false},
	"dbos-wf-memo-replay":                       {"memo-replay", "fixed", nil, memoFlow(true), driveCrash, true},
}

// recoveryQueue is the queue of the SDK on which a process that starts again puts the runs that had no queue.
const recoveryQueue = "_dbos_internal_queue"

// storedQueue is the queue name that DBOS keeps for a finished run of the arm.
func (a suiteArm) storedQueue() string {
	switch {
	case a.separate:
		return recoveryQueue
	case len(a.queues) > 0:
		return a.queues[0]
	}
	return ""
}

// workload is the graph of one arm and the store content that a run index implies.
type workload struct {
	register  func(*worker)
	input     func(c *cell, i int) (any, error)
	want      func(i int) []wantRun
	signal    func(i int) (topic string, message any) // absent when no run waits for a signal
	early     bool                                    // the signal goes out as soon as the start call returns
	ordered   bool                                    // a transaction inserts an order and starts the run
	tenant    func(i int) int                         // the queue partition; tenant 0 is the noisy one
	tenantCap int
	delays    map[string]time.Duration // the least time that the body of a step takes
	carries   bool                     // the input of each run has a payload, which the census compares
	hold      string                   // the place in which the first worker process dies
	holdsBody bool                     // the place is in the workflow body after the last operation, so DBOS stores nothing for it

	childQueue string // empty for children that start in the process of their parent
	parallel   int    // the arms of a run that can be inside their bodies at the same time
}

// wantRun is a workflow that a run index implies: the run itself first, then its children.
type wantRun struct {
	workflow string
	child    string // the id suffix; empty for the run itself
	output   any
	ops      []wantOp
}

// wantOp is one row of dbos.operation_outputs. A nil output is not compared. A func() any is evaluated only then.
type wantOp struct {
	name     string
	output   any
	entries  int // handler entries; zero for an operation of the SDK
	failed   bool
	optional bool
	parallel bool // runs beside the other parallel operations, so they are not a barrier for each other
}

func did(name string, output any) wantOp { return wantOp{name: name, output: output, entries: 1} }

// step runs body as a checkpointed DBOS step behind the step gate of the worker.
func step[R any](w *worker, wf dbos.Context, name string, body func() (R, error), options ...dbos.StepOption) (R, error) {
	return dbos.RunAsStep(wf, gated(w, wf, name, body), append(options, dbos.WithStepName(name))...)
}

func gated[R any](w *worker, wf dbos.Context, name string, body func() (R, error)) dbos.Step[R] {
	id := workflowID(wf)
	return func(context.Context) (R, error) {
		leave, err := w.enter(id, name)
		if err != nil {
			return *new(R), err
		}
		defer leave()
		return body()
	}
}

// registerRun registers the workflow of a run and keeps the call that starts it in this process.
func registerRun[P, R any](w *worker, run dbos.Workflow[P, R]) {
	dbos.RegisterWorkflow(w.ctx, run, dbos.WithWorkflowName(runWorkflow))
	w.run = func(id string, input any) error {
		_, err := dbos.RunWorkflow(w.ctx, run, input.(P), dbos.WithWorkflowID(id))
		return err
	}
}

func workflowID(wf dbos.Context) string {
	id, err := dbos.GetWorkflowID(wf)
	if err != nil {
		panic(err) // reachable only outside a workflow
	}
	return id
}

func intInput(_ *cell, i int) (any, error) { return i, nil }

const armWorkflow, escalationWorkflow, runWorkflow = "arm", "escalation", "run"

// awaited is the pair of operations that DBOS records for a child: its start, then the read of its result.
func awaited(workflow string, output any) (start, result wantOp) {
	return wantOp{name: workflow}, wantOp{name: "DBOS.getResult", output: output}
}

// forkArms is the form of the arms of a fork. A child workflow has its own row and result, and DBOS recovers it on its own.
type forkArms int

const (
	directArms forkArms = iota // child workflows that start at once in the process of their parent
	queuedArms                 // child workflows on a queue, so that another worker can claim an arm
	stepArms                   // parallel steps of the parent (dbos.Go)
)

func forkFlow(arms int, form forkArms) func(*suiteEnv) (workload, error) {
	return func(env *suiteEnv) (workload, error) {
		childQueue := ""
		if form == queuedArms {
			childQueue = queueWork
		}
		return workload{
			input:      intInput,
			parallel:   arms,
			childQueue: childQueue,
			register: func(w *worker) {
				arm := func(wf dbos.Context, value int) (int, error) {
					defer w.returning(wf)
					return step(w, wf, "arm", func() (int, error) { return value, nil })
				}
				dbos.RegisterWorkflow(w.ctx, arm, dbos.WithWorkflowName(armWorkflow))
				start := func(wf dbos.Context, value int) (func() (int, error), error) {
					if form == stepArms {
						done, err := dbos.Go(wf, gated(w, wf, "arm", func() (int, error) { return value, nil }), dbos.WithStepName("arm"))
						return func() (int, error) { o := <-done; return o.Result, o.Err }, err
					}
					var options []dbos.WorkflowOption
					if form == queuedArms {
						options = append(options, dbos.WithQueue(w.queues[childQueue]))
					}
					child, err := dbos.RunWorkflow(wf, arm, value, options...)
					// Only the result of a queued child is polled.
					return func() (int, error) { return child.GetResult(dbos.WithHandlePollingInterval(w.prof.poll())) }, err
				}
				registerRun(w, func(wf dbos.Context, i int) (int, error) {
					defer w.returning(wf)
					base, err := step(w, wf, "prepare", func() (int, error) { return i * arms, nil })
					if err != nil {
						return 0, err
					}
					results := make([]func() (int, error), arms)
					for a := range results {
						if results[a], err = start(wf, base+a); err != nil {
							return 0, err
						}
					}
					sum := 0
					for _, result := range results {
						value, err := result()
						if err != nil {
							return 0, err
						}
						sum += value
					}
					return step(w, wf, "finalize", func() (int, error) { defer w.refill(); return sum + arms, nil })
				})
			},
			want: func(i int) []wantRun {
				ops, results, children := []wantOp{did("prepare", i*arms)}, []wantOp{}, []wantRun{}
				sum := arms
				for a := range arms {
					value := i*arms + a
					sum += value
					if form == stepArms {
						ops = append(ops, wantOp{name: "arm", output: value, entries: 1, parallel: true})
						continue
					}
					start, result := awaited(armWorkflow, value)
					ops, results = append(ops, start), append(results, result)
					children = append(children, wantRun{armWorkflow, fmt.Sprintf("-%d", a+1), value, []wantOp{did("arm", value)}})
				}
				return append([]wantRun{{runWorkflow, "", sum, append(append(ops, results...), did("finalize", sum))}}, children...)
			},
		}, nil
	}
}

func branchLoopFlow(*suiteEnv) (workload, error) {
	escalated := func(i int) bool { return i%10 >= 7 }
	shape := func(i int) (name string, iterations, base int) {
		if escalated(i) {
			return "review", 3, 10 * i
		}
		return "process", 2, 10 * i
	}
	return workload{
		input: intInput,
		register: func(w *worker) {
			child := func(wf dbos.Context, value int) (int, error) {
				defer w.returning(wf)
				audited, err := step(w, wf, "audit", func() (int, error) { return value + 1, nil })
				if err != nil {
					return 0, err
				}
				return step(w, wf, "approve", func() (int, error) { defer w.refill(); return audited + 1, nil })
			}
			dbos.RegisterWorkflow(w.ctx, child, dbos.WithWorkflowName(escalationWorkflow))
			registerRun(w, func(wf dbos.Context, i int) (int, error) {
				defer w.returning(wf)
				name, iterations, base := shape(i)
				value, err := step(w, wf, "validate", func() (int, error) { return base, nil })
				for iteration := 1; err == nil && iteration <= iterations; iteration++ {
					value, err = step(w, wf, name, func() (int, error) {
						if iteration == iterations && !escalated(i) {
							defer w.refill()
						}
						return value + 1, nil
					})
				}
				if err != nil || !escalated(i) {
					return value, err
				}
				handle, err := dbos.RunWorkflow(wf, child, value)
				if err != nil {
					return 0, err
				}
				return handle.GetResult()
			})
		},
		want: func(i int) []wantRun {
			name, iterations, value := shape(i)
			ops := []wantOp{did("validate", value)}
			for range iterations {
				value++
				ops = append(ops, did(name, value))
			}
			if !escalated(i) {
				return []wantRun{{runWorkflow, "", value, ops}}
			}
			start, result := awaited(escalationWorkflow, value+2)
			return []wantRun{
				{runWorkflow, "", value + 2, append(ops, start, result)},
				{escalationWorkflow, fmt.Sprintf("-%d", iterations+1), value + 2, []wantOp{did("audit", value+1), did("approve", value+2)}},
			}
		},
	}, nil
}

type fault int

const (
	noFault fault = iota
	transientFault
	terminalFault
)

type retryPolicy struct {
	MaxAttempts int `json:"max_attempts"`
	DelayMs     int `json:"delay_ms"`
}

func (p retryPolicy) options() []dbos.StepOption {
	// The SDK replaces an interval of zero by its default of 100 ms.
	delay := max(time.Duration(p.DelayMs)*time.Millisecond, time.Nanosecond)
	return []dbos.StepOption{dbos.WithStepMaxRetries(p.MaxAttempts - 1), dbos.WithStepBaseInterval(delay), dbos.WithStepMaxInterval(delay), dbos.WithStepBackoffFactor(1)}
}

func sagaFlow(kind fault) func(*suiteEnv) (workload, error) {
	return func(env *suiteEnv) (workload, error) {
		retry := env.prof.Contract.Retry
		attempts := retry.MaxAttempts
		if kind == terminalFault {
			attempts = env.prof.Contract.Terminal.MaxAttempts
		}
		if retry.FaultEvery < 1 || attempts < 1 || kind == transientFault && attempts < 2 {
			return workload{}, fmt.Errorf("the retry settings cannot express this saga: %+v", retry)
		}
		return workload{
			input: intInput,
			register: func(w *worker) {
				policy := w.retry
				policy.MaxAttempts = attempts
				registerRun(w, func(wf dbos.Context, i int) (int, error) {
					defer w.returning(wf)
					if _, err := step(w, wf, "reserve", func() (int, error) { return 1000 + i, nil }); err != nil {
						return 0, err
					}
					attempt, faulty := 0, i%retry.FaultEvery == 0
					_, declined := step(w, wf, "charge", func() (int, error) {
						attempt++
						if faulty && (kind == terminalFault || kind == transientFault && attempt == 1) {
							return 0, errors.New("charge failed")
						}
						return 2000 + i, nil
					}, policy.options()...)
					if declined != nil {
						return step(w, wf, "release", func() (int, error) { defer w.refill(); return -(1000 + i), nil })
					}
					return step(w, wf, "fulfill", func() (int, error) { defer w.refill(); return 3000 + i, nil })
				})
			},
			want: func(i int) []wantRun {
				reserve, charge, last := did("reserve", 1000+i), did("charge", 2000+i), did("fulfill", 3000+i)
				if i%retry.FaultEvery == 0 {
					switch kind {
					case transientFault:
						charge.entries = 2
					case terminalFault:
						charge = wantOp{name: "charge", entries: attempts, failed: true}
						last = did("release", -(1000 + i))
					}
				}
				return []wantRun{{runWorkflow, "", last.output, []wantOp{reserve, charge, last}}}
			},
		}, nil
	}
}

type sleepInput struct {
	Run      int   `json:"run"`
	WakeAtMs int64 `json:"wakeAtMs"`
}

// sleepFlow checkpoints the deadline as a DBOS.sleep row. The timer itself runs in the memory of the worker.
func sleepFlow(*suiteEnv) (workload, error) {
	return workload{
		input: func(c *cell, i int) (any, error) { return sleepInput{i, c.wakeAt(i).UnixMilli()}, nil },
		register: func(w *worker) {
			registerRun(w, func(wf dbos.Context, in sleepInput) (int, error) {
				defer w.returning(wf)
				if _, err := step(w, wf, "before", func() (int, error) { return in.Run, nil }); err != nil {
					return 0, err
				}
				if _, err := dbos.Sleep(wf, time.Until(time.UnixMilli(in.WakeAtMs))); err != nil {
					return 0, err
				}
				return step(w, wf, "after", func() (int, error) { return in.Run + 1, nil })
			})
		},
		want: func(i int) []wantRun {
			return []wantRun{{runWorkflow, "", i + 1, []wantOp{did("before", i), {name: "DBOS.sleep"}, did("after", i+1)}}}
		},
	}, nil
}

// waitFlow parks a run in Recv until its signal arrives. DBOS records the timeout of a Recv that has to wait as a
// DBOS.sleep row; the row is absent when the signal was there first.
func waitFlow[M any](topic string, early bool, message func(i int) M, apply func(requested int, m M) (int, error)) func(*suiteEnv) (workload, error) {
	return func(env *suiteEnv) (workload, error) {
		return workload{
			input:  intInput,
			early:  early,
			signal: func(i int) (string, any) { return topic, message(i) },
			register: func(w *worker) {
				registerRun(w, func(wf dbos.Context, i int) (int, error) {
					defer w.returning(wf)
					requested, err := step(w, wf, "request", func() (int, error) { return i, nil })
					if err != nil {
						return 0, err
					}
					received, err := dbos.Recv[M](wf, topic, time.Duration(env.prof.Session.CellTimeoutS)*time.Second)
					if err != nil {
						return 0, err
					}
					return step(w, wf, "apply", func() (int, error) { defer w.refill(); return apply(requested, received) })
				})
			},
			want: func(i int) []wantRun {
				applied, err := apply(i, message(i))
				if err != nil {
					panic(err) // reachable only when a message of this file is refused by its own apply function
				}
				return []wantRun{{runWorkflow, "", applied, []wantOp{
					did("request", i), {name: "DBOS.recv", output: message(i)}, {name: "DBOS.sleep", optional: early}, did("apply", applied)}}}
			},
		}, nil
	}
}

func signalValue(i int) int                         { return 100 + i }
func applySignal(requested, value int) (int, error) { return requested + value, nil }

type decision struct {
	ID       string `json:"id"`
	Approver string `json:"approver"`
	Approved bool   `json:"approved"`
}

// approvalOf is a plain message: the SDK has no approval primitive and checks no authorization.
func approvalOf(i int) decision {
	return decision{fmt.Sprintf("decision-%d", i), fmt.Sprintf("reviewer-%d", i), true}
}

func applyApproval(requested int, d decision) (int, error) {
	if d != approvalOf(requested) {
		return 0, fmt.Errorf("unexpected decision %+v for %d", d, requested)
	}
	return requested + 1, nil
}

const admitTables = `
	CREATE TABLE bench_order (order_id integer PRIMARY KEY, amount integer, written_at timestamptz);
	CREATE TABLE bench_outbox (order_id integer PRIMARY KEY, amount integer, written_at timestamptz);`

func orderAmount(i int) int { return 100 * i }

// admitFlow writes the outbox row in the transaction of the step checkpoint. The terminal state is a later commit. The body
// runs inside that transaction, so it takes its slot of the gate before the transaction opens. Thus no run waits at the gate
// with an open transaction or a connection. A slot covers the begin of the transaction and the body, not the checkpoint and
// the commit, as in the other arms.
func admitFlow(*suiteEnv) (workload, error) {
	return workload{
		input:   intInput,
		ordered: true,
		register: func(w *worker) {
			registerRun(w, func(wf dbos.Context, order int) (int, error) {
				defer w.returning(wf)
				id := workflowID(wf)
				leave := sync.OnceFunc(w.occupy())
				defer leave()
				return dbos.RunAsTransaction(wf, w.data, func(ctx context.Context, tx dbos.Tx) (int, error) {
					defer leave()
					defer w.refill()
					if err := w.record(id, "process"); err != nil {
						return 0, err
					}
					_, err := tx.Exec(ctx, "INSERT INTO bench_outbox(order_id, amount, written_at) VALUES ($1, $2, clock_timestamp())", order, orderAmount(order))
					return orderAmount(order), err
				}, dbos.WithStepName("process"))
			})
		},
		want: func(i int) []wantRun {
			return []wantRun{{runWorkflow, "", orderAmount(i), []wantOp{did("process", orderAmount(i))}}}
		},
	}, nil
}

type tenantParams struct {
	RampS          float64 `json:"ramp_s"`
	WindowS        float64 `json:"window_s"`
	LowWater       int     `json:"noisy_low_water"`
	QuietTenants   int     `json:"quiet_tenants"`
	QuietRatePerS  float64 `json:"quiet_rate_per_s"`
	PerTenantCap   int     `json:"per_tenant_cap"`
	HandlerDelayMs int     `json:"handler_delay_ms"`
	PayloadBytes   int     `json:"payload_bytes"`
	PayloadKind    string  `json:"payload_kind"`
}

// quietRuns is the number of quiet runs of a cell. They have the indexes below it, and noisy runs have the rest.
func (p tenantParams) quietRuns() int {
	return int(math.Ceil((p.RampS + p.WindowS) * p.QuietRatePerS * float64(p.QuietTenants)))
}

type tenantInput struct {
	Run     int    `json:"run"`
	Payload string `json:"payload"`
}

func tenantFlow(env *suiteEnv) (workload, error) {
	var p tenantParams
	if err := decodeStrict(env.spec.Params, &p); err != nil {
		return workload{}, err
	}
	delay := time.Duration(p.HandlerDelayMs) * time.Millisecond
	return workload{
		tenantCap: p.PerTenantCap,
		delays:    map[string]time.Duration{"work": delay},
		carries:   true,
		tenant: func(i int) int {
			if i >= p.quietRuns() {
				return 0
			}
			return 1 + i%p.QuietTenants
		},
		input: func(c *cell, i int) (any, error) {
			text, err := payload(p.PayloadKind, env.prof.Contract.Seed, i, p.PayloadBytes)
			return tenantInput{i, text}, err
		},
		register: func(w *worker) {
			for tenant := range p.QuietTenants + 1 {
				w.tenants[tenant] = &gauge{}
			}
			registerRun(w, func(wf dbos.Context, in tenantInput) (int, error) {
				defer w.returning(wf)
				return step(w, wf, "work", func() (int, error) {
					defer w.tenants[w.flow.tenant(in.Run)].enter()()
					time.Sleep(delay)
					return in.Run, nil
				})
			})
		},
		want: func(i int) []wantRun { return []wantRun{{runWorkflow, "", i, []wantOp{did("work", i)}}} },
	}, nil
}

const payloadSteps = 3

type document struct {
	Step    int    `json:"step"`
	Payload string `json:"payload"`
}

// payloadFlow passes the document through each step, so DBOS stores the payload in the input and in each checkpoint.
func payloadFlow(env *suiteEnv) (workload, error) {
	var p struct {
		Kind    string `json:"payload_kind"`
		Bytes   int    `json:"payload_bytes"`
		DelayMs int    `json:"handler_delay_ms"`
	}
	if err := decodeStrict(env.spec.Params, &p); err != nil {
		return workload{}, err
	}
	doc := func(i, step int) (any, error) {
		text, err := payload(p.Kind, env.prof.Contract.Seed, i, p.Bytes)
		return document{step, text}, err
	}
	delay := time.Duration(p.DelayMs) * time.Millisecond
	return workload{
		delays:  map[string]time.Duration{"carry": delay},
		carries: true,
		input:   func(_ *cell, i int) (any, error) { return doc(i, 0) },
		register: func(w *worker) {
			registerRun(w, func(wf dbos.Context, d document) (int, error) {
				defer w.returning(wf)
				for number := 1; number <= payloadSteps; number++ {
					var err error
					if d, err = step(w, wf, "carry", func() (document, error) {
						if number == payloadSteps {
							defer w.refill()
						}
						time.Sleep(delay)
						return document{number, d.Payload}, nil
					}); err != nil {
						return 0, err
					}
				}
				return d.Step, nil
			})
		},
		want: func(i int) []wantRun {
			var ops []wantOp
			for number := 1; number <= payloadSteps; number++ {
				ops = append(ops, did("carry", func() any { d, _ := doc(i, number); return d }))
			}
			return []wantRun{{runWorkflow, "", payloadSteps, ops}}
		},
	}, nil
}

// memoFlow maps a memoized sub-step to a DBOS step, because a step inside a step has no checkpoint. The workflow body
// is the handler and holds one slot of the gate, so its turns take none. For the replay the code after the last turn holds
// the run until the kill.
func memoFlow(replay bool) func(*suiteEnv) (workload, error) {
	return func(env *suiteEnv) (workload, error) {
		var p struct {
			Turns       int `json:"turns"`
			ResultBytes int `json:"result_bytes"`
		}
		if err := decodeStrict(env.spec.Params, &p); err != nil {
			return workload{}, err
		}
		if !replay && p.Turns < 1 {
			return workload{}, fmt.Errorf("a memo write needs at least one turn")
		}
		result := func(i, turn int) (string, error) {
			return payload("json", env.prof.Contract.Seed, i*p.Turns+turn, p.ResultBytes)
		}
		flow := workload{
			input: intInput,
			register: func(w *worker) {
				registerRun(w, func(wf dbos.Context, i int) (int, error) {
					defer w.returning(wf)
					defer w.occupy()()
					id := workflowID(wf)
					entered := time.Now()
					for turn := range p.Turns {
						if _, err := dbos.RunAsStep(wf, func(context.Context) (string, error) {
							if err := w.record(id, "memo"); err != nil {
								return "", err
							}
							return result(i, turn)
						}, dbos.WithStepName("memo")); err != nil {
							return 0, err
						}
					}
					elapsed := msBetween(entered, time.Now())
					if !replay {
						w.sample(id, elapsed/float64(p.Turns))
						w.refill()
						return p.Turns, nil
					}
					return p.Turns, w.reached(id, "held", elapsed)
				})
			},
			want: func(i int) []wantRun {
				var ops []wantOp
				for turn := range p.Turns {
					ops = append(ops, did("memo", func() any { text, _ := result(i, turn); return text }))
				}
				return []wantRun{{runWorkflow, "", p.Turns, ops}}
			},
		}
		if replay {
			flow.hold, flow.holdsBody = "held", true
		}
		return flow, nil
	}
}

// crashFlow holds each run in its second step until the first worker process is killed. The replacement works in that step.
func crashFlow(env *suiteEnv) (workload, error) {
	var p struct {
		HoldMs int `json:"hold_ms"`
	}
	if err := decodeStrict(env.spec.Params, &p); err != nil {
		return workload{}, err
	}
	delay := time.Duration(p.HoldMs) * time.Millisecond
	return workload{
		input:  intInput,
		hold:   "hold",
		delays: map[string]time.Duration{"hold": delay},
		register: func(w *worker) {
			registerRun(w, func(wf dbos.Context, i int) (int, error) {
				defer w.returning(wf)
				if _, err := step(w, wf, "prepare", func() (int, error) { return i, nil }); err != nil {
					return 0, err
				}
				held, err := step(w, wf, "hold", func() (int, error) {
					w.holdVictim(workflowID(wf))
					time.Sleep(delay)
					return i + 1, nil
				})
				if err != nil {
					return 0, err
				}
				return step(w, wf, "finish", func() (int, error) { return held + 1, nil })
			})
		},
		want: func(i int) []wantRun {
			return []wantRun{{runWorkflow, "", i + 2, []wantOp{did("prepare", i), {name: "hold", output: i + 1, entries: 2}, did("finish", i+2)}}}
		},
	}, nil
}

func measuredRun(id string) bool { return strings.HasPrefix(id, "run-") }
