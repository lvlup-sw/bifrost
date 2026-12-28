package main

import (
	"errors"
	"fmt"
	"time"

	restate "github.com/restatedev/sdk-go"
)

// This file holds the workloads of ../CONTRACT.md section 8 as Restate handlers.

const suiteService = "Suite"

type runInput struct {
	Run   int   `json:"run"`
	DueMs int64 `json:"due_ms,omitempty"`
}

// partInput starts an arm or an escalation as an invocation of its own.
type partInput struct {
	Run   int `json:"run"`
	Value int `json:"value"`
}

func (in runInput) index() int { return in.Run }

// document is the input and the result of a payload step.
type document struct {
	Step    int    `json:"step"`
	Payload string `json:"payload"`
}

type documentInput struct {
	Run int `json:"run"`
	document
}

func (in documentInput) index() int { return in.Run }

type decision struct {
	ID       string `json:"id"`
	Approver string `json:"approver"`
	Approved bool   `json:"approved"`
}

func step[T any](w *suiteWorker, ctx restate.Context, run int, name string, body func(attempt int) (T, error), options ...restate.RunOption) (T, error) {
	return restate.Run(ctx, func(restate.RunContext) (T, error) {
		attempt, leave := w.enter(run, name, ctx.Request().Scope)
		defer leave()
		return body(attempt)
	}, append(options, restate.WithName(name))...)
}

func value(v int) func(int) (int, error) { return func(int) (int, error) { return v, nil } }

// lastValue is the last step body of a run.
func (w *suiteWorker) lastValue(v int) func(int) (int, error) {
	return func(int) (int, error) { defer w.lastReturns(""); return v, nil }
}

// runOf records the end of the handler of each run. A suspension leaves the handler with a panic and is no end.
func runOf[C restate.Context, I interface{ index() int }](w *suiteWorker, handler func(C, I) (int, error)) func(C, I) (int, error) {
	return func(ctx C, in I) (int, error) {
		result, err := handler(ctx, in)
		if err == nil {
			w.finish(in.index())
		}
		return result, err
	}
}

func (w *suiteWorker) fork(arms int) restate.ServiceDefinition {
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in runInput) (int, error) {
			base, err := step(w, ctx, in.Run, "prepare", value(in.Run*arms))
			if err != nil {
				return 0, err
			}
			futures := make([]restate.Future, arms)
			for a := range futures {
				futures[a] = restate.Service[int](ctx, suiteService, "Arm").RequestFuture(partInput{in.Run, base + a})
			}
			sum := 0
			for future, err := range restate.Wait(ctx, futures...) {
				if err != nil {
					return 0, err
				}
				result, err := future.(restate.ResponseFuture[int]).Response()
				if err != nil {
					return 0, err
				}
				sum += result
			}
			return step(w, ctx, in.Run, "finalize", w.lastValue(sum+arms))
		}))).
		// The result of an arm is durable as the output of its invocation, so the arm needs no step inside.
		Handler("Arm", restate.NewServiceHandler(func(ctx restate.Context, in partInput) (int, error) {
			_, leave := w.enter(in.Run, fmt.Sprintf("arm-%d", in.Value%arms), ctx.Request().Scope)
			defer leave()
			return in.Value, nil
		}))
}

func (w *suiteWorker) branchLoop() restate.ServiceDefinition {
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in runInput) (int, error) {
			name, iterations, escalated := "process", 2, in.Run%10 >= 7
			if escalated {
				name, iterations = "review", 3
			}
			result, err := step(w, ctx, in.Run, "validate", value(10*in.Run))
			for i := 1; err == nil && i <= iterations; i++ {
				body := value(result + 1)
				if i == iterations && !escalated {
					body = w.lastValue(result + 1)
				}
				result, err = step(w, ctx, in.Run, fmt.Sprintf("%s-%d", name, i), body)
			}
			if err != nil || !escalated {
				return result, err
			}
			return restate.Service[int](ctx, suiteService, "Escalate").Request(partInput{in.Run, result})
		}))).
		Handler("Escalate", restate.NewServiceHandler(func(ctx restate.Context, in partInput) (int, error) {
			audited, err := step(w, ctx, in.Run, "audit", value(in.Value+1))
			if err != nil {
				return 0, err
			}
			return step(w, ctx, in.Run, "approve", w.lastValue(audited+1))
		}))
}

type fault int

const (
	noFault fault = iota
	transientFault
	terminalFault
)

// retryPolicy is attempts in total with the same delay between them.
func (w *suiteWorker) retryPolicy(attempts int) []restate.RunOption {
	delay := w.profile.millis("contract.retry.delay_ms")
	return []restate.RunOption{restate.WithMaxRetryAttempts(uint(attempts)),
		restate.WithInitialRetryInterval(delay), restate.WithMaxRetryInterval(delay), restate.WithRetryIntervalFactor(1)}
}

func (w *suiteWorker) saga(kind fault) restate.ServiceDefinition {
	attempts, every := w.profile.number("contract.retry.max_attempts"), w.profile.number("contract.retry.fault_every")
	if kind == terminalFault {
		attempts = w.profile.number("contract.terminal.max_attempts")
	}
	policy := w.retryPolicy(attempts)
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in runInput) (int, error) {
			i := in.Run
			if _, err := step(w, ctx, i, "reserve", value(1000+i)); err != nil {
				return 0, err
			}
			_, declined := step(w, ctx, i, "charge", func(attempt int) (int, error) {
				if i%every == 0 && (kind == terminalFault || kind == transientFault && attempt == 1) {
					// The store keeps one of several equal errors, so each attempt has its own text.
					return 0, fmt.Errorf("charge failed in attempt %d", attempt)
				}
				return 2000 + i, nil
			}, policy...)
			if declined != nil {
				return step(w, ctx, i, "release", w.lastValue(-(1000 + i)))
			}
			return step(w, ctx, i, "fulfill", w.lastValue(3000+i))
		})))
}

func (w *suiteWorker) sleep() restate.ServiceDefinition {
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in runInput) (int, error) {
			if _, err := step(w, ctx, in.Run, "before", value(in.Run)); err != nil {
				return 0, err
			}
			if err := restate.Sleep(ctx, max(0, time.Until(time.UnixMilli(in.DueMs)))); err != nil {
				return 0, err
			}
			return step(w, ctx, in.Run, "after", w.lastValue(in.Run+1))
		}))).
		ConfigureHandler("Run", w.parks())
}

// message is what ends the durable wait of a run.
type message[M any] interface {
	restate.Future
	Result() (M, restate.TerminalError)
}

// waitFlow does the step request, waits for the message that open gives, and does the step apply.
func waitFlow[M any](w *suiteWorker, ctx restate.Context, run int, open func() message[M], apply func(requested int, message M) (int, error)) (int, error) {
	timeout := time.Duration(w.profile.number("session.cell_timeout_s")) * time.Second
	requested, err := step(w, ctx, run, "request", value(run))
	if err != nil {
		return 0, err
	}
	decision, expired := open(), restate.After(ctx, timeout)
	first, cancelled := restate.WaitFirst(ctx, decision, expired)
	if cancelled != nil {
		return 0, cancelled
	}
	if first == restate.Future(expired) {
		return 0, restate.TerminalErrorf("no decision after %s", timeout)
	}
	message, err := decision.Result()
	if err != nil {
		return 0, err
	}
	return step(w, ctx, run, "apply", func(int) (int, error) {
		defer w.lastReturns("")
		return apply(requested, message)
	})
}

// awakeableFlow parks a run on an awakeable, which the driver resolves with one call to the ingress.
func awakeableFlow[M any](w *suiteWorker, apply func(requested int, message M) (int, error)) restate.ServiceDefinition {
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in runInput) (int, error) {
			return waitFlow(w, ctx, in.Run, func() message[M] {
				awakeable := restate.Awakeable[M](ctx)
				w.opened(in.Run, awakeable.Id())
				return awakeable
			}, apply)
		}))).
		ConfigureHandler("Run", w.parks())
}

// promiseFlow waits for a durable promise that Decide resolves. The signal of signal-early can come before the run waits, and
// an awakeable does not exist then. The workflow key names the run.
func promiseFlow[M any](w *suiteWorker, apply func(requested int, message M) (int, error)) restate.ServiceDefinition {
	return restate.NewWorkflow(suiteService).
		Handler("Run", restate.NewWorkflowHandler(runOf(w, func(ctx restate.WorkflowContext, in runInput) (int, error) {
			return waitFlow(w, ctx, in.Run, func() message[M] { return restate.Promise[M](ctx, "decision") }, apply)
		}))).
		Handler("Decide", restate.NewWorkflowSharedHandler(func(ctx restate.WorkflowSharedContext, message M) (restate.Void, error) {
			return restate.Void{}, restate.Promise[M](ctx, "decision").Resolve(message)
		}))
}

func applySignal(requested, signal int) (int, error) { return requested + signal, nil }

func applyApproval(requested int, d decision) (int, error) {
	if want := (decision{fmt.Sprintf("decision-%d", requested), fmt.Sprintf("reviewer-%d", requested), true}); d != want {
		return 0, restate.TerminalErrorf("the decision is %+v, expected %+v", d, want)
	}
	return requested + 1, nil
}

func (w *suiteWorker) noisyNeighbor() restate.ServiceDefinition {
	delay := w.params.millis("handler_delay_ms")
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in documentInput) (int, error) {
			return step(w, ctx, in.Run, "work", func(int) (int, error) {
				defer w.lastReturns(ctx.Request().Scope)
				time.Sleep(delay)
				return in.Run, nil
			})
		})))
}

func (w *suiteWorker) payload() restate.ServiceDefinition {
	const steps = 3
	delay := w.params.millis("handler_delay_ms")
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in documentInput) (int, error) {
			d := in.document
			for number := 1; number <= steps; number++ {
				var err error
				if d, err = step(w, ctx, in.Run, fmt.Sprintf("carry-%d", number), func(int) (document, error) {
					if number == steps {
						defer w.lastReturns("")
					}
					time.Sleep(delay)
					return document{number, d.Payload}, nil
				}); err != nil {
					return 0, err
				}
			}
			return d.Step, nil
		})))
}

// diesWith tells whether this worker process must not finish the run: the driver kills worker n while it holds the depth
// runs from n * depth.
func (w *suiteWorker) diesWith(run int) bool { return run/w.params.number("depth") == w.number }

func (w *suiteWorker) crash() restate.ServiceDefinition {
	hold := w.params.millis("hold_ms")
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in runInput) (int, error) {
			prepared, err := step(w, ctx, in.Run, "prepare", value(in.Run))
			if err != nil {
				return 0, err
			}
			held, err := step(w, ctx, in.Run, "hold", func(int) (int, error) {
				if w.diesWith(in.Run) && !w.gated {
					w.holdUntilKilled()
				}
				time.Sleep(hold)
				return prepared + 1, nil
			})
			if err != nil {
				return 0, err
			}
			return step(w, ctx, in.Run, "finish", w.lastValue(held+1))
		})))
}

// memo has one memoized restate.Run for each turn. The code that contains the turns is the handler body, so it holds the place at
// the gate and the turns take none. The marks "begin" and "after" enclose the turns. Both are written after the turns, so that the
// measured time does not contain a write.
func (w *suiteWorker) memo(replay bool) restate.ServiceDefinition {
	turns, size, seed := w.params.number("turns"), w.params.number("result_bytes"), w.profile.number("contract.seed")
	return restate.NewService(suiteService).
		Handler("Run", restate.NewServiceHandler(runOf(w, func(ctx restate.Context, in runInput) (int, error) {
			defer w.occupy("")()
			begin := time.Now()
			for turn := range turns {
				name := fmt.Sprintf("turn-%d", turn)
				if _, err := restate.Run(ctx, func(restate.RunContext) (string, error) {
					_, end := w.body(in.Run, name)
					defer end()
					return jsonPayload(seed, in.Run*turns+turn, size), nil
				}, restate.WithName(name)); err != nil {
					return 0, err
				}
			}
			after := time.Now()
			w.mark(in.Run, "begin", begin)
			w.mark(in.Run, "after", after)
			if replay && w.diesWith(in.Run) && !w.gated {
				w.holdUntilKilled()
			}
			w.lastReturns("")
			return turns, nil
		})))
}

// parks lets a run suspend soon after its wait begins. Only the workloads with a parked proof need it.
func (w *suiteWorker) parks() restate.HandlerOption {
	return restate.WithInactivityTimeout(w.profile.millis("contract.restate_inactivity_timeout_ms"))
}

func (w *suiteWorker) service(entry string) (restate.ServiceDefinition, error) {
	switch entry {
	case "fork4", "fork4-paced":
		return w.fork(4), nil
	case "fork8":
		return w.fork(8), nil
	case "branch-loop", "branch-loop-paced":
		return w.branchLoop(), nil
	case "saga-0", "saga-0-paced":
		return w.saga(noFault), nil
	case "saga-retry":
		return w.saga(transientFault), nil
	case "saga-compensate":
		return w.saga(terminalFault), nil
	case "sleep-timers":
		return w.sleep(), nil
	case "signal-late":
		return awakeableFlow(w, applySignal), nil
	case "signal-early":
		return promiseFlow(w, applySignal), nil
	case "approval":
		return awakeableFlow(w, applyApproval), nil
	case "noisy-neighbor":
		return w.noisyNeighbor(), nil
	case "payload-io-matrix":
		return w.payload(), nil
	case "crash-takeover":
		return w.crash(), nil
	case "memo-write":
		return w.memo(false), nil
	case "memo-replay":
		return w.memo(true), nil
	}
	return nil, errors.New("no handler for the workload " + entry)
}
