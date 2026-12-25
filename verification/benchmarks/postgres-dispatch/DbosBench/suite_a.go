package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
)

const (
	fork4Name      = "fork4"
	fork4ArmName   = "fork4-arm"
	branchLoopName = "branch-loop"
	escChildName   = "escalation-child"
	saga0Name      = "saga-0"
	sagaRetryName  = "saga-retry"
	sagaCompName   = "saga-compensate"
)

var (
	activeQueue           dbos.Queue
	errNonRetryableCharge = errors.New("terminal-charge-declined")
	dbosSagaAttemptsMu    sync.Mutex
	dbosSagaAttempts      = map[string]int{}
	dbosSagaCompCount     atomic.Int64
)

func nextDbosSagaAttempt(key string) int {
	dbosSagaAttemptsMu.Lock()
	defer dbosSagaAttemptsMu.Unlock()
	dbosSagaAttempts[key]++
	return dbosSagaAttempts[key]
}

func expectedFork4Checksum(runID int) int {
	sum := 0
	seed := runID + 1
	for a := 0; a < 4; a++ {
		sum += (seed * 4) + a + 1
	}
	return (sum * 10) + 4
}

func expectedBranchLoopChecksum(runID int) int {
	if runID%10 < 7 {
		return 1000 + runID*10 + 2
	}
	return 2000 + runID*10 + 5
}

func isSuiteAMode(mode string) bool {
	switch mode {
	case "dbos-wf-fork4", "dbos-wf-branch-loop", "dbos-wf-saga-0", "dbos-wf-saga-retry", "dbos-wf-saga-compensate":
		return true
	default:
		return false
	}
}

func registerSuiteAWorkflows(dctx dbos.Context) {
	dbos.RegisterWorkflow(dctx, fork4ArmWorkflow, dbos.WithWorkflowName(fork4ArmName))
	dbos.RegisterWorkflow(dctx, fork4Workflow, dbos.WithWorkflowName(fork4Name))
	dbos.RegisterWorkflow(dctx, escalationChildWorkflow, dbos.WithWorkflowName(escChildName))
	dbos.RegisterWorkflow(dctx, branchLoopWorkflow, dbos.WithWorkflowName(branchLoopName))
	dbos.RegisterWorkflow(dctx, saga0Workflow, dbos.WithWorkflowName(saga0Name))
	dbos.RegisterWorkflow(dctx, sagaRetryWorkflow, dbos.WithWorkflowName(sagaRetryName))
	dbos.RegisterWorkflow(dctx, sagaCompensateWorkflow, dbos.WithWorkflowName(sagaCompName))
}

func fork4ArmWorkflow(ctx dbos.Context, input int) (int, error) {
	return dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		return input + 1, nil
	}, dbos.WithStepName("arm-work"))
}

func fork4Workflow(ctx dbos.Context, runID int) (int, error) {
	seed := runID + 1
	handles := make([]dbos.WorkflowHandle[int], 4)
	for a := 0; a < 4; a++ {
		h, err := dbos.RunWorkflow(ctx, fork4ArmWorkflow, seed*4+a, dbos.WithQueue(activeQueue))
		if err != nil {
			return 0, err
		}
		handles[a] = h
	}
	armSum := 0
	for a := 0; a < 4; a++ {
		v, err := handles[a].GetResult()
		if err != nil {
			return 0, err
		}
		armSum += v
	}
	finalVal, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		return armSum*10 + 4, nil
	}, dbos.WithStepName("finalize"))
	if err != nil {
		return 0, err
	}
	if finalVal != expectedFork4Checksum(runID) {
		return 0, fmt.Errorf("dbos fork4 checksum mismatch for run %d: got %d", runID, finalVal)
	}
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return finalVal, nil
}

func escalationChildWorkflow(ctx dbos.Context, value int) (int, error) {
	v1, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		return value + 1, nil
	}, dbos.WithStepName("child-audit"))
	if err != nil {
		return 0, err
	}
	return dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		return v1 + 1, nil
	}, dbos.WithStepName("child-approve"))
}

func branchLoopWorkflow(ctx dbos.Context, runID int) (int, error) {
	var val int
	if runID%10 < 7 {
		val = 1000 + runID*10
		for i := 0; i < 2; i++ {
			next, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
				return val + 1, nil
			}, dbos.WithStepName(fmt.Sprintf("std-step-%d", i)))
			if err != nil {
				return 0, err
			}
			val = next
		}
	} else {
		val = 2000 + runID*10
		for i := 0; i < 3; i++ {
			next, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
				return val + 1, nil
			}, dbos.WithStepName(fmt.Sprintf("esc-step-%d", i)))
			if err != nil {
				return 0, err
			}
			val = next
		}
		childHandle, err := dbos.RunWorkflow(ctx, escalationChildWorkflow, val)
		if err != nil {
			return 0, err
		}
		childOut, err := childHandle.GetResult()
		if err != nil {
			return 0, err
		}
		val = childOut
	}
	if val != expectedBranchLoopChecksum(runID) {
		return 0, fmt.Errorf("dbos branch-loop checksum mismatch for run %d: got %d", runID, val)
	}
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return val, nil
}

func runSaga(ctx dbos.Context, runID int, profile string) (int, error) {
	wfID, _ := dbos.GetWorkflowID(ctx)
	if _, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		return 1000 + runID, nil
	}, dbos.WithStepName("reserve")); err != nil {
		return 0, err
	}

	_, chargeErr := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		attempt := nextDbosSagaAttempt(wfID)
		if profile == sagaRetryName && runID%10 == 0 && attempt == 1 {
			return 0, errors.New("transient-charge-failure")
		}
		if profile == sagaCompName && runID%10 == 0 {
			return 0, errNonRetryableCharge
		}
		return 2000 + runID, nil
	},
		dbos.WithStepName("charge"),
		dbos.WithStepMaxRetries(3),
		dbos.WithStepBaseInterval(time.Millisecond),
		dbos.WithStepRetryPredicate(func(err error) bool {
			return !errors.Is(err, errNonRetryableCharge)
		}),
	)

	if chargeErr != nil {
		compVal, rerr := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
			return -(1000 + runID), nil
		}, dbos.WithStepName("release-reserve"))
		if rerr != nil {
			return 0, rerr
		}
		dbosSagaCompCount.Add(1)
		handled.Add(1)
		lastHandleNs.Store(int64(time.Since(clockStart)))
		return compVal, nil
	}

	finalVal, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) {
		return 3000 + runID, nil
	}, dbos.WithStepName("fulfill"))
	if err != nil {
		return 0, err
	}
	handled.Add(1)
	lastHandleNs.Store(int64(time.Since(clockStart)))
	return finalVal, nil
}

func saga0Workflow(ctx dbos.Context, runID int) (int, error) { return runSaga(ctx, runID, saga0Name) }
func sagaRetryWorkflow(ctx dbos.Context, runID int) (int, error) {
	return runSaga(ctx, runID, sagaRetryName)
}
func sagaCompensateWorkflow(ctx dbos.Context, runID int) (int, error) {
	return runSaga(ctx, runID, sagaCompName)
}

func runSuiteABarrierProbe(baseURL string) error {
	ctx := context.Background()
	dbName := fmt.Sprintf("dbos_probe_a_%d", time.Now().UnixNano()%1_000_000)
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

	dctx, q, err := newDBOS(ctx, workerURL, "dbos-workflow")
	if err != nil {
		return err
	}
	activeQueue = q
	var a1Durable, a2Durable, a3Durable atomic.Int64
	dbos.RegisterWorkflow(dctx, func(wctx dbos.Context, _ int) (int, error) {
		handles := make([]dbos.WorkflowHandle[int], 4)
		for a := 0; a < 4; a++ {
			h, err := dbos.RunWorkflow(wctx, fork4ArmWorkflow, 4+a, dbos.WithQueue(activeQueue))
			if err != nil {
				return 0, err
			}
			handles[a] = h
		}
		for a := 0; a < 4; a++ {
			if _, err := handles[a].GetResult(); err != nil {
				return 0, err
			}
		}
		return dbos.RunAsStep(wctx, func(sctx context.Context) (int, error) {
			var n int64
			if err := harness.QueryRow(sctx, commentPrefix+"SELECT count(*) FROM dbos.workflow_status WHERE name = $1 AND status = 'SUCCESS'", fork4ArmName).Scan(&n); err != nil {
				return 0, err
			}
			a1Durable.Store(n)
			return int(n), nil
		}, dbos.WithStepName("probe-a1-finalize"))
	}, dbos.WithWorkflowName("probe-a1"))

	dbos.RegisterWorkflow(dctx, func(wctx dbos.Context, _ int) (int, error) {
		h, err := dbos.RunWorkflow(wctx, escalationChildWorkflow, 2073)
		if err != nil {
			return 0, err
		}
		if _, err := h.GetResult(); err != nil {
			return 0, err
		}
		return dbos.RunAsStep(wctx, func(sctx context.Context) (int, error) {
			var n int64
			if err := harness.QueryRow(sctx, commentPrefix+"SELECT count(*) FROM dbos.workflow_status WHERE name = $1 AND status = 'SUCCESS'", escChildName).Scan(&n); err != nil {
				return 0, err
			}
			a2Durable.Store(n)
			return int(n), nil
		}, dbos.WithStepName("probe-a2-post"))
	}, dbos.WithWorkflowName("probe-a2"))

	dbos.RegisterWorkflow(dctx, func(wctx dbos.Context, _ int) (int, error) {
		wfID, _ := dbos.GetWorkflowID(wctx)
		if _, err := dbos.RunAsStep(wctx, func(context.Context) (int, error) { return 1000, nil }, dbos.WithStepName("reserve")); err != nil {
			return 0, err
		}
		_, _ = dbos.RunAsStep(wctx, func(context.Context) (int, error) { return 0, errNonRetryableCharge }, dbos.WithStepName("charge"))
		return dbos.RunAsStep(wctx, func(sctx context.Context) (int, error) {
			var n int64
			if err := harness.QueryRow(sctx, commentPrefix+"SELECT count(*) FROM dbos.operation_outputs WHERE workflow_uuid = $1 AND function_name = 'reserve'", wfID).Scan(&n); err != nil {
				return 0, err
			}
			a3Durable.Store(n)
			return int(n), nil
		}, dbos.WithStepName("release-reserve"))
	}, dbos.WithWorkflowName("probe-a3"))

	if err := dbos.Launch(dctx); err != nil {
		return err
	}
	defer func() { _ = dbos.Shutdown(dctx, 10*time.Second) }()

	client, err := dbos.NewClient(ctx, dbos.ClientConfig{DatabaseURL: workerURL})
	if err != nil {
		return err
	}
	defer dbos.Shutdown(client, 10*time.Second)

	for _, name := range []string{"probe-a1", "probe-a2", "probe-a3"} {
		h, err := dbos.Enqueue[int, int](client, queueName, name, 0, dbos.WithEnqueueWorkflowID(name+"-0"))
		if err != nil {
			return err
		}
		if _, err := h.GetResult(); err != nil {
			return fmt.Errorf("%s failed: %w", name, err)
		}
	}

	a1Ok := a1Durable.Load() >= 4
	a2Ok := a2Durable.Load() >= 1
	a3Ok := a3Durable.Load() >= 1
	passed := a1Ok && a2Ok && a3Ok
	payload, _ := json.Marshal(map[string]any{
		"suite":  "suite-a",
		"passed": passed,
		"arms": map[string]any{
			"dbos-wf-fork4":           map[string]any{"step_barrier_verified": a1Ok, "detail": fmt.Sprintf("arm_success_before_finalize=%d", a1Durable.Load())},
			"dbos-wf-branch-loop":     map[string]any{"step_barrier_verified": a2Ok, "detail": fmt.Sprintf("child_success_before_post=%d", a2Durable.Load())},
			"dbos-wf-saga-0":          map[string]any{"step_barrier_verified": a3Ok, "detail": fmt.Sprintf("reserve_committed_before_release=%d", a3Durable.Load())},
			"dbos-wf-saga-retry":      map[string]any{"step_barrier_verified": a3Ok, "detail": fmt.Sprintf("reserve_committed_before_release=%d", a3Durable.Load())},
			"dbos-wf-saga-compensate": map[string]any{"step_barrier_verified": a3Ok, "detail": fmt.Sprintf("reserve_committed_before_release=%d", a3Durable.Load())},
		},
	})
	fmt.Println(string(payload))
	if !passed {
		return fmt.Errorf("DBOS Suite A barrier probe failed: a1=%v a2=%v a3=%v", a1Ok, a2Ok, a3Ok)
	}
	return nil
}
