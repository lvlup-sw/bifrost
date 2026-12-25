package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	restate "github.com/restatedev/sdk-go"
)

var (
	sagaAttemptsMu sync.Mutex
	sagaAttempts   = map[string]int{}
	sagaCompCount  atomic.Int64
)

func resetSuiteAState() {
	sagaAttemptsMu.Lock()
	sagaAttempts = map[string]int{}
	sagaAttemptsMu.Unlock()
	sagaCompCount.Store(0)
}

func nextSagaAttempt(key string) int {
	sagaAttemptsMu.Lock()
	defer sagaAttemptsMu.Unlock()
	sagaAttempts[key]++
	return sagaAttempts[key]
}

// ExpectedFork4Checksum matches SuiteAService.ExpectedForkChecksum(runIndex, 4).
func expectedFork4Checksum(runID int) int {
	sum := 0
	seed := runID + 1
	for a := 0; a < 4; a++ {
		sum += (seed * 4) + a + 1
	}
	return (sum * 10) + 4
}

// ExpectedBranchLoopChecksum matches SuiteAService.ExpectedBranchLoopChecksum(runIndex).
func expectedBranchLoopChecksum(runID int) int {
	if runID%10 < 7 {
		return 1000 + runID*10 + 2
	}
	return 2000 + runID*10 + 5
}

// Fork4Arm is one parallel arm of the A1 diamond fan-out/fan-in workflow.
func (DispatchBenchService) Fork4Arm(ctx restate.Context, input int) (int, error) {
	return restate.Run(ctx, func(restate.RunContext) (int, error) {
		return input + 1, nil
	}, restate.WithName("arm-work"))
}

// Fork4 executes the Suite A1 4-arm diamond fan-out/fan-in workflow.
func (DispatchBenchService) Fork4(ctx restate.Context, runID int) (int, error) {
	seed := runID + 1
	futs := make([]restate.Future, 4)
	for a := 0; a < 4; a++ {
		futs[a] = restate.Service[int](ctx, "DispatchBenchService", "Fork4Arm").RequestFuture(seed*4 + a)
	}
	armSum := 0
	for fut, err := range restate.Wait(ctx, futs...) {
		if err != nil {
			return 0, err
		}
		v, err := fut.(restate.ResponseFuture[int]).Response()
		if err != nil {
			return 0, err
		}
		armSum += v
	}
	finalVal, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
		return armSum*10 + 4, nil
	}, restate.WithName("finalize"))
	if err != nil {
		return 0, err
	}
	if finalVal != expectedFork4Checksum(runID) {
		return 0, restate.TerminalErrorf("fork4 checksum mismatch for run %d: got %d, expected %d", runID, finalVal, expectedFork4Checksum(runID))
	}
	return finalVal, DispatchBenchService{}.Run(ctx, runID)
}

// EscalationChild is the 2-step nested child workflow for Suite A2 escalated runs.
func (DispatchBenchService) EscalationChild(ctx restate.Context, value int) (int, error) {
	v1, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
		return value + 1, nil
	}, restate.WithName("child-audit"))
	if err != nil {
		return 0, err
	}
	return restate.Run(ctx, func(restate.RunContext) (int, error) {
		return v1 + 1, nil
	}, restate.WithName("child-approve"))
}

// BranchLoop executes the Suite A2 70% standard (2-iter loop) / 30% escalated (3-iter loop + child) workflow.
func (DispatchBenchService) BranchLoop(ctx restate.Context, runID int) (int, error) {
	var val int
	if runID%10 < 7 {
		val = 1000 + runID*10
		for i := 0; i < 2; i++ {
			next, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
				return val + 1, nil
			}, restate.WithName(fmt.Sprintf("std-step-%d", i)))
			if err != nil {
				return 0, err
			}
			val = next
		}
	} else {
		val = 2000 + runID*10
		for i := 0; i < 3; i++ {
			next, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
				return val + 1, nil
			}, restate.WithName(fmt.Sprintf("esc-step-%d", i)))
			if err != nil {
				return 0, err
			}
			val = next
		}
		childOut, err := restate.Service[int](ctx, "DispatchBenchService", "EscalationChild").Request(val)
		if err != nil {
			return 0, err
		}
		val = childOut
	}
	if val != expectedBranchLoopChecksum(runID) {
		return 0, restate.TerminalErrorf("branch-loop checksum mismatch for run %d: got %d", runID, val)
	}
	return val, DispatchBenchService{}.Run(ctx, runID)
}

// SagaInput parameterizes the Suite A3 saga workflow profile.
type SagaInput struct {
	RunID int    `json:"runId"`
	Mode  string `json:"mode"` // saga-0, saga-retry, saga-compensate
}

// Saga executes Reserve -> Charge (with retry / terminal compensation) -> Fulfill.
func (DispatchBenchService) Saga(ctx restate.Context, req SagaInput) (int, error) {
	invID := ctx.Request().ID
	_, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
		return 1000 + req.RunID, nil
	}, restate.WithName("reserve"))
	if err != nil {
		return 0, err
	}

	_, chargeErr := restate.Run(ctx, func(restate.RunContext) (int, error) {
		attempt := nextSagaAttempt(invID)
		if req.Mode == "saga-retry" && req.RunID%10 == 0 && attempt == 1 {
			return 0, errors.New("transient-charge-failure")
		}
		if req.Mode == "saga-compensate" && req.RunID%10 == 0 {
			return 0, restate.TerminalErrorf("terminal-charge-declined")
		}
		return 2000 + req.RunID, nil
	}, restate.WithName("charge"), restate.WithMaxRetryAttempts(3), restate.WithInitialRetryInterval(time.Millisecond))

	if chargeErr != nil {
		compVal, rerr := restate.Run(ctx, func(restate.RunContext) (int, error) {
			return -(1000 + req.RunID), nil
		}, restate.WithName("release-reserve"))
		if rerr != nil {
			return 0, rerr
		}
		sagaCompCount.Add(1)
		return compVal, DispatchBenchService{}.Run(ctx, req.RunID)
	}

	finalVal, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
		return 3000 + req.RunID, nil
	}, restate.WithName("fulfill"))
	if err != nil {
		return 0, err
	}
	return finalVal, DispatchBenchService{}.Run(ctx, req.RunID)
}

// SuiteABarrierProbeResult reports black-box journal durability verification for A1, A2, and A3.
type SuiteABarrierProbeResult struct {
	Fork4Verified          bool   `json:"fork4Verified"`
	BranchLoopVerified     bool   `json:"branchLoopVerified"`
	SagaCompensateVerified bool   `json:"sagaCompensateVerified"`
	Detail                 string `json:"detail"`
}

func queryJournalEntries(adminQueryURL, invID, whereClause string) (int64, error) {
	sql := fmt.Sprintf("SELECT count(1) AS cnt FROM sys_journal WHERE id = '%s' AND %s", invID, whereClause)
	payload, err := json.Marshal(map[string]string{"query": sql})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPost, adminQueryURL, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("admin query HTTP %d: %s", resp.StatusCode, string(body))
	}
	var parsed struct {
		Rows []struct {
			Cnt int64 `json:"cnt"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return 0, err
	}
	if len(parsed.Rows) == 0 {
		return 0, nil
	}
	return parsed.Rows[0].Cnt, nil
}

// SuiteABarrierProbe verifies non-linear durability barriers directly against Restate's sys_journal.
func (DispatchBenchService) SuiteABarrierProbe(ctx restate.Context, req BarrierProbeRequest) (SuiteABarrierProbeResult, error) {
	invID := ctx.Request().ID

	// A1: 4 concurrent child calls + Wait, then verify all 4 completed call notifications exist in sys_journal inside Finalize.
	futs := make([]restate.Future, 4)
	for a := 0; a < 4; a++ {
		futs[a] = restate.Service[int](ctx, "DispatchBenchService", "Fork4Arm").RequestFuture(4 + a)
	}
	for fut, err := range restate.Wait(ctx, futs...) {
		if err != nil {
			return SuiteABarrierProbeResult{}, err
		}
		if _, err := fut.(restate.ResponseFuture[int]).Response(); err != nil {
			return SuiteABarrierProbeResult{}, err
		}
	}
	a1Cnt, err := restate.Run(ctx, func(restate.RunContext) (int64, error) {
		return queryJournalEntries(req.AdminQueryURL, invID, "entry_type = 'Notification: Call'")
	}, restate.WithName("probe-a1-finalize"))
	if err != nil {
		return SuiteABarrierProbeResult{}, err
	}

	// A2: Child invocation, then verify 5th call notification exists before post-child step.
	if _, err := restate.Service[int](ctx, "DispatchBenchService", "EscalationChild").Request(2073); err != nil {
		return SuiteABarrierProbeResult{}, err
	}
	a2Cnt, err := restate.Run(ctx, func(restate.RunContext) (int64, error) {
		return queryJournalEntries(req.AdminQueryURL, invID, "entry_type = 'Notification: Call'")
	}, restate.WithName("probe-a2-post-child"))
	if err != nil {
		return SuiteABarrierProbeResult{}, err
	}

	// A3: Reserve then terminal Charge -> inside ReleaseReserve verify Reserve journal entry is already committed.
	if _, err := restate.Run(ctx, func(restate.RunContext) (int, error) { return 1000, nil }, restate.WithName("probe-reserve")); err != nil {
		return SuiteABarrierProbeResult{}, err
	}
	_, _ = restate.Run(ctx, func(restate.RunContext) (int, error) {
		return 0, restate.TerminalErrorf("probe-charge-fail")
	}, restate.WithName("probe-charge"))
	a3Cnt, err := restate.Run(ctx, func(restate.RunContext) (int64, error) {
		return queryJournalEntries(req.AdminQueryURL, invID, "entry_type = 'Notification: Run'")
	}, restate.WithName("probe-release-reserve"))
	if err != nil {
		return SuiteABarrierProbeResult{}, err
	}

	res := SuiteABarrierProbeResult{
		Fork4Verified:          a1Cnt >= 4,
		BranchLoopVerified:     a2Cnt >= 5,
		SagaCompensateVerified: a3Cnt >= 3,
		Detail:                 fmt.Sprintf("a1_call_notifs=%d, a2_call_notifs=%d, a3_run_notifs=%d", a1Cnt, a2Cnt, a3Cnt),
	}
	return res, nil
}
