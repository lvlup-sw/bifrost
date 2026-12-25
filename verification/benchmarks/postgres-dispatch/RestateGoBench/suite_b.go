package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	restate "github.com/restatedev/sdk-go"
)

var (
	restateB1LagMu    sync.Mutex
	restateB1LagMs    []float64
	restateB2LatMu    sync.Mutex
	restateB2LatMs    []float64
	restateAwakeables sync.Map // runID -> awakeableID
	restateB2SentAt   sync.Map // awakeableID -> time.Time
)

func resetSuiteBState() {
	restateB1LagMu.Lock()
	restateB1LagMs = restateB1LagMs[:0]
	restateB1LagMu.Unlock()
	restateB2LatMu.Lock()
	restateB2LatMs = restateB2LatMs[:0]
	restateB2LatMu.Unlock()
	restateAwakeables.Range(func(k, _ any) bool {
		restateAwakeables.Delete(k)
		return true
	})
	restateB2SentAt.Range(func(k, _ any) bool {
		restateB2SentAt.Delete(k)
		return true
	})
}

func percentileF(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted))*q+0.999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// SleepTimer implements Suite B1: prepare -> restate.Sleep(staggered) -> restate.Run(after-wake).
func (DispatchBenchService) SleepTimer(ctx restate.Context, runID int) (int, error) {
	delayMs := 50 + (runID%10)*20
	targetWake := time.Now().Add(time.Duration(delayMs) * time.Millisecond)
	if err := restate.Sleep(ctx, time.Duration(delayMs)*time.Millisecond); err != nil {
		return 0, err
	}
	val, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
		lag := time.Since(targetWake).Seconds() * 1000.0
		if lag < 0 {
			lag = 0
		}
		restateB1LagMu.Lock()
		restateB1LagMs = append(restateB1LagMs, lag)
		restateB1LagMu.Unlock()
		return (runID + 1) * 2, nil
	}, restate.WithName("after-wake"))
	if err != nil {
		return 0, err
	}
	return val, DispatchBenchService{}.Run(ctx, runID)
}

// SignalAwakeable implements Suite B2: request -> restate.Awakeable -> external resolve -> apply.
func (DispatchBenchService) SignalAwakeable(ctx restate.Context, runID int) (int, error) {
	reqVal, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
		return runID + 10, nil
	}, restate.WithName("request"))
	if err != nil {
		return 0, err
	}
	awk := restate.Awakeable[int](ctx)
	awkID := awk.Id()
	restateAwakeables.Store(runID, awkID)
	payload, err := awk.Result()
	if err != nil {
		return 0, err
	}
	val, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
		if raw, ok := restateB2SentAt.LoadAndDelete(awkID); ok {
			sentAt := raw.(time.Time)
			restateB2LatMu.Lock()
			restateB2LatMs = append(restateB2LatMs, time.Since(sentAt).Seconds()*1000.0)
			restateB2LatMu.Unlock()
		}
		return reqVal + payload + 1, nil
	}, restate.WithName("apply"))
	if err != nil {
		return 0, err
	}
	return val, DispatchBenchService{}.Run(ctx, runID)
}

// SuiteBBarrierProbe verifies durable sleep journal entry and awakeable resolution durability.
func (DispatchBenchService) SuiteBBarrierProbe(ctx restate.Context, req BarrierProbeRequest) (string, error) {
	invID := ctx.Request().ID

	if err := restate.Sleep(ctx, 80*time.Millisecond); err != nil {
		return "", err
	}
	b1Entries, err := restate.Run(ctx, func(restate.RunContext) (int64, error) {
		return queryJournalEntries(req.AdminQueryURL, invID, "1=1")
	}, restate.WithName("probe-b1-after-sleep"))
	if err != nil {
		return "", err
	}

	awk := restate.Awakeable[int](ctx)
	awkID := awk.Id()
	restateAwakeables.Store(-999, awkID)
	resolved, err := awk.Result()
	if err != nil {
		return "", err
	}
	b2Entries, err := restate.Run(ctx, func(restate.RunContext) (int64, error) {
		return queryJournalEntries(req.AdminQueryURL, invID, "1=1")
	}, restate.WithName("probe-b2-after-awakeable"))
	if err != nil {
		return "", err
	}

	b1Ok := b1Entries >= 2
	b2Ok := resolved == 77 && b2Entries > b1Entries
	verdict := map[string]any{
		"suite":  "suite-b",
		"passed": b1Ok && b2Ok,
		"arms": map[string]any{
			"restate-go-wf-sleep-timers": map[string]any{"step_barrier_verified": b1Ok, "detail": fmt.Sprintf("journal_entries_after_sleep=%d", b1Entries)},
			"restate-go-wf-signal-late":  map[string]any{"step_barrier_verified": b2Ok, "detail": fmt.Sprintf("resolved=%d, journal_entries=%d", resolved, b2Entries)},
		},
	}
	raw, _ := json.Marshal(verdict)
	return string(raw), nil
}

func suiteBStatsPayload() map[string]any {
	restateB1LagMu.Lock()
	b1 := append([]float64(nil), restateB1LagMs...)
	restateB1LagMu.Unlock()
	sort.Float64s(b1)

	restateB2LatMu.Lock()
	b2 := append([]float64(nil), restateB2LatMs...)
	restateB2LatMu.Unlock()
	sort.Float64s(b2)

	pending := map[string]string{}
	restateAwakeables.Range(func(k, v any) bool {
		pending[fmt.Sprintf("%v", k)] = v.(string)
		return true
	})

	return map[string]any{
		"b1_p50_ms":  percentileF(b1, 0.50),
		"b1_p95_ms":  percentileF(b1, 0.95),
		"b1_p99_ms":  percentileF(b1, 0.99),
		"b1_count":   len(b1),
		"b2_p50_ms":  percentileF(b2, 0.50),
		"b2_p95_ms":  percentileF(b2, 0.95),
		"b2_p99_ms":  percentileF(b2, 0.99),
		"b2_count":   len(b2),
		"awakeables": pending,
	}
}
