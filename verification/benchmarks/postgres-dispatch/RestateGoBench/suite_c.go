package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"time"

	restate "github.com/restatedev/sdk-go"
)

// C1TenantObject is a Restate Virtual Object keyed by tenant ID for Suite C1 fairness.
type C1TenantObject struct{}

// RunWork executes one 2ms durable tenant work unit.
func (C1TenantObject) RunWork(ctx restate.ObjectContext, runID int) (int, error) {
	return restate.Run(ctx, func(restate.RunContext) (int, error) {
		time.Sleep(2 * time.Millisecond)
		return runID + 1, nil
	}, restate.WithName("c1-work"))
}

// C2PayloadRequest is the input for Suite C2 payload/I/O matrix runs.
type C2PayloadRequest struct {
	RunID   int    `json:"runId"`
	Payload string `json:"payload"`
	DelayMs int    `json:"delayMs"`
}

func computeRestateC2Checksum(payload string, runID, stepIndex int) int {
	h := sha256.Sum256([]byte(payload))
	v := int(binary.LittleEndian.Uint32(h[:4]) & 0x0FFFFFFF)
	return (v % 1_000_000) + (runID * 7) + stepIndex
}

// C2PayloadIo runs 3 durable journaled steps carrying the full payload with optional async delay.
func (DispatchBenchService) C2PayloadIo(ctx restate.Context, req C2PayloadRequest) (int, error) {
	checksum := 0
	for stepIdx := 1; stepIdx <= 3; stepIdx++ {
		sIdx := stepIdx
		v, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
			if req.DelayMs > 0 {
				time.Sleep(time.Duration(req.DelayMs) * time.Millisecond)
			}
			return computeRestateC2Checksum(req.Payload, req.RunID, sIdx), nil
		}, restate.WithName(fmt.Sprintf("c2-step-%d", sIdx)))
		if err != nil {
			return 0, err
		}
		checksum = v
	}
	expected := computeRestateC2Checksum(req.Payload, req.RunID, 3)
	if checksum != expected {
		return 0, restate.TerminalErrorf("c2 checksum mismatch for run %d: got %d, expected %d", req.RunID, checksum, expected)
	}
	return checksum, DispatchBenchService{}.Run(ctx, req.RunID)
}

// SuiteCProbeResult reports Restate Suite C durability verification.
type SuiteCProbeResult struct {
	Passed   bool   `json:"passed"`
	C1Ok     bool   `json:"c1Ok"`
	C2Ok     bool   `json:"c2Ok"`
	Checksum int    `json:"checksum"`
	Detail   string `json:"detail"`
}

// SuiteCBarrierProbe verifies C1 keyed Virtual Object execution and C2 32 KiB 3-step journaling.
func (DispatchBenchService) SuiteCBarrierProbe(ctx restate.Context, req BarrierProbeRequest) (SuiteCProbeResult, error) {
	invID := ctx.Request().ID
	c1Val, c1Err := restate.Object[int](ctx, "C1TenantObject", "probe-tenant", "RunWork").Request(41)
	if c1Err != nil {
		return SuiteCProbeResult{Passed: false, C1Ok: false, Detail: c1Err.Error()}, nil
	}
	c1Ok := c1Val == 42

	p32k := fmt.Sprintf("run:%08d:", 0) + strings.Repeat("a", 32768-len("run:00000000:"))
	checksum := 0
	for stepIdx := 1; stepIdx <= 3; stepIdx++ {
		sIdx := stepIdx
		v, err := restate.Run(ctx, func(restate.RunContext) (int, error) {
			time.Sleep(5 * time.Millisecond)
			return computeRestateC2Checksum(p32k, 0, sIdx), nil
		}, restate.WithName(fmt.Sprintf("probe-c2-step-%d", sIdx)))
		if err != nil {
			return SuiteCProbeResult{}, err
		}
		checksum = v
	}
	c2Journal, err := queryJournalEntries(req.AdminQueryURL, invID, "entry_type = 'Notification: Run'")
	if err != nil {
		return SuiteCProbeResult{Passed: false, C1Ok: c1Ok, Detail: err.Error()}, nil
	}
	expected := computeRestateC2Checksum(p32k, 0, 3)
	c2Ok := c2Journal >= 3 && checksum == expected
	return SuiteCProbeResult{
		Passed:   c1Ok && c2Ok,
		C1Ok:     c1Ok,
		C2Ok:     c2Ok,
		Checksum: checksum,
		Detail:   fmt.Sprintf("c1_val=%d, c2_journal_entries=%d>=3, checksum_match=%v", c1Val, c2Journal, checksum == expected),
	}, nil
}
