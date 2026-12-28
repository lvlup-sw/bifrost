package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// storedRun holds the store times of one run in milliseconds since the epoch.
//
// DBOS stamps created_at and completed_at with now(), the start of the transaction that writes them. So completed_at
// is the moment at which the terminal transaction began, in whole milliseconds. Its commit and WAL flush come after
// it. created_at is the start of the transaction that enqueued the run, which for tx-admit-emit is the transaction of
// the order. No latency starts from it.
type storedRun struct {
	created, completed    float64
	deadline, lastStarted float64 // of the DBOS.sleep row and of the last operation; clock of the worker
}

// storeCensus is the verified content of the store after the drain.
type storeCensus struct {
	runs                                           []storedRun
	retries, compensations, children, reExecutions int
	peakHandlers                                   int64
}

const notWarm = "left(%s, 5) <> 'warm-'"

// census compares the store with the content that the run indexes imply and fails on the first difference.
func (c *cell) census(ctx context.Context) (*storeCensus, error) {
	result := &storeCensus{runs: make([]storedRun, c.started)}
	type expectation struct {
		wantRun
		run, position int
	}
	expected := make(map[string]*expectation, c.started)
	for i := range c.started {
		for _, want := range c.flow.want(i) {
			expected[fmt.Sprintf("run-%d%s", i, want.child)] = &expectation{wantRun: want, run: i}
		}
	}
	attempts := 1
	if c.arm.separate {
		attempts = 2 // the first claim, and the claim after the restart
	}

	var id, workflow, status, queue, parent, input, output, failure string
	var claims, found int
	var created, completed int64
	if err := c.harness.each(ctx, `
		SELECT w.workflow_uuid, w.name, w.status, coalesce(w.queue_name, ''), coalesce(w.parent_workflow_id, ''), coalesce(w.recovery_attempts, 0),
		       w.created_at, coalesce(w.completed_at, 0), coalesce(o.output, ''), coalesce(o.error, ''),
		       CASE WHEN $1 THEN coalesce((SELECT inputs FROM dbos.workflow_input i WHERE i.workflow_uuid = w.workflow_uuid), '') ELSE '' END
		FROM dbos.workflow_status w LEFT JOIN dbos.workflow_output o USING (workflow_uuid) WHERE `+fmt.Sprintf(notWarm, "w.workflow_uuid"), []any{c.flow.carries},
		[]any{&id, &workflow, &status, &queue, &parent, &claims, &created, &completed, &output, &failure, &input}, func() error {
			want := expected[id]
			if want == nil {
				return fmt.Errorf("unexpected workflow %s", id)
			}
			found++
			wantParent, wantQueue := "", c.arm.storedQueue()
			if want.child != "" {
				wantParent, wantQueue = fmt.Sprintf("run-%d", want.run), c.flow.childQueue
				if workflow == escalationWorkflow {
					result.children++ // the arms of a fork are not child runs
				}
			}
			if status != "SUCCESS" || failure != "" || completed == 0 {
				return fmt.Errorf("workflow %s is %s %s", id, status, failure)
			}
			if workflow != want.workflow || parent != wantParent || queue != wantQueue || claims != attempts {
				return fmt.Errorf("workflow %s has name %s, parent %q, queue %q and %d claims", id, workflow, parent, queue, claims)
			}
			if err := sameOutput(output, want.output); err != nil {
				return fmt.Errorf("result of %s: %w", id, err)
			}
			if c.flow.carries {
				expected, err := c.flow.input(c, want.run)
				if err != nil {
					return err
				}
				if err := sameOutput(input, expected); err != nil {
					return fmt.Errorf("input of %s: %w", id, err)
				}
			}
			result.retries += claims - 1 // a run that the engine lost and dispatched again
			if want.child == "" {
				result.runs[want.run].created, result.runs[want.run].completed = float64(created), float64(completed)
			}
			return nil
		}); err != nil {
		return nil, err
	}
	if found != len(expected) {
		return nil, fmt.Errorf("the store has %d of %d workflows", found, len(expected))
	}

	var name string
	var started int64
	if err := c.harness.each(ctx, `
		SELECT workflow_uuid, function_name, coalesce(output, ''), coalesce(error, ''), coalesce(started_at_epoch_ms, 0), coalesce(completed_at_epoch_ms, 0)
		FROM dbos.operation_outputs WHERE `+fmt.Sprintf(notWarm, "workflow_uuid")+` ORDER BY workflow_uuid, function_id`, nil,
		[]any{&id, &name, &output, &failure, &started, &completed}, func() error {
			want := expected[id]
			if want == nil {
				return fmt.Errorf("operation %s of the unexpected workflow %s", name, id)
			}
			for want.position < len(want.ops) && want.ops[want.position].optional && want.ops[want.position].name != name {
				want.position++
			}
			if want.position == len(want.ops) || want.ops[want.position].name != name {
				return fmt.Errorf("workflow %s has the operation %s at position %d", id, name, want.position)
			}
			op := want.ops[want.position]
			want.position++
			if op.failed != (failure != "") {
				return fmt.Errorf("operation %s of %s has the error %q", name, id, failure)
			}
			if op.output != nil {
				if err := sameOutput(output, op.output); err != nil {
					return fmt.Errorf("operation %s of %s: %w", name, id, err)
				}
			}
			switch name {
			case "release":
				result.compensations++
			case "DBOS.sleep":
				result.runs[want.run].deadline = float64(completed)
			}
			result.runs[want.run].lastStarted = float64(started)
			return nil
		}); err != nil {
		return nil, err
	}
	for id, want := range expected {
		if want.position != len(want.ops) {
			return nil, fmt.Errorf("workflow %s has %d of %d operations", id, want.position, len(want.ops))
		}
	}

	var open, unread, signals, receivers int
	if err := c.harness.scan(ctx, `
		SELECT (SELECT count(*) FROM dbos.workflow_status WHERE status NOT IN ('SUCCESS', 'ERROR', 'CANCELLED', 'MAX_RECOVERY_ATTEMPTS_EXCEEDED')),
		       (SELECT count(*) FROM dbos.notifications WHERE NOT consumed),
		       count(*), count(DISTINCT destination_uuid) FROM dbos.notifications WHERE `+fmt.Sprintf(notWarm, "destination_uuid"), nil, &open, &unread, &signals, &receivers); err != nil {
		return nil, err
	}
	wantSignals := 0
	if c.flow.signal != nil {
		wantSignals = c.started
	}
	if open != 0 || unread != 0 || signals != wantSignals || receivers != wantSignals {
		return nil, fmt.Errorf("%d open workflows, %d unread signals, %d signals for %d runs, not %d", open, unread, signals, receivers, wantSignals)
	}
	if c.flow.ordered {
		if err := c.orderCensus(ctx, result.runs); err != nil {
			return nil, err
		}
	}

	wanted, steps := map[string]int{}, 0
	for id, want := range expected {
		for _, op := range want.ops {
			if op.entries > 0 {
				wanted[id+" "+op.name] += op.entries
				steps++
			}
		}
	}
	if c.flow.holdsBody {
		for i := range c.started {
			wanted[fmt.Sprintf("run-%d %s", i, c.flow.hold)] = 2
		}
	}
	return result, c.entryCensus(ctx, wanted, steps, result)
}

// orderCensus compares the orders and the outbox with the run indexes. A row of the outbox precedes the terminal state, so
// there is no delivery lag. DBOS cuts its terminal time to a millisecond, so the row can be the later one of the two.
func (c *cell) orderCensus(ctx context.Context, runs []storedRun) error {
	var order, amount, emitted, found int
	var at float64
	if err := c.harness.each(ctx, `
		SELECT coalesce(o.order_id, x.order_id), coalesce(o.amount, -1), coalesce(x.amount, -1), coalesce(extract(epoch FROM x.written_at) * 1000, 0)::float8
		FROM bench_order o FULL JOIN bench_outbox x USING (order_id) WHERE coalesce(o.order_id, x.order_id) >= 0`, nil,
		[]any{&order, &amount, &emitted, &at}, func() error {
			found++
			if order >= len(runs) || amount != orderAmount(order) || emitted != orderAmount(order) {
				return fmt.Errorf("order %d has the amount %d and the outbox amount %d", order, amount, emitted)
			}
			if at < runs[order].created || at >= runs[order].completed+1 {
				return fmt.Errorf("the outbox row of order %d is outside its run", order)
			}
			runs[order].completed = max(runs[order].completed, at)
			return nil
		}); err != nil {
		return err
	}
	if found != len(runs) {
		return fmt.Errorf("the store has %d of %d orders", found, len(runs))
	}
	return nil
}

// entryCensus compares the handler entries, from memory or from the table of the crash arms, with the declared ones.
// steps is the number of declared steps. Some of them have the same name, so wanted has fewer keys.
func (c *cell) entryCensus(ctx context.Context, wanted map[string]int, steps int, result *storeCensus) error {
	entered := map[string]int{}
	if c.arm.separate {
		var id, step string
		var count int
		if err := c.harness.each(ctx, "SELECT run_id, step, count(*) FROM bench_entries GROUP BY 1, 2", nil, []any{&id, &step, &count}, func() error {
			entered[id+" "+step] = count
			if !c.flow.holdsBody && step == c.flow.hold {
				result.reExecutions += count - 1
			}
			return nil
		}); err != nil {
			return err
		}
	} else {
		for _, entry := range c.w.entries {
			entered[entry.workflow+" "+entry.step]++
		}
		result.reExecutions = len(c.w.entries) - steps
		if held := c.w.bodies.now.Load(); held != 0 || len(c.w.gate) != 0 {
			return fmt.Errorf("%d handlers still hold a slot", held)
		}
		if err := c.flow.checkDelays(c.w.shortest); err != nil {
			return err
		}
		c.peakHandlers = c.w.bodies.peak.Load()
	}
	for key, count := range entered {
		if wanted[key] != count {
			return fmt.Errorf("%s was entered %d times, not %d", key, count, wanted[key])
		}
		if strings.HasSuffix(key, " charge") {
			result.retries += count - 1 // DBOS stores no attempts of a step, so the handler entries give the retries
		}
	}
	if len(entered) != len(wanted) {
		return fmt.Errorf("%d of %d declared steps were entered", len(entered), len(wanted))
	}
	result.peakHandlers = c.peakHandlers
	if result.peakHandlers < 1 || result.peakHandlers > int64(c.prof.Contract.MaxExecutingHandlers) {
		return fmt.Errorf("%d handlers ran at once", result.peakHandlers)
	}
	return nil
}

// sameOutput compares a stored value, which DBOS writes as the base64 text of its JSON.
func sameOutput(stored string, want any) error {
	if lazy, ok := want.(func() any); ok {
		want = lazy()
	}
	raw, err := base64.StdEncoding.DecodeString(stored)
	if err != nil {
		return err
	}
	expected, err := json.Marshal(want)
	if err != nil {
		return err
	}
	if !slices.Equal(raw, expected) {
		return fmt.Errorf("the store has %.200s, not %.200s", raw, expected)
	}
	return nil
}
