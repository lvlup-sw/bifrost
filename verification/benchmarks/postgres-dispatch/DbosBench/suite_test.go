package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
)

// A crash arm starts its worker process from the running executable. The test arm is known in both processes.
func TestMain(m *testing.M) {
	suiteArms[childCrashArm] = suiteArm{"crash-takeover", "fixed", nil, childCrashFlow, nil, true}
	if len(os.Args) > 1 && os.Args[1] == "suite-worker" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestPayloadVectors(t *testing.T) {
	shared, err := os.ReadFile("../testdata/payloads.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(shared, payloadVectors) {
		t.Fatal("payloads.json differs from ../testdata/payloads.json")
	}
	if err := checkPayloadVectors(); err != nil {
		t.Fatal(err)
	}
	if _, err := payload("zeros", 1, 1, 1); err == nil {
		t.Fatal("an unknown payload kind passed")
	}
}

func TestMissingKeyFails(t *testing.T) {
	var p windowParams
	for _, raw := range []string{`{"ramp_s": 1}`, `{"ramp_s": 1, "window_s": null}`} {
		if err := decodeStrict([]byte(raw), &p); err == nil {
			t.Errorf("%s passed", raw)
		}
	}
	if err := decodeStrict([]byte(`{"ramp_s": 1, "window_s": 0}`), &p); err != nil {
		t.Error(err)
	}
}

func TestPercentilesUseNearestRank(t *testing.T) {
	p := &suiteProfile{}
	p.Session.MinP99Samples = 5
	row := suiteRow{}
	err := row.latency(p, []float64{4, 1, 3, 2})
	if err != nil || row["p50_ms"] != 2.0 || row["p95_ms"] != 4.0 || row["p99_ms"] != nil || row["max_ms"] != 4.0 || row["samples"] != 4 {
		t.Fatal(row, err)
	}
	if err := row.latency(p, []float64{4, -1.9}); err != nil {
		t.Fatal(err)
	}
	if err := row.latency(p, []float64{4, -2.1}); err == nil {
		t.Fatal("a run that ended 2.1 ms before its due time passed")
	}
}

func TestStoreTimesAreExact(t *testing.T) {
	for ms := int64(1798311166934); ms < 1798311167934; ms++ {
		if got := unixMs(time.UnixMilli(ms)); got != float64(ms) {
			t.Fatalf("%d ms became %f", ms, got)
		}
	}
}

func TestSmallestBacklog(t *testing.T) {
	w := window{from: time.UnixMilli(1000), to: time.UnixMilli(2000)}
	for name, test := range map[string]struct {
		runs []storedRun
		want int
	}{
		"no change in the window":     {[]storedRun{{created: 1, completed: 900}}, 0},
		"held over the whole window":  {[]storedRun{{created: 1, completed: 3000}, {created: 1, completed: 3000}}, 2},
		"last run ends in the window": {[]storedRun{{created: 1, completed: 1500}}, 0},
		"dip before a refill":         {[]storedRun{{created: 1, completed: 1500}, {created: 1, completed: 1500}, {created: 1, completed: 3000}, {created: 1600, completed: 3000}}, 1},
	} {
		if got := smallestBacklog(w, test.runs); got != test.want {
			t.Errorf("%s: %d, not %d", name, got, test.want)
		}
	}
}

func TestAnArmThatDoesNotSustainTheLoadIsSaturated(t *testing.T) {
	w := window{begin: time.UnixMilli(0), from: time.UnixMilli(0), to: time.UnixMilli(1000)}
	for name, test := range map[string]struct {
		late, open int
		want       bool
	}{
		"in time":          {1, 5, false},
		"late start calls": {2, 0, true},
		"unfinished runs":  {0, 6, true},
	} {
		late, runs := make([]float64, 100), make([]storedRun, 100)
		for i := range runs {
			runs[i].completed = float64(i*10 + 1)
			if i < test.late {
				late[i] = 101
			}
			if i < test.open {
				runs[i].completed = 1000
			}
		}
		row := suiteRow{}
		if _, err := row.openLatency(&suiteProfile{}, w, 100, runs, late); err != nil || row["saturated"] != test.want {
			t.Errorf("%s: %v with the error %v, not saturated=%v", name, row, err, test.want)
		}
	}
}

func TestAShortBodyFails(t *testing.T) {
	flow := workload{delays: map[string]time.Duration{"hold": 20 * time.Millisecond, "free": 0}}
	for name, test := range map[string]struct {
		shortest map[string]time.Duration
		passes   bool
	}{
		"in time":     {map[string]time.Duration{"hold": 20 * time.Millisecond}, true},
		"tolerance":   {map[string]time.Duration{"hold": 19 * time.Millisecond}, true},
		"too short":   {map[string]time.Duration{"hold": 18 * time.Millisecond}, false},
		"not a body":  {map[string]time.Duration{}, false},
		"wrong place": {map[string]time.Duration{"free": time.Second}, false},
	} {
		if err := flow.checkDelays(test.shortest); (err == nil) != test.passes {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestOpenWorkHasALimit(t *testing.T) {
	c := &cell{suiteEnv: suiteEnv{prof: &suiteProfile{}}}
	left := 3
	if err := c.awaitOpenWork(context.Background(), time.Minute, func() (int, error) { left--; return left, nil }); err != nil || left != 0 {
		t.Fatalf("%d slots are left: %v", left, err)
	}
	if err := c.awaitOpenWork(context.Background(), 10*time.Millisecond, func() (int, error) { return 1, nil }); err == nil {
		t.Fatal("a slot that nobody gives back passed")
	}
}

// The tests below need BENCH_TEST_POSTGRES, the URL of a server with pg_stat_statements in a container of this host.
// Without it they skip, or fail if BENCH_REQUIRE_SERVER is 1.

const testRuns = 10

const testProfile = `{
	"contract": {"seed": 657, "producers": 4, "max_executing_handlers": 16, "client_poll_ms": 10, "settle_ms": 200, "lease_s": 30,
		"worker_db_connections": 128, "retry": {"max_attempts": 3, "delay_ms": 0, "fault_every": 5}, "terminal": {"max_attempts": 1}},
	"session": {"min_p99_samples": 1, "cell_timeout_s": 60}}`

func testEnv(t *testing.T, arm, params string) (suiteEnv, string) {
	t.Helper()
	url := os.Getenv("BENCH_TEST_POSTGRES")
	if url == "" && os.Getenv("BENCH_REQUIRE_SERVER") == "1" {
		t.Fatal("BENCH_REQUIRE_SERVER is 1, but BENCH_TEST_POSTGRES is not set")
	}
	if url == "" {
		t.Skip("BENCH_TEST_POSTGRES is not set")
	}
	path := filepath.Join(t.TempDir(), "profile.json")
	if err := os.WriteFile(path, []byte(testProfile), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BENCH_PROFILE", path)
	prof, err := loadProfile()
	if err != nil {
		t.Fatal(err)
	}
	known := suiteArms[arm]
	if !strings.Contains(params, "warmup_runs") {
		params = strings.Replace(`{"warmup_runs": 2, `+params[1:], ", }", "}", 1)
	}
	env, err := newEnv(prof, suiteCell{Arm: arm, Entry: known.entry, Load: known.load, Depth: testRuns, Params: json.RawMessage(params)})
	if err != nil {
		t.Fatal(err)
	}
	return env, url
}

func testCell(t *testing.T, arm, params string) (*cell, context.Context) {
	t.Helper()
	env, url := testEnv(t, arm, params)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	c, err := openCell(ctx, env, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, ctx
}

// censusFault is one deliberate fault: SQL that the test rolls back, or a change in memory with its undo.
type censusFault struct {
	name, sql string
	memory    func(*worker) (undo func())
	want      string
}

func checkFaults(t *testing.T, ctx context.Context, c *cell, verify func() error, faults []censusFault) {
	t.Helper()
	if err := verify(); err != nil {
		t.Fatalf("without a fault: %v", err)
	}
	for _, fault := range faults {
		undo := func() {}
		if err := c.harness.exec(ctx, "BEGIN"); err != nil {
			t.Fatal(err)
		}
		if fault.sql != "" {
			tag, err := c.harness.conn.Exec(ctx, fault.sql)
			if err != nil || tag.RowsAffected() == 0 {
				t.Fatalf("%s: the fault changed %d rows: %v", fault.name, tag.RowsAffected(), err)
			}
		}
		if fault.memory != nil {
			undo = fault.memory(c.w)
		}
		if err := verify(); err == nil || !strings.Contains(err.Error(), fault.want) {
			t.Errorf("%s: the census returned %v, not an error with %q", fault.name, err, fault.want)
		}
		undo()
		if err := c.harness.exec(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
	if err := verify(); err != nil {
		t.Fatalf("after the faults: %v", err)
	}
}

func copyRun(id, status string) string {
	return `INSERT INTO dbos.workflow_status SELECT (jsonb_populate_record(w, '{"workflow_uuid": "` + id + `", "status": "` + status + `"}')).* FROM dbos.workflow_status w WHERE workflow_uuid = 'run-3'`
}

const wrongValue = `encode('999', 'base64')`

func TestCensusFindsFaults(t *testing.T) {
	update := func(table, set, where string) string {
		return "UPDATE dbos." + table + " SET " + set + " WHERE " + where
	}
	step := func(run, name string) string {
		return "workflow_uuid = '" + run + "' AND function_name = '" + name + "'"
	}
	for arm, faults := range map[string][]censusFault{
		"dbos-wf-saga-compensate": {
			{name: "missing run", sql: "DELETE FROM dbos.workflow_status WHERE workflow_uuid = 'run-3'", want: "9 of 10 workflows"},
			{name: "run of no index", sql: copyRun("run-99", "SUCCESS"), want: "unexpected workflow run-99"},
			{name: "run of no scope", sql: copyRun("other", "SUCCESS"), want: "unexpected workflow other"},
			{name: "failed run", sql: update("workflow_status", "status = 'ERROR'", "workflow_uuid = 'run-3'"), want: "is ERROR"},
			{name: "not terminal run", sql: update("workflow_status", "status = 'PENDING'", "workflow_uuid = 'run-3'"), want: "is PENDING"},
			{name: "wrong result", sql: update("workflow_output", "output = "+wrongValue, "workflow_uuid = 'run-3'"), want: "result of run-3"},
			{name: "second claim", sql: update("workflow_status", "recovery_attempts = 2", "workflow_uuid = 'run-3'"), want: "2 claims"},
			{name: "run from a queue", sql: update("workflow_status", "queue_name = 'bench'", "workflow_uuid = 'run-3'"), want: `queue "bench"`},
			{name: "wrong workflow", sql: update("workflow_status", "name = 'arm'", "workflow_uuid = 'run-3'"), want: "has name arm"},
			{name: "open warm-up run", sql: copyRun("warm-9", "ENQUEUED"), want: "1 open workflows"},
			{name: "missing compensation", sql: "DELETE FROM dbos.operation_outputs WHERE " + step("run-5", "release"), want: "2 of 3 operations"},
			{name: "charge that did not fail", sql: update("operation_outputs", "error = NULL, output = "+wrongValue, step("run-5", "charge")), want: "operation charge of run-5"},
			{name: "charge that failed", sql: update("operation_outputs", "error = 'x'", step("run-3", "charge")), want: "has the error"},
			{name: "wrong checkpoint", sql: update("operation_outputs", "output = "+wrongValue, step("run-3", "reserve")), want: "operation reserve of run-3"},
			{name: "additional operation", sql: `INSERT INTO dbos.operation_outputs SELECT (jsonb_populate_record(o, '{"function_id": 9}')).* FROM dbos.operation_outputs o WHERE ` + step("run-3", "fulfill"), want: "fulfill at position 3"},
			{name: "missing entry", memory: func(w *worker) func() {
				all := w.entries
				w.entries = all[1:]
				return func() { w.entries = all }
			}, want: "declared steps were entered"},
			{name: "additional entry", memory: func(w *worker) func() {
				all := w.entries
				w.entries = append(all[:len(all):len(all)], all[0])
				return func() { w.entries = all }
			}, want: "was entered 2 times"},
			{name: "too many handlers", memory: func(w *worker) func() {
				peak := w.bodies.peak.Swap(17)
				return func() { w.bodies.peak.Store(peak) }
			}, want: "17 handlers ran at once"},
			{name: "held slot", memory: func(w *worker) func() { w.gate <- struct{}{}; return func() { <-w.gate } }, want: "hold a slot"},
		},
		"dbos-wf-saga-retry": {
			{name: "retry without a failed attempt", memory: func(w *worker) func() {
				all := w.entries
				at := slices.IndexFunc(all, func(entry handlerEntry) bool { return entry.workflow == "run-5" && entry.step == "charge" })
				w.entries = slices.Concat(all[:at], all[at+1:])
				return func() { w.entries = all }
			}, want: "run-5 charge was entered 1 times"},
		},
		"dbos-wf-fork4": {
			{name: "missing arm", sql: "DELETE FROM dbos.workflow_status WHERE workflow_uuid = 'run-3-2'", want: "49 of 50 workflows"},
			{name: "arm of another run", sql: update("workflow_status", "parent_workflow_id = 'run-4'", "workflow_uuid = 'run-3-2'"), want: `parent "run-4"`},
			{name: "arm without a parent", sql: update("workflow_status", "parent_workflow_id = NULL", "workflow_uuid = 'run-3-2'"), want: `parent ""`},
			{name: "arm from a queue", sql: update("workflow_status", "queue_name = 'work'", "workflow_uuid = 'run-3-2'"), want: `queue "work"`},
			{name: "wrong arm result", sql: update("workflow_output", "output = "+wrongValue, "workflow_uuid = 'run-3-2'"), want: "result of run-3-2"},
		},
		"dbos-wf-fork4-queued": {
			{name: "arm on another queue", sql: update("workflow_status", "queue_name = 'parent'", "workflow_uuid = 'run-3-2'"), want: `queue "parent"`},
			{name: "arm without a queue", sql: update("workflow_status", "queue_name = NULL", "workflow_uuid = 'run-3-2'"), want: `queue ""`},
			{name: "run without a queue", sql: update("workflow_status", "queue_name = NULL", "workflow_uuid = 'run-3'"), want: `queue ""`},
		},
		"dbos-wf-branch-loop": {
			{name: "child from a queue", sql: update("workflow_status", "queue_name = 'work'", "workflow_uuid = 'run-7-4'"), want: `queue "work"`},
			{name: "missing child", sql: "DELETE FROM dbos.workflow_status WHERE workflow_uuid = 'run-7-4'", want: "12 of 13 workflows"},
			{name: "child of a standard run", sql: copyRun("run-3-5", "SUCCESS"), want: "unexpected workflow run-3-5"},
		},
		"dbos-wf-signal-early": {
			{name: "missing signal", sql: "DELETE FROM dbos.notifications WHERE destination_uuid = 'run-3'", want: "9 signals for 9 runs"},
			{name: "unread signal", sql: update("notifications", "consumed = false", "destination_uuid = 'run-3'"), want: "1 unread signals"},
			{name: "second signal", sql: `INSERT INTO dbos.notifications SELECT (jsonb_populate_record(n, '{"message_uuid": "x"}')).* FROM dbos.notifications n WHERE destination_uuid = 'run-3'`, want: "11 signals"},
			{name: "wrong signal", sql: update("operation_outputs", "output = "+wrongValue, step("run-3", "DBOS.recv")), want: "operation DBOS.recv of run-3"},
		},
		"dbos-wf-tx-admit-emit": {
			{name: "missing outbox row", sql: "DELETE FROM bench_outbox WHERE order_id = 3", want: "outbox amount -1"},
			{name: "wrong outbox row", sql: "UPDATE bench_outbox SET amount = 1 WHERE order_id = 3", want: "outbox amount 1"},
			{name: "late outbox row", sql: "UPDATE bench_outbox SET written_at = now() + interval '1 hour' WHERE order_id = 3", want: "outside its run"},
			{name: "missing order", sql: "DELETE FROM bench_order WHERE order_id = 3", want: "amount -1"},
			{name: "missing order and outbox row", sql: "WITH x AS (DELETE FROM bench_outbox WHERE order_id = 3) DELETE FROM bench_order WHERE order_id = 3", want: "9 of 10 orders"},
			{name: "order without a run", sql: "INSERT INTO bench_order VALUES (99, 9900, now())", want: "order 99"},
		},
	} {
		t.Run(arm, func(t *testing.T) {
			c, ctx := testCell(t, arm, `{}`)
			if err := c.warm(ctx); err != nil {
				t.Fatal(err)
			}
			c.w.forget()
			c.started = testRuns
			if err := c.serve(ctx, "run", testRuns); err != nil {
				t.Fatal(err)
			}
			checkFaults(t, ctx, c, func() error { _, err := c.census(ctx); return err }, faults)
		})
	}
}

// Arms and iterations are steps with the same name, and none of them is a repeated step.
func TestOnlyARepeatedStepIsAReExecution(t *testing.T) {
	for arm, want := range map[string]int{"dbos-wf-fork4": 0, "dbos-wf-fork4-queued": 0, "dbos-wf-fork4-steps": 0, "dbos-wf-branch-loop": 0, "dbos-wf-saga-compensate": 0, "dbos-wf-saga-retry": 2} {
		t.Run(arm, func(t *testing.T) {
			c, ctx := testCell(t, arm, `{}`)
			c.started = testRuns
			if err := c.serve(ctx, "run", testRuns); err != nil {
				t.Fatal(err)
			}
			census, err := c.census(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if census.reExecutions != want || census.retries != want {
				t.Fatalf("%d re-executions and %d retries, not %d", census.reExecutions, census.retries, want)
			}
		})
	}
}

// Rules that belong to one load shape. The cell runs its real load.
func TestShapeRulesFindFaults(t *testing.T) {
	for arm, test := range map[string]struct {
		params string
		faults []censusFault
	}{
		"dbos-wf-sleep-timers": {`{"release_per_s": 50, "lead_s": 5}`, []censusFault{
			{name: "missing timer", sql: "DELETE FROM dbos.operation_outputs WHERE workflow_uuid = 'run-3' AND function_name = 'DBOS.sleep'", want: "operation after at position 1"},
			{name: "wrong deadline", sql: "UPDATE dbos.operation_outputs SET completed_at_epoch_ms = completed_at_epoch_ms - 500 WHERE workflow_uuid = 'run-3' AND function_name = 'DBOS.sleep'", want: "run 3 has the deadline"},
			{name: "early wake", sql: "UPDATE dbos.operation_outputs SET started_at_epoch_ms = started_at_epoch_ms - 3000 WHERE workflow_uuid = 'run-3' AND function_name = 'after'", want: "run 3 woke before"},
			{name: "run that ended early", sql: "UPDATE dbos.workflow_status SET completed_at = completed_at - 9000 WHERE workflow_uuid = 'run-3'", want: "before the due time"},
		}},
		"dbos-c1-global-partition-noisy-neighbor": {`{"ramp_s": 1, "window_s": 1, "noisy_low_water": 5, "quiet_tenants": 2, "quiet_rate_per_s": 5, "per_tenant_cap": 4,
			"handler_delay_ms": 2, "payload_bytes": 64, "payload_kind": "json"}`, []censusFault{
			{name: "tenant above its cap", memory: func(w *worker) func() {
				peak := w.tenants[1].peak.Swap(5)
				return func() { w.tenants[1].peak.Store(peak) }
			}, want: "tenant 1 ran 5 handlers"},
			{name: "input of another run", sql: "UPDATE dbos.workflow_input SET inputs = (SELECT inputs FROM dbos.workflow_input WHERE workflow_uuid = 'run-4') WHERE workflow_uuid = 'run-3'", want: "input of run-3"},
			{name: "body that did not wait", memory: func(w *worker) func() {
				least := w.shortest["work"]
				w.shortest["work"] = 0
				return func() { w.shortest["work"] = least }
			}, want: "a body of work ended after 0s"},
		}},
		"dbos-wf-payload-io-matrix": {`{"ramp_s": 0, "window_s": 1, "handler_delay_ms": 10, "payload_bytes": 64, "payload_kind": "json"}`, []censusFault{
			{name: "input of another run", sql: "UPDATE dbos.workflow_input SET inputs = (SELECT inputs FROM dbos.workflow_input WHERE workflow_uuid = 'run-4') WHERE workflow_uuid = 'run-3'", want: "input of run-3"},
			{name: "body that did not wait", memory: func(w *worker) func() {
				least := w.shortest["carry"]
				w.shortest["carry"] = 8 * time.Millisecond
				return func() { w.shortest["carry"] = least }
			}, want: "a body of carry ended after 8ms"},
		}},
		"dbos-c3-supervised-restart-crash-takeover": {`{"hold_ms": 1000, "trials": 2, "min_samples": 2, "lease_s": 5}`, []censusFault{
			{name: "checkpointed step that ran again", sql: "INSERT INTO bench_entries(run_id, step, worker, elapsed_ms) VALUES ('run-3', 'prepare', 'replacement', 0)", want: "run-3 prepare was entered 2 times"},
			{name: "run that was not interrupted", sql: "DELETE FROM bench_entries WHERE run_id = 'run-13' AND step = 'hold' AND worker = 'replacement'", want: "run-13 hold was entered 1 times"},
			{name: "run that was not recovered", sql: "UPDATE dbos.workflow_status SET recovery_attempts = 1 WHERE workflow_uuid = 'run-3'", want: "1 claims"},
			{name: "run that came from a queue", sql: "UPDATE dbos.workflow_status SET queue_name = 'bench' WHERE workflow_uuid = 'run-3'", want: `queue "bench"`},
		}},
		"dbos-wf-memo-replay": {`{"turns": 2, "result_bytes": 64, "min_samples": 10, "lease_s": 5}`, []censusFault{
			{name: "turn that ran again", sql: "INSERT INTO bench_entries(run_id, step, worker, elapsed_ms) VALUES ('run-3', 'memo', 'replacement', 0)", want: "run-3 memo was entered 3 times"},
			{name: "run that was not held again", sql: "DELETE FROM bench_entries WHERE run_id = 'run-3' AND step = 'held' AND worker = 'replacement'", want: "run-3 held was entered 1 times"},
			{name: "payload of another turn", sql: "UPDATE dbos.operation_outputs SET output = (SELECT output FROM dbos.operation_outputs WHERE workflow_uuid = 'run-3' AND function_id = 0) WHERE workflow_uuid = 'run-3' AND function_id = 1", want: "operation memo of run-3"},
		}},
	} {
		t.Run(arm, func(t *testing.T) {
			c, ctx := testCell(t, arm, test.params)
			finish, err := c.arm.drive(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			checkFaults(t, ctx, c, func() error {
				census, err := c.census(ctx)
				if err != nil {
					return err
				}
				return finish(suiteRow{}, census)
			}, test.faults)
		})
	}
}

// A run counts as in flight from its start call. The load is not real when the calls come late.
func TestClosedLoadNeedsItsDepth(t *testing.T) {
	c, ctx := testCell(t, "dbos-wf-saga-0", `{"ramp_s": 1, "window_s": 1}`)
	if err := c.warm(ctx); err != nil {
		t.Fatal(err)
	}
	c.w.forget()
	finish, err := c.arm.drive(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	census, err := c.census(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []bool{true, false} {
		row := suiteRow{}
		if err := finish(row, census); err != nil || row["work_verified"] != want {
			t.Fatalf("the row is %v with the error %v, and work_verified must be %v", row, err, want)
		}
		for i, run := range census.runs {
			c.calls[i] = time.UnixMilli(int64(run.completed))
		}
	}
}

// A cell with fewer clients than its depth would wait for its slow start calls. Only producers of them use the pool.
func TestClosedLoadHasOneClientForEachRun(t *testing.T) {
	c, ctx := testCell(t, "dbos-wf-saga-0", `{"ramp_s": 1, "window_s": 1}`)
	hold, err := c.w.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(ctx)
	if _, err := hold.Exec(ctx, "LOCK TABLE dbos.workflow_status IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.closed(ctx, time.Now().Add(time.Second), 0) }()
	time.Sleep(500 * time.Millisecond)
	c.callsMu.Lock()
	called := len(c.calls)
	c.callsMu.Unlock()
	var blocked int
	if err := c.harness.scan(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%INSERT INTO%workflow_status%'", nil, &blocked); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(hold.Rollback(ctx), <-done, c.drain(ctx)); err != nil {
		t.Fatal(err)
	}
	if called != testRuns || blocked != c.prof.Contract.Producers {
		t.Fatalf("%d start calls were open at the same time, not %d, and %d of them had a connection, not %d", called, testRuns, blocked, c.prof.Contract.Producers)
	}
}

func TestATimeoutNamesTheMissingRuns(t *testing.T) {
	c, ctx := testCell(t, "dbos-wf-signal-late", `{}`)
	if err := errors.Join(c.startAll(ctx, 4, "warm", 0, 1), c.startAll(ctx, 4, "run", 0, 3), c.awaitParked(ctx, "run", 3), c.sendSignal(ctx, "run", 1)); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err := c.explain(short, c.drain(short))
	if err == nil || !strings.Contains(err.Error(), "session.cell_timeout_s: 3 of 4 started runs are not terminal: run-0 run-2 warm-0") {
		t.Fatalf("the timeout gave %v", err)
	}
	if err := c.explain(ctx, nil); err != nil {
		t.Fatalf("a cell in time gave %v", err)
	}
}

func TestParkedProofFindsFaults(t *testing.T) {
	c, ctx := testCell(t, "dbos-wf-signal-late", `{}`)
	if err := c.startAll(ctx, c.prof.Contract.Producers, "run", 0, testRuns); err != nil {
		t.Fatal(err)
	}
	checkFaults(t, ctx, c, func() error { return c.awaitParked(ctx, "run", testRuns) }, []censusFault{
		{name: "runs from a queue", sql: "UPDATE dbos.workflow_status SET queue_name = 'bench'", want: "hold 10 execution slots"},
		{name: "handler that still runs", memory: func(w *worker) func() { w.bodies.now.Add(1); return func() { w.bodies.now.Add(-1) } }, want: "hold 1 execution slots"},
	})
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := c.awaitParked(short, "run", testRuns+1); err == nil || !strings.Contains(err.Error(), "10 of 11 runs are parked") {
		t.Fatalf("a missing parked run gave %v", err)
	}
}

func TestSettingsFindFaults(t *testing.T) {
	const tenants = `{"ramp_s": 1, "window_s": 1, "noisy_low_water": 5, "quiet_tenants": 2, "quiet_rate_per_s": 5, "per_tenant_cap": 4,
		"handler_delay_ms": 2, "payload_bytes": 64, "payload_kind": "json"}`
	queue := func(name, set string) censusFault {
		return censusFault{name: name, sql: "UPDATE dbos.queues SET " + set, want: "with the caps"}
	}
	for arm, faults := range map[string][]censusFault{
		"dbos-wf-saga-0": {
			{name: "queue that the arm does not have", sql: "INSERT INTO dbos.queues(name, polling_interval_sec) VALUES ('stock', 1)", want: "1 queues"},
			{name: "fewer client slots", memory: func(w *worker) func() {
				clients := w.clients
				w.clients = make(chan struct{}, 3)
				return func() { w.clients = clients }
			}, want: "Producers:3"}},
		"dbos-stock-wf-saga-0": {queue("poll that is not the default", "polling_interval_sec = 0.01"), queue("cap", "worker_concurrency = 16")},
		"dbos-wf-fork4-queued": {queue("cap of the runs that wait", "worker_concurrency = 16 WHERE name = 'parent'"), queue("cap of the arms", "worker_concurrency = 16 WHERE name = 'work'")},
		"dbos-wf-tx-admit-emit": {queue("slow poll", "polling_interval_sec = 1"), queue("cap of a worker", "worker_concurrency = 16"), queue("global cap", "concurrency = 16"),
			{name: "commit without a flush", memory: func(w *worker) func() {
				pool := w.pool
				relaxed, err := openPool(context.Background(), pool.Config().ConnString()+"&synchronous_commit=off", int(pool.Config().MaxConns), false)
				if err != nil {
					t.Fatal(err)
				}
				w.pool = relaxed
				return func() { w.pool = pool; relaxed.Close() }
			}, want: "synchronous_commit are on on off"},
			{name: "missing queue", sql: "DELETE FROM dbos.queues", want: "0 queues"},
			{name: "smaller step gate", memory: func(w *worker) func() {
				gate := w.gate
				w.gate = make(chan struct{}, 15)
				return func() { w.gate = gate }
			}, want: "MaxExecutingHandlers:15"}},
		"dbos-c1-global-partition-noisy-neighbor": {queue("tenant cap", "partition_concurrency = 3"), queue("cap of a worker", "concurrency = NULL, worker_concurrency = 16")},
		"dbos-c1-worker-partition-noisy-neighbor": {queue("tenant cap", "partition_worker_concurrency = NULL")},
	} {
		t.Run(arm, func(t *testing.T) {
			c, ctx := testCell(t, arm, tenants)
			checkFaults(t, ctx, c, func() error { return c.checkSettings(ctx) }, faults)
		})
	}
}

// The queue gives all runs to the worker, and the gate holds their bodies. A run that waits there must not hold a connection.
func TestNoRunWaitsAtTheGateWithATransaction(t *testing.T) {
	const depth = 1024
	c, ctx := testCell(t, "dbos-wf-tx-admit-emit", `{}`)
	idle := c.w.pool.Stat().AcquiredConns() // the LISTEN connection of the SDK
	for range cap(c.w.gate) {
		c.w.gate <- struct{}{}
	}
	c.started = depth
	if err := c.startAll(ctx, c.prof.Contract.Producers, "run", 0, depth); err != nil {
		t.Fatal(err)
	}
	stacks, waiting := make([]byte, 16<<20), 0
	for deadline := time.Now().Add(20 * time.Second); waiting < depth; {
		waiting = strings.Count(string(stacks[:runtime.Stack(stacks, true)]), "(*worker).occupy(")
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d runs wait at the gate, and %d connections are in use", waiting, depth, c.w.pool.Stat().AcquiredConns())
		}
		if err := pause(ctx, c.prof.poll()); err != nil {
			t.Fatal(err)
		}
	}
	// A poll of the queue has a short transaction of its own, but a run at the gate would hold its transaction in every read.
	for deadline := time.Now().Add(10 * time.Second); ; {
		var claimed, open int
		if err := c.harness.scan(ctx, `
			SELECT (SELECT count(*) FROM dbos.workflow_status WHERE status = 'PENDING'),
				(SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name = 'dbos-worker' AND xact_start IS NOT NULL AND state <> 'active')`,
			nil, &claimed, &open); err != nil {
			t.Fatal(err)
		}
		used := c.w.pool.Stat().AcquiredConns()
		if claimed == depth && open == 0 && used <= idle {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("while %d runs wait at the gate, %d are claimed, %d transactions are open and %d connections are in use, and %d were before them", depth, claimed, open, used, idle)
		}
		if err := pause(ctx, c.prof.poll()); err != nil {
			t.Fatal(err)
		}
	}
	for range cap(c.w.gate) {
		<-c.w.gate
	}
	if err := c.drain(ctx); err != nil {
		t.Fatal(err)
	}
	census, err := c.census(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(cap(c.w.gate)); census.peakHandlers != want {
		t.Fatalf("%d bodies ran at the same time, not %d", census.peakHandlers, want)
	}
}

func TestRetryPolicyStopsAtItsLimit(t *testing.T) {
	env, url := testEnv(t, "dbos-wf-saga-0", `{}`)
	retry, attempts := env.prof.Contract.Retry, []time.Time{}
	env.flow.register = func(w *worker) {
		registerRun(w, func(wf dbos.Context, _ int) (int, error) {
			return step(w, wf, "fail", func() (int, error) { attempts = append(attempts, time.Now()); return 0, errors.New("fault") },
				w.retry.options()...)
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := openCell(ctx, env, url)
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	if err := c.serve(ctx, "run", 1); err != nil {
		t.Fatal(err)
	}
	// The default delay of the SDK is 100 ms.
	if len(attempts) != retry.MaxAttempts || msBetween(attempts[0], attempts[len(attempts)-1]) > 100 {
		t.Fatalf("the attempts were at %v", attempts)
	}
}

func TestBarrierProbeFindsFaults(t *testing.T) {
	for name, test := range map[string]struct {
		arm    string
		change func([]wantOp)
		want   string
	}{
		"missing checkpoint":   {"dbos-wf-saga-0", func(ops []wantOp) { ops[0].name = "absent" }, "at the entry of charge"},
		"declared as a chain":  {"dbos-wf-fork4-steps", func(ops []wantOp) { ops[4].parallel = false }, "at the entry of arm"},
		"entry not in the run": {"dbos-wf-saga-0", func(ops []wantOp) { ops[2].name = "ship" }, "more often than declared"},
	} {
		t.Run(name, func(t *testing.T) {
			env, url := testEnv(t, test.arm, `{}`)
			declared := env.flow.want
			env.flow.want = func(i int) []wantRun {
				runs := declared(i)
				test.change(runs[0].ops)
				return runs
			}
			if _, _, err := probeArm(env, url); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("the probe returned %v", err)
			}
		})
	}
}

func TestCheckpointProofFindsFaults(t *testing.T) {
	c, ctx := testCell(t, "dbos-c3-supervised-restart-crash-takeover", `{"hold_ms": 10, "trials": 1, "min_samples": 1, "lease_s": 5}`)
	declared := c.flow.want
	c.flow.want = func(i int) []wantRun {
		runs := declared(i)
		runs[0].ops = runs[0].ops[1:]
		return runs
	}
	if _, err := c.crashTrial(ctx); err == nil || !strings.Contains(err.Error(), "0 of 10 runs were interrupted after 0 checkpoints") {
		t.Fatalf("a checkpoint that the workload does not declare gave %v", err)
	}
}

// The warm-up, the migrations and the flush itself must not enter the cost columns. Some idle polls of the queue do.
func TestWarmUpIsNotCounted(t *testing.T) {
	c, ctx := testCell(t, "dbos-wf-saga-0", `{"warmup_runs": 3}`)
	if err := errors.Join(c.warm(ctx), c.beginCosts(ctx)); err != nil {
		t.Fatal(err)
	}
	var warmed, unknown int
	if err := errors.Join(c.harness.scan(ctx, "SELECT count(*) FROM dbos.workflow_status WHERE workflow_uuid LIKE 'warm-%'", nil, &warmed),
		c.harness.scan(ctx, "SELECT count(*) FROM pg_class WHERE relnamespace = 'dbos'::regnamespace AND relkind = 'r' AND reltuples < 0", nil, &unknown)); err != nil {
		t.Fatal(err)
	}
	if warmed != 3 || unknown != 0 {
		t.Fatalf("the warm-up did %d of 3 runs, and %d tables have no statistics", warmed, unknown)
	}
	if err := c.endCosts(ctx); err != nil {
		t.Fatal(err)
	}
	if limit := int64(c.prof.Contract.WorkerDBConnections); c.cost.commits < 0 || c.cost.commits > limit {
		t.Fatalf("a cell without a run has %d commits", c.cost.commits)
	}
}

// Statements of the harness must not enter the cost columns.
func TestHarnessStatementsAreNotCounted(t *testing.T) {
	c, ctx := testCell(t, "dbos-wf-saga-0", `{}`)
	if err := c.stopEngine(); err != nil {
		t.Fatal(err)
	}
	if err := c.endCounters(ctx); err != nil {
		t.Fatal(err)
	}
	c.costCommits = c.harness.commits
	var err error
	if c.costStart.counters, err = c.readCounters(ctx); err != nil {
		t.Fatal(err)
	}
	c.cost = costs{}
	for range 50 {
		if err := c.drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.endCounters(ctx); err != nil {
		t.Fatal(err)
	}
	// An autovacuum worker adds some commits of its own.
	if c.cost.commits < 0 || c.cost.commits >= 50 || c.cost.statements != 0 {
		t.Fatalf("50 polls count as %d commits and %d statements", c.cost.commits, c.cost.statements)
	}
}

// A probe of arms that cannot all be inside their bodies must fail.
func TestArmsRunAtTheSameTime(t *testing.T) {
	for _, arm := range []string{"dbos-wf-fork4", "dbos-wf-fork4-queued", "dbos-wf-fork4-steps"} {
		t.Run(arm, func(t *testing.T) {
			c, ctx := testCell(t, arm, `{}`)
			if err := c.checkParallel(ctx, 0); err != nil {
				t.Fatal(err)
			}
		})
	}
	c, ctx := testCell(t, "dbos-wf-fork4", `{}`)
	c.w.gate = make(chan struct{}, 3)
	if err := c.checkParallel(ctx, 0); err == nil || !strings.Contains(err.Error(), "4 expected") {
		t.Fatalf("four arms with three slots gave %v", err)
	}
}

const childCrashArm = "test-child-crash"

// childCrashFlow starts two direct children. The first one ends, and the second one is inside its body at the kill.
func childCrashFlow(*suiteEnv) (workload, error) {
	return workload{
		input: intInput,
		hold:  "hold",
		register: func(w *worker) {
			child := func(wf dbos.Context, value int) (int, error) {
				if value == 0 {
					return step(w, wf, "quick", func() (int, error) { return value, nil })
				}
				return step(w, wf, "hold", func() (int, error) {
					w.holdVictim(workflowID(wf))
					return value, nil
				})
			}
			dbos.RegisterWorkflow(w.ctx, child, dbos.WithWorkflowName(armWorkflow))
			registerRun(w, func(wf dbos.Context, _ int) (int, error) {
				sum := 0
				var handles []dbos.WorkflowHandle[int]
				for value := range 2 {
					handle, err := dbos.RunWorkflow(wf, child, value)
					if err != nil {
						return 0, err
					}
					handles = append(handles, handle)
				}
				for _, handle := range handles {
					value, err := handle.GetResult()
					if err != nil {
						return 0, err
					}
					sum += value
				}
				return sum, nil
			})
		},
	}, nil
}

// A child without a queue has its own row and its own result, and the restarted process recovers it on its own.
func TestADirectChildIsDurable(t *testing.T) {
	c, ctx := testCell(t, childCrashArm, `{}`)
	victim, err := c.startWorkerProcess(ctx, "victim")
	if err != nil {
		t.Fatal(err)
	}
	defer victim.kill()
	if err := c.startIn(victim, 1, "run", 0, 1); err != nil {
		t.Fatal(err)
	}
	const states = "SELECT string_agg(concat_ws(' ', workflow_uuid, name, status, coalesce(parent_workflow_id, '-'), coalesce(nullif(queue_name, ''), '-'), recovery_attempts), ', ' ORDER BY workflow_uuid) FROM dbos.workflow_status"
	check := func(want string) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); ; {
			var have string
			if err := errors.Join(c.harness.scan(ctx, states, nil, &have), pause(ctx, c.prof.poll())); err != nil {
				t.Fatal(err)
			}
			if have == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the store has %s, not %s", have, want)
			}
		}
	}
	check("run-0 run PENDING - - 1, run-0-0 arm SUCCESS run-0 - 1, run-0-1 arm PENDING run-0 - 1")
	if err := victim.kill(); err != nil {
		t.Fatal(err)
	}
	replacement, err := c.startWorkerProcess(ctx, "replacement")
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.kill()
	check("run-0 run SUCCESS - _dbos_internal_queue 2, run-0-0 arm SUCCESS run-0 - 1, run-0-1 arm SUCCESS run-0 _dbos_internal_queue 2")
	var entries string
	if err := c.harness.scan(ctx, "SELECT string_agg(step || ' ' || n, ', ' ORDER BY step) FROM (SELECT step, count(*) n FROM bench_entries GROUP BY step) s", nil, &entries); err != nil {
		t.Fatal(err)
	}
	if entries != "hold 2, quick 1" {
		t.Fatalf("the steps were entered %s", entries)
	}
}

// The SDK stores the deadline of its context with each run, and a timeout costs a normal run nothing only if there is none.
func TestRunsHaveNoTimeout(t *testing.T) {
	c, ctx := testCell(t, "dbos-wf-branch-loop", `{}`)
	if err := c.serve(ctx, "run", testRuns); err != nil {
		t.Fatal(err)
	}
	var limited int
	if err := c.harness.scan(ctx, "SELECT count(*) FROM dbos.workflow_status WHERE num_nonnulls(workflow_timeout_ms, workflow_deadline_epoch_ms) > 0", nil, &limited); err != nil {
		t.Fatal(err)
	}
	if limited != 0 {
		t.Fatalf("%d workflows have a timeout", limited)
	}
}
