package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	restate "github.com/restatedev/sdk-go"
)

// This file holds the worker side of ../CONTRACT.md that does not depend on the flows: settings, payloads, the handler
// log and the control routes of a suite worker.

// settings is a JSON object with typed reads by dotted path. An absent key or a value of another type stops the process.
type settings map[string]any

func (s settings) number(path string) int {
	at := any(map[string]any(s))
	for key := range strings.SplitSeq(path, ".") {
		object, _ := at.(map[string]any)
		at = object[key]
	}
	value, ok := at.(float64)
	if !ok || value != math.Trunc(value) {
		fail("settings", fmt.Errorf("%s is %v, expected an integer", path, at))
	}
	return int(value)
}

func (s settings) millis(path string) time.Duration {
	return time.Duration(s.number(path)) * time.Millisecond
}

func parseSettings(raw []byte) settings {
	var s settings
	if err := json.Unmarshal(raw, &s); err != nil {
		fail("settings", err)
	}
	return s
}

func loadProfile() (profile settings, digest string) {
	raw, err := os.ReadFile(os.Getenv("BENCH_PROFILE"))
	if err != nil {
		fail("BENCH_PROFILE", err)
	}
	sum := sha256.Sum256(raw)
	return parseSettings(raw), hex.EncodeToString(sum[:])
}

func fail(what string, err error) {
	fmt.Fprintf(os.Stderr, "%s: %v\n", what, err)
	os.Exit(1)
}

// jsonPayload is the json kind of ../testdata/payloads.py. The other payloads come with the input of a run.
func jsonPayload(seed, index, size int) string {
	const golden = 0x9E3779B97F4A7C15
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	const fixed = `"status":"open",`
	state := uint64(seed) ^ uint64(index)*golden
	text := make([]byte, size)
	for at := range text {
		if at/16%4 != 0 {
			text[at] = fixed[at%16]
			continue
		}
		state += golden
		z := (state ^ state>>30) * 0xBF58476D1CE4E5B9
		z = (z ^ z>>27) * 0x94D049BB133111EB
		text[at] = alphabet[(z^z>>31)&63]
	}
	return string(text)
}

// entry is one line of the handler log: a step body or a mark in the handler.
type entry struct {
	run, attempt int
	step         string
	atNs         int64
	executing    int // handler bodies that held a place at the gate at that moment, this one included
	worker       int
	tookNs       int64 // the duration of a step body that returned, or 0
}

func (e entry) line() string {
	return fmt.Sprintf("%d,%s,%d,%d,%d,%d,%d\n", e.run, e.step, e.attempt, e.atNs, e.executing, e.worker, e.tookNs)
}

type stepKey struct {
	run  int
	step string
}

type gauge struct{ now, peak, returned int }

// suiteWorker is the state that the driver reads. Number counts the worker processes of the cell from 0.
type suiteWorker struct {
	number  int
	profile settings
	params  settings
	journal *os.File      // holds the entries of a worker that the driver kills
	gate    chan struct{} // has one place for each of the max_executing_handlers handler bodies
	atGate  atomic.Int64  // bodies that wait for a place

	mu         sync.Mutex
	changed    *sync.Cond
	entries    []entry
	attempts   map[stepKey]int
	tenants    map[string]*gauge
	awakeables map[int]string // the id that ends the durable wait of a run
	executing  int            // handler bodies that hold a place at the gate
	inSteps    int            // step bodies that run
	finished   int            // runs whose handler returned
	held       int            // runs that wait for the end of this process
	gated      bool           // in a probe each step body waits for a permit
	permits    int
}

func newSuiteWorker(number int, profile, params settings, journal *os.File) *suiteWorker {
	w := &suiteWorker{number: number, profile: profile, params: params, journal: journal,
		gate: make(chan struct{}, profile.number("contract.max_executing_handlers"))}
	w.changed = sync.NewCond(&w.mu)
	w.reset()
	return w
}

func (w *suiteWorker) reset() {
	w.entries, w.attempts, w.tenants, w.awakeables, w.finished = nil, map[stepKey]int{}, map[string]*gauge{}, map[int]string{}, 0
}

// record appends one entry. It reaches the file before the body runs, so SIGKILL cannot lose it.
func (w *suiteWorker) record(run int, step string, at time.Time) (index int) {
	key := stepKey{run, step}
	w.attempts[key]++
	w.entries = append(w.entries, entry{run, w.attempts[key], step, at.UnixNano(), w.executing, w.number, 0})
	w.write(w.entries[len(w.entries)-1])
	return len(w.entries) - 1
}

func (w *suiteWorker) write(e entry) {
	if w.journal == nil {
		return
	}
	if _, err := w.journal.WriteString(e.line()); err != nil {
		fail("handler log", err)
	}
}

// mark records a moment of the handler outside a step body.
func (w *suiteWorker) mark(run int, name string, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.record(run, name, at)
}

func (w *suiteWorker) tenant(name string) *gauge {
	g := w.tenants[name]
	if g == nil {
		g = &gauge{}
		w.tenants[name] = g
	}
	return g
}

// occupy waits for a place at the gate, which a handler body holds until leave. The invoker limit of the server cannot hold the
// bodies to max_executing_handlers, because it also counts a run that waits. So only code that waits for no child, timer or signal
// may be between occupy and leave.
func (w *suiteWorker) occupy(tenant string) (leave func()) {
	w.atGate.Add(1)
	w.gate <- struct{}{}
	w.atGate.Add(-1)
	w.mu.Lock()
	defer w.mu.Unlock()
	g := w.tenant(tenant)
	w.executing++
	g.now++
	g.peak = max(g.peak, g.now)
	return func() {
		w.mu.Lock()
		w.executing--
		g.now--
		w.mu.Unlock()
		<-w.gate
	}
}

// body records a step body and returns its attempt number in this process. In a probe the body then waits for a permit. The
// caller holds a place at the gate.
func (w *suiteWorker) body(run int, step string) (attempt int, end func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.inSteps++
	begin := time.Now()
	index := w.record(run, step, begin)
	for w.gated && w.permits == 0 {
		w.changed.Wait()
	}
	if w.gated {
		w.permits--
	}
	return w.entries[index].attempt, func() {
		took := time.Since(begin)
		w.mu.Lock()
		defer w.mu.Unlock()
		w.inSteps--
		w.entries[index].tookNs = took.Nanoseconds()
		w.write(w.entries[index])
	}
}

// enter is occupy and body for a step that is a handler body of its own.
func (w *suiteWorker) enter(run int, step, tenant string) (attempt int, leave func()) {
	free := w.occupy(tenant)
	attempt, end := w.body(run, step)
	return attempt, func() {
		end()
		free()
	}
}

// opened keeps the id of the awakeable of a run for the driver.
func (w *suiteWorker) opened(run int, awakeable string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.awakeables[run] = awakeable
}

// lastReturns is the refill signal of a load. Defer it in the last step body of a run.
func (w *suiteWorker) lastReturns(tenant string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tenant(tenant).returned++
	w.changed.Broadcast()
}

// finish records the end of the handler of a run. The server can store the end of the run only after this moment.
func (w *suiteWorker) finish(run int) {
	at := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.record(run, "return", at)
	w.finished++
}

// holdUntilKilled blocks a run of which the driver kills this process. The driver sends SIGKILL when all of them are here.
func (w *suiteWorker) holdUntilKilled() {
	w.mu.Lock()
	w.held++
	w.mu.Unlock()
	select {}
}

func (w *suiteWorker) routes(mux *http.ServeMux, preflight map[string]any) {
	locked := func(pattern string, handle func(r *http.Request) (any, error)) {
		mux.HandleFunc(pattern, func(rw http.ResponseWriter, r *http.Request) {
			w.mu.Lock()
			defer w.mu.Unlock()
			body, err := handle(r)
			if err != nil {
				http.Error(rw, err.Error(), http.StatusConflict)
				return
			}
			_ = json.NewEncoder(rw).Encode(body)
		})
	}
	locked("GET /preflight", func(*http.Request) (any, error) { return preflight, nil })
	// The warm-up entries go away. A body that still runs means that the warm-up is not finished.
	locked("POST /reset", func(*http.Request) (any, error) {
		if w.executing > 0 {
			return nil, fmt.Errorf("%d step bodies still run after the warm-up", w.executing)
		}
		w.reset()
		return true, nil
	})
	locked("GET /state", func(*http.Request) (any, error) {
		returned, peaks := 0, map[string]int{}
		for tenant, g := range w.tenants {
			returned += g.returned
			peaks[tenant] = g.peak
		}
		return map[string]any{"entries": len(w.entries), "executing": w.executing, "at_gate": w.atGate.Load(), "in_steps": w.inSteps,
			"returned": returned, "finished": w.finished, "held": w.held, "tenant_peaks": peaks}, nil
	})
	locked("GET /awakeables", func(*http.Request) (any, error) { return w.awakeables, nil })
	locked("POST /gate", func(*http.Request) (any, error) {
		w.gated = true
		return true, nil
	})
	locked("POST /permit", func(r *http.Request) (any, error) {
		permits, err := strconv.Atoi(r.URL.Query().Get("bodies"))
		if err != nil || !w.gated {
			return nil, errors.Join(errors.New("permits need a gate and a number"), err)
		}
		w.permits += permits
		w.changed.Broadcast()
		return true, nil
	})
	mux.HandleFunc("GET /entries", func(rw http.ResponseWriter, _ *http.Request) {
		w.mu.Lock()
		entries := w.entries
		w.mu.Unlock()
		for _, e := range entries {
			if _, err := rw.Write([]byte(e.line())); err != nil {
				return
			}
		}
	})
	// One line with the returned runs of a tenant for each change. Changes during a write share the next line.
	mux.HandleFunc("GET /returned", func(rw http.ResponseWriter, r *http.Request) {
		defer context.AfterFunc(r.Context(), func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.changed.Broadcast()
		})()
		tenant := r.URL.Query().Get("tenant")
		for sent := -1; r.Context().Err() == nil; {
			w.mu.Lock()
			for w.tenant(tenant).returned == sent && r.Context().Err() == nil {
				w.changed.Wait()
			}
			sent = w.tenant(tenant).returned
			w.mu.Unlock()
			if _, err := fmt.Fprintln(rw, sent); err != nil {
				return
			}
			rw.(http.Flusher).Flush()
		}
	})
}

// appliedRetry gives the options to the SDK and reads what the SDK understood. The type of its options is internal.
func appliedRetry(policy []restate.RunOption) map[string]any {
	applied := reflect.New(reflect.TypeOf(policy[0].BeforeRun).In(0).Elem())
	for _, option := range policy {
		reflect.ValueOf(option.BeforeRun).Call([]reflect.Value{applied})
	}
	field := func(name string) any { return applied.Elem().FieldByName(name).Elem().Interface() }
	return map[string]any{
		"max_attempts": field("MaxRetryAttempts"), "delay_ms": field("InitialRetryInterval").(time.Duration).Milliseconds(),
		"max_delay_ms": field("MaxRetryInterval").(time.Duration).Milliseconds(), "factor": field("RetryIntervalFactor"),
	}
}

// serveSuite runs one worker process of one suite cell. The cell is {"entry": ..., "params": {...}}.
func serveSuite(args []string) {
	profile, digest := loadProfile()
	cell := parseSettings([]byte(args[0]))
	entryName, _ := cell["entry"].(string)
	params, _ := cell["params"].(map[string]any)
	number, err := strconv.Atoi(args[1])
	if err != nil {
		fail("worker number", err)
	}
	var journal *os.File
	if len(args) == 3 {
		if journal, err = os.OpenFile(args[2], os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o600); err != nil {
			fail("entries file", err)
		}
	}
	w := newSuiteWorker(number, profile, params, journal)
	service, err := w.service(entryName)
	if err != nil {
		fail("cell", err)
	}

	maxStreams := profile.number("contract.http2_max_streams")
	limits := endpointLimits(maxStreams)
	limits["profile_sha256"] = digest
	limits["max_executing_handlers"] = cap(w.gate)
	limits["retry"] = appliedRetry(w.retryPolicy(profile.number("contract.retry.max_attempts")))
	inactivity := map[string]int64{}
	for name, handler := range service.Handlers() {
		if timeout := handler.GetOptions().InactivityTimeout; timeout != nil {
			inactivity[name] = timeout.Milliseconds()
		}
	}
	limits["inactivity_timeout_ms"] = inactivity
	mux := http.NewServeMux()
	w.routes(mux, limits)
	serve(mux, service, maxStreams)
}
