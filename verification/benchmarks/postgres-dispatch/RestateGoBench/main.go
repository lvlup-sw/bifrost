// Command restategobench serves the Restate benchmark handlers through Restate's
// official Go SDK, so the Restate arm can be measured with an official SDK as
// well as with the community .NET SDK (Restate.Sdk) the other Restate arms use.
//
// It serves two listeners:
//
//   - the Restate service endpoint (HTTP/2 cleartext) that the server's
//     deployment points at, with DispatchBenchService.Run and .Hold, the same
//     handlers as RestateBenchJobs.cs;
//   - a control endpoint the .NET runner drives: POST /reset?jobs=N&holds=H,
//     GET /wait-holds, POST /release, GET /wait-jobs and GET /times, which
//     returns the first and last Run handler times in Unix nanoseconds.
//
// Usage:
//
//	restategobench <service-port> <control-port>
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	restate "github.com/restatedev/sdk-go"
	"github.com/restatedev/sdk-go/server"
)

const defaultHTTP2MaxStreams = 1024

func configuredHTTP2MaxStreams() int {
	raw := os.Getenv("BENCH_HTTP2_MAX_STREAMS")
	if raw == "" {
		return defaultHTTP2MaxStreams
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return defaultHTTP2MaxStreams
	}
	return v
}

type gates struct {
	mu           sync.Mutex
	targetJobs   int64
	targetHolds  int64
	completed    atomic.Int64
	entered      atomic.Int64
	firstNs      atomic.Int64
	doneNs       atomic.Int64
	holdsEntered chan struct{}
	release      chan struct{}
	jobsDone     chan struct{}
}

var g = newGates(0, 0)

func newGates(jobs, holds int64) *gates {
	n := &gates{
		targetJobs:   jobs,
		targetHolds:  holds,
		holdsEntered: make(chan struct{}),
		release:      make(chan struct{}),
		jobsDone:     make(chan struct{}),
	}
	if holds <= 0 {
		close(n.holdsEntered)
	}
	if jobs <= 0 {
		close(n.jobsDone)
	}
	return n
}

var current atomic.Pointer[gates]

// DispatchBenchService mirrors the .NET [Service] of the same name.
type DispatchBenchService struct{}

// Run records one completion and returns.
func (DispatchBenchService) Run(_ restate.Context, _ int) error {
	c := current.Load()
	now := time.Now().UnixNano()
	c.firstNs.CompareAndSwap(0, now)
	if c.completed.Add(1) == c.targetJobs {
		c.doneNs.Store(now)
		close(c.jobsDone)
	}
	return nil
}

// Steps3 is the workflow workload: three journaled restate.Run steps, then one completion.
func (DispatchBenchService) Steps3(ctx restate.Context, jobID int) (int, error) {
	total := 0
	for i := 0; i < 3; i++ {
		v, err := restate.Run(ctx, func(restate.RunContext) (int, error) { return jobID + i, nil }, restate.WithName(fmt.Sprintf("step%d", i)))
		if err != nil {
			return 0, err
		}
		total += v
	}
	return total, DispatchBenchService{}.Run(ctx, jobID)
}

// BarrierProbeRequest is the input to BarrierProbe.
type BarrierProbeRequest struct {
	AdminQueryURL string `json:"adminQueryUrl"`
}

// BarrierProbeResult reports whether step0 was already durably committed in Restate's
// sys_journal at the moment step1 began executing, plus the elapsed gap between steps.
type BarrierProbeResult struct {
	Step0DurableBeforeStep1 bool    `json:"step0DurableBeforeStep1"`
	JournalCount            int64   `json:"journalCount"`
	StepGapMs               float64 `json:"stepGapMs"`
	Detail                  string  `json:"detail,omitempty"`
}

// BarrierProbe verifies the sequential step durability barrier by querying Restate's
// sys_journal for step0's completed entry from inside step1 and measuring the inter-step gap.
func (DispatchBenchService) BarrierProbe(ctx restate.Context, req BarrierProbeRequest) (BarrierProbeResult, error) {
	invID := ctx.Request().ID
	var step0Done time.Time
	_, err := restate.Run(ctx, func(restate.RunContext) (string, error) {
		step0Done = time.Now()
		return "step0-done", nil
	}, restate.WithName("step0"))
	if err != nil {
		return BarrierProbeResult{}, err
	}

	return restate.Run(ctx, func(restate.RunContext) (BarrierProbeResult, error) {
		gapMs := float64(time.Since(step0Done).Microseconds()) / 1000.0
		cnt, detail, qerr := queryStep0CompletedCount(req.AdminQueryURL, invID)
		if qerr != nil {
			return BarrierProbeResult{
				Step0DurableBeforeStep1: false,
				JournalCount:            0,
				StepGapMs:               gapMs,
				Detail:                  qerr.Error(),
			}, nil
		}
		return BarrierProbeResult{
			Step0DurableBeforeStep1: cnt >= 1,
			JournalCount:            cnt,
			StepGapMs:               gapMs,
			Detail:                  fmt.Sprintf("%s, step_gap_ms=%.2f", detail, gapMs),
		}, nil
	}, restate.WithName("step1"))
}

func queryStep0CompletedCount(adminQueryURL, invID string) (int64, string, error) {
	sql := fmt.Sprintf("SELECT count(1) AS cnt FROM sys_journal WHERE id = '%s' AND entry_type = 'Notification: Run'", invID)
	payload, err := json.Marshal(map[string]string{"query": sql})
	if err != nil {
		return 0, "", err
	}
	req, err := http.NewRequest(http.MethodPost, adminQueryURL, bytes.NewReader(payload))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, "", fmt.Errorf("admin query HTTP %d: %s", resp.StatusCode, string(body))
	}
	var parsed struct {
		Rows []struct {
			Cnt int64 `json:"cnt"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return 0, "", fmt.Errorf("decode admin query: %w (%s)", err, string(body))
	}
	if len(parsed.Rows) == 0 {
		return 0, "no rows returned from sys_journal", nil
	}
	return parsed.Rows[0].Cnt, fmt.Sprintf("sys_journal completed step0 count=%d for %s", parsed.Rows[0].Cnt, invID), nil
}

// Hold parks until the runner releases the backlog.
func (DispatchBenchService) Hold(_ restate.Context, _ int) error {
	c := current.Load()
	if c.entered.Add(1) == c.targetHolds {
		close(c.holdsEntered)
	}
	<-c.release
	return nil
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: restategobench <service-port> <control-port>")
		os.Exit(2)
	}
	current.Store(g)
	maxStreams := configuredHTTP2MaxStreams()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		jobs, _ := strconv.ParseInt(r.URL.Query().Get("jobs"), 10, 64)
		holds, _ := strconv.ParseInt(r.URL.Query().Get("holds"), 10, 64)
		resetSuiteAState()
		current.Store(newGates(jobs, holds))
	})
	mux.HandleFunc("GET /suite-a-stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"compensations": sagaCompCount.Load(),
		})
	})
	mux.HandleFunc("GET /wait-holds", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-current.Load().holdsEntered:
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("POST /release", func(w http.ResponseWriter, r *http.Request) {
		c := current.Load()
		c.mu.Lock()
		defer c.mu.Unlock()
		select {
		case <-c.release:
		default:
			close(c.release)
		}
	})
	mux.HandleFunc("GET /wait-jobs", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-current.Load().jobsDone:
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("GET /times", func(w http.ResponseWriter, r *http.Request) {
		c := current.Load()
		fmt.Fprintf(w, "%d,%d", c.firstNs.Load(), c.doneNs.Load())
	})
	mux.HandleFunc("GET /preflight", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sdk":               "restate-sdk-go",
			"http2_max_streams": maxStreams,
			"worker_cpus":       runtime.GOMAXPROCS(0),
			"log_mode":          "discard",
		})
	})
	mux.HandleFunc("GET /suite-b-stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(suiteBStatsPayload())
	})
	mux.HandleFunc("POST /suite-b-reset", func(w http.ResponseWriter, r *http.Request) {
		resetSuiteBState()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /suite-b-mark-sent", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if id != "" {
			restateB2SentAt.Store(id, time.Now())
		}
		w.WriteHeader(http.StatusOK)
	})
	go func() {
		if err := http.ListenAndServe("127.0.0.1:"+os.Args[2], mux); err != nil {
			fmt.Fprintln(os.Stderr, "control:", err)
			os.Exit(1)
		}
	}()

	handler, err := server.NewRestate().
		WithLogger(slog.DiscardHandler, true).
		Bind(restate.Reflect(DispatchBenchService{})).
		Bind(restate.Reflect(C1TenantObject{})).
		Handler()
	if err != nil {
		fmt.Fprintln(os.Stderr, "restate handler:", err)
		os.Exit(1)
	}

	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler:           handler,
		Protocols:         &protocols,
		HTTP2:             &http.HTTP2Config{MaxConcurrentStreams: maxStreams},
		ReadHeaderTimeout: 5 * time.Second,
	}
	listener, err := net.Listen("tcp", "0.0.0.0:"+os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "restate listen:", err)
		os.Exit(1)
	}
	if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, "restate:", err)
		os.Exit(1)
	}
}
