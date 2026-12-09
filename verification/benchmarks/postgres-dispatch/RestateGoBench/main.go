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
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	restate "github.com/restatedev/sdk-go"
	"github.com/restatedev/sdk-go/server"
)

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

	mux := http.NewServeMux()
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		jobs, _ := strconv.ParseInt(r.URL.Query().Get("jobs"), 10, 64)
		holds, _ := strconv.ParseInt(r.URL.Query().Get("holds"), 10, 64)
		current.Store(newGates(jobs, holds))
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
	go func() {
		if err := http.ListenAndServe("127.0.0.1:"+os.Args[2], mux); err != nil {
			fmt.Fprintln(os.Stderr, "control:", err)
			os.Exit(1)
		}
	}()

	if err := server.NewRestate().
		Bind(restate.Reflect(DispatchBenchService{})).
		Start(context.Background(), "0.0.0.0:"+os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "restate:", err)
		os.Exit(1)
	}
}
