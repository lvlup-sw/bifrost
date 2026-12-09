package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5"
)

// storeCPUSQL reads the PostgreSQL container's own cgroup CPU counter: cgroup v2 cpu.stat (usage_usec) or cgroup v1
// cpuacct.usage (nanoseconds). It matches Shared/BenchCpu.cs, so every engine's store CPU is measured the same way.
const storeCPUSQL = `/* comparison-harness */ SELECT coalesce(
    CASE WHEN (pg_stat_file('/sys/fs/cgroup/cpu.stat', true)).modification IS NOT NULL
         THEN pg_read_file('/sys/fs/cgroup/cpu.stat') END,
    CASE WHEN (pg_stat_file('/sys/fs/cgroup/cpuacct/cpuacct.usage', true)).modification IS NOT NULL
         THEN pg_read_file('/sys/fs/cgroup/cpuacct/cpuacct.usage') END,
    '')`

// cpuSnapshot is store-container and worker-process CPU at one instant, in nanoseconds; store is -1 when unknown.
type cpuSnapshot struct {
	storeNs  int64
	workerNs int64
}

func readCPU(ctx context.Context, monitor *pgx.Conn) (cpuSnapshot, error) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return cpuSnapshot{}, err
	}
	worker := ru.Utime.Nano() + ru.Stime.Nano()
	var text string
	if err := monitor.QueryRow(ctx, storeCPUSQL).Scan(&text); err != nil {
		return cpuSnapshot{}, err
	}
	return cpuSnapshot{storeNs: parseCgroupNs(text), workerNs: worker}, nil
}

func parseCgroupNs(text string) int64 {
	for _, line := range strings.Split(text, "\n") {
		if v, ok := strings.CutPrefix(line, "usage_usec "); ok {
			if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				return n * 1000
			}
		}
	}
	if n, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64); err == nil {
		return n
	}
	return -1
}

// msPerJob formats CPU milliseconds per job between two readings, or an empty cell when either is unknown.
func msPerJob(before, after int64, jobs int) string {
	if before < 0 || after < 0 || jobs <= 0 {
		return ""
	}
	return fmt.Sprintf("%.4f", float64(after-before)/1e6/float64(jobs))
}
